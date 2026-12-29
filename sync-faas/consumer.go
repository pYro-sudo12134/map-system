package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

var (
	sqsClient         *sqs.Client
	syncQueueURL      string
	visibilityTimeout int32
)

func SetSQSClient(c *sqs.Client)   { sqsClient = c }
func SetSyncQueueURL(u string)     { syncQueueURL = u }
func SetVisibilityTimeout(v int32) { visibilityTimeout = v }

func init() {
	syncQueueURL = os.Getenv("SQS_SYNC_QUEUE_URL")
	awsEndpoint := os.Getenv("AWS_ENDPOINT_URL")

	visibilityTimeout = 30
	if v := os.Getenv("SQS_VISIBILITY_TIMEOUT"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 32); err == nil && n > 0 {
			visibilityTimeout = int32(n)
		} else {
			log.Printf("Invalid SQS_VISIBILITY_TIMEOUT=%q, using default %d", v, visibilityTimeout)
		}
	}

	if syncQueueURL == "" && awsEndpoint == "" {
		return
	}

	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Printf("Failed to load AWS config: %v", err)
		return
	}

	var opts []func(*sqs.Options)
	if awsEndpoint != "" {
		cfg.Credentials = aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
			return aws.Credentials{
				AccessKeyID:     "test",
				SecretAccessKey: "test",
				Source:          "static",
			}, nil
		})
		if cfg.Region == "" {
			cfg.Region = "us-east-1"
		}
		opts = append(opts, func(o *sqs.Options) {
			o.BaseEndpoint = aws.String(awsEndpoint)
		})
	}

	sqsClient = sqs.NewFromConfig(cfg, opts...)
}

var (
	serviceTime = promauto.NewSummary(prometheus.SummaryOpts{
		Name:        "faas_service_seconds",
		Help:        "Processing time for acknowledged jobs",
		ConstLabels: prometheus.Labels{"queue_name": "SQS_SYNC"},
	})
	queueWait = promauto.NewSummary(prometheus.SummaryOpts{
		Name:        "faas_queue_wait_seconds",
		Help:        "Time from SQS enqueue until worker receipt",
		ConstLabels: prometheus.Labels{"queue_name": "SQS_SYNC"},
	})
	failedJobs = promauto.NewCounter(prometheus.CounterOpts{
		Name:        "faas_job_errors_total",
		Help:        "Jobs left for redelivery",
		ConstLabels: prometheus.Labels{"queue_name": "SQS_SYNC"},
	})
)

func ConsumeOnce(ctx context.Context) (bool, error) {
	if sqsClient == nil || syncQueueURL == "" {
		return false, fmt.Errorf("SQS is not configured (SQS_SYNC_QUEUE_URL unset and no client)")
	}

	out, err := sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:                    aws.String(syncQueueURL),
		MaxNumberOfMessages:         1,
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameSentTimestamp},
		WaitTimeSeconds:             20,
		VisibilityTimeout:           visibilityTimeout,
	})
	if err != nil {
		return false, fmt.Errorf("receive message: %w", err)
	}
	if len(out.Messages) == 0 {
		return false, nil
	}

	msg := out.Messages[0]
	started := time.Now()
	if sent, err := strconv.ParseInt(msg.Attributes["SentTimestamp"], 10, 64); err == nil && sent > 0 && sent <= started.UnixMilli() {
		queueWait.Observe(started.Sub(time.UnixMilli(sent)).Seconds())
	}
	acknowledged := false
	defer func() {
		if !acknowledged {
			failedJobs.Inc()
		}
	}()
	body := aws.ToString(msg.Body)

	log.Printf("Received sync message: %s", body)

	resp, handleErr := Handle(ctx, []byte(body))
	if handleErr != nil {
		return true, fmt.Errorf("handle: %w", handleErr)
	}

	var status struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal([]byte(resp), &status); err != nil {
		return true, fmt.Errorf("decode handler response %q: %w", resp, err)
	}

	if status.Status != "synced" {
		log.Printf("Sync did not succeed (status=%s), leaving message for redelivery: %s",
			status.Status, resp)
		return true, nil
	}

	if _, err := sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(syncQueueURL),
		ReceiptHandle: msg.ReceiptHandle,
	}); err != nil {
		return true, fmt.Errorf("delete message: %w", err)
	}

	acknowledged = true
	serviceTime.Observe(time.Since(started).Seconds())
	log.Printf("Sync completed, message deleted")
	return true, nil
}
