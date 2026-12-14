//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

type localstackEnv struct {
	Endpoint  string
	TopicARN  string
	QueueURL  string
	SNSClient *sns.Client
	SQSClient *sqs.Client
}

func startLocalStack(t *testing.T, ctx context.Context) (*localstackEnv, func()) {
	req := testcontainers.ContainerRequest{
		Image:        "localstack/localstack:3.5",
		ExposedPorts: []string{"4566/tcp"},
		Env: map[string]string{
			"SERVICES": "sns,sqs",
		},
		WaitingFor: wait.ForHTTP("/_localstack/health").
			WithPort("4566/tcp").
			WithStartupTimeout(90 * time.Second),
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start localstack: %v", err)
	}

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("localstack host: %v", err)
	}
	port, err := c.MappedPort(ctx, "4566")
	if err != nil {
		t.Fatalf("localstack port: %v", err)
	}
	endpoint := fmt.Sprintf("http://%s:%s", host, port.Port())

	staticCreds := aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})

	snsClient := sns.New(sns.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials:  staticCreds,
	})
	sqsClient := sqs.New(sqs.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials:  staticCreds,
	})

	topic, err := snsClient.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("test-topic")})
	if err != nil {
		t.Fatalf("create sns topic: %v", err)
	}

	queue, err := sqsClient.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("test-queue")})
	if err != nil {
		t.Fatalf("create sqs queue: %v", err)
	}
	qAttrs, err := sqsClient.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       queue.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	if err != nil {
		t.Fatalf("get queue arn: %v", err)
	}
	queueARN := qAttrs.Attributes["QueueArn"]

	if _, err := snsClient.Subscribe(ctx, &sns.SubscribeInput{
		TopicArn: topic.TopicArn,
		Protocol: aws.String("sqs"),
		Endpoint: aws.String(queueARN),
	}); err != nil {
		t.Fatalf("subscribe sqs to sns: %v", err)
	}

	ls := &localstackEnv{
		Endpoint:  endpoint,
		TopicARN:  *topic.TopicArn,
		QueueURL:  *queue.QueueUrl,
		SNSClient: snsClient,
		SQSClient: sqsClient,
	}

	cleanup := func() { _ = c.Terminate(ctx) }
	return ls, cleanup
}

func receiveSNSMessage(t *testing.T, ctx context.Context, ls *localstackEnv, timeout time.Duration) string {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := ls.SQSClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(ls.QueueURL),
			MaxNumberOfMessages: 1,
			WaitTimeSeconds:     2,
		})
		if err != nil {
			t.Fatalf("receive sqs message: %v", err)
		}
		if len(out.Messages) == 0 {
			continue
		}
		var envelope struct {
			Message string `json:"Message"`
		}
		if err := json.Unmarshal([]byte(*out.Messages[0].Body), &envelope); err != nil {
			t.Fatalf("decode sqs envelope: %v", err)
		}
		return envelope.Message
	}
	t.Fatalf("timed out waiting for SNS message on SQS after %s", timeout)
	return ""
}

func runNeo4jWithGDS(t *testing.T, ctx context.Context) (neo4j.DriverWithContext, func()) {
	t.Helper()

	req := testcontainers.ContainerRequest{
		Image:        "neo4j:5.16",
		ExposedPorts: []string{"7687/tcp", "7474/tcp"},
		Env: map[string]string{
			"NEO4J_AUTH":    "neo4j/testpass",
			"NEO4J_PLUGINS": `["graph-data-science"]`,
			"NEO4J_dbms_security_procedures_unrestricted": "gds.*",
			"NEO4J_dbms_security_procedures_allowlist":    "gds.*",
		},
		WaitingFor: wait.ForLog("Started.").
			WithStartupTimeout(180 * time.Second),
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if c != nil {
		t.Cleanup(func() { _ = c.Terminate(ctx) })
	}
	if err != nil {
		t.Fatalf("start neo4j: %v", err)
	}

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("neo4j host: %v", err)
	}
	port, err := c.MappedPort(ctx, "7687")
	if err != nil {
		t.Fatalf("neo4j port: %v", err)
	}
	uri := fmt.Sprintf("bolt://%s:%s", host, port.Port())

	driver, err := neo4j.NewDriverWithContext(uri, neo4j.BasicAuth("neo4j", "testpass", ""))
	if err != nil {
		t.Fatalf("neo4j driver: %v", err)
	}

	for i := 0; i < 60; i++ {
		sess := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite})
		var result neo4j.ResultWithContext
		result, err = sess.Run(ctx, "RETURN gds.version()", nil)
		if err == nil {
			_, err = result.Single(ctx)
		}
		_ = sess.Close(ctx)
		if err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		t.Fatalf("Neo4j GDS unavailable: %v", err)
	}

	cleanup := func() {
		_ = driver.Close(ctx)
	}
	return driver, cleanup
}

func setupNeo4jOnly(t *testing.T, ctx context.Context) (neo4j.DriverWithContext, func()) {
	return runNeo4jWithGDS(t, ctx)
}

func TestMapFaaS_ShortestPath(t *testing.T) {
	ctx := context.Background()
	driver, stopNeo4j := runNeo4jWithGDS(t, ctx)
	defer stopNeo4j()
	ls, stopLS := startLocalStack(t, ctx)
	defer stopLS()

	SetNeo4jDriver(driver)
	SetSNSClient(ls.SNSClient)
	SetSNSTopicARN(ls.TopicARN)

	sess := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite})
	defer sess.Close(ctx)

	_, err := sess.Run(ctx, `
		CREATE (a:Node {name: 'A', lat: 0, lon: 0, type: 'node'}),
		       (b:Node {name: 'B', lat: 1, lon: 1, type: 'node'}),
		       (c:Node {name: 'C'}),
		       (b)-[:ROAD {distance: 10, road_type: 'city', max_speed: 50, gradient: 0}]->(a),
		       (a)-[:ROAD {distance: 1}]->(c),
		       (c)-[:ROAD {distance: 1}]->(b)
	`, nil)
	if err != nil {
		t.Fatal(err)
	}

	req := map[string]interface{}{
		"request_id": "test-1",
		"parsed_query": map[string]interface{}{
			"query_type": "shortest_path",
			"params": map[string]interface{}{
				"from_ref": "A",
				"to_ref":   "B",
			},
		},
	}
	body, _ := json.Marshal(req)
	res, err := Handle(ctx, body)
	if err != nil {
		t.Fatal(err)
	}

	var resp Response
	if err := json.Unmarshal([]byte(res), &resp); err != nil {
		t.Fatalf("bad resp: %s, err: %v", res, err)
	}
	if resp.Error != "" {
		t.Fatalf("unexpected error: %s", resp.Error)
	}
	if resp.Result == nil {
		t.Fatal("expected result")
	}

	raw := receiveSNSMessage(t, ctx, ls, 15*time.Second)
	var published struct {
		RequestID string          `json:"request_id"`
		Result    json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal([]byte(raw), &published); err != nil {
		t.Fatalf("bad SNS payload %q: %v", raw, err)
	}
	if published.RequestID != "test-1" {
		t.Fatalf("SNS request_id: want test-1, got %q", published.RequestID)
	}
	var routes []struct {
		Keys   []string          `json:"Keys"`
		Values []json.RawMessage `json:"Values"`
	}
	if err := json.Unmarshal(published.Result, &routes); err != nil {
		t.Fatalf("bad SNS route payload: %v", err)
	}
	if len(routes) != 1 || fmt.Sprint(routes[0].Keys) != "[path total_distance]" ||
		len(routes[0].Values) != 2 || string(routes[0].Values[0]) != `["A","B"]` ||
		string(routes[0].Values[1]) != "10" {
		t.Fatalf("unexpected shortest path result: %s", published.Result)
	}

	deleted, err := sess.Run(ctx, "MATCH ()-[road:ROAD]->() DELETE road", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := deleted.Consume(ctx); err != nil {
		t.Fatal(err)
	}
	records, err := shortestPath(ctx, sess, map[string]interface{}{"from_ref": "A", "to_ref": "B"})
	if err != nil || len(records) != 0 {
		t.Fatalf("expected an empty route result after deleting roads, got %v, err: %v", records, err)
	}
}

func TestMapFaaS_FilterBy_NoInjection(t *testing.T) {
	ctx := context.Background()

	driver, cleanup := setupNeo4jOnly(t, ctx)
	defer cleanup()

	SetNeo4jDriver(driver)

	sess := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite})
	defer sess.Close(ctx)

	_, err := sess.Run(ctx, `
		CREATE (a:Node {name: 'A', lat: 0, lon: 0, type: 'node'}),
		       (b:Node {name: 'B', lat: 1, lon: 1, type: 'node'}),
		       (a)-[:ROAD {id: 'r1', distance: 10, road_type: 'city', max_speed: 50, gradient: 0}]->(b)
	`, nil)
	if err != nil {
		t.Fatal(err)
	}

	req := map[string]interface{}{
		"request_id": "test-2",
		"parsed_query": map[string]interface{}{
			"query_type": "filter_by",
			"params": map[string]interface{}{
				"road_type": "city' OR 1=1 WITH 1 as a MATCH (n) DETACH DELETE n //",
			},
		},
	}
	body, _ := json.Marshal(req)
	res, err := Handle(ctx, body)
	if err != nil {
		t.Fatal(err)
	}

	var resp Response
	if err := json.Unmarshal([]byte(res), &resp); err != nil {
		t.Fatalf("bad resp: %s", res)
	}
	if resp.Error != "" {
		t.Fatalf("unexpected error: %s", resp.Error)
	}

	countRes, err := sess.Run(ctx, "MATCH (n) RETURN count(n) AS c", nil)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := countRes.Single(ctx)
	if err != nil {
		t.Fatal(err)
	}
	count, ok := rec.Values[0].(int64)
	if !ok {
		t.Fatalf("unexpected count type: %T", rec.Values[0])
	}
	if count != 2 {
		t.Fatalf("injection executed: expected 2 nodes, got %d", count)
	}
}
