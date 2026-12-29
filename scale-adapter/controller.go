package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const controlPeriod = 10 * time.Second

type pool struct {
	queue, deployment, prefix string
	performance, savings      float64
	min, max                  int32
}

func readPools() ([]pool, error) {
	pools := []pool{
		{queue: "SQS_GO", deployment: "faas-m", prefix: "map"},
		{queue: "SQS_SYNC", deployment: "faas-s", prefix: "sync"},
	}
	for i := range pools {
		p := &pools[i]
		prefix := "MAP_"
		if p.prefix == "sync" {
			prefix = "SYNC_"
		}
		for key, target := range map[string]*float64{
			"PERFORMANCE_WEIGHT": &p.performance, "SAVINGS_WEIGHT": &p.savings,
		} {
			value, err := strconv.ParseFloat(getenv(prefix+key, "1"), 64)
			if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return nil, fmt.Errorf("%s%s must be a finite nonnegative number", prefix, key)
			}
			*target = value
		}
		p.min, p.max = 2, 5
		for key, target := range map[string]*int32{"MIN_REPLICAS": &p.min, "MAX_REPLICAS": &p.max} {
			value, err := strconv.ParseInt(getenv(prefix+key, strconv.Itoa(int(*target))), 10, 32)
			if err != nil || value < 1 {
				return nil, fmt.Errorf("%s%s must be a positive integer", prefix, key)
			}
			*target = int32(value)
		}
		if p.min > p.max {
			return nil, fmt.Errorf("%s minimum exceeds maximum", p.queue)
		}
	}
	return pools, nil
}

func (p pool) decide(current int32, add, remove float64) (float64, int32, error) {
	for _, action := range []float64{add, remove} {
		if math.IsNaN(action) || action < 0 || action > 5 {
			return 0, 0, fmt.Errorf("invalid model output %v", action)
		}
	}
	weighted := p.performance*add - p.savings*remove
	if math.IsNaN(weighted) || math.IsInf(weighted, 0) {
		return 0, 0, fmt.Errorf("invalid weighted action")
	}
	target := float64(current) + math.Trunc(weighted)
	return weighted, int32(max(float64(p.min), min(float64(p.max), target))), nil
}

var (
	decisions = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "scale_adapter_decision", Help: "Latest scaling decision by stage",
	}, []string{"queue_name", "stage"})
	failures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "scale_adapter_errors_total", Help: "Failed observation or scaling cycles",
	}, []string{"queue_name"})
)

type policy interface {
	predict([]float32) (float64, float64, error)
	close()
}

type controller struct {
	client          kubernetes.Interface
	namespace, mode string
	model           policy
	metrics         prometheusClient
	pools           []pool
	mu              sync.Mutex
	healthy         map[string]time.Time
}

// Alertmanager remains the only writer in shadow mode and takes over per pool
// if the model cannot obtain a valid decision.
func (c *controller) Scale(ctx context.Context, namespace, deployment string, replicas int32) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mode == "model" && time.Since(c.healthy[deployment]) < 2*controlPeriod {
		return nil
	}
	return (k8sScaler{c.client}).Scale(ctx, namespace, deployment, replicas)
}

func (c *controller) step(ctx context.Context, p pool) error {
	state, err := c.metrics.observe(ctx, p)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	deployments := c.client.AppsV1().Deployments(c.namespace)
	deployment, err := deployments.Get(ctx, p.deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if deployment.Spec.Replicas == nil {
		return fmt.Errorf("missing desired replicas")
	}
	desired := *deployment.Spec.Replicas
	ready := deployment.Status.ReadyReplicas
	state = append(state, float32(desired), float32(ready), float32(max(0, desired-ready)), 0)
	if p.prefix == "sync" {
		state[len(state)-1] = 1
	}
	add, remove, err := c.model.predict(state)
	if err != nil {
		return err
	}
	weighted, target, err := p.decide(desired, add, remove)
	if err != nil {
		return err
	}
	if c.mode == "model" && desired != target {
		// The resource version prevents overwriting a concurrent rollout or scale.
		deployment.Spec.Replicas = &target
		if _, err := deployments.Update(ctx, deployment, metav1.UpdateOptions{}); err != nil {
			return err
		}
	}
	c.healthy[p.deployment] = time.Now()
	for stage, value := range map[string]float64{
		"performance": add, "savings": remove, "weighted": weighted,
		"delta": math.Trunc(weighted), "applied_delta": float64(target - desired),
		"target": float64(target), "current": float64(desired),
	} {
		decisions.WithLabelValues(p.queue, stage).Set(value)
	}
	log.Printf("mode=%s queue=%s desired=%d add=%.3f remove=%.3f weighted=%.3f target=%d", c.mode, p.queue, desired, add, remove, weighted, target)
	return nil
}

func (c *controller) run(ctx context.Context) {
	defer c.model.close()
	ticker := time.NewTicker(controlPeriod)
	defer ticker.Stop()
	for {
		for _, p := range c.pools {
			stepCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			err := c.step(stepCtx, p)
			cancel()
			if err != nil {
				c.mu.Lock()
				delete(c.healthy, p.deployment)
				c.mu.Unlock()
				failures.WithLabelValues(p.queue).Inc()
				log.Printf("queue=%s: %v", p.queue, err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func startController(ctx context.Context, client kubernetes.Interface, namespace string) (Scaler, error) {
	mode := getenv("SCALE_MODE", "rules")
	if mode == "rules" {
		return k8sScaler{client}, nil
	}
	if mode != "shadow" && mode != "model" {
		return nil, fmt.Errorf("unknown SCALE_MODE %q", mode)
	}
	pools, err := readPools()
	if err != nil {
		return nil, err
	}
	url := os.Getenv("PROMETHEUS_URL")
	if url == "" {
		return nil, fmt.Errorf("PROMETHEUS_URL required for %s mode", mode)
	}
	model, err := loadModel(getenv("MODEL_DIR", "/opt/scale-adapter/models"))
	if err != nil {
		return nil, err
	}
	c := &controller{client: client, namespace: namespace, mode: mode, model: model, pools: pools,
		metrics: prometheusClient{url: url, client: &http.Client{Timeout: 3 * time.Second}},
		healthy: make(map[string]time.Time)}
	go c.run(ctx)
	return c, nil
}
