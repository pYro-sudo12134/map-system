package main

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWeightedDecision(t *testing.T) {
	t.Setenv("MAP_PERFORMANCE_WEIGHT", "1.5")
	t.Setenv("MAP_SAVINGS_WEIGHT", "0.5")
	t.Setenv("SYNC_PERFORMANCE_WEIGHT", "0.5")
	t.Setenv("SYNC_SAVINGS_WEIGHT", "1.5")
	pools, err := readPools()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		p           pool
		add, remove float64
		want        int32
	}{
		{pools[0], 2, 1, 5}, {pools[1], 2, 1, 3},
		{pools[1], 1, 1.5, 2}, {pools[0], 0, 5, 2},
		{pools[0], 5, 0, 5},
	} {
		_, target, err := tc.p.decide(3, tc.add, tc.remove)
		if err != nil || target != tc.want {
			t.Fatalf("pool %s: target %d, want %d, error %v", tc.p.queue, target, tc.want, err)
		}
	}
	if _, _, err := pools[0].decide(3, math.NaN(), 0); err == nil {
		t.Fatal("accepted NaN")
	}
}

type fixedPolicy struct{}

func (fixedPolicy) predict(state []float32) (float64, float64, error) {
	if len(state) != len(features) || state[8] != 2 || state[9] != 0 || state[10] != 2 {
		return 0, 0, fmt.Errorf("unexpected state %v", state)
	}
	return 3.4, 1.6, nil
}
func (fixedPolicy) close() {}

func TestControllerModes(t *testing.T) {
	for _, mode := range []string{"shadow", "model", "stale"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query().Get("query")
				value := "1"
				if strings.Contains(query, "timestamp") {
					value = strconv.FormatInt(time.Now().Unix(), 10)
					if mode == "stale" {
						value = "1"
					}
				}
				fmt.Fprintf(w, `{"status":"success","data":{"result":[{"value":[0,%q]}]}}`, value)
			}))
			defer server.Close()
			cs, _ := newFake(t)
			c := &controller{client: cs, namespace: testNS, mode: mode, model: fixedPolicy{},
				metrics: prometheusClient{url: server.URL, client: server.Client()}, healthy: make(map[string]time.Time)}
			if mode == "stale" {
				c.mode = "model"
			}
			p := pool{queue: "SQS_GO", deployment: "faas-m", prefix: "map", performance: 1, savings: 1, min: 2, max: 5}
			err := c.step(context.Background(), p)
			if (err != nil) != (mode == "stale") {
				t.Fatalf("unexpected error %v", err)
			}
			want := int32(2)
			if mode == "model" {
				want = 3
			}
			if got := replicas(t, cs, "faas-m"); got != want {
				t.Fatalf("got %d, expected %d", got, want)
			}
			if err := c.Scale(context.Background(), testNS, "faas-m", 10); err != nil {
				t.Fatal(err)
			}
			if mode != "model" {
				want = 10
			}
			if got := replicas(t, cs, "faas-m"); got != want {
				t.Fatalf("after webhook got %d, expected %d", got, want)
			}
		})
	}
}

func TestExportedModels(t *testing.T) {
	dir := getenv("MODEL_DIR", "/opt/scale-adapter/models")
	if _, err := os.Stat(dir); os.IsNotExist(err) && os.Getenv("MODEL_DIR") == "" {
		t.Skip("no model bundle supplied")
	}
	model, err := loadModel(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer model.close()
	// loadModel checks the examples exported from PyTorch against both sessions.
}
