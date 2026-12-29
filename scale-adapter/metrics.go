package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type prometheusClient struct {
	url    string
	client *http.Client
}

func (p prometheusClient) query(ctx context.Context, expr string, at time.Time) (float64, error) {
	params := url.Values{"query": {expr}, "time": {strconv.FormatInt(at.Unix(), 10)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(p.url, "/")+"/api/v1/query?"+params.Encode(), nil)
	if err != nil {
		return 0, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("Prometheus returned HTTP %d", resp.StatusCode)
	}
	var result struct {
		Status string
		Data   struct {
			Result []struct{ Value []json.RawMessage }
		}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result); err != nil {
		return 0, err
	}
	series := result.Data.Result
	if result.Status != "success" || len(series) != 1 || len(series[0].Value) != 2 {
		return 0, fmt.Errorf("expected exactly one sample for %s", expr)
	}
	var raw string
	if err := json.Unmarshal(series[0].Value[1], &raw); err != nil {
		return 0, err
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("invalid sample %q for %s", raw, expr)
	}
	return value, nil
}

func (p prometheusClient) observe(ctx context.Context, pool pool) ([]float32, error) {
	at := time.Now()
	label := fmt.Sprintf("{queue_name=%q}", pool.queue)
	base := "sqs_" + pool.prefix + "_"
	visible := base + "queue_length" + label
	sent := "sqs_jobs_sent_total" + label
	completed := "faas_service_seconds_count" + label
	for _, expr := range []string{
		"max(" + base + "last_scrape_timestamp" + label + ")",
		"max(timestamp(" + sent + "))",
		"max(timestamp(" + completed + "))",
	} {
		ts, err := p.query(ctx, expr, at)
		if err != nil {
			return nil, err
		}
		if age := float64(at.Unix()) - ts; age > 30 || age < -5 {
			return nil, fmt.Errorf("stale observation: %s age %.0fs", expr, age)
		}
	}
	average := func(metric string, window string) string {
		sum := "sum(increase(" + metric + "_sum" + label + "[" + window + "]))"
		count := "sum(increase(" + metric + "_count" + label + "[" + window + "]))"
		return sum + " / clamp_min(" + count + ", 1)"
	}
	expressions := []string{
		"max(" + visible + ")",
		"max(" + base + "in_flight" + label + ")",
		"max(idelta(" + visible + "[30s])) / 10",
		"sum(irate(" + sent + "[30s]))",
		"sum(rate(" + sent + "[60s]))",
		"sum(irate(" + completed + "[30s]))",
		average("faas_service_seconds", "5m"),
		average("faas_queue_wait_seconds", "60s"),
	}
	state := make([]float32, 0, len(features))
	for i, expr := range expressions {
		value, err := p.query(ctx, expr, at)
		if err != nil {
			return nil, err
		}
		if value < 0 && i != 2 {
			return nil, fmt.Errorf("negative metric for %s", expr)
		}
		state = append(state, float32(value))
	}
	return state, nil
}
