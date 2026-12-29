package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

var features = []string{
	"visible", "in_flight", "queue_change_per_second", "arrival_rate_10s",
	"arrival_rate_60s", "completion_rate_10s", "service_seconds", "wait_seconds",
	"desired", "ready", "starting", "is_sync",
}

type manifest struct {
	Schema      int
	Features    []string
	StepSeconds int `json:"step_seconds"`
	Examples    [][]float32
	Expected    map[string][]float64
}

func readManifest(dir string) (manifest, error) {
	var m manifest
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return m, err
	}
	if m.Schema != 1 || !slices.Equal(m.Features, features) || time.Duration(m.StepSeconds)*time.Second != controlPeriod {
		return m, fmt.Errorf("incompatible model schema or feature order")
	}
	if len(m.Examples) == 0 || len(m.Expected["performance"]) != len(m.Examples) || len(m.Expected["savings"]) != len(m.Examples) {
		return m, fmt.Errorf("missing model validation examples")
	}
	return m, nil
}
