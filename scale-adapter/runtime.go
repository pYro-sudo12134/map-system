//go:build cgo

package main

import (
	"fmt"
	"math"
	"path/filepath"

	ort "github.com/yalue/onnxruntime_go"
)

type runtimeModel struct {
	input    *ort.Tensor[float32]
	outputs  [2]*ort.Tensor[float32]
	sessions [2]*ort.AdvancedSession
}

func loadModel(dir string) (policy, error) {
	m, err := readManifest(dir)
	if err != nil {
		return nil, err
	}
	ort.SetSharedLibraryPath(getenv("ONNXRUNTIME_LIBRARY", "/usr/local/lib/libonnxruntime.so"))
	if err := ort.InitializeEnvironment(); err != nil {
		return nil, err
	}
	model := &runtimeModel{}
	if err := model.initialize(dir, m); err != nil {
		model.close()
		return nil, err
	}
	return model, nil
}

func (r *runtimeModel) initialize(dir string, m manifest) error {
	options, err := ort.NewSessionOptions()
	if err != nil {
		return err
	}
	defer options.Destroy()
	if err := options.SetIntraOpNumThreads(1); err != nil {
		return err
	}
	r.input, err = ort.NewEmptyTensor[float32](ort.NewShape(1, int64(len(features))))
	if err != nil {
		return err
	}
	for i, name := range []string{"performance", "savings"} {
		r.outputs[i], err = ort.NewEmptyTensor[float32](ort.NewShape(1, 1))
		if err != nil {
			return err
		}
		r.sessions[i], err = ort.NewAdvancedSession(filepath.Join(dir, name+".onnx"),
			[]string{"state"}, []string{"action"}, []ort.Value{r.input}, []ort.Value{r.outputs[i]}, options)
		if err != nil {
			return fmt.Errorf("load %s: %w", name, err)
		}
	}
	for i, state := range m.Examples {
		add, remove, err := r.predict(state)
		if err != nil {
			return err
		}
		if math.Abs(add-m.Expected["performance"][i]) > 1e-5 || math.Abs(remove-m.Expected["savings"][i]) > 1e-5 {
			return fmt.Errorf("model validation failed for example %d", i)
		}
	}
	return nil
}

func (r *runtimeModel) predict(state []float32) (float64, float64, error) {
	if len(state) != len(features) {
		return 0, 0, fmt.Errorf("expected %d features, got %d", len(features), len(state))
	}
	copy(r.input.GetData(), state)
	for _, session := range r.sessions {
		if err := session.Run(); err != nil {
			return 0, 0, err
		}
	}
	return float64(r.outputs[0].GetData()[0]), float64(r.outputs[1].GetData()[0]), nil
}

func (r *runtimeModel) close() {
	for i, session := range r.sessions {
		if session != nil {
			session.Destroy()
		}
		if r.outputs[i] != nil {
			r.outputs[i].Destroy()
		}
	}
	if r.input != nil {
		r.input.Destroy()
	}
	ort.DestroyEnvironment()
}
