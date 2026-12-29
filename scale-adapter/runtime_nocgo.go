//go:build !cgo

package main

import "fmt"

func loadModel(string) (policy, error) {
	return nil, fmt.Errorf("ONNX inference requires a CGO build")
}
