package helper

import (
	"context"
	"path/filepath"
	"testing"
)

func TestRunMissingFactoryBinaryAtStartup(t *testing.T) {
	s, d, req := setup(t)
	d.FactoryBin = filepath.Join(s.Brain, "missing-factory")
	a, err := s.Submit(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	d.Backends["codex"] = backendFunc{run: recordTurn}
	runBounded(t, d)
	result, err := s.Result(a.JobID, 1)
	if err != nil || result.State != "completed" {
		t.Fatalf("missing startup binary prevented execution: %+v %v", result, err)
	}
}
