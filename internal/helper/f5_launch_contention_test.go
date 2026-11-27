package helper

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestF5AuthorityCheckWaitsForLaunchTransactionNotBackend(t *testing.T) {
	s, d, req := setup(t)
	req.Component = "explorer"
	req.OutputPath = filepath.Join(s.Authority.(*fakeAuthority).scope.OutputRoot, "explore.v1.md")
	accepted, err := s.Submit(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	j, err := s.Job(accepted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	inside, release, running := make(chan struct{}), make(chan struct{}), make(chan struct{})
	d.Service.testCheckpoint = func(stage string) {
		if stage == "start_published" {
			close(inside)
			<-release
		}
	}
	d.Backends["codex"] = backendFunc{run: func(ctx context.Context, _ RunSpec, _ Sink) (RunResult, error) {
		close(running)
		<-ctx.Done()
		return RunResult{}, ctx.Err()
	}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- execute(ctx, d, j, nil, nil) }()
	<-inside
	short, stop := context.WithTimeout(t.Context(), 120*time.Millisecond)
	start := time.Now()
	_, err = s.ManagedAdmission(short, j.ID, j.Generation)
	stop()
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("launch transaction did not hold helper-ledger: %v", err)
	}
	t.Logf("ManagedAdmission blocked inside start_published launch transaction: %s", time.Since(start))
	<-running
	start = time.Now()
	_, err = s.ManagedAdmission(t.Context(), j.ID, j.Generation)
	elapsed := time.Since(start)
	cancel()
	<-done
	if err != nil {
		t.Fatalf("running backend retained helper-ledger: %v", err)
	}
	t.Logf("ManagedAdmission while backend Run is active: %s", elapsed)
}
