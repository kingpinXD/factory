package helper

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/store"
)

func runnerErrorFixture(t *testing.T, s Service) map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(s.root(), "runner-error.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > 512 || strings.Contains(string(data), "secret-backend-prompt") {
		t.Fatalf("unbounded or raw diagnostic: %s", data)
	}
	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if len(result) != 4 || result["time"] == "" {
		t.Fatalf("unexpected diagnostic fields: %s", data)
	}
	return result
}

func TestF4RunnerRecordsRecoveryUncertainty(t *testing.T) {
	for _, phase := range []string{"fence", "inspect"} {
		t.Run(phase, func(t *testing.T) {
			s, d, req := setup(t)
			j, _ := preparedAttempt(t, s, req, false)
			d.Backends["codex"] = backendFunc{
				fence: func(context.Context, Job) error {
					if phase == "fence" {
						return errors.New(strings.Repeat("secret-backend-prompt", 1000))
					}
					return nil
				},
				inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) {
					return RunResult{}, false, errors.New("secret-backend-prompt")
				},
			}
			if err := recoverAttempt(context.Background(), d, j); err != nil {
				t.Fatal(err)
			}
			record := runnerErrorFixture(t, s)
			if record["job_id"] != j.ID || record["phase"] != phase || record["code"] != "recovery_"+phase+"_unconfirmed" {
				t.Fatalf("%+v", record)
			}
		})
	}
}

func TestF4RunnerRecordsExitErrorWithoutLockContenderOverwrite(t *testing.T) {
	s, d, _ := setup(t)
	if err := os.WriteFile(blueprint.Path(s.Brain), []byte("not: [valid"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), d); err == nil {
		t.Fatal("accepted broken blueprint")
	}
	record := runnerErrorFixture(t, s)
	if record["phase"] != "startup" || record["code"] != "runner_failed" {
		t.Fatalf("%+v", record)
	}
	before, err := os.ReadFile(filepath.Join(s.root(), "runner-error.json"))
	if err != nil {
		t.Fatal(err)
	}
	unlock, err := store.Lock(s.Brain, "helper-runner")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if err := Run(context.Background(), d); err == nil {
		t.Fatal("second runner acquired lock")
	}
	after, err := os.ReadFile(filepath.Join(s.root(), "runner-error.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("lock contender overwrote owner diagnostic")
	}
}

func replaceRunnerBinary(t *testing.T, binary string) {
	t.Helper()
	next := binary + ".next"
	if err := os.WriteFile(next, []byte("upgraded fixture binary"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, binary); err != nil {
		t.Fatal(err)
	}
}
func runnerBinaryFixture(t *testing.T, d *RunnerDeps) {
	t.Helper()
	d.FactoryBin = filepath.Join(d.Service.Brain, "factory-bin")
	if err := os.WriteFile(d.FactoryBin, []byte("original fixture binary"), 0700); err != nil {
		t.Fatal(err)
	}
}
func waitRunnerSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not reach boundary")
	}
}
func assertRunnerOwnsFlight(t *testing.T, s Service, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("runner exited during attempt: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unlock, err := store.Lock(s.Brain, "helper-runner")
	if err == nil {
		unlock()
		t.Fatal("runner released lock during attempt")
	}
	var busy *store.LockedError
	if !errors.As(err, &busy) {
		t.Fatal(err)
	}
}
func awaitRunnerUpgradeExit(t *testing.T, s Service, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runner kept serving replaced binary")
	}
	unlock, err := store.Lock(s.Brain, "helper-runner")
	if err != nil {
		t.Fatalf("runner kept lock: %v", err)
	}
	unlock()
}

func TestF4RunnerUpgradeWaitsForActiveRun(t *testing.T) {
	s, d, req := setup(t)
	runnerBinaryFixture(t, &d)
	// An uncertain job keeps the runner alive after the active job completes.
	req.WorkID = "old-work"
	_, _ = preparedAttempt(t, s, req, false)
	req.RequestKey = "next"
	req.WorkID = "other-work"
	if _, err := s.Submit(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	d.Backends["codex"] = backendFunc{
		run: func(ctx context.Context, spec RunSpec, sink Sink) (RunResult, error) {
			close(entered)
			<-release
			return recordTurn(ctx, spec, sink)
		},
		inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return RunResult{}, false, nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, d) }()
	waitRunnerSignal(t, entered)
	replaceRunnerBinary(t, d.FactoryBin)
	assertRunnerOwnsFlight(t, s, done)
	close(release)
	awaitRunnerUpgradeExit(t, s, done)
}

func TestF4RunnerUpgradeWaitsForScheduledRecovery(t *testing.T) {
	s, d, req := setup(t)
	runnerBinaryFixture(t, &d)
	_, _ = preparedAttempt(t, s, req, false)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	d.Backends["codex"] = backendFunc{
		inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) {
			if calls.Add(1) == 2 {
				close(entered)
				<-release
			}
			return RunResult{}, false, nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, d) }()
	waitRunnerSignal(t, entered)
	replaceRunnerBinary(t, d.FactoryBin)
	assertRunnerOwnsFlight(t, s, done)
	close(release)
	awaitRunnerUpgradeExit(t, s, done)
	if calls.Load() != 2 {
		t.Fatalf("replacement started additional recovery: %d", calls.Load())
	}
}

func TestF4RunnerBinaryIdentityChanges(t *testing.T) {
	for _, change := range []string{"unchanged", "inode", "size", "mtime", "missing"} {
		t.Run(change, func(t *testing.T) {
			_, d, _ := setup(t)
			runnerBinaryFixture(t, &d)
			started, err := os.Stat(d.FactoryBin)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "inode":
				next := d.FactoryBin + ".next"
				data, err := os.ReadFile(d.FactoryBin)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(next, data, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(next, started.ModTime(), started.ModTime()); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(next, d.FactoryBin); err != nil {
					t.Fatal(err)
				}
			case "size":
				if err := os.WriteFile(d.FactoryBin, []byte("new size"), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(d.FactoryBin, started.ModTime(), started.ModTime()); err != nil {
					t.Fatal(err)
				}
			case "mtime":
				at := started.ModTime().Add(time.Second)
				if err := os.Chtimes(d.FactoryBin, at, at); err != nil {
					t.Fatal(err)
				}
			case "missing":
				if err := os.Remove(d.FactoryBin); err != nil {
					t.Fatal(err)
				}
			}
			if got := runnerBinaryChanged(d.FactoryBin, started); got != (change != "unchanged") {
				t.Fatalf("changed=%t for %s", got, change)
			}
		})
	}
}

func TestF4RunnerErrorRecordIsBoundedAndSanitized(t *testing.T) {
	s, _, _ := setup(t)
	for i := 0; i < 5; i++ {
		if err := RecordRunnerError(s.Brain, strings.Repeat("secret-backend-prompt", 1000), "secret-backend-prompt", "secret-backend-prompt"); err != nil {
			t.Fatal(err)
		}
	}
	record := runnerErrorFixture(t, s)
	if record["job_id"] != "" || record["phase"] != "loop" || record["code"] != "runner_failed" {
		t.Fatalf("%+v", record)
	}
	files, err := os.ReadDir(s.root())
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Name() != "runner-error.json" {
		t.Fatalf("diagnostics accumulated: %v", files)
	}
}

func TestF4RunnerExitWaitsForRecoveryBeforeUnlock(t *testing.T) {
	s, d, req := setup(t)
	runnerBinaryFixture(t, &d)
	_, _ = preparedAttempt(t, s, req, false)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	d.Backends["codex"] = backendFunc{
		inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) {
			if calls.Add(1) == 2 {
				close(entered)
				<-release
			}
			return RunResult{}, false, nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, d) }()
	waitRunnerSignal(t, entered)
	cancel()
	assertRunnerOwnsFlight(t, s, done)
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("%v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runner did not drain cancelled recovery")
	}
	unlock, err := store.Lock(s.Brain, "helper-runner")
	if err != nil {
		t.Fatal(err)
	}
	unlock()
}

func TestF4RunnerRecordsTimeoutBeforeRecoveryCommit(t *testing.T) {
	s, d, req := setup(t)
	j, _ := preparedAttempt(t, s, req, false)
	unlock, err := store.Lock(s.Brain, "helper-ledger")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	released := make(chan struct{})
	go func() {
		<-ctx.Done()
		// Let the expired read return and enter the fresh bounded commit.
		time.Sleep(50 * time.Millisecond)
		_ = unlock()
		close(released)
	}()
	if err := recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	<-released
	record := runnerErrorFixture(t, s)
	if record["job_id"] != j.ID || record["phase"] != "recovery" || record["code"] != "recovery_failed" {
		t.Fatalf("timeout was hidden by successful recovery commit: %+v", record)
	}
}
