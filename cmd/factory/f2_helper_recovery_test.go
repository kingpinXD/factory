package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
)

type f2RecoveryContainment struct{}

func (f2RecoveryContainment) Prepare(context.Context, codex.Owner) (codex.RemoteEnvironment, error) {
	return codex.RemoteEnvironment{}, errors.New("must not launch")
}
func (f2RecoveryContainment) Check(context.Context, codex.Owner) error   { return nil }
func (f2RecoveryContainment) Fence(context.Context, codex.Owner) error   { return nil }
func (f2RecoveryContainment) Promote(context.Context, codex.Owner) error { return nil }

type f2RecoveryReader struct {
	model, effort string
	methods       []string
}

func (r *f2RecoveryReader) Call(_ context.Context, method string, _ any, result any) error {
	r.methods = append(r.methods, method)
	var value any
	switch method {
	case "thread/read":
		value = map[string]any{"thread": map[string]any{"id": "offline-thread", "model": r.model, "reasoningEffort": r.effort, "modelProvider": "openai"}}
	case "thread/turns/list":
		value = map[string]any{"data": []any{map[string]any{"id": "offline-turn", "status": "inProgress", "items": []any{}}}}
	default:
		return fmt.Errorf("observer attempted inference: %s", method)
	}
	data, _ := json.Marshal(value)
	return json.Unmarshal(data, result)
}

func f2GoneProcess(t *testing.T) codex.ProcessIdentity {
	t.Helper()
	child := exec.Command("/bin/sh", "-c", "read done")
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	input, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = input.Close(); _ = child.Process.Kill() })
	identity, err := codex.CaptureProcess(child.Process.Pid)
	_ = input.Close()
	_ = child.Wait()
	if err != nil {
		t.Fatal(err)
	}
	return identity
}

func TestF2NativeHelperRecordedFailureRecovery(t *testing.T) {
	if os.Getenv("FACTORY_ISOLATED_TEST") == "" {
		t.Parallel()
	}
	for _, cancelled := range []bool{true, false} {
		t.Run(fmt.Sprint("cancel=", cancelled), func(t *testing.T) {
			if isolatedParallelTest(t) {
				return
			}
			service, job := f1BoundHelper(t)
			if _, ok := service.Authority.(helper.FailureSettlementAuthority); !ok {
				t.Fatal("NativeAuthority cannot validate recorded helper failure settlement")
			}
			process := f2GoneProcess(t)
			attemptPath := filepath.Join(store.Factory(service.Brain), "helpers/runs", job.ID, "1", "codex.json")
			var attempt map[string]any
			if err := store.ReadJSON(attemptPath, &attempt); err != nil {
				t.Fatal(err)
			}
			attempt["process"], attempt["output"] = process, job.Request.OutputPath
			attempt["closed"], attempt["fenced"] = true, true
			attempt["failure"] = map[string]any{"stage": "tool_factory_helper", "kind": "operation_failed", "protocol": map[string]any{}}
			if err := store.WriteJSON(attemptPath, attempt); err != nil {
				t.Fatal(err)
			}
			// F1's active helper fixture has no journal because its tests only use tools.
			// Add the actual acknowledged first-turn identities, without an end/checkpoint.
			ledgerPath := filepath.Join(store.Factory(service.Brain), "helpers/ledger.json")
			var ledger map[string]any
			if err := store.ReadJSON(ledgerPath, &ledger); err != nil {
				t.Fatal(err)
			}
			rec := ledger["jobs"].(map[string]any)[job.ID].(map[string]any)
			rec["job"].(map[string]any)["state"] = "unknown"
			round := rec["rounds"].(map[string]any)["1"].(map[string]any)
			round["phase"] = helper.EventTurnIdentified
			round["result"].(map[string]any)["state"] = "unknown"
			round["result"].(map[string]any)["outcome"] = "unknown"
			round["result"].(map[string]any)["conversation_id"] = job.ConversationID
			round["result"].(map[string]any)["turn_id"] = job.TurnID
			round["evidence"] = map[string]string{
				helper.EventProcessOwned + ":pid":                     fmt.Sprint(process.PID),
				helper.EventProcessOwned + ":start_identity":          process.Birth,
				helper.EventProcessOwned + ":process_group":           fmt.Sprint(process.Group),
				helper.EventConversationRecorded + ":conversation_id": job.ConversationID,
				helper.EventTurnRequested + ":recorded":               "true",
				helper.EventTurnIdentified + ":turn_id":               job.TurnID,
			}
			if err := store.WriteJSON(ledgerPath, ledger); err != nil {
				t.Fatal(err)
			}
			reader := &f2RecoveryReader{model: job.Route.Model, effort: job.Route.Effort}
			readable := false
			backend := &codex.Backend{Brain: service.Brain, Containment: f2RecoveryContainment{}, HelperObserver: func(context.Context, helper.Job) (codex.Caller, func(), error) {
				if !readable {
					return nil, nil, errors.New("offline thread unavailable")
				}
				return reader, nil, nil
			}}
			service.FenceRuntime = backend.Fence
			if cancelled {
				if err := service.Cancel(t.Context(), job.ID, "stop failed explorer"); err != nil {
					t.Fatal(err)
				}
			}
			deps := helper.RunnerDeps{Service: service, FactoryBin: os.Args[0], Notify: func(context.Context, helper.Job, helper.RoundResult) error { return nil }, Backends: map[string]helper.Backend{"codex": controlBackend{fence: backend.Fence, inspect: backend.Inspect, run: func(context.Context, helper.RunSpec, helper.Sink) (helper.RunResult, error) {
				t.Fatal("old turn replayed")
				return helper.RunResult{}, nil
			}}}}
			tick := func() {
				t.Helper()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				runDeps := deps
				stopOnNotification := !readable || !cancelled
				notified := false
				if stopOnNotification {
					want := "unknown"
					if readable {
						want = "recovery_required"
					}
					runDeps.Notify = func(_ context.Context, notifiedJob helper.Job, result helper.RoundResult) error {
						if notifiedJob.ID != job.ID || result.State != want {
							t.Fatalf("unexpected recovery notification: %+v %+v", notifiedJob, result)
						}
						notified = true
						cancel()
						return nil
					}
				}
				if err := helper.Run(ctx, runDeps); err != nil && !(notified && errors.Is(err, context.Canceled)) {
					t.Fatal(err)
				}
				if stopOnNotification && !notified {
					t.Fatal("runner stopped before recovery notification")
				}
			}
			tick()
			held, err := service.Result(job.ID, 1)
			if err != nil || held.State != "unknown" || held.Recovery == nil || held.Recovery.PublicationSettled {
				t.Fatalf("unreadable provider settled failure: %+v %v", held, err)
			}
			fresh := job.Request
			fresh.RequestKey = "f2-fresh"
			var occupied *helper.DispatchOccupiedError
			if _, err := service.Submit(t.Context(), fresh); !errors.As(err, &occupied) {
				t.Fatalf("same-step submit not held: %v", err)
			}
			readable = true
			tick()
			got, err := service.Result(job.ID, 1)
			if err != nil {
				t.Fatal(err)
			}
			if cancelled {
				if got.State != "cancelled" || got.Recovery == nil || !got.Recovery.Stopped || !got.Recovery.DescendantsStopped || !got.Recovery.PublicationSettled {
					t.Fatalf("cancel did not settle: %+v", got)
				}
				next, err := service.Submit(t.Context(), fresh)
				if err != nil || next.JobID == job.ID {
					t.Fatalf("fresh same-step submit failed: %+v %v", next, err)
				}
			} else {
				if got.State != "recovery_required" || got.FailureSettlement == nil {
					t.Fatalf("known failure cannot continue: %+v", got)
				}
				next, err := service.Continue(t.Context(), job.ID, helper.ContinueRequest{SchemaVersion: 1, RequestKey: "f2-continue", ExpectedRound: 1, Prompt: "Recover from the failed tool call"})
				if err != nil || next.Round != 2 {
					t.Fatalf("explicit continuation failed: %+v %v", next, err)
				}
			}
			if len(reader.methods) != 2 || reader.methods[0] != "thread/read" || reader.methods[1] != "thread/turns/list" {
				t.Fatalf("unexpected observer calls: %v", reader.methods)
			}
			if _, err := os.Lstat(job.Request.OutputPath); !os.IsNotExist(err) {
				t.Fatalf("failure created output: %v", err)
			}
		})
	}
}
