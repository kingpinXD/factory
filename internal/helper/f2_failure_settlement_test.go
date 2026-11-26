package helper

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kingpinXD/factory/internal/toolcontract"
)

type failureSettlementTestAuthority struct {
	*stepTestAuthority
	job   Job
	ref   FailureSettlementRef
	valid bool
}

func (a *failureSettlementTestAuthority) ValidateFailureSettlementLocal(_ context.Context, j Job, ref FailureSettlementRef) error {
	if !a.valid || j.ID != a.job.ID || j.Generation != a.job.Generation || j.Round != a.job.Round || j.ConversationID != a.job.ConversationID || j.TurnID != a.job.TurnID || ref != a.ref {
		return ErrConflict
	}
	return nil
}

func failureSettlementFixture(t *testing.T, cancel bool) (Service, RunnerDeps, Request, Job, RunResult, *failureSettlementTestAuthority) {
	t.Helper()
	s, d, req, a := setupStep(t)
	req.Component = "implementor"
	req.OutputPath = filepath.Join(a.scope.OutputRoot, "implement.v1.md")
	j, result := preparedAttempt(t, s, req, false)
	auth := &failureSettlementTestAuthority{stepTestAuthority: a, job: j, ref: FailureSettlementRef{Path: filepath.Join(s.root(), "failure-settlement.json"), SHA256: digestBytes([]byte("observed fenced closed host failure"))}, valid: true}
	s.Authority = auth
	d.Service = s
	result.Outcome = "recovery_required"
	result.ErrorCode = "codex_helper_recovery_required"
	result.FailureSettlement = &auth.ref
	if err := s.transaction(context.Background(), true, func(db *ledger) error {
		r := db.Jobs[j.ID]
		setState(r, "unknown", "inspection_unconfirmed")
		if cancel {
			_, err := s.admitCancellationLocked(context.Background(), db, j.ID)
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s, d, req, j, result, auth
}

func TestF2FailureSettlementCancelReleasesStepAndOutput(t *testing.T) {
	s, d, req, j, result, _ := failureSettlementFixture(t, true)
	identified := false
	d.Backends["codex"] = backendFunc{run: func(context.Context, RunSpec, Sink) (RunResult, error) {
		t.Fatal("replayed old turn")
		return RunResult{}, nil
	}, inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, identified, nil }}
	fresh := req
	fresh.RequestKey = "fresh-after-failure"
	for i := 0; i < 3; i++ {
		if err := recoverAttempts(context.Background(), d); err != nil {
			t.Fatal(err)
		}
		got, err := s.Result(j.ID, 1)
		if err != nil || got.State != "unknown" || got.Recovery.PublicationSettled {
			t.Fatalf("unconfirmed inspection released attempt: %+v %v", got, err)
		}
		_, err = s.Submit(context.Background(), fresh)
		wantOccupied(t, err, j.ID, 1)
	}
	identified = true
	if err := recoverAttempts(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(context.Background(), fresh); err == nil {
		t.Fatal("released before terminal publication and delivery")
	}
	if err := flush(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "cancelled" || !got.Recovery.Stopped || !got.Recovery.DescendantsStopped || !got.Recovery.PublicationSettled || got.NextAction != "submit_fresh" || got.NextActionCode != "helper_cancel_settled_submit_fresh" {
		t.Fatalf("failure did not settle cancellation: %+v %v", got, err)
	}
	if _, err = s.Submit(context.Background(), fresh); err != nil {
		t.Fatalf("settled cancellation still owns step/output: %v", err)
	}
}

func TestF2FailureSettlementRequiresValidatedMatchingProof(t *testing.T) {
	for _, kind := range []string{"valid", "invalid_ref", "wrong_turn", "foreign_job", "forged_ref", "missing_authority", "thread_unreadable", "output_unreadable", "fence_failed"} {
		t.Run(kind, func(t *testing.T) {
			s, d, _, j, result, a := failureSettlementFixture(t, false)
			if kind == "invalid_ref" {
				a.valid = false
			}
			if kind == "wrong_turn" {
				result.TurnID = "foreign-turn"
			}
			if kind == "foreign_job" {
				a.job.ID = "foreign-job"
			}
			if kind == "forged_ref" {
				ref := *result.FailureSettlement
				ref.SHA256 = digestBytes([]byte("forged"))
				result.FailureSettlement = &ref
			}
			if kind == "missing_authority" {
				s.Authority = a.stepTestAuthority
				d.Service = s
			}
			d.Backends["codex"] = backendFunc{fence: func(context.Context, Job) error {
				if kind == "fence_failed" {
					return errors.New("process birth unconfirmed")
				}
				return nil
			}, inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) {
				if kind == "thread_unreadable" || kind == "output_unreadable" {
					result.ErrorCode = "codex_failure_" + kind
					return result, false, errors.New("inspection unavailable")
				}
				return result, true, nil
			}}
			if err := recoverAttempts(context.Background(), d); err != nil {
				t.Fatal(err)
			}
			got, err := s.Result(j.ID, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.transaction(context.Background(), false, func(db *ledger) error {
				q := db.Jobs[j.ID].Rounds[1]
				if q.Ended || checkpointed(q) {
					t.Error("host failure forged completed-turn checkpoint")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if kind == "valid" {
				if got.State != "recovery_required" || got.NextAction != "continue" || got.NextActionCode != "helper_failure_settled_continue" {
					t.Fatalf("valid failure held: %+v", got)
				}
				next, err := s.Continue(context.Background(), j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "explicit-new-turn", ExpectedRound: 1, Prompt: "recover recorded failure"})
				if err != nil || next.Round != 2 {
					t.Fatalf("explicit continuation unavailable: %+v %v", next, err)
				}
				jobs, err := s.Jobs()
				if err != nil {
					t.Fatal(err)
				}
				if err = s.transaction(context.Background(), false, func(db *ledger) error {
					if !admissible(db, db.Jobs[jobs[0].ID]) {
						t.Error("settled prior failure blocks new turn admission")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				if got.State != "unknown" || got.Recovery.PublicationSettled || got.NextAction != "wait" {
					t.Fatalf("unverified failure escaped: %+v", got)
				}
				if kind == "thread_unreadable" || kind == "output_unreadable" {
					if got.NextActionCode != "codex_failure_"+kind {
						t.Fatalf("lost actionable wait reason: %+v", got)
					}
				}
			}
		})
	}
}

func TestF2FailureCancellationCannotSkipUnreadableInspection(t *testing.T) {
	s, d, _, j, result, _ := failureSettlementFixture(t, false)
	s.FenceRuntime = func(context.Context, Job) error { return nil }
	if err := s.Cancel(context.Background(), j.ID, "operator_cancelled"); err != nil {
		t.Fatal(err)
	}
	d.Service = s
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) {
		result.ErrorCode = "codex_failure_thread_unreadable"
		return result, false, errors.New("thread unavailable")
	}}
	for i := 0; i < 2; i++ {
		if err := recoverAttempts(context.Background(), d); err != nil {
			t.Fatal(err)
		}
		if err := flush(context.Background(), d); err != nil {
			t.Fatal(err)
		}
		got, err := s.Result(j.ID, 1)
		if err != nil || got.State != "unknown" || got.Recovery.PublicationSettled || got.NextAction != "wait" || got.NextActionCode != "codex_failure_thread_unreadable" {
			t.Fatalf("cancel skipped inspection: %+v %v", got, err)
		}
	}
}

func TestF2FailureSettlementWaitsForDescendantPublication(t *testing.T) {
	s, d, _, j, result, _ := failureSettlementFixture(t, false)
	ctx := context.Background()
	if err := s.transaction(ctx, true, func(db *ledger) error { setState(db.Jobs[j.ID], "running", ""); return nil }); err != nil {
		t.Fatal(err)
	}
	child, err := s.SubmitManaged(ctx, j.ID, j.Generation, toolcontract.NestedSubmitInput{RequestKey: "child-before-host-failure", Component: "reviewer", Prompt: "inspect child"})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.transaction(ctx, true, func(db *ledger) error { setState(db.Jobs[j.ID], "unknown", "cancel_requested"); return nil }); err != nil {
		t.Fatal(err)
	}
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err = recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	if err = flush(ctx, d); err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "cancelled" || got.Recovery.DescendantsStopped || got.Recovery.PublicationSettled || got.NextAction != "wait" {
		t.Fatalf("unsettled child released parent: %+v %v", got, err)
	}
	if err = s.transaction(ctx, false, func(db *ledger) error {
		if db.Jobs[j.ID].DispatchReleased || db.DispatchSlots[j.Scope.StepSlot] != j.ID {
			t.Error("parent slot released while descendant unconfirmed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = s.Cancel(ctx, child.JobID, "parent_cancelled"); err != nil {
		t.Fatal(err)
	}
	if err = flush(ctx, d); err != nil {
		t.Fatal(err)
	}
	got, err = s.Result(j.ID, 1)
	if err != nil || !got.Recovery.DescendantsStopped || !got.Recovery.PublicationSettled || got.NextAction != "submit_fresh" {
		t.Fatalf("settled descendant did not release parent: %+v %v", got, err)
	}
}

func TestF2CancelledFailurePreservesPublishedOutputReservation(t *testing.T) {
	s, d, req, j, result, a := failureSettlementFixture(t, false)
	ctx := context.Background()
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Continue(ctx, j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "publish-on-second-round", ExpectedRound: 1, Prompt: "write corrected report"}); err != nil {
		t.Fatal(err)
	}
	d.Backends["codex"] = backendFunc{run: func(ctx context.Context, spec RunSpec, sink Sink) (RunResult, error) {
		if err := os.WriteFile(spec.OutputPath, []byte("## Result\nPublished report.\n"), 0600); err != nil {
			return RunResult{}, err
		}
		return recordCodexTurn(ctx, spec, sink)
	}}
	runBounded(t, d)
	second, err := s.Result(j.ID, 2)
	if err != nil || second.State != "completed" || second.OutputFile != req.OutputPath {
		t.Fatalf("second round did not publish first reservation: %+v %v", second, err)
	}
	if _, err = s.Continue(ctx, j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "third-round-fails", ExpectedRound: 2, Prompt: "revise report", OutputPath: filepath.Join(a.scope.OutputRoot, "implement.v2.md")}); err != nil {
		t.Fatal(err)
	}
	if err = s.transaction(ctx, true, func(db *ledger) error {
		r := db.Jobs[j.ID]
		r.Rounds[3].Phase = "launch_attempted"
		setState(r, "running", "")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	j, err = s.Job(j.ID)
	if err != nil {
		t.Fatal(err)
	}
	result, err = beginTurn(ctx, RunSpec{Job: j}, journalSink{service: s, job: j})
	if err != nil {
		t.Fatal(err)
	}
	j, err = s.Job(j.ID)
	if err != nil {
		t.Fatal(err)
	}
	a.job = j
	result.Outcome = "recovery_required"
	result.ErrorCode = "codex_helper_recovery_required"
	result.FailureSettlement = &a.ref
	if err = s.transaction(ctx, true, func(db *ledger) error { _, err := s.admitCancellationLocked(ctx, db, j.ID); return err }); err != nil {
		t.Fatal(err)
	}
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err = recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	if err = flush(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err = s.transaction(ctx, false, func(db *ledger) error {
		if !db.Jobs[j.ID].DispatchReleased || db.Reservations[req.OutputPath] != j.ID+":1" {
			t.Error("published output ownership was lost through an earlier unpublished round")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestF2LateFailureInspectionCannotReviveCancelledJob(t *testing.T) {
	s, d, _, j, result, _ := failureSettlementFixture(t, true)
	ctx := context.Background()
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	if err := finish(ctx, s, j, result, nil, nil, "", true); err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "cancelled" {
		t.Fatalf("late inspection revived cancelled job: %+v %v", got, err)
	}
}

func TestF2FailureContinueWaitsForDescendants(t *testing.T) {
	s, d, _, j, result, _ := failureSettlementFixture(t, false)
	ctx := context.Background()
	if err := s.transaction(ctx, true, func(db *ledger) error { setState(db.Jobs[j.ID], "running", ""); return nil }); err != nil {
		t.Fatal(err)
	}
	child, err := s.SubmitManaged(ctx, j.ID, j.Generation, toolcontract.NestedSubmitInput{RequestKey: "child-before-recovery", Component: "reviewer", Prompt: "inspect child"})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.transaction(ctx, true, func(db *ledger) error { setState(db.Jobs[j.ID], "unknown", "inspection_unconfirmed"); return nil }); err != nil {
		t.Fatal(err)
	}
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err = recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "recovery_required" || got.NextAction != "wait" || got.NextActionCode != "helper_children_unsettled" {
		t.Fatalf("continue advised with live descendant: %+v %v", got, err)
	}
	if err = s.Cancel(ctx, child.JobID, "parent_recovery"); err != nil {
		t.Fatal(err)
	}
	got, err = s.Result(j.ID, 1)
	if err != nil || got.NextAction != "continue" {
		t.Fatalf("settled descendant blocks recovery: %+v %v", got, err)
	}
	if _, err = s.Continue(ctx, j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "continue-after-child", ExpectedRound: 1, Prompt: "recover", AcknowledgedChildren: []string{child.JobID}}); err != nil {
		t.Fatalf("advised continuation rejected: %v", err)
	}
}

func TestF2PreTurnContract2CancellationRetainsFencePath(t *testing.T) {
	for _, conversation := range []bool{false, true} {
		t.Run(fmt.Sprint(conversation), func(t *testing.T) {
			s, _, req, _ := setupStep(t)
			accepted := mustSubmit(t, s, req)
			ctx := context.Background()
			if err := s.transaction(ctx, true, func(db *ledger) error {
				r := db.Jobs[accepted.JobID]
				r.Rounds[1].Phase = "launch_attempted"
				setState(r, "running", "")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			j, err := s.Job(accepted.JobID)
			if err != nil {
				t.Fatal(err)
			}
			sink := journalSink{service: s, job: j}
			if err = sink.Record(ctx, EventProcessOwned, map[string]string{"pid": "42", "process_group": "42", "start_identity": "owned-test"}); err != nil {
				t.Fatal(err)
			}
			if conversation {
				if err = sink.Record(ctx, EventConversationRecorded, map[string]string{"conversation_id": "thread-before-turn"}); err != nil {
					t.Fatal(err)
				}
			}
			fences := 0
			s.FenceRuntime = func(context.Context, Job) error { fences++; return nil }
			if err = s.Cancel(ctx, j.ID, "cancel_before_turn"); err != nil {
				t.Fatal(err)
			}
			got, err := s.Result(j.ID, 1)
			if err != nil || got.State != "cancelled" || fences != 1 {
				t.Fatalf("pre-turn cancel held: %+v fences=%d %v", got, fences, err)
			}
		})
	}
}
