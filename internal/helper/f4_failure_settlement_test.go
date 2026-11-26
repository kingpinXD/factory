package helper

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kingpinXD/factory/internal/toolcontract"
)

// Match the live round, including a durable control cancellation receipt and
// publication of the old unknown result before the runner was upgraded.
func f4PendingCancellation(t *testing.T) (Service, RunnerDeps, Request, Job, RunResult, *failureSettlementTestAuthority) {
	t.Helper()
	s, d, req, j, result, a := failureSettlementFixture(t, false)
	input := toolcontract.CancelInput{JobID: j.ID, Request: toolcontract.CancelRequest{Reason: "stop failed helper"}}
	witness, err := captureAdmissionFixture(t, s, admissionOriginal(t, s, "f4-cancel", "helper_cancel", input))
	if err != nil {
		t.Fatal(err)
	}
	admission := s
	admission.Authority = admissionFixtureAuthority{Authority: a, brain: s.Brain}
	if _, receipt, err := admission.AdmitControlCancellation(t.Context(), witness); err != nil || receipt.Cancellation != "requested" {
		t.Fatalf("control cancellation: %+v %v", receipt, err)
	}
	if err := s.transaction(t.Context(), true, func(db *ledger) error {
		r := db.Jobs[j.ID]
		q := r.Rounds[1]
		q.Stopped, q.Published, q.Delivered = true, true, true
		q.Result.ErrorText = ""
		if !nativeCancellationPending(r) || q.Phase != "turn_identified" || q.Ended || q.Result.ErrorCode != "cancel_requested" || q.Result.FailureSettlement != nil || len(r.ControlCancellations) != 1 {
			t.Fatalf("fixture differs from live state: %+v", q)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	j, err = s.Job(j.ID)
	if err != nil {
		t.Fatal(err)
	}
	d.Service = s
	return s, d, req, j, result, a
}

func TestF4PendingCancellationSettlesAfterAuthorityRetirement(t *testing.T) {
	s, d, req, j, result, a := f4PendingCancellation(t)
	// Qualification of a new coordinator can require settlement of this helper.
	// Settlement must use the retained attempt proof, not new-work admission.
	a.deny = true
	d.Backends["codex"] = backendFunc{run: func(context.Context, RunSpec, Sink) (RunResult, error) {
		t.Fatal("replayed failed turn")
		return RunResult{}, nil
	}, inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	ledgerPath := filepath.Join(s.root(), "ledger.json")
	before, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.transaction(t.Context(), false, func(db *ledger) error {
		r := db.Jobs[j.ID]
		t.Logf("nativeCancellationPending=%t knownFailureSettlement=%t admission error=%v", nativeCancellationPending(r), knownFailureSettlement(t.Context(), s, r.Job, r.Rounds[1], result), s.check(t.Context(), db, r.Job))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := recoverAttempt(t.Context(), d, j); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "cancelled" || got.FailureSettlement == nil {
		t.Fatalf("recovery returned without settlement: state=%s proof=%v ledger unchanged=%t err=%v", got.State, got.FailureSettlement, bytes.Equal(before, after), err)
	}
	if err := flush(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	got, err = s.Result(j.ID, 1)
	if err != nil || !got.Recovery.Stopped || !got.Recovery.DescendantsStopped || !got.Recovery.PublicationSettled || got.NextAction != "submit_fresh" {
		t.Fatalf("cancellation not settled: %+v %v", got, err)
	}
	if err := s.transaction(t.Context(), false, func(db *ledger) error {
		r := db.Jobs[j.ID]
		if !r.DispatchReleased || db.DispatchSlots[j.Scope.StepSlot] != "" || db.Reservations[req.OutputPath] != "" || r.Rounds[1].Ended || checkpointed(r.Rounds[1]) || len(r.ControlCancellations) != 1 {
			t.Error("settlement lost receipt, retained ownership, or forged completion")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestF4RetiredCancellationStillRequiresFailureProof(t *testing.T) {
	for _, kind := range []string{"invalid_proof", "wrong_turn", "fence_failed", "unreadable_thread"} {
		t.Run(kind, func(t *testing.T) {
			s, d, req, j, result, a := f4PendingCancellation(t)
			a.deny = true
			switch kind {
			case "invalid_proof":
				a.valid = false
			case "wrong_turn":
				result.TurnID = "foreign-turn"
			}
			d.Backends["codex"] = backendFunc{fence: func(context.Context, Job) error {
				if kind == "fence_failed" {
					return errors.New("death unconfirmed")
				}
				return nil
			}, inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) {
				if kind == "unreadable_thread" {
					return RunResult{ErrorCode: "codex_failure_thread_unreadable"}, false, errors.New("unreadable")
				}
				return result, true, nil
			}}
			if err := recoverAttempt(t.Context(), d, j); err != nil {
				t.Fatal(err)
			}
			if err := flush(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			got, err := s.Result(j.ID, 1)
			if err != nil || got.State != "unknown" || got.FailureSettlement != nil || got.Recovery.PublicationSettled {
				t.Fatalf("unverified cancellation escaped: %+v %v", got, err)
			}
			if err := s.transaction(t.Context(), false, func(db *ledger) error {
				r := db.Jobs[j.ID]
				if r.DispatchReleased || db.DispatchSlots[j.Scope.StepSlot] != j.ID || db.Reservations[req.OutputPath] != j.ID+":1" {
					t.Error("unproven cancellation released ownership")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestF4NonCancellationSettlementStillRequiresCurrentAuthority(t *testing.T) {
	s, d, _, j, result, a := failureSettlementFixture(t, false)
	a.deny = true
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(t.Context(), d, j); err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "unknown" || got.FailureSettlement != nil {
		t.Fatalf("new recovery admitted without authority: %+v %v", got, err)
	}
}
