package helper

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF11QuiescentFailureAllowsLifecycleAndSameJobContinuation(t *testing.T) {
	for _, kind := range []string{events.KindStart, events.KindEnd} {
		t.Run(kind, func(t *testing.T) {
			s, j, _ := renewalFixture(t)
			before := fenceAdmissionLedger(t, s)
			called := false
			output := filepath.Join(j.Scope.OutputRoot, "planner.md")
			_, err := s.WithUnmanagedEvent(t.Context(), j.Scope.WorkID, kind, output, func() (events.Event, error) { called = true; return events.Event{Kind: kind}, nil })
			if err != nil || !called {
				t.Fatalf("quiescent lifecycle refused: %T %v callback=%v", err, err, called)
			}
			if !bytes.Equal(before, fenceAdmissionLedger(t, s)) {
				t.Fatal("lifecycle changed helper ledger")
			}
			next, err := s.Continue(t.Context(), j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "f11-continue", ExpectedRound: 1, Prompt: "continue the same helper"})
			if err != nil || next.JobID != j.ID || next.Round != 2 {
				t.Fatalf("same job cannot continue: %+v %v", next, err)
			}
			if err = s.transaction(t.Context(), false, func(db *ledger) error {
				r := db.Jobs[j.ID]
				if r.Rounds[1].Output != r.Rounds[2].Output || db.Reservations[r.Rounds[1].Output] != j.ID+":1" {
					t.Error("continuation lost reservation")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestF11LifecycleRejectsUnsettledFailure(t *testing.T) {
	for _, fault := range []string{"missing_proof", "invalid_proof", "not_stopped", "published_only", "escalation_pending", "running", "child", "other_job", "reserved", "hardlink", "symlink", "closed"} {
		t.Run(fault, func(t *testing.T) {
			s, j, a := renewalFixture(t)
			output := ""
			if fault == "invalid_proof" {
				a.valid = false
			}
			if fault == "child" {
				if err := s.transaction(t.Context(), true, func(db *ledger) error {
					r := db.Jobs[j.ID]
					setState(r, "running", "")
					r.Rounds[1].Stopped = false
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SubmitManaged(t.Context(), j.ID, j.Generation, toolcontract.NestedSubmitInput{RequestKey: "f11-child", Component: "reviewer", Prompt: "inspect"}); err != nil {
					t.Fatal(err)
				}
			}
			if fault == "other_job" {
				a.step(StepBasis{EntryRef: "work1#2"})
				req := j.Request
				req.RequestKey = "f11-other"
				req.Component = "reviewer"
				req.OutputPath = ""
				if _, err := s.Submit(t.Context(), req); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.transaction(t.Context(), true, func(db *ledger) error {
				r := db.Jobs[j.ID]
				q := r.Rounds[1]
				switch fault {
				case "missing_proof":
					q.Result.FailureSettlement = nil
				case "not_stopped":
					q.Stopped = false
				case "published_only":
					q.Published = true
				case "escalation_pending":
					q.EscalationPublished = true
				case "running":
					setState(r, "running", "")
				case "child":
					setState(r, "recovery_required", "")
					q.Stopped = true
				case "closed":
					db.Blocks[j.Scope.WorkID] = "f11 closed"
				}
				if fault == "reserved" || fault == "hardlink" || fault == "symlink" {
					output = q.Output
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if fault == "hardlink" || fault == "symlink" {
				if err := os.WriteFile(output, []byte("reserved"), 0600); err != nil {
					t.Fatal(err)
				}
				alias := filepath.Join(j.Scope.OutputRoot, "alias.md")
				var err error
				if fault == "hardlink" {
					err = os.Link(output, alias)
				} else {
					err = os.Symlink(output, alias)
				}
				if err != nil {
					t.Fatal(err)
				}
				output = alias
			}
			before := fenceAdmissionLedger(t, s)
			called := false
			_, err := s.WithUnmanagedEvent(t.Context(), j.Scope.WorkID, events.KindStart, output, func() (events.Event, error) { called = true; return events.Event{}, nil })
			if err == nil || called {
				t.Fatalf("unsafe lifecycle allowed: %v callback=%v", err, called)
			}
			var busy *ManagedLifecycleBusyError
			if fault != "reserved" && fault != "hardlink" && fault != "symlink" && fault != "closed" && !errors.As(err, &busy) {
				t.Fatalf("wrong refusal: %T %v", err, err)
			}
			if !bytes.Equal(before, fenceAdmissionLedger(t, s)) {
				t.Fatal("refusal changed ledger")
			}
		})
	}
}

func TestF11LifecycleBusyReportsWorkState(t *testing.T) {
	s, _, req := setupCodex(t)
	accepted, err := s.Submit(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := store.ReadIndex(s.Brain)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = events.Append(store.EventsPath(ix[req.WorkID].Dir), events.Event{Kind: events.KindTransition, From: "exploring", To: "rechecking"}); err != nil {
		t.Fatal(err)
	}
	_, err = s.WithUnmanagedEvent(t.Context(), req.WorkID, events.KindStart, "", func() (events.Event, error) { t.Fatal("busy callback"); return events.Event{}, nil })
	var busy *ManagedLifecycleBusyError
	if !errors.As(err, &busy) || busy.JobID != accepted.JobID || busy.WorkID != req.WorkID || busy.WorkState != "rechecking" || busy.Error() != "managed lifecycle belongs to the runner" {
		t.Fatalf("missing busy facts: %+v %v", busy, err)
	}
}

func TestF11InactiveStepContinuationNamesExistingJob(t *testing.T) {
	for _, path := range []string{"capture", "continue", "new_round"} {
		t.Run(path, func(t *testing.T) {
			s, j, a := renewalFixture(t)
			inactive := &InactiveStepError{WorkID: j.Scope.WorkID, WorkState: "rechecking", Component: j.Request.Component}
			req := ContinueRequest{SchemaVersion: 1, RequestKey: "f11-step", ExpectedRound: 1, Prompt: "continue", AcknowledgedChildren: []string{}}
			var err error
			if path == "new_round" {
				s.Authority = f11NewRoundAuthority{failureSettlementTestAuthority: a, cause: inactive}
			} else {
				a.stepErr = inactive
			}
			if path == "capture" {
				_, err = captureAdmissionFixture(t, s, admissionOriginal(t, s, "f11-capture", "helper_continue", toolcontract.ContinueInput{JobID: j.ID, Request: req}))
			} else {
				_, err = s.Continue(t.Context(), j.ID, req)
			}
			var got *InactiveStepError
			if !errors.As(err, &got) || got.JobID != j.ID || got.Round != 1 || got.WorkID != j.Scope.WorkID || got.WorkState != "rechecking" || got.Error() != "work phase has no root helper: rechecking" {
				t.Fatalf("missing continuation facts: %+v %v", got, err)
			}
			if inactive.JobID != "" || inactive.Round != 0 {
				t.Fatal("mutated authority error")
			}
		})
	}
}

type f11NewRoundAuthority struct {
	*failureSettlementTestAuthority
	cause error
}

func (a f11NewRoundAuthority) CheckNewRound(context.Context, Job) error { return a.cause }

func TestF11QuiescentChildCannotAuthorizeLifecycle(t *testing.T) {
	s, j, a := renewalFixture(t)
	if err := s.transaction(t.Context(), true, func(db *ledger) error {
		r := db.Jobs[j.ID]
		setState(r, "running", "")
		r.Rounds[1].Stopped = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	child, err := s.SubmitManaged(t.Context(), j.ID, j.Generation, toolcontract.NestedSubmitInput{RequestKey: "f11-only-child", Component: "reviewer", Prompt: "inspect"})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.transaction(t.Context(), true, func(db *ledger) error {
		root := db.Jobs[j.ID]
		setState(root, "cancelled", "")
		q := root.Rounds[1]
		q.Stopped = true
		q.Published = true
		q.Delivered = true
		r := db.Jobs[child.JobID]
		setState(r, "recovery_required", "")
		r.Job.ConversationID = "child-conversation"
		r.Job.TurnID = "child-turn"
		q = r.Rounds[1]
		q.Stopped = true
		q.Result.ConversationID = r.Job.ConversationID
		q.Result.TurnID = r.Job.TurnID
		q.Result.FailureSettlement = &a.ref
		a.job = r.Job
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = s.CheckRenewal(t.Context(), child.JobID); err != nil {
		t.Fatal("child is not quiescent", err)
	}
	_, err = s.WithUnmanagedEvent(t.Context(), j.Scope.WorkID, events.KindStart, "", func() (events.Event, error) { t.Fatal("child authorized lifecycle"); return events.Event{}, nil })
	var busy *ManagedLifecycleBusyError
	if !errors.As(err, &busy) || busy.JobID != child.JobID {
		t.Fatalf("wrong child refusal: %+v %v", busy, err)
	}
}
