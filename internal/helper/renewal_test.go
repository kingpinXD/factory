package helper

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/toolcontract"
)

func renewalFixture(t *testing.T) (Service, Job, *failureSettlementTestAuthority) {
	t.Helper()
	s, d, _, j, result, auth := failureSettlementFixture(t, false)
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(t.Context(), d, j); err != nil {
		t.Fatal(err)
	}
	return s, j, auth
}
func TestHelperRenewalQuiescentFailurePreservesLedger(t *testing.T) {
	for _, published := range []bool{false, true} {
		t.Run(map[bool]string{false: "untouched_notification", true: "delivered_notification"}[published], func(t *testing.T) {
			s, j, _ := renewalFixture(t)
			if err := s.transaction(t.Context(), true, func(db *ledger) error {
				q := db.Jobs[j.ID].Rounds[1]
				q.Published = published
				q.Delivered = published
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(s.root(), "ledger.json")
			before, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.CheckRenewal(t.Context(), j.ID); err != nil {
				t.Fatal(err)
			}
			after, err := os.ReadFile(name)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("renewal changed ledger", err)
			}
			result, err := s.Result(j.ID, 1)
			if err != nil || result.Recovery.PublicationSettled || result.NextAction != "continue" {
				t.Fatalf("renewal changed final-publication semantics: %+v %v", result, err)
			}
		})
	}
}
func TestHelperRenewalRejectsUnsettledEvidence(t *testing.T) {
	for _, kind := range []string{"missing_proof", "invalid_proof", "wrong_turn", "wrong_generation", "not_stopped", "unknown", "running", "conflicted", "output_file", "output_hash", "published_only", "delivered_only", "escalation_published_only", "escalation_delivered_only", "historical_partial", "pending_output", "child_recovery", "child_running", "child_unpublished", "child_state_mismatch", "missing_round", "state_mismatch"} {
		t.Run(kind, func(t *testing.T) {
			s, j, a := renewalFixture(t)
			if kind == "invalid_proof" {
				a.valid = false
			}
			if strings.HasPrefix(kind, "child_") {
				if err := s.transaction(t.Context(), true, func(db *ledger) error {
					setState(db.Jobs[j.ID], "running", "")
					db.Jobs[j.ID].Rounds[1].Stopped = false
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				child, err := s.SubmitManaged(t.Context(), j.ID, j.Generation, toolcontract.NestedSubmitInput{RequestKey: "renewal-child", Component: "reviewer", Prompt: "inspect"})
				if err != nil {
					t.Fatal(err)
				}
				if err = s.transaction(t.Context(), true, func(db *ledger) error {
					setState(db.Jobs[j.ID], "recovery_required", "")
					db.Jobs[j.ID].Rounds[1].Stopped = true
					if kind == "child_state_mismatch" {
						child := db.Jobs[child.JobID]
						setState(child, "failed", "")
						child.Rounds[1].Stopped = true
						child.Rounds[1].Published = true
						child.Rounds[1].Delivered = true
					}
					if kind == "child_unpublished" {
						r := db.Jobs[child.JobID]
						setState(r, "cancelled", "")
						r.Rounds[1].Stopped = true
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Direct corruption is kept local to the locked check so ledger shape validation
			// cannot hide which readiness predicate rejects it.
			err := s.transaction(t.Context(), false, func(db *ledger) error {
				r := db.Jobs[j.ID]
				q := r.Rounds[1]
				switch kind {
				case "pending_output":
					db.PendingControlOutputs = map[string]string{q.Output: "pending"}
					db.ControlOutputs = map[string][]controlOutputHistory{"pending": {{Path: q.Output}}}
				case "child_state_mismatch":
					for _, child := range db.Jobs {
						if child.Job.Request.ParentJobID == j.ID {
							child.Job.State = "running"
						}
					}
				case "child_recovery":
					for _, child := range db.Jobs {
						if child.Job.Request.ParentJobID == j.ID {
							setState(child, "recovery_required", "")
							child.Rounds[1].Stopped = true
							child.Rounds[1].Published = true
							child.Rounds[1].Delivered = true
						}
					}
				case "missing_proof":
					q.Result.FailureSettlement = nil
				case "wrong_turn":
					q.Result.TurnID = "foreign-turn"
				case "wrong_generation":
					q.JobGeneration++
				case "not_stopped":
					q.Stopped = false
				case "unknown":
					setState(r, "unknown", "")
				case "running":
					setState(r, "running", "")
				case "conflicted":
					q.Conflicted = true
				case "output_file":
					q.Result.OutputFile = q.Output
				case "output_hash":
					q.Result.OutputSHA256 = strings.Repeat("a", 64)
				case "published_only":
					q.Published = true
				case "delivered_only":
					q.Delivered = true
				case "escalation_published_only":
					q.EscalationPublished = true
				case "escalation_delivered_only":
					q.EscalationDelivered = true
				case "historical_partial":
					copy := *q
					copy.Result.Round = 2
					copy.Result.State = "cancelled"
					copy.Result.Outcome = "cancelled"
					copy.Published = true
					copy.Delivered = true
					r.Rounds[2] = &copy
					r.Job.Round = 2
					r.Job.Generation++
					r.Job.State = "cancelled"
					q.Published = true
				case "missing_round":
					delete(r.Rounds, 1)
				case "state_mismatch":
					r.Job.State = "completed"
				}
				return s.checkRenewalLocked(t.Context(), db, r)
			})
			if err == nil {
				t.Fatal("renewal accepted", kind)
			}
			if kind == "child_recovery" && !strings.Contains(err.Error(), "child requires explicit recovery") {
				t.Fatal("child recovery rejected by wrong guard", err)
			}
			if kind == "pending_output" && !strings.Contains(err.Error(), "managed output publication is pending") {
				t.Fatal("pending output rejected by wrong guard", err)
			}
			if kind == "historical_partial" && (!strings.Contains(err.Error(), "round 1") || !strings.Contains(err.Error(), "notification publication is incomplete")) {
				t.Fatal("historical test rejected by wrong guard", err)
			}
		})
	}
}
func TestHelperRenewalAcceptsStoppedPublishedTerminal(t *testing.T) {
	s, j, _ := renewalFixture(t)
	if err := s.transaction(t.Context(), true, func(db *ledger) error {
		r := db.Jobs[j.ID]
		setState(r, "cancelled", "")
		q := r.Rounds[1]
		q.Published = true
		q.Delivered = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckRenewal(t.Context(), j.ID); err != nil {
		t.Fatal(err)
	}
}

func TestHelperRenewalAcceptsValidatedUnpublishedPartialOutput(t *testing.T) {
	s, j, _ := renewalFixture(t)
	if err := os.WriteFile(j.Request.OutputPath, []byte("unpublished partial output covered by the failure settlement"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckRenewal(t.Context(), j.ID); err != nil {
		t.Fatal(err)
	}
}

// Already admitted generations can retain a stopped, unpublished recovery notice.
func TestHelperRenewalAcceptsQuiescentHistoricalRounds(t *testing.T) {
	for _, state := range []string{"recovery_required", "blocked"} {
		t.Run(state, func(t *testing.T) {
			s, j, _ := renewalFixture(t)
			if err := s.transaction(t.Context(), true, func(db *ledger) error {
				r := db.Jobs[j.ID]
				q := r.Rounds[1]
				q.Result.State = state
				if state == "blocked" {
					q.Result.Outcome = ""
				}
				copy := *q
				copy.Result.Round = 2
				copy.Result.State = "cancelled"
				copy.Result.Outcome = "cancelled"
				copy.JobGeneration++
				copy.Published = true
				copy.Delivered = true
				r.Rounds[2] = &copy
				r.Job.Round = 2
				r.Job.Generation++
				r.Job.State = "cancelled"
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.CheckRenewal(t.Context(), j.ID); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHelperRenewalAfterActualChildResume(t *testing.T) {
	for _, mode := range []string{"yield", "release"} {
		t.Run(mode, func(t *testing.T) {
			s, _, _, _, id := completedFanoutRetryFixture(t, mode)
			if err := s.transaction(t.Context(), false, func(db *ledger) error {
				r := db.Jobs[id]
				old := r.Rounds[1]
				if r.Job.Round != 2 || r.Job.State != "completed" || old.Result.State != "waiting_children" || old.Published || old.Delivered || !supersededChildRound(db, r, 1, old) {
					t.Fatal("fixture did not retain genuine superseded child round")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(s.root(), "ledger.json")
			before, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.CheckRenewal(t.Context(), id); err != nil {
				t.Fatal("healthy parent history blocks renewal", err)
			}
			after, err := os.ReadFile(name)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("renewal changed parent history", err)
			}
			for _, fault := range []string{"old_end", "old_checkpoint", "old_release", "child_delivery", "partial_notification", "pending_output"} {
				t.Run(fault, func(t *testing.T) {
					err := s.transaction(t.Context(), false, func(db *ledger) error {
						r := db.Jobs[id]
						old := r.Rounds[1]
						switch fault {
						case "old_end":
							old.Ended = false
						case "old_checkpoint":
							delete(old.Evidence, EventPersistedTurnVerified+":turn_id")
						case "old_release":
							old.Yield = false
							old.ChildRelease = nil
						case "child_delivery":
							db.Jobs[old.Children[0]].Rounds[1].Delivered = false
						case "partial_notification":
							old.Published = true
						case "pending_output":
							old.Output = filepath.Join(r.Job.Scope.OutputRoot, "pending-old-output.md")
							db.PendingControlOutputs = map[string]string{old.Output: "pending"}
							db.ControlOutputs = map[string][]controlOutputHistory{"pending": {{Path: old.Output}}}
						}
						return s.checkRenewalLocked(t.Context(), db, r)
					})
					if err == nil {
						t.Fatal("renewal accepted unsettled superseded round", fault)
					}
					if fault == "partial_notification" && !strings.Contains(err.Error(), "notification publication is incomplete") {
						t.Fatal("notification rejected by wrong guard", err)
					}
					if fault == "pending_output" && !strings.Contains(err.Error(), "managed output publication is pending") {
						t.Fatal("output rejected by wrong guard", err)
					}
				})
			}
		})
	}
}
