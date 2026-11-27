package helper

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF9AdmissionHistorySurvivesTwoContinues(t *testing.T) {
	s, d, req, a := setupStep(t)
	ctx := context.Background()
	submit, err := captureAdmissionFixture(t, s, admissionOriginal(t, s, "submit", "helper_submit", req))
	if err != nil {
		t.Fatal(err)
	}
	first := mustSubmit(t, s, req)
	_, initial, err := s.LookupControlAdmission(ctx, submit)
	if err != nil {
		t.Fatal(err)
	}
	witnesses := []controlrecord.ImmutableRef{submit}
	receipts := []ControlAdmissionReceipt{initial}
	d.Backends["codex"] = backendFunc{run: recordCodexTurn}
	for round := 1; round <= 2; round++ {
		runBounded(t, d)
		previous := "work1#1"
		entry := "work1#8"
		key := "continue-two"
		if round == 2 {
			previous = "work1#8"
			entry = "work1#19"
			key = "continue-three"
		}
		a.step(StepBasis{EntryRef: entry, ContinuationOf: previous})
		in := toolcontract.ContinueInput{JobID: first.JobID, Request: ContinueRequest{SchemaVersion: 1, RequestKey: key, ExpectedRound: round, Prompt: "next round", AcknowledgedChildren: []string{}}}
		witness, e := captureAdmissionFixture(t, s, admissionOriginal(t, s, key, "helper_continue", in))
		if e != nil {
			t.Fatal(e)
		}
		if _, e = s.Continue(ctx, first.JobID, in.Request); e != nil {
			t.Fatal(e)
		}
		_, receipt, e := s.LookupControlAdmission(ctx, witness)
		if e != nil {
			t.Fatal(e)
		}
		witnesses = append(witnesses, witness)
		receipts = append(receipts, receipt)
	}
	job, err := s.Job(first.JobID)
	if err != nil || job.Generation != 3 || job.Round != 3 {
		t.Fatal(job, err)
	}
	for i, witness := range witnesses {
		_, receipt, e := s.LookupControlAdmission(ctx, witness)
		if e != nil || !reflect.DeepEqual(receipt, receipts[i]) {
			t.Fatalf("historical generation %d admission changed: %v", i+1, e)
		}
	}
}

func f9CorrectedContinueFixture(t *testing.T) (Service, UnadmittedControlRequest, string, controlrecord.ImmutableRef) {
	t.Helper()
	s, d, req, job, result, auth := failureSettlementFixture(t, false)
	ctx := context.Background()
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(ctx, d, job); err != nil {
		t.Fatal(err)
	}
	bad := ContinueRequest{SchemaVersion: 1, RequestKey: "same-key-corrected", ExpectedRound: 1, Prompt: "recover", AcknowledgedChildren: []string{}, OutputPath: filepath.Join(filepath.Dir(req.OutputPath), "implement.v2.md")}
	original := admissionOriginal(t, s, "refused", "helper_continue", toolcontract.ContinueInput{JobID: job.ID, Request: bad})
	witness, err := captureAdmissionFixture(t, s, original)
	if err != nil {
		t.Fatal(err)
	}
	enrollment, seal := admissionEnrollmentFixture(t, s, witness)
	s.Authority = auth
	_, err = s.Continue(ctx, job.ID, bad)
	var input *toolcontract.ToolInputError
	if !errors.As(err, &input) {
		t.Fatalf("expected F5 reservation refusal, got %v", err)
	}
	good := bad
	good.OutputPath = ""
	corrected, err := captureAdmissionFixture(t, s, admissionOriginal(t, s, "corrected", "helper_continue", toolcontract.ContinueInput{JobID: job.ID, Request: good}))
	if err != nil {
		t.Fatal(err)
	}
	s.Authority = auth
	if _, err = s.Continue(ctx, job.ID, good); err != nil {
		t.Fatal(err)
	}
	d.Service = s
	d.Backends["codex"] = backendFunc{run: recordCodexTurn}
	runBounded(t, d)
	auth.step(StepBasis{EntryRef: "work1#8", ContinuationOf: "work1#1"})
	third := ContinueRequest{SchemaVersion: 1, RequestKey: "round-three", ExpectedRound: 2, Prompt: "third round", AcknowledgedChildren: []string{}}
	if _, err = s.Continue(ctx, job.ID, third); err != nil {
		t.Fatal(err)
	}
	s.Authority = sealedAdmissionFixture{admissionFixtureAuthority: admissionFixtureAuthority{Authority: auth, brain: s.Brain}, seal: seal}
	return s, UnadmittedControlRequest{Original: original, Witness: witness, Enrollment: enrollment, AttemptSeal: &seal}, job.ID, corrected
}

func TestF9SealedClosureDistinguishesRefusedContinueFromCorrectedSameKey(t *testing.T) {
	s, req, id, corrected := f9CorrectedContinueFixture(t)
	ctx := context.Background()
	before, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	for tick := 1; tick <= 3; tick++ {
		_, _, err := s.LookupControlAdmission(ctx, req.Witness)
		if err == nil {
			t.Fatal("refused payload claimed corrected admission")
		}
		proof, err := s.CloseUnadmittedControlLocked(ctx, req)
		if err != nil {
			t.Errorf("recovery tick %d cannot close refused payload for job %s: %v", tick, id, err)
			continue
		}
		if _, err = ReadUnadmittedControlLocal(ctx, s.Brain, proof, s.Authority.(effects.AttemptGate)); err != nil {
			t.Fatal(err)
		}
	}
	_, receipt, err := s.LookupControlAdmission(ctx, corrected)
	if err != nil || receipt.Accepted.Round != 2 {
		t.Fatalf("corrected payload lost admitted fact: %v", err)
	}
	job, err := s.Job(id)
	if err != nil || job.Generation != 3 || job.Round != 3 {
		t.Fatalf("closure changed current generation: %+v %v", job, err)
	}
	after, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil || string(before) != string(after) {
		t.Fatal("proof lookup changed helper ledger", err)
	}
}

func TestF9RefusedContinueClosureRequiresConsistentCommittedAdmission(t *testing.T) {
	for _, kind := range []string{"foreign_job", "wrong_round", "invalid_hash", "missing_generation", "same_generation", "foreign_generation", "foreign_owner", "foreign_lease", "nonadmitted_state"} {
		t.Run(kind, func(t *testing.T) {
			s, req, id, _ := f9CorrectedContinueFixture(t)
			if kind == "foreign_generation" || kind == "foreign_owner" || kind == "foreign_lease" {
				w, err := ReadControlAdmissionWitnessLocal(s.Brain, req.Witness)
				if err != nil {
					t.Fatal(err)
				}
				switch kind {
				case "foreign_generation":
					w.Scope.Generation = "foreign-generation"
				case "foreign_owner":
					w.Scope.OwnerID = "foreign-owner"
				case "foreign_lease":
					w.Scope.Lease++
				}
				if err = s.transaction(context.Background(), false, func(db *ledger) error {
					_, err := controlAdmissionFact(db, w, req.Witness)
					if !errors.Is(err, ErrConflict) || errors.Is(err, ErrControlPayloadNotAdmitted) {
						t.Fatalf("foreign scope was treated as proof of no admission: %v", err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err := s.transaction(context.Background(), true, func(db *ledger) error {
				r := db.Jobs[id]
				key := r.ContinueKeys["same-key-corrected"]
				switch kind {
				case "nonadmitted_state":
					key.Accepted.State = "unknown"
				case "foreign_job":
					key.Accepted.JobID = "foreign-job"
				case "wrong_round":
					key.Accepted.Round = 3
				case "invalid_hash":
					key.Hash = "not-a-digest"
				case "missing_generation":
					r.Rounds[2].JobGeneration = 0
				case "same_generation":
					r.Rounds[2].JobGeneration = r.Rounds[1].JobGeneration
				}
				r.ContinueKeys["same-key-corrected"] = key
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			_, _, err := s.LookupControlAdmission(context.Background(), req.Witness)
			if !errors.Is(err, ErrConflict) || errors.Is(err, ErrControlPayloadNotAdmitted) {
				t.Fatalf("corrupt committed fact was treated as proof of no admission: %v", err)
			}
			if _, err = s.CloseUnadmittedControlLocked(context.Background(), req); !errors.Is(err, ErrConflict) {
				t.Fatalf("closed without consistent committed admission: %v", err)
			}
		})
	}
}

func TestF9CorrectedPayloadCannotCloseAsUnadmitted(t *testing.T) {
	s, req, _, corrected := f9CorrectedContinueFixture(t)
	original, err := ReadControlAdmissionWitnessLocal(s.Brain, corrected)
	if err != nil {
		t.Fatal(err)
	}
	enrollment, seal := admissionEnrollmentFixture(t, s, corrected)
	req.Original = original.Original
	req.Witness = corrected
	req.Enrollment = enrollment
	req.AttemptSeal = &seal
	if _, err = s.CloseUnadmittedControlLocked(context.Background(), req); !errors.Is(err, ErrControlAlreadyAdmitted) {
		t.Fatalf("accepted corrected payload acquired no-effect proof: %v", err)
	}
}
