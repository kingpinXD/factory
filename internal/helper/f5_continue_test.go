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

func TestF5SettledFailureContinuationCanCorrectOutputReservation(t *testing.T) {
	s, d, req, j, result, _ := failureSettlementFixture(t, false)
	ctx := context.Background()
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	got, err := s.Result(j.ID, 1)
	if err != nil || got.State != "recovery_required" || got.NextAction != "continue" {
		t.Fatalf("settled host failure cannot continue: %+v %v", got, err)
	}
	before, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	continuation := ContinueRequest{SchemaVersion: 1, RequestKey: "explore-recovery-lease2-round2", ExpectedRound: 1, Prompt: "Recover from the failed tool call", OutputPath: filepath.Join(filepath.Dir(req.OutputPath), "explore.v3.md")}
	_, err = s.Continue(ctx, j.ID, continuation)
	var input *toolcontract.ToolInputError
	want := "The previous round did not publish its output. Omit output_path or reuse the previous round's reserved output_path; this continuation was not admitted."
	if !errors.As(err, &input) || input.Message != want {
		t.Fatalf("reservation refusal cannot be corrected: %v", err)
	}
	after, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("refused continuation changed ledger: %v", err)
	}
	continuation.OutputPath = ""
	next, err := s.Continue(ctx, j.ID, continuation)
	if err != nil || next.Round != 2 || next.State != "queued" {
		t.Fatalf("corrected continuation rejected: %+v %v", next, err)
	}
	if err = s.transaction(ctx, false, func(db *ledger) error {
		r := db.Jobs[j.ID]
		if len(r.Rounds) != 2 || len(r.ContinueKeys) != 1 || r.Rounds[2].Output != req.OutputPath || !admissible(db, r) || db.Reservations[req.OutputPath] != j.ID+":1" {
			t.Errorf("corrected continuation did not retain reservation and admit round 2: %+v", r)
		}
		if _, exists := db.Reservations[filepath.Join(filepath.Dir(req.OutputPath), "explore.v3.md")]; exists {
			t.Error("refused output acquired a reservation")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
