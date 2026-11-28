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

func TestF1ContinuationCanCorrectFailedChildAcknowledgment(t *testing.T) {
	s, d, req := setupCodex(t)
	ctx := context.Background()
	root := mustSubmit(t, s, req)
	var childID string
	d.Backends["codex"] = backendFunc{run: func(ctx context.Context, spec RunSpec, sink Sink) (RunResult, error) {
		result, err := recordCodexTurn(ctx, spec, sink)
		if err != nil {
			return result, err
		}
		if spec.Job.ID == root.JobID {
			child, err := s.SubmitManaged(ctx, spec.Job.ID, spec.Job.Generation, toolcontract.NestedSubmitInput{RequestKey: "failed-review", Component: "reviewer", Prompt: "review"})
			if err != nil {
				return result, err
			}
			childID = child.JobID
			return result, s.Yield(ctx, spec.Job.ID, []string{childID})
		}
		result.Outcome = "failed"
		return result, nil
	}}
	runUntil(t, d, func() bool {
		ready := false
		err := s.transaction(ctx, false, func(db *ledger) error {
			parent := db.Jobs[root.JobID]
			q := parent.Rounds[parent.Job.Round]
			ready = parent.Job.State == "blocked" && q.Published && q.Delivered
			return nil
		})
		return err == nil && ready
	})
	next := ContinueRequest{SchemaVersion: 1, RequestKey: "acknowledge-review", ExpectedRound: 1, Prompt: "continue after failed review"}
	before, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Continue(ctx, root.JobID, next)
	var input *toolcontract.ToolInputError
	if !errors.As(err, &input) || input.Message != "acknowledge all failed children exactly" {
		t.Errorf("missing acknowledgment did not return a fixed input error: %T %v", err, err)
	}
	after, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("rejected acknowledgment changed the ledger or admitted a round", err)
	}
	next.AcknowledgedChildren = []string{childID}
	accepted, err := s.Continue(ctx, root.JobID, next)
	if err != nil || accepted.Round != 2 || accepted.State != "queued" {
		t.Fatalf("corrected acknowledgment did not admit the next round: %+v %v", accepted, err)
	}
}

func TestF1ContinuationCanCorrectUnpublishedOutputReservation(t *testing.T) {
	s, d, req := setupCodex(t)
	ctx := context.Background()
	req.Component = "explorer"
	req.OutputPath = filepath.Join(s.Authority.(*fakeAuthority).scope.OutputRoot, "explore.v1.md")
	first := mustSubmit(t, s, req)
	d.Backends["codex"] = backendFunc{run: func(ctx context.Context, spec RunSpec, sink Sink) (RunResult, error) {
		body := "Missing required heading."
		if spec.Job.Round == 2 {
			body = "## Result\nCorrected output.\n"
		}
		if err := os.WriteFile(spec.OutputPath, []byte(body), 0600); err != nil {
			return RunResult{}, err
		}
		return recordCodexTurn(ctx, spec, sink)
	}}
	runBounded(t, d)
	failed, err := s.Result(first.JobID, 1)
	if err != nil || failed.State != "failed" || failed.OutputFile != "" || failed.ErrorCode != "output_validation_failed" {
		t.Fatalf("fixture did not retain an unpublished output: %+v %v", failed, err)
	}
	next := ContinueRequest{SchemaVersion: 1, RequestKey: "repair-output", ExpectedRound: 1, Prompt: "repair the existing output", OutputPath: filepath.Join(filepath.Dir(req.OutputPath), "explore.v2.md")}
	before, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Continue(ctx, first.JobID, next)
	var input *toolcontract.ToolInputError
	if !errors.As(err, &input) || input.Message != "The previous round did not publish its output. Omit output_path or reuse the previous round's reserved output_path; this continuation was not admitted." {
		t.Errorf("changed reservation did not return a fixed input error: %T %v", err, err)
	}
	after, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("rejected output path changed the ledger or admitted a round", err)
	}
	next.OutputPath = ""
	accepted, err := s.Continue(ctx, first.JobID, next)
	if err != nil || accepted.Round != 2 || accepted.State != "queued" {
		t.Fatalf("corrected reservation did not admit the next round: %+v %v", accepted, err)
	}
	runBounded(t, d)
	completed, err := s.Result(first.JobID, 2)
	if err != nil || completed.State != "completed" || completed.OutputFile != req.OutputPath {
		t.Fatalf("corrected round lost the original reservation: %+v %v", completed, err)
	}
}
