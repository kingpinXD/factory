package helper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF10RecoveredControlOutputPublishesOnCompletion(t *testing.T) {
	s, d, req, j, result, _ := failureSettlementFixture(t, false)
	ctx := t.Context()
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(ctx, d, j); err != nil {
		t.Fatal(err)
	}
	next, err := s.Continue(ctx, j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "f10-after-tool-failure", ExpectedRound: 1, Prompt: "write report"})
	if err != nil || next.Round != 2 {
		t.Fatalf("continue: %+v %v", next, err)
	}
	d.Backends["codex"] = backendFunc{run: func(ctx context.Context, spec RunSpec, sink Sink) (RunResult, error) {
		completed, err := recordCodexTurn(ctx, spec, sink)
		if err != nil {
			return RunResult{}, err
		}
		active, err := s.Job(spec.Job.ID)
		if err != nil {
			return RunResult{}, err
		}
		call := controlrecord.HelperCall{JobID: active.ID, Generation: active.Generation, Round: active.Round, ThreadID: active.ConversationID, TurnID: active.TurnID, CallID: "write-report"}
		_, target, err := s.ControlOutputTargetLocked(ctx, call)
		if err != nil {
			return RunResult{}, err
		}
		body := "## Result\nActual recovered report.\n"
		payload, _ := json.Marshal(map[string]any{"op": "write", "payload": map[string]string{"path": target, "text": body}})
		original, err := controlrecord.NewOriginal(toolcontract.ManagedFiles, payload, nil, &call)
		if err != nil {
			return RunResult{}, err
		}
		ref, err := controlrecord.StoreOriginal(s.Brain, original)
		if err != nil {
			return RunResult{}, err
		}
		prepared, err := s.PrepareControlOutputLocked(ctx, ControlOutputRequest{Writer: controlrecord.LocalWriter{PID: os.Getpid(), Group: 1, Birth: "test-process"}, Original: ref, Caller: ControlOutputCaller{Helper: &HelperOutputCaller{Scope: active.Scope, JobID: active.ID, Generation: active.Generation, Round: active.Round, ThreadID: active.ConversationID, TurnID: active.TurnID, CallID: call.CallID}}, Path: target, Text: body})
		if err != nil {
			return RunResult{}, err
		}
		if _, err := s.CommitControlOutputLocked(ctx, prepared); err != nil {
			return RunResult{}, err
		}
		before, err := s.Result(active.ID, active.Round)
		if err != nil || before.OutputFile != "" || before.OutputSHA256 != "" {
			t.Fatalf("write forged completion: %+v %v", before, err)
		}
		return completed, nil
	}}
	runBounded(t, d)
	got, err := s.Result(j.ID, 2)
	if err != nil || got.State != "completed" || got.OutputFile != req.OutputPath || got.OutputSHA256 == "" {
		t.Fatalf("report not published: %+v %v", got, err)
	}
	ix, err := store.ReadIndex(s.Brain)
	if err != nil {
		t.Fatal(err)
	}
	log, err := events.Read(store.EventsPath(ix[j.Scope.WorkID].Dir))
	if err != nil {
		t.Fatal(err)
	}
	ends := 0
	for _, ev := range log {
		if ev.Kind == events.KindEnd && ev.File == req.OutputPath {
			ends++
			if ev.SHA256 != got.OutputSHA256 {
				t.Fatal("end hash differs from broker publication")
			}
		}
	}
	if ends != 1 {
		t.Fatalf("got %d output end events", ends)
	}
}

func TestF10ControlOutputReservationRejectsForeignOrPublished(t *testing.T) {
	s, d, _, j, result, _ := failureSettlementFixture(t, false)
	d.Backends["codex"] = backendFunc{inspect: func(context.Context, RunSpec, Sink) (RunResult, bool, error) { return result, true, nil }}
	if err := recoverAttempt(t.Context(), d, j); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Continue(t.Context(), j.ID, ContinueRequest{SchemaVersion: 1, RequestKey: "f10-guards", ExpectedRound: 1, Prompt: "write report"}); err != nil {
		t.Fatal(err)
	}
	if err := s.transaction(t.Context(), true, func(db *ledger) error {
		r := db.Jobs[j.ID]
		q := r.Rounds[2]
		r.Job.State = "running"
		r.Job.ConversationID = "guard-thread"
		r.Job.TurnID = "guard-turn"
		original := db.Reservations[q.Output]
		if !ownsControlOutput(db, r, 2, q.Output) {
			t.Fatal("retained reservation not owned")
		}
		for _, bad := range []string{"foreign:1", j.ID + ":0", j.ID + ":3", j.ID + ":01", j.ID + ":1suffix"} {
			db.Reservations[q.Output] = bad
			if ownsControlOutput(db, r, 2, q.Output) {
				t.Errorf("accepted bad reservation %s", bad)
			}
		}
		db.Reservations[q.Output] = original
		r.Rounds[1].Result.OutputFile = q.Output
		if ownsControlOutput(db, r, 2, q.Output) {
			t.Fatal("accepted previously published reservation")
		}
		r.Rounds[1].Result.OutputFile = ""
		r.Rounds[1].Output = "other-output"
		if ownsControlOutput(db, r, 2, q.Output) {
			t.Fatal("accepted different original output")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// A stale call's generation remains an authority failure, never an input refusal.
	_, _, err := s.ControlOutputTargetLocked(t.Context(), controlrecord.HelperCall{JobID: j.ID, Generation: j.Generation, Round: 2, ThreadID: "guard-thread", TurnID: "guard-turn"})
	var input *toolcontract.ToolInputError
	if err == nil || errors.As(err, &input) {
		t.Fatal(fmt.Errorf("stale generation lost authority failure: %w", err))
	}
}

func TestF10ReplyOnlyHelperCannotWriteAReport(t *testing.T) {
	s, _, request := setupCodex(t)
	accepted := mustSubmit(t, s, request)
	if err := s.transaction(t.Context(), true, func(db *ledger) error {
		r := db.Jobs[accepted.JobID]
		setState(r, "running", "")
		r.Job.ConversationID = "reply-thread"
		r.Job.TurnID = "reply-turn"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, _, err := s.ControlOutputTargetLocked(t.Context(), controlrecord.HelperCall{JobID: accepted.JobID, Generation: 1, Round: 1, ThreadID: "reply-thread", TurnID: "reply-turn", CallID: "write"})
	var refusal *toolcontract.ToolInputError
	if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "no reserved output") {
		t.Fatalf("reply-only write refusal killed helper: %v", err)
	}
}
