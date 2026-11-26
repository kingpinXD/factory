package codex

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/executor"
	"github.com/kingpinXD/factory/internal/helper"
)

type f2Sink struct{ events []string }

func (s *f2Sink) Record(_ context.Context, event string, _ map[string]string) error {
	s.events = append(s.events, event)
	return nil
}

func f2FailureFixture(t *testing.T) (*Backend, helperAttempt, *fixtureCaller) {
	t.Helper()
	b, a, _, _ := helperToolFixture(t)
	var err error
	b.Brain, err = filepath.EvalSymlinks(b.Brain)
	if err != nil {
		t.Fatal(err)
	}
	a.Schema = 1
	a.Job.Scope.CodexContract = 2
	a.Job.Scope.OutputRoot, err = filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a.Output = filepath.Join(a.Job.Scope.OutputRoot, "explore.v1.md")
	a.Job.Request.OutputPath = a.Output
	a.Job.Route = executor.Route{Provider: "codex", Model: "pinned", Effort: "low"}
	a.ThreadID, a.TurnID, a.TurnIntent, a.Closed, a.Fenced = "thread", "turn", true, true, true
	a.Failure = describeHostFailure("tool_factory_helper", errors.New("recorded tool error"), protocolDiagnostics{})
	identity, _ := ownSleep(t)
	retireSubmissionHost(t, identity)
	a.Process = identity
	if err := b.save(*a); err != nil {
		t.Fatal(err)
	}
	caller := &fixtureCaller{thread: `{"thread":{"id":"thread","model":"pinned","reasoningEffort":"low","modelProvider":"openai"}}`, turns: `{"data":[{"id":"turn","status":"failed","items":[]}],"nextCursor":null}`}
	b.HelperObserver = func(context.Context, helper.Job) (Caller, func(), error) { return caller, func() {}, nil }
	return b, *a, caller
}

func TestF2RecordedHostFailureSettlesWithoutCompletedTurn(t *testing.T) {
	b, a, caller := f2FailureFixture(t)
	sink := &f2Sink{}
	result, finished, err := b.Inspect(t.Context(), helper.RunSpec{Job: a.Job, RunDir: b.directory(a.Job), OutputPath: a.Output}, sink)
	if err != nil || !finished || result.Outcome != "recovery_required" || result.ErrorCode != "codex_helper_recovery_required" || result.FailureSettlement == nil {
		t.Fatalf("fenced recorded failure stayed unknown: result=%+v finished=%v err=%v", result, finished, err)
	}
	stored, err := b.read(a.Job)
	if err != nil || stored.Ended || stored.Proof != nil {
		t.Fatalf("failure forged completed-turn evidence: %+v %v", stored, err)
	}
	if err := b.ValidateFailureSettlementLocal(t.Context(), a.Job, *result.FailureSettlement); err != nil {
		t.Fatal(err)
	}
	if strings.Join(caller.methods, ",") != "thread/read,thread/turns/list" {
		t.Fatalf("recovery replayed provider action: %v", caller.methods)
	}
	for _, event := range sink.events {
		if event == helper.EventNativeEnded || event == helper.EventPersistedTurnVerified || event == helper.EventCheckpointSaved {
			t.Fatalf("failure forged success event: %s", event)
		}
	}
	// A second tick must reuse the durable proof and cannot resend or reread the old turn.
	if _, done, err := b.Inspect(t.Context(), helper.RunSpec{Job: a.Job, RunDir: b.directory(a.Job), OutputPath: a.Output}, sink); err != nil || !done || len(caller.methods) != 2 {
		t.Fatalf("settlement retry changed evidence: done=%v methods=%v err=%v", done, caller.methods, err)
	}
}

func TestF2FailureSettlementRequiresEveryGuard(t *testing.T) {
	for _, name := range []string{"not closed", "not fenced", "no failure", "malformed failure kind", "malformed failure stage", "missing birth", "alive", "wrong model", "wrong turn", "malformed provider status", "thread unreadable", "output directory", "output symlink", "output hardlink", "missing output parent", "different reserved path"} {
		t.Run(name, func(t *testing.T) {
			b, a, caller := f2FailureFixture(t)
			switch name {
			case "not closed":
				a.Closed = false
			case "not fenced":
				a.Fenced = false
			case "no failure":
				a.Failure = nil
			case "malformed failure kind":
				a.Failure.Kind = "unknown-corrupt"
			case "malformed failure stage":
				a.Failure.Stage = "unknown-corrupt"
			case "missing birth":
				a.Process.Birth = ""
			case "alive":
				a.Process, _ = ownSleep(t)
			case "wrong model":
				caller.thread = strings.Replace(caller.thread, "pinned", "other", 1)
			case "wrong turn":
				caller.turns = strings.Replace(caller.turns, `"turn"`, `"other"`, 1)
			case "malformed provider status":
				caller.turns = strings.Replace(caller.turns, "failed", "unknown-corrupt", 1)
			case "thread unreadable":
				b.HelperObserver = func(context.Context, helper.Job) (Caller, func(), error) { return nil, nil, os.ErrPermission }
			case "output directory":
				if err := os.Mkdir(a.Output, 0700); err != nil {
					t.Fatal(err)
				}
			case "output symlink":
				if err := os.Symlink("missing", a.Output); err != nil {
					t.Fatal(err)
				}
			case "output hardlink":
				other := filepath.Join(a.Job.Scope.OutputRoot, "other")
				if err := os.WriteFile(other, []byte("data"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Link(other, a.Output); err != nil {
					t.Fatal(err)
				}
			case "missing output parent":
				a.Output = filepath.Join(a.Job.Scope.OutputRoot, "missing", "out.md")
				a.Job.Request.OutputPath = a.Output
			}
			if err := writeJSON(filepath.Join(b.directory(a.Job), "codex.json"), a); err != nil {
				t.Fatal(err)
			}
			output := a.Output
			if name == "different reserved path" {
				output = filepath.Join(a.Job.Scope.OutputRoot, "different.md")
			}
			result, done, err := b.Inspect(t.Context(), helper.RunSpec{Job: a.Job, RunDir: b.directory(a.Job), OutputPath: output}, &f2Sink{})
			if done || err == nil {
				t.Fatalf("unproven failure settled: result=%+v done=%v err=%v", result, done, err)
			}
			if name == "thread unreadable" && result.ErrorCode != "codex_failure_thread_unreadable" {
				t.Fatalf("unactionable thread hold: %+v", result)
			}
			if strings.HasPrefix(name, "output ") && result.ErrorCode != "codex_failure_output_unreadable" {
				t.Fatalf("unactionable output hold: %+v", result)
			}
		})
	}
}

func TestF2FailureSettlementPersistsProviderStatusAndOutput(t *testing.T) {
	for _, status := range []string{"completed", "interrupted", "failed", "inProgress"} {
		t.Run(status, func(t *testing.T) {
			b, a, caller := f2FailureFixture(t)
			caller.turns = strings.Replace(caller.turns, "failed", status, 1)
			if err := os.WriteFile(a.Output, []byte("partial output"), 0600); err != nil {
				t.Fatal(err)
			}
			result, done, err := b.Inspect(t.Context(), helper.RunSpec{Job: a.Job, OutputPath: a.Output}, &f2Sink{})
			if err != nil || !done {
				t.Fatalf("recorded host failure held: %+v %v", result, err)
			}
			var proof helperFailureSettlement
			if err := readJSON(result.FailureSettlement.Path, &proof); err != nil {
				t.Fatal(err)
			}
			if proof.Status != status || proof.Output.State != "present" || proof.Output.SHA256 != hash([]byte("partial output")) {
				t.Fatalf("wrong durable observation: %+v", proof)
			}
			if !b.helperRoundResumable(t.Context(), a) {
				t.Fatal("settled host failure cannot resume")
			}
			if err := os.WriteFile(a.Output, []byte("changed output"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := b.ValidateFailureSettlementLocal(t.Context(), a.Job, *result.FailureSettlement); err == nil {
				t.Fatal("changed publication reused old settlement")
			}
		})
	}
	t.Run("reply only", func(t *testing.T) {
		b, a, _ := f2FailureFixture(t)
		a.Output, a.Job.Request.OutputPath = "", ""
		if err := writeJSON(filepath.Join(b.directory(a.Job), "codex.json"), a); err != nil {
			t.Fatal(err)
		}
		result, done, err := b.Inspect(t.Context(), helper.RunSpec{Job: a.Job}, &f2Sink{})
		if err != nil || !done {
			t.Fatalf("reply-only failure cannot settle: %+v %v", result, err)
		}
	})
}

func TestF2FailureSettlementRejectsChangedAttemptAndReference(t *testing.T) {
	for _, name := range []string{"generation", "round", "request", "conversation", "turn", "attempt", "reference", "digest"} {
		t.Run(name, func(t *testing.T) {
			b, a, _ := f2FailureFixture(t)
			result, done, err := b.Inspect(t.Context(), helper.RunSpec{Job: a.Job, OutputPath: a.Output}, &f2Sink{})
			if err != nil || !done {
				t.Fatal(err)
			}
			ref := *result.FailureSettlement
			switch name {
			case "generation":
				a.Job.Generation++
			case "round":
				a.Job.Round++
			case "request":
				a.Job.Request.Prompt = "different request"
			case "conversation":
				a.Job.ConversationID = "other"
			case "turn":
				a.Job.TurnID = "other"
			case "attempt":
				a.TurnID = "other"
				if err := writeJSON(filepath.Join(b.directory(a.Job), "codex.json"), a); err != nil {
					t.Fatal(err)
				}
			case "reference":
				ref.Path = filepath.Join(b.directory(a.Job), "other.json")
			case "digest":
				ref.SHA256 = strings.Repeat("0", 64)
			}
			if err := b.ValidateFailureSettlementLocal(t.Context(), a.Job, ref); err == nil {
				t.Fatal("foreign or modified settlement accepted")
			}
		})
	}
}

type f2HistoryCaller struct {
	header  *fixtureCaller
	history *submissionHistoryCaller
}

func (p f2HistoryCaller) Call(ctx context.Context, method string, params any, result any) error {
	if method == "thread/read" {
		return p.header.Call(ctx, method, params, result)
	}
	return p.history.Call(ctx, method, params, result)
}

func TestF2FailureObservationUsesFullPaginatedHistory(t *testing.T) {
	data, err := os.ReadFile("testdata/submission-turns-0.162.1.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"paged terminal", "missing full items", "duplicate turn", "repeated cursor", "wrong effort", "wrong provider"} {
		t.Run(name, func(t *testing.T) {
			_, a, header := f2FailureFixture(t)
			history := &submissionHistoryCaller{t: t, pages: []string{string(data), `{"data":[{"id":"turn","status":"interrupted","items":[]}],"nextCursor":null}`}}
			switch name {
			case "missing full items":
				history.pages[1] = `{"data":[{"id":"turn","status":"interrupted"}],"nextCursor":null}`
			case "duplicate turn":
				history.pages[1] = `{"data":[{"id":"new-turn","status":"completed","items":[]},{"id":"turn","status":"failed","items":[]}],"nextCursor":null}`
			case "repeated cursor":
				history.pages[1] = `{"data":[],"nextCursor":"older-page"}`
			case "wrong effort":
				header.thread = strings.Replace(header.thread, "low", "high", 1)
			case "wrong provider":
				header.thread = strings.Replace(header.thread, "openai", "other", 1)
			}
			turn, err := readHelperFailureTurn(t.Context(), f2HistoryCaller{header: header, history: history}, a)
			if name == "paged terminal" {
				if err != nil || turn.ID != "turn" || turn.Status != "interrupted" || len(history.methods) != 2 {
					t.Fatalf("did not observe exact paginated terminal turn: %+v %v %v", turn, history.methods, err)
				}
				return
			}
			if err == nil {
				t.Fatal("unreadable provider history settled failure")
			}
		})
	}
}
