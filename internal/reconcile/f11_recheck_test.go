package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/fsm"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

type f11FailureObserver struct{ job helper.Job }

func (o f11FailureObserver) Call(_ context.Context, method string, _ any, result any) error {
	var response any
	switch method {
	case "thread/read":
		response = map[string]any{"thread": map[string]any{"id": "f11-thread", "model": o.job.Route.Model, "reasoningEffort": o.job.Route.Effort, "modelProvider": "openai"}}
	case "thread/turns/list":
		response = map[string]any{"data": []any{map[string]any{"id": "f11-turn", "status": "failed", "items": []any{}}}, "nextCursor": nil}
	default:
		return fmt.Errorf("failure observer cannot call %s", method)
	}
	raw, err := json.Marshal(response)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, result)
}

type f11Sink struct{}

func (f11Sink) Record(context.Context, string, map[string]string) error { return nil }

func f11NativeFailure(t *testing.T, brain string, job helper.Job) helper.RunResult {
	t.Helper()
	child := exec.Command("/bin/sleep", "30")
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	identity, err := codex.CaptureProcess(child.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	if err = child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	// Seed the failed attempt, then use Backend.Inspect to create and validate
	// the durable proof. Provider reads are offline; the stopped process is real.
	runDir := filepath.Join(brain, "factory/helpers/runs", job.ID, "1")
	if err = os.MkdirAll(runDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = store.WriteJSON(filepath.Join(runDir, "codex.json"), map[string]any{
		"schema": 1, "job": job, "output": job.Request.OutputPath, "process": identity,
		"thread_id": "f11-thread", "turn_id": "f11-turn", "turn_intent": true, "closed": true, "fenced": true,
		"failure": map[string]any{"stage": "tool_factory_helper", "kind": "operation_failed"},
	}); err != nil {
		t.Fatal(err)
	}
	backend := codex.Backend{Brain: brain, HelperObserver: func(context.Context, helper.Job) (codex.Caller, func(), error) {
		return f11FailureObserver{job}, nil, nil
	}}
	result, done, err := backend.Inspect(t.Context(), helper.RunSpec{Job: job, RunDir: runDir, OutputPath: job.Request.OutputPath}, f11Sink{})
	if err != nil || !done || result.FailureSettlement == nil {
		t.Fatalf("native failure did not settle: %+v %t %v", result, done, err)
	}
	if err := (NativeAuthority{brain}).ValidateFailureSettlementLocal(t.Context(), job, *result.FailureSettlement); err != nil {
		t.Fatal("native proof validation", err)
	}
	return result
}

func TestF11StepValidationReturnsEvidenceErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*b2PhaseLog)
	}{
		{"missing_history", func(l *b2PhaseLog) { l.evs = nil }},
		{"sequence", func(l *b2PhaseLog) { l.evs[0].Seq = 2 }},
		{"sender", func(l *b2PhaseLog) { l.evs[0].Sender = "model" }},
		{"state", func(l *b2PhaseLog) { l.evs[0].To = "unknown" }},
		{"registration", func(l *b2PhaseLog) { l.evs[0].From = "queued" }},
		{"return_stack", func(l *b2PhaseLog) { l.evs[0].Prev = []string{"queued"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := b2Log(t, "exploring")
			tc.change(l)
			if _, err := nativeStepBasis("w", l.evs, l.b, "explorer", 0); !errors.Is(err, effects.ErrEvidence) {
				t.Fatalf("invalid step evidence returned an unclassified error: %T %v", err, err)
			}
		})
	}
}

func TestF11RecheckAdmissionAndSameExplorerRecovery(t *testing.T) {
	w, _, _, old := readSourceFixtureWithBrainEnv(t, false, func(w *world) {
		evs := w.log("e1-w1")
		evs[0].To = "exploring"
		var raw []byte
		for _, ev := range evs {
			line, err := json.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			raw = append(raw, append(line, '\n')...)
		}
		put(t, store.EventsPath(w.dir("e1-w1")), string(raw))
	})
	w.registry()
	ctx := context.Background()
	r, err := newRun(ctx, w.deps(), false)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.loadBlueprint(); err != nil {
		t.Fatal(err)
	}
	r.attachMachines()
	item, owner, ep := r.ents["e1-w1"], r.ents["e1-s1"], r.ents["e1"]
	auth := renewedControlAuthority{b2OfflineAuthority{NativeAuthority{w.brain}}}
	service := helper.Service{Brain: w.brain, Authority: auth}
	req := helper.Request{SchemaVersion: 1, RequestKey: "f11-explorer", WorkID: item.id, OwnerID: owner.id, SetID: owner.id, Lease: 1, Component: "explorer", Prompt: "inspect", OutputPath: filepath.Join(item.entry.Dir, "explore.v2.md")}
	accepted, err := service.Submit(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	job, err := service.Job(accepted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	initialStep, err := auth.ResolveStep(ctx, job.Scope, "explorer")
	if err != nil {
		t.Fatal(err)
	}
	writer, err := auth.CaptureControlOutputWriter()
	if err != nil {
		t.Fatal(err)
	}
	start := eventOriginal(t, w, old, "f11-busy-start", "event", map[string]any{"target": item.id, "kind": events.KindStart})
	before := f7Ledger(t, w.brain, nil)
	workEvents, err := os.ReadFile(store.EventsPath(item.entry.Dir))
	if err != nil {
		t.Fatal(err)
	}
	_, err = captureControlEventSourceLocked(ctx, w.brain, start, writer, b2Qualification)
	var busy *helper.ManagedLifecycleBusyError
	if !errors.As(err, &busy) || busy.JobID != job.ID || busy.Round != 1 {
		t.Fatalf("event source capture did not identify busy helper: %T %v", err, err)
	}
	t.Logf("event_source_capture: %T: %v (helper %s round %d)", err, err, busy.JobID, busy.Round)
	if _, _, err := controlrecord.FindControlEventSource(w.brain, start); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused event retained a source: %v", err)
	}
	if after := f7Ledger(t, w.brain, nil); !bytes.Equal(before, after) {
		t.Fatal("refused capture changed helper keys, rounds or reservations")
	}
	if after, err := os.ReadFile(store.EventsPath(item.entry.Dir)); err != nil || !bytes.Equal(workEvents, after) {
		t.Fatal("refused capture appended a work event", err)
	}
	move := func(e *entity, to, trigger, ref string) {
		t.Helper()
		guards := map[string]fsm.GuardFunc{}
		for _, transition := range e.m.Transitions {
			guards[transition.Guard] = func(fsm.Cur, fsm.Event) (bool, error) { return true, nil }
		}
		next, err := fsm.Apply(e.m, e.cur, fsm.Event{To: to, Trigger: trigger, At: r.now}, guards)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = r.move(e, next, trigger, ref); err != nil {
			t.Fatal(err)
		}
	}
	move(ep, epicChecking, "file", "f11-recheck")
	move(item, workRechecking, "file", fmt.Sprintf("recheck:%s:%d", ep.id, ep.entered))
	continuation := toolcontract.ContinueInput{JobID: job.ID, Request: helper.ContinueRequest{SchemaVersion: 1, RequestKey: "f11-continue", ExpectedRound: 1, Prompt: "continue", OutputPath: req.OutputPath, AcknowledgedChildren: []string{}}}
	payload, err := json.Marshal(continuation)
	if err != nil {
		t.Fatal(err)
	}
	var input map[string]any
	if err = json.Unmarshal(payload, &input); err != nil {
		t.Fatal(err)
	}
	original := eventOriginal(t, w, old, "f11-inactive-continue", "helper_continue", input)
	source, err := buildControlIngressLocked(ctx, w.brain, original, writer, b2Qualification)
	if err != nil {
		t.Fatal(err)
	}
	before = f7Ledger(t, w.brain, nil)
	witness, err := service.CaptureControlAdmission(ctx, original, source)
	var inactive *helper.InactiveStepError
	if !errors.As(err, &inactive) || inactive.WorkID != item.id || inactive.WorkState != workRechecking || inactive.JobID != job.ID || inactive.Round != 1 || witness.Path != "" {
		t.Fatalf("helper admission did not identify inactive helper: %+v %T %v", inactive, err, err)
	}
	t.Logf("helper_admission_capture: %T: %v (helper %s round %d)", err, err, inactive.JobID, inactive.Round)
	if after := f7Ledger(t, w.brain, nil); !bytes.Equal(before, after) {
		t.Fatal("refused continuation changed helper keys, rounds or reservations")
	}
	failure := f11NativeFailure(t, w.brain, job)
	f7Ledger(t, w.brain, func(db map[string]any) {
		row := db["jobs"].(map[string]any)[job.ID].(map[string]any)
		j := row["job"].(map[string]any)
		j["state"], j["conversation_id"], j["turn_id"] = failure.Outcome, failure.ConversationID, failure.TurnID
		q := row["rounds"].(map[string]any)["1"].(map[string]any)
		q["phase"], q["stopped"] = "turn_identified", true
		q["published"], q["delivered"] = true, true
		result := q["result"].(map[string]any)
		result["state"], result["outcome"], result["error_code"] = "recovery_required", "recovery_required", "codex_helper_recovery_required"
		result["conversation_id"], result["turn_id"], result["failure_settlement"] = failure.ConversationID, failure.TurnID, failure.FailureSettlement
	})
	before = f7Ledger(t, w.brain, nil)
	freshStart := eventOriginal(t, w, old, "f11-quiescent-start", "event", map[string]any{"target": item.id, "kind": events.KindStart})
	sourceRef, err := captureControlEventSourceLocked(ctx, w.brain, freshStart, writer, b2Qualification)
	if err != nil {
		t.Fatal("native quiescent failure still blocks event source capture", err)
	}
	_, enrollment := enrollEventFixture(t, w.brain, sourceRef)
	if _, err := applyControlEventLocked(ctx, w.brain, sourceRef, enrollment, writer, b2Qualification); err != nil {
		t.Fatal("native quiescent failure still blocks event apply", err)
	}
	if _, err = service.WithUnmanagedEvent(ctx, ep.id, events.KindStart, "", func() (events.Event, error) {
		return r.append(ep, events.Event{Kind: events.KindStart, Sender: ep.id})
	}); err != nil {
		t.Fatalf("quiescent explorer still prevents planner start: %v", err)
	}
	planFile := filepath.Join(ep.entry.Dir, "epic.v2.yaml")
	put(t, planFile, strings.ReplaceAll(oneItem("[]"), "o/r#14", "o/r#12"))
	sum, err := events.HashFile(planFile)
	if err != nil {
		t.Fatal(err)
	}
	end, err := service.WithUnmanagedEvent(ctx, ep.id, events.KindEnd, planFile, func() (events.Event, error) {
		return r.append(ep, events.Event{Kind: events.KindEnd, Sender: ep.id, File: planFile, SHA256: sum})
	})
	if err != nil {
		t.Fatalf("quiescent explorer still prevents planner end: %v", err)
	}
	if _, ok, err := r.checkedPlan(ep); err != nil || !ok {
		t.Fatalf("keep plan was not accepted: %v; events=%+v", err, ep.evs)
	}
	move(ep, blueprint.Previous, "file", seqRef(end))
	kept, ref, err := recheckKept(r, item)
	if err != nil || !kept || ref != "plan:"+seqRef(end) {
		t.Fatalf("accepted plan did not keep work: %t %s %v", kept, ref, err)
	}
	move(item, blueprint.Previous, "file", ref)
	step, err := auth.ResolveStep(ctx, job.Scope, "explorer")
	if err != nil || step != initialStep || item.cur.State != "exploring" {
		t.Fatalf("keep plan changed explorer lineage: before=%+v after=%+v state=%s err=%v", initialStep, step, item.cur.State, err)
	}
	if after := f7Ledger(t, w.brain, nil); !bytes.Equal(before, after) {
		t.Fatal("planner recovery changed helper keys, round or reservation")
	}
	next, err := service.Continue(ctx, job.ID, continuation.Request)
	if err != nil || next.JobID != job.ID || next.Round != 2 {
		t.Fatalf("same helper could not continue: %+v %v", next, err)
	}
	var db struct {
		Reservations map[string]string `json:"reservations"`
	}
	if err := json.Unmarshal(f7Ledger(t, w.brain, nil), &db); err != nil {
		t.Fatal(err)
	}
	if db.Reservations[req.OutputPath] != job.ID+":1" {
		t.Fatalf("continuation lost reserved output: %v", db.Reservations)
	}
}
