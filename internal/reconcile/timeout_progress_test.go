package reconcile

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/executor"
	"github.com/kingpinXD/factory/internal/fsm"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
)

func timeoutProgressFixture() (*entity, store.AvailabilityScope, helper.Job) {
	scope := store.AvailabilityScope{Executor: "codex", OwnerID: "set", WorkID: "work", Generation: "generation"}
	item := &entity{id: "work", entry: store.Entry{Epic: "epic"}, work: &WorkInputs{Set: "set"}, cur: fsm.Cur{State: "exploring", Since: t0}}
	job := helper.Job{ID: "job", Request: helper.Request{Component: "explorer"}, Scope: helper.Scope{CodexContract: 2, EpicID: "epic", OwnerID: "set", SetID: "set", WorkID: "work", Lease: 2, Generation: "generation"}, Route: executor.Route{Provider: "codex"}, Round: 3, Generation: 3}
	return item, scope, job
}

func timeoutProgressStart(round string, at time.Time) events.Event {
	return events.Event{Kind: events.KindStart, Sender: events.SenderProgram, Text: "explorer", File: "/work/explore.v" + round + ".md", Lease: 2, Key: "helper:job:" + round + ":start", At: at}
}

func TestCodexHelperStartsExtendStateTimeout(t *testing.T) {
	item, scope, job := timeoutProgressFixture()
	item.evs = []events.Event{timeoutProgressStart("1", t0.Add(time.Minute)), timeoutProgressStart("2", t0.Add(6*time.Minute)), timeoutProgressStart("3", t0.Add(11*time.Minute))}
	now := t0.Add(14 * time.Minute)
	if got := workTimeoutProgress(item, scope, 2, []helper.Job{job}, now); got != t0.Add(11*time.Minute) {
		t.Fatalf("timeout origin=%v want round 3 start", got)
	}
	// Historical starts remain progress when a later round is committed but has not started yet.
	item.evs = item.evs[:2]
	if got := workTimeoutProgress(item, scope, 2, []helper.Job{job}, now); got != t0.Add(6*time.Minute) {
		t.Fatalf("historical round 2 start lost: %v", got)
	}
	// A retry cannot replace the original start time.
	item.evs = append(item.evs, timeoutProgressStart("2", now))
	if got := workTimeoutProgress(item, scope, 2, []helper.Job{job}, now); got != t0.Add(6*time.Minute) {
		t.Fatalf("replayed start extended timeout: %v", got)
	}
}

func TestCodexHelperTimeoutProgressRejectsUnrelatedEvents(t *testing.T) {
	for _, name := range []string{"refused", "error", "message", "uncommitted_round", "bad_round", "non_programme", "wrong_component", "wrong_output", "old_lease", "old_job_lease", "wrong_set", "wrong_provider", "wrong_text", "wrong_job", "wrong_work", "wrong_owner", "wrong_epic", "old_generation", "nested", "legacy", "future", "before_state"} {
		t.Run(name, func(t *testing.T) {
			item, scope, job := timeoutProgressFixture()
			now := t0.Add(14 * time.Minute)
			event := timeoutProgressStart("2", now.Add(-time.Minute))
			switch name {
			case "refused":
				event.Kind = events.KindRefused
			case "error":
				event.Kind = events.KindError
			case "message":
				event.Kind = events.KindMessage
			case "uncommitted_round":
				event.Key = "helper:job:4:start"
			case "bad_round":
				event.Key = "helper:job:02:start"
			case "non_programme":
				event.Sender = "set"
			case "wrong_component":
				job.Request.Component = "implementor"
			case "wrong_output":
				event.File = "/work/implement.v2.md"
			case "old_lease":
				event.Lease = 1
			case "old_job_lease":
				job.Scope.Lease = 1
			case "wrong_set":
				job.Scope.SetID = "other"
			case "wrong_provider":
				job.Route.Provider = "zed"
			case "wrong_text":
				event.Text = "implementor"
			case "wrong_job":
				job.ID = "other"
			case "wrong_work":
				job.Scope.WorkID = "other"
			case "wrong_owner":
				job.Scope.OwnerID = "other"
			case "wrong_epic":
				job.Scope.EpicID = "other"
			case "old_generation":
				job.Scope.Generation = "old"
			case "nested":
				job.Request.ParentJobID = "parent"
			case "legacy":
				job.Scope.CodexContract = 0
			case "future":
				event.At = now.Add(time.Minute)
			case "before_state":
				event.At = t0.Add(-time.Minute)
			}
			item.evs = []events.Event{event}
			if got := workTimeoutProgress(item, scope, 2, []helper.Job{job}, now); got != item.cur.Since {
				t.Fatalf("%s moved timeout origin to %v", name, got)
			}
		})
	}
}

func TestCodexHelperTimeoutUsesEligibleTimeAfterProgress(t *testing.T) {
	item, scope, job := timeoutProgressFixture()
	start := t0.Add(11 * time.Minute)
	item.evs = []events.Event{timeoutProgressStart("3", start)}
	item.m = blueprint.Machine{States: map[string]blueprint.State{"exploring": {Timeout: blueprint.Duration(10 * time.Minute), OnTimeout: "exploring"}}}
	r := &run{now: start.Add(12 * time.Minute), availability: &availabilityState{managed: map[string]bool{item.id: true}, domains: map[string][]availabilityDomain{item.id: {{Scope: scope, From: t0}}}, coverage: []store.AvailabilityCoverage{{Scope: scope, From: t0}}, holds: []store.AvailabilityHold{{Scope: scope, From: start.Add(time.Minute), To: start.Add(5 * time.Minute)}}, unknown: map[string]bool{}, observed: true}}
	since := workTimeoutProgress(item, scope, 2, []helper.Job{job}, r.now)
	elapsed := r.eligibleElapsed(item, since)
	if elapsed.Eligible != 8*time.Minute {
		t.Fatalf("eligible since helper start=%v", elapsed.Eligible)
	}
	if _, fired := fsm.TimeoutEligible(item.m, item.cur, r.now, false, elapsed.Eligible); fired {
		t.Fatal("state timed out despite recent helper progress and hold")
	}
	r.now = start.Add(14 * time.Minute)
	next, fired := fsm.TimeoutEligible(item.m, item.cur, r.now, false, r.eligibleElapsed(item, since).Eligible)
	if !fired || next.Attempt != 1 {
		t.Fatalf("timeout did not fire after full eligible interval: %+v %v", next, fired)
	}
	if item.cur.Since != t0 {
		t.Fatal("progress changed persisted state entry")
	}
}

func TestCodexHelperTimeoutAdvanceUsesCommittedStart(t *testing.T) {
	w, r, req := b2World(t)
	b2Activate(t, r, "e1-s1")
	b2Activate(t, r, "e1-w1")
	service := helper.Service{Brain: w.brain, Authority: b2OfflineAuthority{NativeAuthority{w.brain}}}
	item := r.ents[req.WorkID]
	req.OutputPath = filepath.Join(item.entry.Dir, "implement.v1.md")
	accepted, err := service.Submit(r.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	job, err := service.Job(accepted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	scope := store.AvailabilityScope{Executor: "codex", OwnerID: job.Scope.OwnerID, WorkID: item.id, Generation: job.Scope.Generation}
	started := t0.Add(11 * time.Minute)
	r.now = t0.Add(15 * time.Minute)
	if _, err := r.append(item, events.Event{At: started, Kind: events.KindStart, Sender: events.SenderProgram, Text: req.Component, File: req.OutputPath, Lease: req.Lease, Key: "helper:" + accepted.JobID + ":1:start"}); err != nil {
		t.Fatal(err)
	}
	item.m.Transitions = nil
	item.m.States = map[string]blueprint.State{item.cur.State: {Timeout: blueprint.Duration(10 * time.Minute), OnTimeout: item.cur.State}}
	r.availability = &availabilityState{managed: map[string]bool{item.id: true}, domains: map[string][]availabilityDomain{item.id: {{Scope: scope, From: t0}}}, coverage: []store.AvailabilityCoverage{{Scope: scope, From: t0}}, unknown: map[string]bool{}, observed: true}
	before := item.cur
	r.advance(item)
	if item.cur.Attempt != before.Attempt || item.cur.Since != before.Since || len(r.errs) > 0 {
		t.Fatalf("recent committed helper start ignored: %+v errors=%v", item.cur, r.errs)
	}
	// An unreadable ledger must not fall back to timing out from the old state entry.
	put(t, filepath.Join(store.Factory(w.brain), "helpers", "ledger.json"), "corrupt")
	r.now = t0.Add(time.Hour)
	r.advance(item)
	if item.cur.Attempt != before.Attempt || len(r.errs) != 1 || !strings.Contains(r.errs[0], "helper timeout progress unavailable") {
		t.Fatalf("unreadable ledger caused timeout or silent fallback: %+v errors=%v", item.cur, r.errs)
	}
}
