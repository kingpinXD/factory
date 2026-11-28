package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/fsm"
	"github.com/kingpinXD/factory/internal/helper"
)

type f7Authority struct {
	NativeAuthority
	verify nativeAcceptance
	job    helper.Job
	proof  helper.FailureSettlementRef
}

func (a *f7Authority) Resolve(ctx context.Context, q helper.Request) (helper.Scope, error) {
	return a.resolveQualified(ctx, q, false, false, true, true, a.verify)
}
func (a *f7Authority) Check(ctx context.Context, j helper.Job) error {
	return a.checkQualified(ctx, j, a.verify)
}
func (a *f7Authority) CheckNewRound(ctx context.Context, j helper.Job) error {
	return a.checkNewRoundQualified(ctx, j, a.verify)
}
func (a *f7Authority) ResolveStep(ctx context.Context, s helper.Scope, c string) (helper.StepBasis, error) {
	return a.resolveStepQualified(ctx, s, c, a.verify)
}
func (a *f7Authority) ValidateFailureSettlementLocal(_ context.Context, j helper.Job, p helper.FailureSettlementRef) error {
	if j != a.job || p != a.proof {
		return errors.New("invalid failure settlement")
	}
	return nil
}
func f7Ledger(t *testing.T, brain string, change func(map[string]any)) []byte {
	t.Helper()
	name := filepath.Join(brain, "factory", "helpers", "ledger.json")
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if change != nil {
		var db map[string]any
		if err = json.Unmarshal(raw, &db); err != nil {
			t.Fatal(err)
		}
		change(db)
		raw, err = json.Marshal(db)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(name, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return raw
}
func TestF7QualificationRetryRenewsQuiescentFailureAndContinuesSameJob(t *testing.T) {
	testF7QualificationRetry(t, false)
}
func TestF7QualificationRetryKeepsUnsafeHelperHeld(t *testing.T) { testF7QualificationRetry(t, true) }
func testF7QualificationRetry(t *testing.T, unsafe bool) {
	w, r, rt, owner, item, id, name := normalManagerWorkFixture(t)
	closing := *rt
	closing.AttemptAuthority = b2AttemptAuthority{w.brain}
	view, err := rt.InspectCoordinatorAttemptByName(r.ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if err = closing.CloseAttempt(r.ctx, view.Ref, "prelaunch_failure"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.move(item, fsm.Cur{State: stateStarting}, "tick", "tick:1"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.append(item, events.Event{Kind: events.KindStart, Sender: owner.id, Text: "explore"}); err != nil {
		t.Fatal(err)
	}
	r.tickEntity(item)
	oldWork, _, _, err := nativeReadActivation(item)
	if err != nil {
		t.Fatal(err)
	}
	auth := &f7Authority{NativeAuthority: NativeAuthority{w.brain}, verify: b2Qualification}
	service := &helper.Service{Brain: w.brain, Authority: auth}
	req := helper.Request{SchemaVersion: 1, RequestKey: "f7-explore", WorkID: item.id, OwnerID: owner.id, SetID: owner.id, Lease: owner.st.Lease, Component: "explorer", Prompt: "inspect", OutputPath: filepath.Join(item.entry.Dir, "explore.v2.md")}
	accepted, err := service.Submit(r.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	auth.job, err = service.Job(accepted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	auth.job.State = "recovery_required"
	auth.job.ConversationID = "f7-thread"
	auth.job.TurnID = "f7-turn"
	auth.proof = helper.FailureSettlementRef{Path: filepath.Join(w.brain, "failure.json"), SHA256: strings.Repeat("a", 64)}
	f7Ledger(t, w.brain, func(db map[string]any) {
		row := db["jobs"].(map[string]any)[accepted.JobID].(map[string]any)
		job := row["job"].(map[string]any)
		job["state"] = "recovery_required"
		job["conversation_id"] = "f7-thread"
		job["turn_id"] = "f7-turn"
		round := row["rounds"].(map[string]any)["1"].(map[string]any)
		round["phase"] = "turn_identified"
		round["stopped"] = true
		result := round["result"].(map[string]any)
		result["state"] = "recovery_required"
		result["outcome"] = "recovery_required"
		result["error_code"] = "codex_helper_recovery_required"
		result["conversation_id"] = "f7-thread"
		result["turn_id"] = "f7-turn"
		result["failure_settlement"] = auth.proof
	})
	if unsafe {
		f7Ledger(t, w.brain, func(db map[string]any) {
			row := db["jobs"].(map[string]any)[accepted.JobID].(map[string]any)
			row["rounds"].(map[string]any)["1"].(map[string]any)["stopped"] = false
		})
	}
	before := f7Ledger(t, w.brain, nil)
	got, err := service.Result(accepted.JobID, 1)
	if err != nil || (!unsafe && got.NextAction != "continue") || got.Recovery.PublicationSettled {
		t.Fatalf("invalid recovery fixture: %+v %v", got, err)
	}
	r.d.Helpers = service
	auth.verify = renewedQualification
	if err := auth.Check(r.ctx, auth.job); err == nil || !strings.Contains(err.Error(), "qualification changed") {
		t.Fatal("old helper authority unexpectedly admits changed qualification", err)
	}
	r.verificationQualifier = renewedQualification
	rt.AttemptAuthority.(*factoryAttemptAuthority).verify = renewedQualification
	r.tickEntity(owner)
	if owner.cur.State != stateNeedsYou {
		t.Fatal("upgrade did not require retry", owner.cur.State)
	}
	if err = Retry(r.ctx, w.deps(), owner.id); err != nil {
		t.Fatal(err)
	}
	owner.evs = w.log(owner.id)
	r.applyRequests(owner)
	holds := 0
	for tick := 0; tick < 3; tick++ {
		r.tickEntity(owner)
		if owner.cur.State == stateNeedsYou {
			holds++
			t.Logf("retry/tick %d: state=%s ref=%s", tick+1, owner.cur.State, owner.enteredBy.TriggerRef)
			if !strings.HasSuffix(owner.enteredBy.TriggerRef, ":helpers-unsettled") {
				t.Fatal("unexpected hold", owner.enteredBy.TriggerRef)
			}
		}
	}
	if unsafe {
		if holds != 3 {
			t.Fatal("unsafe helper did not hold every tick", holds)
		}
		why := r.needsYouWhy(owner, owner.enteredBy)
		for _, want := range []string{accepted.JobID, "round 1", "factory helper result " + accepted.JobID + " --round 1", "factory helper run", "factory retry " + owner.id} {
			if !strings.Contains(why, want) {
				t.Fatalf("reason missing %q: %s", want, why)
			}
		}
		if strings.Contains(why, "drain") {
			t.Fatal("reason proposes global drain", why)
		}
		if after := f7Ledger(t, w.brain, nil); !bytes.Equal(before, after) {
			t.Fatal("unsafe hold mutated helper")
		}
		return
	}
	if holds > 0 {
		t.Fatalf("qualificationHelpersSettled requires Recovery.PublicationSettled even for quiescent recovery_required; repeated helpers-unsettled holds=%d", holds)
	}
	if err = r.qualificationHelpersSettled(owner); err != nil {
		t.Fatalf("qualificationHelpersSettled rejects quiescent recovery_required because Recovery.PublicationSettled is false: %v", err)
	}
	if handled, err := r.refreshCodexQualification(owner, r.ents[id], rt, renewedQualification); handled || err != nil {
		t.Fatalf("renewal failed: %t %v", handled, err)
	}
	owner.evs = w.log(owner.id)
	item.evs = w.log(item.id)
	work, _, _, err := nativeReadActivation(item)
	if err != nil || work.WorkGeneration != oldWork.WorkGeneration || !reflect.DeepEqual(work.Basis, oldWork.Basis) || work.Previous == nil {
		t.Fatal("renewal changed helper ownership", work, err)
	}
	if after := f7Ledger(t, w.brain, nil); !bytes.Equal(before, after) {
		t.Fatal("renewal mutated helper ledger or reservation")
	}
	auth.verify = renewedQualification
	scope, err := auth.Resolve(r.ctx, req)
	if err != nil || scope.Authorization() != auth.job.Scope.Authorization() {
		t.Fatal("renewed activation changed stored scope/lease", scope, err)
	}
	next, err := service.Continue(r.ctx, accepted.JobID, helper.ContinueRequest{SchemaVersion: 1, RequestKey: "f7-continue", ExpectedRound: 1, Prompt: "continue"})
	if err != nil || next.JobID != accepted.JobID || next.Round != 2 {
		t.Fatal("renewed coordinator cannot continue same job", next, err)
	}
	var beforeDB, afterDB map[string]any
	if err = json.Unmarshal(before, &beforeDB); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(f7Ledger(t, w.brain, nil), &afterDB); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(beforeDB["reservations"], afterDB["reservations"]) {
		t.Fatal("continuation changed existing output reservation")
	}
	r.tickEntity(owner)
	if owner.cur.State == stateNeedsYou {
		t.Fatal("renewed owner returned to needs_you")
	}
	// An actual user retry, rather than a synthetic event, produced the renewal.
	found := false
	for _, ev := range owner.evs {
		found = found || ev.Kind == events.KindRequest && ev.Request == RequestRetry
	}
	if !found {
		t.Fatal("retry missing")
	}
}
