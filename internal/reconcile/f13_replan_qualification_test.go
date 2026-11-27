package reconcile

import (
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/fsm"
)

func TestReplanQualificationHoldKeepsSignalsPending(t *testing.T) {
	for _, timing := range []string{"older", "newer"} {
		t.Run(timing, func(t *testing.T) {
			w, r, _ := b2World(t)
			owner := r.ents["e1"]
			if _, err := r.move(owner, fsm.Cur{State: epicChecking, Prev: []string{epicPlanned}, Since: r.now}, blueprint.TriggerTick, "fixture:checking"); err != nil {
				t.Fatal(err)
			}
			if _, err := r.append(owner, events.Event{Kind: events.KindDone, Sender: events.SenderProgram, TriggerRef: seqRef(owner.enteredBy), Text: everyIssue, Key: "signal:fixture"}); err != nil {
				t.Fatal(err)
			}
			if _, err := r.append(owner, events.Event{Kind: events.KindMessage, Sender: events.SenderProgram, Text: "previous scoped re-check", Key: "recheck:" + seqRef(owner.enteredBy)}); err != nil {
				t.Fatal(err)
			}
			b2Activate(t, r, owner.id)
			owner.evs = w.log(owner.id)
			old, _, _, _ := nativeReadActivation(owner)
			replan := func() {
				if _, err := r.append(owner, events.Event{Kind: events.KindRequest, Sender: senderUser, Recipient: recipientRecheck, Request: signalReplan, Text: "retain this request"}); err != nil {
					t.Fatal(err)
				}
			}
			if timing == "older" {
				replan()
			}
			r.verificationQualifier = renewedQualification
			r.tickEntity(owner)
			if timing == "newer" {
				replan()
				r.tickEntity(owner)
			}
			_, _, authorityErr := nativeAuthority(r.ctx, w.brain, owner.entry.Epic, owner.id, true, nil, renewedQualification)
			retryErr := Retry(r.ctx, w.deps(), owner.id)
			t.Logf("moves=%v authority=%v retry=%v", w.moves(owner.id), authorityErr, retryErr)
			if owner.cur.State != stateNeedsYou {
				t.Fatalf("replan released qualification hold to %s", owner.cur.State)
			}
			if retryErr != nil {
				t.Fatal(retryErr)
			}
			if len(pendingSignals(owner)) != 1 {
				t.Fatal("replan consumed while qualification held")
			}
			current, _, _, _ := nativeReadActivation(owner)
			if current.Acceptance != old.Acceptance {
				t.Fatal("replan renewed authority")
			}
			owner.evs = w.log(owner.id)
			r.applyRequests(owner)
			if owner.cur.State != epicChecking {
				t.Fatal("retry did not release hold", owner.cur.State)
			}
			if len(pendingSignals(owner)) != 1 {
				t.Fatal("retry consumed replan before qualification renewal")
			}
			if ref, held := r.codexQualificationChanged(owner); held {
				t.Fatal("successful retry did not authorize renewal", ref)
			}
		})
	}
}

func TestReplanOnlyReleasesItsIntendedNeedsYouHolds(t *testing.T) {
	for _, test := range []struct {
		ref      string
		released bool
	}{
		{codexQualificationRef + "fixture", false},
		{unknownCodexDeliveryRef + "fixture", false},
		{publicationHoldRef + "fixture", false},
		{missingRecheckScopeRef + "fixture", true},
		{plansRefusedRef + "fixture", true},
	} {
		t.Run(test.ref, func(t *testing.T) {
			_, r, _ := b2World(t)
			ep := r.ents["e1"]
			if _, err := r.move(ep, fsm.Cur{State: stateNeedsYou, Prev: []string{epicPlanned}, Since: r.now}, blueprint.TriggerTick, test.ref); err != nil {
				t.Fatal(err)
			}
			if _, err := r.append(ep, events.Event{Kind: events.KindRequest, Sender: senderUser, Recipient: recipientRecheck, Request: signalReplan, Text: "new scope"}); err != nil {
				t.Fatal(err)
			}
			moved, err := r.try(ep, epicChecking, blueprint.TriggerFile)
			if err != nil || moved != test.released {
				t.Fatalf("replan moved=%v error=%v want moved=%v", moved, err, test.released)
			}
			if !test.released && len(pendingSignals(ep)) != 1 {
				t.Fatal("blocked replan consumed")
			}
		})
	}
}

func TestQualificationManagerRecoversStrandedReplanHold(t *testing.T) {
	w, r, _ := b2World(t)
	owner := r.ents["e1"]
	if _, err := r.move(owner, fsm.Cur{State: epicChecking, Since: r.now}, blueprint.TriggerTick, "fixture:checking"); err != nil {
		t.Fatal(err)
	}
	b2Activate(t, r, owner.id)
	owner.evs = w.log(owner.id)
	r.verificationQualifier = renewedQualification
	r.tickEntity(owner)
	hold := owner.enteredBy
	// Preserve the actual historical key before reproducing the old illicit release.
	if _, err := r.move(owner, fsm.Cur{State: epicChecking, Since: r.now}, blueprint.TriggerFile, "replan:old"); err != nil {
		t.Fatal(err)
	}
	if err := Retry(r.ctx, w.deps(), owner.id); err == nil || !strings.Contains(err.Error(), "not an allowed move") {
		t.Fatal("fixture was not stranded", err)
	}
	for range 2 {
		handled, err := r.refreshCodexQualification(owner, nil, &codex.Runtime{}, renewedQualification)
		if err != nil || !handled || owner.cur.State != stateNeedsYou {
			t.Fatalf("stranded qualification recovery: handled=%v state=%s error=%v", handled, owner.cur.State, err)
		}
	}
	if owner.enteredBy.Seq == hold.Seq {
		t.Fatal("recovery reused old hold instead of recording a new occurrence")
	}
	if why := r.needsYouWhy(owner, owner.enteredBy); !strings.Contains(why, "factory retry e1") {
		t.Fatal("recovery omits retry command", why)
	}
	if err := Retry(r.ctx, w.deps(), owner.id); err != nil {
		t.Fatal(err)
	}
	owner.evs = w.log(owner.id)
	r.applyRequests(owner)
	if ref, held := r.codexQualificationChanged(owner); held {
		t.Fatal("recovered hold retry did not release authority renewal", ref)
	}
}

func TestQualificationStrandedPlannerRetryRenewsActualAttempt(t *testing.T) {
	testCodexCoordinatorRetryClosesActiveAttempt(t, renewedQualification, "stranded-planner")
}
