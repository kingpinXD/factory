package reconcile

import (
	"context"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/executor"
	"github.com/kingpinXD/factory/internal/fsm"
)

func laterQualification(ctx context.Context, brain string, selected executor.Selection) (codex.Contract2AcceptanceRef, error) {
	ref, err := b2Qualification(ctx, brain, selected)
	ref.ReceiptSHA256 = strings.Repeat("d", 64)
	return ref, err
}

func TestQualificationHoldFollowsLaterVerification(t *testing.T) {
	w, r, _ := b2World(t)
	owner := r.ents["e1"]
	b2Activate(t, r, owner.id)
	owner.evs = w.log(owner.id)
	r.verificationQualifier = renewedQualification
	r.tickEntity(owner)
	heldA := owner.enteredBy
	if owner.cur.State != stateNeedsYou {
		t.Fatalf("first change left epic in %s", owner.cur.State)
	}
	r.verificationQualifier = laterQualification
	for range 2 {
		r.tickEntity(owner)
	}
	refreshed := owner.enteredBy
	if owner.cur.State != stateNeedsYou || refreshed.Seq == heldA.Seq || !strings.HasSuffix(refreshed.TriggerRef, strings.Repeat("d", 64)) {
		t.Fatalf("hold still names the earlier verification: %+v", refreshed)
	}
	if moves := w.moves(owner.id); strings.Count(strings.Join(moves, " "), "→needs_you") != 2 {
		t.Fatalf("hold refreshed more than once: %v", moves)
	}
	if why := r.needsYouWhy(owner, refreshed); !strings.Contains(why, "factory retry e1") {
		t.Fatal("refreshed hold omits retry command", why)
	}
	if err := Retry(r.ctx, w.deps(), owner.id); err != nil {
		t.Fatal(err)
	}
	owner.evs = w.log(owner.id)
	r.applyRequests(owner)
	if owner.cur.State != heldA.From {
		t.Fatalf("retry returned to %s, want %s", owner.cur.State, heldA.From)
	}
	if ref, held := r.codexQualificationChanged(owner); held {
		t.Fatal("one retry after the later verification did not authorize renewal", ref)
	}
}

func TestQualificationRetryBeforeLaterVerificationDoesNotAuthorizeIt(t *testing.T) {
	for _, order := range []string{"applied-first", "refreshed-first"} {
		t.Run(order, func(t *testing.T) {
			w, r, _ := b2World(t)
			owner := r.ents["e1"]
			b2Activate(t, r, owner.id)
			owner.evs = w.log(owner.id)
			r.verificationQualifier = renewedQualification
			r.tickEntity(owner)
			if err := Retry(r.ctx, w.deps(), owner.id); err != nil {
				t.Fatal(err)
			}
			owner.evs = w.log(owner.id)
			r.verificationQualifier = laterQualification
			if order == "refreshed-first" {
				// The hold is refreshed before the tick applies the older retry.
				if err := r.refreshQualificationHold(owner); err != nil {
					t.Fatal(err)
				}
				if !strings.HasSuffix(owner.enteredBy.TriggerRef, strings.Repeat("d", 64)) {
					t.Fatal("fixture did not refresh the hold", owner.enteredBy.TriggerRef)
				}
			}
			r.tickEntity(owner)
			if ref, held := r.codexQualificationChanged(owner); !held {
				t.Fatal("retry recorded before the later verification authorized it", ref)
			}
			if owner.cur.State != stateNeedsYou {
				t.Fatalf("owner left in %s, want needs_you for the later verification", owner.cur.State)
			}
		})
	}
}

// F13: a hold recovered after an illicit release also follows a later verification.
func TestQualificationRecoveredHoldFollowsLaterVerification(t *testing.T) {
	w, r, _ := b2World(t)
	owner := r.ents["e1"]
	if _, err := r.move(owner, fsm.Cur{State: epicChecking, Since: r.now}, blueprint.TriggerTick, "fixture:checking"); err != nil {
		t.Fatal(err)
	}
	b2Activate(t, r, owner.id)
	owner.evs = w.log(owner.id)
	r.verificationQualifier = renewedQualification
	r.tickEntity(owner)
	if _, err := r.move(owner, fsm.Cur{State: epicChecking, Since: r.now}, blueprint.TriggerFile, "replan:old"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.refreshCodexQualification(owner, nil, &codex.Runtime{}, renewedQualification); err != nil || !strings.Contains(owner.enteredBy.TriggerRef, ":recovered:") {
		t.Fatalf("fixture did not recover the hold: %s %v", owner.enteredBy.TriggerRef, err)
	}
	r.verificationQualifier = laterQualification
	r.tickEntity(owner)
	if !strings.HasSuffix(owner.enteredBy.TriggerRef, strings.Repeat("d", 64)) {
		t.Fatal("recovered hold not refreshed", owner.enteredBy.TriggerRef)
	}
	if err := Retry(r.ctx, w.deps(), owner.id); err != nil {
		t.Fatal(err)
	}
	owner.evs = w.log(owner.id)
	r.applyRequests(owner)
	if owner.cur.State != epicChecking {
		t.Fatalf("retry returned to %s, want %s", owner.cur.State, epicChecking)
	}
	if ref, held := r.codexQualificationChanged(owner); held {
		t.Fatal("retry did not authorize renewal", ref)
	}
}

func TestQualificationBaseDropsSuffixes(t *testing.T) {
	base := codexQualificationRef + "old:new"
	for _, ref := range []string{base, base + ":recovered:5", base + ":closure-unconfirmed", base + ":helpers-unsettled"} {
		if got := qualificationBase(ref); got != qualificationBase(base) {
			t.Fatalf("%s: base %q, want %q", ref, got, qualificationBase(base))
		}
	}
	if qualificationBase(base) == qualificationBase(codexQualificationRef+"old:later") {
		t.Fatal("a later verification has the same base")
	}
}
