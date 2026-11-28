package reconcile

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
)

type f9BlockedControlRecovery struct{}

func (f9BlockedControlRecovery) RecoverSealedControls(context.Context, effects.AttemptKey) error {
	return fmt.Errorf("helper job-f9 round 3 admission proof incomplete: %w", helper.ErrConflict)
}

func TestF9HelperClosureHoldReachesOwnerAvailability(t *testing.T) {
	w, r, runtime, owner, item, _, name := normalManagerWorkFixture(t)
	view, err := runtime.InspectCoordinatorAttemptByName(r.ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	closing := *runtime
	closing.AttemptAuthority = b2AttemptAuthority{w.brain}
	closing.ControlRecovery = f9BlockedControlRecovery{}
	if err := closing.CloseAttempt(r.ctx, view.Ref, "shutdown"); err == nil {
		t.Fatal("incomplete helper proof closed the attempt")
	}
	view, err = codex.New(w.brain, "").InspectCoordinatorAttemptByName(r.ctx, name)
	if err != nil || view.Stage != "sealing" || view.RecoveryReason != "helper_settlement_blocked" {
		t.Fatal("blocked attempt lost its named hold", view, err)
	}
	r.prepareAvailability()
	r.codexQuota(item, false)
	r.inventory("codex")
	r.observeAvailabilityHolds()
	saved, err := store.ReadOverall(w.brain)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{owner.id, item.id} {
		found := false
		for _, hold := range saved.AvailabilityHolds {
			if (id == owner.id && hold.Scope.WorkID == "" || id == item.id && hold.Scope.WorkID == item.id) && hold.Scope.OwnerID == owner.id && hold.To.IsZero() && strings.Contains(hold.Reason, "helper_settlement_blocked") && strings.Contains(hold.Reason, "job-f9") && strings.Contains(hold.Reason, "admission proof incomplete") {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s has no visible helper closure hold: %+v", id, saved.AvailabilityHolds)
		}
	}
}
