package codex

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/session"
)

func TestF9HelperClosureConflictRetainsNamedOwnerHold(t *testing.T) {
	runtime, spec, _, _ := attemptWorld(t)
	ref := preparedAttempt(t, runtime, spec)
	calls := 0
	runtime.ControlRecovery = sealedControlRecoveryFunc(func(context.Context, effects.AttemptKey) error {
		calls++
		return fmt.Errorf("helper job-f9 round 3 admission request differs: %w", helper.ErrConflict)
	})
	err := runtime.CloseAttempt(context.Background(), ref, "shutdown")
	var held *attemptRecoveryHeldError
	if !errors.As(err, &held) || !errors.Is(err, helper.ErrConflict) {
		t.Fatalf("closure conflict lacks a retained hold: %v", err)
	}
	view, err := runtime.InspectCoordinatorAttempt(context.Background(), ref.SessionID)
	if err != nil || view.Stage != "sealing" || view.RecoveryReason != "helper_settlement_blocked" || !view.NextCheckAt.After(time.Now()) {
		t.Fatalf("blocked closure did not retain its retry: %+v %v", view, err)
	}
	for range 3 {
		if err := runtime.RecoverAttempts(context.Background()); err != nil {
			t.Fatalf("held recovery repeated a tick error: %v", err)
		}
	}
	if calls != 1 {
		t.Fatalf("blocked recovery retried before due: %d", calls)
	}
	inventory, err := New(runtime.Brain, runtime.FactoryBin).List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	lookup := inventory.Lookup(spec.Name)
	if lookup.Presence != session.Quarantined || lookup.Reservation.OwnerID != spec.Task || lookup.Reservation.AttemptID != ref.AttemptID || !strings.Contains(lookup.Reservation.Reason, "helper_settlement_blocked") || !strings.Contains(lookup.Reservation.Reason, "job-f9") || !strings.Contains(lookup.Reservation.Reason, "admission request differs") {
		t.Fatalf("owner cannot see the job and reason: %+v", lookup)
	}
	before, err := runtime.readAttempt(ref)
	if err != nil {
		t.Fatal(err)
	}
	_, err = runtime.mutateAttempt(ref, before.Revision, "recovery", func(n *Record) error {
		n.Recovery.NextCheckAt = time.Now().Add(-time.Second)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime.ControlRecovery = sealedControlRecoveryFunc(func(context.Context, effects.AttemptKey) error { calls++; return nil })
	if err := runtime.RecoverAttempts(context.Background()); err != nil {
		t.Fatal(err)
	}
	after, err := runtime.readAttempt(ref)
	if err != nil || after.Stage != attemptClosed || after.Recovery != nil || after.Closure == nil || calls != 2 {
		t.Fatalf("due recovery did not close the same attempt: stage=%s recovery=%+v calls=%d err=%v", after.Stage, after.Recovery, calls, err)
	}
}

func TestF9UnknownClosureFailureRetainsNamedHold(t *testing.T) {
	runtime, spec, _, _ := attemptWorld(t)
	ref := preparedAttempt(t, runtime, spec)
	cause := errors.New("control for helper job-f9 has incomplete evidence")
	runtime.ControlRecovery = sealedControlRecoveryFunc(func(context.Context, effects.AttemptKey) error { return cause })
	if err := runtime.CloseAttempt(context.Background(), ref, "shutdown"); !errors.Is(err, cause) {
		t.Fatal("hold lost its cause", err)
	}
	view, err := New(runtime.Brain, runtime.FactoryBin).InspectCoordinatorAttempt(context.Background(), ref.SessionID)
	if err != nil || view.Stage != "sealing" || view.RecoveryReason != "closure_blocked" || view.RecoveryDetail != cause.Error() || !view.NextCheckAt.After(time.Now()) {
		t.Fatalf("unknown closure failure remained silent: %+v %v", view, err)
	}
}
