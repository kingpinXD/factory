package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/executor"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/session"
	"github.com/kingpinXD/factory/internal/store"
)

type f9PauseSealedRecovery struct{}

func (f9PauseSealedRecovery) RecoverSealedControls(context.Context, effects.AttemptKey) error {
	return codex.ErrObservationUnknown
}

func f9UpgradedQualification(ctx context.Context, brain string, selected executor.Selection) (codex.Contract2AcceptanceRef, error) {
	next, err := renewedQualification(ctx, brain, selected)
	next.Binding = strings.Repeat("d", 64)
	return next, err
}

func f9TimeoutCloseFixture(t *testing.T, sealed bool) (*world, *codex.Runtime, string, CoordinatorCloseRequest) {
	t.Helper()
	ctx := context.Background()
	w, runtime, spec := factoryAttemptGuardFixture(t)
	ref, err := runtime.PrepareAttempt(ctx, spec, "sealed-upgrade")
	if err != nil {
		t.Fatal(err)
	}
	d := w.deps()
	d.Runtimes = map[string]session.Runtime{"codex": runtime}
	d.Now = time.Now
	r, err := readRun(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	r.dry = false
	r.now = time.Now().UTC()
	item, owner, sess := r.ents["e1-w1"], r.ents["e1-s1"], r.ents["e1-s1-orchestrator"]
	if err = r.ensureSetWorkAuthorities(owner, b2Qualification); err != nil {
		t.Fatal(err)
	}
	next := item.cur
	next.Since, next.Attempt = r.now, next.Attempt+1
	if moved, err := r.move(item, next, blueprint.TriggerTick, timeoutRef+"sealed-upgrade"); err != nil || !moved {
		t.Fatal(moved, err)
	}
	closeRef, err := r.captureWorkTimeoutCloseLocked(item, sess)
	if err != nil {
		t.Fatal("capture timeout close", err)
	}
	event, err := (ProgramEffects{Brain: w.brain}).boundEffectEvent(closeRef.Event)
	if err != nil {
		t.Fatal(err)
	}
	var request CoordinatorCloseRequest
	if err = json.Unmarshal([]byte(event.Text), &request); err != nil {
		t.Fatal(err)
	}
	if sealed {
		original := runtime.ControlRecovery
		runtime.ControlRecovery = f9PauseSealedRecovery{}
		if err := recoverRequestedCoordinators(ctx, w.brain, runtime); !errors.Is(err, codex.ErrObservationUnknown) {
			t.Fatalf("expected stopped closure after seal: %v", err)
		}
		runtime.ControlRecovery = original
		f9ExpirePreparedSealHold(t, w, runtime, ref)
	}
	return w, runtime, sess.id, request
}

func TestF9SealedTimeoutClosureSurvivesVerifiedUpgrade(t *testing.T) {
	w, runtime, _, request := f9TimeoutCloseFixture(t, true)
	before, err := runtime.InspectCoordinatorAttempt(context.Background(), request.Attempt.SessionID)
	if err != nil || before.CloseCause == nil {
		t.Fatal("missing original seal cause", err)
	}
	originalCause := *before.CloseCause
	runtime.AttemptAuthority.(*factoryAttemptAuthority).verify = f9UpgradedQualification
	if err := recoverRequestedCoordinators(context.Background(), w.brain, runtime); err != nil {
		t.Fatal("preexisting sealed timeout blocked by new verified binary", err)
	}
	view, err := runtime.InspectCoordinatorAttempt(context.Background(), request.Attempt.SessionID)
	if err != nil || view.Stage != "closed" || view.CloseCause == nil || *view.CloseCause != originalCause || view.SealReason != "shutdown" {
		t.Fatalf("upgrade changed seal or failed closure: %+v %v", view, err)
	}
	if err := runtime.ValidateAttemptClosure(context.Background(), codex.AttemptClosureRef{Attempt: view.Ref, ClosureSHA256: view.ClosureSHA256}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := nativeAuthority(context.Background(), w.brain, request.Authority.EpicID, request.Authority.OwnerID, true, nil, f9UpgradedQualification); err == nil {
		t.Fatal("historical closure granted current work without qualification renewal")
	}
}

func TestF9SealedTimeoutUpgradeKeepsAuthorityGuards(t *testing.T) {
	for _, change := range []string{"unsealed", "missing_qualification", "empty_qualification", "changed_selection", "foreign_owner", "authority_revision", "changed_cause", "changed_request", "changed_ownership"} {
		t.Run(change, func(t *testing.T) {
			w, runtime, sessionID, request := f9TimeoutCloseFixture(t, change != "unsealed")
			verify := nativeAcceptance(f9UpgradedQualification)
			switch change {
			case "missing_qualification":
				verify = func(context.Context, string, executor.Selection) (codex.Contract2AcceptanceRef, error) {
					return codex.Contract2AcceptanceRef{}, codex.ErrAcceptancePending
				}
			case "empty_qualification":
				verify = func(context.Context, string, executor.Selection) (codex.Contract2AcceptanceRef, error) {
					return codex.Contract2AcceptanceRef{}, nil
				}
			case "changed_selection":
				selected, err := executor.ReadSelection(w.brain, "e1")
				if err != nil {
					t.Fatal(err)
				}
				selected.ContainerImageID = "changed-image"
				data, err := json.Marshal(selected)
				if err != nil {
					t.Fatal(err)
				}
				put(t, store.Factory(w.brain)+"/executors/e1/selection.json", string(data))
			case "foreign_owner":
				request.Authority.OwnerID = "e1-w1"
			case "authority_revision":
				request.Authority.Revision = strings.Repeat("e", 64)
			case "changed_cause":
				request.Cause.Sequence--
			case "changed_request":
				request.Work = &helper.Scope{CodexContract: 2, WorkID: "e1-w1"}
			case "changed_ownership":
				put(t, store.InputsPath(w.dir("e1-s1")), "id: e1-s1\nepic: e1\nitems: []\n")
			}
			err := validateCoordinatorCloseLocked(context.Background(), w.brain, runtime, verify, sessionID, request, time.Now())
			if err == nil {
				t.Fatal("unsafe upgrade closure admitted", change)
			}
			view, readErr := runtime.InspectCoordinatorAttempt(context.Background(), request.Attempt.SessionID)
			want := "sealing"
			if change == "unsealed" {
				want = "prepared"
			}
			if readErr != nil || view.Stage != want {
				t.Fatalf("denied closure changed attempt: %+v %v", view, readErr)
			}
		})
	}
}

func f9ExpirePreparedSealHold(t *testing.T, w *world, runtime *codex.Runtime, ref codex.AttemptRef, reason ...string) {
	t.Helper()
	expectedReason := "closure_unconfirmed"
	if len(reason) > 0 {
		expectedReason = reason[0]
	}
	name := filepath.Join(store.Factory(w.brain), "codex", "sessions", ref.SessionID, "attempts", ref.AttemptID, "state.json")
	before, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var record codex.Record
	if err := json.Unmarshal(before, &record); err != nil {
		t.Fatal(err)
	}
	if record.Claimed || record.Host != (codex.ProcessIdentity{}) || record.Server != (codex.ProcessIdentity{}) || record.Stage != "sealing" || record.Seal == nil || record.Seal.Cause == nil || record.Recovery == nil || record.Recovery.Reason != expectedReason || !record.Recovery.NextCheckAt.After(time.Now()) {
		t.Fatal("fixture did not stop a never-launched sealed attempt")
	}
	if err := recoverRequestedCoordinators(context.Background(), w.brain, runtime); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(name)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("before-due poll changed seal", err)
	}
	unlock, err := store.Lock(w.brain, "codex-session-"+ref.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	record.Recovery.NextCheckAt = time.Now().UTC().Add(-time.Second)
	if err := effectWriteJSON(name, record); err != nil {
		t.Fatal(err)
	}
}
