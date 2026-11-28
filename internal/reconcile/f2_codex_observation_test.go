package reconcile

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/session"
	"github.com/kingpinXD/factory/internal/store"
)

func TestF2CodexOccupiedInitialSlotWaitsButUnknownObservationFails(t *testing.T) {
	for _, activated := range []bool{false, true} {
		for _, presence := range []session.Presence{session.Present, session.Unknown, session.Quarantined} {
			t.Run(fmt.Sprintf("presence=%d/activated=%v", presence, activated), func(t *testing.T) {
				w, r, rt, owner := ordinaryManagerFixture(t)
				id, name := r.sessionSlot(owner, componentOrchestrator)
				sess, err := r.create(id, store.Entry{Kind: blueprint.MachineSession, Epic: owner.entry.Epic, Dir: filepath.Join(owner.entry.Dir, "sessions/orchestrator")}, &SessionInputs{Name: name, Component: componentOrchestrator, Task: owner.id}, blueprint.TriggerTick)
				if err != nil {
					t.Fatal(err)
				}
				if activated {
					owner.st.Lease = 1
					if _, err := r.grantLease(owner, "fixture initial lease"); err != nil {
						t.Fatal(err)
					}
					if err := syncOwnership(owner); err != nil {
						t.Fatal(err)
					}
					b2Activate(t, r, owner.id)
				}
				inventory := session.Inventory{Complete: presence != session.Unknown}
				if presence == session.Present {
					inventory.Sessions = []session.Session{{Ref: session.Ref{Executor: "codex", Name: name, ID: strings.Repeat("a", 64), PID: 4201, EpicID: owner.entry.Epic}, OwnerID: owner.id, State: "done", Status: "idle"}}
				} else if presence == session.Quarantined {
					inventory.Quarantined = []session.Reservation{{Executor: "codex", Name: name, Reason: "host_absent"}}
				}
				r.inventories = map[string]session.Inventory{"codex": inventory}
				var out bytes.Buffer
				r.d.Out = &out
				err = managerTickCall(t, w.brain, func() error { return r.prepareInitialCodexCoordinator(owner, sess, rt, b2Qualification) })
				if presence == session.Present {
					if err != nil || !strings.Contains(out.String(), "codex_slot_busy") {
						t.Fatalf("healthy occupied slot should wait: error=%v output=%q", err, out.String())
					}
				} else if !errors.Is(err, codex.ErrObservationUnknown) {
					t.Fatalf("uncertain slot lost error: %v", err)
				}
				if _, err := rt.InspectCoordinatorAttemptByName(r.ctx, name); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("occupied or uncertain slot created an attempt: %v", err)
				}
			})
		}
	}
}

func TestF2CodexIdleContextTelemetryWaitsButFaultsRemainErrors(t *testing.T) {
	w, r, rt, owner := ordinaryManagerFixture(t)
	id, name := r.sessionSlot(owner, componentOrchestrator)
	rt.AttemptCapabilities = managerDenyCapabilities{}
	if err := managerTickCall(t, w.brain, func() error { return r.startSession(owner, componentOrchestrator, id, name) }); err == nil || !strings.Contains(err.Error(), "UNIT stop before bootstrap") {
		t.Fatal("fixture did not prepare", err)
	}
	view, err := rt.InspectCoordinatorAttemptByName(r.ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(store.Factory(w.brain), "codex/sessions", view.Ref.SessionID, "attempts", view.Ref.AttemptID, "state.json")
	var prepared codex.Record
	if err := store.ReadJSON(file, &prepared); err != nil {
		t.Fatal(err)
	}
	// The inventory is the injected healthy observation; Context reads the real attempt record.
	data, _ := json.Marshal(prepared)
	var claimed map[string]any
	if err := json.Unmarshal(data, &claimed); err != nil {
		t.Fatal(err)
	}
	claimed["stage"], claimed["claimed"], claimed["effects_initialized"] = "claimed", true, true
	claimed["host"] = codex.ProcessIdentity{PID: 4201, Group: 4201, Birth: "fixture-host"}
	claimed["server"] = codex.ProcessIdentity{PID: 4202, Group: 4201, Birth: "fixture-server"}
	claimed["thread_id"] = "fixture-thread"
	base, _ := json.Marshal(claimed)
	for _, tc := range []struct {
		name               string
		idle, stale, fault bool
	}{
		{name: "idle_missing", idle: true},
		{name: "idle_stale", idle: true, stale: true},
		{name: "working_missing"},
		{name: "idle_malformed", idle: true, fault: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var record map[string]any
			if err := json.Unmarshal(base, &record); err != nil {
				t.Fatal(err)
			}
			state, status := "active", "busy"
			if tc.idle {
				state, status = "idle", "idle"
			}
			record["state"] = state
			if tc.stale {
				record["context_window"], record["context_tokens"], record["context_at"] = 200000, 40000, time.Now().UTC().Add(-time.Hour)
			}
			if tc.fault {
				record["revision"] = 0
			}
			if err := store.WriteJSON(file, record); err != nil {
				t.Fatal(err)
			}
			r.inventories = map[string]session.Inventory{"codex": {Complete: true, Sessions: []session.Session{{Ref: session.Ref{Executor: "codex", ID: view.Ref.SessionID, Name: name, PID: 4201, ConversationID: "fixture-thread", EpicID: owner.entry.Epic, Generation: prepared.Spec.Generation, AttemptID: view.Ref.AttemptID}, OwnerID: owner.id, State: "done", Status: status}}}}
			var out bytes.Buffer
			r.d.Out, r.errs = &out, nil
			r.measure(r.ents[id])
			if tc.idle && !tc.fault {
				if len(r.errs) != 0 || !strings.Contains(out.String(), "codex_context_telemetry_pending") {
					t.Fatalf("idle telemetry should wait: errors=%v output=%q", r.errs, out.String())
				}
				if err := managerTickCall(t, w.brain, func() error { return r.manageCodexCoordinator(owner, r.ents[id]) }); err != nil {
					t.Fatal("healthy claimed idle coordinator failed", err)
				}
			} else if len(r.errs) != 1 {
				t.Fatalf("fault was hidden: errors=%v output=%q", r.errs, out.String())
			}
		})
	}
}
