package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/session"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

type f9AdmissionAuthority struct{ *f7Authority }

func (a f9AdmissionAuthority) ValidateControlIngress(ctx context.Context, s helper.ControlIngressSource) error {
	return a.validateControlIngress(ctx, s, b2Qualification)
}

func f9EnrollHelperControl(t *testing.T, w *world, rt *codex.Runtime, ref codex.AttemptRef, s helper.Service, call, op string, payload any) controlEnrollmentCut {
	t.Helper()
	var state codex.Record
	if err := store.ReadJSON(filepath.Join(w.brain, "factory/codex/sessions", ref.SessionID, "attempts", ref.AttemptID, "state.json"), &state); err != nil {
		t.Fatal(err)
	}
	id := effects.ControlID{Attempt: effects.AttemptKey{SessionID: ref.SessionID, AttemptID: ref.AttemptID}, ThreadID: state.ThreadID, TurnID: state.TurnID, CallID: call}
	wire, err := json.Marshal(map[string]any{"op": op, "payload": payload})
	if err != nil {
		t.Fatal(err)
	}
	original, err := controlrecord.NewOriginal(toolcontract.FactoryControl, wire, &id, nil)
	if err != nil {
		t.Fatal(err)
	}
	sourceRef, err := controlrecord.StoreOriginal(w.brain, original)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := codex.CaptureProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	source, err := buildControlIngressLocked(context.Background(), w.brain, sourceRef, controlrecord.LocalWriter{PID: writer.PID, Group: writer.Group, Birth: writer.Birth}, b2Qualification)
	if err != nil {
		t.Fatal(err)
	}
	witness, err := s.CaptureControlAdmission(context.Background(), sourceRef, source)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := rt.Effects.EnrollControl(context.Background(), id, source.Input)
	if err != nil {
		t.Fatal(err)
	}
	return controlEnrollmentCut{Original: sourceRef, Witness: witness, Control: receipt}
}

// Provider failure settlement is injected at the same bounded seam as F7. The
// coordinator processes, control admissions, ledger commits and timeout closure run normally.
func TestF9RecoveryClosesTimedOutCoordinatorAfterTwoHelperContinues(t *testing.T) {
	if isolatedParallelTest(t) {
		return
	}
	for _, scenario := range []struct{ refused, upgrade bool }{{false, false}, {true, false}, {true, true}} {
		refused := scenario.refused
		t.Run(fmt.Sprintf("refused-correction=%t/upgrade=%t", refused, scenario.upgrade), func(t *testing.T) {
			ctx := t.Context()
			if deadline, ok := t.Deadline(); ok {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, deadline.Add(-time.Second))
				defer cancel()
			}
			w, _, _ := b2World(t)
			initial := w.log("e1-w1")
			initial[0].To = stateStarting
			var log []byte
			for _, ev := range initial {
				raw, err := json.Marshal(ev)
				if err != nil {
					t.Fatal(err)
				}
				log = append(log, append(raw, '\n')...)
			}
			put(t, store.EventsPath(w.dir("e1-w1")), string(log))
			rt, ref := b2ReadyCoordinator(t, w)
			initializeReadFixtureSessionRegistration(t, w)
			r, err := newRun(ctx, w.deps(), false)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.loadBlueprint(); err != nil {
				t.Fatal(err)
			}
			r.attachMachines()
			b2Activate(t, r, "e1-s1")
			rt.AttemptAuthority = &factoryAttemptAuthority{brain: w.brain, runtime: rt, verify: b2Qualification}
			r.d.Runtimes = map[string]session.Runtime{"codex": rt}
			r.now = time.Now().UTC()
			r.d.Now = time.Now
			r.d.Quotas = map[string]helper.UsageReader{"codex": b2CodexUsage{}}
			item, owner, sess := r.ents["e1-w1"], r.ents["e1-s1"], r.ents["e1-s1-orchestrator"]
			b2Activate(t, r, item.id)
			if _, err := r.append(item, events.Event{Kind: events.KindStart, Sender: owner.id, Text: "explore"}); err != nil {
				t.Fatal(err)
			}
			r.tickEntity(item)
			if item.cur.State != "exploring" {
				t.Fatalf("work did not enter exploring: %s errors=%v", item.cur.State, r.errs)
			}
			b2Activate(t, r, item.id)
			auth := f9AdmissionAuthority{&f7Authority{NativeAuthority: NativeAuthority{w.brain}, verify: b2Qualification}}
			service := helper.Service{Brain: w.brain, Authority: auth}
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			programme, err := NewProgramEffects(w.brain, binary)
			if err != nil {
				t.Fatal(err)
			}
			domain := programme.Service()
			rt.Effects = &domain
			recovery, err := NewControlOperationRecovery(programme)
			if err != nil {
				t.Fatal(err)
			}
			recovery.helpers = service
			rt.ControlRecovery = recovery
			upgradeSealed, upgraded := false, false
			if scenario.upgrade {
				rt.ControlRecovery = sealedControlRecoveryForRequestTest(func(ctx context.Context, key effects.AttemptKey) error {
					if !upgradeSealed {
						upgradeSealed = true
						return codex.ErrObservationUnknown
					}
					return recovery.RecoverSealedControls(ctx, key)
				})
			}
			request := helper.Request{SchemaVersion: 1, RequestKey: "f9-helper", WorkID: item.id, OwnerID: owner.id, SetID: owner.id, Lease: owner.st.Lease, Component: "explorer", Prompt: "inspect", OutputPath: filepath.Join(item.entry.Dir, "explore.v2.md")}
			submit := f9EnrollHelperControl(t, w, rt, ref, service, "submit", "helper_submit", request)
			accepted, err := service.SubmitControl(ctx, submit.Witness, enrollmentSnapshot(t, w.brain, submit))
			if err != nil {
				t.Fatal(err)
			}
			var refusedOriginal controlrecord.OriginalRequestRef
			settle := func(round int) {
				t.Helper()
				auth.job, err = service.Job(accepted.JobID)
				if err != nil {
					t.Fatal(err)
				}
				auth.job.State = "recovery_required"
				auth.job.ConversationID = "f9-helper-thread"
				auth.job.TurnID = fmt.Sprintf("f9-helper-turn-%d", round)
				auth.proof = helper.FailureSettlementRef{Path: filepath.Join(w.brain, fmt.Sprintf("failure-%d.json", round)), SHA256: strings.Repeat("a", 64)}
				f7Ledger(t, w.brain, func(db map[string]any) {
					row := db["jobs"].(map[string]any)[accepted.JobID].(map[string]any)
					job := row["job"].(map[string]any)
					job["state"] = "recovery_required"
					job["conversation_id"] = auth.job.ConversationID
					job["turn_id"] = auth.job.TurnID
					q := row["rounds"].(map[string]any)[strconv.Itoa(round)].(map[string]any)
					q["phase"] = "turn_identified"
					q["stopped"] = true
					q["published"] = true
					q["delivered"] = true
					result := q["result"].(map[string]any)
					result["state"] = "recovery_required"
					result["outcome"] = "recovery_required"
					result["error_code"] = "codex_helper_recovery_required"
					result["conversation_id"] = auth.job.ConversationID
					result["turn_id"] = auth.job.TurnID
					result["failure_settlement"] = auth.proof
				})
			}
			for round := 1; round <= 3; round++ {
				settle(round)
				if round == 3 {
					break
				}
				input := toolcontract.ContinueInput{JobID: accepted.JobID, Request: helper.ContinueRequest{SchemaVersion: 1, RequestKey: fmt.Sprintf("f9-continue-%d", round+1), ExpectedRound: round, Prompt: "recover helper", AcknowledgedChildren: []string{}}}
				if round == 1 && refused {
					input.Request.OutputPath = filepath.Join(item.entry.Dir, "explore.v3.md")
					bad := f9EnrollHelperControl(t, w, rt, ref, service, "refused", "helper_continue", input)
					refusedOriginal = bad.Original
					_, err = service.ContinueControl(ctx, bad.Witness, enrollmentSnapshot(t, w.brain, bad))
					var refusal *toolcontract.ToolInputError
					if !errors.As(err, &refusal) {
						t.Fatalf("missing F5 refusal: %v", err)
					}
					input.Request.OutputPath = ""
				}
				cut := f9EnrollHelperControl(t, w, rt, ref, service, fmt.Sprintf("continue-%d", round+1), "helper_continue", input)
				accepted, err = service.ContinueControl(ctx, cut.Witness, enrollmentSnapshot(t, w.brain, cut))
				if err != nil {
					t.Fatal(err)
				}
			}
			var completedID effects.ControlID
			var completedInput effects.ControlInput
			var completedEvent ControlEventResult
			if scenario.upgrade {
				completedID, completedInput, completedEvent = qualificationCompletedEvent(t, r, rt, ref, item.id)
			}
			before := f7Ledger(t, w.brain, nil)
			next := item.cur
			next.Attempt++
			next.Since = r.now
			if _, err = r.move(item, next, blueprint.TriggerTick, timeoutRef+"f9"); err != nil {
				t.Fatal(err)
			}
			closeRef, err := r.captureWorkTimeoutCloseLocked(item, sess)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.save(); err != nil {
				t.Fatal(err)
			}
			recoverOnce := func() error { return recoverRequestedCoordinators(ctx, w.brain, rt) }
			for tick := 1; tick <= 3; tick++ {
				for pass := 0; pass < 4; pass++ {
					err = recoverOnce()
					view, readErr := rt.InspectCoordinatorAttempt(ctx, ref.SessionID)
					if readErr != nil {
						t.Fatal(readErr)
					}
					if err != nil && !errors.Is(err, codex.ErrObservationUnknown) {
						t.Fatalf("recovery tick %d: %v detail=%s", tick, err, view.RecoveryDetail)
					}
					if view.Stage == "closed" {
						break
					}
					if view.Stage != "sealing" || view.RecoveryReason != "closure_unconfirmed" {
						t.Fatalf("recovery tick %d still blocked: %+v", tick, view)
					}
					if scenario.upgrade && upgradeSealed && !upgraded {
						rt.AttemptAuthority.(*factoryAttemptAuthority).verify = renewedQualification
						validator := rt.Effects.Controls.(*codex.FactoryControlValidator)
						validator.EventEvidence = qualificationEventAuthority{NativeAuthority{w.brain}, renewedQualification}
						if err := validator.ValidateOutcome(ctx, completedID, completedInput, completedEvent.Outcome); err == nil {
							t.Fatal("old completed event accepted new qualification without exact retirement context")
						}
						closeEvent, err := programme.boundEffectEvent(closeRef.Event)
						if err != nil {
							t.Fatal(err)
						}
						var closeRequest CoordinatorCloseRequest
						if err = json.Unmarshal([]byte(closeEvent.Text), &closeRequest); err != nil {
							t.Fatal(err)
						}
						foreignRef := closeRef.Event
						foreignRef.SHA256[0] ^= 1
						foreignCause := closeRequest
						foreignCause.Cause.SHA256[0] ^= 1
						for _, foreign := range []context.Context{qualificationSettlementContext(ctx, foreignRef, closeRequest), qualificationSettlementContext(ctx, closeRef.Event, foreignCause)} {
							if err = validator.ValidateOutcome(foreign, completedID, completedInput, completedEvent.Outcome); err == nil {
								t.Fatal("old completed event accepted forged supervisor retirement context")
							}
						}
						upgraded = true
					}
					if err = makeFixtureCodexRecoveryDue(ctx, w.brain, rt, ref, recoverOnce); err != nil {
						t.Fatal(err)
					}
				}
				view, err := rt.InspectCoordinatorAttempt(ctx, ref.SessionID)
				if err != nil || view.Stage != "closed" {
					t.Fatalf("recovery tick %d still blocked: %+v %v", tick, view, err)
				}
			}
			if scenario.upgrade && !upgraded {
				t.Fatal("upgrade did not interrupt sealed closure")
			}

			if after := f7Ledger(t, w.brain, nil); string(after) != string(before) {
				t.Fatal("process replacement changed helper generations, failure evidence or reservations")
			}
			pending, err := rt.Effects.PendingAttemptControls(ctx, effects.AttemptKey{SessionID: ref.SessionID, AttemptID: ref.AttemptID})
			if err != nil || len(pending) != 0 {
				t.Fatalf("controls left pending: %d %v", len(pending), err)
			}
			if refused {
				outcome, err := controlrecord.ReadOutcome(w.brain, refusedOriginal)
				if err != nil || outcome.Outcome.Rejection == nil || outcome.Outcome.Rejection.Code != helper.ControlNotAdmittedCode {
					t.Fatalf("refused payload not closed truthfully: %+v %v", outcome, err)
				}
			}
		})
	}
}
