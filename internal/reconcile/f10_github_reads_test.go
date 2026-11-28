package reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/gh"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF10ProgrammeMergedReadActualWorkerFailureAndArray(t *testing.T) {
	for _, name := range []string{"array", "provider_failure", "deadline", "legacy_provider_failure"} {
		t.Run(name, func(t *testing.T) {
			fail := name != "array"
			w, _, attempt, source := realReadSourceFixtureWithSetup(t, normalReadExecutablePins(t))
			trace := normalReadContainmentFixture(t, w, attempt)
			id := source.Control.Control
			id.CallID = "f10-merged"
			original, err := controlrecord.NewOriginal(toolcontract.FactoryControl, []byte(`{"op":"github_merged_prs","payload":{"repo":"o/r","since":"2026-11-19T20:11:31Z"}}`), &id, nil)
			if err != nil {
				t.Fatal(err)
			}
			originalRef, err := controlrecord.StoreOriginal(w.brain, original)
			if err != nil {
				t.Fatal(err)
			}
			service := effects.Service{Brain: w.brain, Controls: readSourceControls{w.brain}}
			enrolled, err := service.EnrollControl(t.Context(), id, effects.ControlInput{Operation: original.Operation, PayloadSHA256: original.PayloadSHA256, Target: effects.ControlTarget{WorkID: "e1-w1"}})
			if err != nil {
				t.Fatal(err)
			}
			requestSource := ControlReadRequest{Original: originalRef, Control: &enrolled, Purpose: ControlReadDirect}
			admission, err := buildControlReadLocked(t.Context(), w.brain, requestSource, b2Qualification)
			if err != nil {
				t.Fatal(err)
			}
			script := "#!/bin/sh\nprintf 'read\\n' >> '" + trace + "'\n"
			if name == "deadline" {
				script += "exec sleep 30\n"
			} else if fail {
				script += "printf 'synthetic-provider-private' >&2\nexit 97\n"
			} else {
				script += "printf '[{\"number\":41,\"url\":\"https://github.com/o/r/pull/41\",\"headRefName\":\"fix/test\",\"mergedAt\":\"2026-11-26T00:00:00Z\",\"files\":[],\"closingIssuesReferences\":[]}]'\n"
			}
			if err := os.WriteFile(filepath.Join(w.brain, "normal-bin/gh"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			unlock, err := store.Lock(w.brain, "tick")
			if err != nil {
				t.Fatal(err)
			}
			// The deadline case keeps the full production budget. The deadline is
			// fixed at admission, before the worker process starts, so a shorter
			// budget can expire before the slow stub runs on a loaded machine.
			request, err := prepareProgramReadLocked(t.Context(), w.brain, admission, b2Qualification)
			unlock()
			if err != nil {
				t.Fatal(err)
			}
			retained, err := codex.ReadProgramReadRequest(t.Context(), w.brain, request)
			if err != nil {
				t.Fatal(err)
			}
			if retained.Deadline.Sub(retained.AdmittedAt) > 15*time.Second {
				t.Fatal("programme budget grew", retained)
			}
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			result, readErr := runProgramRead(context.Background(), w.brain, binary, request, b2Qualification)
			t.Logf("actual merged read elapsed=%s error=%v", time.Since(start), readErr)
			if name == "deadline" && time.Now().After(retained.Deadline.Add(5*time.Second)) {
				t.Fatal("deadline did not bound read and process settlement")
			}
			var unavailable *gh.ProgramReadUnavailable
			if fail && !errors.As(readErr, &unavailable) || !fail && readErr != nil {
				t.Fatalf("wrong read result: %+v %v", result, readErr)
			}
			proofRef, reply, err := codex.StoreControlReadProof(t.Context(), w.brain, originalRef, result)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("actual retained control reply=%s", reply)
			if _, err := codex.DecodeToolReply(reply); err != nil {
				t.Fatal("control reply aborts helper turn", err)
			}
			if fail {
				var failure codex.ToolFailure
				if json.Unmarshal(reply, &failure) != nil || failure.Code != "read_unavailable" || failure.ToolError == "" {
					t.Fatalf("failure lacks fixed correctable reason: %s", reply)
				}
			} else if !strings.HasPrefix(string(reply), "[") || !strings.Contains(string(reply), `"number":41`) {
				t.Fatal("merged result changed", string(reply))
			}

			if name == "legacy_provider_failure" {
				// Recreate the old on-disk format from the actual closed worker result.
				legacy := codex.ControlReadProof{Schema: 2, Original: originalRef, Result: result, Unavailable: true}
				legacyBytes, err := json.Marshal(legacy)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(proofRef.Path, legacyBytes, 0600); err != nil {
					t.Fatal(err)
				}
				proofRef.SHA256 = sha256.Sum256(legacyBytes)
				replayRef, replayReply, err := codex.StoreControlReadProof(t.Context(), w.brain, originalRef, result)
				if err != nil || replayRef != proofRef || strings.Contains(string(replayReply), `"code"`) {
					t.Fatalf("legacy proof changed on store replay: %+v %s %v", replayRef, replayReply, err)
				}

				reply = []byte(`{"tool_error":"GitHub evidence is unavailable because the programme-owned read failed."}`)
				input := admission.Control.Input
				outcome := effects.ControlOutcome{Kind: effects.ControlRead, Read: &effects.ReadReceipt{Operation: input.Operation, RequestSHA256: input.PayloadSHA256, ResponseSHA256: sha256.Sum256(reply)}}
				_, err = controlrecord.StoreOutcome(w.brain, controlrecord.OutcomeRecord{Schema: 2, Original: originalRef, Input: input, Outcome: outcome, Reply: reply, ReplySHA256: sha256.Sum256(reply), Proof: proofRef})
				if err != nil {
					t.Fatal(err)
				}
				validator, err := codex.NewFactoryControlValidator(w.brain)
				if err != nil {
					t.Fatal(err)
				}
				if err := validator.ValidateOutcome(t.Context(), id, input, outcome); err != nil {
					t.Fatalf("legacy immutable outcome rejected after upgrade: %v", err)
				}
				legacy.ReplyVersion = 2
				unsupported, err := json.Marshal(legacy)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(proofRef.Path, unsupported, 0600); err != nil {
					t.Fatal(err)
				}
				unsupportedRef := proofRef
				unsupportedRef.SHA256 = sha256.Sum256(unsupported)
				if _, _, err := codex.ReadControlReadProof(t.Context(), w.brain, unsupportedRef); !errors.Is(err, effects.ErrEvidence) {
					t.Fatal("unknown reply version accepted", err)
				}
				if err := os.WriteFile(proofRef.Path, legacyBytes, 0600); err != nil {
					t.Fatal(err)
				}

			}

			data, err := os.ReadFile(trace)
			if err != nil || string(data) != "read\n" {
				t.Fatalf("read repeated: %q %v", data, err)
			}
			_, again, err := codex.FindControlReadProof(t.Context(), w.brain, originalRef)
			if err != nil || string(again) != string(reply) {
				t.Fatalf("replay changed proof: %s %v", again, err)
			}
		})
	}
}

func TestF10ProgrammeReadInitialTargetRefusalsAreCorrectable(t *testing.T) {
	w, _, _, source := realReadSourceFixture(t)
	put(t, filepath.Join(w.brain, "repos/other.md"), "# other\n- **Repo:** `o/other`\n- **Default branch:** `main`\n")
	service := effects.Service{Brain: w.brain, Controls: readSourceControls{w.brain}}
	for _, tc := range []struct{ name, repo, base string }{
		{"unknown_repo", "o/missing", "main"},
		{"foreign_repo", "o/other", "main"},
		{"wrong_base", "o/r", "feature"},
		{"corrected", "o/r", "main"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := source.Control.Control
			id.CallID = "f10-target-" + tc.name
			payload, _ := json.Marshal(map[string]any{"op": "github_pr", "payload": map[string]any{"repo": tc.repo, "base": tc.base, "number": 12}})
			original, err := controlrecord.NewOriginal(toolcontract.FactoryControl, payload, &id, nil)
			if err != nil {
				t.Fatal(err)
			}
			ref, err := controlrecord.StoreOriginal(w.brain, original)
			if err != nil {
				t.Fatal(err)
			}
			enrolled, err := service.EnrollControl(t.Context(), id, effects.ControlInput{Operation: original.Operation, PayloadSHA256: original.PayloadSHA256, Target: effects.ControlTarget{WorkID: "e1-w1"}})
			if err != nil {
				t.Fatal(err)
			}
			request := ControlReadRequest{Original: ref, Control: &enrolled, Purpose: ControlReadDirect}
			_, err = buildControlReadLocked(t.Context(), w.brain, request, b2Qualification)
			if tc.name == "corrected" {
				if err != nil {
					t.Fatal("corrected read target rejected", err)
				}
				return
			}
			var input *toolcontract.ToolInputError
			if !errors.As(err, &input) || input.Message == "" {
				t.Errorf("model target refusal remains fatal: %v", err)
			}
			if _, err := os.Lstat(controlReadSnapshotPath(w.brain, ref, ControlReadDirect)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("refused input created admission", err)
			}
		})
	}
	reads, err := codex.InspectProgramReadRequests(t.Context(), w.brain)
	if err != nil && !errors.Is(err, os.ErrNotExist) || len(reads) != 0 {
		t.Fatal("target validation launched programme read", reads, err)
	}
}
