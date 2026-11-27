package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/effects"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF5ContinueOnlyInputRefusalIsCorrectable(t *testing.T) {
	for _, tc := range []struct {
		stage string
		cause error
		want  bool
	}{
		{"helper_continue", &toolcontract.ToolInputError{Message: "omit output_path"}, true},
		{"helper_continue", helper.ErrAuthority, false},
		{"helper_continue", effects.ErrEvidence, false},
		{"helper_continue", errors.New("private-storage-error"), false},
		{"helper_submit", &toolcontract.ToolInputError{Message: "omit output_path"}, false},
		{"program_write", &toolcontract.ToolInputError{Message: "omit output_path"}, false},
	} {
		t.Run(fmt.Sprintf("%s/%T", tc.stage, tc.cause), func(t *testing.T) {
			failure, ok := controlAdmissionFailure(tc.stage, fmt.Errorf("private-wrapper: %w", tc.cause))
			if ok != tc.want || ok && (failure.Code != "invalid_input" || failure.ToolError != "omit output_path") {
				t.Fatalf("incorrect continuation error classification: %+v %v", failure, ok)
			}
		})
	}
}

func TestF5ContinueReservationRefusalReachesCoordinator(t *testing.T) {
	if isolatedParallelTest(t) {
		return
	}
	brain, record, service, request := liveExplorerAdmissionAttempt(t)
	ctx := context.Background()
	data, _ := writeInvocation(t, record, "f5-continue-submit", "helper_submit", request)
	attempt := codex.AttemptRef{SessionID: record.ID, AttemptID: record.AttemptID}
	value, err := coordinatorControlV2(ctx, brain, attempt, data)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(value)
	var accepted helper.Accepted
	if err != nil || json.Unmarshal(encoded, &accepted) != nil || accepted.JobID == "" {
		t.Fatalf("fixture submission failed: %s %v", encoded, err)
	}
	deps := helper.RunnerDeps{Service: service, FactoryBin: os.Args[0], Notify: func(context.Context, helper.Job, helper.RoundResult) error { return nil }, Quotas: map[string]helper.UsageReader{"codex": &recoveryCodexUsage{}}, Backends: map[string]helper.Backend{"codex": controlBackend{run: func(ctx context.Context, spec helper.RunSpec, sink helper.Sink) (helper.RunResult, error) {
		return controlTurn(ctx, spec, sink, true)
	}}}}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err = helper.Run(runCtx, deps); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	result, err := service.Result(accepted.JobID, 1)
	if err != nil || result.State != "failed" || result.OutputFile != "" {
		t.Fatalf("fixture did not settle unpublished output: %+v %v", result, err)
	}
	ledger := filepath.Join(store.Factory(brain), "helpers/ledger.json")
	before, err := os.ReadFile(ledger)
	if err != nil {
		t.Fatal(err)
	}
	continueRequest := map[string]any{"schema_version": 1, "request_key": "explore-recovery-lease2-round2", "expected_round": 1, "prompt": "Recover exploration", "output_path": filepath.Join(filepath.Dir(request.OutputPath), "explore.v3.md")}
	continuation := map[string]any{"job_id": accepted.JobID, "request": continueRequest}
	data, id := writeInvocation(t, record, "f5-continue-wrong-output", "helper_continue", continuation)
	value, err = coordinatorControlV2(ctx, brain, attempt, data)
	if err != nil {
		t.Fatalf("continuation refusal became generic RPC error: %v", err)
	}
	failure, ok := value.(toolcontract.ToolFailure)
	if !ok || failure.Code != "invalid_input" || !strings.Contains(failure.ToolError, "Omit output_path") || !strings.Contains(failure.ToolError, "not admitted") {
		t.Fatalf("coordinator cannot correct reservation: %+v", value)
	}
	after, err := os.ReadFile(ledger)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("refused continuation changed ledger: %v", err)
	}
	original, _, err := controlrecord.FindControlOriginal(brain, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = controlrecord.FindOutcome(brain, original); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused continuation produced an outcome: %v", err)
	}
	delete(continueRequest, "output_path")
	data, _ = writeInvocation(t, record, "f5-continue-corrected-output", "helper_continue", continuation)
	value, err = coordinatorControlV2(ctx, brain, attempt, data)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err = json.Marshal(value)
	var next helper.Accepted
	if err != nil || json.Unmarshal(encoded, &next) != nil || next.Round != 2 || next.JobID != accepted.JobID {
		t.Fatalf("corrected continuation not admitted: %s %v", encoded, err)
	}
}
