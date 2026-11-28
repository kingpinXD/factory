package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF11LifecycleBusyCorrectionStages(t *testing.T) {
	cause := fmt.Errorf("private-wrapper: %w", &helper.ManagedLifecycleBusyError{JobID: "helper1", Round: 11})
	for _, stage := range []string{"event_source_capture", "output_ingress_capture", "reply_snapshot", "event_execution"} {
		t.Run(stage, func(t *testing.T) {
			failure, ok := controlAdmissionFailure(stage, cause)
			if !ok || failure.Code != "invalid_input" || !strings.Contains(failure.ToolError, "helper1 round 11") || strings.Contains(failure.ToolError, "private-wrapper") {
				t.Fatalf("opaque lifecycle refusal: %+v correctable=%v", failure, ok)
			}
		})
	}
	for _, stage := range []string{"control_enrollment", "program_write", "outcome_record"} {
		if failure, ok := controlAdmissionFailure(stage, cause); ok {
			t.Fatalf("uncertain effect softened at %s: %+v", stage, failure)
		}
	}
}

func TestF11LifecycleEventCaptureReturnsActionableRefusal(t *testing.T) {
	brain, record, service, request := liveExplorerAdmissionAttempt(t)
	accepted, err := service.Submit(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	ledger := filepath.Join(store.Factory(brain), "helpers/ledger.json")
	before, err := os.ReadFile(ledger)
	if err != nil {
		t.Fatal(err)
	}
	data, id := writeInvocation(t, record, "f11-busy-start", "event", map[string]any{"target": request.WorkID, "kind": "start"})
	value, err := coordinatorControlV2(context.Background(), brain, codex.AttemptRef{SessionID: record.ID, AttemptID: record.AttemptID}, data)
	if err != nil {
		t.Fatalf("event_source_capture returned transport error: %v", err)
	}
	failure, ok := value.(toolcontract.ToolFailure)
	if !ok || failure.Code != "invalid_input" {
		t.Fatalf("wrong failure: %+v", value)
	}
	for _, want := range []string{accepted.JobID, "round 1", request.WorkID, "starting", "helper_result", "wait"} {
		if !strings.Contains(failure.ToolError, want) {
			t.Errorf("refusal missing %q: %s", want, failure.ToolError)
		}
	}
	after, err := os.ReadFile(ledger)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("refusal changed ledger", err)
	}
	ref, _, err := controlrecord.FindControlOriginal(brain, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := controlrecord.FindOutcome(brain, ref); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("refusal has outcome", err)
	}
	if _, _, err := controlrecord.FindControlEventSource(brain, ref); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("refusal captured source", err)
	}
	diagnostic, err := os.ReadFile(filepath.Join(brain, "factory/control-records/failure", filepath.Base(ref.Path)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(diagnostic, []byte(`"stage":"event_source_capture"`)) || !bytes.Contains(diagnostic, []byte(`"code":"invalid_input"`)) {
		t.Fatal("wrong diagnostic", string(diagnostic))
	}
	// Existing original without an outcome must remain uncertain on replay.
	if value, err := coordinatorControlV2(t.Context(), brain, codex.AttemptRef{SessionID: record.ID, AttemptID: record.AttemptID}, data); err == nil || value != nil {
		t.Fatal("old original became fresh refusal", value, err)
	}
}

func TestF11InactiveStepCorrectionStages(t *testing.T) {
	cause := fmt.Errorf("private-wrapper: %w", &helper.InactiveStepError{WorkID: "work1", WorkState: "rechecking", Component: "explorer", JobID: "helper1", Round: 11})
	for _, stage := range []string{"helper_admission_capture", "reply_snapshot", "helper_continue"} {
		failure, ok := controlAdmissionFailure(stage, cause)
		if !ok || failure.Code != "invalid_input" {
			t.Fatalf("opaque step refusal at %s: %+v %v", stage, failure, ok)
		}
		for _, want := range []string{"work1", "rechecking", "helper1 round 11", "planner", "helper_continue", "reservation"} {
			if !strings.Contains(failure.ToolError, want) {
				t.Errorf("missing %q at %s: %s", want, stage, failure.ToolError)
			}
		}
		if strings.Contains(failure.ToolError, "private-wrapper") {
			t.Fatal("raw error leaked")
		}
	}
	for _, stage := range []string{"control_enrollment", "program_write", "outcome_record"} {
		if failure, ok := controlAdmissionFailure(stage, cause); ok {
			t.Fatalf("uncertain effect softened at %s: %+v", stage, failure)
		}
	}
	if _, ok := controlAdmissionFailure("event_execution", errors.New("private-storage")); ok {
		t.Fatal("event execution storage failure became safe refusal")
	}
	if _, ok := controlAdmissionFailure("helper_admission_capture", errors.New("private-storage")); ok {
		t.Fatal("storage failure became safe refusal")
	}
}

func TestF11InactiveContinuationCaptureReturnsActionableRefusal(t *testing.T) {
	brain, record, service, request := liveExplorerAdmissionAttempt(t)
	accepted, err := service.Submit(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := store.ReadIndex(brain)
	if err != nil {
		t.Fatal(err)
	}
	cause, err := events.Append(store.EventsPath(ix["epic1"].Dir), events.Event{Kind: events.KindTransition, Sender: events.SenderProgram, From: "running", To: "checking", Trigger: "file", TriggerRef: "fixture-replan"})
	if err != nil {
		t.Fatal(err)
	}
	ref := fmt.Sprintf("recheck:epic1:%d", cause.Seq)
	if _, err := events.Append(store.EventsPath(ix[request.WorkID].Dir), events.Event{Kind: events.KindTransition, Sender: events.SenderProgram, From: "starting", To: "rechecking", Prev: []string{"starting"}, Trigger: "file", TriggerRef: ref, Key: events.Key(request.WorkID, "starting", "rechecking", ref, 0)}); err != nil {
		t.Fatal(err)
	}
	ledger := filepath.Join(store.Factory(brain), "helpers/ledger.json")
	before, err := os.ReadFile(ledger)
	if err != nil {
		t.Fatal(err)
	}
	input := toolcontract.ContinueInput{JobID: accepted.JobID, Request: helper.ContinueRequest{SchemaVersion: 1, RequestKey: "f11-inactive", ExpectedRound: 1, Prompt: "continue", OutputPath: request.OutputPath, AcknowledgedChildren: []string{}}}
	data, id := writeInvocation(t, record, "f11-inactive-continue", "helper_continue", input)
	value, err := coordinatorControlV2(t.Context(), brain, codex.AttemptRef{SessionID: record.ID, AttemptID: record.AttemptID}, data)
	if err != nil {
		t.Fatal("helper_admission_capture returned transport error", err)
	}
	failure, ok := value.(toolcontract.ToolFailure)
	if !ok || failure.Code != "invalid_input" {
		t.Fatalf("wrong failure: %+v", value)
	}
	for _, want := range []string{"step:", accepted.JobID, "round 1", request.WorkID, "rechecking", "planner", "helper_continue", "reservation"} {
		if !strings.Contains(failure.ToolError, want) {
			t.Errorf("refusal missing %q: %s", want, failure.ToolError)
		}
	}
	after, err := os.ReadFile(ledger)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("refusal changed helper ledger", err)
	}
	original, _, err := controlrecord.FindControlOriginal(brain, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := controlrecord.FindOutcome(brain, original); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("refusal has outcome", err)
	}
	diagnostic, err := os.ReadFile(filepath.Join(brain, "factory/control-records/failure", filepath.Base(original.Path)))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"stage":"helper_admission_capture"`, `"sub_reason":"step"`, `"code":"invalid_input"`} {
		if !bytes.Contains(diagnostic, []byte(want)) {
			t.Errorf("missing diagnostic %s: %s", want, diagnostic)
		}
	}
}
