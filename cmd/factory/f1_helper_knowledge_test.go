package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/workspace"
)

func f1BoundHelper(t *testing.T) (helper.Service, helper.Job) {
	t.Helper()
	brain, record, s, request := liveExplorerAdmissionAttempt(t)
	invocation, _ := writeInvocation(t, record, "f1-submit", "helper_submit", request)
	value, err := coordinatorControlV2(t.Context(), brain, codex.AttemptRef{SessionID: record.ID, AttemptID: record.AttemptID}, invocation)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(value)
	var accepted helper.Accepted
	if err := json.Unmarshal(data, &accepted); err != nil || accepted.JobID == "" {
		t.Fatalf("admission: %s %v", data, err)
	}
	j, err := s.Job(accepted.JobID)
	if err != nil {
		t.Fatal(err)
	}
	j.State = "running"
	j.ConversationID = "offline-thread"
	j.TurnID = "offline-turn"
	ledgerPath := filepath.Join(store.Factory(brain), "helpers/ledger.json")
	var ledger map[string]json.RawMessage
	if err := store.ReadJSON(ledgerPath, &ledger); err != nil {
		t.Fatal(err)
	}
	var jobs map[string]map[string]json.RawMessage
	if err := json.Unmarshal(ledger["jobs"], &jobs); err != nil {
		t.Fatal(err)
	}
	jobs[j.ID]["job"], _ = json.Marshal(j)
	var rounds map[string]map[string]json.RawMessage
	if err := json.Unmarshal(jobs[j.ID]["rounds"], &rounds); err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if err := json.Unmarshal(rounds["1"]["result"], &result); err != nil {
		t.Fatal(err)
	}
	result["state"] = "running"
	rounds["1"]["result"], _ = json.Marshal(result)
	jobs[j.ID]["rounds"], _ = json.Marshal(rounds)
	ledger["jobs"], _ = json.Marshal(jobs)
	if err := store.WriteJSON(ledgerPath, ledger); err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	selection := record.Selection
	selectedBinary := selection.Binaries["codex-executor"]
	selectedBinary.Path = binary
	selectedBinary.SHA256 = fmt.Sprintf("%x", sha256.Sum256(contents))
	selection.Binaries["codex-executor"] = selectedBinary
	runDir := filepath.Join(store.Factory(brain), "helpers/runs", j.ID, "1")
	owner := workspace.RemoteOwner{ID: j.ID, Generation: fmt.Sprint(j.Generation), Worktree: j.Scope.Worktree, RunDir: filepath.Join(runDir, "remote"), OutputRoot: j.Scope.OutputRoot, Image: selection.ContainerImageID, ExecBinary: selectedBinary, CodexVersion: selection.Profile.CodexVersion, CodexContract: 2}
	controlFenceContainment(t, owner)
	process, err := codex.CaptureProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.WriteJSON(filepath.Join(runDir, "codex.json"), map[string]any{"schema": 1, "job": j, "selection": selection, "process": process, "thread_id": j.ConversationID, "turn_id": j.TurnID, "turn_intent": true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ManagedAdmission(context.Background(), j.ID, j.Generation); err != nil {
		t.Fatalf("fixture admission: %v", err)
	}
	return s, j
}

func f1HelperCall(t *testing.T, s helper.Service, j helper.Job, call string, op string, payload any) (int, []byte) {
	t.Helper()
	code, data := knowledgeCLI(t, []string{"--brain", s.Brain, "--job", j.ID, "--generation", strconv.Itoa(j.Generation), "--round", strconv.Itoa(j.Round)}, map[string]any{"tool": "factory_helper", "callId": call, "threadId": j.ConversationID, "turnId": j.TurnID, "arguments": map[string]any{"op": op, "payload": payload}})
	return code, data
}

func TestF1HelperV2(t *testing.T) {
	if isolatedParallelTest(t) {
		return
	}
	s, j := f1BoundHelper(t)
	t.Run("TestF1HelperV2KnowledgeCanCorrectAndContinue", func(t *testing.T) {
		testF1HelperV2KnowledgeCanCorrectAndContinue(t, s, j)
	})
	t.Run("TestF1HelperV2ResultWrongJobCanCorrect", func(t *testing.T) {
		testF1HelperV2ResultWrongJobCanCorrect(t, s, j)
	})
	t.Run("TestF1HelperV2OtherInputRefusals", func(t *testing.T) {
		testF1HelperV2OtherInputRefusals(t, s, j)
	})
	t.Run("TestF1HelperV2BrainIOIsFatalAndSanitized", func(t *testing.T) {
		testF1HelperV2BrainIOIsFatalAndSanitized(t, s, j)
	})
}

func testF1HelperV2KnowledgeCanCorrectAndContinue(t *testing.T, s helper.Service, j helper.Job) {
	for _, dir := range []string{"memory", "docs", "repos", "skills/explore", "features/test"} {
		if err := os.MkdirAll(filepath.Join(s.Brain, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	paths := []string{"AGENTS.md", "memory/tone_guide.md", "docs/lang.md", "repos/factory-executor-smoke.md", "skills/explore/SKILL.md", "features/test/PLAN.md"}
	for _, p := range paths {
		if err := os.WriteFile(filepath.Join(s.Brain, p), []byte("approved fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(s.Brain, "docs/large.md"), []byte(strings.Repeat("x", brainReadLimit+1)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(s.Brain, "docs/missing-target.md"), filepath.Join(s.Brain, "docs/dangling.md")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(s.Brain, "docs/directory.md"), 0700); err != nil {
		t.Fatal(err)
	}
	ledger := filepath.Join(store.Factory(s.Brain), "helpers/ledger.json")
	attempt := filepath.Join(store.Factory(s.Brain), "helpers/runs", j.ID, strconv.Itoa(j.Round), "codex.json")
	before, _ := os.ReadFile(ledger)
	attemptBefore, _ := os.ReadFile(attempt)
	for n, p := range []string{"memory/other.md", "docs/missing.md", "docs/large.md", "docs/dangling.md", "docs/directory.md", "/absolute.md", "docs/../AGENTS.md", "docs/.hidden.md", "docs/credentials.md", "docs/auth/file.md", "docs//lang.md", "memory/tone_guide.md/child.md", "memory/.tone_guide.md"} {
		code, data := f1HelperCall(t, s, j, "refusal-"+strconv.Itoa(n), "brain_read", map[string]any{"path": p})
		var failure codex.ToolFailure
		if code != 0 || json.Unmarshal(data, &failure) != nil || failure.ToolError == "" {
			t.Errorf("refused read killed helper: path=%q code=%d reply=%s", p, code, data)
			continue
		}
		want := "knowledge path must name an allowed regular markdown file without symlinks; correct the path; no content was returned"
		if p == "docs/missing.md" {
			want = "knowledge file does not exist in this brain; if it is optional, report its absence and continue with available knowledge"
		}
		if p == "docs/large.md" {
			want = "knowledge file exceeds the 65536 byte limit; use a smaller knowledge file; no content was returned"
		}
		if failure.ToolError != want {
			t.Errorf("wrong refusal message for %q: %q", p, failure.ToolError)
		}
		if bytes.Contains(data, []byte("approved fixture")) || bytes.Contains(data, []byte(s.Brain)) {
			t.Fatalf("failure leaked content or path: %s", data)
		}
	}
	for n, p := range paths {
		code, data := f1HelperCall(t, s, j, "read-"+strconv.Itoa(n), "brain_read", map[string]any{"path": p})
		var body struct {
			Text string `json:"text"`
		}
		if code != 0 || json.Unmarshal(data, &body) != nil || body.Text != "approved fixture" {
			t.Errorf("prompted knowledge read failed: %q code=%d reply=%s", p, code, data)
		}
	}
	after, _ := os.ReadFile(ledger)
	attemptAfter, _ := os.ReadFile(attempt)
	if !bytes.Equal(before, after) || !bytes.Equal(attemptBefore, attemptAfter) {
		t.Fatal("knowledge calls changed active helper/attempt state")
	}
}

func testF1HelperV2ResultWrongJobCanCorrect(t *testing.T, s helper.Service, j helper.Job) {
	for n, p := range []map[string]any{{"job_id": "missing-job", "round": 1}, {"job_id": "bad/id", "round": 1}, {"job_id": j.ID, "round": 999}} {
		code, data := f1HelperCall(t, s, j, "bad-result-"+strconv.Itoa(n), "result", p)
		var failure codex.ToolFailure
		if code != 0 || json.Unmarshal(data, &failure) != nil || failure.ToolError == "" {
			t.Errorf("wrong result target killed helper: %d %s", code, data)
		}
	}
	code, data := f1HelperCall(t, s, j, "good-result", "result", map[string]any{"job_id": j.ID, "round": 1})
	if code != 0 || !bytes.Contains(data, []byte(`"job_id"`)) {
		t.Fatalf("correct result failed: %d %s", code, data)
	}
}

func testF1HelperV2OtherInputRefusals(t *testing.T, s helper.Service, j helper.Job) {
	cases := []struct {
		op      string
		payload any
	}{
		{"inbox", map[string]any{"unexpected": true}},
		{"lease_check", map[string]any{"unexpected": true}},
		{"submit", map[string]any{"request_key": "bad/key", "component": "plan-reviewer", "prompt": "review"}},
		{"continue", map[string]any{"job_id": "missing-job", "request": map[string]any{"schema_version": 1, "request_key": "next", "expected_round": 1, "prompt": "continue"}}},
		{"continue", map[string]any{"job_id": j.ID, "request": map[string]any{"schema_version": 1, "request_key": "next", "expected_round": 1, "prompt": "continue"}}},
		{"yield", map[string]any{"children": []string{}}},
		{"yield", map[string]any{"children": []string{"missing-job"}}},
	}
	for _, op := range []string{"heartbeat", "intent", "done", "error"} {
		cases = append(cases, struct {
			op      string
			payload any
		}{op, map[string]any{"text": "two\nlines"}})
	}
	before, err := os.ReadFile(filepath.Join(store.Factory(s.Brain), "helpers/ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	for n, tc := range cases {
		code, data := f1HelperCall(t, s, j, "other-refusal-"+strconv.Itoa(n), tc.op, tc.payload)
		var failure codex.ToolFailure
		if code != 0 || json.Unmarshal(data, &failure) != nil || failure.ToolError == "" {
			t.Errorf("%s input killed helper: %d %s", tc.op, code, data)
		}
	}
	code, data := f1HelperCall(t, s, j, "still-active", "lease_check", map[string]any{})
	if code != 0 || !bytes.Contains(data, []byte(`"allowed":true`)) {
		t.Fatalf("helper no longer active: %d %s", code, data)
	}
	after, err := os.ReadFile(filepath.Join(store.Factory(s.Brain), "helpers/ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("refused requests changed helper ledger")
	}
}

func testF1HelperV2BrainIOIsFatalAndSanitized(t *testing.T, s helper.Service, j helper.Job) {
	if os.Getuid() == 0 {
		t.Skip("root bypasses permission fixture")
	}
	dir := filepath.Join(s.Brain, "docs")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "private-secret.md")
	if err := os.WriteFile(file, []byte("private-secret-content"), 0000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(file, 0600) })
	code, data := f1HelperCall(t, s, j, "host-io", "brain_read", map[string]any{"path": "docs/private-secret.md"})
	if code != 1 || string(bytes.TrimSpace(data)) != `{"factory_helper_failure":{"sub_reason":"brain_read_io"}}` {
		t.Fatalf("host IO lost safe subreason: %d %s", code, data)
	}
	if bytes.Contains(data, []byte("private-secret")) {
		t.Fatal("host failure leaked private data")
	}
}
