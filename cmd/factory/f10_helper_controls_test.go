package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/controlrecord"
	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
	"github.com/kingpinXD/factory/internal/workspace"
)

func TestF10HelperAdvertisedEvents(t *testing.T) {
	s, j := f1BoundHelper(t)
	for _, op := range []string{"heartbeat", "intent", "done", "error"} {
		raw, _ := json.Marshal(map[string]any{"tool": "factory_helper", "callId": "f10-event-" + op, "threadId": j.ConversationID, "turnId": j.TurnID, "arguments": map[string]any{"op": op, "payload": map[string]any{"text": "working"}}})
		_, hostErr := helperControlV2(t.Context(), s.Brain, j.ID, j.Generation, j.Round, raw)
		t.Logf("%s host error: %v", op, hostErr)
		code, data := f1HelperCall(t, s, j, "f10-event-"+op, op, map[string]any{"text": "working"})
		t.Logf("%s code=%d reply=%s", op, code, data)
		var reply struct {
			Seq int `json:"seq"`
		}
		if code != 0 || json.Unmarshal(data, &reply) != nil || reply.Seq < 1 {
			t.Errorf("advertised %s must append and return seq: code=%d reply=%s", op, code, data)
		}
		request, _ := json.Marshal(map[string]any{"op": op, "payload": map[string]any{"text": "working"}})
		original, err := controlrecord.NewOriginal("factory_helper", request, nil, &controlrecord.HelperCall{JobID: j.ID, Generation: j.Generation, Round: j.Round, ThreadID: j.ConversationID, TurnID: j.TurnID, CallID: "f10-event-" + op})
		if err != nil {
			t.Fatal(err)
		}
		ref, err := controlrecord.StoreOriginal(s.Brain, original)
		if err != nil {
			t.Fatal(err)
		}
		proof, _, err := controlrecord.FindReplySnapshot(s.Brain, ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(proof.Path); err != nil {
			t.Fatal(err)
		}
		code, replay := f1HelperCall(t, s, j, "f10-event-"+op, op, map[string]any{"text": "working"})
		if code != 0 || string(replay) != string(data) {
			t.Errorf("event replay changed: code=%d reply=%s", code, replay)
		}
	}
	ix, err := store.ReadIndex(s.Brain)
	if err != nil {
		t.Fatal(err)
	}
	all, err := events.Read(store.EventsPath(ix[j.Scope.SetID].Dir))
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, ev := range all {
		if ev.Kind == "heartbeat" && ev.Text == "working" {
			count++
		}
	}
	if count != 1 {
		t.Errorf("heartbeat count=%d, want one durable event", count)
	}
}

func TestF10HelperReservedFirstWrite(t *testing.T) {
	s, j := f1BoundHelper(t)
	j = f10RecoveredHelper(t, s, j, 11)
	invoke := func(call, op, path string, text *string) (int, []byte) {
		payload := map[string]any{"path": path}
		if text != nil {
			payload["text"] = *text
		}
		return knowledgeCLI(t, []string{"--brain", s.Brain, "--job", j.ID, "--generation", strconv.Itoa(j.Generation), "--round", strconv.Itoa(j.Round)}, map[string]any{"tool": "managed_files", "callId": call, "threadId": j.ConversationID, "turnId": j.TurnID, "arguments": map[string]any{"op": op, "payload": payload}})
	}
	report := "# Exploration\n" + strings.Repeat("verified report\n", 200)
	if _, err := os.Lstat(j.Request.OutputPath); !os.IsNotExist(err) {
		t.Fatalf("reserved report unexpectedly exists: %v", err)
	}
	code, data := invoke("f10-output-outside", "write", filepath.Join(filepath.Dir(j.Request.OutputPath), "outside.md"), &report)
	var refusal codex.ToolFailure
	if code != 0 || json.Unmarshal(data, &refusal) != nil || !strings.Contains(refusal.ToolError, "exact reserved output path") {
		t.Errorf("outside reservation must be correctable: code=%d reply=%s", code, data)
	}
	code, data = invoke("f10-first-append", "append", j.Request.OutputPath, &report)
	if code != 0 || json.Unmarshal(data, &refusal) != nil || !strings.Contains(refusal.ToolError, "create it with managed_files op=write") {
		t.Errorf("first append must be correctable: code=%d reply=%s", code, data)
	}
	code, data = invoke("f10-first-write", "write", j.Request.OutputPath, &report)
	t.Logf("first write code=%d reply=%s", code, data)
	raw, _ := json.Marshal(map[string]any{"tool": "managed_files", "callId": "f10-first-write", "threadId": j.ConversationID, "turnId": j.TurnID, "arguments": map[string]any{"op": "write", "payload": map[string]any{"path": j.Request.OutputPath, "text": report}}})
	_, hostErr := helperControlV2(t.Context(), s.Brain, j.ID, j.Generation, j.Round, raw)
	t.Logf("first write host error: %v", hostErr)
	if code != 0 || !strings.Contains(string(data), `"path"`) {
		t.Fatalf("first reserved write failed: code=%d reply=%s", code, data)
	}
	content, err := os.ReadFile(j.Request.OutputPath)
	if err != nil || string(content) != report {
		t.Fatalf("reserved output content mismatch: %v", err)
	}
	code, data = invoke("f10-first-write", "write", j.Request.OutputPath, &report)
	if code != 0 {
		t.Fatalf("first-write replay failed: %d %s", code, data)
	}
	suffix := "\nCompleted\n"
	code, data = invoke("f10-append", "append", filepath.Base(j.Request.OutputPath), &suffix)
	if code != 0 {
		t.Fatalf("append failed: %d %s", code, data)
	}
	content, err = os.ReadFile(j.Request.OutputPath)
	if err != nil || string(content) != report+suffix {
		t.Fatalf("append content mismatch: %v", err)
	}
}

// Preserve the original reservation exactly as Continue does for unpublished output.
func f10RecoveredHelper(t *testing.T, s helper.Service, j helper.Job, round int) helper.Job {
	t.Helper()
	root := filepath.Join(store.Factory(s.Brain), "helpers/runs", j.ID)
	var attempt map[string]json.RawMessage
	if err := store.ReadJSON(filepath.Join(root, "1/codex.json"), &attempt); err != nil {
		t.Fatal(err)
	}
	var containment struct{ Owner workspace.RemoteOwner }
	if err := store.ReadJSON(filepath.Join(root, "1/remote/containment.json"), &containment); err != nil {
		t.Fatal(err)
	}
	j.Round, j.Generation = round, round
	ledgerPath := filepath.Join(store.Factory(s.Brain), "helpers/ledger.json")
	var ledger map[string]any
	if err := store.ReadJSON(ledgerPath, &ledger); err != nil {
		t.Fatal(err)
	}
	rec := ledger["jobs"].(map[string]any)[j.ID].(map[string]any)
	rec["job"] = j
	rounds := rec["rounds"].(map[string]any)
	for n := 2; n <= round; n++ {
		data, _ := json.Marshal(rounds["1"])
		var q map[string]any
		_ = json.Unmarshal(data, &q)
		q["result"].(map[string]any)["round"] = n
		rounds[strconv.Itoa(n)] = q
	}
	if err := store.WriteJSON(ledgerPath, ledger); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, strconv.Itoa(round)), 0700); err != nil {
		t.Fatal(err)
	}
	attempt["job"], _ = json.Marshal(j)
	if err := store.WriteJSON(filepath.Join(root, strconv.Itoa(round), "codex.json"), attempt); err != nil {
		t.Fatal(err)
	}
	owner := containment.Owner
	owner.Generation = strconv.Itoa(round)
	owner.RunDir = filepath.Join(root, strconv.Itoa(round), "remote")
	controlFenceContainment(t, owner)
	return j
}

func TestF10HelperArtifactReadRefusals(t *testing.T) {
	s, j := f1BoundHelper(t)
	for n, kind := range []string{"missing", "directory", "symlink", "hardlink", "oversize", "transport", "fifo"} {
		t.Run(kind, func(t *testing.T) {
			name := j.Request.OutputPath
			switch kind {
			case "fifo":
				if err := syscall.Mkfifo(name, 0600); err != nil {
					t.Fatal(err)
				}
			case "directory":
				if err := os.Mkdir(name, 0700); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				if err := os.Symlink(filepath.Join(t.TempDir(), "absent"), name); err != nil {
					t.Fatal(err)
				}
			case "hardlink":
				source := filepath.Join(t.TempDir(), "source")
				if err := os.WriteFile(source, []byte("private"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Link(source, name); err != nil {
					t.Fatal(err)
				}
			case "transport":
				if err := os.WriteFile(name, []byte(strings.Repeat("x", controlLimit)), 0600); err != nil {
					t.Fatal(err)
				}
			case "oversize":
				if err := os.WriteFile(name, []byte(strings.Repeat("x", controlLimit+1)), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if kind != "missing" {
				defer os.Remove(name)
			}
			envelope := map[string]any{"tool": "managed_files", "callId": "f10-read-" + strconv.Itoa(n), "threadId": j.ConversationID, "turnId": j.TurnID, "arguments": map[string]any{"op": "read", "payload": map[string]any{"path": name}}}
			code, data := knowledgeCLI(t, []string{"--brain", s.Brain, "--job", j.ID, "--generation", strconv.Itoa(j.Generation), "--round", strconv.Itoa(j.Round)}, envelope)
			var refusal codex.ToolFailure
			if code != 0 || json.Unmarshal(data, &refusal) != nil || refusal.ToolError == "" {
				t.Errorf("artifact refusal killed helper: code=%d reply=%s", code, data)
			}
		})
	}
}

func TestF10HelperResultInlineBudgetCanCorrect(t *testing.T) {
	s, j := f1BoundHelper(t)
	artifact := filepath.Join(t.TempDir(), "large-report.md")
	body := []byte(strings.Repeat("report", 70000))
	if err := os.WriteFile(artifact, body, 0600); err != nil {
		t.Fatal(err)
	}
	ledgerPath := filepath.Join(store.Factory(s.Brain), "helpers/ledger.json")
	var ledger map[string]any
	if err := store.ReadJSON(ledgerPath, &ledger); err != nil {
		t.Fatal(err)
	}
	result := ledger["jobs"].(map[string]any)[j.ID].(map[string]any)["rounds"].(map[string]any)["1"].(map[string]any)["result"].(map[string]any)
	result["output_file"] = artifact
	hash := sha256.Sum256(body)
	result["output_sha256"] = fmt.Sprintf("%x", hash)
	if err := store.WriteJSON(ledgerPath, ledger); err != nil {
		t.Fatal(err)
	}
	code, data := f1HelperCall(t, s, j, "f10-large-result", "result", map[string]any{"job_id": j.ID, "round": 1})
	var refusal codex.ToolFailure
	if code != 0 || json.Unmarshal(data, &refusal) != nil || !strings.Contains(refusal.ToolError, "inline read limit") {
		t.Fatalf("large stored report killed helper: code=%d reply=%s", code, data)
	}
	code, data = f1HelperCall(t, s, j, "f10-after-large-result", "lease_check", map[string]any{})
	if code != 0 || !strings.Contains(string(data), `"allowed":true`) {
		t.Fatalf("helper unable to continue: %d %s", code, data)
	}
}

func TestF10HelperOccupiedDispatchCanCorrect(t *testing.T) {
	original := &helper.DispatchOccupiedError{JobID: "existing-helper", Round: 2, State: "running"}
	value, err := correctedControlReply(codexHelperInputError(original))
	if err != nil {
		t.Fatalf("known occupied step killed the tool: %v", err)
	}
	failure, ok := value.(toolcontract.ToolFailure)
	if !ok || !strings.Contains(failure.ToolError, "existing-helper") || !strings.Contains(failure.ToolError, "this request was not admitted") {
		t.Fatalf("missing existing helper correction: %+v", value)
	}
}
