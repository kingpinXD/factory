package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestF1HelperFatalFailureReasonIsBoundedAndPersisted(t *testing.T) {
	for _, tc := range []struct{ name, output, want string }{
		{"brain_read_io", `{"factory_helper_failure":{"sub_reason":"brain_read_io"}}`, "brain_read_io"},
		{"unknown", `{"factory_helper_failure":{"sub_reason":"private-secret-path"}}`, "control_subprocess_failed"},
		{"malformed", `private-secret-path`, "control_subprocess_failed"},
		{"trailing", `{"factory_helper_failure":{"sub_reason":"brain_read_io"}} private-secret-path`, "control_subprocess_failed"},
		{"extra_field", `{"factory_helper_failure":{"sub_reason":"brain_read_io","secret":"private-secret-path"}}`, "control_subprocess_failed"},
		{"duplicate_field", `{"factory_helper_failure":{"sub_reason":"private-secret-path","sub_reason":"brain_read_io"}}`, "control_subprocess_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			script := "#!/bin/sh\ncase \"$*\" in *--check*) exit 0;; esac\nprintf '%s' '" + tc.output + "'\nprintf '%s' 'private-secret-stderr' >&2\nexit 1\n"
			if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			event := Message{ID: json.RawMessage(`1`), Method: "item/tool/call", Params: json.RawMessage(`{"threadId":"thread","turnId":"turn","callId":"f1-call","tool":"factory_helper","arguments":{"op":"brain_read","payload":{"path":"memory/tone_guide.md"}}}`)}
			err := b.helperEvent(context.Background(), p, a, RemoteEnvironment{}, event)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || out.Len() != 0 {
				t.Fatalf("fatal subprocess lost exit error or replied: %v %s", err, out.String())
			}
			a.Schema, a.Fenced, a.Closed = 1, true, true
			if err := b.save(*a); err != nil {
				t.Fatal(err)
			}
			if err := b.saveFailure(a.Job, describeHostFailure(helperEventStage(event), err, protocolDiagnostics{})); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(b.directory(a.Job), "codex.json"))
			if err != nil {
				t.Fatal(err)
			}
			var stored struct {
				Fenced  bool `json:"fenced"`
				Closed  bool `json:"closed"`
				Failure struct {
					Stage     string `json:"stage"`
					Kind      string `json:"kind"`
					SubReason string `json:"sub_reason"`
				} `json:"failure"`
			}
			if err := json.Unmarshal(data, &stored); err != nil {
				t.Fatal(err)
			}
			if !stored.Fenced || !stored.Closed || stored.Failure.Stage != "tool_factory_helper" || stored.Failure.Kind != "operation_failed" || stored.Failure.SubReason != tc.want {
				t.Fatalf("failure reason not retained safely: %s", data)
			}
			if strings.Contains(string(data), "private-secret") {
				t.Fatal("secret persisted in helper record")
			}
		})
	}
}

func TestF1HelperV2KnowledgeRefusalContinuesSameTurn(t *testing.T) {
	b, a, p, out := helperToolFixture(t)
	a.Job.Scope.CodexContract = 2
	event := Message{ID: json.RawMessage(`1`), Method: "item/tool/call", Params: json.RawMessage(`{"threadId":"thread","turnId":"turn","callId":"f1-correctable","tool":"factory_helper","arguments":{"op":"brain_read","payload":{"path":"memory/tone_guide.md"}}}`)}
	for _, success := range []bool{false, true} {
		reply := `{"tool_error":"knowledge file does not exist"}`
		if success {
			reply = `{"text":"tone guide"}`
		}
		callID := "f1-refused"
		if success {
			callID = "f1-corrected"
		}
		event.Params = json.RawMessage(fmt.Sprintf(`{"threadId":"thread","turnId":"turn","callId":%q,"tool":"factory_helper","arguments":{"op":"brain_read","payload":{"path":"memory/tone_guide.md"}}}`, callID))
		script := fmt.Sprintf("#!/bin/sh\ncase \"$*\" in *--check*) exit 0;; esac\nprintf '%%s' '%s'\n", reply)
		if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		if err := b.helperEvent(context.Background(), p, a, RemoteEnvironment{}, event); err != nil {
			t.Fatal(err)
		}
		if toolReplySuccess(t, out) != success || a.Ended || a.Closed || a.Fenced {
			t.Fatalf("correctable reply changed turn: %s", out.String())
		}
	}
}

func TestF1HelperFailureWrapperPreservesCauseAndBoundsReply(t *testing.T) {
	cause := &os.PathError{Op: "read", Path: "private-secret-path", Err: os.ErrPermission}
	wrapped := HelperToolFailure("brain_read_io", cause)
	var pathError *os.PathError
	if !errors.Is(wrapped, os.ErrPermission) || !errors.As(wrapped, &pathError) || pathError != cause {
		t.Fatal("failure wrapper lost cause")
	}
	if HelperToolFailure("brain_read_io", nil) != nil {
		t.Fatal("nil error became failure")
	}
	for _, reason := range []string{"brain_read_io", "helper_control_failed", "private-secret-path"} {
		response, err := json.Marshal(HelperToolFailureResponse(HelperToolFailure(reason, cause)))
		if err != nil {
			t.Fatal(err)
		}
		want := reason
		if reason == "private-secret-path" {
			want = "helper_control_failed"
		}
		if string(response) != `{"factory_helper_failure":{"sub_reason":"`+want+`"}}` || strings.Contains(string(response), "private-secret") {
			t.Fatalf("unsafe fatal reply: %s", response)
		}
		decoded := decodeHelperToolFailure(response, errors.New("private-secret-path"))
		failure := describeHostFailure("tool_factory_helper", decoded, protocolDiagnostics{})
		if failure.SubReason != want {
			t.Fatalf("fatal reply lost reason: %+v", failure)
		}
	}
	failure := describeHostFailure("tool_factory_helper", errors.New("private-secret-path"), protocolDiagnostics{})
	if failure.SubReason != "helper_control_failed" {
		t.Fatalf("plain fatal helper error has no safe default: %+v", failure)
	}
	failure = describeHostFailure("tool_factory_helper", HelperToolFailure("brain_read_io", context.Canceled), protocolDiagnostics{})
	if failure.Kind != "cancelled" || failure.SubReason != "" {
		t.Fatalf("wrapper replaced cancellation classification: %+v", failure)
	}
}

func TestF1HelperEventRealBoundV2Control(t *testing.T) {
	root := t.TempDir()
	binary := filepath.Join(root, "factory.test")
	buildCtx, buildCancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer buildCancel()
	build := exec.CommandContext(buildCtx, "go", "test", "-c", "-o", binary, "../../cmd/factory/")
	if data, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build bound helper CLI fixture: %v\n%s", err, data)
	}
	manifestPath := filepath.Join(root, "manifest.json")
	fixtureCtx, fixtureCancel := context.WithTimeout(context.Background(), 90*time.Second)
	fixture := exec.CommandContext(fixtureCtx, binary, "-test.run=^TestF1HelperBridgeFixture$")
	fixture.Env = append(os.Environ(), "FACTORY_F1_BRIDGE=1", "FACTORY_F1_MANIFEST="+manifestPath)
	stdin, err := fixture.StdinPipe()
	if err != nil {
		fixtureCancel()
		t.Fatal(err)
	}
	stdout, err := fixture.StdoutPipe()
	if err != nil {
		fixtureCancel()
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	fixture.Stderr = &stderr
	if err := fixture.Start(); err != nil {
		fixtureCancel()
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { wait <- fixture.Wait() }()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case err := <-wait:
			if err != nil {
				t.Errorf("bound helper fixture exited: %v: %s", err, stderr.String())
			}
		case <-time.After(5 * time.Second):
			fixtureCancel()
			<-wait
			t.Error("bound helper fixture did not stop")
		}
		fixtureCancel()
	})
	ready := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "READY" {
				ready <- nil
				return
			}
		}
		ready <- fmt.Errorf("fixture readiness ended: %v", scanner.Err())
	}()
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-fixtureCtx.Done():
		t.Fatal("bound helper fixture readiness timed out")
	}
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Brain   string        `json:"brain"`
		Attempt helperAttempt `json:"attempt"`
		Path    string        `json:"path"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	b, _, p, out := helperToolFixture(t)
	b.Brain = manifest.Brain
	a := &manifest.Attempt
	wrapper := filepath.Join(root, "factory")
	quotedBinary := "'" + strings.ReplaceAll(binary, "'", "'\\''") + "'"
	if err := os.WriteFile(wrapper, []byte("#!/bin/sh\nFACTORY_F1_CLI=1 exec "+quotedBinary+" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a.FactoryBin = wrapper
	t.Setenv("PATH", manifest.Path)
	attemptPath := filepath.Join(b.directory(a.Job), "codex.json")
	ledgerPath := filepath.Join(b.Brain, "factory/helpers/ledger.json")
	attemptBefore, err := os.ReadFile(attemptPath)
	if err != nil {
		t.Fatal(err)
	}
	ledgerBefore, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	for n, tc := range []struct {
		path string
		ok   bool
	}{
		{"memory/tone_guide.md", true},
		{"memory/refused.md", false},
		{"memory/tone_guide.md", true},
		{"docs/missing.md", false},
		{"memory/tone_guide.md", true},
		{"docs/large.md", false},
		{"memory/tone_guide.md", true},
	} {
		params, err := json.Marshal(map[string]any{"threadId": a.ThreadID, "turnId": a.TurnID, "callId": fmt.Sprintf("joined-%d", n), "tool": "factory_helper", "arguments": map[string]any{"op": "brain_read", "payload": map[string]any{"path": tc.path}}})
		if err != nil {
			t.Fatal(err)
		}
		event := Message{ID: json.RawMessage(fmt.Sprintf("%d", n+1)), Method: "item/tool/call", Params: params}
		out.Reset()
		if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, event); err != nil {
			t.Fatalf("real bound CLI aborted helper for %q: %v", tc.path, err)
		}
		if toolReplySuccess(t, out) != tc.ok || a.Closed || a.Fenced || a.Ended {
			t.Fatalf("real bound CLI changed helper turn: %s", out.String())
		}
		if tc.ok && !strings.Contains(out.String(), "bridge tone guide") {
			t.Fatalf("real bound CLI did not read tone guide: %s", out.String())
		}
	}
	attemptAfter, err := os.ReadFile(attemptPath)
	if err != nil {
		t.Fatal(err)
	}
	ledgerAfter, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(attemptBefore, attemptAfter) || !bytes.Equal(ledgerBefore, ledgerAfter) {
		t.Fatal("real bound CLI knowledge reads changed active attempt or job")
	}
}
