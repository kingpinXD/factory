package codex

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
)

func f10ToolEvent(tool string, arguments any) Message {
	data, _ := json.Marshal(map[string]any{"threadId": "thread", "turnId": "turn", "callId": "f10-call", "tool": tool, "arguments": arguments})
	return Message{ID: json.RawMessage(`1`), Method: "item/tool/call", Params: data}
}

func TestF10HelperArgumentRefusalsRemainCorrectable(t *testing.T) {
	for _, arguments := range []any{"", "not-json", `{"op":"read","payload":null}`, `{"op":"read","op":"write","payload":{"path":"x"}}`, json.RawMessage(`{"op":"read","op":"write","payload":{"path":"x"}}`), map[string]any{"op": "read", "payload": map[string]any{"path": 42}}} {
		t.Run(fmt.Sprint(arguments), func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, f10ToolEvent("managed_files", arguments)); err != nil {
				t.Fatalf("model input ended turn: %v", err)
			}
			if toolReplySuccess(t, out) || a.Closed || a.Fenced || a.Ended {
				t.Fatalf("invalid input was accepted or ended turn: %s", out.String())
			}
			out.Reset()
			if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, f10ToolEvent("managed_files", map[string]any{"op": "write", "payload": map[string]any{"path": a.Output, "text": "corrected"}})); err != nil || !toolReplySuccess(t, out) {
				t.Fatalf("corrected input failed: %v %s", err, out.String())
			}
		})
	}
}

func TestF10ManagedFilePreconditionRefusalsAreCorrectable(t *testing.T) {
	for _, tc := range []struct{ op, message, want string }{
		{"read", "No such file or directory (os error 2)", "file does not exist"},
		{"read", "Is a directory (os error 21)", "regular file"},
		{"write", "Not a directory (os error 20)", "regular file"},
		{"write", "Permission denied (os error 13)", "permission"},
		{"read", "Too many levels of symbolic links (os error 40)", "symlink"},
		{"write", "Read-only file system (os error 30)", "read only"},
	} {
		t.Run(tc.op+tc.message, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			env := fakeExecutionServer(t, func(method string, _ json.RawMessage) (any, error) {
				if strings.HasPrefix(method, "fs/") {
					return nil, errors.New(tc.message + " PRIVATE_PATH")
				}
				return map[string]any{}, nil
			})
			payload := map[string]any{"path": "file"}
			if tc.op != "read" {
				payload["text"] = "text"
			}
			event := f10ToolEvent("managed_files", map[string]any{"op": tc.op, "payload": payload})
			if err := b.helperEvent(t.Context(), p, a, env, event); err != nil {
				t.Fatalf("known precondition ended turn: %v", err)
			}
			if toolReplySuccess(t, out) || !strings.Contains(out.String(), tc.want) || strings.Contains(out.String(), "PRIVATE_PATH") {
				t.Fatalf("unsafe or incorrect refusal: %s", out.String())
			}
		})
	}
}

func TestF10ManagedFileReadLimitAndProtocolFailure(t *testing.T) {
	for _, tc := range []struct {
		name, data  string
		correctable bool
	}{
		{"large", base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", (1<<20)+1))), true},
		{"malformed", "!!!", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := fakeExecutionServer(t, func(method string, _ json.RawMessage) (any, error) { return map[string]any{"dataBase64": tc.data}, nil })
			client, err := OpenRemoteClient(t.Context(), env)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			_, err = managedFile(t.Context(), client, "/work", "read", json.RawMessage(`{"path":"large"}`))
			var input *ToolInputError
			if err == nil || errors.As(err, &input) != tc.correctable {
				t.Fatalf("wrong refusal classification: %v", err)
			}
			if tc.correctable && !strings.Contains(input.Message, "read limit") {
				t.Fatalf("wrong read limit reply: %v", err)
			}
		})
	}
}

func TestF10ManagedFileFailuresHaveBoundedReasons(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"plain", errors.New("PRIVATE_PATH"), "managed_files_failed"},
		{"rpc", &RPCError{Code: -1, Message: "PRIVATE_PATH"}, "managed_files_failed"},
		{"cancel", context.Canceled, "managed_files_failed"},
		{"deadline", context.DeadlineExceeded, "managed_files_failed"},
		{"subprocess", HelperToolFailure("control_subprocess_failed", os.ErrPermission), "control_subprocess_failed"},
		{"decode", HelperToolFailure("control_reply_undecodable", errors.New("PRIVATE_PATH")), "control_reply_undecodable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure := describeHostFailure("tool_managed_files", tc.err, protocolDiagnostics{})
			data, _ := json.Marshal(failure)
			if failure.SubReason != tc.want || strings.Contains(string(data), "PRIVATE_PATH") {
				t.Fatalf("missing safe reason: %s", data)
			}
		})
	}
	for _, tc := range []struct{ name, script, want string }{
		{"subprocess", "exit 1", "control_subprocess_failed"},
		{"scoped_io", `printf '%s' '{"factory_helper_failure":{"sub_reason":"brain_read_io"}}'; exit 1`, "brain_read_io"},
		{"decode", "printf 'PRIVATE_PATH'", "control_reply_undecodable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			script := "#!/bin/sh\ncase \"$*\" in *--check*) exit 0;; esac\n" + tc.script + "\n"
			if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, f10ToolEvent("managed_files", map[string]any{"op": "write", "payload": map[string]any{"path": a.Output, "text": "report"}}))
			if err == nil || out.Len() != 0 {
				t.Fatalf("uncertain control operation became correctable: %v", err)
			}
			failure := describeHostFailure("tool_managed_files", err, protocolDiagnostics{})
			if failure.SubReason != tc.want {
				t.Fatalf("wrong control reason: %+v", failure)
			}
		})
	}
}

func TestF10HelperOuterBindingRemainsFatal(t *testing.T) {
	for _, params := range []string{
		`{"threadId":"foreign","turnId":"turn","callId":"call","tool":"managed_files","arguments":"bad"}`,
		`{"threadId":"thread","turnId":"turn","tool":"managed_files","arguments":"bad"}`,
		`{"threadId":"foreign","threadId":"thread","turnId":"turn","callId":"call","tool":"managed_files","arguments":"bad"}`,
		`{"threadId":"thread","turnId":"turn","callId":"first","callId":"last","tool":"managed_files","arguments":"bad"}`,
	} {
		t.Run(params, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			event := Message{ID: json.RawMessage(`1`), Method: "item/tool/call", Params: json.RawMessage(params)}
			if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, event); !errors.Is(err, ErrObservationUnknown) || out.Len() != 0 {
				t.Fatalf("ambiguous/foreign binding became correctable: %v %s", err, out.String())
			}
		})
	}
}

func TestF10HelperAcceptsGitHubArraysAndPreservesRefusalCode(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		ok             bool
	}{
		{"empty", `[]`, true},
		{"legacy_null", `null`, false},
		{"merged", `[{"number":42,"title":"fix"}]`, true},
		{"unavailable", `{"tool_error":"GitHub evidence is unavailable","code":"read_unavailable"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			script := "#!/bin/sh\ncase \"$*\" in *--check*) exit 0;; esac\nprintf '%s' '" + tc.response + "'\n"
			if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			event := f10ToolEvent("factory_helper", map[string]any{"op": "github_merged_prs", "payload": map[string]any{"repo": "owner/repo", "since": "2026-11-19T20:11:31Z"}})
			if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, event); err != nil {
				t.Fatalf("valid GitHub result ended turn: %v; sub_reason=%s; host cause=%v", err, helperToolFailureReason(err), errors.Unwrap(err))
			}
			if toolReplySuccess(t, out) != tc.ok {
				t.Fatalf("wrong success classification: %s", out.String())
			}
			var response Message
			if err := json.Unmarshal(out.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			var reply struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"contentItems"`
			}
			if err := json.Unmarshal(response.Result, &reply); err != nil {
				t.Fatal(err)
			}
			if tc.ok {
				if reply.Content[0].Text != tc.response {
					t.Fatalf("array changed: %s", reply.Content[0].Text)
				}
			} else {
				var refusal ToolFailure
				if json.Unmarshal([]byte(reply.Content[0].Text), &refusal) != nil || refusal.Code != "read_unavailable" {
					t.Fatalf("fixed refusal code lost: %s", reply.Content[0].Text)
				}
			}
		})
	}
}

func TestF10TerminalOutputRefusalRequiresKnownStoppedWriter(t *testing.T) {
	for _, stopped := range []bool{true, false} {
		t.Run(fmt.Sprint(stopped), func(t *testing.T) {
			terminated := false
			env := fakeExecutionServer(t, func(method string, params json.RawMessage) (any, error) {
				switch method {
				case "process/start":
					var request struct {
						ID string `json:"processId"`
					}
					json.Unmarshal(params, &request)
					return map[string]any{"processId": request.ID}, nil
				case "process/terminate":
					terminated = true
					return map[string]any{}, nil
				case "process/read":
					if terminated {
						return map[string]any{"exited": stopped, "closed": stopped}, nil
					}
					return map[string]any{"chunks": []any{map[string]any{"chunk": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", (1<<20)+1)))}}, "nextSeq": 2}, nil
				}
				return map[string]any{}, nil
			})
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			event := f10ToolEvent("managed_terminal", map[string]any{"op": "run", "payload": map[string]any{"command": "large-output"}})
			err := b.helperEvent(t.Context(), p, a, env, event)
			if !stopped {
				if !errors.Is(err, ErrWriterUnknown) || out.Len() != 0 {
					t.Fatalf("unknown writer became correctable: %v %s", err, out.String())
				}
				return
			}
			if err != nil {
				t.Fatalf("stopped output overflow ended turn: %v", err)
			}
			if !terminated || toolReplySuccess(t, out) || !strings.Contains(out.String(), "output limit") || !strings.Contains(out.String(), "command ran and was stopped") || !strings.Contains(out.String(), "Inspect its effects") || strings.Contains(out.String(), "took no action") {
				t.Fatalf("wrong overflow reply: %s", out.String())
			}
		})
	}
}

func TestF10TerminalStartPreconditionCanBeCorrected(t *testing.T) {
	for _, message := range []string{"No such file or directory (os error 2)", "Not a directory (os error 20)", "Permission denied (os error 13)"} {
		t.Run(message, func(t *testing.T) {
			terminations := 0
			env := fakeExecutionServer(t, func(method string, _ json.RawMessage) (any, error) {
				if method == "process/start" {
					return nil, errors.New(message + " PRIVATE_PATH")
				}
				if method == "process/terminate" {
					terminations++
					return nil, errors.New("process does not exist")
				}
				return map[string]any{}, nil
			})
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			event := f10ToolEvent("managed_terminal", map[string]any{"op": "run", "payload": map[string]any{"command": "pwd", "cwd": "missing"}})
			if err := b.helperEvent(t.Context(), p, a, env, event); err != nil {
				t.Fatalf("definite process start refusal ended turn: %v", err)
			}
			if toolReplySuccess(t, out) || terminations != 0 || strings.Contains(out.String(), "PRIVATE_PATH") {
				t.Fatalf("wrong no-process refusal: %d %s", terminations, out.String())
			}
		})
	}
}

func TestF10ManagedFileRemoteFailureReasons(t *testing.T) {
	for _, tc := range []struct{ name, want string }{{"connect", "remote_connection_failed"}, {"operation", "remote_operation_failed"}} {
		t.Run(tc.name, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			env := RemoteEnvironment{}
			if tc.name == "operation" {
				env = fakeExecutionServer(t, func(method string, _ json.RawMessage) (any, error) {
					if method == "fs/readFile" {
						return nil, errors.New("PRIVATE_PATH authority unavailable")
					}
					return map[string]any{}, nil
				})
			}
			event := f10ToolEvent("managed_files", map[string]any{"op": "read", "payload": map[string]any{"path": "file"}})
			err := b.helperEvent(t.Context(), p, a, env, event)
			if err == nil || out.Len() != 0 {
				t.Fatalf("uncertain remote operation became correctable: %v", err)
			}
			failure := describeHostFailure("tool_managed_files", err, protocolDiagnostics{})
			data, _ := json.Marshal(failure)
			if failure.SubReason != tc.want || strings.Contains(string(data), "PRIVATE_PATH") {
				t.Fatalf("wrong remote failure reason: %s", data)
			}
		})
	}
}

func TestF10UnsupportedScopedToolReturnsCorrection(t *testing.T) {
	b, a, p, out := helperToolFixture(t)
	if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, helperToolEvent("unknown-tool", "read", `{}`)); err != nil {
		t.Fatal(err)
	}
	if toolReplySuccess(t, out) {
		t.Fatal("unsupported tool accepted")
	}
}

func TestF10HelperUnexpectedControlNullRemainsFatal(t *testing.T) {
	b, a, p, out := helperToolFixture(t)
	a.Job.Scope.CodexContract = 2
	script := "#!/bin/sh\ncase \"$*\" in *--check*) exit 0;; esac\nprintf 'null'\n"
	if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	event := f10ToolEvent("factory_helper", map[string]any{"op": "heartbeat", "payload": map[string]any{"text": "status"}})
	err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, event)
	if err == nil || out.Len() != 0 || helperToolFailureReason(err) != "control_reply_undecodable" {
		t.Fatalf("unexpected control null became recoverable: %v %s", err, out.String())
	}
}
