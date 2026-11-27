package codex

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func f5BrainReadEvent() Message {
	return Message{ID: json.RawMessage(`1`), Method: "item/tool/call", Params: json.RawMessage(`{"threadId":"thread","turnId":"turn","callId":"f5-read","tool":"factory_helper","arguments":{"op":"brain_read","payload":{"path":"skills/explore/SKILL.md"}}}`)}
}

func TestF5HelperAuthorityTimeoutCanRetryWithoutAction(t *testing.T) {
	b, a, p, out := helperToolFixture(t)
	a.Job.Scope.CodexContract = 2
	marker := filepath.Join(t.TempDir(), "operation")
	script := "#!/bin/sh\ncase \"$*\" in *--check*) exec sleep 30;; esac\ntouch '" + marker + "'\n"
	if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, f5BrainReadEvent())
	t.Logf("authority timeout took %s", time.Since(start))
	if err != nil {
		t.Fatalf("slow authority check killed turn: %v", err)
	}
	if toolReplySuccess(t, out) || !strings.Contains(out.String(), "authority_check_timeout") || !strings.Contains(out.String(), "Retry the same call") || a.Ended || a.Closed || a.Fenced {
		t.Fatalf("timeout is not a correctable no-action reply: %s", out.String())
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("operation ran after timed-out check: %v", err)
	}
	// A retry must check authority again before it can run the operation.
	script = "#!/bin/sh\ncase \"$*\" in *--check*) exit 0;; esac\ntouch '" + marker + "'\nprintf '{\"text\":\"explore skill\"}'\n"
	if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, f5BrainReadEvent()); err != nil || !toolReplySuccess(t, out) {
		t.Fatalf("retry failed: %v %s", err, out.String())
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("successful retry did not run operation", err)
	}
}

func TestF5HelperFailuresHaveDistinctSafeReasons(t *testing.T) {
	for _, tc := range []struct{ name, script, want string }{
		{"refusal", "exit 1\n", "authority_check_refused"},
		{"process", "case \"$*\" in *--check*) exit 0;; esac\nprintf 'private-secret'\nexit 1\n", "control_subprocess_failed"},
		{"reply", "case \"$*\" in *--check*) exit 0;; esac\nprintf 'private-secret'\n", "control_reply_undecodable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, a, p, out := helperToolFixture(t)
			a.Job.Scope.CodexContract = 2
			if err := os.WriteFile(a.FactoryBin, []byte("#!/bin/sh\n"+tc.script), 0700); err != nil {
				t.Fatal(err)
			}
			err := b.helperEvent(t.Context(), p, a, RemoteEnvironment{}, f5BrainReadEvent())
			if err == nil || out.Len() != 0 {
				t.Fatalf("fatal failure replied or succeeded: %v %s", err, out.String())
			}
			failure := describeHostFailure("tool_factory_helper", err, protocolDiagnostics{})
			if failure.SubReason != tc.want {
				t.Fatalf("wrong diagnostic: %+v", failure)
			}
			data, _ := json.Marshal(failure)
			if strings.Contains(string(data), "private-secret") {
				t.Fatalf("diagnostic exposed subprocess text: %s", data)
			}
		})
	}
}

func TestF5HelperAuthorityParentCancellationStillEndsTurn(t *testing.T) {
	b, a, p, out := helperToolFixture(t)
	if err := os.WriteFile(a.FactoryBin, []byte("#!/bin/sh\nexec sleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := b.helperEvent(ctx, p, a, RemoteEnvironment{}, f5BrainReadEvent())
	if !errors.Is(err, context.DeadlineExceeded) || out.Len() != 0 {
		t.Fatalf("parent cancellation became a retry: %v %s", err, out.String())
	}
}

func TestF5HelperFailureReasonsSurviveCauseClassification(t *testing.T) {
	for _, tc := range []struct {
		reason string
		cause  error
		kind   string
	}{
		{"authority_check_timeout", context.DeadlineExceeded, "deadline"},
		{"authority_check_refused", os.ErrNotExist, "operation_failed"},
		{"control_subprocess_failed", syscall.ENOENT, "system_error"},
		{"control_reply_undecodable", errors.New("private-secret"), "operation_failed"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			err := HelperToolFailure(tc.reason, tc.cause)
			failure := describeHostFailure("tool_factory_helper", err, protocolDiagnostics{})
			if failure.SubReason != tc.reason || failure.Kind != tc.kind || !errors.Is(err, tc.cause) {
				t.Fatalf("lost reason or cause: %+v %v", failure, err)
			}
			data, _ := json.Marshal(HelperToolFailureResponse(err))
			if string(data) != `{"factory_helper_failure":{"sub_reason":"`+tc.reason+`"}}` {
				t.Fatalf("unsafe diagnostic: %s", data)
			}
		})
	}
}
