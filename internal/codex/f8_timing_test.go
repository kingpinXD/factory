package codex

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/phasetime"
)

func TestF8HelperTimingsRetainedForSuccessAndFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		b, a, p, out := helperToolFixture(t)
		script := "#!/bin/sh\nprintf 'factory_helper_timings={\"helper_lock_wait\":1234}\\n' >&2\n"
		if fail {
			script += "exit 1\n"
		} else {
			script += "case \"$*\" in *--check*) exit 0;; esac\nprintf '{\"text\":\"ok\"}'\n"
		}
		if err := os.WriteFile(a.FactoryBin, []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		err := b.helperEvent(context.Background(), p, a, RemoteEnvironment{}, helperToolEvent("factory_helper", "brain_read", `{"path":"private-secret-path"}`))
		if (err != nil) != fail {
			t.Fatalf("unexpected tool result: %v", err)
		}
		if !fail && !toolReplySuccess(t, out) {
			t.Fatal("success became failure")
		}
		snapshots := p.diagnosticSnapshot().HelperTimings
		if len(snapshots) != 1 || snapshots[0][phasetime.Total] <= 0 || snapshots[0][phasetime.AuthorityProcess] <= 0 || snapshots[0][phasetime.HelperLock] < 1234 {
			t.Fatalf("lost timing: %+v", snapshots)
		}
		stored, readErr := os.ReadFile(filepath.Join(b.directory(a.Job), "tool-timings.json"))
		if readErr != nil || !json.Valid(stored) {
			t.Fatalf("missing durable timing: %v", readErr)
		}
		data, _ := json.Marshal(snapshots)
		if string(stored) != string(data) {
			t.Fatal("persisted timing differs")
		}
		if strings.Contains(string(data), "private-secret") {
			t.Fatal("timing exposed input")
		}
	}
}

func TestF8HelperTimingRetentionIsBoundedAndCopied(t *testing.T) {
	p := &Protocol{}
	for i := 0; i < diagnosticEventLimit+3; i++ {
		p.recordHelperTimings(phasetime.Report{phasetime.Total: time.Duration(i)})
	}
	snapshot := p.diagnosticSnapshot()
	if len(snapshot.HelperTimings) != diagnosticEventLimit || snapshot.HelperTimings[0][phasetime.Total] != 3 {
		t.Fatal("wrong timing bound")
	}
	snapshot.HelperTimings[0][phasetime.Total] = 999
	if p.diagnosticSnapshot().HelperTimings[0][phasetime.Total] != 3 {
		t.Fatal("snapshot aliases timings")
	}
}

func TestF8SubprocessStderrIsBounded(t *testing.T) {
	stderr := &timingStderr{}
	command := exec.Command("/bin/sh", "-c", "head -c 1048576 /dev/zero >&2")
	command.Stderr = stderr
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	if len(stderr.Bytes()) != 8192 {
		t.Fatalf("retained stderr = %d bytes, want 8192", len(stderr.Bytes()))
	}
}
