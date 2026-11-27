package workspace

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/phasetime"
)

type f8CountEngine struct {
	engine
	daemons, lookups int
}

func (e *f8CountEngine) daemon(ctx context.Context, endpoint string) (string, error) {
	e.daemons++
	return e.engine.daemon(ctx, endpoint)
}

func (e *f8CountEngine) lookup(ctx context.Context, intent containerIntent) ([]containerView, error) {
	e.lookups++
	return e.engine.lookup(ctx, intent)
}

func TestF8RemoteEndpointUsesFreshAttestedView(t *testing.T) {
	w, owner, fake, _ := remoteFixture(t, true)
	counted := &f8CountEngine{engine: w.engine}
	w.engine = counted
	w.endpoint = NewRemoteWorkspace().endpoint
	create := w.create
	w.create = func(ctx context.Context, intent containerIntent, env []string) error {
		if err := create(ctx, intent, env); err != nil {
			return err
		}
		stored, err := fake.read()
		if err != nil || stored == nil {
			return errUnknown
		}
		if err := json.Unmarshal([]byte(`{"HostConfig":{"PortBindings":{"32100/tcp":[{"HostIP":"127.0.0.1","HostPort":""}]}},"NetworkSettings":{"Ports":{"32100/tcp":[{"HostIP":"127.0.0.1","HostPort":"32101"}]}}}`), &stored.View); err != nil {
			return err
		}
		return durable(fake.path(), stored)
	}
	ctx, timings := phasetime.New(context.Background())
	if _, err := w.Prepare(ctx, owner); err != nil {
		t.Fatalf("fresh attested endpoint required another inspect: %v", err)
	}
	if counted.daemons != 3 || counted.lookups != 2 {
		t.Fatalf("prepare engine calls: daemon=%d lookup=%d; want 3 and 2", counted.daemons, counted.lookups)
	}
	counted.daemons, counted.lookups = 0, 0
	if err := w.Check(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if counted.daemons != 1 || counted.lookups != 1 {
		t.Fatalf("check engine calls: daemon=%d lookup=%d; want 1 and 1", counted.daemons, counted.lookups)
	}
	for _, phase := range []phasetime.Phase{phasetime.ContainmentLock, phasetime.Binary, phasetime.Container, phasetime.Endpoint} {
		if _, ok := timings.Snapshot()[phase]; !ok {
			t.Fatalf("missing containment timing %q", phase)
		}
	}
	good, err := fake.read()
	if err != nil || good == nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(good)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, patch, message string
	}{
		{"changed port", `{"NetworkSettings":{"Ports":{"32100/tcp":[{"HostIP":"127.0.0.1","HostPort":"32102"}]}}}`, "endpoint changed"},
		{"public binding", `{"HostConfig":{"PortBindings":{"32100/tcp":[{"HostIP":"0.0.0.0","HostPort":""}]}}}`, "endpoint changed"},
		{"public published port", `{"NetworkSettings":{"Ports":{"32100/tcp":[{"HostIP":"0.0.0.0","HostPort":"32101"}]}}}`, "endpoint changed"},
		{"extra binding", `{"HostConfig":{"PortBindings":{"32100/tcp":[{"HostIP":"127.0.0.1","HostPort":""}],"80/tcp":[{"HostIP":"127.0.0.1","HostPort":"32102"}]}}}`, "endpoint changed"},
		{"extra published port", `{"NetworkSettings":{"Ports":{"32100/tcp":[{"HostIP":"127.0.0.1","HostPort":"32101"}],"80/tcp":[{"HostIP":"127.0.0.1","HostPort":"32102"}]}}}`, "endpoint changed"},
		{"invalid port", `{"NetworkSettings":{"Ports":{"32100/tcp":[{"HostIP":"127.0.0.1","HostPort":"65536"}]}}}`, "endpoint changed"},
		{"malformed binding", `{"HostConfig":{"PortBindings":{"32100/tcp":{}}}}`, "endpoint changed"},
		{"changed identity", `{"Id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}`, "unknown"},
		{"changed mounts", `{"Mounts":[]}`, "unknown"},
		{"stopped", `{"State":{"Running":false}}`, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stored fakeContainer
			if err := json.Unmarshal(data, &stored); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(tc.patch), &stored.View); err != nil {
				t.Fatal(err)
			}
			if err := durable(fake.path(), stored); err != nil {
				t.Fatal(err)
			}
			if err := w.Check(ctx, owner); err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("changed observation accepted or wrong guard: %v; want %q", err, tc.message)
			}
		})
	}
}

func TestF8CheckRejectsChangedCachedBinary(t *testing.T) {
	w, owner, _, _ := remoteFixture(t, true)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(dir, "selected")
	if err := os.WriteFile(binary, []byte("old-binary"), 0o700); err != nil {
		t.Fatal(err)
	}
	owner.ExecBinary.Path = binary
	owner.ExecBinary.SHA256, err = fingerprint(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := w.Prepare(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if err := w.Check(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(binary, []byte("new-binary"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(binary, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := w.Check(ctx, owner); err == nil || !strings.Contains(err.Error(), "selected binary fingerprint mismatch") {
		t.Fatalf("changed cached binary did not fail its guard: %v", err)
	}
}
