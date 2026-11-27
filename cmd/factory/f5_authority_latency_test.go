package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/kingpinXD/factory/internal/store"
)

// This subprocess owns an actual flock, independently of the CLI being measured.
func TestF5AuthorityLockProcessFixture(t *testing.T) {
	brain := os.Getenv("FACTORY_F5_LOCK_BRAIN")
	if brain == "" {
		t.Skip("subprocess fixture")
	}
	release, err := store.Lock(brain, "helper-ledger")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	fmt.Println("LOCKED")
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}

func TestF5AuthorityCheckLedgerContentionLatency(t *testing.T) {
	s, j := f1BoundHelper(t)
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	check := func(ctx context.Context) *exec.Cmd {
		cmd := exec.CommandContext(ctx, binary, "codex-control", "--brain", s.Brain, "--job", j.ID, "--generation", strconv.Itoa(j.Generation), "--round", strconv.Itoa(j.Round), "--check")
		cmd.Env = append(os.Environ(), "FACTORY_F1_CLI=1")
		return cmd
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	start := time.Now()
	if data, err := check(ctx).CombinedOutput(); err != nil {
		t.Fatalf("uncontended check: %v %s", err, data)
	}
	t.Logf("uncontended real codex-control --check: %s", time.Since(start))
	holder := exec.CommandContext(ctx, binary, "-test.run=^TestF5AuthorityLockProcessFixture$")
	holder.Env = append(os.Environ(), "FACTORY_F5_LOCK_BRAIN="+s.Brain)
	stdin, err := holder.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { stdin.Close(); holder.Wait() }()
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() || scanner.Text() != "LOCKED" {
		t.Fatal("holder did not acquire helper-ledger")
	}
	start = time.Now()
	short, stop := context.WithTimeout(ctx, 5*time.Second)
	err = check(short).Run()
	stop()
	t.Logf("real --check while another process holds helper-ledger: %s (%v)", time.Since(start), err)
	if err == nil || short.Err() != context.DeadlineExceeded {
		t.Fatal("authority check bypassed held helper-ledger")
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	if data, err := check(ctx).CombinedOutput(); err != nil {
		t.Fatalf("check after release: %v %s", err, data)
	}
	t.Logf("real --check after ledger release: %s", time.Since(start))
}
