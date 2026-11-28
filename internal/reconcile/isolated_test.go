package reconcile

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"
)

var isolatedTestMu sync.Mutex
var isolatedTestReady = sync.NewCond(&isolatedTestMu)
var isolatedTestCount int

// Each child keeps the original fixture's process-wide environment changes local.
func isolatedParallelTest(t *testing.T) bool {
	t.Helper()
	if os.Getenv("FACTORY_ISOLATED_TEST") == t.Name() {
		return false
	}
	t.Parallel()
	limit := runtime.GOMAXPROCS(0)
	isolatedTestMu.Lock()
	for isolatedTestCount >= limit {
		isolatedTestReady.Wait()
	}
	isolatedTestCount++
	isolatedTestMu.Unlock()
	defer func() {
		isolatedTestMu.Lock()
		isolatedTestCount--
		isolatedTestReady.Signal()
		isolatedTestMu.Unlock()
	}()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	args := []string{"-test.run=^" + regexp.QuoteMeta(t.Name()) + "$", "-test.v", "-test.cpu=1"}
	if deadline, ok := t.Deadline(); ok {
		deadline = deadline.Add(-time.Second)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	command := exec.CommandContext(ctx, binary, args...)
	command.Env = append(os.Environ(), "FACTORY_ISOLATED_TEST="+t.Name(), "GORACE="+os.Getenv("GORACE")+" atexit_sleep_ms=0")
	command.WaitDelay = time.Second
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("isolated test %s failed: %v\n%s", t.Name(), err, output)
	}
	return true
}

func TestIsolatedParallelChildCPUBudget(t *testing.T) {
	if expected := os.Getenv("FACTORY_ISOLATED_CPU_CHECK"); expected != "" {
		if isolatedParallelTest(t) {
			return
		}
		if got := strconv.Itoa(runtime.GOMAXPROCS(0)); got != expected {
			t.Fatalf("isolated child GOMAXPROCS = %s, want %s", got, expected)
		}
		return
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		cpus, childCPUs string
	}{{"1", "1"}, {"2", "1"}, {"3", "1"}, {"4", "1"}, {"8", "1"}} {
		t.Run(tc.cpus, func(t *testing.T) {
			command := exec.Command(binary, "-test.run=^TestIsolatedParallelChildCPUBudget$", "-test.cpu="+tc.cpus)
			command.Env = append(os.Environ(), "FACTORY_ISOLATED_CPU_CHECK="+tc.childCPUs, "GOMAXPROCS=8", "GORACE=atexit_sleep_ms=0")
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("parent CPU budget %s: %v\n%s", tc.cpus, err, output)
			}
		})
	}
}
