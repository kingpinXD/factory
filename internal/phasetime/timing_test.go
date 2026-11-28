package phasetime

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestRecordingIsFixedBoundedAndAggregated(t *testing.T) {
	ctx, r := New(context.Background())
	done := Start(ctx, HelperLock)
	done()
	done() // A phase completion can only add its elapsed time once.
	before := r.Snapshot()[HelperLock]
	done()
	if r.Snapshot()[HelperLock] != before || before < 0 {
		t.Fatal("phase recorded twice")
	}
	r.Add(Report{HelperLock: time.Millisecond, Phase("private-path"): time.Hour, Binary: -1})
	got := r.Snapshot()
	if len(got) != 1 || got[HelperLock] != before+time.Millisecond {
		t.Fatalf("unsafe report: %v", got)
	}
	got[HelperLock] = 0
	if r.Snapshot()[HelperLock] == 0 {
		t.Fatal("snapshot aliases recorder")
	}
}

func TestSubprocessReportRejectsUnknownOrMalformedData(t *testing.T) {
	_, r := New(context.Background())
	var out bytes.Buffer
	r.Add(Report{Binary: time.Millisecond})
	r.Write(&out)
	_, target := New(context.Background())
	target.Read(out.Bytes())
	if target.Snapshot()[Binary] != time.Millisecond {
		t.Fatal("lost subprocess duration")
	}
	for _, bad := range []string{
		`factory_helper_timings={"private-path":1}`,
		`factory_helper_timings={"binary":-1}`,
		`factory_helper_timings={"binary":1,"binary":2}`,
		`factory_helper_timings={"binary":1} secret`,
		strings.Repeat("x", 16385),
	} {
		target.Read([]byte(bad))
	}
	if len(target.Snapshot()) != 1 || target.Snapshot()[Binary] != time.Millisecond {
		t.Fatal("unsafe child timing accepted")
	}
	if strings.Contains(out.String(), "private-path") {
		t.Fatal("path in report")
	}
}

func TestUninstrumentedContextIsNoOp(t *testing.T) {
	Start(context.Background(), Binary)()
}
