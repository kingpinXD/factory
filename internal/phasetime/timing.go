// Package phasetime records bounded durations without request values or paths.
package phasetime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"github.com/kingpinXD/factory/internal/jsonobject"
)

type Phase string

const (
	Total            Phase = "total"
	Containment      Phase = "containment"
	ContainmentLock  Phase = "containment_lock_wait"
	Binary           Phase = "binary"
	Container        Phase = "container"
	Endpoint         Phase = "endpoint"
	AuthorityProcess Phase = "authority_process"
	Authority        Phase = "authority"
	HelperLock       Phase = "helper_lock_wait"
	ControlLock      Phase = "control_lock_wait"
	Owner            Phase = "owner"
	RemoteConnect    Phase = "remote_connect"
	RemoteOperation  Phase = "remote_operation"
	ControlProcess   Phase = "control_process"
	ControlOperation Phase = "control_operation"
	Reply            Phase = "reply"
)

const reportLimit = 8192
const prefix = "factory_helper_timings="

const (
	Acceptance     Phase = "acceptance"
	ReadAdmission  Phase = "read_admission"
	ReadProcess    Phase = "read_process"
	ReadSettlement Phase = "read_settlement"
	ReadFinalize   Phase = "read_finalize"
)

type Report map[Phase]time.Duration

type Recorder struct {
	mu        sync.Mutex
	durations Report
}
type key struct{}

func New(ctx context.Context) (context.Context, *Recorder) {
	r := &Recorder{durations: Report{}}
	return context.WithValue(ctx, key{}, r), r
}

func valid(p Phase, d time.Duration) bool {
	if d < 0 || d > 24*time.Hour {
		return false
	}
	switch p {
	case Total, Containment, ContainmentLock, Binary, Container, Endpoint, AuthorityProcess, Authority, HelperLock, ControlLock, Owner, RemoteConnect, RemoteOperation, ControlProcess, ControlOperation, Reply, Acceptance, ReadAdmission, ReadProcess, ReadSettlement, ReadFinalize:
		return true
	}
	return false
}

func Start(ctx context.Context, phase Phase) func() {
	r, _ := ctx.Value(key{}).(*Recorder)
	if r == nil {
		return func() {}
	}
	start := time.Now()
	var once sync.Once
	return func() { once.Do(func() { r.Add(Report{phase: min(time.Since(start), 24*time.Hour)}) }) }
}

func (r *Recorder) Add(report Report) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for phase, duration := range report {
		if valid(phase, duration) {
			r.durations[phase] = min(r.durations[phase]+duration, 24*time.Hour)
		}
	}
}

func (r *Recorder) Snapshot() Report {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := Report{}
	for phase, duration := range r.durations {
		out[phase] = duration
	}
	return out
}

func (r *Recorder) Write(w io.Writer) {
	data, err := json.Marshal(r.Snapshot())
	if err == nil {
		_, _ = w.Write(append(append([]byte(prefix), data...), '\n'))
	}
}

// Read ignores all subprocess stderr except complete, strictly bounded timing
// records. Malformed diagnostics cannot change a tool result or grant authority.
func (r *Recorder) Read(data []byte) {
	if len(data) > reportLimit {
		return
	}
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if !bytes.HasPrefix(line, []byte(prefix)) {
			continue
		}
		raw := bytes.TrimPrefix(line, []byte(prefix))
		canonical, err := jsonobject.Canonical(raw, reportLimit)
		if err != nil {
			continue
		}
		var report Report
		if json.Unmarshal(canonical, &report) != nil || report == nil {
			continue
		}
		safe := true
		for phase, duration := range report {
			if !valid(phase, duration) {
				safe = false
				break
			}
		}
		if safe {
			r.Add(report)
		}
	}
}
