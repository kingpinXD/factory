package reconcile

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kingpinXD/factory/internal/events"
	"github.com/kingpinXD/factory/internal/helper"
	"github.com/kingpinXD/factory/internal/store"
)

func (r *run) workTimeoutSince(e *entity) (time.Time, error) {
	if e.work == nil || e.m.States[e.cur.State].Timeout <= 0 || nativeRootRoles[e.cur.State] == "" {
		return e.cur.Since, nil
	}
	domains := r.availability.domains[e.id]
	if r.availability.unknown[e.id] || len(domains) == 0 {
		return e.cur.Since, nil
	}
	scope := domains[len(domains)-1].Scope
	owner := r.ents[scope.OwnerID]
	if owner == nil {
		return time.Time{}, fmt.Errorf("helper timeout owner %s unavailable", scope.OwnerID)
	}
	lease := 0
	if owner.set != nil {
		lease = owner.st.Lease
	}
	jobs, err := (helper.Service{Brain: r.d.Brain}).Jobs()
	if err != nil {
		return time.Time{}, fmt.Errorf("helper timeout progress unavailable: %w", err)
	}
	return workTimeoutProgress(e, scope, lease, jobs, r.now), nil
}

// The broker publishes each execution start once after checking its authority
// and output reservation. Admission waits and rejected requests have no start.
func workTimeoutProgress(e *entity, scope store.AvailabilityScope, lease int, jobs []helper.Job, now time.Time) time.Time {
	since := e.cur.Since
	component := nativeRootRoles[e.cur.State]
	if component == "" {
		return since
	}
	step := steps[e.cur.State]
	if e.cur.State == "starting" {
		step = "explore"
	}
	if e.cur.State == workInReview {
		step = "implement"
	}
	roots := map[string]helper.Job{}
	for _, job := range jobs {
		if job.Scope.CodexContract != 2 || job.Route.Provider != "codex" || job.Request.ParentJobID != "" || job.Request.Component != component || job.Scope.EpicID != e.entry.Epic || job.Scope.WorkID != e.id || job.Scope.OwnerID != scope.OwnerID || job.Scope.Generation != scope.Generation || job.Scope.Lease != lease {
			continue
		}
		if scope.OwnerID == e.id && job.Scope.SetID != "" || scope.OwnerID != e.id && job.Scope.SetID != e.work.Set {
			continue
		}
		roots[job.ID] = job
	}
	seen := map[string]bool{}
	for _, ev := range e.evs {
		if seen[ev.Key] {
			continue
		}
		seen[ev.Key] = true
		if ev.Kind != events.KindStart || ev.Sender != events.SenderProgram || ev.Lease != lease || ev.Text != component || ev.At.Before(e.cur.Since) || ev.At.After(now) || !filepath.IsAbs(ev.File) || events.StepOf(filepath.Base(ev.File)) != step {
			continue
		}
		parts := strings.Split(ev.Key, ":")
		if len(parts) != 4 || parts[0] != "helper" || parts[3] != "start" {
			continue
		}
		round, err := strconv.Atoi(parts[2])
		job, ok := roots[parts[1]]
		if err != nil || round < 1 || strconv.Itoa(round) != parts[2] || !ok || round > job.Round {
			continue
		}
		since = later(since, ev.At)
	}
	return since
}
