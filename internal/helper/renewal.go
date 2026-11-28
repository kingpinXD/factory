package helper

import (
	"context"
	"fmt"
	"strings"
)

// CheckRenewal checks whether moving coordinator authority can leave an old
// writer or publication active. It does not authorize new helper work or release
// the reservation retained for an explicit continuation.
func (s Service) CheckRenewal(ctx context.Context, id string) error {
	return s.transaction(ctx, false, func(db *ledger) error {
		r, err := lookup(db, id)
		if err != nil {
			return err
		}
		return s.checkRenewalLocked(ctx, db, r)
	})
}

func (s Service) checkRenewalLocked(ctx context.Context, db *ledger, r *jobRecord) error {
	brain := "'" + strings.ReplaceAll(s.Brain, "'", "'\\''") + "'"
	fail := func(job *jobRecord, round int, why string) error {
		return fmt.Errorf("helper %s round %d: %s; inspect factory helper result %s --round %d --brain %s; run factory helper run --brain %s for stop/publication recovery", job.Job.ID, round, why, job.Job.ID, round, brain, brain)
	}
	for _, id := range descendants(db, r.Job.ID) {
		job := db.Jobs[id]
		current := job.Rounds[job.Job.Round]
		if current == nil || job.Job.State != current.Result.State {
			return fail(job, job.Job.Round, "current round state is inconsistent")
		}
		if current.Result.State == "recovery_required" && (current.JobGeneration != job.Job.Generation || current.Result.ConversationID != job.Job.ConversationID || current.Result.TurnID != job.Job.TurnID) {
			return fail(job, job.Job.Round, "failure settlement does not match current generation, conversation and turn")
		}
		for round := 1; round <= job.Job.Round; round++ {
			q := job.Rounds[round]
			if q == nil || !q.Stopped || q.Conflicted {
				return fail(job, round, "writer stop or terminal state is unconfirmed")
			}
			historical := round < job.Job.Round
			superseded := historical && q.Result.State == "waiting_children" && supersededChildRound(db, job, round, q)
			if !terminal(q.Result.State) && !(historical && q.Result.State == "blocked") && !superseded {
				return fail(job, round, "writer stop or terminal state is unconfirmed")
			}
			if q.Output != "" {
				if err := checkPendingOutput(db, q.Output, ""); err != nil {
					return fail(job, round, "managed output publication is pending")
				}
			}
			if q.Published != q.Delivered || q.EscalationPublished != q.EscalationDelivered {
				return fail(job, round, "notification publication is incomplete")
			}
			if historical {
				// Admission of a later generation already fenced this writer.
				// Only publication still pending can outlive that admission.
				if q.Result.OutputFile != "" && !q.Published {
					return fail(job, round, "historical output publication is incomplete")
				}
				continue
			}
			if q.Result.State != "recovery_required" {
				if !q.Published || !q.Delivered {
					return fail(job, round, "terminal publication is incomplete")
				}
				if id != r.Job.ID && q.Result.State == "completed" && !checkpointed(q) {
					return fail(job, round, "child checkpoint is unconfirmed")
				}
				continue
			}
			if id != r.Job.ID {
				return fail(job, round, "child requires explicit recovery")
			}
			if !s.validFailureSettlement(ctx, job.Job, q) {
				return fail(job, round, "failure settlement is missing or invalid")
			}
			if q.Result.OutputFile != "" || q.Result.OutputSHA256 != "" {
				return fail(job, round, "failure round has published output")
			}
		}
	}
	return nil
}
