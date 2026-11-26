package helper

import (
	"context"
	"strings"
)

func knownFailureSettlement(ctx context.Context, s Service, j Job, q *roundRecord, result RunResult) bool {
	if j.Route.Provider != "codex" || j.Scope.CodexContract != 2 || q.Conflicted || result.Outcome != "recovery_required" || result.ErrorCode != "codex_helper_recovery_required" || result.FailureSettlement == nil || result.ConversationID == "" || result.TurnID == "" || result.ConversationID != j.ConversationID || result.TurnID != j.TurnID {
		return false
	}
	a, ok := s.Authority.(FailureSettlementAuthority)
	return ok && result.FailureSettlement.Path != "" && validSHA256(result.FailureSettlement.SHA256) && a.ValidateFailureSettlementLocal(ctx, j, *result.FailureSettlement) == nil
}

func (s Service) validFailureSettlement(ctx context.Context, j Job, q *roundRecord) bool {
	if q == nil || q.Result.FailureSettlement == nil || !q.Stopped || q.Conflicted {
		return false
	}
	j.Round = q.Result.Round
	j.Generation = q.JobGeneration
	j.ConversationID = q.Result.ConversationID
	j.TurnID = q.Result.TurnID
	return knownFailureSettlement(ctx, s, j, q, RunResult{Outcome: "recovery_required", ErrorCode: "codex_helper_recovery_required", ConversationID: j.ConversationID, TurnID: j.TurnID, FailureSettlement: q.Result.FailureSettlement})
}

func (s Service) releaseCancelledFailure(ctx context.Context, db *ledger, r *jobRecord) {
	q := r.Rounds[r.Job.Round]
	if r.DispatchReleased || r.Job.State != "cancelled" || !q.Published || !q.Delivered || !s.validFailureSettlement(ctx, r.Job, q) {
		return
	}
	for _, id := range descendants(db, r.Job.ID) {
		child := db.Jobs[id]
		cq := child.Rounds[child.Job.Round]
		if !settled(child) || !cq.Published || !cq.Delivered {
			return
		}
	}
	published := map[string]bool{}
	for _, job := range db.Jobs {
		for _, round := range job.Rounds {
			if round.Result.OutputFile != "" {
				published[round.Result.OutputFile] = true
			}
		}
	}
	for _, round := range r.Rounds {
		if db.DispatchSlots[round.StepSlot] == r.Job.ID {
			delete(db.DispatchSlots, round.StepSlot)
		}
		if !published[round.Output] && strings.HasPrefix(db.Reservations[round.Output], r.Job.ID+":") {
			delete(db.Reservations, round.Output)
		}
	}
	r.DispatchReleased = true
}

func (s Service) failureInspectionRequired(ctx context.Context, r *jobRecord) bool {
	q := r.Rounds[r.Job.Round]
	return r.Job.Route.Provider == "codex" && r.Job.Scope.CodexContract == 2 && launched(q) && (recordedEvent(q, EventTurnRequested, nil) || r.Job.TurnID != "") && !checkpointed(q) && !s.validFailureSettlement(ctx, r.Job, q)
}
