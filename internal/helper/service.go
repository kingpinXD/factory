package helper

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/kingpinXD/factory/internal/blueprint"
	"github.com/kingpinXD/factory/internal/executor"
	"github.com/kingpinXD/factory/internal/store"
	"github.com/kingpinXD/factory/internal/toolcontract"
)

var ErrOutputPath = errors.New("file output requires canonical absolute path")

func validToken(v string) bool {
	if v == "" || v == "." || v == ".." {
		return false
	}
	for _, c := range v {
		if !unicode.IsLetter(c) && !unicode.IsDigit(c) && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}
func validState(v string) bool {
	switch v {
	case "queued", "running", "yielding", "waiting_children", "blocked", "unknown", "completed", "failed", "interrupted", "cancelled", "recovery_required":
		return true
	}
	return false
}
func terminal(v string) bool {
	switch v {
	case "completed", "failed", "interrupted", "cancelled", "recovery_required":
		return true
	}
	return false
}
func settled(r *jobRecord) bool {
	q := r.Rounds[r.Job.Round]
	return terminal(r.Job.State) && q.Stopped && r.Job.State != "recovery_required"
}
func scopeKey(s Scope) string {
	if s.WorkID != "" {
		return "work:" + s.WorkID
	}
	return "epic:" + s.EpicID
}
func accepted(j Job) Accepted     { return Accepted{1, j.ID, j.Round, j.State} }
func requestKey(r Request) string { return r.OwnerID + ":" + r.RequestKey }
func digest(v any) string {
	data, _ := json.Marshal(v)
	return digestBytes(data)
}
func validateRequest(r Request) error {
	if r.Mode == "" && (r.RevisionPR != 0 || r.RevisionRepo != "" || r.RevisionBranch != "" || r.RevisionBase != "") {
		return fmt.Errorf("revision binding requires existing PR revision mode")
	}
	if r.Mode != "" && (r.RevisionPR <= 0 || strings.Count(r.RevisionRepo, "/") != 1 || r.RevisionBranch == "" || r.RevisionBase == "") {
		return fmt.Errorf("existing PR revision needs immutable destination")
	}
	if r.Mode != "" && (r.Mode != ModeExistingPRRevision || r.Component != "implementor" || r.OwnerID != r.WorkID || r.SetID != "" || r.Lease != 0 || r.ParentJobID != "") {
		return fmt.Errorf("unsupported existing PR revision authority")
	}
	if r.SchemaVersion != 1 || !validToken(r.RequestKey) || !validToken(r.OwnerID) || !validToken(r.Component) || strings.TrimSpace(r.Prompt) == "" {
		return &toolcontract.ToolInputError{Message: "invalid helper request"}
	}
	for _, v := range []string{r.WorkID, r.SetID, r.ParentJobID} {
		if v != "" && !validToken(v) {
			return fmt.Errorf("invalid scope identifier")
		}
	}
	if r.Lease < 0 || (r.SetID != "" && r.Lease < 1) || (r.SetID == "" && r.Lease != 0) {
		return &toolcontract.ToolInputError{Message: "set_id and a positive lease are required together; copy both from the current owning set"}
	}
	return nil
}

type directoryRefusal struct{ message string }

func (e *directoryRefusal) Error() string { return e.message }

func canonicalDir(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", &directoryRefusal{message: "noncanonical directory"}
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	if real != path {
		return "", &directoryRefusal{message: "directory alias"}
	}
	st, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !st.IsDir() {
		return "", &directoryRefusal{message: "not a directory"}
	}
	return real, nil
}
func validateScope(s Scope, r Request) error {
	if !validToken(s.EpicID) || !validToken(s.Generation) || s.OwnerID != r.OwnerID || s.WorkID != r.WorkID || s.SetID != r.SetID || s.Lease != r.Lease {
		return fmt.Errorf("authority scope mismatch")
	}
	if _, err := canonicalDir(s.Worktree); err != nil {
		return err
	}
	_, err := canonicalDir(s.OutputRoot)
	return err
}
func (s Service) check(ctx context.Context, db *ledger, j Job) error {
	if err := validateExistingPRMode(j); err != nil {
		return err
	}
	if s.Authority == nil {
		return ErrAuthority
	}
	for _, id := range []string{j.Scope.OwnerID, j.Scope.WorkID, j.Scope.EpicID} {
		if db.Blocks[id] != "" {
			return fmt.Errorf("authority admission closed")
		}
	}
	b := db.Scopes[scopeKey(j.Scope)]
	if b == nil || b.State != "open" || b.Scope.Authorization() != j.Scope.Authorization() {
		return fmt.Errorf("scope admission closed or stale")
	}
	return s.Authority.Check(ctx, j)
}
func (s Service) Submit(ctx context.Context, req Request) (Accepted, error) {
	var out Accepted
	if err := validateRequest(req); err != nil {
		return out, err
	}
	if s.Authority == nil {
		return out, ErrAuthority
	}
	err := s.transaction(ctx, true, func(db *ledger) error {
		scope, err := s.Authority.Resolve(ctx, req)
		if err != nil {
			return err
		}
		if err = validateScope(scope, req); err != nil {
			return err
		}
		out, err = s.submitLocked(ctx, db, req, scope, false)
		return err
	})
	if err == nil && s.testCheckpoint != nil {
		s.testCheckpoint("submit_committed")
	}
	return out, err
}
func (s Service) submitLocked(ctx context.Context, db *ledger, req Request, scope Scope, managed bool) (Accepted, error) {
	var out Accepted
	err := func() error {
		if err := s.recoverAdmission(ctx, db, scope); err != nil {
			return err
		}
		var err error
		if scope.CodexContract == 2 && req.ParentJobID != "" && !managed {
			return fmt.Errorf("contract2 root cannot claim nested parent")
		}
		key := requestKey(req)
		if id, ok := db.Keys[key]; ok {
			old := db.Jobs[id]
			if old == nil || !reflect.DeepEqual(old.Job.Request, req) {
				return ErrConflict
			}
			if err = s.check(ctx, db, old.Job); err != nil {
				return err
			}
			out = Accepted{1, old.Job.ID, 1, old.Rounds[1].Result.State}
			return nil
		}
		if req.ParentJobID != "" {
			parent, e := lookup(db, req.ParentJobID)
			if e != nil {
				return e
			}
			if parent.Job.Scope.Authorization() != scope.Authorization() || parent.Job.State != "running" {
				return fmt.Errorf("child requires executing parent with identical authority")
			}
		}
		b := db.Scopes[scopeKey(scope)]
		if b == nil {
			db.Scopes[scopeKey(scope)] = &scopeBarrier{Scope: scope.Authorization(), State: "open"}
		} else if b.Scope.Authorization() != scope.Authorization() || b.State != "open" {
			return fmt.Errorf("scope admission closed or changed")
		}
		var step *StepBasis
		if req.ParentJobID == "" {
			step, err = s.resolveStep(ctx, scope, req.Component)
			if err != nil {
				return err
			}
			if err = checkDispatch(db, scope, step, ""); err != nil {
				return err
			}
			if err = s.checkVerifierAdmissionLocked(ctx, db, scope, step, req.Component, req.ParentJobID); err != nil {
				return err
			}
			if step != nil {
				scope.StepSlot = stepSlot(scope, step.EntryRef, step.Component)
			}
		}
		ix, indexErr := store.ReadIndex(s.Brain)
		if indexErr != nil {
			return indexErr
		}
		entry, indexErr := ix.Lookup(scope.EpicID)
		if indexErr != nil {
			return indexErr
		}
		if entry.Kind != blueprint.MachineEpic || entry.Epic != scope.EpicID {
			return fmt.Errorf("selection has no published epic")
		}
		sel, err := executor.ReadSelection(s.Brain, scope.EpicID)
		if err != nil {
			return err
		}
		if scope.CodexContract == 2 && sel.Executor != "codex" {
			return fmt.Errorf("contract2 requires Codex pinned selection")
		}
		if req.Mode != "" && sel.Executor != "codex" {
			return fmt.Errorf("existing PR revision mode requires Codex")
		}
		routes := sel.Routes[req.Component]
		if len(routes) != 1 {
			return &toolcontract.ToolInputError{Message: "component has no single pinned helper route; choose an available helper component"}
		}
		if sel.SchemaVersion != 1 || !brokerSelection(sel) || sel.EpicID != scope.EpicID || sel.Profile.MaxActiveHelpers != 1 || routes[0].Provider != helperProvider(sel) || routes[0].Model == "" {
			return fmt.Errorf("unsupported or missing pinned helper route")
		}
		bprint, err := blueprint.Load(blueprint.Path(s.Brain))
		if err != nil {
			return err
		}
		c, ok := bprint.Components[req.Component]
		if !ok || c.RunsAs != blueprint.RunsAsHelper {
			return &toolcontract.ToolInputError{Message: "unknown helper output contract; choose a declared helper component"}
		}
		if len(c.Outputs) == 0 {
			return fmt.Errorf("unknown helper output contract")
		}
		var uuid [16]byte
		if _, err = rand.Read(uuid[:]); err != nil {
			return err
		}
		uuid[6] = (uuid[6] & 15) | 64
		uuid[8] = (uuid[8] & 63) | 128
		id := fmt.Sprintf("%x-%x-%x-%x-%x", uuid[:4], uuid[4:6], uuid[6:8], uuid[8:10], uuid[10:])
		j := Job{ID: id, Request: req, Scope: scope, Route: routes[0], Round: 1, State: "queued", Generation: 1}
		if err = s.check(ctx, db, j); err != nil {
			return err
		}
		if err = s.checkNewRound(ctx, j); err != nil {
			return err
		}
		artifactSet, err := s.artifactSet(ctx, scope, c.Outputs)
		if err != nil {
			return err
		}
		if artifactSet != "" {
			ix, err := store.ReadIndex(s.Brain)
			if err != nil {
				return err
			}
			if entry, ok := ix[artifactSet]; !ok || entry.Kind != blueprint.MachineSet || entry.Epic != scope.EpicID {
				return fmt.Errorf("artifact set outside authoritative epic")
			}
		}
		if err = reserve(db, j, c, req.OutputPath, 1, artifactSet); err != nil {
			return err
		}
		selection, _ := json.Marshal(sel)
		component, _ := json.Marshal(c)
		rec := &jobRecord{ArtifactSetID: artifactSet, Job: j, Selection: selection, Component: component, Rounds: map[int]*roundRecord{}, ContinueKeys: map[string]continuationRecord{}}
		rec.Rounds[1] = newRound(j, req.Prompt, req.OutputPath)
		if step != nil {
			copy := *step
			rec.InitialStep = &copy
		}
		bindStep(db, rec, rec.Rounds[1], step)
		db.Jobs[id] = rec
		db.Keys[key] = id
		if req.ParentJobID != "" {
			p := db.Jobs[req.ParentJobID]
			q := p.Rounds[p.Job.Round]
			q.Children = append(q.Children, id)
		}
		out = accepted(j)
		return nil
	}()
	return out, err
}
func newRound(j Job, prompt, output string) *roundRecord {
	if output != "" {
		prompt += "\n\nAuthoritative output path: " + output
	}
	round := &roundRecord{Prompt: prompt, Output: output, Phase: "prepared", Evidence: map[string]string{}, Result: RoundResult{SchemaVersion: 1, JobID: j.ID, Round: j.Round, State: j.State, Provider: j.Route.Provider, RequestedModel: j.Route.Model}}
	if j.Scope.CodexContract == 2 {
		round.JobGeneration = j.Generation
	}
	return round
}
func validateOutputPath(c blueprint.Component, path string) error {
	if len(c.Outputs) == 1 && c.Outputs[0].Path == blueprint.OutputReply {
		if path != "" {
			return &ReplyOutputError{}
		}
		return nil
	}
	if path == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return ErrOutputPath
	}
	return nil
}

func reserve(db *ledger, j Job, c blueprint.Component, path string, round int, artifactSet string) error {
	if path != "" {
		if err := checkPendingOutput(db, path, ""); err != nil {
			return err
		}
	}
	if err := validateOutputPath(c, path); err != nil {
		return err
	}
	if len(c.Outputs) == 1 && c.Outputs[0].Path == blueprint.OutputReply {
		return nil
	}
	if _, err := canonicalDir(j.Scope.OutputRoot); err != nil {
		return err
	}
	rel, err := filepath.Rel(j.Scope.OutputRoot, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return &toolcontract.ToolInputError{Message: "output escapes authority; choose the component output path under the authoritative output root"}
	}
	if _, err = canonicalDir(filepath.Dir(path)); err != nil {
		var refusal *directoryRefusal
		if errors.As(err, &refusal) || errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ELOOP) {
			return &toolcontract.ToolInputError{Message: "choose an existing canonical output directory without symlinks"}
		}
		return err
	}
	if artifactSet == "" {
		artifactSet = j.Scope.SetID
	}
	replacer := strings.NewReplacer("<work-id>", j.Scope.WorkID, "<set-id>", artifactSet, "<epic-id>", j.Scope.EpicID)
	match := false
	for _, o := range c.Outputs {
		expected := replacer.Replace(o.Path)
		if filepath.IsAbs(expected) {
			return fmt.Errorf("absolute blueprint output unsupported")
		}
		if blueprint.Unversioned(rel) == blueprint.Unversioned(expected) {
			match = true
		}
	}
	if !match {
		return &toolcontract.ToolInputError{Message: "output does not match component artifact contract; use the declared component path"}
	}
	if _, err = os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return &toolcontract.ToolInputError{Message: "existing unowned output; choose a fresh component output version"}
	}
	if _, ok := db.Reservations[path]; ok {
		return &toolcontract.ToolInputError{Message: "output already reserved"}
	}
	db.Reservations[path] = fmt.Sprintf("%s:%d", j.ID, round)
	return nil
}
func (s Service) Jobs() ([]Job, error) {
	out := []Job{}
	err := s.transaction(context.Background(), false, func(db *ledger) error {
		for _, r := range db.Jobs {
			out = append(out, r.Job)
		}
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, err
}
func (s Service) Job(id string) (Job, error) {
	var out Job
	if !validToken(id) {
		return out, &toolcontract.ToolInputError{Message: "invalid job ID"}
	}
	err := s.transaction(context.Background(), false, func(db *ledger) error {
		r, e := lookup(db, id)
		if e == nil {
			out = r.Job
		}
		return e
	})
	return out, err
}
func (s Service) Result(id string, round int) (RoundResult, error) {
	var out RoundResult
	if !validToken(id) || round < 1 {
		return out, &toolcontract.ToolInputError{Message: "invalid result ID or round"}
	}
	err := s.transaction(context.Background(), false, func(db *ledger) error {
		var err error
		out, err = s.resultLocked(db, id, round)
		return err
	})
	return out, err
}
func (s Service) resultLocked(db *ledger, id string, round int) (RoundResult, error) {
	var out RoundResult
	r, e := lookup(db, id)
	if e != nil {
		return out, e
	}
	q := r.Rounds[round]
	if q == nil {
		return out, fmt.Errorf("%w: round", ErrNotFound)
	}
	out = q.Result
	if r.Job.Route.Provider == "codex" {
		proof := &RecoveryEvidence{
			Stopped:            q.Stopped,
			DescendantsStopped: true,
			PublicationSettled: terminal(q.Result.State) && q.Result.State != "recovery_required" && q.Published && q.Delivered,
			StoredScope:        r.Job.Scope,
		}
		if current := db.Scopes[scopeKey(r.Job.Scope)]; current != nil {
			matches := current.Scope.Authorization() == r.Job.Scope.Authorization()
			proof.ScopeMatchesCurrent = &matches
		}
		proof.NoLaunch = !launched(q) && !q.Conflicted && len(q.Evidence) == 0
		if !proof.NoLaunch && round == r.Job.Round && q.Stopped && q.Result.State == "failed" && q.Result.ErrorCode == "codex_revision_input_failed" && q.Result.RevisionInputFailure != nil && revisionFailureNoTurn(r.Job, q) {
			if a, ok := s.Authority.(RevisionInputFailureAuthority); ok {
				proof.NoLaunch = a.ValidateRevisionInputFailureLocal(context.Background(), r.Job, *q.Result.RevisionInputFailure) == nil
			}
		}
		for _, id := range descendants(db, r.Job.ID) {
			child := db.Jobs[id]
			cq := child.Rounds[child.Job.Round]
			proof.DescendantsStopped = proof.DescendantsStopped && cq.Stopped
			proof.PublicationSettled = proof.PublicationSettled && settled(child) && cq.Published && cq.Delivered
		}
		if out.State == "unknown" || out.FailureSettlement != nil {
			out.NextAction = "wait"
			out.NextActionCode = out.ErrorCode
		}
		if nativeCancellationPending(r) {
			switch out.ErrorText {
			case "codex_failure_thread_unreadable", "codex_failure_output_unreadable", "codex_failure_process_unconfirmed", "codex_failure_unconfirmed", "inspection_unconfirmed":
				out.NextActionCode = out.ErrorText
			}
		}
		if out.State == "recovery_required" && s.validFailureSettlement(context.Background(), r.Job, q) {
			out.NextAction = "continue"
			out.NextActionCode = "helper_failure_settled_continue"
			for _, id := range q.Children {
				child := db.Jobs[id]
				if child == nil || !settled(child) || child.Job.State == "completed" && !checkpointed(child.Rounds[child.Job.Round]) {
					out.NextAction = "wait"
					out.NextActionCode = "helper_children_unsettled"
					break
				}
			}
		}
		if out.State == "cancelled" && proof.Stopped && proof.DescendantsStopped && proof.PublicationSettled && r.DispatchReleased && s.validFailureSettlement(context.Background(), r.Job, q) {
			out.NextAction = "submit_fresh"
			out.NextActionCode = "helper_cancel_settled_submit_fresh"
		}
		out.Recovery = proof
	}
	return out, nil
}
func setState(r *jobRecord, state, reason string) { setRoundState(r, r.Job.Round, state, reason) }
func setRoundState(r *jobRecord, round int, state, reason string) {
	if round == r.Job.Round {
		r.Job.State = state
		r.Job.HoldReason = reason
	}
	q := r.Rounds[round]
	if q.Result.State != state {
		if state == "unknown" {
			q.UnknownAt = time.Now().UTC()
			q.EscalationPublished = false
			q.EscalationDelivered = false
		}
		q.Published = false
		q.Delivered = false
		q.Result.ErrorCode = ""
		q.Result.ErrorText = ""
	}
	q.Result.State = state
	q.Result.Outcome = ""
	if terminal(state) || state == "unknown" {
		q.Result.Outcome = state
	}
	if reason != "" {
		q.Result.ErrorCode = reason
	}
}
func sameIDs(a, b []string) bool {
	a = append([]string(nil), a...)
	b = append([]string(nil), b...)
	sort.Strings(a)
	sort.Strings(b)
	return reflect.DeepEqual(a, b)
}
func uniqueIDs(ids []string) bool {
	seen := map[string]bool{}
	for _, id := range ids {
		if !validToken(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}
func (s Service) Yield(ctx context.Context, id string, children []string) error {
	if err := validateYieldChildren(children); err != nil {
		return err
	}
	return s.transaction(ctx, true, func(db *ledger) error {
		return s.yieldLocked(ctx, db, id, children)
	})
}

func validateYieldChildren(children []string) error {
	if !uniqueIDs(children) {
		return &toolcontract.ToolInputError{Message: "invalid/duplicate children"}
	}
	return nil
}

func (s Service) yieldLocked(ctx context.Context, db *ledger, id string, children []string) error {
	r, err := lookup(db, id)
	if err != nil {
		return err
	}
	if err = s.check(ctx, db, r.Job); err != nil {
		return err
	}
	q := r.Rounds[r.Job.Round]
	if !sameIDs(q.Children, children) || len(children) == 0 {
		return &toolcontract.ToolInputError{Message: "yield must name every submitted child"}
	}
	if r.Job.State != "running" && r.Job.State != "yielding" {
		return fmt.Errorf("yield requires active turn")
	}
	q.Yield = true
	setState(r, "yielding", "")
	return nil
}
func (s Service) Continue(ctx context.Context, id string, req ContinueRequest) (Accepted, error) {
	var out Accepted
	if err := validateContinuationRequest(req); err != nil {
		return out, err
	}
	err := s.transaction(ctx, true, func(db *ledger) error {
		var err error
		out, err = s.continueLocked(ctx, db, id, req)
		return err
	})
	return out, err
}

func validateContinuationRequest(req ContinueRequest) error {
	if req.SchemaVersion != 1 || !validToken(req.RequestKey) || req.ExpectedRound < 1 || strings.TrimSpace(req.Prompt) == "" || !uniqueIDs(req.AcknowledgedChildren) {
		return &toolcontract.ToolInputError{Message: "invalid continuation"}
	}
	return nil
}

func (s Service) continueLocked(ctx context.Context, db *ledger, id string, req ContinueRequest) (Accepted, error) {
	var out Accepted
	err := func() error {
		r, err := lookup(db, id)
		if err != nil {
			return err
		}
		if err = s.check(ctx, db, r.Job); err != nil {
			return err
		}
		hash := digest(req)
		if old, ok := r.ContinueKeys[req.RequestKey]; ok {
			if old.Hash != hash {
				return ErrConflict
			}
			out = old.Accepted
			out.State = r.Rounds[out.Round].Result.State
			return nil
		}
		var registerParent *jobRecord
		if parentID := r.Job.Request.ParentJobID; parentID != "" {
			parent := db.Jobs[parentID]
			if parent == nil || parent.Job.Scope.Authorization() != r.Job.Scope.Authorization() {
				return fmt.Errorf("parent scope mismatch")
			}
			if err = s.check(ctx, db, parent.Job); err != nil {
				return err
			}
			switch parent.Job.State {
			case "running":
				if r.Job.State != "completed" || parent.Rounds[parent.Job.Round].Yield {
					return &toolcontract.ToolInputError{Message: "executing parent can only continue its completed child before yield; inspect the child result and wait for confirmed completion"}
				}
				registerParent = parent
			case "waiting_children", "blocked":
				found := false
				for _, cid := range parent.Rounds[parent.Job.Round].Children {
					if cid == id {
						found = true
					}
				}
				if !found {
					return &toolcontract.ToolInputError{Message: "child belongs to an earlier parent round; use a child submitted in the current round"}
				}
			default:
				return fmt.Errorf("parent no longer waiting for child")
			}
		}
		if r.Job.Round != req.ExpectedRound {
			return &RoundMismatchError{CurrentRound: r.Job.Round}
		}
		q := r.Rounds[r.Job.Round]
		if !q.Stopped || !checkpointed(q) && !s.validFailureSettlement(ctx, r.Job, q) || q.Result.ConversationID != r.Job.ConversationID || q.Result.TurnID != r.Job.TurnID {
			return fmt.Errorf("continuation requires confirmed stopped matching conversation and turn checkpoint")
		}
		if r.Job.State != "completed" && r.Job.State != "failed" && r.Job.State != "interrupted" && r.Job.State != "recovery_required" && r.Job.State != "blocked" {
			return fmt.Errorf("continuation outstanding or writer unknown")
		}
		failed := []string{}
		for _, cid := range q.Children {
			child := db.Jobs[cid]
			if child == nil || !settled(child) {
				return fmt.Errorf("child not terminal and stopped")
			}
			if child.Job.State == "completed" && !checkpointed(child.Rounds[child.Job.Round]) {
				return fmt.Errorf("completed child checkpoint unconfirmed")
			}
			if child.Job.State != "completed" {
				failed = append(failed, cid)
			}
		}
		if !sameIDs(failed, req.AcknowledgedChildren) {
			return &toolcontract.ToolInputError{Message: "acknowledge all failed children exactly"}
		}
		var c blueprint.Component
		if err = strictDecode(r.Component, &c); err != nil {
			return err
		}
		if len(c.Outputs) == 1 && c.Outputs[0].Path == blueprint.OutputReply && req.OutputPath != "" {
			return &ReplyOutputError{}
		}
		if err = s.checkNewRound(ctx, r.Job); err != nil {
			return err
		}
		var step *StepBasis
		if r.Job.Request.ParentJobID == "" {
			step, err = s.resolveStep(ctx, r.Job.Scope, r.Job.Request.Component)
			if err != nil {
				return stepErrorForJob(err, r.Job)
			}
			if err = checkDispatch(db, r.Job.Scope, step, r.Job.ID); err != nil {
				return err
			}
			if err = s.checkVerifierAdmissionLocked(ctx, db, r.Job.Scope, step, r.Job.Request.Component, r.Job.Request.ParentJobID); err != nil {
				return err
			}
		}
		output := req.OutputPath
		if q.Result.OutputFile == "" {
			if output != "" && output != q.Output {
				return &toolcontract.ToolInputError{Message: "The previous round did not publish its output. Omit output_path or reuse the previous round's reserved output_path; this continuation was not admitted."}
			}
			output = q.Output
		} else {
			if err = reserve(db, r.Job, c, output, r.Job.Round+1, r.ArtifactSetID); err != nil {
				return err
			}
		}
		if registerParent != nil {
			barrier := registerParent.Rounds[registerParent.Job.Round]
			found := false
			for _, cid := range barrier.Children {
				if cid == id {
					found = true
				}
			}
			if !found {
				barrier.Children = append(barrier.Children, id)
			}
		}
		r.Job.Round++
		r.Job.Generation++
		r.Job.TurnID = ""
		r.Job.State = "queued"
		r.Job.HoldReason = ""
		r.Rounds[r.Job.Round] = newRound(r.Job, req.Prompt, output)
		bindStep(db, r, r.Rounds[r.Job.Round], step)
		out = accepted(r.Job)
		r.ContinueKeys[req.RequestKey] = continuationRecord{Hash: hash, Accepted: out}
		return nil
	}()
	return out, err
}

func (s Service) checkStart(ctx context.Context, j Job) error {
	if a, ok := s.Authority.(StartAuthority); ok {
		return a.CheckStart(ctx, j)
	}
	return nil
}

func (s Service) checkNewRound(ctx context.Context, j Job) error {
	if a, ok := s.Authority.(NewRoundAuthority); ok {
		return stepErrorForJob(a.CheckNewRound(ctx, j), j)
	}
	return nil
}
