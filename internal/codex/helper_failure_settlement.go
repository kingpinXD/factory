package codex

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"time"

	"github.com/kingpinXD/factory/internal/helper"
)

type helperFailureOutput struct {
	Path   string `json:"path"`
	State  string `json:"state"`
	SHA256 string `json:"sha256,omitempty"`
}

type helperFailureSettlement struct {
	Schema           int                 `json:"schema"`
	AttemptSHA256    string              `json:"attempt_sha256"`
	ThreadID         string              `json:"thread_id"`
	TurnID           string              `json:"turn_id"`
	Status           string              `json:"status"`
	ConfiguredModel  string              `json:"configured_model"`
	ConfiguredEffort string              `json:"configured_effort"`
	Provider         string              `json:"provider"`
	Output           helperFailureOutput `json:"output"`
	ObservedAt       time.Time           `json:"observed_at"`
}

func (b *Backend) helperObserver(ctx context.Context, a helperAttempt) (Caller, func(), error) {
	if b.HelperObserver != nil {
		return b.HelperObserver(ctx, a.Job)
	}
	p, err := openServerForContract(ctx, a.Selection, b.directory(a.Job), b.Brain, "helper-inspector", a.Job.Scope.CodexContract, false)
	if err != nil {
		return nil, nil, err
	}
	return p, func() { _ = p.Close() }, nil
}

func helperFailureStopped(a helperAttempt) error {
	if a.Job.Scope.CodexContract != 2 || !a.Closed || !a.Fenced || !validHelperHostFailure(a.Failure) || !a.TurnIntent || a.ThreadID == "" || a.TurnID == "" || a.Rerouted || a.PrelaunchError != "" || a.Process.PID <= 1 || a.Process.Group <= 1 || a.Process.Birth == "" {
		return ErrObservationUnknown
	}
	alive, err := a.Process.Alive()
	if err != nil || alive || syscall.Kill(-a.Process.Group, 0) != syscall.ESRCH {
		return ErrObservationUnknown
	}
	return nil
}

func validHelperHostFailure(f *hostFailure) bool {
	if f == nil {
		return false
	}
	switch f.Kind {
	case "operation_failed", "cancelled", "deadline", "observation_unknown", "closed", "provider_error", "system_error":
	default:
		return false
	}
	switch f.Stage {
	case "capabilities", "containment_prepare", "proxy_start", "server_start", "process_ownership", "environment_add", "helper_instructions", "thread_open", "quota_admission", "turn_intent", "turn_start", "event_wait", "event_handle", "tool_factory_helper", "tool_managed_files", "tool_managed_terminal", "writer_fence", "persisted_turn_read":
		return true
	}
	return false
}

func failureAttemptDigest(a helperAttempt) string {
	data, _ := json.Marshal(a)
	return hash(data)
}

func (b *Backend) failureSettlementPath(job helper.Job) string {
	return filepath.Join(b.directory(job), "failure-settlement.json")
}

func failureHold(code string, err error) (helper.RunResult, bool, error) {
	return helper.RunResult{ErrorCode: code, ErrorText: code}, false, errors.Join(ErrObservationUnknown, err)
}

func (b *Backend) inspectHelperFailure(ctx context.Context, spec helper.RunSpec, a helperAttempt) (helper.RunResult, bool, error) {
	stored, err := b.readFailureAttempt(spec.Job)
	if err != nil || !reflect.DeepEqual(stored, a) {
		return failureHold("codex_failure_unconfirmed", err)
	}
	if err := helperFailureStopped(a); err != nil {
		return failureHold("codex_failure_process_unconfirmed", err)
	}
	if a.Job.Request != spec.Job.Request || a.Output != spec.OutputPath {
		return failureHold("codex_failure_output_unreadable", ErrObservationUnknown)
	}
	name := b.failureSettlementPath(a.Job)
	if data, err := readProgramArtifactFile(name); err == nil {
		ref := helper.FailureSettlementRef{Path: name, SHA256: hash(data)}
		if err := b.ValidateFailureSettlementLocal(ctx, spec.Job, ref); err != nil {
			return failureHold("codex_failure_unconfirmed", err)
		}
		return helperFailureResult(a, ref), true, nil
	} else if !os.IsNotExist(err) {
		return failureHold("codex_failure_unconfirmed", err)
	}
	observer, closeObserver, err := b.helperObserver(ctx, a)
	if err != nil || observer == nil {
		return failureHold("codex_failure_thread_unreadable", err)
	}
	if closeObserver != nil {
		defer closeObserver()
	}
	turn, err := readHelperFailureTurn(ctx, observer, a)
	if err != nil {
		return failureHold("codex_failure_thread_unreadable", err)
	}
	output, err := observeHelperFailureOutput(a)
	if err != nil {
		return failureHold("codex_failure_output_unreadable", err)
	}
	proof := helperFailureSettlement{Schema: 1, AttemptSHA256: failureAttemptDigest(a), ThreadID: a.ThreadID, TurnID: a.TurnID, Status: turn.Status, ConfiguredModel: a.Job.Route.Model, ConfiguredEffort: a.Job.Route.Effort, Provider: "openai", Output: output, ObservedAt: time.Now().UTC()}
	unlock, err := b.lockAttempt(a.Job)
	if err != nil {
		return failureHold("codex_failure_unconfirmed", err)
	}
	defer unlock()
	current, err := b.read(a.Job)
	if err != nil || failureAttemptDigest(current) != proof.AttemptSHA256 || helperFailureStopped(current) != nil {
		return failureHold("codex_failure_unconfirmed", err)
	}
	// A retry may validate an existing record, but cannot replace its findings.
	if _, err := os.Lstat(name); !os.IsNotExist(err) {
		return failureHold("codex_failure_unconfirmed", err)
	}
	if err := writeJSON(name, proof); err != nil {
		return failureHold("codex_failure_unconfirmed", err)
	}
	data, err := readProgramArtifactFile(name)
	if err != nil {
		return failureHold("codex_failure_unconfirmed", err)
	}
	ref := helper.FailureSettlementRef{Path: name, SHA256: hash(data)}
	if err := b.ValidateFailureSettlementLocal(ctx, spec.Job, ref); err != nil {
		return failureHold("codex_failure_unconfirmed", err)
	}
	return helperFailureResult(a, ref), true, nil
}

func helperFailureResult(a helperAttempt, ref helper.FailureSettlementRef) helper.RunResult {
	return helper.RunResult{Outcome: "recovery_required", ErrorCode: "codex_helper_recovery_required", ErrorText: "Recorded host failure is settled; continue explicitly or cancel before submitting a fresh helper.", ConversationID: a.ThreadID, TurnID: a.TurnID, FailureSettlement: &ref}
}

func (b *Backend) ValidateFailureSettlementLocal(ctx context.Context, job helper.Job, ref helper.FailureSettlementRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a, err := b.readFailureAttempt(job)
	if err != nil || a.Job.Request != job.Request || helperFailureStopped(a) != nil || ref.Path != b.failureSettlementPath(job) || ref.SHA256 == "" {
		return ErrObservationUnknown
	}
	if job.ConversationID != "" && job.ConversationID != a.ThreadID || job.TurnID != "" && job.TurnID != a.TurnID {
		return ErrObservationUnknown
	}
	data, err := readProgramArtifactFile(ref.Path)
	if err != nil || hash(data) != ref.SHA256 {
		return ErrObservationUnknown
	}
	var proof helperFailureSettlement
	if json.Unmarshal(data, &proof) != nil || proof.Schema != 1 || proof.AttemptSHA256 != failureAttemptDigest(a) || proof.ThreadID != a.ThreadID || proof.TurnID != a.TurnID || proof.ConfiguredModel != a.Job.Route.Model || proof.ConfiguredEffort != a.Job.Route.Effort || proof.Provider != "openai" || proof.ObservedAt.IsZero() || !recognizedHelperFailureStatus(proof.Status) {
		return ErrObservationUnknown
	}
	output, err := observeHelperFailureOutput(a)
	if err != nil || output != proof.Output {
		return ErrObservationUnknown
	}
	return nil
}

func (b *Backend) readFailureAttempt(job helper.Job) (helperAttempt, error) {
	a, err := b.read(job)
	if err != nil {
		return a, err
	}
	data, err := readProgramArtifactFile(filepath.Join(b.directory(job), "codex.json"))
	var checked helperAttempt
	if err != nil || json.Unmarshal(data, &checked) != nil || !reflect.DeepEqual(a, checked) {
		return a, ErrObservationUnknown
	}
	return a, nil
}

// A fenced failed host can leave its provider turn recorded as inProgress.
// That status remains evidence of the failed attempt, never completion evidence.
func recognizedHelperFailureStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "interrupted" || status == "inProgress"
}

func readHelperFailureTurn(ctx context.Context, observer Caller, a helperAttempt) (Turn, error) {
	turn, err := readConfiguredTurn(ctx, observer, a.ThreadID, a.TurnID, a.Job.Route.Model, a.Job.Route.Effort)
	if err != nil {
		return Turn{}, err
	}
	if !recognizedHelperFailureStatus(turn.Status) {
		return Turn{}, ErrObservationUnknown
	}
	return turn, nil
}

func observeHelperFailureOutput(a helperAttempt) (helperFailureOutput, error) {
	out := helperFailureOutput{Path: a.Output}
	if a.Output == "" {
		out.State = "none"
		return out, nil
	}
	if !filepath.IsAbs(a.Output) || filepath.Clean(a.Output) != a.Output || !filepath.IsAbs(a.Job.Scope.OutputRoot) {
		return out, ErrObservationUnknown
	}
	rel, err := filepath.Rel(a.Job.Scope.OutputRoot, a.Output)
	if err != nil || rel == "." || rel == ".." || len(rel) > 3 && rel[:3] == "../" {
		return out, ErrObservationUnknown
	}
	parent := filepath.Dir(a.Output)
	real, err := filepath.EvalSymlinks(parent)
	if err != nil || real != parent {
		return out, ErrObservationUnknown
	}
	// ReadDir proves that the parent exists and can be read before ENOENT is absence.
	if _, err := os.ReadDir(parent); err != nil {
		return out, err
	}
	st, err := os.Lstat(a.Output)
	if os.IsNotExist(err) {
		out.State = "absent"
		return out, nil
	}
	if err != nil {
		return out, err
	}
	stat, ok := st.Sys().(*syscall.Stat_t)
	if !ok || stat.Nlink != 1 || !st.Mode().IsRegular() || st.Size() > maxFrame {
		return out, ErrObservationUnknown
	}
	f, err := os.OpenFile(a.Output, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return out, err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(st, actual) {
		return out, ErrObservationUnknown
	}
	// Any reader, such as a malware scanner, moves the access time; nothing else may change.
	if opened, ok := actual.Sys().(*syscall.Stat_t); !ok || withoutAccessTime(*opened) != withoutAccessTime(*stat) {
		return out, ErrObservationUnknown
	}
	data, err := io.ReadAll(io.LimitReader(f, maxFrame+1))
	if err != nil || len(data) > maxFrame {
		return out, ErrObservationUnknown
	}
	out.State, out.SHA256 = "present", hash(data)
	return out, nil
}

func (b *Backend) helperRoundResumable(ctx context.Context, a helperAttempt) bool {
	if a.Proof != nil {
		return true
	}
	name := b.failureSettlementPath(a.Job)
	data, err := readProgramArtifactFile(name)
	if err != nil {
		return false
	}
	return b.ValidateFailureSettlementLocal(ctx, a.Job, helper.FailureSettlementRef{Path: name, SHA256: hash(data)}) == nil
}
