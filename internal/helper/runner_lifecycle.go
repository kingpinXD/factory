package helper

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

func runnerBinaryChanged(binary string, started os.FileInfo) bool {
	if started == nil {
		return false
	}
	current, err := os.Stat(binary)
	return err != nil || !os.SameFile(started, current) || started.Size() != current.Size() || !started.ModTime().Equal(current.ModTime())
}

type recordedRunnerError struct{ err error }

func (e *recordedRunnerError) Error() string { return e.err.Error() }
func (e *recordedRunnerError) Unwrap() error { return e.err }

// RecordRunnerError replaces one bounded diagnostic without retaining provider
// errors, prompts, paths or environment values. Callers must own helper-runner.
func RecordRunnerError(brain, jobID, phase, code string) error {
	switch phase {
	case "startup", "recovery", "fence", "inspect", "finish", "loop", "execute", "flush", "parents", "candidates", "admission":
	default:
		phase = "loop"
	}
	switch code {
	case "runner_failed", "runner_startup_failed", "recovery_failed", "recovery_fence_unconfirmed", "recovery_inspect_unconfirmed", "recovery_settlement_unconfirmed":
	default:
		code = "runner_failed"
	}
	if len(jobID) > 64 || !validToken(jobID) {
		jobID = ""
	}
	record := struct {
		Time  time.Time `json:"time"`
		JobID string    `json:"job_id"`
		Phase string    `json:"phase"`
		Code  string    `json:"code"`
	}{time.Now().UTC(), jobID, phase, code}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return durableWrite(filepath.Join((Service{Brain: brain}).root(), "runner-error.json"), data, durableOps{})
}

func recordRunnerFailure(d RunnerDeps, jobID, phase, code string, err error) error {
	var recorded *recordedRunnerError
	if errors.As(err, &recorded) {
		return err
	}
	if writeErr := RecordRunnerError(d.Service.Brain, jobID, phase, code); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	return &recordedRunnerError{err}
}
