package codex

import (
	"errors"
	"fmt"
	"testing"

	"github.com/kingpinXD/factory/internal/helper"
)

func TestF11AdmissionDiagnosticCodes(t *testing.T) {
	for _, cause := range []error{&helper.ManagedLifecycleBusyError{JobID: "helper1", Round: 11}, &helper.InactiveStepError{WorkID: "work1", WorkState: "rechecking"}} {
		if code := ControlFailureCode(fmt.Errorf("private-wrapper: %w", cause)); code != "invalid_input" {
			t.Fatalf("admission refusal still opaque: %T %s", cause, code)
		}
	}
	if code := ControlFailureCode(errors.New("private-storage")); code != "control_failed" {
		t.Fatalf("storage error reclassified: %s", code)
	}
}
