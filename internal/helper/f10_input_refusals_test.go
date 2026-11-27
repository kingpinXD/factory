package helper

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/toolcontract"
)

func TestF10BrokerOutputAndComponentRefusalsAreCorrectable(t *testing.T) {
	s, _, request := setupCodex(t)
	root := s.Authority.(*fakeAuthority).scope.OutputRoot
	existing := filepath.Join(root, "explore.v8.md")
	if err := os.WriteFile(existing, []byte("unowned"), 0600); err != nil {
		t.Fatal(err)
	}
	cases := []struct{ component, path, want string }{
		{"missing-component", "", "pinned helper route"},
		{"planner", "", "helper output contract"},
		{"explorer", filepath.Join(t.TempDir(), "explore.v1.md"), "output escapes authority"},
		{"explorer", filepath.Join(root, "wrong.v1.md"), "component artifact contract"},
		{"explorer", existing, "existing unowned output"},
		{"explorer", filepath.Join(root, "missing-parent", "explore.v1.md"), "existing canonical output directory"},
	}
	for n, tc := range cases {
		req := request
		req.RequestKey = fmt.Sprintf("refusal-%d", n)
		req.Component = tc.component
		req.OutputPath = tc.path
		_, err := s.Submit(t.Context(), req)
		var input *toolcontract.ToolInputError
		if !errors.As(err, &input) || !strings.Contains(input.Message, tc.want) {
			t.Errorf("component=%s path=%s: need corrective %q, got %T %v", tc.component, tc.path, tc.want, err, err)
		}
	}
	request.Component = "explorer"
	request.OutputPath = filepath.Join(root, "explore.v1.md")
	if _, err := s.Submit(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	request.RequestKey = "reserved-output"
	_, err := s.Submit(t.Context(), request)
	var input *toolcontract.ToolInputError
	if !errors.As(err, &input) || !strings.Contains(input.Message, "output already reserved") {
		t.Fatalf("reserved output refusal: %v", err)
	}
}

func TestF10NestedLifecyclePreconditionsAreCorrectable(t *testing.T) {
	s, _, request := setupCodex(t)
	root := mustSubmit(t, s, request)
	if err := s.transaction(t.Context(), true, func(db *ledger) error { setState(db.Jobs[root.JobID], "running", ""); return nil }); err != nil {
		t.Fatal(err)
	}
	child, err := s.SubmitManaged(t.Context(), root.JobID, 1, toolcontract.NestedSubmitInput{RequestKey: "child", Component: "reviewer", Prompt: "review"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Continue(t.Context(), child.JobID, ContinueRequest{SchemaVersion: 1, RequestKey: "premature", ExpectedRound: 1, Prompt: "continue"})
	var input *toolcontract.ToolInputError
	if !errors.As(err, &input) || !strings.Contains(input.Message, "completed child before yield") {
		t.Errorf("premature child continue: %v", err)
	}
	if err := s.Yield(t.Context(), root.JobID, []string{child.JobID}); err != nil {
		t.Fatal(err)
	}
	_, err = s.SubmitManaged(t.Context(), root.JobID, 1, toolcontract.NestedSubmitInput{RequestKey: "after-yield", Component: "reviewer", Prompt: "review"})
	if !errors.As(err, &input) || !strings.Contains(input.Message, "before yield") {
		t.Errorf("submit after yield: %v", err)
	}
	if err := s.transaction(t.Context(), true, func(db *ledger) error {
		parent := db.Jobs[root.JobID]
		setState(parent, "waiting_children", "")
		parent.Rounds[1].Children = nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err = s.Continue(t.Context(), child.JobID, ContinueRequest{SchemaVersion: 1, RequestKey: "old-child", ExpectedRound: 1, Prompt: "continue"})
	if !errors.As(err, &input) || !strings.Contains(input.Message, "earlier parent round") {
		t.Errorf("old child continue: %v", err)
	}
}

func TestF10OccupiedDispatchDoesNotAdmitAnotherJob(t *testing.T) {
	s, _, request, _ := setupStep(t)
	first, err := s.Submit(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil {
		t.Fatal(err)
	}
	request.RequestKey = "occupied-second-request"
	_, err = s.Submit(t.Context(), request)
	var occupied *DispatchOccupiedError
	if !errors.As(err, &occupied) || occupied.JobID != first.JobID {
		t.Fatalf("not a known occupied step: %v", err)
	}
	after, err := os.ReadFile(filepath.Join(s.root(), "ledger.json"))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("occupied request changed admission: %v", err)
	}
}
