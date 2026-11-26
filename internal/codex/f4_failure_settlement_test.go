package codex

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/kingpinXD/factory/internal/helper"
)

func TestF4FailureProofSurvivesRepeatedFenceAndSave(t *testing.T) {
	b, a, caller := f2FailureFixture(t)
	spec := helper.RunSpec{Job: a.Job, RunDir: b.directory(a.Job), OutputPath: a.Output}
	result, done, err := b.Inspect(t.Context(), spec, &f2Sink{})
	if err != nil || !done || result.FailureSettlement == nil {
		t.Fatalf("initial proof: %+v %t %v", result, done, err)
	}
	before, err := os.ReadFile(result.FailureSettlement.Path)
	if err != nil {
		t.Fatal(err)
	}
	digest := failureAttemptDigest(a)
	for range 3 {
		if err := b.Fence(t.Context(), a.Job); err != nil {
			t.Fatal(err)
		}
		current, err := b.read(a.Job)
		if err != nil || failureAttemptDigest(current) != digest {
			t.Fatalf("fence changed proof binding: %+v %v", current, err)
		}
		if err := b.save(current); err != nil {
			t.Fatal(err)
		}
		if err := b.ValidateFailureSettlementLocal(t.Context(), a.Job, *result.FailureSettlement); err != nil {
			t.Fatal(err)
		}
		repeated, done, err := b.Inspect(t.Context(), spec, &f2Sink{})
		if err != nil || !done || repeated.FailureSettlement == nil || *repeated.FailureSettlement != *result.FailureSettlement {
			t.Fatalf("retry lost original proof: %+v %t %v", repeated, done, err)
		}
	}
	after, err := os.ReadFile(result.FailureSettlement.Path)
	if err != nil || !bytes.Equal(before, after) || len(caller.methods) != 2 {
		t.Fatalf("retry replaced or reread proof: methods=%v %v", caller.methods, err)
	}
	// A changed attempt cannot produce a replacement finding over the old proof.
	a.Reply = "changed-after-settlement"
	if err := writeJSON(filepath.Join(b.directory(a.Job), "codex.json"), a); err != nil {
		t.Fatal(err)
	}
	if _, done, err := b.Inspect(t.Context(), spec, &f2Sink{}); done || err == nil {
		t.Fatal("changed attempt accepted stored proof")
	}
	after, err = os.ReadFile(result.FailureSettlement.Path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("changed attempt replaced original findings")
	}
}
