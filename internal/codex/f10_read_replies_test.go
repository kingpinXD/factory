package codex

import (
	"encoding/json"
	"testing"
)

func TestF10ProgrammeReadRefusalsHaveFixedCorrectableReasons(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result ProgramReadResult
		code   string
	}{
		{"provider_failure", ProgramReadResult{Failure: "read_unavailable"}, "read_unavailable"},
		{"null_evidence", ProgramReadResult{ReadJSON: json.RawMessage(`null`)}, "read_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := controlReadPublicReply(tc.result)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("reply=%s", data)
			if _, err := DecodeToolReply(data); err != nil {
				t.Fatalf("reply aborts helper turn: %v", err)
			}
			var failure ToolFailure
			if json.Unmarshal(data, &failure) != nil || failure.ToolError == "" || failure.Code != tc.code {
				t.Fatalf("missing fixed reason: %s", data)
			}
		})
	}
	data, err := controlReadNoActionReply()
	var failure ToolFailure
	if err != nil || json.Unmarshal(data, &failure) != nil || failure.ToolError == "" || failure.Code != "read_not_executed" {
		t.Fatalf("missing no-action reason: %s %v", data, err)
	}
}

func TestF10LegacyProgrammeRepliesKeepOriginalBytes(t *testing.T) {
	data, err := controlReadPublicReplyVersion(ProgramReadResult{Failure: "read_unavailable"}, 0)
	if err != nil || string(data) != `{"tool_error":"GitHub evidence is unavailable because the programme-owned read failed."}` {
		t.Fatalf("legacy failure changed: %s %v", data, err)
	}
	data, err = controlReadPublicReplyVersion(ProgramReadResult{ReadJSON: json.RawMessage(`null`)}, 0)
	if err != nil || string(data) != "null" {
		t.Fatalf("legacy null changed: %s %v", data, err)
	}
	data, err = controlReadNoActionReplyVersion(0)
	if err != nil || string(data) != `{"tool_error":"GitHub evidence is unavailable because the programme-owned read did not execute."}` {
		t.Fatalf("legacy no-action changed: %s %v", data, err)
	}
}
