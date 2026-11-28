package codex

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func acceptanceReplyTokens() map[string]string {
	return map[string]string{
		"round 1":            "FACTORY_CODEX_ACCEPTANCE_ROUND_1",
		"round 2":            "FACTORY_CODEX_ACCEPTANCE_ROUND_2",
		"contract 2 round 1": acceptanceContract2Reply(AcceptanceReadGrantRef{}, 1),
	}
}

func TestAcceptanceReplyAcceptsHarmlessFormatting(t *testing.T) {
	forms := map[string]func(string) string{
		"exact":                   func(w string) string { return w },
		"surrounding spaces":      func(w string) string { return "  " + w + " \t" },
		"trailing newline":        func(w string) string { return w + "\n" },
		"surrounding newlines":    func(w string) string { return "\n\n" + w + "\r\n" },
		"backticks":               func(w string) string { return "`" + w + "`" },
		"backticks and newline":   func(w string) string { return " `" + w + "`\n" },
		"code fence":              func(w string) string { return "```\n" + w + "\n```" },
		"code fence with info":    func(w string) string { return "```text\n" + w + "\n```\n" },
		"code fence no last line": func(w string) string { return "```\n" + w + "```" },
		"trailing period":         func(w string) string { return w + "." },
		"period and newline":      func(w string) string { return w + ".\n" },
	}
	for token, want := range acceptanceReplyTokens() {
		for form, format := range forms {
			t.Run(token+"/"+form, func(t *testing.T) {
				if !acceptanceReplyMatches(format(want), want) {
					t.Fatalf("%q rejected for %q", format(want), want)
				}
			})
		}
	}
}

func TestAcceptanceReplyRejectsOtherDifferences(t *testing.T) {
	want := "FACTORY_CODEX_ACCEPTANCE_ROUND_1"
	marked := acceptanceContract2Reply(AcceptanceReadGrantRef{}, 1)
	cases := map[string][2]string{
		"empty":                    {"", want},
		"other round token":        {"FACTORY_CODEX_ACCEPTANCE_ROUND_2", want},
		"other round in backticks": {"`FACTORY_CODEX_ACCEPTANCE_ROUND_2`", want},
		"round 1 for round 2":      {"FACTORY_CODEX_ACCEPTANCE_ROUND_1.", "FACTORY_CODEX_ACCEPTANCE_ROUND_2"},
		"longer round number":      {"FACTORY_CODEX_ACCEPTANCE_ROUND_12", want},
		"extra word after":         {want + " done", want},
		"extra word before":        {"Done: " + want, want},
		"token twice":              {want + "\n" + want, want},
		"lowercase":                {strings.ToLower(want), want},
		"two periods":              {want + "..", want},
		"exclamation":              {want + "!", want},
		"leading period":           {"." + want, want},
		"double backticks":         {"``" + want + "``", want},
		"unclosed backtick":        {"`" + want, want},
		"backticks then period":    {"`" + want + "`.", want},
		"spaces inside backticks":  {"` " + want + " `", want},
		"one-line fence":           {"```" + want + "```", want},
		"unclosed fence":           {"```\n" + want, want},
		"word instead of fence":    {"Reply\n" + want + "\n```", want},
		"fence with extra line":    {"```\n" + want + "\nextra\n```", want},
		"fence with period inside": {"```\n" + want + ".\n```", want},
		"fence info other token":   {"```FACTORY_CODEX_ACCEPTANCE_ROUND_2\n" + want + "\n```", want},
		"zero-width space":         {want + "​", want},
		"marker missing":           {"FACTORY_CODEX_ACCEPTANCE_ROUND_1", marked},
		"marker for round 2":       {"FACTORY_CODEX_ACCEPTANCE_ROUND_2" + marked[len(want):], marked},
		"marker changed":           {marked[:len(marked)-1] + "0", marked},
		"marker double space":      {want + "  " + marked[len(want)+1:], marked},
		"marker without token":     {strings.TrimSpace(marked[len(want):]), marked},
	}
	if strings.HasSuffix(marked, "0") {
		cases["marker changed"] = [2]string{marked[:len(marked)-1] + "1", marked}
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if acceptanceReplyMatches(c[0], c[1]) {
				t.Fatalf("%q accepted for %q", c[0], c[1])
			}
		})
	}
}

func TestAcceptanceReplyMismatchIsDiagnosable(t *testing.T) {
	want := "FACTORY_CODEX_ACCEPTANCE_ROUND_2"
	if err := checkAcceptanceReply(2, "`"+want+"`\n", want); err != nil {
		t.Fatal("harmless formatting rejected:", err)
	}
	err := checkAcceptanceReply(2, "Sure!\n"+want+"\x1b[0m", want)
	if err == nil {
		t.Fatal("different reply accepted")
	}
	for _, part := range []string{"round 2 returned a different reply", "42 bytes", "matches after trimming whitespace: false", "contains expected: true", `"Sure!\n` + want + `\x1b[0m"`} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("diagnostic %q lacks %q", err, part)
		}
	}
	long := strings.Repeat("\x00", 5000)
	err = checkAcceptanceReply(1, long, "FACTORY_CODEX_ACCEPTANCE_ROUND_1")
	if err == nil || len(err.Error()) > 600 || !strings.Contains(err.Error(), "5000 bytes") || !strings.Contains(err.Error(), "first 80 characters") || !strings.Contains(err.Error(), `\x00`) {
		t.Fatalf("unbounded or unescaped diagnostic (%d bytes): %v", len(err.Error()), err)
	}
}

func TestContract2RoundsArtifactAcceptsOnlyHarmlessReplyFormatting(t *testing.T) {
	r := contract2AcceptanceReceipt{Rounds: []PersistedTurn{{ConversationID: "conversation-1"}, {ConversationID: "conversation-1"}}}
	r.Rounds[0].Reply = "`" + acceptanceContract2Reply(r.Grant, 1) + "`\n"
	r.Rounds[1].Reply = "FACTORY_CODEX_ACCEPTANCE_ROUND_2.\n"
	data, _ := json.Marshal(r.Rounds)
	if err := validateContract2Artifact(r, "rounds.json", data); err != nil {
		t.Fatal("formatted round replies rejected:", err)
	}
	r.Rounds[0].Reply, r.Rounds[1].Reply = r.Rounds[1].Reply, r.Rounds[0].Reply
	data, _ = json.Marshal(r.Rounds)
	if err := validateContract2Artifact(r, "rounds.json", data); err == nil {
		t.Fatal("swapped round replies accepted")
	}
}

func TestContract2LocalReadAcceptsOnlyHarmlessReplyFormatting(t *testing.T) {
	brain, _, receipt := contract2ReceiptFixture(t)
	data, err := os.ReadFile(filepath.Join(receipt.Directory, "local-control-read.json"))
	if err != nil {
		t.Fatal(err)
	}
	receipt.Rounds[0].Reply = "```\n" + acceptanceContract2Reply(receipt.Grant, 1) + "\n```\n"
	if err := validateAcceptanceLocalRead(t.Context(), brain, receipt, data); err != nil {
		t.Fatal("fenced round-one reply rejected:", err)
	}
	receipt.Rounds[0].Reply = "FACTORY_CODEX_ACCEPTANCE_ROUND_1"
	if err := validateAcceptanceLocalRead(t.Context(), brain, receipt, data); err == nil {
		t.Fatal("round-one reply without the inbox marker accepted")
	}
}
