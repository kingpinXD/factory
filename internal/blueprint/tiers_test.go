package blueprint

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadTiers(t *testing.T) {
	brain := testBrain(t, testAgents)
	got, err := ReadTiers(brain)
	if err != nil {
		t.Fatal(err)
	}
	want := Tiers{
		"ultra low": {"Claude": "haiku", "Cursor": "", "Codex": "", "DeepSeek": ""},
		"low":       {"Claude": "sonnet", "Cursor": "composer-2.5-fast", "Codex": "", "DeepSeek": ""},
		"medium":    {"Claude": "opus", "Cursor": "cursor-grok-4.6-high", "Codex": "", "DeepSeek": ""},
		"high":      {"Claude": "", "Cursor": "", "Codex": "", "DeepSeek": ""},
	}
	if !maps.EqualFunc(got, want, maps.Equal) {
		t.Fatalf("tiers = %v\nwant %v", got, want)
	}
}

func TestReadTiersErrors(t *testing.T) {
	cases := map[string]struct {
		agents string
		want   string
	}{
		"no section": {"# Brain\n\n## Other\n| Tier | Claude |\n| --- | --- |\n| low | sonnet |\n", `no "## Model tiers" section`},
		"no table":   {"## Model tiers\n\nText only.\n\n## Next\n| Tier | Claude |\n", `no table under "## Model tiers"`},
		"no Claude":  {"## Model tiers\n\n| Tier | Cursor |\n| --- | --- |\n| low | composer |\n", `model tiers table header is ["Tier" "Cursor"], want Tier and a Claude column`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			brain := testBrain(t, c.agents)
			_, err := ReadTiers(brain)
			if err == nil || !strings.HasSuffix(err.Error(), c.want) {
				t.Fatalf("err = %v, want it to end with %q", err, c.want)
			}
		})
	}
}

// modelTiersMD has the shape of <brain>/scripts/harness/model-tiers.md: a
// "# Model tiers" heading, then prose and bold lines before the table.
const modelTiersMD = "# Model tiers\n\nPersonas pin a **tier**, not a model name. Edit a cell,\nthen regenerate the stubs.\n\n" +
	"**Regenerate after editing a persona skill's `description` too.** The registrations\ncan drift.\n\n" +
	"**Medium** — implementor, reviewer-code, reviewer-red-team.\n**Low** — reviewer-arch-test, reviewer-issue-completeness.\n\n" +
	"| Tier | Claude | Cursor | Codex | DeepSeek |\n| --- | --- | --- | --- | --- |\n" +
	"| ultra low | haiku | | | |\n| low | sonnet | composer-2.5-fast | gpt-6.1-sol | |\n" +
	"| medium | opus | cursor-grok-4.6-high | gpt-6.1-sol | |\n| high | | | | |\n\n" +
	"Cursor is tiered on its native pool.\n"

// agentsWithoutTable is an AGENTS.md whose Model tiers section points at
// the model tiers file instead of holding the table.
const agentsWithoutTable = "# Brain\n\n## Model tiers\n\nThe table is in `scripts/harness/model-tiers.md`.\n\n## The workflow\n"

func TestReadTiersFromTheModelTiersFile(t *testing.T) {
	brain := testBrain(t, agentsWithoutTable)
	put(t, filepath.Join(brain, "scripts", "harness", "model-tiers.md"), modelTiersMD)
	got, err := ReadTiers(brain)
	if err != nil {
		t.Fatal(err)
	}
	want := Tiers{
		"ultra low": {"Claude": "haiku", "Cursor": "", "Codex": "", "DeepSeek": ""},
		"low":       {"Claude": "sonnet", "Cursor": "composer-2.5-fast", "Codex": "gpt-6.1-sol", "DeepSeek": ""},
		"medium":    {"Claude": "opus", "Cursor": "cursor-grok-4.6-high", "Codex": "gpt-6.1-sol", "DeepSeek": ""},
		"high":      {"Claude": "", "Cursor": "", "Codex": "", "DeepSeek": ""},
	}
	if !maps.EqualFunc(got, want, maps.Equal) {
		t.Fatalf("tiers = %v\nwant %v", got, want)
	}
}

// The model tiers file wins once it exists: a broken one is an error that
// names it, never a silent fall back to an older table in AGENTS.md.
func TestReadTiersModelTiersFileErrors(t *testing.T) {
	cases := map[string]struct {
		file string
		want string
	}{
		"no section": {"# Models\n\n| Tier | Claude |\n| --- | --- |\n| low | sonnet |\n", `no "# Model tiers" section`},
		"no table":   {"# Model tiers\n\n**Medium** — implementor.\n\nText only.\n", `no table under "# Model tiers"`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			brain := testBrain(t, testAgents)
			path := filepath.Join(brain, "scripts", "harness", "model-tiers.md")
			put(t, path, c.file)
			_, err := ReadTiers(brain)
			if want := path + ": " + c.want; err == nil || err.Error() != want {
				t.Fatalf("err = %v, want %q", err, want)
			}
		})
	}
}

// TestReadTiersRealBrain reads the real model tiers table when FACTORY_BRAIN names a
// brain; CI has none, so it skips there.
func TestReadTiersRealBrain(t *testing.T) {
	brain := os.Getenv("FACTORY_BRAIN")
	if brain == "" {
		t.Skip("FACTORY_BRAIN not set")
	}
	tiers, err := ReadTiers(brain)
	if err != nil {
		t.Fatal(err)
	}
	for _, tier := range []string{"ultra low", "low", "medium", "high"} {
		row, ok := tiers[tier]
		if !ok {
			t.Errorf("%s: no %q row", brain, tier)
			continue
		}
		t.Logf("%-9s Claude=%q", tier, row[ProductClaude])
	}
}

func TestModelForProduct(t *testing.T) {
	tiers := Tiers{"medium": {"Claude": "opus", "Zed": "openai-subscribed/gpt-6.1-sol"}}
	got, err := tiers.ModelFor("Zed", "medium", nil)
	if err != nil || got != "openai-subscribed/gpt-6.1-sol" {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := tiers.ModelFor("Zed", "medium", []string{"gpt-6.1"}); err == nil {
		t.Fatal("accepted denied model")
	}
	if _, err := tiers.ModelFor("Missing", "medium", nil); err == nil {
		t.Fatal("accepted empty product")
	}
	if got, err := tiers.Model("medium", nil); err != nil || got != "opus" {
		t.Fatalf("legacy %q %v", got, err)
	}
}
