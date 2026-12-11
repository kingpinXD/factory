package blueprint

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ProductClaude is the "Model tiers" column the factory reads its models from.
const ProductClaude = "Claude"

// Tiers maps a tier to its model per product: tiers["medium"]["Claude"] = "opus".
// A blank cell is an empty string: that product has no model for the tier.
type Tiers map[string]map[string]string

// ReadTiers parses the table under "# Model tiers" in
// <brain>/scripts/harness/model-tiers.md. An older brain without that file
// keeps the table under "## Model tiers" in <brain>/AGENTS.md.
func ReadTiers(brain string) (Tiers, error) {
	path, heading := filepath.Join(brain, "scripts", "harness", "model-tiers.md"), "# Model tiers"
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		path, heading = filepath.Join(brain, "AGENTS.md"), "## Model tiers"
		data, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	tiers, err := parseTiers(data, heading)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return tiers, nil
}

// parseTiers reads the first table of the section that heading starts. The
// section ends at the next heading of the same or a higher level.
func parseTiers(data []byte, heading string) (Tiers, error) {
	var header []string
	tiers := Tiers{}
	inSection := false
	level := headingLevel(heading)
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if l := headingLevel(line); l > 0 && l <= level {
			if inSection {
				break
			}
			inSection = line == heading
			continue
		}
		if !inSection {
			continue
		}
		if !strings.HasPrefix(line, "|") {
			if header != nil {
				break
			}
			continue
		}
		cells := tableCells(line)
		switch {
		case header == nil:
			header = cells
		case strings.Trim(strings.Join(cells, ""), "-: ") == "":
			// the separator row
		default:
			row := map[string]string{}
			for i, product := range header[1:] {
				if i+1 < len(cells) {
					row[product] = cells[i+1]
				}
			}
			tiers[cells[0]] = row
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if !inSection {
		return nil, fmt.Errorf("no %q section", heading)
	}
	if header == nil || len(tiers) == 0 {
		return nil, fmt.Errorf("no table under %q", heading)
	}
	if header[0] != "Tier" || !slices.Contains(header[1:], ProductClaude) {
		return nil, fmt.Errorf("model tiers table header is %q, want Tier and a %s column", header, ProductClaude)
	}
	return tiers, nil
}

// Model returns tier's Claude model. It refuses an empty tier, a tier the
// table lacks, a tier with no Claude model and a denied model.
func (t Tiers) Model(tier string, deny []string) (string, error) {
	if tier == "" {
		return "", errors.New("the tier is empty")
	}
	row, ok := t[tier]
	if !ok {
		return "", fmt.Errorf("tier %q is not in the Model tiers table", tier)
	}
	model := row[ProductClaude]
	if model == "" {
		return "", fmt.Errorf("tier %q has no Claude model in the Model tiers table", tier)
	}
	if denied, ok := DeniedModel(model, deny); ok {
		return "", fmt.Errorf("tier %q resolves to %q, which is denied (%s)", tier, model, denied)
	}
	return model, nil
}

// headingLevel is the number of #s that start a Markdown heading, or 0.
func headingLevel(line string) int {
	n := len(line) - len(strings.TrimLeft(line, "#"))
	if n == 0 || !strings.HasPrefix(line[n:], " ") {
		return 0
	}
	return n
}

func tableCells(line string) []string {
	parts := strings.Split(strings.Trim(line, "|"), "|")
	for i, p := range parts {
		parts[i] = strings.TrimSpace(p)
	}
	return parts
}

// ModelFor resolves an explicit product without falling back to another column.
func (t Tiers) ModelFor(product, tier string, deny []string) (string, error) {
	if product == ProductClaude {
		return t.Model(tier, deny)
	}
	if product == "" {
		return "", errors.New("the product is empty")
	}
	if tier == "" {
		return "", errors.New("the tier is empty")
	}
	row, ok := t[tier]
	if !ok {
		return "", fmt.Errorf("tier %q is not in the Model tiers table", tier)
	}
	model := row[product]
	if strings.TrimSpace(model) == "" {
		return "", fmt.Errorf("tier %q has no %s model in the Model tiers table", tier, product)
	}
	if denied, ok := DeniedModel(model, deny); ok {
		return "", fmt.Errorf("tier %q resolves to %q, which is denied (%s)", tier, model, denied)
	}
	return model, nil
}
