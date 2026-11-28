package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/kingpinXD/factory/internal/store"
)

func TestF1HelperBridgeFixture(t *testing.T) {
	if os.Getenv("FACTORY_F1_BRIDGE") != "1" {
		t.Skip("subprocess fixture for the bound Codex helper tool test")
	}
	service, job := f1BoundHelper(t)
	for _, dir := range []string{"memory", "docs"} {
		if err := os.MkdirAll(filepath.Join(service.Brain, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for name, text := range map[string]string{"memory/tone_guide.md": "bridge tone guide", "docs/large.md": strings.Repeat("x", brainReadLimit+1)} {
		if err := os.WriteFile(filepath.Join(service.Brain, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	attempt, err := os.ReadFile(filepath.Join(store.Factory(service.Brain), "helpers/runs", job.ID, strconv.Itoa(job.Round), "codex.json"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(map[string]any{"brain": service.Brain, "attempt": json.RawMessage(attempt), "path": os.Getenv("PATH")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("FACTORY_F1_MANIFEST"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	fmt.Println("READY")
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}
