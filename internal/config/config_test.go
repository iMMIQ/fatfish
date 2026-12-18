package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadEnvExpansionAndValidation(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TEST_FATFISH_KEY", "secret-key-val")
	personaPath := filepath.Join(dir, "persona.md")
	_ = os.WriteFile(personaPath, []byte("initial persona"), 0o600)

	cfgPath := filepath.Join(dir, "fatfish.yaml")
	raw := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
models:
  primary:
    base_url: "https://example.com/v1"
    api_key: "${TEST_FATFISH_KEY}"
    model: "m1"
persona:
  file: "` + filepath.ToSlash(personaPath) + `"
`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	mgr, err := NewManager(cfgPath, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if got := mgr.Get().Models.Primary.APIKey; got != "secret-key-val" {
		t.Fatalf("expected env expanded api_key, got %q", got)
	}

	// Invalid TrimLowWater >= TrimHighWater must be rejected (never silently masked by defaults).
	bad := []byte(raw + "frame:\n  trim_high_water: 0.70\n  trim_low_water: 0.85\n")
	if _, err := mgr.SaveAndReload(bad); err == nil {
		t.Fatalf("expected invalid trim watermarks to fail validation")
	}

	// Custom validator rejection must leave live config untouched.
	mgr.validator = func(c *Config) error {
		if c.Models.Primary.Model == "bad" {
			return errors.New("rejected model")
		}
		return nil
	}
	if _, err := mgr.SaveAndReload([]byte(`models:
  primary:
    model: "bad"
`)); err == nil {
		t.Fatalf("expected validator error")
	}
	if mgr.Get().Models.Primary.Model != "m1" {
		t.Fatalf("expected live config unchanged after rejected reload, got %q", mgr.Get().Models.Primary.Model)
	}

	// SavePersona updates PersonaHash atomically.
	oldHash := mgr.Get().PersonaHash
	updated, err := mgr.SavePersona("updated persona text")
	if err != nil {
		t.Fatalf("SavePersona: %v", err)
	}
	if updated.PersonaHash == oldHash || updated.PersonaText != "updated persona text" {
		t.Fatalf("expected PersonaHash and PersonaText to update")
	}
	// Empty SavePersona must be rejected without modifying the persona file on disk.
	if _, err := mgr.SavePersona("   \n\t "); err == nil {
		t.Fatalf("expected empty SavePersona to fail validation")
	}
	if mgr.Get().PersonaText != "updated persona text" {
		t.Fatalf("expected live persona unchanged after rejected empty SavePersona")
	}

	// Trading percentage & gazette schedule validation checks.
	if _, err := mgr.SaveAndReload([]byte(raw + "trading:\n  max_single_pos_pct: 1.5\n")); err == nil {
		t.Fatalf("expected trading.max_single_pos_pct > 1 to fail validation")
	}
	if _, err := mgr.SaveAndReload([]byte(raw + "gazette:\n  weekday: 7\n")); err == nil {
		t.Fatalf("expected gazette.weekday > 6 to fail validation")
	}
	if _, err := mgr.SaveAndReload([]byte(raw + "gazette:\n  hour: 24\n")); err == nil {
		t.Fatalf("expected gazette.hour > 23 to fail validation")
	}
	if mgr.Get().Models.Image.TimeoutSec != 45 {
		t.Fatalf("expected default Models.Image.TimeoutSec=45, got %d", mgr.Get().Models.Image.TimeoutSec)
	}
}

func TestExampleConfigParsesCleanly(t *testing.T) {
	examplePath := filepath.Join("..", "..", "configs", "fatfish.example.yaml")
	raw, err := os.ReadFile(examplePath)
	if err != nil {
		t.Fatalf("read example config: %v", err)
	}
	cfg, err := ParseBytes(raw, filepath.Join("..", ".."))
	if err != nil {
		// If example persona file isn't checked into repo, clear only persona.file and verify full schema.
		sanitized := bytes.ReplaceAll(raw, []byte(`file: "./personas/default.md"`), []byte(`file: ""`))
		sanitized = bytes.ReplaceAll(sanitized, []byte(`file: "./personas/main.md"`), []byte(`file: ""`))
		if cfg, err = ParseBytes(sanitized, filepath.Join("..", "..")); err != nil {
			t.Fatalf("configs/fatfish.example.yaml failed to parse: %v", err)
		}
	}
	if cfg.Timezone == "" || cfg.Frame.InputTokenBudget <= 0 {
		t.Fatalf("unexpected parsed example config: tz=%q budget=%d", cfg.Timezone, cfg.Frame.InputTokenBudget)
	}
}
