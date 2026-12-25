package config

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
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

func TestSavePersonaValidatesBeforeDiskWriteAndWatchRelocatedPersona(t *testing.T) {
	dir := t.TempDir()
	persona1 := filepath.Join(dir, "persona1.md")
	if err := os.WriteFile(persona1, []byte("original persona"), 0o600); err != nil {
		t.Fatalf("write persona1: %v", err)
	}
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	makeYAML := func(pFile string) []byte {
		return []byte(`data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
persona:
  file: "` + filepath.ToSlash(pFile) + `"
`)
	}
	if err := os.WriteFile(cfgPath, makeYAML(persona1), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	mgr, err := NewManager(cfgPath, func(c *Config) error {
		if c.PersonaText == "FORBIDDEN" {
			return errors.New("persona rejected")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Rejected SavePersona MUST NOT overwrite the persona file on disk.
	if _, err := mgr.SavePersona("FORBIDDEN"); err == nil {
		t.Fatal("expected validator to reject FORBIDDEN persona")
	}
	onDisk, err := os.ReadFile(persona1)
	if err != nil {
		t.Fatalf("read persona1: %v", err)
	}
	if string(onDisk) != "original persona" {
		t.Fatalf("expected persona1 on disk unchanged after rejected SavePersona, got %q", string(onDisk))
	}

	// Watch must follow relocated persona.file into a brand-new directory after reload.
	subDir := filepath.Join(dir, "relocated")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatalf("mkdir relocated: %v", err)
	}
	persona2 := filepath.Join(subDir, "new_persona.md")
	if err := os.WriteFile(persona2, []byte("relocated v1"), 0o600); err != nil {
		t.Fatalf("write persona2: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloaded := make(chan string, 4)
	mgr.OnReload(func(c *Config) {
		select {
		case reloaded <- c.PersonaText:
		default:
		}
	})
	if err := mgr.Watch(ctx, nil); err != nil {
		t.Fatalf("Watch: %v", err)
	}
	// Relocate persona.file via editing fatfish.yaml on disk.
	if err := os.WriteFile(cfgPath, makeYAML(persona2), 0o600); err != nil {
		t.Fatalf("update fatfish.yaml: %v", err)
	}
	deadline := time.After(3 * time.Second)
	for mgr.Get().PersonaText != "relocated v1" {
		select {
		case <-reloaded:
		case <-deadline:
			t.Fatalf("timed out waiting for config relocation reload, got %q", mgr.Get().PersonaText)
		}
	}

	// Now edit the relocated persona file in the new directory; Watch must detect and reload it.
	if err := os.WriteFile(persona2, []byte("relocated v2"), 0o600); err != nil {
		t.Fatalf("update persona2: %v", err)
	}
	deadline = time.After(3 * time.Second)
	for mgr.Get().PersonaText != "relocated v2" {
		select {
		case <-reloaded:
		case <-deadline:
			t.Fatalf("timed out waiting for relocated persona edit reload, got %q", mgr.Get().PersonaText)
		}
	}
}

func TestCostEfficiencyConfigOptionsAndValidation(t *testing.T) {
	yamlValid := []byte(`
timezone: "Asia/Shanghai"
frame:
  image_detail: "medium"
  max_background_images: -1
travel:
  enabled: true
  journal_model: "primary_fallback"
  live_buzz: false
tools:
  deep_research_model: "primary_fallback"
`)
	cfg, err := ParseBytes(yamlValid, t.TempDir())
	if err != nil {
		t.Fatalf("expected valid cost-efficiency config, got err: %v", err)
	}
	if cfg.Frame.ImageDetail != "medium" || cfg.Frame.MaxBackgroundImages != -1 {
		t.Fatalf("unexpected frame config: detail=%q maxBg=%d", cfg.Frame.ImageDetail, cfg.Frame.MaxBackgroundImages)
	}
	if cfg.Travel.JournalModel != "primary_fallback" || cfg.Travel.IsLiveBuzzEnabled() {
		t.Fatalf("unexpected travel config: journal_model=%q live_buzz=%v", cfg.Travel.JournalModel, cfg.Travel.IsLiveBuzzEnabled())
	}
	if cfg.Tools.DeepResearchModel != "primary_fallback" {
		t.Fatalf("unexpected deep_research_model: %q", cfg.Tools.DeepResearchModel)
	}

	for name, badYAML := range map[string]string{
		"bad_image_detail":        "frame:\n  image_detail: \"ultra\"\n",
		"bad_deep_research_model": "tools:\n  deep_research_model: \"unknown_role\"\n",
		"bad_travel_journal":      "travel:\n  journal_model: \"bogus\"\n",
	} {
		if _, err := ParseBytes([]byte(badYAML), t.TempDir()); err == nil {
			t.Fatalf("expected %s to fail validation", name)
		}
	}
}
