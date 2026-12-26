package app

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/transport"
)

// TestAllBuiltinSchemasNoRefs verifies all 18 default built-in tools compile, register,
// sort deterministically, and produce 100% flattened OpenAI schemas with zero $ref/$defs.
func TestAllBuiltinSchemasNoRefs(t *testing.T) {
	dir := t.TempDir()
	fontPath, _ := filepath.Abs(filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf"))
	personaPath, _ := filepath.Abs(filepath.Join("..", "..", "configs", "personas", "example.md"))

	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlContent := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
persona:
  file: "` + filepath.ToSlash(personaPath) + `"
tools:
  chart_font_path: "` + filepath.ToSlash(fontPath) + `"
console:
  enabled: false
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	application, err := New(cfgPath, false)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	defer application.Close()

	defs := application.Registry.Definitions()
	if len(defs) != 18 {
		t.Fatalf("expected 18 built-in tools, got %d", len(defs))
	}

	raw := string(application.Registry.FrozenJSON())
	for _, forbidden := range []string{"$ref", "$defs", "$schema", "$id", `"additionalProperties"`, `"title":`} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("built-in tool schema contains forbidden token %q: %s", forbidden, raw)
		}
	}
	for _, d := range defs {
		if d.Function.Name == "compute" {
			s := string(d.Function.Parameters)
			if !strings.Contains(s, "chart API:") || !strings.Contains(s, "timeline") {
				t.Fatalf("compute schema truncated (comma-splitting regression): %s", s)
			}
		}
		if strings.Count(string(d.Function.Parameters), "(") != strings.Count(string(d.Function.Parameters), ")") {
			t.Fatalf("tool %q schema has unbalanced parentheses (possible jsonschema comma truncation): %s", d.Function.Name, string(d.Function.Parameters))
		}
	}

	if err := application.Compute.Renderer().VerifyFont(); err != nil {
		t.Fatalf("VerifyFont failed: %v", err)
	}
}

func TestDeepSeekToolsRegisterAndNarrowWebSearch(t *testing.T) {
	dir := t.TempDir()
	fontPath, _ := filepath.Abs(filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf"))
	personaPath, _ := filepath.Abs(filepath.Join("..", "..", "configs", "personas", "example.md"))

	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlContent := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
persona:
  file: "` + filepath.ToSlash(personaPath) + `"
tools:
  chart_font_path: "` + filepath.ToSlash(fontPath) + `"
  deepseek_api_key: "ds-test-key"
console:
  enabled: false
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	application, err := New(cfgPath, false)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	defer application.Close()

	if _, ok := application.Registry.Lookup("deepseek_search"); !ok {
		t.Fatal("expected deepseek_search tool to be registered")
	}
	if _, ok := application.Registry.Lookup("image_search"); !ok {
		t.Fatal("expected image_search tool to be registered")
	}
	ws, ok := application.Registry.Lookup("web_search")
	if !ok {
		t.Fatal("expected web_search tool to be registered")
	}
	if strings.Contains(string(ws.Parameters), "bing") {
		t.Fatalf("expected web_search narrowed away from bing when deepseek_search is active: %s", string(ws.Parameters))
	}
	raw := string(application.Registry.FrozenJSON())
	for _, forbidden := range []string{"$ref", "$defs", "$schema"} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("frozen schema contains forbidden token %q", forbidden)
		}
	}
}

type failingStartTransport struct{}

func (failingStartTransport) Start(context.Context, func(*model.Message)) error {
	return errors.New("bind failed")
}
func (failingStartTransport) StopInbound() error { return nil }
func (failingStartTransport) Stop() error        { return nil }
func (failingStartTransport) SelfID() string     { return "10001" }
func (failingStartTransport) SendText(context.Context, model.ChannelID, string, transport.SendOptions) (string, error) {
	return "", nil
}
func (failingStartTransport) SendImage(context.Context, model.ChannelID, []byte, string, transport.SendOptions) (string, error) {
	return "", nil
}
func (failingStartTransport) SendVideo(context.Context, model.ChannelID, []byte, transport.SendOptions) (string, error) {
	return "", nil
}
func (failingStartTransport) SendForward(context.Context, model.ChannelID, []transport.ForwardNode, string) (string, error) {
	return "", nil
}
func (failingStartTransport) SendPoke(context.Context, model.ChannelID, string) error { return nil }
func (failingStartTransport) SendReaction(context.Context, model.ChannelID, string, string) error {
	return nil
}
func (failingStartTransport) GetMessage(context.Context, model.ChannelID, string) (*model.Message, error) {
	return nil, nil
}
func (failingStartTransport) FetchAudio(context.Context, string, string) ([]byte, string, error) {
	return nil, "", nil
}
func (failingStartTransport) FetchVideo(context.Context, string, string, int64) ([]byte, string, error) {
	return nil, "", nil
}
func (failingStartTransport) GetForward(context.Context, string, int) ([]model.Part, error) {
	return nil, nil
}
func (failingStartTransport) Probe(context.Context) error { return nil }

func TestServeClosesStoreOnTransportStartError(t *testing.T) {
	dir := t.TempDir()
	fontPath, _ := filepath.Abs(filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf"))
	personaPath, _ := filepath.Abs(filepath.Join("..", "..", "configs", "personas", "example.md"))
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlContent := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
persona:
  file: "` + filepath.ToSlash(personaPath) + `"
tools:
  chart_font_path: "` + filepath.ToSlash(fontPath) + `"
console:
  enabled: false
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	application, err := New(cfgPath, false)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	application.Trans = failingStartTransport{}

	if err := application.Serve(context.Background()); err == nil || !strings.Contains(err.Error(), "bind failed") {
		t.Fatalf("expected bind failed error from Serve, got %v", err)
	}
	// Verify Store was actually closed cleanly by Serve on transport start failure.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := application.Store.ListChannels(ctx); err == nil {
		t.Fatal("expected Store to be closed after Serve failed on Trans.Start")
	}
}
