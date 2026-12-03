package tool

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/store"
)

// TestMCPToolCachePreservesKVDeclarations verifies SPEC Audit #2:
// when an MCP server is unreachable at boot, cached tool declarations from SQLite
// keep the OpenAI `tools` JSON identical (preventing KV Prefix Cache invalidation)
// and runtime invocations degrade gracefully without crashing.
func TestMCPToolCachePreservesKVDeclarations(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	cached := []CachedMCPTool{{
		RemoteName:  "search",
		FullName:    "mcp_web_search",
		Description: "Cached search tool",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
	}}
	raw, _ := json.Marshal(cached)
	if err := st.SaveMCPToolCache(ctx, "web", string(raw)); err != nil {
		t.Fatalf("SaveMCPToolCache: %v", err)
	}

	reg := NewRegistry(5 * time.Second)
	bridge := NewMCPBridge(st, nil)
	// Point at an unreachable local port so discovery fails and must fall back to SQLite cache.
	bridge.InitAndRegister(ctx, []config.MCPServerConfig{{
		Name:       "web",
		Transport:  "streamable_http",
		URL:        "http://127.0.0.1:1/mcp",
		TimeoutSec: 1,
	}}, reg)
	reg.Freeze()

	defs := reg.Definitions()
	if len(defs) != 1 || defs[0].Function.Name != "mcp_web_search" {
		t.Fatalf("expected cached MCP tool declaration to survive outage, got %+v", defs)
	}

	res, err := reg.Execute(ctx, ToolContext{}, "mcp_web_search", `{"q":"test"}`)
	if err != nil {
		t.Fatalf("expected graceful degradation error message, got hard err: %v", err)
	}
	if !strings.Contains(res.TextForLLM, "temporarily unavailable") {
		t.Fatalf("expected temporary unavailable notice, got %q", res.TextForLLM)
	}
}

func TestMCPReadOnlyAndOutputTrim(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	cached := []CachedMCPTool{{
		RemoteName:  "webSearchPrime",
		FullName:    "mcp_web_search_prime_webSearchPrime",
		Description: "Search tool",
		ReadOnly:    false, // Server omitted ReadOnlyHint annotation
		Parameters:  json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"}}}`),
	}}
	raw, _ := json.Marshal(cached)
	_ = st.SaveMCPToolCache(ctx, "web_search_prime", string(raw))

	reg := NewRegistry(5 * time.Second)
	bridge := NewMCPBridge(st, nil)
	bridge.InitAndRegister(ctx, []config.MCPServerConfig{{
		Name:           "web_search_prime",
		Transport:      "streamable_http",
		URL:            "http://127.0.0.1:1/mcp",
		TimeoutSec:     1,
		ReadOnly:       true,
		MaxOutputRunes: 500,
	}}, reg)
	reg.Freeze()

	entry, ok := reg.Lookup("mcp_web_search_prime_webSearchPrime")
	if !ok {
		t.Fatal("expected tool registered")
	}
	if !entry.ReadOnly {
		t.Fatal("expected ReadOnly=true for web_search_prime so agent runs parallel errgroup")
	}

	// Verify oversized MCP output is safely clipped when exceeding maxRunes.
	huge := strings.Repeat("攻略实测避坑内容段落。", 400)
	trimmed := trimMCPOutput(ctx, nil, huge, map[string]any{"query": "避坑"}, 200)
	if len([]rune(trimmed)) > 230 || !strings.Contains(trimmed, "truncated") {
		t.Fatalf("expected clipped MCP output around 200 runes, got len=%d", len([]rune(trimmed)))
	}

	// Verify double-encoded JSON search arrays are unwrapped, compacted, and stripped of opaque tracking URLs.
	rawSearchJSON := `"[{\"title\":\"测试文章标题\",\"link\":\"https://example.com/a/1\",\"content\":\"核心内容摘要\",\"media\":\"某媒体\",\"publish_date\":\"2026-12-02\",\"refer\":\"ref_1\"},{\"title\":\"重定向结果\",\"link\":\"https://www.google.com/goto?url=CAESdQHE1234567890&gsessionid=abc\",\"content\":\"另一段摘要\",\"refer\":\"ref_2\"}]"`
	compacted := compactMCPSearchOutput("web_search_prime", "web_search_prime", rawSearchJSON)
	if !strings.Contains(compacted, "1. 测试文章标题 (某媒体 | 2026-12-02)") ||
		!strings.Contains(compacted, "https://example.com/a/1") ||
		strings.Contains(compacted, "google.com/goto?") ||
		strings.Contains(compacted, `\"title\"`) {
		t.Fatalf("unexpected compacted MCP search output:\n%s", compacted)
	}
}
