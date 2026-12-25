package tool

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
)

func TestDeepResearchSubAgentIsolationAndSynthesis(t *testing.T) {
	var step atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		n := step.Add(1)
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "tool_calls",
					"message": map[string]any{
						"tool_calls": []map[string]any{{
							"id":   "tc1",
							"type": "function",
							"function": map[string]any{
								"name":      "google_search",
								"arguments": `{"query":"RTX 5090 benchmark"}`,
							},
						}},
					},
				}},
			})
			return
		}
		if strings.Contains(r.URL.Path, "generateContent") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{"parts": []map[string]any{{"text": "RTX 5090 具备 32GB GDDR7 显存，性能较 4090 提升约 30%。"}}},
					"groundingMetadata": map[string]any{
						"groundingChunks": []map[string]any{{"web": map[string]any{"title": "TechPowerUp", "uri": "https://www.techpowerup.com/review/"}}},
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "核心结论：RTX 5090 配备 32GB GDDR7，综合提升约 30%，来源 TechPowerUp。"},
			}},
		})
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-4-hydrogen"},
	})
	reg := NewRegistry(5 * time.Second)
	_ = Register[GoogleSearchArgs](reg, NewGoogleSearchTool(hub, "gemini-3.8-flash"))
	dr := NewDeepResearchTool(hub, reg)
	_ = Register[DeepResearchArgs](reg, dr)
	reg.Freeze()

	// Ensure deep_research never exposes itself inside subDefinitions (no infinite recursion) and all new schemas are $ref-free.
	if err := Register[GenerateImageArgs](reg, NewImageGenTool(hub, nil, 60, 15)); err == nil {
		t.Fatal("expected registering after Freeze to fail")
	}
	reg2 := NewRegistry(5 * time.Second)
	_ = Register[GoogleSearchArgs](reg2, NewGoogleSearchTool(hub, "gemini-3.8-flash"))
	_ = Register[DeepResearchArgs](reg2, NewDeepResearchTool(hub, reg2))
	_ = Register[GenerateImageArgs](reg2, NewImageGenTool(hub, nil, 60, 15))
	reg2.Freeze()
	if raw := string(reg2.FrozenJSON()); strings.Contains(raw, "$ref") || strings.Contains(raw, "$defs") {
		t.Fatalf("new tool schemas must contain zero $ref/$defs, got %s", raw)
	}
	for _, d := range dr.subDefinitions() {
		if d.Function.Name == "deep_research" {
			t.Fatal("deep_research must never include itself in sub-agent tools")
		}
	}

	res, err := dr.Execute(context.Background(), ToolContext{}, DeepResearchArgs{Topic: "对比 RTX 5090 vs 4090"})
	if err != nil {
		t.Fatalf("deep_research failed: %v", err)
	}
	if !strings.Contains(res.TextForLLM, "32GB GDDR7") || !strings.Contains(res.TextForLLM, "<external_data") {
		t.Fatalf("unexpected deep_research output: %s", res.TextForLLM)
	}
}

func TestImageGenToolAndCooldown(t *testing.T) {
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3, 4}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{{
				"content": map[string]any{"parts": []map[string]any{
					{"text": "Fatfish mascot"},
					{"inlineData": map[string]any{"mimeType": "image/png", "data": base64.StdEncoding.EncodeToString(pngBytes)}},
				}},
			}},
		})
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-4-hydrogen"},
		Image:   config.ModelEndpointConfig{Model: "gemini-3.1-flash-image"},
	})
	tool := NewImageGenTool(hub, nil, 60, 15)
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "500")

	tcUser := ToolContext{ChannelID: ch, SenderID: "u1", IsAdmin: false}
	res, err := tool.Execute(context.Background(), tcUser, GenerateImageArgs{Prompt: "cute fat blue fish", AspectRatio: "1:1"})
	if err != nil {
		t.Fatalf("first generate_image failed: %v", err)
	}
	if len(res.DirectMedia) != 1 || len(res.DirectMedia[0].Data) != len(pngBytes) {
		t.Fatalf("expected 1 DirectMedia PNG, got %+v", res.DirectMedia)
	}

	// Second immediate non-admin call in same channel must hit cooldown.
	if _, err := tool.Execute(context.Background(), tcUser, GenerateImageArgs{Prompt: "another fish"}); err == nil || !strings.Contains(err.Error(), "冷却") {
		t.Fatalf("expected cooldown rejection for rapid user call, got %v", err)
	}

	// Admin call bypasses cooldown.
	tcAdmin := ToolContext{ChannelID: ch, SenderID: "admin", IsAdmin: true}
	if _, err := tool.Execute(context.Background(), tcAdmin, GenerateImageArgs{Prompt: "admin fish"}); err != nil {
		t.Fatalf("expected admin call to bypass cooldown, got %v", err)
	}

	// M15: Proactive turn rejected by chan/user cooldown must NOT poison 4h proactive cooldown.
	ch2 := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "501")
	t0 := time.Now()
	if err := tool.checkAndReserveCooldown(ToolContext{ChannelID: ch2, SenderID: "u1", TriggerKind: "mention"}, t0); err != nil {
		t.Fatalf("explicit mention turn should succeed: %v", err)
	}
	// 5s later: still within 15s chanCooldown -> proactive turn is rejected by chanCooldown.
	if err := tool.checkAndReserveCooldown(ToolContext{ChannelID: ch2, SenderID: "u2", TriggerKind: "proactive"}, t0.Add(5*time.Second)); err == nil || !strings.Contains(err.Error(), "频道生图冷却") {
		t.Fatalf("expected chanCooldown rejection, got %v", err)
	}
	// 20s later: chanCooldown expired; proactive turn MUST succeed (4h proactive cooldown was NOT poisoned!).
	if err := tool.checkAndReserveCooldown(ToolContext{ChannelID: ch2, SenderID: "u2", TriggerKind: "proactive"}, t0.Add(20*time.Second)); err != nil {
		t.Fatalf("proactive cooldown was poisoned by earlier chanCooldown rejection: %v", err)
	}
}

func TestGoogleSearchCacheAndDeepResearchModelRole(t *testing.T) {
	var gsHits, primaryHits, fbHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "generateContent") {
			gsHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{"parts": []map[string]any{{"text": "Cached search answer"}}},
				}},
			})
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["model"] == "glm-5.4" {
			fbHits.Add(1)
		} else {
			primaryHits.Add(1)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "简报完成"},
			}},
		})
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-helium"},
		PrimaryFallback: config.ModelEndpointConfig{BaseURL: srv.URL + "/v1", APIKey: "k", Model: "glm-5.4"},
	})
	gs := NewGoogleSearchTool(hub, "gemini-3.8-flash")
	res1, err := gs.Execute(context.Background(), ToolContext{}, GoogleSearchArgs{Query: "Kyoto  JR   Pass"})
	if err != nil || !strings.Contains(res1.TextForLLM, "Cached search answer") {
		t.Fatalf("first google_search failed: res=%+v err=%v", res1, err)
	}
	res2, err := gs.Execute(context.Background(), ToolContext{}, GoogleSearchArgs{Query: "  kyoto jr pass "})
	if err != nil || res2.TextForLLM != res1.TextForLLM {
		t.Fatalf("second google_search failed: res=%+v err=%v", res2, err)
	}
	if gsHits.Load() != 1 {
		t.Fatalf("expected 1 upstream google_search call due to 20m TTL cache, got %d", gsHits.Load())
	}

	reg := NewRegistry(5 * time.Second)
	_ = Register[GoogleSearchArgs](reg, gs)
	dr := NewDeepResearchTool(hub, reg)
	dr.UpdateModelRole("primary_fallback")
	_ = Register[DeepResearchArgs](reg, dr)
	reg.Freeze()

	if _, err := dr.Execute(context.Background(), ToolContext{}, DeepResearchArgs{Topic: "test topic"}); err != nil {
		t.Fatalf("deep_research on primary_fallback failed: %v", err)
	}
	if fbHits.Load() != 1 || primaryHits.Load() != 0 {
		t.Fatalf("expected deep_research routed to primary_fallback (fb=%d, primary=%d)", fbHits.Load(), primaryHits.Load())
	}
}
