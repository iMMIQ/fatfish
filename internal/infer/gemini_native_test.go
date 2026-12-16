package infer

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iMMIQ/fatfish/internal/config"
)

func TestGeminiExplicitCacheCreateHitAndUnsupportedFallback(t *testing.T) {
	var cacheCreates, chatHits atomic.Int32
	var lastChatBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/cachedContents") {
			cacheCreates.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if strings.Contains(body["model"].(string), "gemini-4-hydrogen") {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"Explicit caching is not supported for models/gemini-4-hydrogen."}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "cachedContents/test-cache-1"})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/chat/completions") {
			chatHits.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			lastChatBody = body
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "ok"}}},
				"usage":   map[string]any{"prompt_tokens": 3000, "completion_tokens": 2, "prompt_tokens_details": map[string]any{"cached_tokens": 2900}},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	bigSys := strings.Repeat("Rule details for explicit caching stability. ", 80)
	// 1. Supported model: creates cachedContents once, reuses on 2nd turn, omits system & tools from chat payload.
	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL:       srv.URL + "/v1beta/openai",
			APIKey:        "test-key",
			Model:         "gemini-3.8-flash",
			ExplicitCache: true,
		},
	})
	req := ChatRequest{
		Messages: []ChatMessage{
			{Role: "system", Content: bigSys},
			{Role: "user", Content: "pinned snapshot"},
			{Role: "user", Content: "hi"},
		},
		Tools: []ToolDefinition{{
			Type:     "function",
			Function: ToolFunctionDefinition{Name: "ping", Description: "ping tool", Parameters: json.RawMessage(`{"type":"object","properties":{"x":{"type":"string"}},"additionalProperties":false}`)},
		}},
	}
	if _, err := hub.Chat(context.Background(), "primary", req); err != nil {
		t.Fatalf("first cached chat failed: %v", err)
	}
	if _, err := hub.Chat(context.Background(), "primary", req); err != nil {
		t.Fatalf("second cached chat failed: %v", err)
	}
	if cacheCreates.Load() != 1 || chatHits.Load() != 2 {
		t.Fatalf("expected 1 cache creation and 2 chat calls, got creates=%d chats=%d", cacheCreates.Load(), chatHits.Load())
	}
	eb, _ := lastChatBody["extra_body"].(map[string]any)
	gMap, _ := eb["google"].(map[string]any)
	if gMap["cached_content"] != "cachedContents/test-cache-1" {
		t.Fatalf("expected extra_body.google.cached_content attached, got %#v", lastChatBody["extra_body"])
	}
	if msgs, _ := lastChatBody["messages"].([]any); len(msgs) != 2 {
		t.Fatalf("expected system message stripped when cached_content is set, got %d messages", len(msgs))
	}
	if lastChatBody["tools"] != nil {
		t.Fatalf("expected tools stripped when cached_content is set, got %#v", lastChatBody["tools"])
	}

	// 2. Unsupported model (gemini-4-hydrogen): probes once, remembers unsupported, falls back cleanly.
	hub2 := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL:       srv.URL + "/v1beta/openai",
			APIKey:        "test-key",
			Model:         "gemini-4-hydrogen",
			ExplicitCache: true,
		},
	})
	if _, err := hub2.Chat(context.Background(), "primary", req); err != nil {
		t.Fatalf("unsupported model first chat failed: %v", err)
	}
	if _, err := hub2.Chat(context.Background(), "primary", req); err != nil {
		t.Fatalf("unsupported model second chat failed: %v", err)
	}
	if cacheCreates.Load() != 2 {
		t.Fatalf("expected only 1 probe for unsupported model (total creates=2), got %d", cacheCreates.Load())
	}
	if msgs, _ := lastChatBody["messages"].([]any); len(msgs) != 3 {
		t.Fatalf("expected full 3 messages when explicit cache unsupported, got %d", len(msgs))
	}
}

func TestGeminiNativeGoogleSearchImageAndVideo(t *testing.T) {
	pngSample := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 1, 2, 3}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "gemini-3.8-flash:generateContent"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{"parts": []map[string]any{{"text": "Go 最新正式版为 1.27.5"}}},
					"groundingMetadata": map[string]any{
						"webSearchQueries": []string{"latest go version"},
						"groundingChunks":  []map[string]any{{"web": map[string]any{"title": "Go Downloads", "uri": "https://go.dev/dl/"}}},
					},
				}},
			})
		case strings.Contains(r.URL.Path, "gemini-3.1-flash-image:generateContent"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{"parts": []map[string]any{
						{"text": "Here is your fish"},
						{"inlineData": map[string]any{"mimeType": "image/png", "data": base64.StdEncoding.EncodeToString(pngSample)}},
					}},
				}},
			})
		case strings.Contains(r.URL.Path, "gemini-4-hydrogen:generateContent"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{"parts": []map[string]any{{"text": "视频里一只猫跳上了键盘"}}},
				}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-4-hydrogen"},
		Image:   config.ModelEndpointConfig{Model: "gemini-3.1-flash-image"},
	})
	gs, err := hub.GoogleSearch(context.Background(), "gemini-3.8-flash", "latest go release")
	if err != nil || !strings.Contains(gs.Answer, "1.27.5") || len(gs.Sources) != 1 {
		t.Fatalf("GoogleSearch failed: res=%+v err=%v", gs, err)
	}
	img, err := hub.GenerateImage(context.Background(), "a cute fish", nil, "1:1")
	if err != nil || len(img.Data) != len(pngSample) || img.MimeType != "image/png" {
		t.Fatalf("GenerateImage failed: res=%+v err=%v", img, err)
	}
	vidAns, err := hub.InspectVideoNative(context.Background(), []byte("fake-mp4-bytes"), "猫在干嘛")
	if err != nil || !strings.Contains(vidAns, "键盘") {
		t.Fatalf("InspectVideoNative failed: ans=%q err=%v", vidAns, err)
	}
}
