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
	if st := hub2.GeminiCacheStats(); st.Failures != 1 || st.BackedOff != 1 || st.LastError == "" {
		t.Fatalf("unexpected gemini cache stats after unsupported: %+v", st)
	}
}

func TestGeminiExplicitCacheBackoffInvalidationAndReset(t *testing.T) {
	var cacheCreates, chatCalls atomic.Int32
	mode := atomic.Int32{} // 0 = 403 error, 1 = create succeeds but chat rejects cached_content, 2 = healthy

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/cachedContents") {
			cacheCreates.Add(1)
			if mode.Load() == 0 {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"code":403,"message":"CachedContent permission denied"}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "cachedContents/ephemeral-1"})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/chat/completions") {
			chatCalls.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			eb, _ := body["extra_body"].(map[string]any)
			gMap, _ := eb["google"].(map[string]any)
			if mode.Load() == 1 && gMap["cached_content"] != nil {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"INVALID_ARGUMENT: cached_content not found"}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "ok"}}},
				"usage":   map[string]any{"prompt_tokens": 3000, "completion_tokens": 2},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cfg := config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL:       srv.URL + "/v1beta/openai",
			APIKey:        "test-key",
			Model:         "gemini-3.8-flash",
			ExplicitCache: true,
		},
	}
	hub := NewHub(cfg)
	bigSys := strings.Repeat("Explicit cache negative backoff & invalidation guard. ", 80)
	req := ChatRequest{
		Messages: []ChatMessage{
			{Role: "system", Content: bigSys},
			{Role: "user", Content: "hi"},
		},
	}

	// 1. Generic 403 triggers 15m negative backoff so 2nd turn does NOT re-hit /cachedContents.
	for i := range 2 {
		if _, err := hub.Chat(context.Background(), "primary", req); err != nil {
			t.Fatalf("turn %d failed: %v", i, err)
		}
	}
	if cacheCreates.Load() != 1 {
		t.Fatalf("expected 403 negative backoff to limit /cachedContents to 1 call, got %d", cacheCreates.Load())
	}

	// 2. UpdateConfig clears negative backoff; 2 consecutive invalidations trip 1h circuit break.
	mode.Store(1)
	hub.UpdateConfig(cfg)
	for i := range 3 {
		if _, err := hub.Chat(context.Background(), "primary", req); err != nil {
			t.Fatalf("invalidation turn %d failed: %v", i, err)
		}
	}
	// Turn 0 creates+invalidates (count=1), turn 1 creates+invalidates (count=2 -> trips 1h pause), turn 2 skips /cachedContents.
	if cacheCreates.Load() != 3 {
		t.Fatalf("expected 1 (403) + 2 (invalidated) = 3 cache creates before 1h pause, got %d", cacheCreates.Load())
	}
	if st := hub.GeminiCacheStats(); st.Invalidations != 2 || st.BackedOff != 1 {
		t.Fatalf("expected 2 invalidations and 1 backed-off model, got %+v", st)
	}

	// 3. Verify sanitizeGeminiSchema strips unsupported JSON Schema fields and empty properties.
	cleaned := sanitizeGeminiSchema(map[string]any{
		"$schema":              "https://json-schema.org/draft/2020-12/schema",
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"q": map[string]any{
				"type":             "string",
				"default":          "x",
				"exclusiveMinimum": 0,
				"examples":         []string{"a"},
			},
			"empty_obj": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		"anyOf": []any{
			map[string]any{"type": "string", "title": "t"},
		},
	})
	if _, ok := cleaned["$schema"]; ok {
		t.Fatalf("expected $schema stripped: %#v", cleaned)
	}
	props := cleaned["properties"].(map[string]any)
	emptyObj := props["empty_obj"].(map[string]any)
	if _, hasEmpty := emptyObj["properties"]; hasEmpty {
		t.Fatalf("expected empty properties map stripped: %#v", emptyObj)
	}
	qProp := props["q"].(map[string]any)
	if _, hasEx := qProp["exclusiveMinimum"]; hasEx {
		t.Fatalf("expected exclusiveMinimum stripped: %#v", qProp)
	}
}

func TestGeminiNativeGoogleSearchImageAndVideo(t *testing.T) {
	pngSample := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 1, 2, 3}
	var gotSearchThinkingLevel, gotVideoThinkingLevel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("key") != "" {
			t.Errorf("native Gemini request must not leak API key in query string: %s", r.URL.RawQuery)
		}
		if r.Header.Get("x-goog-api-key") != "k" {
			t.Errorf("expected x-goog-api-key header, got %q", r.Header.Get("x-goog-api-key"))
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "gemini-3.8-flash:generateContent"):
			var reqBody map[string]any
			_ = json.NewDecoder(r.Body).Decode(&reqBody)
			if gc, ok := reqBody["generationConfig"].(map[string]any); ok {
				if tc, ok := gc["thinkingConfig"].(map[string]any); ok {
					gotSearchThinkingLevel, _ = tc["thinkingLevel"].(string)
				}
			}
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
		case strings.Contains(r.URL.Path, "gemini-helium:generateContent"):
			var reqBody map[string]any
			_ = json.NewDecoder(r.Body).Decode(&reqBody)
			if gc, ok := reqBody["generationConfig"].(map[string]any); ok {
				if tc, ok := gc["thinkingConfig"].(map[string]any); ok {
					gotVideoThinkingLevel, _ = tc["thinkingLevel"].(string)
				}
			}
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
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-helium"},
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
	if gotSearchThinkingLevel != "LOW" {
		t.Fatalf("expected GoogleSearch thinkingLevel=LOW on gemini-3.8-flash, got %q", gotSearchThinkingLevel)
	}
	if gotVideoThinkingLevel != "LOW" {
		t.Fatalf("expected InspectVideoNative thinkingLevel=LOW on gemini-helium, got %q", gotVideoThinkingLevel)
	}
}
