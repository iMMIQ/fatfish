package infer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
)

func TestHubChatSSETextToolsExtraContentAndFallbackJSON(t *testing.T) {
	var mode atomic.Int32 // 0 = SSE text+usage, 1 = SSE tool calls + extra_content, 2 = JSON fallback
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			w.Header().Set("Content-Type", "text/event-stream")
			fl, _ := w.(http.Flusher)
			chunks := []string{
				`{"choices":[{"delta":{"reasoning_content":"hmm "}}]}`,
				`{"choices":[{"delta":{"content":"你好，"}}]}`,
				`{"choices":[{"delta":{"content":"世界！"},"finish_reason":"stop"}]}`,
				`{"choices":[],"usage":{"prompt_tokens":1200,"completion_tokens":8,"total_tokens":1208,"prompt_tokens_details":{"cached_tokens":1000}}}`,
			}
			for _, c := range chunks {
				_, _ = fmt.Fprintf(w, "data: %s\n\n", c)
				if fl != nil {
					fl.Flush()
				}
			}
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		case 1:
			w.Header().Set("Content-Type", "text/event-stream")
			chunks := []string{
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","extra_content":{"google":{"thought_signature":"sig-abc"}},"function":{"name":"get_weather","arguments":"{\"city\":"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Tokyo\"}"}}]}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
			}
			for _, c := range chunks {
				_, _ = fmt.Fprintf(w, "data: %s\n\n", c)
			}
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "json-fallback"}}},
			})
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "m-stream", TimeoutSec: 5},
	})

	// 1. SSE text + usage + OnTextDelta
	var deltas []string
	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages:    []ChatMessage{{Role: "user", Content: "hi"}},
		Stream:      true,
		OnTextDelta: func(d string) { deltas = append(deltas, d) },
	})
	if err != nil {
		t.Fatalf("SSE text failed: %v", err)
	}
	if resp.Content != "你好，世界！" || resp.ReasoningContent != "hmm " || resp.FinishReason != "stop" {
		t.Fatalf("unexpected SSE text resp: %+v", resp)
	}
	if resp.Usage.CachedTokens != 1000 || resp.Usage.PromptTokens != 1200 {
		t.Fatalf("unexpected SSE usage: %+v", resp.Usage)
	}
	if strings.Join(deltas, "") != "你好，世界！" || len(deltas) != 2 {
		t.Fatalf("unexpected OnTextDelta calls: %#v", deltas)
	}

	// 2. SSE incremental tool calls + thought_signature preservation
	mode.Store(1)
	resp, err = hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "weather?"}},
		Stream:   true,
	})
	if err != nil {
		t.Fatalf("SSE tool call failed: %v", err)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].ID != "call_1" ||
		resp.ToolCalls[0].Function.Name != "get_weather" ||
		resp.ToolCalls[0].Function.Arguments != `{"city":"Tokyo"}` ||
		!strings.Contains(string(resp.ToolCalls[0].ExtraContent), "sig-abc") {
		t.Fatalf("unexpected SSE tool calls: %+v", resp.ToolCalls)
	}

	// 3. Non-SSE JSON fallback
	mode.Store(2)
	resp, err = hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
		Stream:   true,
	})
	if err != nil || resp.Content != "json-fallback" {
		t.Fatalf("JSON fallback failed: resp=%+v err=%v", resp, err)
	}
}

func TestHubChatSSETTFTWatchdogFailsOverFast(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model == "slow-primary" {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"fast-fb\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL, Model: "slow-primary", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{Model: "fast-fallback"},
	})
	start := time.Now()
	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages:    []ChatMessage{{Role: "user", Content: "hi"}},
		Stream:      true,
		TTFTTimeout: 80 * time.Millisecond,
	})
	elapsed := time.Since(start)
	if err != nil || !resp.FallbackUsed || resp.Content != "fast-fb" {
		t.Fatalf("expected fast TTFT failover, got resp=%+v err=%v", resp, err)
	}
	if elapsed > 1200*time.Millisecond {
		t.Fatalf("expected fast TTFT failover (<1.2s), took %s", elapsed)
	}
}

func TestGeminiExplicitCacheSelectiveInvalidation(t *testing.T) {
	var chatCalls, failMode atomic.Int32 // failMode: 1 = 503 transient, 2 = 404 cache expired
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/cachedContents") {
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "cachedContents/c1"})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/chat/completions") {
			chatCalls.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_, hasExtra := body["extra_body"]
			switch failMode.Load() {
			case 1:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"upstream overloaded"}}`))
				return
			case 2:
				if hasExtra {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"error":{"code":404,"message":"CachedContent not found or expired"}}`))
					return
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "ok"}}},
			})
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL:       srv.URL + "/v1beta/openai",
			APIKey:        "k",
			Model:         "gemini-3.8-flash",
			ExplicitCache: true,
		},
	})
	req := ChatRequest{
		Messages: []ChatMessage{
			{Role: "system", Content: strings.Repeat("Long stable rules for cache testing. ", 80)},
			{Role: "user", Content: "hi"},
		},
	}

	// 1. Transient 503 must NOT trigger an uncached duplicate retry or wipe cache entry.
	failMode.Store(1)
	if _, err := hub.Chat(context.Background(), "primary", req); err == nil {
		t.Fatalf("expected 503 error")
	}
	if chatCalls.Load() != 1 {
		t.Fatalf("503 should not double-call uncached; got chatCalls=%d", chatCalls.Load())
	}

	// 2. 404 cache-expired MUST invalidate and retry uncached cleanly.
	failMode.Store(2)
	resp, err := hub.Chat(context.Background(), "primary", req)
	if err != nil || resp.Content != "ok" {
		t.Fatalf("expected 404 expired cache to retry uncached, got resp=%+v err=%v", resp, err)
	}
	if chatCalls.Load() != 3 {
		t.Fatalf("expected 1 (503) + 2 (404 then uncached retry) = 3 calls, got %d", chatCalls.Load())
	}
}

func TestGenerateImageHalfOpenAbortAndCallerTimeoutNoTrip(t *testing.T) {
	var imgFail atomic.Bool
	imgFail.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/chat/completions") {
			select {
			case <-r.Context().Done():
			case <-time.After(300 * time.Millisecond):
			}
			return
		}
		if imgFail.Load() {
			// Safety-filtered 200 OK with empty candidates must abort probe, never wedge HalfOpen.
			_ = json.NewEncoder(w).Encode(map[string]any{"candidates": []any{}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{{
				"content": map[string]any{"parts": []map[string]any{{
					"inlineData": map[string]any{"mimeType": "image/png", "data": "iVBORw0KGgo="},
				}}},
			}},
		})
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-4-hydrogen", TimeoutSec: 5},
		Image:   config.ModelEndpointConfig{Model: "gemini-3.1-flash-image"},
	})
	// Force image breaker into HalfOpen.
	cb := hub.breaker("image")
	cb.openDuration = 10 * time.Millisecond
	for range 3 {
		_ = cb.Allow()
		cb.Record(fmt.Errorf("err"))
	}
	time.Sleep(15 * time.Millisecond)

	if _, err := hub.GenerateImage(context.Background(), "blocked", nil, "1:1"); err == nil {
		t.Fatalf("expected error on empty candidates")
	}
	// Breaker must NOT be wedged; subsequent real call must succeed and close circuit.
	imgFail.Store(false)
	if _, err := hub.GenerateImage(context.Background(), "ok", nil, "1:1"); err != nil {
		t.Fatalf("expected HalfOpen probe to recover after empty-candidate abort, got %v", err)
	}
	if snap := cb.Snapshot(); snap.State != StateClosed {
		t.Fatalf("expected image breaker closed, got %+v", snap)
	}

	// Short caller deadline (40ms < endpoint 5s) must NOT trip primary circuit breaker.
	for range 4 {
		cctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_, _ = hub.Chat(cctx, "primary", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}})
		cancel()
	}
	if hub.IsCircuitOpen("primary") {
		t.Fatalf("short caller deadlines should not trip primary breaker")
	}
}

func TestHubChatSSEErrorChunks(t *testing.T) {
	var mode atomic.Int32 // 0 = pre-token content filter error, 1 = mid-stream 500 error
	var primaryHits, fallbackHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model == "m-primary" {
			primaryHits.Add(1)
		} else {
			fallbackHits.Add(1)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if mode.Load() == 0 {
			_, _ = fmt.Fprint(w, `data: {"contentFilter":[{"level":2,"role":"user"}],"error":{"code":"1301","message":"blocked by content filter"}}`+"\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		_, _ = fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"partial output"}}]}`+"\n\n")
		_, _ = fmt.Fprint(w, `data: {"error":{"code":500,"message":"upstream stream exploded"}}`+"\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL, Model: "m-primary", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{Model: "m-fallback"},
	})

	// 1. Pre-token content-filter SSE error must abort, return ErrContentFiltered, skip fallback, and not trip breaker.
	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
		Stream:   true,
	})
	if resp != nil || !IsContentFiltered(err) {
		t.Fatalf("expected content-filtered error on SSE error chunk, got resp=%+v err=%v", resp, err)
	}
	if primaryHits.Load() != 1 || fallbackHits.Load() != 0 {
		t.Fatalf("expected content-filtered SSE error to skip fallback, got primary=%d fallback=%d", primaryHits.Load(), fallbackHits.Load())
	}
	if hub.IsCircuitOpen("primary") {
		t.Fatal("content-filtered SSE error must not trip primary breaker")
	}

	// 2. Mid-stream error after partial content must abort and return *APIError instead of partial success.
	mode.Store(1)
	emitted := false
	resp2, err2 := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages:    []ChatMessage{{Role: "user", Content: "hi"}},
		Stream:      true,
		OnTextDelta: func(string) { emitted = true },
		CanFallback: func() bool { return !emitted },
	})
	if resp2 != nil || err2 == nil {
		t.Fatalf("expected mid-stream SSE error to fail, got resp=%+v err=%v", resp2, err2)
	}
	var apiErr *APIError
	if !errors.As(err2, &apiErr) || apiErr.StatusCode != 500 || !strings.Contains(apiErr.Body, "upstream stream exploded") {
		t.Fatalf("expected *APIError(500) preserving body, got %T %v", err2, err2)
	}
}
