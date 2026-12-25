package infer

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
)

func TestCircuitBreakerTransitions(t *testing.T) {
	cb := NewCircuitBreaker("test", 3, 50*time.Millisecond)
	for i := 0; i < 3; i++ {
		if err := cb.Allow(); err != nil {
			t.Fatalf("call %d should be allowed: %v", i, err)
		}
		cb.Record(errors.New("boom"))
	}
	if err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen after 3 failures, got %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	if err := cb.Allow(); err != nil {
		t.Fatalf("expected half-open probe allowed after open duration, got %v", err)
	}
	cb.Record(nil)
	if snap := cb.Snapshot(); snap.State != StateClosed {
		t.Fatalf("expected breaker closed after probe success, got %+v", snap)
	}
}

func TestEmbedBatchingASRAndChatCachedTokens(t *testing.T) {
	var embedCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embeddings":
			embedCalls.Add(1)
			var req struct {
				Input []string `json:"input"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Input) > 2 {
				http.Error(w, "batch too large", http.StatusBadRequest)
				return
			}
			data := make([]map[string]any, len(req.Input))
			for i := range req.Input {
				data[i] = map[string]any{"index": i, "embedding": []float32{1, 0}}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})

		case "/audio/transcriptions":
			if !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
				http.Error(w, "multipart required", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"text": "你好世界"})

		case "/chat/completions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "stop",
					"message":       map[string]any{"content": "ok"},
				}},
				"usage": map[string]any{
					"prompt_tokens":         1000,
					"completion_tokens":     10,
					"prompt_tokens_details": map[string]any{"cached_tokens": 920},
				},
			})
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "m1", TimeoutSec: 5},
		Embed:   config.ModelEndpointConfig{BaseURL: srv.URL, Model: "e1", Dim: 2, MaxBatch: 2, TimeoutSec: 5},
		ASR:     config.ModelEndpointConfig{BaseURL: srv.URL, Model: "a1", TimeoutSec: 5},
	})

	ctx := context.Background()
	embs, err := hub.Embed(ctx, []string{"a", "b", "c", "d", "e"})
	if err != nil || len(embs) != 5 || embedCalls.Load() != 3 {
		t.Fatalf("expected 5 embeddings across 3 chunks, got len=%d calls=%d err=%v", len(embs), embedCalls.Load(), err)
	}

	txt, err := hub.Transcribe(ctx, "voice.wav", []byte("RIFF...."))
	if err != nil || txt != "你好世界" {
		t.Fatalf("Transcribe: txt=%q err=%v", txt, err)
	}

	resp, err := hub.Chat(ctx, "primary", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}})
	if err != nil || resp.Usage.CachedTokens != 920 {
		t.Fatalf("Chat cached tokens: resp=%+v err=%v", resp, err)
	}
}

func TestPrimaryAutomaticFallback(t *testing.T) {
	var primaryHits, fallbackHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model == "glm-5.4" {
			primaryHits.Add(1)
			http.Error(w, "upstream overloaded", http.StatusServiceUnavailable)
			return
		}
		if req.Model == "glm-5.3-flash" {
			fallbackHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "stop",
					"message":       map[string]any{"content": "fallback-ok"},
				}},
			})
			return
		}
		http.Error(w, "unexpected model "+req.Model, http.StatusBadRequest)
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL, Model: "glm-5.4", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{Model: "glm-5.3-flash"},
	})

	for i := 0; i < 4; i++ {
		resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
			Messages: []ChatMessage{{Role: "user", Content: "hello"}},
		})
		if err != nil || resp.Content != "fallback-ok" {
			t.Fatalf("call %d expected fallback-ok, got resp=%+v err=%v", i, resp, err)
		}
	}
	if primaryHits.Load() != 3 || fallbackHits.Load() != 4 {
		t.Fatalf("expected 3 primary hits (then circuit open) and 4 fallback hits, got primary=%d fallback=%d",
			primaryHits.Load(), fallbackHits.Load())
	}
}

func TestReasoningEffortAndThinkingTypeInjection(t *testing.T) {
	var gotEffort string
	var gotThinkingType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model           string         `json:"model"`
			ReasoningEffort string         `json:"reasoning_effort"`
			Thinking        map[string]any `json:"thinking"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model == "m-primary" {
			gotEffort = req.ReasoningEffort
		}
		if req.Model == "m-fast" && req.Thinking != nil {
			gotThinkingType, _ = req.Thinking["type"].(string)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "ok"},
			}},
		})
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "m-primary", ReasoningEffort: "low", TimeoutSec: 5},
		Fast:    config.ModelEndpointConfig{BaseURL: srv.URL, Model: "m-fast", ThinkingType: "disabled", TimeoutSec: 5},
	})

	if _, err := hub.Chat(context.Background(), "primary", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}}); err != nil {
		t.Fatalf("primary Chat: %v", err)
	}
	if _, err := hub.Chat(context.Background(), "fast", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}}); err != nil {
		t.Fatalf("fast Chat: %v", err)
	}
	if gotEffort != "low" {
		t.Fatalf("expected reasoning_effort=low, got %q", gotEffort)
	}
	if gotThinkingType != "disabled" {
		t.Fatalf("expected thinking.type=disabled, got %q", gotThinkingType)
	}
}

func TestCircuitBreakerAbortProbeAndTranslateFallback(t *testing.T) {
	cb := NewCircuitBreaker("probe-test", 2, 30*time.Millisecond)
	_ = cb.Allow()
	cb.Record(errors.New("err1"))
	_ = cb.Allow()
	cb.Record(errors.New("err2"))
	if err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected open circuit, got %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if err := cb.Allow(); err != nil {
		t.Fatalf("expected half-open probe allowed, got %v", err)
	}
	// Pre-call AbortProbe must NOT close the circuit or clear failures.
	cb.AbortProbe()
	if snap := cb.Snapshot(); snap.State != StateHalfOpen || snap.Failures != 2 {
		t.Fatalf("expected HalfOpen with failures=2 after AbortProbe, got %+v", snap)
	}
	// Another probe can now proceed and close the circuit on real success.
	if err := cb.Allow(); err != nil {
		t.Fatalf("expected next probe allowed after AbortProbe, got %v", err)
	}
	cb.Record(nil)
	if snap := cb.Snapshot(); snap.State != StateClosed {
		t.Fatalf("expected Closed after probe success, got %+v", snap)
	}

	// Translate must fall back to primary when local translate endpoint fails.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model == "tr-model" {
			http.Error(w, "translate down", http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "你好"},
			}},
		})
	}))
	defer srv.Close()

	trEnabled := true
	hub := NewHub(config.ModelsConfig{
		Primary:   config.ModelEndpointConfig{BaseURL: srv.URL, Model: "primary-model", TimeoutSec: 5},
		Translate: config.ModelEndpointConfig{Enabled: &trEnabled, BaseURL: srv.URL, Model: "tr-model", TimeoutSec: 5},
	})
	out, err := hub.Translate(context.Background(), "hello", "Simplified Chinese")
	if err != nil || out != "你好" {
		t.Fatalf("expected translate fallback to primary, got out=%q err=%v", out, err)
	}
}

func TestTranslateThreeTierFallbackChain(t *testing.T) {
	var calls []string
	var primaryEffort string
	var primaryTemp float64
	var trThinkingType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model           string            `json:"model"`
			ReasoningEffort string            `json:"reasoning_effort"`
			Temperature     float64           `json:"temperature"`
			Thinking        map[string]string `json:"thinking"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		calls = append(calls, req.Model)
		switch req.Model {
		case "tr-glm":
			trThinkingType = req.Thinking["type"]
			http.Error(w, "translate unavailable", http.StatusBadGateway)
		case "primary-gemini":
			primaryEffort = req.ReasoningEffort
			primaryTemp = req.Temperature
			http.Error(w, "primary unavailable", http.StatusServiceUnavailable)
		case "distill-local":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "stop",
					"message":       map[string]any{"content": "本地兜底翻译"},
				}},
			})
		default:
			t.Errorf("unexpected model called: %q", req.Model)
			http.Error(w, "unexpected", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	trEnabled := true
	primaryTempCfg := 0.80
	hub := NewHub(config.ModelsConfig{
		Translate: config.ModelEndpointConfig{
			Enabled:      &trEnabled,
			BaseURL:      srv.URL,
			Model:        "tr-glm",
			ThinkingType: "disabled",
			TimeoutSec:   5,
		},
		Primary: config.ModelEndpointConfig{
			BaseURL:         srv.URL,
			Model:           "primary-gemini",
			Temperature:     &primaryTempCfg,
			ReasoningEffort: "high",
			TimeoutSec:      5,
		},
		// Must NOT be hit by Translate even when Primary fails.
		PrimaryFallback: config.ModelEndpointConfig{
			BaseURL:    srv.URL,
			Model:      "pf-should-not-run",
			TimeoutSec: 5,
		},
		Distill: config.ModelEndpointConfig{
			BaseURL:       srv.URL,
			Model:         "distill-local",
			TimeoutSec:    5,
			MaxConcurrent: 1,
		},
	})

	out, err := hub.Translate(context.Background(), "hello world", "Simplified Chinese")
	if err != nil {
		t.Fatalf("expected distill fallback success, got err=%v", err)
	}
	if out != "本地兜底翻译" {
		t.Fatalf("unexpected translation output: %q", out)
	}
	wantCalls := []string{"tr-glm", "primary-gemini", "distill-local"}
	if !slices.Equal(calls, wantCalls) {
		t.Fatalf("unexpected call order: got %v want %v", calls, wantCalls)
	}
	if trThinkingType != "disabled" {
		t.Fatalf("expected translate thinking.type=disabled, got %q", trThinkingType)
	}
	if primaryEffort != "low" {
		t.Fatalf("expected primary fallback reasoning_effort=low, got %q", primaryEffort)
	}
	if primaryTemp != 0.15 {
		t.Fatalf("expected translate temperature=0.15 overriding primary 0.80, got %v", primaryTemp)
	}
}

func TestContentFilterSkipsSameVendorFallback(t *testing.T) {
	var primaryHits, fallbackHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model == "glm-5.4" {
			primaryHits.Add(1)
		} else {
			fallbackHits.Add(1)
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"contentFilter":[{"level":2,"role":"user"}],"error":{"code":"1301","message":"blocked"}}`))
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL, Model: "glm-5.4", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{Model: "glm-5.3-flash"},
	})
	_, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "test"}},
	})
	if !IsContentFiltered(err) {
		t.Fatalf("expected ErrContentFiltered, got %v", err)
	}
	if primaryHits.Load() != 1 || fallbackHits.Load() != 0 {
		t.Fatalf("expected content-filter to skip primary_fallback, got primary=%d fallback=%d",
			primaryHits.Load(), fallbackHits.Load())
	}
}

func TestDistill503CapacityTripsBreakerImmediately(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"Insufficient unified memory or loaded-model capacity; active models are retained","code":"service_unavailable"}}`))
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen-flash-next", TimeoutSec: 5, MaxConcurrent: 1},
	})
	_, err := hub.Chat(context.Background(), "distill", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "test"}},
	})
	if !IsCapacityUnavailable(err) {
		t.Fatalf("expected ErrCapacityUnavailable on 503 unified memory error, got %v", err)
	}
	if !hub.IsCircuitOpen("distill") {
		t.Fatal("expected distill circuit breaker to open immediately on first 503 capacity error")
	}
	// Second call must short-circuit locally without hitting upstream again.
	_, err2 := hub.Chat(context.Background(), "distill", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "test2"}},
	})
	if !errors.Is(err2, ErrCircuitOpen) || hits.Load() != 1 {
		t.Fatalf("expected immediate ErrCircuitOpen with hits=1, got err=%v hits=%d", err2, hits.Load())
	}
	if rem := hub.CircuitRemaining("distill"); rem <= 0 {
		t.Fatalf("expected positive remaining cooldown on open distill circuit, got %v", rem)
	}
}

func TestDistill503DeviceMemoryOverflowDoesNotTripGlobalBreaker(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"Request exceeds available device memory","code":"service_unavailable"}}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":2}}`))
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen-flash-next", TimeoutSec: 5, MaxConcurrent: 1},
	})
	_, err := hub.Chat(context.Background(), "distill", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "huge window"}},
	})
	if !IsDeviceMemoryExceeded(err) {
		t.Fatalf("expected ErrDeviceMemoryExceeded, got %v", err)
	}
	if IsCapacityUnavailable(err) {
		t.Fatalf("single-request device memory overflow must NOT classify as global ErrCapacityUnavailable")
	}
	if hub.IsCircuitOpen("distill") {
		t.Fatal("single-request device memory overflow must NOT trip global distill circuit breaker")
	}
	resp, err2 := hub.Chat(context.Background(), "distill", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "smaller half"}},
	})
	if err2 != nil || resp.Content != "ok" {
		t.Fatalf("expected subsequent smaller request to succeed, got resp=%+v err=%v", resp, err2)
	}

	// Verify assistant-vs-user content filter helper distinction.
	asstErr := errors.New(`infer: content filtered: {"contentFilter":[{"level":1,"role":"assistant"}],"error":{"code":"1301"}}`)
	userErr := errors.New(`infer: content filtered: {"contentFilter":[{"level":2,"role":"user"}],"error":{"code":"1301"}}`)
	if !IsAssistantContentFiltered(asstErr) || IsAssistantContentFiltered(userErr) {
		t.Fatalf("unexpected IsAssistantContentFiltered classification")
	}
}

func TestGeminiOpenAICompatNormalizationAndCrossVendorFallback(t *testing.T) {
	var geminiBody, fallbackBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if body["model"] == "gemini-4-neon" {
			geminiBody = body
			if _, hasFreq := body["frequency_penalty"]; hasFreq {
				http.Error(w, `Unknown name "frequency_penalty"`, http.StatusBadRequest)
				return
			}
			if _, hasThinking := body["thinking"]; hasThinking {
				http.Error(w, `Unknown name "thinking"`, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "tool_calls",
					"message": map[string]any{
						"extra_content": map[string]any{"google": map[string]any{"thought_signature": "msg-sig"}},
						"tool_calls": []map[string]any{{
							"id":            "tc-new",
							"type":          "function",
							"function":      map[string]any{"name": "get_time", "arguments": "{}"},
							"extra_content": map[string]any{"google": map[string]any{"thought_signature": "tc-sig"}},
						}},
					},
				}},
			})
			return
		}
		fallbackBody = body
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "glm-ok"},
			}},
		})
	}))
	defer srv.Close()

	freq, pres := 0.0, 0.0
	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL: srv.URL, Model: "gemini-4-neon",
			PresencePenalty: &pres, FrequencyPenalty: &freq,
			ReasoningEffort: "low", ThinkingType: "disabled", TimeoutSec: 5,
		},
		PrimaryFallback: config.ModelEndpointConfig{
			BaseURL: srv.URL, Model: "glm-5.4",
			PresencePenalty: &pres, FrequencyPenalty: &freq, TimeoutSec: 5,
		},
	})

	// Historical tool call without extra_content (e.g. from prior GLM turn) plus one with a real Gemini signature.
	realSig := json.RawMessage(`{"google":{"thought_signature":"real-sig"}}`)
	msgs := []ChatMessage{
		{Role: "user", Content: "check time"},
		{Role: "assistant", ExtraContent: realSig, ToolCalls: []ToolCall{
			{ID: "tc-legacy", Type: "function", Function: ToolCallFunction{Name: "old_tool", Arguments: "{}"}},
			{ID: "tc-gemini", Type: "function", Function: ToolCallFunction{Name: "new_tool", Arguments: "{}"}, ExtraContent: realSig},
		}},
		{Role: "tool", ToolCallID: "tc-legacy", Name: "old_tool", Content: "old"},
		{Role: "tool", ToolCallID: "tc-gemini", Name: "new_tool", Content: "new"},
	}

	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{Messages: msgs})
	if err != nil {
		t.Fatalf("Gemini Chat failed: %v", err)
	}
	if len(resp.ToolCalls) != 1 || !strings.Contains(string(resp.ToolCalls[0].ExtraContent), "tc-sig") {
		t.Fatalf("expected response ToolCall.ExtraContent preserved, got %+v", resp.ToolCalls)
	}
	if !strings.Contains(string(resp.ExtraContent), "msg-sig") {
		t.Fatalf("expected response Message.ExtraContent preserved, got %s", string(resp.ExtraContent))
	}
	// Caller's original slice must NOT be mutated.
	if len(msgs[1].ToolCalls[0].ExtraContent) != 0 {
		t.Fatalf("caller message slice was unexpectedly mutated")
	}
	// Outbound Gemini request must inject skip_thought_signature_validator only on missing signature, and keep realSig.
	rawGemini, _ := json.Marshal(geminiBody)
	if !strings.Contains(string(rawGemini), "skip_thought_signature_validator") || !strings.Contains(string(rawGemini), "real-sig") {
		t.Fatalf("unexpected Gemini outbound payload: %s", string(rawGemini))
	}

	// Non-Gemini endpoint must strip extra_content from historical Gemini frames while retaining frequency_penalty.
	fbResp, err := hub.Chat(context.Background(), "primary_fallback", ChatRequest{Messages: msgs})
	if err != nil || fbResp.Content != "glm-ok" {
		t.Fatalf("fallback Chat failed: resp=%+v err=%v", fbResp, err)
	}
	rawFB, _ := json.Marshal(fallbackBody)
	if strings.Contains(string(rawFB), "extra_content") || strings.Contains(string(rawFB), "thought_signature") {
		t.Fatalf("non-Gemini endpoint should strip Gemini extra_content, got: %s", string(rawFB))
	}
	if _, hasFreq := fallbackBody["frequency_penalty"]; !hasFreq {
		t.Fatalf("non-Gemini endpoint should preserve frequency_penalty, got: %s", string(rawFB))
	}
}

func TestPerEndpointProxyURL(t *testing.T) {
	var proxyHits, directHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "via-proxy"}}},
		})
	}))
	defer proxySrv.Close()

	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		directHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "direct"}}},
		})
	}))
	defer directSrv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL: "http://upstream.invalid/v1", ProxyURL: proxySrv.URL, Model: "gemini-4-neon", TimeoutSec: 5,
		},
		PrimaryFallback: config.ModelEndpointConfig{
			BaseURL: directSrv.URL, Model: "glm-5.4", TimeoutSec: 5,
		},
		Fast: config.ModelEndpointConfig{
			BaseURL: "http://upstream.invalid/v1", ProxyURL: "ftp://bad-scheme:1234", Model: "m", TimeoutSec: 5,
		},
	})

	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}})
	if err != nil || resp.Content != "via-proxy" || proxyHits.Load() != 1 {
		t.Fatalf("expected primary routed via proxy_url, got resp=%+v hits=%d err=%v", resp, proxyHits.Load(), err)
	}
	fbResp, err := hub.Chat(context.Background(), "primary_fallback", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}})
	if err != nil || fbResp.Content != "direct" || directHits.Load() != 1 || proxyHits.Load() != 1 {
		t.Fatalf("expected fallback with own base_url to bypass primary proxy, got resp=%+v direct=%d proxy=%d err=%v",
			fbResp, directHits.Load(), proxyHits.Load(), err)
	}
	if _, err := hub.Chat(context.Background(), "fast", ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "hi"}}}); err == nil {
		t.Fatal("expected invalid proxy_url scheme to fail")
	}
}

func TestGeminiMaxTokensHeadroomAndPrimaryTimeoutFailover(t *testing.T) {
	var seenGeminiMaxTok, seenGLMMaxTok float64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body["model"] {
		case "gemini-4-hydrogen":
			seenGeminiMaxTok, _ = body["max_tokens"].(float64)
			if msgs, ok := body["messages"].([]any); ok && len(msgs) > 0 {
				if m, _ := msgs[0].(map[string]any); m["content"] == "slow-turn" {
					time.Sleep(250 * time.Millisecond)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "gemini-ok"}}},
			})
		default:
			seenGLMMaxTok, _ = body["max_tokens"].(float64)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "fallback-ok"}}},
			})
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL, Model: "gemini-4-hydrogen", ReasoningEffort: "low", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "glm-5.4", TimeoutSec: 5},
	})
	if !hub.HasPrimaryFallback() {
		t.Fatal("expected HasPrimaryFallback=true")
	}

	// 1. Short MaxTokens on Gemini gets thinking headroom (+1024); non-Gemini keeps exact value.
	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "diary"}}, MaxTokens: 160,
	})
	if err != nil || resp.Content != "gemini-ok" {
		t.Fatalf("gemini chat failed: resp=%+v err=%v", resp, err)
	}
	if int(seenGeminiMaxTok) != 160+geminiThinkingTokenHeadroom {
		t.Fatalf("expected Gemini max_tokens=%d, got %.0f", 160+geminiThinkingTokenHeadroom, seenGeminiMaxTok)
	}
	if _, err := hub.Chat(context.Background(), "primary_fallback", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "diary"}}, MaxTokens: 160,
	}); err != nil {
		t.Fatalf("fallback chat failed: %v", err)
	}
	if int(seenGLMMaxTok) != 160 {
		t.Fatalf("expected non-Gemini max_tokens=160, got %.0f", seenGLMMaxTok)
	}

	// 2. PrimaryTimeout fails over promptly to primary_fallback without cancelling caller ctx.
	fbResp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "slow-turn"}}, PrimaryTimeout: 60 * time.Millisecond,
	})
	if err != nil || !fbResp.FallbackUsed || fbResp.Content != "fallback-ok" {
		t.Fatalf("expected fast failover on PrimaryTimeout, got resp=%+v err=%v", fbResp, err)
	}
}

func TestNormalizeGemini4ReasoningEffort(t *testing.T) {
	ep4 := config.ModelEndpointConfig{BaseURL: "https://generativelanguage.googleapis.com/v1beta/openai", Model: "gemini-4-hydrogen"}
	for _, eff := range []string{"none", "minimal", "MINIMAL"} {
		req := ChatRequest{Model: ep4.Model, ReasoningEffort: eff}
		normalizeChatRequest(ep4, &req)
		if req.ReasoningEffort != "low" {
			t.Fatalf("gemini-4 effort %q should normalize to low, got %q", eff, req.ReasoningEffort)
		}
	}
	epHelium := config.ModelEndpointConfig{BaseURL: "https://generativelanguage.googleapis.com/v1beta/openai", Model: "gemini-helium"}
	for _, eff := range []string{"none", "minimal", "MINIMAL"} {
		req := ChatRequest{Model: epHelium.Model, ReasoningEffort: eff, MaxTokens: 100}
		normalizeChatRequest(epHelium, &req)
		if req.ReasoningEffort != "minimal" {
			t.Fatalf("gemini-helium effort %q should normalize to minimal, got %q", eff, req.ReasoningEffort)
		}
		if req.MaxTokens != 356 {
			t.Fatalf("gemini-helium minimal should reserve 256 headroom (got %d)", req.MaxTokens)
		}
	}
	epFallback := config.ModelEndpointConfig{BaseURL: "https://api.example.com/v4", Model: "fallback-chat", ReasoningEffort: "low"}
	reqFB := ChatRequest{Model: epFallback.Model, ReasoningEffort: "minimal"}
	normalizeChatRequest(epFallback, &reqFB)
	if reqFB.ReasoningEffort != "low" {
		t.Fatalf("non-gemini fallback should downgrade minimal to endpoint default low, got %q", reqFB.ReasoningEffort)
	}
	ep3 := config.ModelEndpointConfig{BaseURL: "https://generativelanguage.googleapis.com/v1beta/openai", Model: "gemini-3.8-flash"}
	req3 := ChatRequest{Model: ep3.Model, ReasoningEffort: "minimal"}
	normalizeChatRequest(ep3, &req3)
	if req3.ReasoningEffort != "none" {
		t.Fatalf("gemini-3.8 minimal should normalize to none, got %q", req3.ReasoningEffort)
	}
}

func TestCircuitBreakerTripCooldownNotShortenedByConcurrentRecord(t *testing.T) {
	cb := NewCircuitBreaker("distill", 3, 30*time.Second)
	cb.Trip(errors.New("503 unified memory"), 3*time.Minute)
	remBefore := cb.RemainingCooldown()
	if remBefore < 2*time.Minute+50*time.Second {
		t.Fatalf("expected ~3m cooldown after Trip, got %v", remBefore)
	}
	// Simulate concurrent in-flight calls failing afterwards with normal 30s openDuration.
	for range 3 {
		cb.Record(errors.New("concurrent failure"))
	}
	remAfter := cb.RemainingCooldown()
	if remAfter < 2*time.Minute+50*time.Second {
		t.Fatalf("expected concurrent Record() not to shorten active 3m Trip() cooldown, got %v", remAfter)
	}
}

func TestCircuitBreakerExponentialBackoffAndErrorSink(t *testing.T) {
	cb := NewCircuitBreaker("primary", 2, 25*time.Millisecond)
	for range 2 {
		_ = cb.Allow()
		cb.Record(errors.New("err"))
	}
	rem1 := cb.RemainingCooldown()
	if rem1 <= 0 || rem1 > 35*time.Millisecond {
		t.Fatalf("expected initial ~25ms cooldown, got %v", rem1)
	}
	// First half-open probe fails -> should back off to ~50ms (2x).
	time.Sleep(30 * time.Millisecond)
	if err := cb.Allow(); err != nil {
		t.Fatalf("expected 1st half-open probe allowed: %v", err)
	}
	cb.Record(errors.New("probe fail 1"))
	rem2 := cb.RemainingCooldown()
	if rem2 < 35*time.Millisecond {
		t.Fatalf("expected doubled cooldown (~50ms) after failed half-open probe, got %v", rem2)
	}
	// Second half-open probe fails -> should back off to ~100ms (4x).
	time.Sleep(55 * time.Millisecond)
	if err := cb.Allow(); err != nil {
		t.Fatalf("expected 2nd half-open probe allowed: %v", err)
	}
	cb.Record(errors.New("probe fail 2"))
	rem3 := cb.RemainingCooldown()
	if rem3 < 75*time.Millisecond {
		t.Fatalf("expected 4x cooldown (~100ms) after 2nd failed half-open probe, got %v", rem3)
	}
	// Third half-open probe succeeds -> resets consecOpens so next open starts back at 25ms.
	time.Sleep(105 * time.Millisecond)
	if err := cb.Allow(); err != nil {
		t.Fatalf("expected 3rd half-open probe allowed: %v", err)
	}
	cb.Record(nil)
	for range 2 {
		_ = cb.Allow()
		cb.Record(errors.New("fresh err"))
	}
	if remReset := cb.RemainingCooldown(); remReset > 35*time.Millisecond {
		t.Fatalf("expected backoff reset to base 25ms after recovery, got %v", remReset)
	}

	// Verify Hub.SetErrorSink captures primary->fallback transition with HTTP status classification.
	priSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"rate limit"}`, http.StatusTooManyRequests)
	}))
	defer priSrv.Close()
	fbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "ok"}}},
		})
	}))
	defer fbSrv.Close()
	hub := NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: priSrv.URL, Model: "pri-m", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{BaseURL: fbSrv.URL, Model: "fb-m", TimeoutSec: 5},
	})
	var got []ErrorEvent
	hub.SetErrorSink(func(ev ErrorEvent) { got = append(got, ev) })
	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	})
	if err != nil || !resp.FallbackUsed {
		t.Fatalf("expected fallback success, got resp=%+v err=%v", resp, err)
	}
	if len(got) != 1 || got[0].Role != "primary" || got[0].StatusCode != 429 || got[0].ErrKind != "rate_limit_429" || !got[0].FallbackUsed {
		t.Fatalf("unexpected error sink events: %+v", got)
	}
}

func TestEmbedQueryPrefixAndMultimodal(t *testing.T) {
	var seenInputs []any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		in, _ := body["input"].([]any)
		seenInputs = append(seenInputs, in...)
		data := make([]map[string]any, len(in))
		for i := range in {
			// Intentionally omit "index" on 2nd+ items to verify positional fallback too.
			if i == 0 {
				data[i] = map[string]any{"index": 0, "embedding": []float32{1, float32(i)}}
			} else {
				data[i] = map[string]any{"embedding": []float32{1, float32(i)}}
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Embed: config.ModelEndpointConfig{
			BaseURL:     srv.URL,
			Model:       "mm-embed",
			Multimodal:  true,
			QueryPrefix: "Query: ",
			MaxBatch:    16,
		},
	})
	if !hub.IsEmbedMultimodal() {
		t.Fatalf("expected IsEmbedMultimodal() == true")
	}

	qVecs, err := hub.EmbedQuery(context.Background(), []string{"hello", "world"})
	if err != nil || len(qVecs) != 2 || qVecs[1][1] != 1 {
		t.Fatalf("EmbedQuery failed: vecs=%+v err=%v", qVecs, err)
	}
	if s, ok := seenInputs[0].(string); !ok || s != "Query: hello" {
		t.Fatalf("expected query_prefix applied, got %#v", seenInputs[0])
	}

	kbVecs, err := hub.EmbedKBQuery(context.Background(), []string{"kyoto itinerary"})
	if err != nil || len(kbVecs) != 1 {
		t.Fatalf("EmbedKBQuery failed: vecs=%+v err=%v", kbVecs, err)
	}
	if s, ok := seenInputs[2].(string); !ok || s != "kyoto itinerary" {
		t.Fatalf("EmbedKBQuery must NOT reuse memory QueryPrefix when KBQueryPrefix is unset, got %#v", seenInputs[2])
	}

	mmVecs, err := hub.EmbedMultimodal(context.Background(), []EmbedInput{
		{Text: "happy cat", Images: []string{"data:image/jpeg;base64,AAAA"}},
		{Text: "text fallback"},
	})
	if err != nil || len(mmVecs) != 2 || mmVecs[1][1] != 1 {
		t.Fatalf("EmbedMultimodal failed: vecs=%+v err=%v", mmVecs, err)
	}
	m0, ok := seenInputs[3].(map[string]any)
	if !ok || m0["text"] != "happy cat" {
		t.Fatalf("expected multimodal object input, got %#v", seenInputs[2])
	}
}

func TestRedactSecretIgnoresShortPlaceholders(t *testing.T) {
	rawErr := errors.New(`Post "http://198.51.100.11:8088/v1/audio/transcriptions": context deadline exceeded`)
	// Short placeholder key like "1" or "dummy" must NOT corrupt URLs/IPs/versions.
	if got := redactSecretError(rawErr, "1"); got.Error() != rawErr.Error() {
		t.Fatalf("short secret corrupted error: %q", got.Error())
	}
	if got := redactBody([]byte(`http://198.51.100.11:8088/v1/models`), "dummy", 200); got != `http://198.51.100.11:8088/v1/models` {
		t.Fatalf("placeholder secret corrupted body: %q", got)
	}
	// Real secrets (>=6 chars) must still be redacted cleanly.
	secret := "test-secret-token-99"
	leakedErr := errors.New("upstream failed key=" + secret + " status=500")
	if got := redactSecretError(leakedErr, secret); strings.Contains(got.Error(), secret) || !strings.Contains(got.Error(), "[REDACTED]") {
		t.Fatalf("expected real secret redacted in error, got %q", got.Error())
	}
	if got := redactBody([]byte("token="+secret), secret, 200); strings.Contains(got, secret) || !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("expected real secret redacted in body, got %q", got)
	}
}

func TestNormalizeChatRequestStripsGeminiMediumDetailForNonGemini(t *testing.T) {
	origParts := []ContentPart{
		{Type: "text", Text: "看图"},
		{Type: "image_url", ImageURL: &ImageURL{URL: "data:image/jpeg;base64,AA==", Detail: "medium"}},
	}
	origMsgs := []ChatMessage{{Role: "user", Content: origParts}}

	// Gemini keeps "medium" intact.
	gemReq := ChatRequest{Model: "gemini-helium", Messages: origMsgs}
	normalizeChatRequest(config.ModelEndpointConfig{BaseURL: "https://generativelanguage.googleapis.com/v1beta/openai", Model: "gemini-helium"}, &gemReq)
	gp := gemReq.Messages[0].Content.([]ContentPart)
	if gp[1].ImageURL.Detail != "medium" {
		t.Fatalf("expected Gemini request to keep detail=medium, got %q", gp[1].ImageURL.Detail)
	}

	// Non-Gemini (e.g. Zhipu fallback) strips "medium" -> "" without mutating caller's slice.
	zhipuReq := ChatRequest{Model: "glm-5.4", Messages: origMsgs}
	normalizeChatRequest(config.ModelEndpointConfig{BaseURL: "https://open.bigmodel.cn/api/coding/paas/v4", Model: "glm-5.4"}, &zhipuReq)
	zp := zhipuReq.Messages[0].Content.([]ContentPart)
	if zp[1].ImageURL.Detail != "" {
		t.Fatalf("expected non-Gemini request to strip detail=medium, got %q", zp[1].ImageURL.Detail)
	}
	if origParts[1].ImageURL.Detail != "medium" {
		t.Fatalf("normalizeChatRequest must not mutate caller-owned ContentPart slice")
	}
}
