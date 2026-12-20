package infer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
)

func boolPtr(v bool) *bool { return &v }

func TestHubDecideMultimodalAndInheritance(t *testing.T) {
	var gotPath, gotKey string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotKey = r.Header.Get("x-goog-api-key")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"answers": {
				"is_meme": {"type":"noul","noul":0.92,"confidence":0.92},
				"domain": {"type":"choice","choice":"tech","probabilities":{"none":0.05,"tech":0.91,"finance":0.04},"confidence":0.91},
				"serious": {"type":"score","score":1.75,"probabilities":{"0":0.05,"1":0.15,"2":0.80},"confidence":0.80}
			},
			"usage": {"total_tokens": 1200, "total_input_tokens": 1200, "total_output_tokens": 0}
		}`))
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL: srv.URL + "/v1beta/openai",
			APIKey:  "test-gemini-key",
			Model:   "gemini-4-hydrogen",
		},
		Decision: config.ModelEndpointConfig{
			Enabled: boolPtr(true),
			Model:   "gemini-decision-2",
		},
	})

	if !hub.HasDecision() || !hub.CanDecide() {
		t.Fatalf("expected decision endpoint enabled via primary inheritance")
	}

	resp, err := hub.Decide(context.Background(), DecisionRequest{
		InputParts: []DecisionInputPart{
			TextPart("help debug this error"),
			ImagePart("image/png", []byte{0x89, 0x50, 0x4e, 0x47}),
		},
		Questions: map[string]DecisionQuestion{
			"is_meme": NoulQ("Is this a meme?"),
			"domain":  ChoiceQ("Topic?", map[string]string{"none": "casual", "tech": "tech", "finance": "finance"}),
			"serious": ScoreQ("Seriousness?", []string{"joke", "light", "serious"}),
		},
	})
	if err != nil {
		t.Fatalf("Decide failed: %v", err)
	}
	if gotPath != "/v1beta/decisions" {
		t.Fatalf("path = %q, want /v1beta/decisions", gotPath)
	}
	if gotKey != "test-gemini-key" {
		t.Fatalf("x-goog-api-key = %q, want test-gemini-key", gotKey)
	}
	if gotBody["model"] != "gemini-decision-2" {
		t.Fatalf("model = %v, want gemini-decision-2", gotBody["model"])
	}
	parts, ok := gotBody["input"].([]any)
	if !ok || len(parts) != 2 {
		t.Fatalf("expected 2 multimodal input parts, got %#v", gotBody["input"])
	}

	p, conf, ok := resp.Noul("is_meme")
	if !ok || p < 0.9 || conf < 0.9 {
		t.Fatalf("unexpected noul answer: p=%v conf=%v ok=%v", p, conf, ok)
	}
	ch, _, _, ok := resp.Choice("domain")
	if !ok || ch != "tech" || resp.ChoiceProb("domain", "tech") < 0.9 {
		t.Fatalf("unexpected choice answer: ch=%q prob=%v", ch, resp.ChoiceProb("domain", "tech"))
	}
	sc, _, _, ok := resp.Score("serious")
	if !ok || sc < 1.7 {
		t.Fatalf("unexpected score answer: sc=%v ok=%v", sc, ok)
	}
	if resp.Usage.TotalInputTokens != 1200 || resp.Usage.TotalOutputTokens != 0 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
}

func TestHubDecideCircuitBreakerAndRerankFallback(t *testing.T) {
	var decisionCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/rerank":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("local rerank down"))
		case "/v1beta/decisions":
			decisionCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"answers": {
					"d0": {"type":"score","score":0.3,"confidence":0.8},
					"d1": {"type":"score","score":2.7,"confidence":0.9}
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Rerank: config.ModelEndpointConfig{
			BaseURL: srv.URL + "/v1",
			Model:   "local-reranker",
		},
		Decision: config.ModelEndpointConfig{
			Enabled: boolPtr(true),
			BaseURL: srv.URL + "/v1beta",
			APIKey:  "k",
			Model:   "gemini-decision-2",
		},
	})

	res, err := hub.Rerank(context.Background(), "docker error", []string{"cat photo", "docker compose bind error"})
	if err != nil {
		t.Fatalf("Rerank fallback failed: %v", err)
	}
	if decisionCalls.Load() != 1 {
		t.Fatalf("expected 1 decision fallback call, got %d", decisionCalls.Load())
	}
	if len(res) != 2 || res[1].Score <= res[0].Score {
		t.Fatalf("unexpected rerank fallback scores: %+v", res)
	}
}

func TestHubDecideSystemOneFallbackAndIndependentTimeout(t *testing.T) {
	var primaryCalls, fallbackCalls atomic.Int32
	var gotAuth, gotPath string
	var gotBody map[string]any

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		// Exceed primary timeout (60ms) to verify independent FallbackTimeout budget.
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer primarySrv.Close()

	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls.Add(1)
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"model": "vllm-d3-mini",
			"answers": {
				"is_meme": {"type":"noul","noul":0.91},
				"domain": {"type":"choice","choice":"tech","probabilities":{"none":0.06,"tech":0.94},"confidence":0.67}
			},
			"usage": {"input_tokens": 512, "output_tokens": 0}
		}`))
	}))
	defer fallbackSrv.Close()

	hub := NewHub(config.ModelsConfig{
		Decision: config.ModelEndpointConfig{
			Enabled:    boolPtr(true),
			Protocol:   "gemini",
			BaseURL:    primarySrv.URL + "/v1beta",
			APIKey:     "cloud-key",
			Model:      "gemini-decision-2",
			TimeoutSec: 5,
		},
		DecisionFallback: config.ModelEndpointConfig{
			Enabled:    boolPtr(true),
			Protocol:   "systemone",
			BaseURL:    fallbackSrv.URL + "/v1",
			APIKey:     "local-key",
			Model:      "vllm-d3-mini",
			TimeoutSec: 5,
		},
	})

	resp, err := hub.Decide(context.Background(), DecisionRequest{
		InputParts: []DecisionInputPart{
			TextPart("check this image"),
			ImagePart("image/png", []byte{0x89, 0x50, 0x4e, 0x47}),
		},
		Questions: map[string]DecisionQuestion{
			"is_meme": NoulQ("Is this a meme?"),
			"domain":  ChoiceQ("Domain?", map[string]string{"none": "casual", "tech": "tech"}),
		},
		Timeout:         60 * time.Millisecond,
		FallbackTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Decide fallback failed: %v", err)
	}
	if primaryCalls.Load() != 1 || fallbackCalls.Load() != 1 {
		t.Fatalf("calls primary=%d fallback=%d, want 1/1", primaryCalls.Load(), fallbackCalls.Load())
	}
	if !resp.FallbackUsed || resp.ModelUsed != "vllm-d3-mini" {
		t.Fatalf("unexpected metadata: FallbackUsed=%v ModelUsed=%q", resp.FallbackUsed, resp.ModelUsed)
	}
	if gotPath != "/v1/systemone" || gotAuth != "Bearer local-key" {
		t.Fatalf("fallback request path=%q auth=%q", gotPath, gotAuth)
	}
	if gotBody["state"] != "check this image" {
		t.Fatalf("unexpected systemone state: %#v", gotBody["state"])
	}
	imgs, ok := gotBody["images"].([]any)
	if !ok || len(imgs) != 1 || !strings.HasPrefix(imgs[0].(string), "data:image/png;base64,") {
		t.Fatalf("unexpected systemone images: %#v", gotBody["images"])
	}
	p, conf, ok := resp.Noul("is_meme")
	if !ok || p < 0.90 || conf < 0.90 {
		t.Fatalf("expected normalized noul confidence: p=%v conf=%v ok=%v", p, conf, ok)
	}
	if resp.Usage.TotalInputTokens != 512 || resp.Usage.TotalTokens != 512 {
		t.Fatalf("unexpected normalized usage: %+v", resp.Usage)
	}
}

func TestHubRerankSkipsSameHostSystemOneFallback(t *testing.T) {
	var systemOneCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/rerank":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("local server down"))
		case "/v1/systemone":
			systemOneCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"answers":{"d0":{"type":"score","score":2.0}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Rerank: config.ModelEndpointConfig{
			BaseURL: srv.URL + "/v1",
			Model:   "local-reranker",
		},
		DecisionFallback: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "systemone",
			BaseURL:  srv.URL + "/v1",
			Model:    "vllm-d3-mini",
		},
	})

	if _, err := hub.Rerank(context.Background(), "query", []string{"doc1", "doc2"}); err == nil {
		t.Fatalf("expected Rerank to fail instead of looping back to same-host systemone fallback")
	}
	if systemOneCalls.Load() != 0 {
		t.Fatalf("expected 0 same-host systemone calls, got %d", systemOneCalls.Load())
	}
}

func TestHubDecidePreferLocalAndStats(t *testing.T) {
	var primaryCalls, localCalls atomic.Int32
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"answers":{"ok":{"type":"noul","noul":0.9,"confidence":0.9}}}`))
	}))
	defer primarySrv.Close()

	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"answers":{"ok":{"type":"noul","noul":0.85}}}`))
	}))
	defer localSrv.Close()

	hub := NewHub(config.ModelsConfig{
		Decision: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "gemini",
			BaseURL:  primarySrv.URL + "/v1beta",
			APIKey:   "cloud-key",
			Model:    "gemini-decision-2",
		},
		DecisionFallback: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "systemone",
			BaseURL:  localSrv.URL + "/v1",
			Model:    "vllm-d3-mini",
		},
	})

	resp, err := hub.Decide(context.Background(), DecisionRequest{
		InputText:   "meme sticker check",
		Questions:   map[string]DecisionQuestion{"ok": NoulQ("Is this a meme?")},
		PreferLocal: true,
		Background:  true,
	})
	if err != nil {
		t.Fatalf("PreferLocal Decide failed: %v", err)
	}
	if localCalls.Load() != 1 || primaryCalls.Load() != 0 {
		t.Fatalf("expected local=1 primary=0, got local=%d primary=%d", localCalls.Load(), primaryCalls.Load())
	}
	if resp.FallbackUsed || resp.ModelUsed != "vllm-d3-mini" {
		t.Fatalf("unexpected response meta (PreferLocal first-choice should not set FallbackUsed): %+v", resp)
	}
	if st := hub.DecisionStats(); st.Calls != 1 || st.Fallbacks != 0 || st.Errors != 0 {
		t.Fatalf("unexpected DecisionStats: %+v", st)
	}
}

func TestHubRerankSystemOneChoiceCalibrationCacheAndProbe(t *testing.T) {
	var s1Calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/systemone" {
			t.Errorf("unexpected path %q, want /v1/systemone", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		s1Calls.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		qs, _ := body["questions"].(map[string]any)
		w.Header().Set("Content-Type", "application/json")
		if _, isPing := qs["ok"]; isPing {
			_, _ = w.Write([]byte(`{"answers":{"ok":{"type":"noul","noul":0.99}}}`))
			return
		}
		if len(qs) != 1 {
			t.Errorf("expected single-doc 1x score question, got %d questions", len(qs))
		}
		state, _ := body["state"].(string)
		switch {
		case strings.Contains(state, "quantum"):
			_, _ = w.Write([]byte(`{"answers":{"rel":{"type":"score","score":0.03}}}`))
		case strings.Contains(state, "tonkotsu ramen"):
			_, _ = w.Write([]byte(`{"answers":{"rel":{"type":"score","score":2.7}}}`))
		default:
			_, _ = w.Write([]byte(`{"answers":{"rel":{"type":"score","score":1.08}}}`))
		}
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Rerank: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "systemone",
			BaseURL:  srv.URL + "/v1",
			APIKey:   "local-key",
			Model:    "vllm-d3-mini",
		},
	})

	if err := hub.ProbeEndpoint(context.Background(), "rerank"); err != nil {
		t.Fatalf("ProbeEndpoint(rerank) failed: %v", err)
	}

	res, err := hub.Rerank(context.Background(), "ramen shop", []string{"sushi place", "tonkotsu ramen guide"})
	if err != nil {
		t.Fatalf("SystemOne score Rerank failed: %v", err)
	}
	if len(res) != 2 || res[1].Score < 0.89 || res[1].Score > 0.91 || res[0].Score < 0.35 || res[0].Score > 0.37 {
		t.Fatalf("unexpected calibrated scores: %+v", res)
	}

	// Second identical call should hit rerankCache without an extra HTTP round-trip.
	callsBefore := s1Calls.Load()
	cached, err := hub.Rerank(context.Background(), "ramen shop", []string{"sushi place", "tonkotsu ramen guide"})
	if err != nil || len(cached) != 2 || s1Calls.Load() != callsBefore {
		t.Fatalf("expected cache hit: err=%v len=%d calls=%d->%d", err, len(cached), callsBefore, s1Calls.Load())
	}

	// Irrelevant query should keep scores near 0 instead of falsely inflating to 1.0.
	irrel, err := hub.Rerank(context.Background(), "quantum decoherence", []string{"cat meme", "dog meme"})
	if err != nil {
		t.Fatalf("irrelevant Rerank failed: %v", err)
	}
	if irrel[0].Score > 0.02 || irrel[1].Score > 0.02 {
		t.Fatalf("expected near-zero scores for irrelevant query, got %+v", irrel)
	}
}

func TestHubRerankSystemOneFallbackToGeminiDecision(t *testing.T) {
	var localCalls, cloudCalls atomic.Int32
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("local systemone down"))
	}))
	defer localSrv.Close()

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cloudCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"answers":{"d0":{"type":"score","score":0.3},"d1":{"type":"score","score":2.7}}}`))
	}))
	defer cloudSrv.Close()

	hub := NewHub(config.ModelsConfig{
		Rerank: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "systemone",
			BaseURL:  localSrv.URL + "/v1",
			Model:    "vllm-d3-mini",
		},
		Decision: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "gemini",
			BaseURL:  cloudSrv.URL + "/v1beta",
			APIKey:   "cloud-key",
			Model:    "gemini-decision-2",
		},
		DecisionFallback: config.ModelEndpointConfig{
			Enabled:  boolPtr(true),
			Protocol: "systemone",
			BaseURL:  localSrv.URL + "/v1",
			Model:    "vllm-d3-mini",
		},
	})

	res, err := hub.Rerank(context.Background(), "docker error", []string{"cat photo", "docker compose bind error"})
	if err != nil {
		t.Fatalf("fallback to gemini decision failed: %v", err)
	}
	if localCalls.Load() != 1 || cloudCalls.Load() != 1 {
		t.Fatalf("expected local=1 cloud=1 (skipping same-host decision_fallback), got local=%d cloud=%d", localCalls.Load(), cloudCalls.Load())
	}
	if len(res) != 2 || res[1].Score <= res[0].Score {
		t.Fatalf("unexpected fallback scores: %+v", res)
	}
}
