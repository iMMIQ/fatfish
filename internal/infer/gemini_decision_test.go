package infer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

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
