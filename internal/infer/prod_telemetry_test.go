package infer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
)

func TestLocalMissingModel503FastTripsCircuitAndEmitsTelemetry(t *testing.T) {
	var localHits, cloudHits atomic.Int32
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"No such file or directory (os error 2)","type":"server_error","code":"service_unavailable"}}`))
	}))
	defer localSrv.Close()

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cloudHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"answers": map[string]any{
				"ok": map[string]any{"type": "noul", "noul": 0.91},
			},
			"usage": map[string]any{"total_input_tokens": 50},
		})
	}))
	defer cloudSrv.Close()

	hub := NewHub(config.ModelsConfig{
		Decision: config.ModelEndpointConfig{
			Enabled: boolPtr(true), BaseURL: cloudSrv.URL, APIKey: "k", Model: "gemini-decision-2", TimeoutSec: 5,
		},
		DecisionFallback: config.ModelEndpointConfig{
			Enabled: boolPtr(true), Protocol: "systemone", BaseURL: localSrv.URL, Model: "local-d", TimeoutSec: 5,
		},
		Embed: config.ModelEndpointConfig{
			BaseURL: localSrv.URL, Model: "local-emb", TimeoutSec: 5,
		},
	})

	var mu sync.Mutex
	var errs []ErrorEvent
	var usages []UsageEvent
	hub.SetErrorSink(func(ev ErrorEvent) {
		mu.Lock()
		errs = append(errs, ev)
		mu.Unlock()
	})
	hub.SetUsageSink(func(ev UsageEvent) {
		mu.Lock()
		usages = append(usages, ev)
		mu.Unlock()
	})

	ctx := context.Background()
	req := DecisionRequest{
		InputText:   "hello",
		PreferLocal: true,
		Questions:   map[string]DecisionQuestion{"ok": NoulQ("test")},
	}
	// First call: tries local once -> gets 503 No such file -> immediately trips decision_fallback circuit -> falls back to cloud.
	resp, err := hub.Decide(ctx, req)
	if err != nil || resp == nil || !resp.FallbackUsed {
		t.Fatalf("expected failover to cloud, got resp=%+v err=%v", resp, err)
	}
	if !hub.IsCircuitOpen("decision_fallback") {
		t.Fatalf("expected decision_fallback circuit to trip immediately on missing-model 503")
	}
	if rem := hub.CircuitRemaining("decision_fallback"); rem < 45*time.Second {
		t.Fatalf("expected ~60s cooldown on missing-model 503, got %v", rem)
	}

	// Second call: circuit is open so PreferLocal skips local completely.
	resp2, err := hub.Decide(ctx, req)
	if err != nil || resp2 == nil {
		t.Fatalf("second Decide failed: %v", err)
	}
	if localHits.Load() != 1 || cloudHits.Load() != 2 {
		t.Fatalf("expected local=1 cloud=2 after fast-trip, got local=%d cloud=%d", localHits.Load(), cloudHits.Load())
	}

	// Embed hitting missing-model 503 should also fast-trip and emit usage+error telemetry.
	if _, err := hub.Embed(ctx, []string{"test query"}); err == nil {
		t.Fatalf("expected Embed error on 503")
	}
	if !hub.IsCircuitOpen("embed") {
		t.Fatalf("expected embed circuit to trip immediately on missing-model 503")
	}

	mu.Lock()
	defer mu.Unlock()
	sawDecErr, sawEmbErr := false, false
	for _, ev := range errs {
		if ev.Role == "decision_fallback" && ev.ErrKind == "capacity_503" {
			sawDecErr = true
		}
		if ev.Role == "embed" && ev.ErrKind == "capacity_503" {
			sawEmbErr = true
		}
	}
	if !sawDecErr || !sawEmbErr {
		t.Fatalf("expected capacity_503 ErrorEvents for decision_fallback and embed, got %+v", errs)
	}
	sawDecUsageErr, sawEmbUsageErr := false, false
	for _, u := range usages {
		if u.Role == "decision_fallback" && u.IsError && u.SKU == "decision" {
			sawDecUsageErr = true
		}
		if u.Role == "embed" && u.IsError && u.SKU == "embed" {
			sawEmbUsageErr = true
		}
	}
	if !sawDecUsageErr || !sawEmbUsageErr {
		t.Fatalf("expected error UsageEvents for decision_fallback and embed, got %+v", usages)
	}
}
