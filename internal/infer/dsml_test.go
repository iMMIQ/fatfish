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

func TestParseLeakedDSMLToolCalls(t *testing.T) {
	raw := "先查一下\n<｜｜DSML｜｜ calls>\n" +
		"<｜｜DSML｜｜ invoke name=\"deepseek_search\">\n" +
		"<｜｜DSML｜｜ parameter name=\"count\" string=\"false\">10</｜｜DSML｜｜ parameter>\n" +
		"<｜｜DSML｜｜ parameter name=\"query\" string=\"true\">2027 春节 攻略</｜｜DSML｜｜ parameter>\n" +
		"</｜｜DSML｜｜ invoke>\n" +
		"<｜｜DSML｜｜ invoke name=\"forbidden_tool\">\n" +
		"<｜｜DSML｜｜ parameter name=\"x\" string=\"true\">1</｜｜DSML｜｜ parameter>\n" +
		"</｜｜DSML｜｜ invoke>\n" +
		"</｜｜DSML｜｜ calls>"

	if !ContainsDSMLToolLeak(raw) {
		t.Fatalf("expected ContainsDSMLToolLeak=true")
	}
	cleaned, calls := ParseLeakedDSMLToolCalls(raw, map[string]bool{"deepseek_search": true})
	if cleaned != "先查一下" {
		t.Fatalf("unexpected cleaned text: %q", cleaned)
	}
	if len(calls) != 1 || calls[0].Function.Name != "deepseek_search" {
		t.Fatalf("expected 1 recovered deepseek_search call, got %+v", calls)
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(calls[0].Function.Arguments), &args); err != nil {
		t.Fatalf("unmarshal recovered args: %v", err)
	}
	if args["count"] != float64(10) || args["query"] != "2027 春节 攻略" {
		t.Fatalf("unexpected recovered args: %#v", args)
	}

	if got := StripDSMLMarkup("hello <|DSML| calls><|DSML| invoke name=\"foo\">"); got != "hello" {
		t.Fatalf("StripDSMLMarkup failed: %q", got)
	}
}

func TestChatOnceDSMLRecoveryEOFRetryAndCancelUsage(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			// Simulate proxy dropping a pooled connection before sending response headers.
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"choices": [{
				"finish_reason": "stop",
				"message": {
					"content": "<｜｜DSML｜｜ calls><｜｜DSML｜｜ invoke name=\"quote\"><｜｜DSML｜｜ parameter name=\"symbol\" string=\"true\">AAPL</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>"
				}
			}],
			"usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}
		}`))
	}))
	defer srv.Close()

	hub := NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL:    srv.URL,
			APIKey:     "test-key",
			Model:      "deepseek-flash",
			TimeoutSec: 5,
		},
	})
	var usageEvents []UsageEvent
	hub.SetUsageSink(func(ev UsageEvent) { usageEvents = append(usageEvents, ev) })

	resp, err := hub.Chat(context.Background(), "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "查苹果股价"}},
		Tools:    []ToolDefinition{{Type: "function", Function: ToolFunctionDefinition{Name: "quote"}}},
	})
	if err != nil {
		t.Fatalf("expected EOF retry + DSML recovery to succeed, got err=%v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 HTTP hits (1 EOF + 1 retry), got %d", hits.Load())
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].Function.Name != "quote" {
		t.Fatalf("expected recovered quote tool call, got %+v (content=%q)", resp.ToolCalls, resp.Content)
	}
	if resp.Content != "" {
		t.Fatalf("expected stripped empty content after DSML recovery, got %q", resp.Content)
	}

	// Pre-canceled context should not pollute api_usage_daily with IsError=true.
	before := len(usageEvents)
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := hub.Chat(cctx, "primary", ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "canceled"}},
	}); err == nil {
		t.Fatalf("expected error on canceled ctx")
	}
	if len(usageEvents) != before {
		t.Fatalf("expected canceled request not to emit usage error, got %+v", usageEvents[before:])
	}
}
