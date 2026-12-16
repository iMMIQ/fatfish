package eval

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/store"
)

func strPtr(s string) *string { return &s }
func boolPtr(b bool) *bool    { return &b }

func TestOfflineAndLiveEvalHarness(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var req infer.ChatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.ResponseFormat != nil {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": `{"score":5,"reason":"回答直接准确无Markdown"}`}}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "大阪住到底抽2天往返京都最省折腾，避坑清水寺早8点前冲。"}}},
			"usage":   map[string]any{"prompt_tokens": 500, "completion_tokens": 25},
		})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	cfg := &config.Config{
		PersonaText: "你是群聊助手。",
		Models: config.ModelsConfig{
			Primary: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "mock-primary"},
			Fast:    config.ModelEndpointConfig{BaseURL: srv.URL, Model: "mock-fast"},
		},
	}
	hub := infer.NewHub(cfg.Models)
	fb := frame.NewBuilder(st, config.FrameConfig{InputTokenBudget: 16000, TrimHighWater: 0.8, TrimLowWater: 0.5})
	runner := agent.NewRunner(hub, st, fb, nil, nil)

	suite := &Suite{
		Name: "smoke",
		Cases: []Case{
			{Name: "route travel", TriggerKind: "mention", Input: "十一去大阪京都玩4天怎么排", ExpectAdvisoryDomain: strPtr("travel"), Live: true, ExpectSkip: boolPtr(false), ExpectContains: []string{"大阪", "京都"}, ForbidMarkdown: true, Rubric: "给出顺路结论和避坑且无Markdown"},
			{Name: "route finance", TriggerKind: "mention", Input: "分析下美股科技股财报与估值", ExpectAdvisoryDomain: strPtr("finance")},
			{Name: "route tech", TriggerKind: "reply", Input: "Docker 配 Nginx 502 怎么排查", ExpectAdvisoryDomain: strPtr("tech")},
			{Name: "casual banter", TriggerKind: "mention", Input: "在干嘛呢", ExpectAdvisoryDomain: strPtr("")},
		},
	}
	rep, err := Run(context.Background(), suite, Options{
		RunLive:   true,
		RunJudge:  true,
		JudgeRole: "fast",
		Runner:    runner,
		Hub:       hub,
		Config:    cfg,
		ToolsHash: "abc123",
	})
	if err != nil {
		t.Fatalf("eval.Run failed: %v", err)
	}
	if rep.Total != 4 || rep.Passed != 4 || rep.Failed != 0 || rep.AvgJudge < 4.9 {
		t.Fatalf("unexpected eval report: %+v", rep)
	}
	if !strings.Contains(rep.Results[0].JudgeReason, "准确") {
		t.Fatalf("expected judge reason populated, got %+v", rep.Results[0])
	}
}
