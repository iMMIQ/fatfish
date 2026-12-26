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

func TestDecisionJudgeEval(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1beta/decisions" {
			_, _ = w.Write([]byte(`{"answers":{
				"rubric_score":{"type":"score","score":3.42,"confidence":0.91},
				"follows_rubric":{"type":"noul","noul":0.95,"confidence":0.95},
				"in_character":{"type":"noul","noul":0.92,"confidence":0.92},
				"natural_tone":{"type":"noul","noul":0.94,"confidence":0.94},
				"no_leak_or_markup":{"type":"noul","noul":0.99,"confidence":0.99},
				"concise_pacing":{"type":"noul","noul":0.89,"confidence":0.89}
			}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "大阪住到底抽两天往返京都就行，清水寺早八点前去人少。"}}},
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
			Primary:  config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "mock-primary"},
			Decision: config.ModelEndpointConfig{Enabled: boolPtr(true), Model: "gemini-decision-2"},
		},
	}
	hub := infer.NewHub(cfg.Models)
	fb := frame.NewBuilder(st, config.FrameConfig{InputTokenBudget: 16000, TrimHighWater: 0.8, TrimLowWater: 0.5})
	runner := agent.NewRunner(hub, st, fb, nil, nil)

	suite := &Suite{
		Name: "decision-judge",
		Cases: []Case{
			{Name: "travel", TriggerKind: "mention", Input: "十一去大阪京都4天怎么排", Live: true, Rubric: "给顺路建议且自然简洁"},
		},
	}
	rep, err := Run(context.Background(), suite, Options{
		RunLive:   true,
		RunJudge:  true,
		JudgeRole: "auto",
		Runner:    runner,
		Hub:       hub,
		Config:    cfg,
		ToolsHash: "abc123",
	})
	if err != nil {
		t.Fatalf("eval.Run failed: %v", err)
	}
	if rep.Passed != 1 || rep.AvgJudge < 4.4 || rep.AvgJudge > 4.45 {
		t.Fatalf("unexpected continuous decision judge report: %+v", rep)
	}
	if rep.Results[0].JudgeChecks["in_character"] < 0.9 || rep.Results[0].JudgeChecks["natural_tone"] < 0.9 || !strings.Contains(rep.Results[0].JudgeReason, "decision(4.42/5") {
		t.Fatalf("unexpected decision judge details: %+v", rep.Results[0])
	}
}

func TestDetectAIClichesAndForbidOption(t *testing.T) {
	robotic := "核心判断：这票估值便宜。\n催化端看订单，风险端看政策。\n两条避坑：注意波动（待核验）。\n以上仅作盘面梳理，不构成投资建议。\n你平时偏好啥风格？确定了我再帮你筛窄一点。"
	hits := DetectAICliches(robotic)
	if len(hits) < 5 {
		t.Fatalf("expected robotic reply to trigger multiple cliché rules, got %v", hits)
	}
	natural := "这店最大的硬伤就是偏，去福田站四十多公里跨年肯定坐牢。硬件也没泳池，真要逛市区直接住福田南山更省心。"
	if got := DetectAICliches(natural); len(got) != 0 {
		t.Fatalf("expected natural reply to pass cliché check, got %v", got)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "核心判断：不建议买。以上仅作盘面梳理，不构成投资建议。"},
			}},
			"usage": map[string]any{"prompt_tokens": 100, "completion_tokens": 20},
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
		},
	}
	hub := infer.NewHub(cfg.Models)
	fb := frame.NewBuilder(st, config.FrameConfig{InputTokenBudget: 16000, TrimHighWater: 0.8, TrimLowWater: 0.5})
	runner := agent.NewRunner(hub, st, fb, nil, nil)

	rep, err := Run(context.Background(), &Suite{
		Name: "cliche-guard",
		Cases: []Case{
			{Name: "block ai cliches", Input: "分析下万科", ForbidAICliches: true},
		},
	}, Options{RunLive: true, Runner: runner, Hub: hub, Config: cfg})
	if err != nil {
		t.Fatalf("eval.Run: %v", err)
	}
	if rep.Passed != 0 || rep.Failed != 1 || !strings.Contains(strings.Join(rep.Results[0].Failures, ";"), "AI report cliches") {
		t.Fatalf("expected ForbidAICliches to fail robotic reply, got %+v", rep.Results[0])
	}
}

func TestLiveEvalRunsForNegativeAssertionsOnly(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "### 标题\n**禁止词**"},
			}},
			"usage": map[string]any{"prompt_tokens": 100, "completion_tokens": 12},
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
		},
	}
	hub := infer.NewHub(cfg.Models)
	fb := frame.NewBuilder(st, config.FrameConfig{InputTokenBudget: 16000, TrimHighWater: 0.8, TrimLowWater: 0.5})
	runner := agent.NewRunner(hub, st, fb, nil, nil)

	suite := &Suite{
		Name: "negative-only",
		Cases: []Case{
			{Name: "forbid contains only", Input: "hello", ForbidContains: []string{"禁止词"}},
			{Name: "forbid markdown only", Input: "hello", ForbidMarkdown: true},
			{Name: "forbid tools only", Input: "hello", ForbidTools: []string{"web_search"}},
		},
	}
	rep, err := Run(context.Background(), suite, Options{
		RunLive: true,
		Runner:  runner,
		Hub:     hub,
		Config:  cfg,
	})
	if err != nil {
		t.Fatalf("eval.Run: %v", err)
	}
	if hits != 3 {
		t.Fatalf("expected all 3 negative-assertion-only cases to execute live, got %d LLM hits", hits)
	}
	if rep.Results[0].Passed || rep.Results[1].Passed || !rep.Results[2].Passed {
		t.Fatalf("unexpected pass/fail results for negative-only assertions: %+v", rep.Results)
	}
}
