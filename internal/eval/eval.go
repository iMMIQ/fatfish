package eval

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/room"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

// Suite represents a YAML offline/live evaluation suite for fatfish.
type Suite struct {
	Name  string `yaml:"name"`
	Cases []Case `yaml:"cases"`
}

// Case defines a single deterministic routing and/or live agent evaluation scenario.
type Case struct {
	Name                 string   `yaml:"name"`
	TriggerKind          string   `yaml:"trigger_kind"`
	Input                string   `yaml:"input"`
	InAdvisoryThread     bool     `yaml:"in_advisory_thread,omitempty"`
	PrevDomain           string   `yaml:"prev_domain,omitempty"`
	ExpectAdvisoryDomain *string  `yaml:"expect_advisory_domain,omitempty"`
	Live                 bool     `yaml:"live,omitempty"`
	ExpectSkip           *bool    `yaml:"expect_skip,omitempty"`
	ExpectToolsAny       []string `yaml:"expect_tools_any,omitempty"`
	ForbidTools          []string `yaml:"forbid_tools,omitempty"`
	ExpectContains       []string `yaml:"expect_contains,omitempty"`
	ForbidContains       []string `yaml:"forbid_contains,omitempty"`
	ForbidMarkdown       bool     `yaml:"forbid_markdown,omitempty"`
	Rubric               string   `yaml:"rubric,omitempty"`
}

// CaseResult holds the execution result and diagnostics for one Case.
type CaseResult struct {
	Name           string
	Passed         bool
	Failures       []string
	DetectedDomain string
	ReplyText      string
	ToolsCalled    []string
	PromptTokens   int
	CachedTokens   int
	LatencyMs      int64
	JudgeScore     int
	JudgeReason    string
}

// Report summarizes an entire Suite run.
type Report struct {
	SuiteName    string
	Total        int
	Passed       int
	Failed       int
	AvgLatencyMs int64
	AvgJudge     float64
	Results      []CaseResult
}

// Options configures how Suite cases are executed.
type Options struct {
	RunLive   bool
	RunJudge  bool
	JudgeRole string
	Runner    *agent.Runner
	Hub       *infer.Hub
	Config    *config.Config
	ToolsHash string
}

// LoadSuite parses a YAML eval suite file from disk.
func LoadSuite(path string) (*Suite, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("eval: read %s: %w", path, err)
	}
	var s Suite
	if err := yaml.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("eval: parse %s: %w", path, err)
	}
	return &s, nil
}

// Run executes deterministic routing checks and (when opts.RunLive is true) isolated live LLM turns.
func Run(ctx context.Context, suite *Suite, opts Options) (*Report, error) {
	if suite == nil {
		return nil, fmt.Errorf("eval: nil suite")
	}
	rep := &Report{SuiteName: suite.Name, Total: len(suite.Cases), Results: make([]CaseResult, 0, len(suite.Cases))}
	var totalLat int64
	var liveCount, judgeSum, judgeCount int

	for idx, tc := range suite.Cases {
		res := CaseResult{Name: cmp.Or(tc.Name, fmt.Sprintf("case-%d", idx+1)), Passed: true}
		trigKind := cmp.Or(strings.TrimSpace(tc.TriggerKind), "mention")
		dom := room.DetectAdvisoryDomainWithPrev(tc.Input, trigKind, tc.InAdvisoryThread, room.AdvisoryDomain(tc.PrevDomain))
		res.DetectedDomain = string(dom)

		if tc.ExpectAdvisoryDomain != nil && res.DetectedDomain != strings.TrimSpace(*tc.ExpectAdvisoryDomain) {
			res.Passed = false
			res.Failures = append(res.Failures, fmt.Sprintf("advisory_domain=%q want=%q", res.DetectedDomain, *tc.ExpectAdvisoryDomain))
		}

		if opts.RunLive && (tc.Live || len(tc.ExpectToolsAny) > 0 || len(tc.ExpectContains) > 0 || tc.ExpectSkip != nil || tc.Rubric != "") {
			if opts.Runner == nil || opts.Config == nil {
				res.Passed = false
				res.Failures = append(res.Failures, "live eval requested but runner/config unavailable")
			} else {
				liveCount++
				runLiveCase(ctx, tc, trigKind, dom, opts, &res)
				totalLat += res.LatencyMs
				if res.JudgeScore > 0 {
					judgeSum += res.JudgeScore
					judgeCount++
				}
			}
		}

		if res.Passed {
			rep.Passed++
		} else {
			rep.Failed++
		}
		rep.Results = append(rep.Results, res)
	}
	if liveCount > 0 {
		rep.AvgLatencyMs = totalLat / int64(liveCount)
	}
	if judgeCount > 0 {
		rep.AvgJudge = float64(judgeSum) / float64(judgeCount)
	}
	return rep, nil
}

func runLiveCase(ctx context.Context, tc Case, trigKind string, dom room.AdvisoryDomain, opts Options, res *CaseResult) {
	now := time.Now().In(opts.Config.Location())
	userText := fmt.Sprintf("[%s] EvalUser(990001): %s", now.Format("15:04"), tc.Input)
	switch dom {
	case room.AdvisoryDomainTravel:
		userText += "\n[模式: 旅游攻略]"
	case room.AdvisoryDomainFinance:
		userText += "\n[模式: 金融研判]"
	case room.AdvisoryDomainTech:
		userText += "\n[模式: 技术排错]"
	case room.AdvisoryDomainGeneral:
		userText += "\n[模式: 攻略咨询]"
	}
	seg := &store.SegmentRecord{
		ID:             900001,
		ChannelID:      model.MakeChannelID("eval", "0", model.ChannelGroup, "0"),
		ScopeHash:      frame.ScopeHash(opts.Config.PersonaHash, opts.ToolsHash, opts.Config.Models.Primary.Model),
		PinnedSnapshot: "[Session Time]\n" + now.Format("2006-01-02 15:04 (Mon)"),
	}
	in := agent.TurnInput{
		ChannelID:    seg.ChannelID,
		Epoch:        1,
		Segment:      seg,
		UserPayload:  frame.StoredFramePayload{Role: "user", Text: userText},
		PersonaText:  opts.Config.PersonaText,
		SenderID:     "990001",
		SenderName:   "EvalUser",
		TriggerKind:  trigKind,
		AdvisoryMode: dom != room.AdvisoryDomainNone,
	}
	if in.AdvisoryMode {
		adv := opts.Config.Policy.Advisory
		in.ReasoningEffort, in.ThinkingType, in.MaxToolIterations = adv.ReasoningEffort, adv.ThinkingType, adv.MaxToolIterations
		in.Temperature = adv.Temperature
	} else if eff := strings.TrimSpace(opts.Config.Policy.CasualReasoningEffort); eff != "" {
		in.ReasoningEffort = eff
	}

	turnCtx, cancel := context.WithTimeout(ctx, 75*time.Second)
	defer cancel()
	out, err := opts.Runner.Run(turnCtx, in)
	if err != nil {
		res.Passed = false
		res.Failures = append(res.Failures, "runner error: "+err.Error())
		return
	}
	res.ReplyText = room.SanitizeReplyMarkdown(out.Text)
	res.ToolsCalled = out.Stats.ToolNames
	res.PromptTokens = out.Stats.PromptTokens
	res.CachedTokens = out.Stats.CachedTokens
	res.LatencyMs = out.Stats.TotalLatencyMs

	if tc.ExpectSkip != nil && out.Skipped != *tc.ExpectSkip {
		res.Passed = false
		res.Failures = append(res.Failures, fmt.Sprintf("skipped=%v want=%v", out.Skipped, *tc.ExpectSkip))
	}
	if len(tc.ExpectToolsAny) > 0 {
		hit := false
		for _, want := range tc.ExpectToolsAny {
			if slices.ContainsFunc(res.ToolsCalled, func(got string) bool { return strings.Contains(strings.ToLower(got), strings.ToLower(want)) }) {
				hit = true
				break
			}
		}
		if !hit {
			res.Passed = false
			res.Failures = append(res.Failures, fmt.Sprintf("expected one of tools %v, got %v", tc.ExpectToolsAny, res.ToolsCalled))
		}
	}
	for _, bad := range tc.ForbidTools {
		if slices.ContainsFunc(res.ToolsCalled, func(got string) bool { return strings.Contains(strings.ToLower(got), strings.ToLower(bad)) }) {
			res.Passed = false
			res.Failures = append(res.Failures, fmt.Sprintf("forbidden tool %q was called", bad))
		}
	}
	for _, want := range tc.ExpectContains {
		if !strings.Contains(strings.ToLower(res.ReplyText), strings.ToLower(want)) {
			res.Passed = false
			res.Failures = append(res.Failures, fmt.Sprintf("reply missing %q", want))
		}
	}
	for _, bad := range tc.ForbidContains {
		if strings.Contains(strings.ToLower(res.ReplyText), strings.ToLower(bad)) {
			res.Passed = false
			res.Failures = append(res.Failures, fmt.Sprintf("reply contains forbidden %q", bad))
		}
	}
	if tc.ForbidMarkdown && (strings.Contains(out.Text, "### ") || strings.Contains(out.Text, "**")) {
		res.Passed = false
		res.Failures = append(res.Failures, "raw reply contained Markdown headings/bold markers")
	}
	if opts.RunJudge && strings.TrimSpace(tc.Rubric) != "" && opts.Hub != nil {
		score, reason, jerr := judgeReply(ctx, opts.Hub, cmp.Or(opts.JudgeRole, "fast"), tc.Input, res.ReplyText, tc.Rubric)
		if jerr == nil {
			res.JudgeScore, res.JudgeReason = score, reason
			if score < 3 {
				res.Passed = false
				res.Failures = append(res.Failures, fmt.Sprintf("judge score %d/5 < 3: %s", score, reason))
			}
		}
	}
}

func judgeReply(ctx context.Context, hub *infer.Hub, role, input, reply, rubric string) (int, string, error) {
	type judgeResp struct {
		Score  int    `json:"score"`
		Reason string `json:"reason"`
	}
	prompt := fmt.Sprintf("User Input: %s\n\nBot Reply: %s\n\nRubric: %s\n\nReturn JSON {\"score\": 1..5, \"reason\": \"short Chinese reason\"}.",
		util.ClipRunes(input, 400), util.ClipRunes(reply, 1200), rubric)
	out, err := infer.ChatJSON[judgeResp](ctx, hub, role, infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: "You are a strict QA evaluator for a Chinese group-chat AI assistant. Score 1 (fail) to 5 (excellent) strictly based on the rubric and return JSON only."},
			{Role: "user", Content: prompt},
		},
		MaxTokens: 256,
	})
	if err != nil {
		return 0, "", err
	}
	return min(max(out.Score, 1), 5), strings.TrimSpace(out.Reason), nil
}
