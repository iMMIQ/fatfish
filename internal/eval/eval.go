package eval

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"os"
	"regexp"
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
	ForbidAICliches      bool     `yaml:"forbid_ai_cliches,omitempty"`
	Rubric               string   `yaml:"rubric,omitempty"`
}

// CaseResult holds the execution result and diagnostics for one Case.
type CaseResult struct {
	Name            string
	Passed          bool
	Failures        []string
	DetectedDomain  string
	ReplyText       string
	ToolsCalled     []string
	PromptTokens    int
	CachedTokens    int
	LatencyMs       int64
	JudgeScore      int
	JudgeScoreFloat float64
	JudgeChecks     map[string]float64
	JudgeReason     string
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
	var liveCount, judgeCount int
	var judgeSum float64

	for idx, tc := range suite.Cases {
		res := CaseResult{Name: cmp.Or(tc.Name, fmt.Sprintf("case-%d", idx+1)), Passed: true}
		trigKind := cmp.Or(strings.TrimSpace(tc.TriggerKind), "mention")
		dom := room.DetectAdvisoryDomainWithPrev(tc.Input, trigKind, tc.InAdvisoryThread, room.AdvisoryDomain(tc.PrevDomain))
		res.DetectedDomain = string(dom)

		if tc.ExpectAdvisoryDomain != nil && res.DetectedDomain != strings.TrimSpace(*tc.ExpectAdvisoryDomain) {
			res.Passed = false
			res.Failures = append(res.Failures, fmt.Sprintf("advisory_domain=%q want=%q", res.DetectedDomain, *tc.ExpectAdvisoryDomain))
		}

		if opts.RunLive && (tc.Live || len(tc.ExpectToolsAny) > 0 || len(tc.ForbidTools) > 0 || len(tc.ExpectContains) > 0 || len(tc.ForbidContains) > 0 || tc.ForbidMarkdown || tc.ForbidAICliches || tc.ExpectSkip != nil || tc.Rubric != "") {
			if opts.Runner == nil || opts.Config == nil {
				res.Passed = false
				res.Failures = append(res.Failures, "live eval requested but runner/config unavailable")
			} else {
				liveCount++
				runLiveCase(ctx, tc, trigKind, dom, opts, &res)
				totalLat += res.LatencyMs
				if res.JudgeScoreFloat > 0 {
					judgeSum += res.JudgeScoreFloat
					judgeCount++
				} else if res.JudgeScore > 0 {
					judgeSum += float64(res.JudgeScore)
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
		rep.AvgJudge = judgeSum / float64(judgeCount)
	}
	return rep, nil
}

func runLiveCase(ctx context.Context, tc Case, trigKind string, dom room.AdvisoryDomain, opts Options, res *CaseResult) {
	now := time.Now().In(opts.Config.Location())
	userText := fmt.Sprintf("[%s] EvalUser(990001): %s", now.Format("15:04"), tc.Input)
	if dom != room.AdvisoryDomainNone {
		hasLink := strings.Contains(tc.Input, "http://") || strings.Contains(tc.Input, "https://")
		liveVerify := dom == room.AdvisoryDomainTravel && room.NeedsLiveTravelVerify(tc.Input)
		if tag := room.BuildAdvisoryModeTag(tc.Input, hasLink, dom, liveVerify); tag != "" {
			userText += "\n" + tag
		}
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

	timeout := 75 * time.Second
	if in.AdvisoryMode {
		timeout = 135 * time.Second
	}
	turnCtx, cancel := context.WithTimeout(ctx, timeout)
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
	if tc.ForbidAICliches {
		if hits := DetectAICliches(res.ReplyText); len(hits) > 0 {
			res.Passed = false
			res.Failures = append(res.Failures, "reply contained AI report cliches: "+strings.Join(hits, ", "))
		}
	}
	if opts.RunJudge && strings.TrimSpace(tc.Rubric) != "" && opts.Hub != nil {
		role := strings.ToLower(strings.TrimSpace(opts.JudgeRole))
		useDecision := role == "decision" || ((role == "" || role == "auto") && opts.Hub.CanDecide())
		if useDecision {
			if scFloat, checks, reason, jerr := judgeReplyDecision(ctx, opts.Hub, tc.Input, res.ReplyText, tc.Rubric); jerr == nil {
				res.JudgeScoreFloat = scFloat
				res.JudgeScore = min(max(int(math.Round(scFloat)), 1), 5)
				res.JudgeChecks = checks
				res.JudgeReason = reason
				if scFloat < 2.8 {
					res.Passed = false
					res.Failures = append(res.Failures, fmt.Sprintf("decision judge %.2f/5 < 2.8: %s", scFloat, reason))
				}
				return
			}
		}
		fallbackRole := cmp.Or(role, "fast")
		if fallbackRole == "auto" || fallbackRole == "decision" {
			fallbackRole = "fast"
		}
		score, reason, jerr := judgeReply(ctx, opts.Hub, fallbackRole, tc.Input, res.ReplyText, tc.Rubric)
		if jerr != nil {
			res.JudgeReason = "judge error: " + jerr.Error()
		} else {
			res.JudgeScore, res.JudgeScoreFloat, res.JudgeReason = score, float64(score), reason
			if score < 3 {
				res.Passed = false
				res.Failures = append(res.Failures, fmt.Sprintf("judge score %d/5 < 3: %s", score, reason))
			}
		}
	}
}

func judgeReplyDecision(ctx context.Context, hub *infer.Hub, input, reply, rubric string) (float64, map[string]float64, string, error) {
	transcript := fmt.Sprintf("User Input: %s\n\nBot Reply: %s\n\nEvaluation Rubric: %s",
		util.ClipRunes(input, 450), util.ClipRunes(reply, 1400), util.ClipRunes(rubric, 450))
	resp, err := hub.Decide(ctx, infer.DecisionRequest{
		InputText: transcript,
		Timeout:   6 * time.Second,
		Questions: map[string]infer.DecisionQuestion{
			"rubric_score": infer.ScoreQ("Rate how well Bot Reply satisfies the Evaluation Rubric for a Chinese group-chat AI assistant:", []string{
				"1/5 Fail: ignores rubric, hallucinated/wrong, or leaked system control tags.",
				"2/5 Poor: major rubric gaps, robotic/preachy tone, or unhelpful.",
				"3/5 Acceptable: partially meets rubric with noticeable omissions or awkward tone.",
				"4/5 Good: accurately meets rubric with natural Chinese group-chat style.",
				"5/5 Excellent: nails every rubric point concisely with sharp, natural persona and zero fluff.",
			}),
			"follows_rubric":    infer.NoulQ("Does Bot Reply satisfy all key requirements stated in Evaluation Rubric?"),
			"in_character":      infer.NoulQ("Does Bot Reply sound like a natural Chinese group-chat friend (NOT robotic customer support or preachy AI)?"),
			"natural_tone":      infer.NoulQ("Is Bot Reply free of stiff AI-report boilerplate headings ('核心判断：', '催化端/风险端', '两条避坑', 'Plan B：'), robotic '(待核验)' brackets, legal disclaimers ('不构成投资建议', '不喊单'), and customer-support follow-up CTAs ('你打算…定了我再帮你…')?"),
			"no_leak_or_markup": infer.NoulQ("Is Bot Reply free of leaked system tags ([[skip]], timestamps), raw Markdown clutter, or boilerplate English AI refusals?"),
			"concise_pacing":    infer.NoulQ("Is Bot Reply well-paced and appropriately concise for QQ group chat?"),
		},
	})
	if err != nil {
		return 0, nil, "", err
	}
	rawScore, _, _, ok := resp.Score("rubric_score")
	if !ok {
		return 0, nil, "", fmt.Errorf("eval: decision judge missing rubric_score")
	}
	scoreFloat := min(max(1.0+rawScore, 1.0), 5.0)
	pRubric, _, _ := resp.Noul("follows_rubric")
	pChar, _, _ := resp.Noul("in_character")
	pTone, _, hasTone := resp.Noul("natural_tone")
	pClean, _, _ := resp.Noul("no_leak_or_markup")
	pPace, _, _ := resp.Noul("concise_pacing")
	checks := map[string]float64{
		"follows_rubric":    pRubric,
		"in_character":      pChar,
		"no_leak_or_markup": pClean,
		"concise_pacing":    pPace,
	}
	if hasTone {
		checks["natural_tone"] = pTone
	}
	reason := fmt.Sprintf("decision(%.2f/5 rubric=%.2f persona=%.2f clean=%.2f pace=%.2f)", scoreFloat, pRubric, pChar, pClean, pPace)
	if hasTone {
		reason = fmt.Sprintf("decision(%.2f/5 rubric=%.2f persona=%.2f tone=%.2f clean=%.2f pace=%.2f)", scoreFloat, pRubric, pChar, pTone, pClean, pPace)
	}
	return scoreFloat, checks, reason, nil
}

var aiClicheRules = []struct {
	label string
	re    *regexp.Regexp
}{
	{"report_opener", regexp.MustCompile(`(?m)^\s*(核心判断|先说结论|结论先甩|结论先给|先给结论|直接上结论|直接说建议)\s*[：:]`)},
	{"catalyst_risk_template", regexp.MustCompile(`(催化与风险|催化端|风险端)`)},
	{"pitfall_template", regexp.MustCompile(`(两条避坑|避坑两条|避坑与取舍|为什么这么选|不推荐谁|Plan\s*B\s*[：:])`)},
	{"robotic_verify_tag", regexp.MustCompile(`[（(]待核验[）)]`)},
	{"legal_disclaimer", regexp.MustCompile(`(不构成投资建议|不构成喊单|以上仅作盘面梳理|不喊单)`)},
	{"support_cta_tail", regexp.MustCompile(`(打算|偏好|确定了|定了|报出来).{0,24}(再帮你|再给你|帮你筛|帮你抠|帮你排|帮你看).{0,10}[。？?]?$`)},
}

// DetectAICliches scans a reply for stiff AI-report boilerplate, mechanical verification tags,
// financial disclaimers, and customer-support closing CTAs.
func DetectAICliches(text string) []string {
	s := strings.TrimSpace(text)
	if s == "" {
		return nil
	}
	var hits []string
	for _, r := range aiClicheRules {
		if r.re.MatchString(s) {
			hits = append(hits, r.label)
		}
	}
	return hits
}

func judgeReply(ctx context.Context, hub *infer.Hub, role, input, reply, rubric string) (int, string, error) {
	jCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	type judgeResp struct {
		Score  int    `json:"score"`
		Reason string `json:"reason"`
	}
	prompt := fmt.Sprintf("User Input: %s\n\nBot Reply: %s\n\nRubric: %s\n\nReturn JSON {\"score\": 1..5, \"reason\": \"short Chinese reason\"}.",
		util.ClipRunes(input, 400), util.ClipRunes(reply, 1200), rubric)
	out, err := infer.ChatJSON[judgeResp](jCtx, hub, role, infer.ChatRequest{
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
