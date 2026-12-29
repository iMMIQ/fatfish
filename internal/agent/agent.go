package agent

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
	"github.com/iMMIQ/fatfish/internal/util"
)

const maxToolIterations, maxToolOutputRunes, maxParallelReadOnlyTools = 4, 12000, 4

var (
	stickerMarkerRe       = regexp.MustCompile(`(?i)(?:\[{1,3}|【{1,2})\s*(?:sticker|贴纸|表情包?)\s*[:：]\s*([^\[\]】\n]{1,60}?)\s*(?:\]{1,3}|】{1,2})`)
	reactMarkerRe         = regexp.MustCompile(`(?i)(?:\[{1,3}|【{1,2})\s*(?:react|表态|贴表情)\s*[:：]\s*([^\[\]】\n]{1,24}?)\s*(?:\]{1,3}|】{1,2})`)
	stealMarkerRe         = regexp.MustCompile(`(?i)(?:\[{1,3}|【{1,2})\s*(?:steal|media|偷图)\s*[:：]\s*(m_[a-z0-9_]{1,24})\s*(?:\]{1,3}|】{1,2})`)
	emptyBracketResidueRe = regexp.MustCompile(`^[\[\]【】\(\)\s]+$`)
	skipMarkerRe          = regexp.MustCompile(`(?i)(?:\[{1,3}|【{1,2})\s*(?:skip|跳过)\s*(?:\]{1,3}|】{1,2})`)
	leakedPseudoTagRe     = regexp.MustCompile(`(?i)\[\[\s*[a-z_][a-z0-9_]*\s*[:：][^\]\n]{0,120}\]\]`)
	leakedSkipNarrationRe = regexp.MustCompile(`^(?:不是|没|没有)(?:点名|叫|艾特|@)我[，,\s]*(?:不插话|不插嘴|跳过|闭嘴|先潜水|不回复)[。！!]*$`)
	externalDataOpenRe    = regexp.MustCompile(`(?is)^<external_data\b[^>]*>`)
	externalDataBlockRe   = regexp.MustCompile(`(?is)<external_data\b[^>]*>.*?</external_data>`)
	codeFenceStripRe      = regexp.MustCompile("(?s)```.*?```")
	urlStripRe            = regexp.MustCompile(`https?://\S+`)
)

type (
	toolTokenCache struct {
		hash string
		tok  int
	}
	// Runner executes a single LLM turn (tool loops, parallel read-only tools, KV telemetry, media split).
	Runner struct {
		hub        *infer.Hub
		store      *store.Store
		frames     *frame.Builder
		registry   *tool.Registry
		log        *slog.Logger
		toolTok    atomic.Pointer[toolTokenCache]
		teleMu     sync.Mutex
		teleCh     chan func()
		teleWG     sync.WaitGroup
		teleClosed bool
	}
	// TurnInput describes the inputs for one agent turn inside a Room segment.
	TurnInput struct {
		ChannelID                                                model.ChannelID
		Epoch                                                    int64
		Segment                                                  *store.SegmentRecord
		UserPayload                                              frame.StoredFramePayload
		PersonaText, EphemeralHint, SenderID, SenderName         string
		TriggerMsgID, TriggerKind, ReasoningEffort, ThinkingType string
		IsAdmin, AdvisoryMode, TaintedByExternal                 bool
		Temperature, TopP, PresencePenalty, FrequencyPenalty     *float64
		MaxToolIterations                                        int
		PrimaryTimeout                                           time.Duration
		OnEarlyBubble                                            func(bubble string) bool
	}
	// TurnStats summarizes inference telemetry across all iterations of a turn.
	TurnStats struct {
		ModelUsed, FirstMissReason                                           string
		FallbackUsed                                                         bool
		Iterations, ToolErrors, PromptTokens, CachedTokens, CompletionTokens int
		ToolNames                                                            []string
		TotalLatencyMs                                                       int64
	}
	// TurnOutput returns reply text, direct media, optional zero-latency tags, deferred trim index, and new FrozenFrames.
	TurnOutput struct {
		Text, StickerIntent, ReactEmoji, StealMediaID string
		EarlyBubbleSent                               string
		DirectMedia                                   []model.DirectMedia
		Skipped, ContentFilterRecovered               bool
		NewFrames                                     []frame.StoredFramePayload
		TrimUpToIndex                                 int
		Stats                                         TurnStats
	}
)

func NewRunner(hub *infer.Hub, st *store.Store, fb *frame.Builder, reg *tool.Registry, logger *slog.Logger) *Runner {
	return &Runner{hub: hub, store: st, frames: fb, registry: reg, log: cmp.Or(logger, slog.Default())}
}
func (r *Runner) EnableAsyncTelemetry() {
	r.teleMu.Lock()
	defer r.teleMu.Unlock()
	if r.teleCh == nil && !r.teleClosed {
		ch := make(chan func(), 128)
		r.teleCh = ch
		r.teleWG.Go(func() {
			for fn := range ch {
				fn()
			}
		})
	}
}
func (r *Runner) Drain(timeout time.Duration) {
	r.teleMu.Lock()
	ch, ok := r.teleCh, !r.teleClosed && r.teleCh != nil
	r.teleClosed = true
	if ok {
		close(ch)
	}
	r.teleMu.Unlock()
	if ok && !util.WaitGroupTimeout(&r.teleWG, timeout) {
		r.log.Warn("agent telemetry drain timed out", "timeout", timeout)
	}
}
func (r *Runner) enqueueTelemetry(fn func()) {
	r.teleMu.Lock()
	if ch := r.teleCh; ch != nil && !r.teleClosed {
		select {
		case ch <- fn:
		default:
		}
		r.teleMu.Unlock()
		return
	}
	r.teleMu.Unlock()
	fn()
}
func (r *Runner) cachedToolTokens() int {
	h := r.registry.Hash()
	if c := r.toolTok.Load(); c != nil && c.hash == h && h != "" {
		return c.tok
	}
	tok := frame.EstimateTextTokens(string(r.registry.FrozenJSON()))
	r.toolTok.Store(&toolTokenCache{hash: h, tok: tok})
	return tok
}
func (in TurnInput) chatReq(msgs []infer.ChatMessage, tools []infer.ToolDefinition, preencodedTools json.RawMessage, toolsHash string) infer.ChatRequest {
	req := infer.ChatRequest{
		Messages: msgs, Tools: tools, PreencodedTools: preencodedTools, ToolsHash: toolsHash,
		ReasoningEffort: strings.TrimSpace(in.ReasoningEffort), Temperature: in.Temperature, TopP: in.TopP,
		PresencePenalty: in.PresencePenalty, FrequencyPenalty: in.FrequencyPenalty, PrimaryTimeout: in.PrimaryTimeout,
		Stream: true,
	}
	if tt := strings.TrimSpace(in.ThinkingType); tt != "" {
		req.Thinking = map[string]any{"type": tt}
	}
	return req
}
func (s *TurnStats) add(resp *infer.ChatResponse) {
	s.Iterations++
	s.ModelUsed, s.FallbackUsed = cmp.Or(resp.ModelUsed, s.ModelUsed), s.FallbackUsed || resp.FallbackUsed
	s.PromptTokens += resp.Usage.PromptTokens
	s.CachedTokens += resp.Usage.CachedTokens
	s.CompletionTokens += resp.Usage.CompletionTokens
	s.TotalLatencyMs += resp.LatencyMs
}

// Run executes the agent loop and returns a TurnOutput without mutating the public timeline yet.
func (r *Runner) Run(ctx context.Context, in TurnInput) (*TurnOutput, error) {
	var defs []infer.ToolDefinition
	var preencodedTools json.RawMessage
	var toolsHash string
	var toolTokens int
	if r.registry != nil {
		defs = r.registry.Definitions()
		preencodedTools = r.registry.FrozenJSON()
		toolsHash = r.registry.Hash()
		toolTokens = r.cachedToolTokens()
	}
	modelKey := r.hub.ModelKey("primary")
	assembled, err := r.frames.AssemblePlan(ctx, in.Segment, in.PersonaText, &in.UserPayload, modelKey, toolTokens)
	if err != nil {
		return nil, err
	}
	msgs, userFrame := slices.Clone(assembled.Messages), in.UserPayload
	if assembled.EffectiveUserPayload != nil {
		userFrame = *assembled.EffectiveUserPayload
	}
	if hint := strings.TrimSpace(in.EphemeralHint); hint != "" && len(msgs) > 0 {
		appendEphemeralHint(&msgs[len(msgs)-1], hint)
	}
	newFrames := []frame.StoredFramePayload{userFrame}
	tainted := in.TaintedByExternal || strings.Contains(in.UserPayload.Text, "<external_data")
	tc := tool.ToolContext{ChannelID: in.ChannelID, SenderID: in.SenderID, SenderName: in.SenderName, IsAdmin: in.IsAdmin, TaintedByExternal: tainted, TriggerMsgID: in.TriggerMsgID, TriggerKind: in.TriggerKind, Epoch: in.Epoch, SegmentID: in.Segment.ID, PokedThisTurn: &atomic.Bool{}}
	var (
		directMedia                                                               []model.DirectMedia
		finalText, earlyBubbleSent                                                string
		stats                                                                     TurnStats
		exhaustedTools, contentFilterRecovered, usedPrimeSearch, usedGoogleSearch bool
		webSearchCalls                                                            int
		preencodedForLoop                                                         bool
	)
	maxWebSearches := 3
	if in.AdvisoryMode {
		maxWebSearches = 7
	}
	seenReadOnly, maxIter := make(map[string]struct{}), cmp.Or(max(in.MaxToolIterations, 0), maxToolIterations)
	seenSearchQueries := make(map[string][]string, 2) // bucketed by search engine so prime + google can cross-verify
	toolErrs, hostToolErrs := make(map[string]int), make(map[string]int)
	basePrefixHash := assembled.PrefixHash
	computeIterHash := func() string {
		if len(newFrames) <= 1 {
			return basePrefixHash
		}
		h := sha256.New()
		h.Write([]byte(basePrefixHash))
		for _, nf := range newFrames[:len(newFrames)-1] {
			pb, _ := json.Marshal(nf)
			h.Write([]byte{0})
			h.Write(pb)
		}
		return hex.EncodeToString(h.Sum(nil))
	}

	activeRole := "primary"
	everFallback := false
	for iter := 1; iter <= maxIter; iter++ {
		iterPrefixHash := basePrefixHash
		if iter > 1 {
			iterPrefixHash = computeIterHash()
			if !preencodedForLoop {
				// Lazily cache wire JSON for multimodal history frames only when entering a multi-iter tool loop,
				// then nil out Content so we don't hold duplicate base64 buffers during tool synthesis.
				for i := range msgs {
					if _, isParts := msgs[i].Content.([]infer.ContentPart); isParts && len(msgs[i].PreencodedJSON) == 0 {
						if raw, merr := json.Marshal(msgs[i]); merr == nil {
							msgs[i].PreencodedJSON = raw
							msgs[i].Content = nil
						}
					}
				}
				preencodedForLoop = true
			}
		}
		req := in.chatReq(msgs, defs, preencodedTools, toolsHash)
		// Upgrade reasoning_effort=none to low on multi-step tool synthesis, but keep "minimal" pinned
		// across iterations so Gemini 4 / Helium implicit prefix cache is never busted mid-turn.
		if iter > 1 && strings.EqualFold(req.ReasoningEffort, "none") {
			req.ReasoningEffort = "low"
		}
		if iter == 1 && in.OnEarlyBubble != nil && earlyBubbleSent == "" {
			var streamBuf strings.Builder
			earlyTried := false
			req.OnStreamReset = func() {
				streamBuf.Reset()
				earlyTried = false
			}
			req.CanFallback = func() bool {
				return earlyBubbleSent == ""
			}
			req.OnTextDelta = func(delta string) {
				if earlyTried || delta == "" {
					return
				}
				streamBuf.WriteString(delta)
				s := streamBuf.String()
				nl := strings.IndexByte(s, '\n')
				if nl < 0 {
					return
				}
				earlyTried = true
				cand := strings.TrimSpace(s[:nl])
				if isSafeEarlyBubble(cand, in.UserPayload.Text) && in.OnEarlyBubble(cand) {
					earlyBubbleSent = cand
				}
			}
		}
		resp, err := r.hub.Chat(ctx, activeRole, req)
		if err != nil && iter == 1 && infer.IsContentFiltered(err) && len(msgs) >= 2 {
			resp, msgs, contentFilterRecovered, err = r.recoverContentFilter(ctx, in, msgs, defs, preencodedTools, toolsHash, err)
			if err == nil && contentFilterRecovered {
				basePrefixHash = hashChatMessagesPrefix(msgs)
				iterPrefixHash = basePrefixHash
			}
		}
		if err != nil {
			return nil, err
		}
		if resp.FallbackUsed {
			activeRole = "primary_fallback"
			everFallback = true
		}
		if everFallback {
			resp.FallbackUsed = true
		}
		stats.add(resp)
		r.recordTelemetry(in, assembled, modelKey, iter, iterPrefixHash, resp, &stats)
		if len(resp.ToolCalls) == 0 {
			finalText = strings.TrimSpace(infer.StripDSMLMarkup(resp.Content))
			break
		}
		// Preserve reasoning_content and provider extra_content (e.g. Gemini thought_signature) for KV cache & tool roundtrips.
		msgs = append(msgs, infer.ChatMessage{Role: "assistant", Content: resp.Content, ReasoningContent: resp.ReasoningContent, ExtraContent: resp.ExtraContent, ToolCalls: resp.ToolCalls})
		newFrames = append(newFrames, frame.StoredFramePayload{Role: "assistant", Text: resp.Content, ReasoningContent: resp.ReasoningContent, ExtraContent: resp.ExtraContent, ToolCalls: resp.ToolCalls})

		usedPrimeSearch = usedPrimeSearch || slices.ContainsFunc(resp.ToolCalls, func(c infer.ToolCall) bool { return isPrimeSearch(c.Function.Name) })
		usedGoogleSearch = usedGoogleSearch || slices.ContainsFunc(resp.ToolCalls, func(c infer.ToolCall) bool { return isGoogleSearch(c.Function.Name) })
		results := make([]tool.ToolResult, len(resp.ToolCalls))
		execCalls := make([]infer.ToolCall, 0, len(resp.ToolCalls))
		execIdx := make([]int, 0, len(resp.ToolCalls))
		execRO := make([]bool, 0, len(resp.ToolCalls))
		for i, call := range resp.ToolCalls {
			if (usedPrimeSearch || usedGoogleSearch) && isGeneralWebSearchCall(call.Function.Name, call.Function.Arguments) {
				results[i].TextForLLM = "[System: skipped redundant web_search(bing/baidu) because deepseek_search/web_search_prime/google_search is already covering this search in the same turn; reuse those results or specify engine=github/hf_mirror/arxiv for specialized search.]"
				continue
			}
			if isPrimeSearch(call.Function.Name) || isGoogleSearch(call.Function.Name) {
				if normQ := normalizeSearchQuery(extractSearchQuery(call.Function.Arguments)); normQ != "" {
					bucket := "prime"
					if isGoogleSearch(call.Function.Name) {
						bucket = "google"
					}
					if isNearDuplicateSearch(normQ, seenSearchQueries[bucket]) {
						results[i].TextForLLM = "[System: skipped near-duplicate search query already covered by this search engine in this turn; reuse those results or search a distinct angle/language (or cross-verify with the other search engine).]"
						continue
					}
					seenSearchQueries[bucket] = append(seenSearchQueries[bucket], normQ)
				}
			}
			if isAnyWebSearchCall(call.Function.Name, call.Function.Arguments) && webSearchCalls >= maxWebSearches {
				results[i].TextForLLM = "[System: per-turn web search budget reached; stop issuing more searches and answer concisely with the information already retrieved above.]"
				continue
			}
			if scope := toolErrorScope(call.Function.Name, call.Function.Arguments); scope != "" && hostToolErrs[call.Function.Name+"\x00"+scope] >= 2 {
				results[i].TextForLLM = fmt.Sprintf("[System: skipped repeated %s call for %q after 2 prior errors in this turn; do not retry this host/target, answer with available info or try another source.]", call.Function.Name, scope)
				continue
			}
			if toolErrs[call.Function.Name] >= 3 {
				results[i].TextForLLM = fmt.Sprintf("[System: %s already failed 3 times in this turn; stop retrying this tool and answer concisely with available information.]", call.Function.Name)
				continue
			}
			isRO := r.registry != nil && r.registry.IsReadOnlyCall(call.Function.Name, call.Function.Arguments)
			if isRO {
				key := canonicalToolCallKey(call.Function.Name, call.Function.Arguments)
				if _, dup := seenReadOnly[key]; dup {
					results[i].TextForLLM = "[System: identical read-only tool call already executed earlier in this turn; reuse the previous result above and answer directly.]"
					continue
				}
				seenReadOnly[key] = struct{}{}
			}
			if isAnyWebSearchCall(call.Function.Name, call.Function.Arguments) {
				webSearchCalls++
			}
			execCalls, execIdx, execRO = append(execCalls, call), append(execIdx, i), append(execRO, isRO)
		}
		if len(execCalls) > 0 {
			for j, res := range r.executeToolBatchWithFlags(ctx, &tc, execCalls, execRO) {
				results[execIdx[j]] = res
			}
		}
		for i, call := range resp.ToolCalls {
			stats.ToolNames = append(stats.ToolNames, call.Function.Name)
			res := results[i]
			if res.SoftError != "" {
				stats.ToolErrors++
				toolErrs[call.Function.Name]++
				if scope := toolErrorScope(call.Function.Name, call.Function.Arguments); scope != "" {
					hostToolErrs[call.Function.Name+"\x00"+scope]++
				}
			}
			if res.SideEffect != "" {
				r.log.Info("tool side effect", "channel", in.ChannelID, "tool", call.Function.Name, "effect", res.SideEffect)
			}
			outText := capToolOutput(res.TextForLLM, maxToolOutputRunes)
			if strings.Contains(strings.ToLower(call.Function.Name), "zread") &&
				util.ContainsAny(strings.ToLower(outText+" "+res.SoftError), "repo not found", "target not found") {
				outText = appendLine(outText, "[System: zread only indexes cached/popular repositories; 'repo not found' does NOT mean the repo is private. Do not claim it is private — call web_reader on https://github.com/<owner>/<repo> to read it directly.]")
			}
			if len(res.DirectMedia) > 0 {
				directMedia = append(directMedia, res.DirectMedia...)
				desc := make([]string, len(res.DirectMedia))
				for k, dm := range res.DirectMedia {
					if desc[k] = cmp.Or(dm.Filename, dm.Caption, dm.MimeType); dm.Filename != "" && dm.Caption != "" {
						desc[k] = dm.Filename + " (" + dm.Caption + ")"
					}
				}
				outText = appendLine(outText, fmt.Sprintf("[System: %d image(s) generated and queued for direct delivery to this channel right after your reply: %s]", len(res.DirectMedia), strings.Join(desc, ", ")))
			}
			outText = cmp.Or(outText, "(ok)")
			msgs = append(msgs, infer.ChatMessage{Role: "tool", ToolCallID: call.ID, Name: call.Function.Name, Content: outText})
			newFrames = append(newFrames, frame.StoredFramePayload{Role: "tool", ToolCallID: call.ID, Name: call.Function.Name, Text: outText})
		}
		exhaustedTools = iter == maxIter
	}

	if exhaustedTools && finalText == "" && ctx.Err() == nil {
		synthMsgs := msgs
		synthReq := in.chatReq(synthMsgs, defs, preencodedTools, toolsHash)
		if strings.EqualFold(synthReq.ReasoningEffort, "none") {
			synthReq.ReasoningEffort = "low"
		}
		if len(defs) > 0 {
			if r.hub != nil && r.hub.IsGeminiRole(activeRole) {
				// Gemini OpenAI-compat strips `tools` when tool_choice="none", busting the entire
				// implicit KV prefix cache on the heaviest synthesis turn. Keep `tools` intact and
				// append a compact directive instead.
				synthMsgs = append(slices.Clone(msgs), infer.ChatMessage{
					Role:    "user",
					Content: "[System: tool call budget reached; do not invoke any more tools, output your final reply directly using the information already gathered above.]",
				})
				synthReq.Messages = synthMsgs
			} else {
				synthReq.ToolChoice = "none"
			}
		}
		resp, err := r.hub.Chat(ctx, activeRole, synthReq)
		if (err != nil || (resp != nil && strings.TrimSpace(resp.Content) == "")) && len(defs) > 0 {
			fallbackReq := in.chatReq(msgs, nil, nil, "")
			if strings.EqualFold(fallbackReq.ReasoningEffort, "none") {
				fallbackReq.ReasoningEffort = "low"
			}
			resp, err = r.hub.Chat(ctx, activeRole, fallbackReq)
		}
		if err != nil {
			if len(directMedia) == 0 {
				return nil, err
			}
		} else {
			if resp.FallbackUsed {
				everFallback = true
			}
			if everFallback {
				resp.FallbackUsed = true
			}
			stats.add(resp)
			r.recordTelemetry(in, assembled, modelKey, maxIter+1, computeIterHash(), resp, &stats)
			finalText = strings.TrimSpace(infer.StripDSMLMarkup(resp.Content))
		}
	}
	cleanText, stickerIntent := ExtractStickerMarker(finalText)
	cleanText, reactEmoji := ExtractReactMarker(cleanText)
	cleanText, stealMediaID := ExtractStealMarker(cleanText)
	cleanText, skipped := ExtractSkipMarker(cleanText)
	if cleanText != "" {
		cleanText = stripBracketResidue(leakedPseudoTagRe.ReplaceAllString(cleanText, ""))
	}
	if cleanText != "" && ctx.Err() == nil && hasStrayCyrillic(cleanText, in.UserPayload.Text) {
		if earlyBubbleSent != "" {
			if nl := strings.IndexByte(cleanText, '\n'); nl >= 0 {
				head, tail := cleanText[:nl], cleanText[nl+1:]
				if strings.TrimSpace(tail) != "" && containsCyrillic(tail) {
					if repaired := r.repairStrayCyrillic(ctx, in.ChannelID, tail); repaired != "" {
						cleanText = head + "\n" + repaired
					}
				}
			}
		} else if repaired := r.repairStrayCyrillic(ctx, in.ChannelID, cleanText); repaired != "" {
			cleanText = repaired
		}
	}
	if cleanText != "" && earlyBubbleSent == "" && ctx.Err() == nil && isEnglishAIRefusal(cleanText, in.UserPayload.Text) {
		cleanText = r.repairEnglishRefusal(ctx, in.ChannelID, cleanText)
	}
	if cleanText != "" || len(directMedia) > 0 || stickerIntent != "" || reactEmoji != "" || stealMediaID != "" {
		skipped = false
		assistantText := cleanText
		if assistantText == "" {
			switch {
			case stickerIntent != "":
				assistantText = "[[sticker: " + stickerIntent + "]]"
			case stealMediaID != "":
				assistantText = "[[steal: " + stealMediaID + "]]"
			case reactEmoji != "":
				assistantText = "[[react: " + reactEmoji + "]]"
			case len(directMedia) > 0:
				assistantText = "[已发送图片]"
			}
		}
		newFrames = append(newFrames, frame.StoredFramePayload{Role: "assistant", Text: assistantText})
	}
	return &TurnOutput{Text: cleanText, EarlyBubbleSent: earlyBubbleSent, DirectMedia: directMedia, StickerIntent: stickerIntent, ReactEmoji: reactEmoji, StealMediaID: stealMediaID, Skipped: skipped, ContentFilterRecovered: contentFilterRecovered, NewFrames: newFrames, TrimUpToIndex: assembled.TrimUpToIndex, Stats: stats}, nil
}

func isSafeEarlyBubble(line, userInput string) bool {
	if line == "" {
		return false
	}
	n := utf8.RuneCountInString(line)
	if n < 2 || n > 120 {
		return false
	}
	if strings.ContainsAny(line, "[]【】`") || strings.Contains(line, "http://") || strings.Contains(line, "https://") {
		return false
	}
	if strings.HasPrefix(line, "- ") || strings.HasPrefix(line, "* ") || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "1.") {
		return false
	}
	if strings.HasSuffix(line, ":") || strings.HasSuffix(line, "：") {
		return false
	}
	if containsCyrillic(line) || leakedSkipNarrationRe.MatchString(line) || isEnglishAIRefusal(line, userInput) {
		return false
	}
	return true
}

// recoverContentFilter self-heals content filter rejections (e.g. Zhipu 1301):
// assistant-side conservative retry -> drop pinned history -> strip media & external previews.
func (r *Runner) recoverContentFilter(ctx context.Context, in TurnInput, msgs []infer.ChatMessage, defs []infer.ToolDefinition, preencodedTools json.RawMessage, toolsHash string, origErr error) (*infer.ChatResponse, []infer.ChatMessage, bool, error) {
	type attempt struct {
		role, logMsg                    string
		msgs                            []infer.ChatMessage
		temp                            *float64
		recovered, markFB, abortOnNonCF bool
	}
	var plan []attempt
	if infer.IsAssistantContentFiltered(origErr) {
		safeTemp := 0.3
		plan = append(plan,
			attempt{role: "primary_fallback", msgs: msgs, temp: &safeTemp, markFB: true, logMsg: "assistant-side content filter triggered, retrying with conservative sampling"},
			attempt{role: "primary", msgs: msgs, temp: &safeTemp, abortOnNonCF: true},
		)
	}
	curMsg := msgs[len(msgs)-1]
	if len(msgs) > 2 {
		plan = append(plan, attempt{role: "primary", msgs: []infer.ChatMessage{msgs[0], curMsg}, recovered: true, abortOnNonCF: true, logMsg: "content filter triggered on segment context, retrying without pinned history"})
	}
	if stripped, changed := stripExternalAndMedia(curMsg); changed {
		plan = append(plan, attempt{role: "primary", msgs: []infer.ChatMessage{msgs[0], stripped}, recovered: true, logMsg: "content filter persisted, retrying without attached media/external preview"})
	}
	for _, a := range plan {
		if a.logMsg != "" {
			r.log.Warn(a.logMsg, "channel", in.ChannelID, "segment", in.Segment.ID)
		}
		req := in.chatReq(a.msgs, defs, preencodedTools, toolsHash)
		req.Temperature = cmp.Or(a.temp, req.Temperature)
		if resp, err := r.hub.Chat(ctx, a.role, req); err == nil {
			resp.FallbackUsed = resp.FallbackUsed || a.markFB
			return resp, a.msgs, a.recovered, nil
		} else if a.abortOnNonCF && !infer.IsContentFiltered(err) {
			break
		}
	}
	return nil, msgs, false, origErr
}

func (r *Runner) recordTelemetry(in TurnInput, assembled *frame.AssembleResult, modelKey string, iter int, prefixHash string, resp *infer.ChatResponse, stats *TurnStats) {
	metricModelKey, missReason := modelKey, ""
	if resp.FallbackUsed {
		metricModelKey = r.hub.ModelKey("primary_fallback")
	}
	if resp.Usage.PromptTokens > 0 && resp.Usage.CachedTokens == 0 {
		missReason = "cold"
		if resp.FallbackUsed {
			missReason = "fallback"
		} else if iter == 1 && !assembled.HadHistory {
			missReason = "new_segment"
		} else if iter == 1 && assembled.Trimmed {
			missReason = "trimmed"
		}
	}
	if iter == 1 && missReason != "" {
		stats.FirstMissReason = missReason
	}
	recordCal := iter == 1 && !resp.FallbackUsed && resp.Usage.PromptTokens > 0
	if r.store == nil && !recordCal {
		return
	}
	metric := model.KVMetric{ChannelID: in.ChannelID, SegmentID: in.Segment.ID, ModelID: metricModelKey, Attempt: iter, PromptTokens: resp.Usage.PromptTokens, CachedTokens: resp.Usage.CachedTokens, CompletionTokens: resp.Usage.CompletionTokens, PrefixHash: prefixHash, MissReason: missReason, LatencyMs: resp.LatencyMs, CreatedAt: time.Now()}
	r.enqueueTelemetry(func() {
		tctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if r.store != nil {
			_ = r.store.RecordKVMetric(tctx, metric)
		}
		if recordCal && r.frames != nil {
			r.frames.RecordCalibratorSample(tctx, modelKey, assembled.EstTextTokens, resp.Usage.PromptTokens, assembled.ImageCount)
		}
	})
}

func (r *Runner) executeToolBatch(ctx context.Context, tc tool.ToolContext, calls []infer.ToolCall) []tool.ToolResult {
	return r.executeToolBatchWithFlags(ctx, &tc, calls, nil)
}

func isUntrustedToolOutput(name string, res tool.ToolResult) bool {
	if strings.Contains(res.TextForLLM, "<external_data") {
		return true
	}
	low := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(low, "mcp_") || low == "web_search" || low == "google_search" ||
		low == "deepseek_search" || low == "image_search" ||
		low == "read_source" || low == "deep_research" || low == "inspect_video" || low == "kb_search"
}

func (r *Runner) executeToolBatchWithFlags(ctx context.Context, tc *tool.ToolContext, calls []infer.ToolCall, readOnlyFlags []bool) []tool.ToolResult {
	out := make([]tool.ToolResult, len(calls))
	if r.registry == nil {
		for i := range calls {
			out[i].TextForLLM = "error: tool registry unavailable"
		}
		return out
	}
	isRO := func(idx int) bool {
		if idx < len(readOnlyFlags) {
			return readOnlyFlags[idx]
		}
		return r.registry.IsReadOnlyCall(calls[idx].Function.Name, calls[idx].Function.Arguments)
	}
	// Partition calls into maximal contiguous read-only segments separated by side-effect barriers.
	// Propagate external-data taint across segment barriers so a read + privileged-write pair in one turn cannot escalate.
	for i := 0; i < len(calls); {
		j := i
		for j < len(calls) && isRO(j) {
			j++
		}
		snapTC := *tc
		if j-i >= 2 {
			g, gctx := errgroup.WithContext(ctx)
			g.SetLimit(maxParallelReadOnlyTools)
			for idx := i; idx < j; idx++ {
				g.Go(func() error { out[idx] = r.executeSingleCall(gctx, snapTC, calls[idx]); return nil })
			}
			_ = g.Wait()
		} else if j > i {
			out[i] = r.executeSingleCall(ctx, snapTC, calls[i])
		}
		for idx := i; idx < j; idx++ {
			if isUntrustedToolOutput(calls[idx].Function.Name, out[idx]) {
				tc.TaintedByExternal = true
			}
		}
		if j < len(calls) {
			out[j] = r.executeSingleCall(ctx, *tc, calls[j])
			if isUntrustedToolOutput(calls[j].Function.Name, out[j]) {
				tc.TaintedByExternal = true
			}
			j++
		}
		i = j
	}
	return out
}

func (r *Runner) executeSingleCall(ctx context.Context, tc tool.ToolContext, c infer.ToolCall) tool.ToolResult {
	res, err := r.registry.Execute(ctx, tc, c.Function.Name, c.Function.Arguments)
	if err != nil {
		res = tool.ToolResult{TextForLLM: fmt.Sprintf("tool %s error: %v", c.Function.Name, err), SoftError: err.Error()}
	}
	if isPrimeSearch(c.Function.Name) && (res.SoftError != "" || isEmptySearchPayload(res.TextForLLM)) && ctx.Err() == nil {
		args := parseToolArgs(c.Function.Arguments)
		if q := cmp.Or(strArg(args, "search_query"), strArg(args, "query"), strArg(args, "q")); q != "" {
			if _, ok := r.registry.Lookup("google_search"); ok {
				fbArgs, _ := json.Marshal(map[string]any{"query": q})
				if fbRes, fbErr := r.registry.Execute(ctx, tc, "google_search", string(fbArgs)); fbErr == nil && fbRes.SoftError == "" && strings.TrimSpace(fbRes.TextForLLM) != "" {
					fbRes.TextForLLM = fmt.Sprintf("[System: %s returned empty/error; automatically fell back to google_search]\n", c.Function.Name) + fbRes.TextForLLM
					return fbRes
				}
			}
			if _, ok := r.registry.Lookup("web_search"); ok {
				fbArgs, _ := json.Marshal(map[string]any{"query": q, "engine": "bing", "limit": 5})
				if fbRes, fbErr := r.registry.Execute(ctx, tc, "web_search", string(fbArgs)); fbErr == nil && fbRes.SoftError == "" && strings.TrimSpace(fbRes.TextForLLM) != "" {
					fbRes.TextForLLM = fmt.Sprintf("[System: %s returned empty/error; automatically fell back to web_search]\n", c.Function.Name) + fbRes.TextForLLM
					return fbRes
				}
			}
		}
	}
	if isWebReaderCall(c.Function.Name) && res.SoftError != "" && ctx.Err() == nil {
		if _, ok := r.registry.Lookup("read_source"); ok {
			if rawURL := strings.ReplaceAll(strings.Trim(strArg(parseToolArgs(c.Function.Arguments), "url"), "<>"), " ", "%20"); rawURL != "" {
				fbArgs, _ := json.Marshal(map[string]any{"url": rawURL})
				if fbRes, fbErr := r.registry.Execute(ctx, tc, "read_source", string(fbArgs)); fbErr == nil && fbRes.SoftError == "" && strings.TrimSpace(fbRes.TextForLLM) != "" {
					fbRes.TextForLLM = "[System: web_reader failed; automatically fell back to read_source]\n" + fbRes.TextForLLM
					return fbRes
				}
			}
		}
	}
	return res
}

func isPrimeSearch(name string) bool {
	low := strings.ToLower(strings.TrimSpace(name))
	return low == "deepseek_search" || strings.Contains(low, "web_search_prime")
}
func isWebReaderCall(name string) bool {
	return util.ContainsAny(strings.ToLower(name), "web_reader", "webreader")
}
func toolErrorScope(name, rawArgs string) string {
	args := parseToolArgs(rawArgs)
	if args == nil {
		return ""
	}
	if rawURL := strings.ReplaceAll(strings.Trim(strArg(args, "url"), "<>"), " ", "%20"); rawURL != "" {
		if u, err := url.Parse(rawURL); err == nil && u.Host != "" {
			return strings.ToLower(u.Host)
		}
	}
	if repo := cmp.Or(strArg(args, "repo_name"), strArg(args, "repo")); repo != "" {
		return strings.ToLower(repo)
	}
	return ""
}
func parseToolArgs(rawArgs string) (m map[string]any) {
	_ = json.Unmarshal([]byte(strings.TrimSpace(rawArgs)), &m)
	return m
}
func strArg(args map[string]any, key string) string {
	s, _ := args[key].(string)
	return strings.TrimSpace(s)
}
func appendLine(base, extra string) string {
	if strings.TrimSpace(base) == "" {
		return extra
	}
	return base + "\n" + extra
}
func hashChatMessagesPrefix(msgs []infer.ChatMessage) string {
	h := sha256.New()
	for i, m := range msgs {
		if i > 0 {
			h.Write([]byte{0})
		}
		if len(m.PreencodedJSON) > 0 {
			h.Write(m.PreencodedJSON)
		} else if raw, err := json.Marshal(m); err == nil {
			h.Write(raw)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func isEmptySearchPayload(text string) bool {
	s := strings.TrimSpace(text)
	if loc := externalDataOpenRe.FindStringIndex(s); loc != nil {
		if end := strings.LastIndex(s, "</external_data>"); end >= loc[1] {
			s = strings.TrimSpace(s[loc[1]:end])
		}
	}
	return slices.Contains([]string{"", "[]", `""`, `"[]"`, "null", `"null"`, "{}", `"{}"`, "(no results)"}, s)
}
func stripBracketResidue(s string) string {
	if clean := strings.TrimSpace(s); clean != "" && !emptyBracketResidueRe.MatchString(clean) {
		return clean
	}
	return ""
}
func extractLastMarker(s string, re *regexp.Regexp) (clean, val string) {
	if matches := re.FindAllStringSubmatch(s, -1); len(matches) > 0 {
		val = strings.TrimSpace(matches[len(matches)-1][1])
		s = re.ReplaceAllString(s, "")
	}
	return stripBracketResidue(s), val
}
func ExtractStickerMarker(s string) (clean, intent string) {
	return extractLastMarker(s, stickerMarkerRe)
}
func ExtractReactMarker(s string) (clean, emoji string) {
	return extractLastMarker(s, reactMarkerRe)
}
func ExtractStealMarker(s string) (clean, mediaID string) {
	return extractLastMarker(s, stealMarkerRe)
}
func ExtractSkipMarker(s string) (clean string, skipped bool) {
	if trimmed := strings.TrimSpace(s); trimmed != "" && leakedSkipNarrationRe.MatchString(trimmed) {
		return "", true
	} else if !skipMarkerRe.MatchString(s) {
		return trimmed, false
	}
	clean = stripBracketResidue(skipMarkerRe.ReplaceAllString(s, ""))
	return clean, clean == ""
}
func containsCyrillic(s string) bool {
	for _, r := range s {
		if unicode.In(r, unicode.Cyrillic) {
			return true
		}
	}
	return false
}
func hasStrayCyrillic(reply, userInput string) bool {
	if reply == "" || containsCyrillic(userInput) {
		return false
	}
	plain := urlStripRe.ReplaceAllString(codeFenceStripRe.ReplaceAllString(reply, ""), "")
	han, cyr := 0, 0
	for _, r := range plain {
		if unicode.In(r, unicode.Han) {
			han++
		} else if unicode.In(r, unicode.Cyrillic) {
			cyr++
		}
	}
	return han >= 6 && cyr > 0 && cyr <= 25
}
func (r *Runner) repairStrayCyrillic(ctx context.Context, ch model.ChannelID, text string) string {
	if r.hub == nil {
		return ""
	}
	rctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	temp := 0.2
	resp, err := r.hub.Chat(rctx, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: "将下面这段中文回复中误混入的俄语/西里尔字母词替换成自然地道的简体中文词。严格保持原本的口吻、段落换行、事实与数字不变，只输出改写后的正文。"},
			{Role: "user", Content: text},
		},
		Temperature:        &temp,
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err != nil || resp == nil {
		return ""
	}
	fixed := strings.TrimSpace(resp.Content)
	if fixed == "" || containsCyrillic(fixed) || len([]rune(fixed))*2 < len([]rune(text)) {
		return ""
	}
	r.log.Warn("repaired stray Cyrillic token in reply", "channel", ch)
	return fixed
}

var englishRefusalCues = []string{
	"sorry, i cannot", "sorry, i can't", "i'm sorry, i cannot", "i'm sorry, i can't",
	"i'm sorry, but i cannot", "i'm sorry, but i can't", "i cannot fulfill", "i can't fulfill",
	"i cannot assist with", "i can't assist with", "i cannot comply", "i am unable to fulfill",
	"i'm unable to fulfill", "as an ai", "violates my safety", "against my guidelines",
}

func countHanRunes(s string) int {
	n := 0
	for _, r := range s {
		if unicode.In(r, unicode.Han) {
			n++
		}
	}
	return n
}

func isEnglishAIRefusal(reply, userInput string) bool {
	if reply == "" || countHanRunes(reply) >= 4 || countHanRunes(userInput) < 2 {
		return false
	}
	return util.ContainsAny(strings.ToLower(strings.TrimSpace(reply)), englishRefusalCues...)
}

func (r *Runner) repairEnglishRefusal(ctx context.Context, ch model.ChannelID, text string) string {
	const fallback = "这活我可不接 换个话题"
	if r.hub == nil {
		return fallback
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	temp := 0.7
	resp, err := r.hub.Chat(rctx, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: "把下面这段英文 AI 模板拒答改写成一句简短自然的中文群友拒绝（5~16字，随口带点嘴硬/敷衍，不说教、不提政策安全或AI身份，只输出改写后的这一句）。"},
			{Role: "user", Content: text},
		},
		Temperature:        &temp,
		MaxTokens:          64,
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err == nil && resp != nil {
		if fixed := strings.TrimSpace(resp.Content); fixed != "" && countHanRunes(fixed) >= 2 && !isEnglishAIRefusal(fixed, "中文") {
			r.log.Warn("rewrote leaked English AI refusal into in-character Chinese", "channel", ch)
			return fixed
		}
	}
	r.log.Warn("replaced leaked English AI refusal with fallback", "channel", ch)
	return fallback
}
func capToolOutput(s string, maxRunes int) string {
	return netutil.ClipExternalData(s, maxRunes)
}
func appendEphemeralHint(msg *infer.ChatMessage, hint string) {
	if msg == nil || hint == "" {
		return
	}
	msg.PreencodedJSON = nil
	switch c := msg.Content.(type) {
	case string:
		msg.Content = appendLine(c, hint)
	case []infer.ContentPart:
		cloned := slices.Clone(c)
		if n := len(cloned); n > 0 && cloned[n-1].Type == "text" {
			cloned[n-1].Text = appendLine(cloned[n-1].Text, hint)
		} else {
			cloned = append(cloned, infer.ContentPart{Type: "text", Text: hint})
		}
		msg.Content = cloned
	default:
		msg.Content = hint
	}
}
func canonicalToolCallKey(name, rawArgs string) string {
	trimmed := strings.TrimSpace(rawArgs)
	if args := parseToolArgs(trimmed); args != nil {
		if util.ContainsAny(strings.ToLower(name), "web_reader", "webreader") {
			if raw := strArg(args, "url"); raw != "" {
				if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
					u.Scheme, u.Host, u.Fragment = strings.ToLower(u.Scheme), strings.ToLower(u.Host), ""
					if u.Path != "/" {
						u.Path = strings.TrimRight(u.Path, "/")
					}
					return name + "\x00url:" + u.String()
				}
				return name + "\x00url:" + strings.TrimRight(raw, "/")
			}
		}
		if b, err := json.Marshal(args); err == nil {
			trimmed = string(b)
		}
	}
	return name + "\x00" + trimmed
}
func isGoogleSearch(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), "google_search")
}
func isGeneralWebSearchCall(name, rawArgs string) bool {
	return name == "web_search" && slices.Contains([]string{"", "bing", "baidu"}, strings.ToLower(strArg(parseToolArgs(rawArgs), "engine")))
}
func isAnyWebSearchCall(name, rawArgs string) bool {
	return isPrimeSearch(name) || isGoogleSearch(name) || isGeneralWebSearchCall(name, rawArgs)
}
func extractSearchQuery(rawArgs string) string {
	args := parseToolArgs(rawArgs)
	return cmp.Or(strArg(args, "query"), strArg(args, "search_query"), strArg(args, "q"))
}
func normalizeSearchQuery(q string) string {
	var b strings.Builder
	b.Grow(len(q))
	for _, r := range strings.ToLower(strings.TrimSpace(q)) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}
func runeBigrams(s string) map[string]int {
	rs := []rune(s)
	if len(rs) < 2 {
		return nil
	}
	m := make(map[string]int, len(rs)-1)
	for i := 0; i < len(rs)-1; i++ {
		m[string(rs[i:i+2])]++
	}
	return m
}
func isNearDuplicateSearch(normQ string, seen []string) bool {
	if normQ == "" || len(seen) == 0 {
		return false
	}
	bgA := runeBigrams(normQ)
	lenA := max(utf8.RuneCountInString(normQ)-1, 0)
	for _, prev := range seen {
		if prev == normQ {
			return true
		}
		lenB := max(utf8.RuneCountInString(prev)-1, 0)
		if lenA < 3 || lenB < 3 {
			continue
		}
		bgB := runeBigrams(prev)
		overlap := 0
		for k, cntA := range bgA {
			if cntB := bgB[k]; cntB > 0 {
				overlap += min(cntA, cntB)
			}
		}
		if float64(2*overlap)/float64(lenA+lenB) >= 0.72 {
			return true
		}
	}
	return false
}
func stripExternalAndMedia(msg infer.ChatMessage) (infer.ChatMessage, bool) {
	out, changed := msg, false
	out.PreencodedJSON = nil
	strip := func(s string) string {
		c := externalDataBlockRe.ReplaceAllString(s, "[外部链接预览已略去]")
		changed = changed || c != s
		return strings.TrimSpace(c)
	}
	var joined string
	switch c := msg.Content.(type) {
	case string:
		joined = strip(c)
	case []infer.ContentPart:
		var texts []string
		for _, p := range c {
			if p.Type != "text" {
				changed = true
			} else if t := strip(p.Text); t != "" {
				texts = append(texts, t)
			}
		}
		joined = strings.TrimSpace(strings.Join(texts, "\n"))
	}
	if !changed || joined == "" {
		return msg, false
	}
	out.Content = joined
	return out, true
}
