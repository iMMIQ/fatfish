package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
)

const (
	maxToolIterations  = 6
	maxToolOutputRunes = 12000
)

var (
	stickerMarkerRe          = regexp.MustCompile(`(?i)\[{2,3}\s*(?:sticker|贴纸|表情包?)\s*[:：]\s*([^\]\n]+?)\s*\]{2,3}`)
	singleStickerMarkerRe    = regexp.MustCompile(`(?i)\[\s*(?:sticker|贴纸|表情包?)\s*[:：]\s*([^\[\]\n]{1,40}?)\s*\]`)
	fullwidthStickerMarkerRe = regexp.MustCompile(`(?i)【{1,2}\s*(?:sticker|贴纸|表情包?)\s*[:：]\s*([^】\n]{1,40}?)\s*】{1,2}`)
	emptyBracketResidueRe    = regexp.MustCompile(`^[\[\]【】\(\)\s]+$`)
	skipMarkerRe             = regexp.MustCompile(`(?i)\[{1,3}\s*skip\s*\]{1,3}`)
	leakedSkipNarrationRe    = regexp.MustCompile(`^(?:不是|没|没有)(?:点名|叫|艾特|@)我[，,\s]*(?:不插话|不插嘴|跳过|闭嘴|先潜水|不回复)[。！!]*$`)
	externalDataBlockRe      = regexp.MustCompile(`(?is)<external_data[^>]*>.*?</external_data>`)
)

// Runner executes a single LLM turn (with optional multi-step tool calling, parallel read-only tool
// execution, KV cache metrics recording, and Text/Media delivery splitting).
type Runner struct {
	hub      *infer.Hub
	store    *store.Store
	frames   *frame.Builder
	registry *tool.Registry
	log      *slog.Logger

	toolTokMu      sync.RWMutex
	cachedToolHash string
	cachedToolTok  int

	teleMu     sync.Mutex
	teleCh     chan func()
	teleWG     sync.WaitGroup
	teleClosed bool
}

func NewRunner(hub *infer.Hub, st *store.Store, fb *frame.Builder, reg *tool.Registry, logger *slog.Logger) *Runner {
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{
		hub:      hub,
		store:    st,
		frames:   fb,
		registry: reg,
		log:      logger,
	}
}

// EnableAsyncTelemetry moves non-critical KV metric & calibrator SQLite writes onto a bounded
// single-worker background queue so turn delivery and multi-step tool loops never stall on writeDB.
func (r *Runner) EnableAsyncTelemetry() {
	r.teleMu.Lock()
	defer r.teleMu.Unlock()
	if r.teleCh != nil || r.teleClosed {
		return
	}
	r.teleCh = make(chan func(), 128)
	r.teleWG.Add(1)
	go func(ch <-chan func()) {
		defer r.teleWG.Done()
		for fn := range ch {
			fn()
		}
	}(r.teleCh)
}

// Drain flushes queued async telemetry writes before closing SQLite pools.
func (r *Runner) Drain(timeout time.Duration) {
	r.teleMu.Lock()
	if r.teleClosed || r.teleCh == nil {
		r.teleClosed = true
		r.teleMu.Unlock()
		return
	}
	r.teleClosed = true
	close(r.teleCh)
	r.teleMu.Unlock()

	done := make(chan struct{})
	go func() {
		r.teleWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		r.log.Warn("agent telemetry drain timed out", "timeout", timeout)
	}
}

func (r *Runner) enqueueTelemetry(fn func()) {
	r.teleMu.Lock()
	ch := r.teleCh
	closed := r.teleClosed
	r.teleMu.Unlock()
	if ch == nil || closed {
		fn()
		return
	}
	select {
	case ch <- fn:
	default:
		// Drop telemetry rather than blocking user turn if queue is saturated.
	}
}

func (r *Runner) cachedToolTokens() int {
	if r.registry == nil {
		return 0
	}
	h := r.registry.Hash()
	r.toolTokMu.RLock()
	if r.cachedToolHash == h && h != "" {
		tok := r.cachedToolTok
		r.toolTokMu.RUnlock()
		return tok
	}
	r.toolTokMu.RUnlock()

	tok := frame.EstimateTextTokens(string(r.registry.FrozenJSON()))
	r.toolTokMu.Lock()
	r.cachedToolHash = h
	r.cachedToolTok = tok
	r.toolTokMu.Unlock()
	return tok
}

// TurnInput describes the inputs for one agent turn inside a Room segment.
type TurnInput struct {
	ChannelID         model.ChannelID
	Epoch             int64
	Segment           *store.SegmentRecord
	PersonaText       string
	UserPayload       frame.StoredFramePayload
	EphemeralHint     string
	SenderID          string
	SenderName        string
	IsAdmin           bool
	TriggerMsgID      string
	TriggerKind       string
	AdvisoryMode      bool
	ReasoningEffort   string
	ThinkingType      string
	Temperature       *float64
	TopP              *float64
	PresencePenalty   *float64
	FrequencyPenalty  *float64
	MaxToolIterations int
}

// TurnStats summarizes inference telemetry across all iterations of a turn.
type TurnStats struct {
	ModelUsed        string
	FallbackUsed     bool
	Iterations       int
	ToolNames        []string
	ToolErrors       int
	PromptTokens     int
	CachedTokens     int
	CompletionTokens int
	TotalLatencyMs   int64
	FirstMissReason  string
}

// TurnOutput returns the text reply, direct media, optional async sticker intent,
// deferred frame trim index, and newly generated FrozenFrames ready to be persisted after delivery succeeds.
type TurnOutput struct {
	Text                   string
	DirectMedia            []model.DirectMedia
	StickerIntent          string
	Skipped                bool
	ContentFilterRecovered bool
	NewFrames              []frame.StoredFramePayload
	TrimUpToIndex          int // >= 0 if AssemblePlan deferred a whole-turn trim; -1 otherwise
	Stats                  TurnStats
}

// Run executes the agent loop and returns a TurnOutput without mutating the public timeline yet
// (caller persists NewFrames and commits deferred TrimUpToIndex once delivery confirms what was actually sent).
func (r *Runner) Run(ctx context.Context, in TurnInput) (*TurnOutput, error) {
	var defs []infer.ToolDefinition
	toolTokens := 0
	if r.registry != nil {
		defs = r.registry.Definitions()
		toolTokens = r.cachedToolTokens()
	}

	modelKey := r.hub.ModelKey("primary")
	assembled, err := r.frames.AssemblePlan(ctx, in.Segment, in.PersonaText, &in.UserPayload, modelKey, toolTokens)
	if err != nil {
		return nil, err
	}

	msgs := append([]infer.ChatMessage(nil), assembled.Messages...)
	userFrame := in.UserPayload
	if assembled.EffectiveUserPayload != nil {
		userFrame = *assembled.EffectiveUserPayload
	}
	if hint := strings.TrimSpace(in.EphemeralHint); hint != "" && len(msgs) > 0 {
		appendEphemeralHint(&msgs[len(msgs)-1], hint)
	}
	newFrames := []frame.StoredFramePayload{userFrame}
	var directMedia []model.DirectMedia

	tc := tool.ToolContext{
		ChannelID:     in.ChannelID,
		SenderID:      in.SenderID,
		SenderName:    in.SenderName,
		IsAdmin:       in.IsAdmin,
		TriggerMsgID:  in.TriggerMsgID,
		Epoch:         in.Epoch,
		SegmentID:     in.Segment.ID,
		PokedThisTurn: &atomic.Bool{},
	}

	var finalText string
	var stats TurnStats
	exhaustedTools := false
	contentFilterRecovered := false
	seenReadOnlyCalls := make(map[string]struct{})
	usedPrimeSearchThisTurn := false
	maxIter := maxToolIterations
	if in.MaxToolIterations > 0 {
		maxIter = in.MaxToolIterations
	}
	buildReq := func(m []infer.ChatMessage, tools []infer.ToolDefinition) infer.ChatRequest {
		req := infer.ChatRequest{
			Messages: m,
			Tools:    tools,
		}
		if strings.TrimSpace(in.ReasoningEffort) != "" {
			req.ReasoningEffort = strings.TrimSpace(in.ReasoningEffort)
		}
		if strings.TrimSpace(in.ThinkingType) != "" {
			req.Thinking = map[string]any{"type": strings.TrimSpace(in.ThinkingType)}
		}
		if in.Temperature != nil {
			req.Temperature = in.Temperature
		}
		if in.TopP != nil {
			req.TopP = in.TopP
		}
		if in.PresencePenalty != nil {
			req.PresencePenalty = in.PresencePenalty
		}
		if in.FrequencyPenalty != nil {
			req.FrequencyPenalty = in.FrequencyPenalty
		}
		return req
	}
	for iter := 1; iter <= maxIter; iter++ {
		req := buildReq(msgs, defs)
		iterPrefixHash := assembled.PrefixHash
		if iter > 1 && len(newFrames) > 1 {
			h := sha256.New()
			_, _ = h.Write([]byte(assembled.PrefixHash))
			for _, nf := range newFrames[:len(newFrames)-1] {
				_, _ = h.Write([]byte{0})
				pb, _ := json.Marshal(nf)
				_, _ = h.Write(pb)
			}
			iterPrefixHash = hex.EncodeToString(h.Sum(nil))
		}
		resp, err := r.hub.Chat(ctx, "primary", req)
		if err != nil {
			// Self-heal content filter rejections (e.g. Zhipu 1301):
			// 0) If triggered strictly on generated assistant output (not user input), retry once at conservative
			//    temperature (preferring primary_fallback if available) without discarding clean segment history.
			// 1) Otherwise retry once with only immutable system prompt + current turn so a dirty segment cannot brick a channel.
			// 2) If that still triggers content filter and the current turn carries images or <external_data> blocks
			//    (e.g. scraped link preview / cover image), strip them and retry once as plain user text.
			if iter == 1 && infer.IsContentFiltered(err) && len(msgs) >= 2 {
				retryErr := err
				if infer.IsAssistantContentFiltered(err) {
					safeTemp := 0.3
					calmerReq := buildReq(msgs, defs)
					calmerReq.Temperature = &safeTemp
					r.log.Warn("assistant-side content filter triggered, retrying with conservative sampling", "channel", in.ChannelID, "segment", in.Segment.ID)
					if fbResp, fbErr := r.hub.Chat(ctx, "primary_fallback", calmerReq); fbErr == nil {
						fbResp.FallbackUsed = true
						resp = fbResp
						err = nil
					} else if pResp, pErr := r.hub.Chat(ctx, "primary", calmerReq); pErr == nil {
						resp = pResp
						err = nil
					} else {
						retryErr = pErr
					}
				}
				if err != nil && infer.IsContentFiltered(retryErr) {
					curMsg := msgs[len(msgs)-1]
					if len(msgs) > 2 {
						r.log.Warn("content filter triggered on segment context, retrying without pinned history", "channel", in.ChannelID, "segment", in.Segment.ID)
						safeMsgs := []infer.ChatMessage{msgs[0], curMsg}
						safeResp, safeErr := r.hub.Chat(ctx, "primary", buildReq(safeMsgs, defs))
						if safeErr == nil {
							msgs = safeMsgs
							resp = safeResp
							err = nil
							contentFilterRecovered = true
						} else {
							retryErr = safeErr
						}
					}
					if err != nil && infer.IsContentFiltered(retryErr) {
						if strippedMsg, changed := stripExternalAndMedia(curMsg); changed {
							r.log.Warn("content filter persisted, retrying without attached media/external preview", "channel", in.ChannelID, "segment", in.Segment.ID)
							safeMsgs := []infer.ChatMessage{msgs[0], strippedMsg}
							if safeResp, safeErr := r.hub.Chat(ctx, "primary", buildReq(safeMsgs, defs)); safeErr == nil {
								msgs = safeMsgs
								resp = safeResp
								err = nil
								contentFilterRecovered = true
							}
						}
					}
				}
			}
			if err != nil {
				return nil, err
			}
		}

		stats.Iterations = iter
		if resp.ModelUsed != "" {
			stats.ModelUsed = resp.ModelUsed
		}
		if resp.FallbackUsed {
			stats.FallbackUsed = true
		}
		stats.PromptTokens += resp.Usage.PromptTokens
		stats.CachedTokens += resp.Usage.CachedTokens
		stats.CompletionTokens += resp.Usage.CompletionTokens
		stats.TotalLatencyMs += resp.LatencyMs

		metricModelKey := modelKey
		if resp.FallbackUsed {
			metricModelKey = r.hub.ModelKey("primary_fallback")
		}
		missReason := ""
		if resp.Usage.PromptTokens > 0 && resp.Usage.CachedTokens == 0 {
			switch {
			case resp.FallbackUsed:
				missReason = "fallback"
			case !assembled.HadHistory && iter == 1:
				missReason = "new_segment"
			case assembled.Trimmed && iter == 1:
				missReason = "trimmed"
			default:
				missReason = "cold"
			}
		}

		if iter == 1 && missReason != "" {
			stats.FirstMissReason = missReason
		}

		// Record KV telemetry & first-attempt calibrator sample off the hot turn path when async enabled.
		metric := model.KVMetric{
			ChannelID:        in.ChannelID,
			SegmentID:        in.Segment.ID,
			ModelID:          metricModelKey,
			Attempt:          iter,
			PromptTokens:     resp.Usage.PromptTokens,
			CachedTokens:     resp.Usage.CachedTokens,
			CompletionTokens: resp.Usage.CompletionTokens,
			PrefixHash:       iterPrefixHash,
			MissReason:       missReason,
			LatencyMs:        resp.LatencyMs,
			CreatedAt:        time.Now(),
		}
		recordCal := iter == 1 && !resp.FallbackUsed && resp.Usage.PromptTokens > 0
		estTextTok := assembled.EstTextTokens
		actualPromptTok := resp.Usage.PromptTokens
		imgCnt := assembled.ImageCount
		if r.store != nil || recordCal {
			r.enqueueTelemetry(func() {
				tctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if r.store != nil {
					_ = r.store.RecordKVMetric(tctx, metric)
				}
				if recordCal && r.frames != nil {
					r.frames.RecordCalibratorSample(tctx, modelKey, estTextTok, actualPromptTok, imgCnt)
				}
			})
		}

		// No tool calls -> final answer.
		if len(resp.ToolCalls) == 0 {
			finalText = strings.TrimSpace(resp.Content)
			break
		}

		// Append assistant tool-call frame (preserving reasoning_content both in live messages and
		// persisted FrozenFrames so subsequent turns retain 100% KV prefix cache across tool loops).
		msgs = append(msgs, infer.ChatMessage{
			Role:             "assistant",
			Content:          resp.Content,
			ReasoningContent: resp.ReasoningContent,
			ToolCalls:        resp.ToolCalls,
		})
		newFrames = append(newFrames, frame.StoredFramePayload{
			Role:             "assistant",
			Text:             resp.Content,
			ReasoningContent: resp.ReasoningContent,
			ToolCalls:        resp.ToolCalls,
		})

		// Execute tool calls: parallel via errgroup when all calls in this batch are ReadOnly.
		// Short-circuit identical read-only tool calls already executed earlier in the SAME turn
		// (including same-URL webReader calls with differing formatting flags) and redundant
		// general web_search(bing/baidu) calls when web_search_prime is already active this turn.
		batchHasPrimeSearch := usedPrimeSearchThisTurn
		for _, call := range resp.ToolCalls {
			if strings.Contains(strings.ToLower(call.Function.Name), "web_search_prime") {
				batchHasPrimeSearch = true
				usedPrimeSearchThisTurn = true
				break
			}
		}
		execMask := make([]bool, len(resp.ToolCalls))
		skipNotes := make([]string, len(resp.ToolCalls))
		execCalls := make([]infer.ToolCall, 0, len(resp.ToolCalls))
		execMap := make([]int, 0, len(resp.ToolCalls))
		for i, call := range resp.ToolCalls {
			if batchHasPrimeSearch && isGeneralWebSearchCall(call.Function.Name, call.Function.Arguments) {
				skipNotes[i] = "[System: skipped redundant web_search(bing/baidu) because web_search_prime is already covering this search in the same turn; reuse web_search_prime results or specify engine=github/hf_mirror/arxiv for specialized search.]"
				continue
			}
			if r.registry != nil && r.registry.IsReadOnlyCall(call.Function.Name, call.Function.Arguments) {
				key := canonicalToolCallKey(call.Function.Name, call.Function.Arguments)
				if _, dup := seenReadOnlyCalls[key]; dup {
					skipNotes[i] = "[System: identical read-only tool call already executed earlier in this turn; reuse the previous result above and answer directly.]"
					continue
				}
				seenReadOnlyCalls[key] = struct{}{}
			}
			execMask[i] = true
			execCalls = append(execCalls, call)
			execMap = append(execMap, i)
		}
		results := make([]tool.ToolResult, len(resp.ToolCalls))
		if len(execCalls) > 0 {
			batchRes := r.executeToolBatch(ctx, tc, execCalls)
			for j, origIdx := range execMap {
				results[origIdx] = batchRes[j]
			}
		}
		for i := range resp.ToolCalls {
			if !execMask[i] {
				results[i] = tool.ToolResult{
					TextForLLM: skipNotes[i],
				}
			}
		}
		for i, call := range resp.ToolCalls {
			stats.ToolNames = append(stats.ToolNames, call.Function.Name)
			res := results[i]
			if res.SoftError != "" {
				stats.ToolErrors++
			}
			if res.SideEffect != "" {
				r.log.Info("tool side effect", "channel", in.ChannelID, "tool", call.Function.Name, "effect", res.SideEffect)
			}
			outText := capToolOutput(res.TextForLLM, maxToolOutputRunes)
			if len(res.DirectMedia) > 0 {
				directMedia = append(directMedia, res.DirectMedia...)
				desc := make([]string, 0, len(res.DirectMedia))
				for _, dm := range res.DirectMedia {
					lbl := dm.Filename
					if dm.Caption != "" {
						if lbl != "" {
							lbl += " (" + dm.Caption + ")"
						} else {
							lbl = dm.Caption
						}
					}
					if lbl == "" {
						lbl = dm.MimeType
					}
					desc = append(desc, lbl)
				}
				mediaNotice := fmt.Sprintf("[System: %d image(s) generated and queued for direct delivery to this channel right after your reply: %s]", len(res.DirectMedia), strings.Join(desc, ", "))
				if outText == "" {
					outText = mediaNotice
				} else {
					outText += "\n" + mediaNotice
				}
			}
			if outText == "" {
				outText = "(ok)"
			}
			msgs = append(msgs, infer.ChatMessage{
				Role:       "tool",
				ToolCallID: call.ID,
				Name:       call.Function.Name,
				Content:    outText,
			})
			newFrames = append(newFrames, frame.StoredFramePayload{
				Role:       "tool",
				ToolCallID: call.ID,
				Name:       call.Function.Name,
				Text:       outText,
			})
		}
		if iter == maxIter {
			exhaustedTools = true
		}
	}

	// If all maxIter iterations returned tool_calls, run one final synthesis pass without tools
	// so the user receives an answer instead of silence.
	if exhaustedTools && finalText == "" && ctx.Err() == nil {
		if resp, err := r.hub.Chat(ctx, "primary", buildReq(msgs, nil)); err == nil {
			stats.Iterations++
			stats.PromptTokens += resp.Usage.PromptTokens
			stats.CachedTokens += resp.Usage.CachedTokens
			stats.CompletionTokens += resp.Usage.CompletionTokens
			stats.TotalLatencyMs += resp.LatencyMs
			finalText = strings.TrimSpace(resp.Content)
		}
	}

	// Extract optional zero-latency async sticker marker [[sticker: ...]] and [[skip]] graceful no-reply marker.
	cleanText, stickerIntent := ExtractStickerMarker(finalText)
	cleanText, skipped := ExtractSkipMarker(cleanText)

	if cleanText != "" || len(directMedia) > 0 || stickerIntent != "" {
		skipped = false
		assistantText := cleanText
		if assistantText == "" && stickerIntent != "" {
			assistantText = "[[sticker: " + stickerIntent + "]]"
		}
		newFrames = append(newFrames, frame.StoredFramePayload{
			Role: "assistant",
			Text: assistantText,
		})
	}

	return &TurnOutput{
		Text:                   cleanText,
		DirectMedia:            directMedia,
		StickerIntent:          stickerIntent,
		Skipped:                skipped,
		ContentFilterRecovered: contentFilterRecovered,
		NewFrames:              newFrames,
		TrimUpToIndex:          assembled.TrimUpToIndex,
		Stats:                  stats,
	}, nil
}

const maxParallelReadOnlyTools = 4

func (r *Runner) executeToolBatch(ctx context.Context, tc tool.ToolContext, calls []infer.ToolCall) []tool.ToolResult {
	out := make([]tool.ToolResult, len(calls))
	if r.registry == nil {
		for i := range calls {
			out[i] = tool.ToolResult{TextForLLM: "error: tool registry unavailable"}
		}
		return out
	}

	// Partition calls into maximal contiguous read-only segments separated by side-effect barriers.
	// Read-only segments run concurrently with a bounded concurrency cap (protecting 512 MiB container RAM),
	// while write/side-effect calls execute strictly in order.
	for i := 0; i < len(calls); {
		j := i
		for j < len(calls) && r.registry.IsReadOnlyCall(calls[j].Function.Name, calls[j].Function.Arguments) {
			j++
		}
		roCount := j - i
		if roCount >= 2 {
			g, gctx := errgroup.WithContext(ctx)
			g.SetLimit(maxParallelReadOnlyTools)
			for idx := i; idx < j; idx++ {
				pos := idx
				c := calls[idx]
				g.Go(func() error {
					out[pos] = r.executeSingleCall(gctx, tc, c)
					return nil
				})
			}
			_ = g.Wait()
		} else if roCount == 1 {
			out[i] = r.executeSingleCall(ctx, tc, calls[i])
		}
		if j < len(calls) {
			out[j] = r.executeSingleCall(ctx, tc, calls[j])
			i = j + 1
		} else {
			i = j
		}
	}
	return out
}

func (r *Runner) executeSingleCall(ctx context.Context, tc tool.ToolContext, c infer.ToolCall) tool.ToolResult {
	res, err := r.registry.Execute(ctx, tc, c.Function.Name, c.Function.Arguments)
	if err != nil {
		res = tool.ToolResult{
			TextForLLM: fmt.Sprintf("tool %s error: %v", c.Function.Name, err),
			SoftError:  err.Error(),
		}
	}
	// Transparently fall back to built-in web_search when MCP web_search_prime returns an error
	// (e.g. -500 / -400 contentFilter) or an empty "[]" result, saving an entire LLM round-trip.
	if strings.Contains(strings.ToLower(c.Function.Name), "web_search_prime") &&
		(res.SoftError != "" || isEmptySearchPayload(res.TextForLLM)) {
		if _, ok := r.registry.Lookup("web_search"); ok {
			if q := extractSearchQueryArg(c.Function.Arguments); q != "" && ctx.Err() == nil {
				fbArgs, _ := json.Marshal(map[string]any{
					"query":  q,
					"engine": "bing",
					"limit":  5,
				})
				if fbRes, fbErr := r.registry.Execute(ctx, tc, "web_search", string(fbArgs)); fbErr == nil &&
					fbRes.SoftError == "" && strings.TrimSpace(fbRes.TextForLLM) != "" {
					fbRes.TextForLLM = "[System: web_search_prime returned empty/error; automatically fell back to web_search]\n" + fbRes.TextForLLM
					return fbRes
				}
			}
		}
	}
	return res
}

func extractSearchQueryArg(rawArgs string) string {
	var m map[string]any
	if err := json.Unmarshal([]byte(rawArgs), &m); err != nil {
		return ""
	}
	for _, k := range []string{"search_query", "query", "q"} {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func isEmptySearchPayload(text string) bool {
	s := strings.TrimSpace(text)
	if s == "" {
		return true
	}
	if start := strings.Index(s, ">"); start >= 0 && strings.HasPrefix(s, "<external_data") {
		if end := strings.LastIndex(s, "</external_data>"); end > start {
			s = strings.TrimSpace(s[start+1 : end])
		}
	}
	switch s {
	case "", "[]", `""`, `"[]"`, "null", `"null"`, "{}", `"{}"`:
		return true
	}
	return false
}

// ExtractStickerMarker strips optional [[sticker: intent]] (and malformed 1-3 bracket or Chinese alias
// markers such as [[[sticker: ...]]], [sticker: ...], [[贴纸：...]]) without extra LLM round-trips.
func ExtractStickerMarker(s string) (clean string, intent string) {
	if matches := stickerMarkerRe.FindAllStringSubmatch(s, -1); len(matches) > 0 {
		intent = strings.TrimSpace(matches[len(matches)-1][1])
		s = stickerMarkerRe.ReplaceAllString(s, "")
	}
	if matches := singleStickerMarkerRe.FindAllStringSubmatch(s, -1); len(matches) > 0 {
		if intent == "" {
			intent = strings.TrimSpace(matches[len(matches)-1][1])
		}
		s = singleStickerMarkerRe.ReplaceAllString(s, "")
	}
	if matches := fullwidthStickerMarkerRe.FindAllStringSubmatch(s, -1); len(matches) > 0 {
		if intent == "" {
			intent = strings.TrimSpace(matches[len(matches)-1][1])
		}
		s = fullwidthStickerMarkerRe.ReplaceAllString(s, "")
	}
	clean = strings.TrimSpace(s)
	// Strip stray empty bracket residue (e.g. "[]" left behind by malformed "[[[sticker: ...]]").
	if clean != "" && emptyBracketResidueRe.MatchString(clean) {
		clean = ""
	}
	return clean, intent
}

// ExtractSkipMarker detects and strips [[skip]] (and leaked skip-rule self-narration)
// when the model chooses a natural silent close.
func ExtractSkipMarker(s string) (clean string, skipped bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed != "" && leakedSkipNarrationRe.MatchString(trimmed) {
		return "", true
	}
	if !skipMarkerRe.MatchString(s) {
		return trimmed, false
	}
	clean = strings.TrimSpace(skipMarkerRe.ReplaceAllString(s, ""))
	if clean != "" && emptyBracketResidueRe.MatchString(clean) {
		clean = ""
	}
	return clean, clean == ""
}

func capToolOutput(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	const closeTag = "</external_data>"
	trimmed := strings.TrimSpace(s)
	if strings.HasSuffix(trimmed, closeTag) {
		rTrim := []rune(trimmed)
		tagLen := len([]rune(closeTag))
		keep := maxRunes - tagLen - 48
		if keep < 200 {
			keep = 200
		}
		if keep > len(rTrim)-tagLen {
			keep = len(rTrim) - tagLen
		}
		return string(rTrim[:keep]) + fmt.Sprintf("\n...(truncated, %d runes total)\n%s", len(r), closeTag)
	}
	return string(r[:maxRunes]) + fmt.Sprintf("\n...(truncated, %d runes total)", len(r))
}

func appendEphemeralHint(msg *infer.ChatMessage, hint string) {
	if msg == nil || hint == "" {
		return
	}
	msg.PreencodedJSON = nil
	switch c := msg.Content.(type) {
	case string:
		if strings.TrimSpace(c) == "" {
			msg.Content = hint
		} else {
			msg.Content = c + "\n" + hint
		}
	case []infer.ContentPart:
		cloned := append([]infer.ContentPart(nil), c...)
		if n := len(cloned); n > 0 && cloned[n-1].Type == "text" {
			if strings.TrimSpace(cloned[n-1].Text) == "" {
				cloned[n-1].Text = hint
			} else {
				cloned[n-1].Text += "\n" + hint
			}
			msg.Content = cloned
			return
		}
		cloned = append(cloned, infer.ContentPart{Type: "text", Text: hint})
		msg.Content = cloned
	default:
		msg.Content = hint
	}
}

func canonicalToolCallKey(name, rawArgs string) string {
	trimmed := strings.TrimSpace(rawArgs)
	var v any
	if trimmed != "" && json.Unmarshal([]byte(trimmed), &v) == nil {
		// Deduplicate URL reader tools (e.g. mcp_web_reader_webReader) by normalized URL so
		// repeating the same URL with extra optional flags (like with_images_summary) in one turn
		// doesn't double-fetch and bloat prompt tokens.
		lowerName := strings.ToLower(name)
		if strings.Contains(lowerName, "web_reader") || strings.Contains(lowerName, "webreader") {
			if m, ok := v.(map[string]any); ok {
				if rawURL, ok := m["url"].(string); ok {
					if norm := normalizeDedupURL(rawURL); norm != "" {
						return name + "\x00url:" + norm
					}
				}
			}
		}
		if b, err := json.Marshal(v); err == nil {
			trimmed = string(b)
		}
	}
	return name + "\x00" + trimmed
}

func normalizeDedupURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return strings.TrimRight(raw, "/")
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	u.Fragment = ""
	if u.Path != "/" {
		u.Path = strings.TrimRight(u.Path, "/")
	}
	return u.String()
}

func isGeneralWebSearchCall(name, rawArgs string) bool {
	if name != "web_search" {
		return false
	}
	var args struct {
		Engine string `json:"engine"`
	}
	_ = json.Unmarshal([]byte(strings.TrimSpace(rawArgs)), &args)
	eng := strings.ToLower(strings.TrimSpace(args.Engine))
	return eng == "" || eng == "bing" || eng == "baidu"
}

// stripExternalAndMedia strips image_url parts and <external_data> preview blocks from a user
// message for a last-resort content-filter recovery attempt when history stripping alone failed.
func stripExternalAndMedia(msg infer.ChatMessage) (infer.ChatMessage, bool) {
	out := msg
	out.PreencodedJSON = nil
	changed := false
	stripText := func(s string) string {
		cleaned := externalDataBlockRe.ReplaceAllString(s, "[外部链接预览已略去]")
		if cleaned != s {
			changed = true
		}
		return strings.TrimSpace(cleaned)
	}
	switch c := msg.Content.(type) {
	case string:
		cleaned := stripText(c)
		if !changed || cleaned == "" {
			return msg, false
		}
		out.Content = cleaned
		return out, true
	case []infer.ContentPart:
		var texts []string
		for _, p := range c {
			if p.Type == "text" {
				if t := stripText(p.Text); t != "" {
					texts = append(texts, t)
				}
			} else {
				changed = true
			}
		}
		if !changed {
			return msg, false
		}
		joined := strings.TrimSpace(strings.Join(texts, "\n"))
		if joined == "" {
			return msg, false
		}
		out.Content = joined
		return out, true
	default:
		return msg, false
	}
}
