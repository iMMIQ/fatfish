package room

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

func (r *Room) deliverPlan(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config) bool {
	return r.deliverPlanWithSeq(ctx, seg, plan, newFrames, trimUpToIdx, 0, contentFilterRecovered, stats, trig, cfg, nil)
}

func (r *Room) deliverPlanWithEarly(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config, earlySent *model.SentItem) bool {
	return r.deliverPlanWithSeq(ctx, seg, plan, newFrames, trimUpToIdx, 0, contentFilterRecovered, stats, trig, cfg, earlySent)
}

func (r *Room) deliverPlanWithSeq(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, lastCommittedSeq int64, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config, earlySent *model.SentItem) bool {
	initStatus := pick(r.mgr.Transport != nil, model.DeliverySending, model.DeliveryPlanned)
	delID, _ := r.mgr.Store.CreateDeliveryWithStatus(ctx, plan, initStatus)
	var sent []model.SentItem
	var deliveryErr error
	status, stickerDispatched := model.DeliverySent, false

	addSent := func(kind, pid, text, mediaID string) {
		sent = append(sent, model.SentItem{Kind: kind, PlatformMsgID: pid, Text: text, MediaID: mediaID, SentAt: time.Now().UnixMilli()})
	}
	fail := func(err error) {
		deliveryErr = err
		status = pick(errors.Is(err, transport.ErrRiskMuted), model.DeliveryAbortedRisk, pick(len(sent) > 0, model.DeliveryPartial, model.DeliveryFailed))
	}
	waitReady := func(delay time.Duration) bool {
		if (delay > 0 && !sleepOrCtx(ctx, delay)) || r.epoch.Load() != plan.Epoch {
			status = pick(r.epoch.Load() != plan.Epoch, model.DeliveryAbortedEpoch, model.DeliveryPartial)
			return false
		}
		if !r.ensureSlot(ctx, cfg) || r.epoch.Load() != plan.Epoch {
			status = pick(r.epoch.Load() != plan.Epoch, model.DeliveryAbortedEpoch, pick(len(sent) > 0, model.DeliveryPartial, model.DeliveryFailed))
			return false
		}
		return true
	}

	var bubblesOK atomic.Bool
	if r.mgr.Transport != nil {
		botName, selfID, maxPerMin := r.botDisplayName(cfg), r.mgr.Transport.SelfID(), cfg.Policy.MaxMsgsPerMin
		firstOpts := transport.SendOptions{ReplyToMsgID: plan.ReplyToMsgID, MentionUserID: plan.MentionUserID}
		recordSent := func(kind, pid, text, mediaID string, part model.Part) {
			addSent(kind, pid, text, mediaID)
			r.recordBotMessage(ctx, pid, botName, part)
		}

		// Overlap sticker embedding/rerank/file-read with bubble delivery for non-sticker-only turns.
		stickerOnly := len(plan.Bubbles) == 0 && len(plan.DirectMedia) == 0 && len(plan.ForwardNodes) < 2 && plan.StealMediaID == ""
		var bubblesDoneCh chan struct{}
		var closeBubblesDoneOnce sync.Once
		closeBubblesDone := func() {
			if bubblesDoneCh != nil {
				closeBubblesDoneOnce.Do(func() { close(bubblesDoneCh) })
			}
		}
		defer closeBubblesDone()
		if !stickerOnly && plan.StickerIntent != "" && r.mgr.Stickers != nil &&
			(!r.ch.IsGroup() || r.outboundRemaining(time.Now(), maxPerMin) >= 2) {
			bubblesDoneCh = make(chan struct{})
			ctxQ := trig.msg.PlainText() + " -> " + plan.RawText
			stickerDispatched = r.dispatchStickerAsync(plan.Epoch, plan.StickerIntent, ctxQ, cfg, func(sctx context.Context) (bool, error) {
				select {
				case <-bubblesDoneCh:
				case <-sctx.Done():
					return false, sctx.Err()
				}
				if !bubblesOK.Load() {
					return false, context.Canceled
				}
				if strings.TrimSpace(plan.RawText) != "" && !sleepOrCtx(sctx, secDur(0.35+rand.Float64()*0.65)) {
					return false, sctx.Err()
				}
				if r.epoch.Load() != plan.Epoch {
					return false, context.Canceled
				}
				return !r.ch.IsGroup() || maxPerMin <= 0 || r.outboundRemaining(time.Now(), maxPerMin) > 0, nil
			})
			if !stickerDispatched {
				closeBubblesDone()
				bubblesDoneCh = nil
			}
		}

		if r.ch.IsGroup() && maxPerMin > 0 {
			rem, needed := r.outboundRemaining(time.Now(), maxPerMin), len(plan.Bubbles)+len(plan.DirectMedia)
			tight := pick(isExplicitTriggerKind(trig.kind), rem < needed, rem <= needed)
			if len(plan.Bubbles) > 1 && tight && earlySent == nil {
				plan.Bubbles = []string{strings.Join(plan.Bubbles, "\n")}
				r.mgr.Logger.Info("collapsed bubbles for rate-limit headroom", "channel", r.ch, "remaining", rem, "needed", needed)
			}
			if rem <= 0 {
				_ = r.ensureSlot(ctx, cfg)
			}
		}

		// 1. Merged-forward guide card or plain text bubbles.
		forwardDelivered := false
		if len(plan.ForwardNodes) >= 2 && earlySent == nil && r.epoch.Load() == plan.Epoch {
			_ = r.ensureSlot(ctx, cfg)
			fnodes := make([]transport.ForwardNode, len(plan.ForwardNodes))
			for i, txt := range plan.ForwardNodes {
				fnodes[i] = transport.ForwardNode{SenderID: selfID, SenderName: botName, Text: txt}
			}
			fpid, ferr := r.sendOutbound(ctx, cfg, 0, func(c context.Context) (string, error) {
				return r.mgr.Transport.SendForward(c, r.ch, fnodes, ExtractGuideTitleForDomain(plan.RawText, botName, AdvisoryDomain(plan.AdvisoryDomain)))
			})
			if ferr == nil {
				forwardDelivered = true
				addSent("forward", fpid, plan.RawText, "")
				if strings.TrimSpace(plan.ForwardLead) != "" && r.epoch.Load() == plan.Epoch {
					if lpid, lerr := r.sendText(ctx, cfg, 0, plan.ForwardLead, firstOpts); lerr == nil {
						addSent("text", lpid, plan.ForwardLead, "")
					} else if errors.Is(lerr, transport.ErrRiskMuted) {
						deliveryErr, status = lerr, model.DeliveryAbortedRisk
					}
				}
				r.recordBotMessage(ctx, fpid, botName, model.Part{Kind: model.PartText, Text: plan.RawText})
			} else if errors.Is(ferr, transport.ErrRiskMuted) {
				deliveryErr, status, forwardDelivered = ferr, model.DeliveryAbortedRisk, true
			} else {
				r.mgr.Logger.Warn("forward guide delivery failed, falling back to plain bubbles", "channel", r.ch, "err", ferr)
			}
		}
		if !forwardDelivered {
			startIdx := 0
			if earlySent != nil {
				sent = append(sent, *earlySent)
				r.mgr.statEarlyBubbleSent.Add(1)
				if len(plan.Bubbles) > 0 {
					b0 := strings.TrimSpace(plan.Bubbles[0])
					switch {
					case b0 == earlySent.Text || (b0 != "" && strings.HasPrefix(earlySent.Text, b0)):
						startIdx = 1
					case strings.HasPrefix(b0, earlySent.Text):
						rest := strings.TrimPrefix(b0, earlySent.Text)
						if cfg.Policy.StripTrailingPeriod && strings.HasPrefix(rest, "。") {
							after := strings.TrimPrefix(rest, "。")
							if after == "" || strings.HasPrefix(after, "\n") || strings.HasPrefix(after, "\r") || strings.HasPrefix(after, " ") {
								rest = after
							}
						}
						rest = strings.TrimLeft(rest, " \t\r\n")
						if rest == "" {
							startIdx = 1
						} else {
							plan.Bubbles[0] = rest
						}
					}
				}
			}
			for i := startIdx; i < len(plan.Bubbles); i++ {
				b := plan.Bubbles[i]
				if !waitReady(pick(i > 0, bubbleDelay(b, cfg.Policy.BubbleTypingDelayMax), 0)) {
					break
				}
				pid, err := r.sendText(ctx, cfg, 0, b, pick(i == 0 && earlySent == nil, firstOpts, transport.SendOptions{}))
				if err != nil {
					fail(err)
					break
				}
				recordSent("text", pid, b, "", model.Part{Kind: model.PartText, Text: b})
			}
		}

		// 2. DirectMedia (e.g. PNG charts) if text succeeded.
		if status == model.DeliverySent {
			retention := time.Duration(cfg.Frame.MediaRetentionHours) * time.Hour
			for di, dm := range plan.DirectMedia {
				if !waitReady(pick(len(sent) > 0 || di > 0, 400*time.Millisecond, 0)) {
					break
				}
				pid, err := r.sendImage(ctx, cfg, 0, dm.Data, dm.MimeType, transport.SendOptions{})
				if err != nil {
					fail(err)
					break
				}
				mediaID, sha, mime := dm.MediaID, dm.SHA256, dm.MimeType
				if mediaID == "" {
					if asset, _, ok := r.storeImageAsset(ctx, selfID, dm.Data, retention); ok {
						mediaID, sha, mime = asset.MediaID, asset.SHA256, asset.MimeType
					}
				}
				recordSent("image", pid, "", mediaID, model.Part{Kind: model.PartImage, MediaID: mediaID, SHA256: sha, MimeType: mime, Text: dm.Caption})
			}
		}

		// 2b. Zero-latency meme steal ([[steal: media_id]]).
		if status == model.DeliverySent && plan.StealMediaID != "" && r.mgr.Store != nil {
			if asset, aerr := r.mgr.Store.GetMediaAsset(ctx, r.ch, plan.StealMediaID); aerr == nil && asset.SHA256 != "" {
				if raw, mimeType, rerr := r.blobs().ReadMediaBytes(asset.SHA256, asset.MimeType); rerr == nil && len(raw) > 0 {
					if waitReady(pick(len(sent) > 0, secDur(0.4+rand.Float64()*0.4), 0)) {
						if pid, err := r.sendImage(ctx, cfg, 0, raw, mimeType, transport.SendOptions{}); err != nil {
							fail(err)
						} else {
							recordSent("image", pid, "", asset.MediaID, model.Part{Kind: model.PartImage, MediaID: asset.MediaID, SHA256: asset.SHA256, MimeType: mimeType, Text: "[偷图 media_id=" + asset.MediaID + "]"})
						}
					}
				}
			}
		}

		// 3. Reaction sticker: sync on sticker-only turns; non-sticker-only already prefetched above.
		if status == model.DeliverySent && bubblesDoneCh != nil {
			bubblesOK.Store(true)
		}
		closeBubblesDone()
		if status == model.DeliverySent && stickerOnly && plan.StickerIntent != "" && r.mgr.Stickers != nil {
			ctxQ := trig.msg.PlainText() + " -> " + plan.RawText
			sCtx, sCancel := context.WithTimeout(ctx, 6*time.Second)
			hit, serr := r.mgr.Stickers.PickOne(sCtx, sticker.SearchOptions{ChannelID: r.ch, Query: plan.StickerIntent, ContextQuery: ctxQ})
			sCancel()
			sendStickerTextFallback := func(warnMsg string, cause error) {
				fbText := pick(util.ContainsAny(plan.StickerIntent, "疑惑", "问号", "歪头", "懵"), "？", "👀")
				if pid, err := r.sendText(ctx, cfg, 0, fbText, firstOpts); err != nil {
					fail(err)
				} else {
					r.mgr.Logger.Warn(warnMsg, "channel", r.ch, "intent", plan.StickerIntent, "fallback", fbText, "err", cause)
					recordSent("text", pid, fbText, "", model.Part{Kind: model.PartText, Text: fbText})
				}
			}
			if serr != nil || hit == nil {
				if isExplicitTriggerKind(trig.kind) && waitReady(0) {
					sendStickerTextFallback("sticker-only turn missed match, fell back to text", serr)
				} else {
					deliveryErr, status = cmp.Or(serr, errors.New("sticker: no matching sticker found")), model.DeliveryFailed
				}
			} else if waitReady(0) {
				if raw, err := r.mgr.Stickers.ReadStickerFile(hit.Sticker); err != nil {
					fail(err)
				} else if pid, err := r.sendStickerImage(ctx, cfg, hit.Sticker, raw, plan.StickerIntent, botName, 25*time.Second); err != nil {
					if isExplicitTriggerKind(trig.kind) && !errors.Is(err, transport.ErrRiskMuted) && ctx.Err() == nil && r.epoch.Load() == plan.Epoch {
						sendStickerTextFallback("sticker-only image send failed, fell back to text", err)
					} else {
						fail(err)
					}
				} else {
					_ = r.mgr.Store.RecordStickerUse(ctx, r.ch, hit.Sticker.StickerID)
					addSent("sticker", pid, "[sticker:"+hit.Sticker.StickerID+"]", "")
				}
			}
		}

		// 3b. Zero-latency inline QQ emoji reaction ([[react: ...]]).
		if status == model.DeliverySent && plan.ReactEmoji != "" && plan.TriggerMsgID != "" {
			if len(sent) == 0 && !stickerDispatched {
				if err := r.mgr.Transport.SendReaction(ctx, r.ch, plan.TriggerMsgID, plan.ReactEmoji); err != nil {
					if errors.Is(err, transport.ErrRiskMuted) {
						r.engageMuteWithErr(ctx, cfg, err)
					}
					fail(err)
				} else {
					addSent("react", plan.TriggerMsgID, plan.ReactEmoji, "")
				}
			} else {
				mid, emoji, expEp := plan.TriggerMsgID, plan.ReactEmoji, plan.Epoch
				r.mgr.wg.Go(func() {
					if sleepOrCtx(r.mgr.shutdownCtx, 350*time.Millisecond) && r.stillValid(expEp) {
						doTimeout(r.mgr.shutdownCtx, 3*time.Second, func(c context.Context) {
							if err := r.mgr.Transport.SendReaction(c, r.ch, mid, emoji); errors.Is(err, transport.ErrRiskMuted) {
								r.engageMuteWithErr(c, cfg, err)
							}
						})
					}
				})
			}
		}

		// 4. Optional playful poke after concise reply.
		if status == model.DeliverySent && plan.PokeAfterReply && plan.TriggerUserID != "" {
			r.schedulePoke(plan.TriggerUserID, posOr(secDur(cfg.Policy.Poke.AfterReplyDelaySec), 500*time.Millisecond), plan.Epoch)
		}
	}

	commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer commitCancel()
	if deliveryErr != nil {
		plan.Error = util.ClipRunes(deliveryErr.Error(), 240)
		_ = r.mgr.Store.UpdateDeliveryWithPlan(commitCtx, delID, status, plan, sent)
	} else {
		_ = r.mgr.Store.UpdateDelivery(commitCtx, delID, status, sent)
	}
	if status == model.DeliverySent && r.consecRiskHits.Load() > 0 && r.lastRiskAtNano.Load() > 0 && time.Since(time.Unix(0, r.lastRiskAtNano.Load())) > 5*time.Minute {
		r.consecRiskHits.Store(0)
	}
	r.logTurnDelivered(seg.ID, trig.kind, plan, status, stats, len(sent), deliveryErr)

	// Invariant (SPEC §3): ONLY delivered turns enter the FrozenFrame timeline and commit deferred trims.
	if len(sent) == 0 && !(stickerDispatched && bubblesOK.Load()) && r.mgr.Transport != nil {
		return false
	}
	if contentFilterRecovered {
		r.closeActiveSegment(commitCtx, seg.ID)
		r.mgr.Logger.Warn("rotated poisoned segment after content-filter recovery", "channel", r.ch, "segment", seg.ID)
		return true
	}
	if len(newFrames) > 0 && newFrames[len(newFrames)-1].Role == "assistant" {
		hasDeliveredMedia := slices.ContainsFunc(sent, func(s model.SentItem) bool { return s.Kind == "image" || s.Kind == "sticker" })
		if status != model.DeliverySent {
			var parts []string
			for _, s := range sent {
				if s.Text != "" {
					parts = append(parts, s.Text)
				}
			}
			if len(parts) > 0 {
				newFrames[len(newFrames)-1].Text = strings.Join(parts, "\n")
			} else if hasDeliveredMedia {
				newFrames[len(newFrames)-1].Text = "[已发送图片]"
			}
		} else if strings.TrimSpace(newFrames[len(newFrames)-1].Text) == "" && (hasDeliveredMedia || len(plan.DirectMedia) > 0) {
			newFrames[len(newFrames)-1].Text = "[已发送图片]"
		}
	}
	_ = r.mgr.Frames.AppendFrozenFramesWithSeq(commitCtx, seg, trimUpToIdx, lastCommittedSeq, newFrames...)
	return true
}

func (r *Room) logTurnDelivered(segID int64, trigKind string, plan model.TurnPlan, status model.DeliveryStatus, stats agent.TurnStats, sentCount int, deliveryErr error) {
	hitPct := pick(stats.PromptTokens > 0, float64(stats.CachedTokens)*100.0/float64(max(stats.PromptTokens, 1)), 0.0)
	args := []any{
		"channel", r.ch, "seg_id", segID, "trigger", trigKind, "advisory", plan.Advisory, "status", status,
		"model", stats.ModelUsed, "fallback", stats.FallbackUsed, "iters", stats.Iterations,
		"tools", strings.Join(stats.ToolNames, ","), "prompt_tok", stats.PromptTokens, "cached_tok", stats.CachedTokens,
		"cache_hit_pct", fmt.Sprintf("%.1f%%", hitPct), "comp_tok", stats.CompletionTokens, "latency_ms", stats.TotalLatencyMs,
		"bubbles", sentCount, "forward", len(plan.ForwardNodes) >= 2, "sticker", plan.StickerIntent != "",
	}
	if plan.Effort != "" {
		args = append(args, "effort", plan.Effort)
	}
	if stats.FirstMissReason != "" {
		args = append(args, "miss_reason", stats.FirstMissReason)
	}
	if stats.ToolErrors > 0 {
		args = append(args, "tool_errs", stats.ToolErrors)
	}
	if deliveryErr != nil {
		args = append(args, "err", deliveryErr.Error())
	}
	r.mgr.Logger.Info("turn delivered", args...)
}

// --- Natural Output Formatting & Text Heuristics ---

func FormatBubbles(text string, pol config.PolicyConfig) []string {
	return FormatBubblesWithMode(text, pol, false)
}

func softenAdvisoryDashes(s string) string {
	if !strings.Contains(s, "——") {
		return s
	}
	lines := strings.Split(s, "\n")
	for i, ln := range lines {
		if !strings.Contains(ln, "——") || util.ContainsAny(ln, "http://", "https://") {
			continue
		}
		ln = advisoryDashReplacer.Replace(ln)
		for strings.Contains(ln, "，，") {
			ln = strings.ReplaceAll(ln, "，，", "，")
		}
		lines[i] = strings.TrimLeft(ln, "，")
	}
	return strings.Join(lines, "\n")
}

func formatBubbleLine(s string, pol config.PolicyConfig, casualProse bool, periodLimit int) string {
	return formatBubbleLineOpts(s, pol, casualProse, true, periodLimit)
}

func formatBubbleLineOpts(s string, pol config.PolicyConfig, casualProse, allowDashSoften bool, periodLimit int) string {
	if pol.SoftenCasualPunctuation {
		if casualProse && util.ContainsAny(s, "——", "；") && !util.ContainsAny(s, "http://", "https://") {
			s = strings.TrimSpace(casualPunctReplacer.Replace(s))
			for strings.Contains(s, "  ") {
				s = strings.ReplaceAll(s, "  ", " ")
			}
		} else if !casualProse && allowDashSoften && strings.Contains(s, "——") {
			s = softenAdvisoryDashes(s)
		}
	}
	if pol.StripTrailingPeriod {
		if rn := []rune(s); len(rn) > 1 && len(rn) <= periodLimit && rn[len(rn)-1] == '。' && rn[len(rn)-2] != '。' {
			return string(rn[:len(rn)-1])
		}
	}
	return s
}

// FormatBubblesWithMode formats reply bubbles with awareness of casual vs advisory mode.
func FormatBubblesWithMode(text string, pol config.PolicyConfig, advisory bool) []string {
	if text = SanitizeReplyMarkdown(text); text == "" {
		return nil
	}
	isCodeOrTable, isStructured := strings.Contains(text, "```") || containsMarkdownTable(text), IsStructuredReply(text)
	casualProse := !advisory && !isCodeOrTable && !isStructured
	periodLimit := pick(casualProse, 60, 25)
	formatLine := func(s string) string { return formatBubbleLineOpts(s, pol, casualProse, !isCodeOrTable, periodLimit) }
	if !pol.SplitNewlineBubbles || isCodeOrTable {
		return []string{formatLine(text)}
	}
	if isStructured {
		if paras := nonEmptyStrings(strings.Split(text, "\n\n")); len(paras) == 2 && len([]rune(paras[0])) >= 20 && len([]rune(paras[1])) >= 12 {
			return []string{formatLine(paras[0]), formatLine(paras[1])}
		}
		return []string{formatLine(text)}
	}
	bubbles, maxB := nonEmptyLines(text), posOr(pol.MaxReplyBubbles, 4)
	if len(bubbles) > maxB {
		tail := bubbles[maxB-1:]
		bubbles = append(bubbles[:maxB-1], strings.Join(tail, pick(slices.ContainsFunc(tail, func(s string) bool { return len([]rune(s)) > 14 }), "\n", " ")))
	}
	for i := range bubbles {
		bubbles[i] = formatLine(bubbles[i])
	}
	return bubbles
}

// buildBubblesWithEarly formats reply bubbles when an early first bubble was already sent,
// stripping the sent first line before FormatBubblesWithMode so rate-limit collapse or
// structured-reply downgrade can never duplicate line 1 or leave stray leading punctuation.
func buildBubblesWithEarly(cleanOutText string, earlySent *model.SentItem, earlyRaw string, pol config.PolicyConfig, advisoryMode bool) []string {
	if earlySent == nil {
		return FormatBubblesWithMode(cleanOutText, pol, advisoryMode)
	}
	trimmed := strings.TrimLeft(cleanOutText, " \t\r\n")
	if trimmed == "" {
		return []string{earlySent.Text}
	}
	firstLine, restText, _ := strings.Cut(trimmed, "\n")
	firstTrim := strings.TrimSpace(firstLine)
	matchesEarly := firstTrim == earlySent.Text ||
		(earlyRaw != "" && (firstTrim == earlyRaw || SanitizeReplyMarkdown(earlyRaw) == firstTrim)) ||
		formatBubbleLine(firstTrim, pol, true, 60) == earlySent.Text ||
		strings.TrimRight(firstTrim, "。") == earlySent.Text
	if !matchesEarly {
		return FormatBubblesWithMode(cleanOutText, pol, advisoryMode)
	}
	restText = strings.TrimSpace(restText)
	if restText == "" {
		return []string{earlySent.Text}
	}
	restPol := pol
	if restPol.MaxReplyBubbles > 1 {
		restPol.MaxReplyBubbles--
	}
	restBubbles := FormatBubblesWithMode(restText, restPol, advisoryMode)
	return append([]string{earlySent.Text}, restBubbles...)
}

// SmartReplyDecoration omits quote/@ when directly below target, quotes when displaced,
// delayed (>=8s), or proactively replying to an interleaved multi-speaker exchange, and never quotes pokes/broadcasts.
func SmartReplyDecoration(trig triggerState, msgsSinceTrigger int, pol config.PolicyConfig) (string, string) {
	if trig.msg.PlatformMsgID == "" {
		return "", ""
	}
	if pol.SmartReplyDecoration {
		switch trig.kind {
		case "poke", "poke_bystander", "cron", "dm", "travel", "trading", "flag", "gazette", "steam_alert", "steam_deals":
			return "", ""
		}
		delayed := !trig.enqueuedAt.IsZero() && time.Since(trig.enqueuedAt) >= 8*time.Second
		ambiguousProactive := (trig.proactive || trig.kind == "nickname") && trig.interleavedBefore
		if msgsSinceTrigger <= 0 && !delayed && !ambiguousProactive {
			return "", ""
		}
	}
	return trig.msg.PlatformMsgID, ""
}

func bubbleDelay(bubble string, maxSec float64) time.Duration {
	return secDur(min(max((0.35+float64(len([]rune(bubble)))*0.035)*(0.7+rand.Float64()*0.6), 0.25), posOr(maxSec, 1.4)))
}
func containsMarkdownTable(s string) bool { return util.ContainsAny(s, "|---", "| ---", "|:---") }

var (
	casualPunctReplacer  = strings.NewReplacer("——", " ", "；", "，")
	advisoryDashReplacer = strings.NewReplacer(" —— ", "，", "—— ", "，", " ——", "，", "——", "，")
	qqEmojiNames         = map[string]string{
		"76": "赞", "66": "爱心", "182": "笑哭", "179": "doge", "271": "吃瓜",
		"357": "裂开", "424": "续火", "181": "戳一戳", "269": "思考", "319": "比心",
	}
	qqEmojiAliases = map[string]string{
		"赞": "76", "👍": "76", "like": "76", "爱心": "66", "❤": "66", "❤️": "66", "heart": "66",
		"笑哭": "182", "😂": "182", "🤣": "182", "狗头": "179", "doge": "179", "🐶": "179",
		"吃瓜": "271", "🍉": "271", "裂开": "357", "无语": "357", "💔": "357",
		"续火": "424", "🔥": "424", "戳一戳": "181", "比心": "319",
	}
	trailingEmojiRe = regexp.MustCompile("[🌀-🫿☀-➿🀀-🀯][️🏻-🏿]*$")
	trailingFaceRe  = regexp.MustCompile(`(?i)\[\s*face\s*[:：]\s*([^\]\n]{1,16}?)\s*\]$`)
	anyFaceTagRe    = regexp.MustCompile(`(?i)\[\s*face\s*[:：]\s*([^\]\n]{1,16}?)\s*\]`)
	multiSpaceRe    = regexp.MustCompile(`[ \t]{2,}`)
	mockingFaceKeys = map[string]bool{"doge": true, "斜眼笑": true, "笑哭": true, "坏笑": true, "偷笑": true, "吃瓜": true, "得意": true, "狂笑": true}
)

func shouldSkipDuplicateReaction(emoji string, recent []string) bool {
	return emoji != "" && len(recent) > 0 && (recent[len(recent)-1] == emoji || (emoji == "182" && slices.Contains(recent, "182")))
}
func qqEmojiDisplayName(id string) string {
	return cmp.Or(qqEmojiNames[strings.TrimSpace(id)], "表情#"+strings.TrimSpace(id))
}
func normalizeQQEmojiID(raw string) string {
	s := strings.TrimSpace(raw)
	if s != "" && strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' }) == -1 {
		return s
	}
	return qqEmojiAliases[strings.ToLower(s)]
}

func normalizeFaceKey(raw string) string {
	k := strings.ToLower(strings.TrimSpace(raw))
	switch k {
	case "狗头":
		return "doge"
	case "无语":
		return "无奈"
	case "思考":
		return "暗中观察"
	case "冷汗", "擦汗", "汗":
		return "流汗"
	default:
		return k
	}
}

func extractTrailingEmoji(s string) string {
	trimmed := strings.TrimRightFunc(s, unicode.IsSpace)
	if m := trailingFaceRe.FindStringSubmatch(trimmed); len(m) == 2 {
		if k := normalizeFaceKey(m[1]); k != "" {
			return "face:" + k
		}
	}
	if e := trailingEmojiRe.FindString(trimmed); e != "" {
		return e
	}
	// Also detect any QQ face embedded in earlier bubbles so multi-bubble turns count toward rolling face density.
	if matches := anyFaceTagRe.FindAllStringSubmatch(trimmed, -1); len(matches) > 0 {
		if k := normalizeFaceKey(matches[len(matches)-1][1]); k != "" {
			return "face:" + k
		}
	}
	return ""
}

func cleanFaceStripSpaces(s string) string {
	lines := strings.Split(s, "\n")
	for i, ln := range lines {
		lines[i] = strings.TrimSpace(multiSpaceRe.ReplaceAllString(ln, " "))
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// stripFaceTags removes QQ [face:xxx] tags (either all or only mocking ones) while preserving non-empty text.
func stripFaceTags(text string, onlyMocking bool) string {
	if !strings.Contains(text, "[") {
		return text
	}
	cleaned := anyFaceTagRe.ReplaceAllStringFunc(text, func(match string) string {
		if !onlyMocking {
			return ""
		}
		if m := anyFaceTagRe.FindStringSubmatch(match); len(m) == 2 && mockingFaceKeys[normalizeFaceKey(m[1])] {
			return ""
		}
		return match
	})
	return cmp.Or(cleanFaceStripSpaces(cleaned), text)
}

// stripRepeatedTailEmoji throttles overused QQ [face:xxx] tags (at most 1 per casual turn, never
// two identical faces in a row, and capped at <50% density across recent 4 casual turns) while
// preserving the 3rd-consecutive breaker for Unicode emojis.
func stripRepeatedTailEmoji(text string, recent []string) string {
	work := text
	// Cap casual replies to at most 1 [face:...] tag total (keep only the last one).
	if locs := anyFaceTagRe.FindAllStringIndex(work, -1); len(locs) > 1 {
		var b strings.Builder
		last := 0
		for _, loc := range locs[:len(locs)-1] {
			b.WriteString(work[last:loc[0]])
			last = loc[1]
		}
		b.WriteString(work[last:])
		work = cmp.Or(cleanFaceStripSpaces(b.String()), work)
	}
	tail := extractTrailingEmoji(work)
	if tail == "" {
		return work
	}
	if strings.HasPrefix(tail, "face:") {
		consecSame := len(recent) >= 1 && recent[len(recent)-1] == tail
		recentFaces := 0
		for _, r := range recent {
			if strings.HasPrefix(r, "face:") {
				recentFaces++
			}
		}
		if consecSame || recentFaces >= 2 {
			return stripFaceTags(work, false)
		}
		return work
	}
	if len(recent) < 2 || recent[len(recent)-1] != tail || recent[len(recent)-2] != tail {
		return work
	}
	return cmp.Or(strings.TrimRightFunc(strings.TrimSuffix(strings.TrimRightFunc(work, unicode.IsSpace), tail), unicode.IsSpace), work)
}
