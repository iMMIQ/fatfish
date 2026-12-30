package room

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

// --- Turn Execution & Delivery ---

func (r *Room) startTurn(trig triggerState) {
	if r.mgr.Hub != nil {
		r.mgr.Hub.NoteForegroundActivity()
	}
	cfg, startEpoch, now := r.mgr.Config.Get(), r.epoch.Load(), time.Now()
	batch := pick(len(r.pendingMsgs) > 0, slices.Clone(r.pendingMsgs), []model.Message{trig.msg})
	r.pendingMsgs = nil
	seenCopy, tailEmojisCopy, lastSegID := maps.Clone(r.seenInSegment), slices.Clone(r.recentTailEmojis), r.lastSegID

	trig.reactAllowed = !(trig.kind == "link" && strings.TrimSpace(cfg.LinkParser.ReactionEmojiID) != "") &&
		!(cfg.Policy.ProactiveCooldownSec > 0 && sinceRecent(r.lastProactiveReact, now, intSec(max(cfg.Policy.ProactiveCooldownSec*2, 120)))) &&
		!(trig.msg.SenderID != "" && r.lastReactByUser.has(trig.msg.SenderID, now, 6*time.Minute))
	trig.recentReactEmojis = slices.Clone(r.recentReactEmojis)

	turnCtx, cancel := context.WithCancel(r.mgr.shutdownCtx)
	r.turnActive = true
	r.turnBusy.Store(true)
	r.earlyBubbleActive.Store(false)
	r.turnPhase.Store(turnPhaseGenerating)
	r.turnCancel, r.turnTriggerKind, r.turnTriggerSender, r.turnTriggerMsg, r.turnEnqueuedAt = cancel, trig.kind, trig.msg.SenderID, cloneMessage(trig.msg), trig.enqueuedAt
	if trig.kind == "poke" {
		r.lastPokeReply = now
	}
	r.mgr.wg.Go(func() {
		defer cancel()
		out := r.runTurnWorker(turnCtx, trig, batch, startEpoch, lastSegID, seenCopy, tailEmojisCopy, cfg)
		r.post(func() {
			r.turnActive = false
			r.turnBusy.Store(false)
			r.earlyBubbleActive.Store(false)
			r.turnCancel, r.turnTriggerKind, r.turnTriggerSender, r.turnTriggerMsg, r.turnEnqueuedAt = nil, "", "", model.Message{}, time.Time{}
			if out.committed {
				r.turnSuperseded = 0
			}
			r.applyTurnOutcome(out)
			for len(r.pendingSysTriggers) > 0 && r.pendingTrigger == nil {
				nextEv := r.pendingSysTriggers[0]
				r.pendingSysTriggers[0] = model.SystemTriggerEvent{}
				r.pendingSysTriggers = r.pendingSysTriggers[1:]
				r.onSystemTrigger(nextEv)
			}
			if r.pendingTrigger != nil && !r.debounceArmed && !r.mgr.draining.Load() {
				r.armDebounce(10 * time.Millisecond)
			}
		})
	})
}

func (r *Room) applyTurnOutcome(out turnOutcome) {
	now := time.Now()
	if out.proactiveActed || out.committed {
		switch {
		case out.trig.kind == "link":
			r.lastLinkProactive = now
		case out.committed && out.trig.kind == "poke":
			r.lastPokeReply = now
		case out.trig.proactive || out.trig.kind == "nickname":
			r.lastProactive = now
		}
	}
	if out.proactiveReactEmoji != "" {
		if out.proactiveActed {
			r.lastProactiveReact = now
			r.lastReactByUser.set(out.trig.msg.SenderID, now, 64, 2*time.Hour)
		}
		r.recentReactEmojis = appendCapped(r.recentReactEmojis, 3, out.proactiveReactEmoji)
		r.noteReaction(out.proactiveReactTarget, "消息", out.proactiveReactEmoji, now)
	}
	if out.proactiveAnnoyed {
		if until := now.Add(6 * time.Minute); until.After(r.proactiveBackoffUntil) {
			r.proactiveBackoffUntil = until
		}
	}
	if out.skippedThread {
		r.resetThread()
	}
	if out.segID > 0 {
		if out.segID != r.lastSegID {
			r.lastSegID, r.seenInSegment, r.recentTailEmojis = out.segID, make(map[string]bool), nil
			if out.committed {
				for _, id := range out.seenMembers {
					r.seenInSegment[id] = true
				}
			} else {
				for _, id := range out.pinnedMembers {
					r.seenInSegment[id] = true
				}
			}
		} else if out.committed {
			for _, id := range out.seenMembers {
				r.seenInSegment[id] = true
			}
		}
	}
	if out.committed {
		r.lastBotReplyAt = now
		if out.trig.afterPeerBot {
			r.lastPeerBotBanter = now
		}
		for _, phrase := range out.botPhrases {
			r.recordRecentBotPhrase(phrase, now)
		}
		if out.advisoryDomain == AdvisoryDomainNone {
			r.recentTailEmojis = appendCapped(r.recentTailEmojis, 4, out.tailEmoji)
		}
		if isHumanID(out.trig.msg.SenderID) {
			if r.ch.IsGroup() {
				r.recordRecentBotTurn(out.trig.msg.SenderID, out.advisoryDomain != AdvisoryDomainNone, now)
			}
			if isExplicitTriggerKind(out.trig.kind) || out.trig.kind == "thread" {
				if r.threadUserID == out.trig.msg.SenderID && out.trig.kind == "thread" {
					r.threadTurns++
				} else {
					r.threadUserID, r.threadTurns = out.trig.msg.SenderID, 1
				}
				r.threadAdvisoryDomain, r.threadLastAt = out.advisoryDomain, now
			}
		}
		r.saveRuntimeStateAsync()
		return
	}
	if len(out.uncommittedBatch) > 0 && r.epoch.Load() == out.epoch {
		r.pendingMsgs = appendCapped(slices.Clone(out.uncommittedBatch), maxPendingMsgs, r.pendingMsgs...)
	}
}

func (r *Room) buildSegmentSnapshot(sctx context.Context, activeMembers []string, cfg *config.Config) (snap frame.SnapshotInput, err error) {
	now := time.Now()
	if r.mgr.Memory != nil {
		if snap, err = r.mgr.Memory.BuildSnapshotWithTime(sctx, r.ch, activeMembers, now, cfg.Location()); err != nil {
			return snap, err
		}
	}
	if r.mgr.Travel != nil && r.mgr.Travel.Enabled() {
		snap.TravelStatus = r.mgr.Travel.SnapshotForChannel(sctx, r.ch, now, cfg.Location())
	}
	if r.mgr.Trading != nil && r.mgr.Trading.Enabled() {
		snap.TradingStatus = r.mgr.Trading.SnapshotForChannel(sctx, r.ch, now)
	}
	if selfID, botName := r.selfID(), r.botDisplayName(cfg); botName != "" {
		snap.BotIdentity = "群内昵称: " + botName + pick(selfID != "", " | 你的 QQ 号(ID): "+selfID, "")
	}
	return snap, nil
}

func (r *Room) runTurnWorker(ctx context.Context, trig triggerState, batch []model.Message, startEpoch, lastSegID int64, seenInSegment map[string]bool, recentTailEmojis []string, cfg *config.Config) turnOutcome {
	outcome := turnOutcome{epoch: startEpoch, trig: trig, uncommittedBatch: batch}
	if !r.mgr.IsTransportConnected() {
		r.mgr.Logger.Warn("skipping turn: transport not connected", "channel", r.ch, "trigger", trig.kind)
		return outcome
	}
	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.Logger.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "pre_gen")
		return outcome
	}
	if (trig.kind == "plus_one_twist" || trig.kind == "plus_one_break") && !r.checkPlusOneSafe(ctx, trig.msg.PlainText()) {
		return outcome
	}
	if trig.proactive && r.mgr.Hub != nil {
		decision, annoyed, venting := r.runProactiveGateWithSignals(ctx, trig, cfg)
		if annoyed {
			outcome.proactiveAnnoyed = true
		}
		trig.userVenting = venting
		if decision == "ignore" {
			r.mgr.statProactiveReplySkipped.Add(1)
			return outcome
		}
		if emoji, ok := strings.CutPrefix(decision, "react:"); ok {
			if emoji = strings.TrimSpace(emoji); trig.reactAllowed && emoji != "" && !shouldSkipDuplicateReaction(emoji, trig.recentReactEmojis) &&
				r.mgr.Transport != nil && trig.msg.PlatformMsgID != "" {
				if err := r.mgr.Transport.SendReaction(ctx, r.ch, trig.msg.PlatformMsgID, emoji); errors.Is(err, transport.ErrRiskMuted) {
					r.engageMuteWithErr(ctx, cfg, err)
				} else if err != nil {
					r.mgr.Logger.Warn("proactive gate reaction failed", "channel", r.ch, "emoji", emoji, "err", err)
				} else {
					outcome.proactiveActed, outcome.proactiveReactEmoji, outcome.proactiveReactTarget = true, emoji, trig.msg.SenderName
					r.mgr.statProactiveReacted.Add(1)
					r.mgr.Logger.Info("proactive gate reacted", "channel", r.ch, "emoji", emoji)
				}
			}
			return outcome
		}
		r.mgr.statProactiveReplyDecided.Add(1)
		if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
			r.mgr.Logger.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "post_gate")
			return outcome
		}
	}

	var regexDomain AdvisoryDomain
	if cfg.Policy.Advisory.IsEnabled() {
		regexDomain = DetectAdvisoryDomainWithPrev(trig.msg.TextOnly(), trig.kind, trig.advisoryDomain != AdvisoryDomainNone, trig.advisoryDomain)
		for _, em := range trig.extraTriggers {
			if regexDomain == AdvisoryDomainNone {
				regexDomain = DetectAdvisoryDomainWithPrev(em.TextOnly(), trig.kind, false, AdvisoryDomainNone)
			}
		}
	}
	regexRecall := hasMemoryRecallCue(trig.msg.TextOnly())

	var routeCh chan turnDecisionRoute
	if r.decisionEnabled(cfg) && (isExplicitTriggerKind(trig.kind) || trig.kind == "thread" || trig.kind == "nickname") && !shouldSkipDecisionRouting(trig, regexDomain) {
		routeCh = make(chan turnDecisionRoute, 1)
		go func() { routeCh <- r.routeTurnWithDecision(ctx, trig, batch, cfg) }()
	}

	// Only launch speculative pre-turn recall when deterministic cues already indicate recall/advisory;
	// otherwise wait for routeTurnWithDecision to confirm needQuickRecall before spending a local Embed call.
	var recallCh chan memory.QuickRecallMeta
	var cancelRecall context.CancelFunc
	recallQuery := ""
	canQuickRecall := r.mgr.Memory != nil && (isExplicitTriggerKind(trig.kind) || trig.kind == "thread" || trig.kind == "nickname")
	if canQuickRecall {
		recallQuery = buildQuickRecallQuery(trig, batch)
	}
	if canQuickRecall && recallQuery != "" && (regexDomain != AdvisoryDomainNone || regexRecall) {
		var recallCtx context.Context
		recallCtx, cancelRecall = context.WithCancel(ctx)
		defer cancelRecall()
		recallCh = make(chan memory.QuickRecallMeta, 1)
		go func() { recallCh <- r.mgr.Memory.QuickRecallWithMeta(recallCtx, r.ch, recallQuery, 3) }()
	}

	var toolsHash string
	if r.mgr.Registry != nil {
		toolsHash = r.mgr.Registry.Hash()
	}
	var batchMaxSeq int64
	for _, m := range batch {
		if m.Seq > batchMaxSeq {
			batchMaxSeq = m.Seq
		}
	}
	if trig.msg.Seq > batchMaxSeq {
		batchMaxSeq = trig.msg.Seq
	}
	trigMsgs := append(slices.Clone(trig.extraTriggers), trig.msg)
	referencedTargets := r.referencedHumanIDs(ctx, trigMsgs, 2)
	activeMembers := prioritizedMembers(trigMsgs, referencedTargets, batch)
	seg, closedSeg, err := r.mgr.Frames.EnsureActiveSegmentWithOptions(
		ctx, r.ch, startEpoch, frame.ScopeHash(cfg.PersonaHash, toolsHash, cfg.Models.Primary.Model),
		func(sctx context.Context) (frame.SnapshotInput, error) {
			return r.buildSegmentSnapshot(sctx, activeMembers, cfg)
		},
		func(sctx context.Context, closed *store.SegmentRecord) string {
			return withTimeout(sctx, 4*time.Second, func(c context.Context) string { return r.mgr.generateSegmentSummary(c, closed) })
		},
		frame.SegmentOptions{
			HasTool: func(name string) bool {
				if r.mgr.Registry == nil {
					return true
				}
				_, ok := r.mgr.Registry.Lookup(name)
				return ok
			},
		},
	)
	if err != nil {
		r.mgr.Logger.Error("ensure segment failed", "channel", r.ch, "err", err)
		return outcome
	}
	if closedSeg != nil {
		r.mgr.enqueueClosedSegment(closedSeg)
	}
	outcome.segID = seg.ID
	var newMemberDelta []string
	if seg.ID != lastSegID {
		// Only mark members whose cards actually survived snapshot budget truncation as seen,
		// so truncated members are cleanly injected via MemberCardDelta when they speak later.
		included := extractSnapshotMemberIDs(seg.PinnedSnapshot)
		outcome.pinnedMembers = included
		seenInSegment, recentTailEmojis = make(map[string]bool, len(included)), nil
		for _, id := range included {
			seenInSegment[id] = true
		}
	} else {
		var unseen []memory.MemberDeltaInput
		for _, m := range batch {
			if !m.FromBot && isHumanID(m.SenderID) && m.SenderRole != "ignored_bot" && !seenInSegment[m.SenderID] {
				seenInSegment[m.SenderID] = true
				unseen = append(unseen, memory.MemberDeltaInput{MemberID: m.SenderID, DisplayName: m.SenderName})
			}
		}
		// Also inject profiles for mentioned or replied-to humans (up to 2) not yet seen in this segment.
		var missingTargetIDs []string
		for _, tid := range referencedTargets {
			if !seenInSegment[tid] {
				seenInSegment[tid] = true
				missingTargetIDs = append(missingTargetIDs, tid)
			}
		}
		if len(missingTargetIDs) > 0 {
			var nameMap map[string]string
			if r.mgr.Store != nil {
				nameMap, _ = r.mgr.Store.GetMemberNamesByIDs(ctx, r.ch, missingTargetIDs)
			}
			for _, tid := range missingTargetIDs {
				unseen = append(unseen, memory.MemberDeltaInput{MemberID: tid, DisplayName: nameMap[tid]})
			}
		}
		if len(unseen) > 0 && r.mgr.Memory != nil {
			newMemberDelta = r.mgr.Memory.MemberCardDeltas(ctx, r.ch, unseen)
		}
	}
	outcome.seenMembers = slices.Collect(maps.Keys(seenInSegment))

	trigIDs := make([]string, 0, len(trig.extraTriggers)+1)
	for _, em := range append(slices.Clone(trig.extraTriggers), trig.msg) {
		if em.PlatformMsgID != "" {
			trigIDs = append(trigIDs, em.PlatformMsgID)
		}
	}
	userPayload := frame.FormatUserTurnWithTriggers(batch, cfg.Location(), newMemberDelta, trigIDs, cfg.Frame.MaxBackgroundImages, cfg.Frame.MaxImagesPerRequest)

	var decRoute turnDecisionRoute
	if routeCh != nil {
		select {
		case decRoute = <-routeCh:
		case <-ctx.Done():
		}
	}
	advisoryDomain, routedEffort, needQuickRecall := resolveTurnRoute(regexDomain, regexRecall, decRoute, cfg.Policy.Advisory, cfg.Policy.CasualReasoningEffort)
	if decRoute.ok {
		r.mgr.Logger.Info("turn routed via decision",
			"channel", r.ch, "trigger", trig.kind, "domain", cmp.Or(string(advisoryDomain), "none"),
			"regex_domain", cmp.Or(string(regexDomain), "none"), "tier", decRoute.tier,
			"effort", routedEffort, "serious", fmt.Sprintf("%.2f", decRoute.seriousness),
			"p_recall", fmt.Sprintf("%.2f", decRoute.needRecall), "recall", needQuickRecall,
			"has_img", decRoute.hasImage, "latency_ms", decRoute.latencyMs)
	}
	advisoryMode := advisoryDomain != AdvisoryDomainNone
	outcome.advisoryDomain = advisoryDomain

	// Commit compact pre-turn memory recall directly into the user FrozenFrame (capped) so
	// Turn N and Turn N+1 remain 100% byte-identical and never bust the cross-turn KV prefix cache.
	if !needQuickRecall && cancelRecall != nil {
		cancelRecall()
	}
	if needQuickRecall && canQuickRecall && recallQuery != "" {
		var qr memory.QuickRecallMeta
		if recallCh != nil {
			select {
			case qr = <-recallCh:
			case <-ctx.Done():
			}
		} else if ctx.Err() == nil {
			qr = r.mgr.Memory.QuickRecallWithMeta(ctx, r.ch, recallQuery, 3)
		}
		r.mgr.statQuickRecallCalls.Add(1)
		if qr.EmbedTimedOut {
			r.mgr.statQuickRecallEmbedTimeouts.Add(1)
		}
		if qr.Text != "" {
			cleanRecall := util.SanitizePromptControlTags(netutil.SanitizeExternalDataContent(util.ClipRunes(strings.TrimSpace(qr.Text), 360)))
			block := "[相关群记忆参考]\n" + cleanRecall
			if strings.TrimSpace(userPayload.Text) != "" {
				userPayload.Text += "\n" + block
			} else {
				userPayload.Text = block
			}
		}
		r.mgr.Logger.Info("quick recall completed", "channel", r.ch, "trigger", trig.kind,
			"latency_ms", qr.LatencyMs, "embed_timeout", qr.EmbedTimedOut,
			"profiles", qr.ProfileHits, "notes", qr.NoteHits, "lore", qr.LoreHits, "episodes", qr.EpisodeHits,
			"injected", qr.Text != "")
	}

	if trig.flagBustNote != "" {
		cleanBust := util.SanitizePromptControlTags(netutil.SanitizeExternalDataContent(trig.flagBustNote))
		if strings.TrimSpace(userPayload.Text) != "" {
			userPayload.Text += "\n" + cleanBust
		} else {
			userPayload.Text = cleanBust
		}
	}
	// Inject active trip draft summary, sender's travel prefs, and approved channel POI notes strictly on travel turns
	// so casual chat turns keep 100% byte-identical [msg 0..1] KV cache prefixes.
	if advisoryDomain == AdvisoryDomainTravel && r.mgr.Store != nil {
		var travelCtx []string
		if tripSum := r.mgr.Store.ActiveTripSummary(ctx, r.ch); tripSum != "" {
			travelCtx = append(travelCtx, "[本群进行中行程草稿] "+tripSum)
		}
		if pref, perr := r.mgr.Store.GetMemberTravelPref(ctx, r.ch, trig.msg.SenderID); perr == nil {
			if pSum := store.FormatMemberTravelPref(pref); pSum != "" {
				travelCtx = append(travelCtx, "[提问者旅行偏好] "+pSum)
			}
		}
		cityHint := trig.msg.TextOnly()
		if drafts, derr := r.mgr.Store.ListTripDrafts(ctx, r.ch, 1); derr == nil && len(drafts) > 0 && drafts[0].Destination != "" {
			cityHint = drafts[0].Destination
		}
		if poiSum := r.mgr.Store.ApprovedPOINotesSummary(ctx, r.ch, cityHint); poiSum != "" {
			travelCtx = append(travelCtx, "[本群已核准实测/避雷] "+poiSum)
		}
		if len(travelCtx) > 0 {
			block := strings.Join(travelCtx, "\n")
			if strings.TrimSpace(userPayload.Text) != "" {
				userPayload.Text += "\n" + block
			} else {
				userPayload.Text = block
			}
		}
	}
	if modeTag := buildTurnModeTagWithRoute(trig, advisoryDomain, decRoute); modeTag != "" {
		if strings.TrimSpace(userPayload.Text) != "" {
			userPayload.Text += "\n" + modeTag
		} else {
			userPayload.Text = modeTag
		}
	}
	ephemeralHint := buildPresenceEphemeralHint(trig, advisoryMode)

	isAdmin := cfg.IsAdmin(trig.msg.SenderID)
	mixedSenders := false
	for _, em := range trig.extraTriggers {
		if em.SenderID != trig.msg.SenderID {
			mixedSenders = true
		}
		if !cfg.IsAdmin(em.SenderID) {
			isAdmin = false
		}
	}
	taintedByExternal := mixedSenders || strings.Contains(userPayload.Text, "<external_data")

	turnIn := agent.TurnInput{
		ChannelID: r.ch, Epoch: startEpoch, Segment: seg, PersonaText: cfg.PersonaText,
		UserPayload: userPayload, EphemeralHint: ephemeralHint,
		SenderID: trig.msg.SenderID, SenderName: trig.msg.SenderName, IsAdmin: isAdmin, TaintedByExternal: taintedByExternal,
		TriggerMsgID: trig.msg.PlatformMsgID, TriggerKind: trig.kind, AdvisoryMode: advisoryMode,
	}
	if advisoryMode {
		adv := cfg.Policy.Advisory
		turnIn.ReasoningEffort, turnIn.ThinkingType, turnIn.MaxToolIterations = routedEffort, adv.ThinkingType, adv.MaxToolIterations
		turnIn.Temperature, turnIn.TopP, turnIn.PresencePenalty, turnIn.FrequencyPenalty = adv.Temperature, adv.TopP, adv.PresencePenalty, adv.FrequencyPenalty
	} else {
		if routedEffort != "" {
			turnIn.ReasoningEffort = routedEffort
		}
		if r.mgr.Hub != nil && r.mgr.Hub.HasPrimaryFallback() {
			// Cap casual-chat primary latency so upstream tail stalls fail over promptly to primary_fallback,
			// while leaving sufficient headroom for cold-cache / multimodal TTFT.
			turnIn.PrimaryTimeout = 45 * time.Second
		}
	}
	var (
		earlyMu       sync.Mutex
		earlySentItem *model.SentItem
		earlyDone     chan struct{}
		earlyOnce     sync.Once
	)
	if !advisoryMode && isExplicitTriggerKind(trig.kind) && !trig.soloMonologue && r.mgr.Transport != nil && cfg.Policy.MaxReplyBubbles != 1 {
		turnIn.OnEarlyBubble = func(cand string) bool {
			if r.turnPhase.Load() != turnPhaseGenerating || r.epoch.Load() != startEpoch || r.isStale(trig, cfg) || r.isMuted(time.Now()) {
				return false
			}
			if r.ch.IsGroup() && cfg.Policy.MaxMsgsPerMin > 0 && r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin) < 3 {
				return false
			}
			sanitized := SanitizeReplyMarkdownForBot(cand, r.botDisplayName(cfg))
			sanitized = stripRepeatedTailEmoji(sanitized, recentTailEmojis)
			if sanitized == "" || util.ContainsAny(sanitized, "——", "；") {
				return false
			}
			if rn := []rune(sanitized); len(rn) > 25 && rn[len(rn)-1] == '。' {
				return false
			}
			// Match FormatBubblesWithMode softening & period stripping so delivery prefix-dedup stays exact.
			formatted := formatBubbleLine(sanitized, cfg.Policy, true, 60)
			if formatted == "" || formatted != formatBubbleLine(cand, cfg.Policy, true, 60) {
				return false
			}
			replyTo, mentionUser := SmartReplyDecoration(trig, int(r.msgCount.Load()-trig.enqMsgCnt), cfg.Policy)
			started := false
			earlyOnce.Do(func() {
				if r.turnPhase.Load() != turnPhaseGenerating {
					return
				}
				r.earlyBubbleActive.Store(true)
				started = true
				done := make(chan struct{})
				earlyMu.Lock()
				earlyDone = done
				earlyMu.Unlock()
				go func() {
					defer close(done)
					eCtx, eCancel := context.WithTimeout(ctx, 4*time.Second)
					defer eCancel()
					if !r.ensureSlot(eCtx, cfg) || r.epoch.Load() != startEpoch {
						return
					}
					pid, serr := r.sendText(eCtx, cfg, 4*time.Second, formatted, transport.SendOptions{ReplyToMsgID: replyTo, MentionUserID: mentionUser})
					if serr != nil {
						return
					}
					botName := r.botDisplayName(cfg)
					r.recordBotMessage(eCtx, pid, botName, model.Part{Kind: model.PartText, Text: formatted})
					earlyMu.Lock()
					earlySentItem = &model.SentItem{Kind: "text", PlatformMsgID: pid, Text: formatted, SentAt: time.Now().UnixMilli()}
					earlyMu.Unlock()
				}()
			})
			return started
		}
	}
	waitEarly := func() *model.SentItem {
		earlyMu.Lock()
		done := earlyDone
		earlyMu.Unlock()
		if done != nil {
			<-done
		}
		earlyMu.Lock()
		defer earlyMu.Unlock()
		return earlySentItem
	}
	commitEarlyOnly := func(reason string) {
		es := waitEarly()
		if es == nil {
			return
		}
		cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cCancel()
		partialPlan := model.TurnPlan{
			ChannelID: r.ch, Epoch: startEpoch, SegmentID: seg.ID, TriggerMsgID: trig.msg.PlatformMsgID,
			TriggerUserID: trig.msg.SenderID, TriggerKind: trig.kind, RawText: es.Text, Bubbles: []string{es.Text},
		}
		if r.mgr.Store != nil {
			if delID, derr := r.mgr.Store.CreateDeliveryWithStatus(cCtx, partialPlan, model.DeliveryPartial); derr == nil {
				_ = r.mgr.Store.UpdateDelivery(cCtx, delID, model.DeliveryPartial, []model.SentItem{*es})
			}
		}
		if r.epoch.Load() == startEpoch && r.mgr.Frames != nil {
			_ = r.mgr.Frames.AppendFrozenFramesWithSeq(cCtx, seg, -1, batchMaxSeq, userPayload, frame.StoredFramePayload{Role: "assistant", Text: es.Text})
			outcome.committed, outcome.uncommittedBatch, outcome.botPhrases = true, nil, []string{es.Text}
		}
		r.mgr.statEarlyBubbleSent.Add(1)
		r.mgr.Logger.Warn("committed early bubble partial delivery after aborted turn",
			"channel", r.ch, "segment", seg.ID, "reason", reason)
	}

	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.Logger.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "pre_llm", "new_msgs", int(r.msgCount.Load()-trig.enqMsgCnt))
		if seg.ID != lastSegID && r.mgr.Store != nil {
			if deleted, _ := r.mgr.Store.DeleteEmptySegment(ctx, r.ch, seg.ID); deleted {
				outcome.segID = lastSegID
			}
		}
		return outcome
	}

	out, err := r.mgr.Runner.Run(ctx, turnIn)
	if err != nil {
		if infer.IsContentFiltered(err) {
			r.closeActiveSegment(ctx, seg.ID)
			r.mgr.Logger.Warn("closed content-filtered segment to prevent sticky failure", "channel", r.ch, "segment", seg.ID)
		}
		if ctx.Err() == nil {
			r.mgr.Logger.Error("agent turn failed", "channel", r.ch, "err", err)
		}
		commitEarlyOnly("runner_error")
		return outcome
	}

	if out.Skipped && out.Text == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" && out.ReactEmoji == "" && out.StealMediaID == "" {
		if (trig.kind == "mention" || trig.kind == "dm") && !trig.soloMonologue && !allowGracefulSkipOnExplicit(trig.msg) {
			r.mgr.Logger.Warn("overrode unexpected skip on explicit trigger", "channel", r.ch, "trigger", trig.kind, "seg_id", seg.ID)
			out.Skipped = false
			if r.mgr.Stickers != nil && cfg.Sticker.Enabled {
				fallbacks := [...]string{"歪头疑惑 探头看你", "探头暗中观察 好奇", "歪头卖萌 眨眼", "挠头 发呆", "托腮看你 等你说话"}
				out.StickerIntent = fallbacks[rand.Intn(len(fallbacks))]
				out.NewFrames = append(out.NewFrames, frame.StoredFramePayload{Role: "assistant", Text: "[[sticker: " + out.StickerIntent + "]]"})
			} else {
				out.Text = "？"
				out.NewFrames = append(out.NewFrames, frame.StoredFramePayload{Role: "assistant", Text: out.Text})
			}
		} else {
			if es := waitEarly(); es != nil {
				commitEarlyOnly("skipped_after_early")
				return outcome
			}
			r.mgr.Logger.Info("turn skipped gracefully", "channel", r.ch, "trigger", trig.kind, "solo_monologue", trig.soloMonologue,
				"seg_id", seg.ID, "prompt_tok", out.Stats.PromptTokens, "cached_tok", out.Stats.CachedTokens, "latency_ms", out.Stats.TotalLatencyMs)
			if seg.ID != lastSegID && r.mgr.Store != nil {
				if deleted, _ := r.mgr.Store.DeleteEmptySegment(ctx, r.ch, seg.ID); deleted {
					outcome.segID = lastSegID
				}
			}
			outcome.skippedThread, outcome.proactiveActed = trig.kind == "thread", trig.proactive || trig.kind == "nickname"
			return outcome
		}
	}
	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.Logger.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "post_gen", "new_msgs", int(r.msgCount.Load()-trig.enqMsgCnt))
		commitEarlyOnly("stale_post_gen")
		return outcome
	}

	cleanOutText := SanitizeReplyMarkdownForBot(out.Text, r.botDisplayName(cfg))
	reactEmoji := normalizeQQEmojiID(out.ReactEmoji)
	if !advisoryMode && cleanOutText != "" {
		if trig.userVenting {
			cleanOutText = stripFaceTags(cleanOutText, true)
		}
		cleanOutText = stripRepeatedTailEmoji(cleanOutText, recentTailEmojis)
	}
	outcome.tailEmoji = extractTrailingEmoji(cleanOutText)
	if cleanOutText != out.Text && len(out.NewFrames) > 0 && out.NewFrames[len(out.NewFrames)-1].Role == "assistant" {
		if repl := cmp.Or(cleanOutText, pick(out.StickerIntent != "", "[[sticker: "+out.StickerIntent+"]]", ""), pick(out.StealMediaID != "", "[[steal: "+out.StealMediaID+"]]", ""), pick(reactEmoji != "", "[[react: "+qqEmojiDisplayName(reactEmoji)+"]]", ""), pick(len(out.DirectMedia) > 0, "[已发送图片]", "")); repl != "" {
			out.NewFrames[len(out.NewFrames)-1].Text = repl
		}
	}
	if cleanOutText == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" && reactEmoji == "" && out.StealMediaID == "" {
		r.mgr.Logger.Warn("dropped empty reply after output sanitization", "channel", r.ch, "trigger", trig.kind)
		commitEarlyOnly("empty_after_sanitize")
		return outcome
	}

	earlySent := waitEarly()
	bubblePolicy, cleanRuneLen := cfg.Policy, len([]rune(strings.TrimSpace(cleanOutText)))
	if (trig.soloMonologue || trig.kind == "proactive") && !advisoryMode {
		bubblePolicy.MaxReplyBubbles = 1
	} else if r.ch.IsGroup() && !advisoryMode && cfg.Policy.MaxMsgsPerMin > 0 {
		rem := r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin)
		if earlySent != nil {
			rem++
		}
		if rem <= 2 {
			bubblePolicy.MaxReplyBubbles = 1
		} else if rem <= 4 {
			bubblePolicy.MaxReplyBubbles = min(posOr(bubblePolicy.MaxReplyBubbles, 3), 2)
		}
	}
	var forwardLead string
	var forwardNodeTexts []string
	fwdMin := pick(len(out.DirectMedia) > 0 && cfg.Policy.Advisory.ForwardMinChars > 0, max(cfg.Policy.Advisory.ForwardMinChars+200, 900), cfg.Policy.Advisory.ForwardMinChars)
	if earlySent == nil && r.ch.IsGroup() && fwdMin > 0 && ((advisoryMode && cleanRuneLen >= fwdMin) ||
		(!advisoryMode && len(out.DirectMedia) == 0 && cleanRuneLen >= max(fwdMin+170, 550) && IsStructuredReply(cleanOutText))) {
		if lead, fnodes := BuildForwardGuideForDomain(cleanOutText, r.botDisplayName(cfg), r.selfID(), advisoryDomain, len(out.DirectMedia) > 0); len(fnodes) >= 2 {
			forwardLead = lead
			for _, fn := range fnodes {
				forwardNodeTexts = append(forwardNodeTexts, fn.Text)
			}
		}
	}

	replyTo, mentionUser := SmartReplyDecoration(trig, int(r.msgCount.Load()-trig.enqMsgCnt), cfg.Policy)
	pokeAfter := !trig.soloMonologue && !r.isMentionOnly() && cfg.Policy.Poke.Mode != "ignore" &&
		cfg.Policy.Poke.AfterReplyProb > 0 && isHumanID(trig.msg.SenderID) && cleanRuneLen > 0 &&
		(cfg.Policy.Poke.AfterReplyMaxChars <= 0 || cleanRuneLen <= cfg.Policy.Poke.AfterReplyMaxChars) && rand.Float64() < cfg.Policy.Poke.AfterReplyProb

	plan := model.TurnPlan{
		ChannelID: r.ch, Epoch: startEpoch, SegmentID: seg.ID, TriggerMsgID: trig.msg.PlatformMsgID, TriggerUserID: trig.msg.SenderID,
		TriggerKind: trig.kind, Advisory: advisoryMode, AdvisoryDomain: string(advisoryDomain), RawText: cleanOutText, Bubbles: buildBubblesWithEarly(cleanOutText, earlySent, out.EarlyBubbleSent, bubblePolicy, advisoryMode),
		ForwardLead: forwardLead, ForwardNodes: forwardNodeTexts, DirectMedia: out.DirectMedia,
		StickerIntent: out.StickerIntent, ReactEmoji: reactEmoji, StealMediaID: out.StealMediaID,
		ReplyToMsgID: replyTo, MentionUserID: mentionUser, PokeAfterReply: pokeAfter,
		ModelUsed: out.Stats.ModelUsed, Effort: turnIn.ReasoningEffort, FallbackUsed: out.Stats.FallbackUsed,
		ToolsUsed: out.Stats.ToolNames, LatencyMs: out.Stats.TotalLatencyMs,
	}
	if !r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseDelivering) || ctx.Err() != nil {
		commitEarlyOnly("phase_cas_or_canceled")
		return outcome
	}
	if r.deliverPlanWithSeq(ctx, seg, plan, out.NewFrames, out.TrimUpToIndex, batchMaxSeq, out.ContentFilterRecovered, out.Stats, trig, cfg, earlySent) {
		outcome.committed, outcome.uncommittedBatch, outcome.botPhrases = true, nil, plan.Bubbles
		if plan.ReactEmoji != "" && trig.msg.PlatformMsgID != "" {
			outcome.proactiveReactEmoji, outcome.proactiveReactTarget = plan.ReactEmoji, trig.msg.SenderName
			if trig.proactive {
				outcome.proactiveActed = true
			}
		}
	}
	return outcome
}

// --- Prompts, Proactive Gate & Segment Summarization ---

var directTriggerTags = map[string]string{
	"plus_one_break": "[触发: 复读打断] 多名群友刷屏复读，用 1 个无逗号极短单句(2~12字)自然打断即可，不带多余表情。",
	"plus_one_twist": "[触发: 复读歪楼] 多名群友刷屏复读同一句话，顺着原句格式魔改歪楼或半句反转（1个短单句2~14字，严禁人身攻击或附和骂人，说完即止）。",
	"poke":           "[触发: 被戳反击] 群友戳了你，随机发 1 个无逗号极短单句(1~8字)顺着当前话题轻怼/装死，或直接只发 1 张贴切 [[sticker: ...]] 不打字；别复读固定模板，不强制提旅行或炒股。",
	"poke_bystander": "[触发: 旁观互戳] 群友互戳非戳你，优先无声 [[react: 吃瓜]]，真有绝佳梗再补 1 个 2~8 字短句，否则 [[skip]]。",
	"recall_gossip":  "[触发: 撤回吃瓜] 群友秒撤消息，绝不复述敏感隐私原文；可含蓄点破2~3个非敏感关键词或装作没看见暗中观察调侃(1个2~10字短句)，否则 [[skip]]。",
	"flag_bust":      "[触发: 立Flag抓现行] 这位群友之前立的Flag刚刚当场破功（见上下文标注），用 1 句精准回旋镖(4~14字)一击封喉调侃，说完即止别说教。",
	"link":           "[触发: 链接点评] 系统已发链接预览，勿复读标题播放量，只补 1 个无逗号极短反应(2~10字)或 [[skip]]。",
	"bystander":      "[触发: 群友接茬] 你刚发完言对方紧接说话，顺着接茬就发 1 个无逗号短单句(1~10字)或纯表情包，另起话题或跟别人聊直接 [[skip]]。",
}

func presenceExtraDelay(isGroup, advisory bool, explicitDebounceSec float64, _, botInFlight bool) time.Duration {
	// Skip artificial pacing in private chats, advisory/tool questions, fast test configs,
	// and travel sleep hours (which overlap daytime group chat in distant timezones).
	if !isGroup || advisory || explicitDebounceSec < 0.4 {
		return 0
	}
	if botInFlight {
		return time.Duration(1200+rand.Intn(1200)) * time.Millisecond // 1.2..2.4s mild inflight Wi-Fi lag
	}
	return 0
}

// buildPresenceEphemeralHint intentionally returns empty to preserve cross-turn KV prefix stability
// and prevent repetitive sleep catchphrases; travel clock & transit status live once per segment in [Current Journey].
func buildPresenceEphemeralHint(_ triggerState, _ bool) string {
	return ""
}

// buildQuickRecallQuery uses the trigger text, augmenting very short follow-ups (<4 runes)
// with the latest context message or quote so pre-turn recall still has enough signal.
func buildQuickRecallQuery(trig triggerState, batch []model.Message) string {
	q := strings.TrimSpace(trig.msg.TextOnly())
	if len([]rune(q)) >= 4 {
		return q
	}
	// Check quoted reply text first, then the most recent non-bot context message in batch.
	for _, p := range trig.msg.Parts {
		if p.Kind == model.PartQuote && strings.TrimSpace(p.Text) != "" {
			combined := strings.TrimSpace(util.ClipSingleLine(p.Text, 80) + " " + q)
			if len([]rune(combined)) >= 4 {
				return combined
			}
		}
	}
	for i := len(batch) - 1; i >= 0; i-- {
		m := batch[i]
		if m.FromBot || m.SilentNotice || (trig.msg.PlatformMsgID != "" && m.PlatformMsgID == trig.msg.PlatformMsgID) {
			continue
		}
		if ctxTxt := strings.TrimSpace(m.TextOnly()); len([]rune(ctxTxt)) >= 4 {
			return strings.TrimSpace(util.ClipSingleLine(ctxTxt, 80) + " " + q)
		}
	}
	return q
}

const (
	advisoryVoiceDeep     = "保持你平时的群友口吻认真聊天，把工具/简报查到的干货嚼碎成自然口语段落（非多日完整行程尽量控制在300~550字、2~4段，挑最核心的数字与判断讲透，别把搜到的边角新闻全堆进去写长文；多日行程或清单才轻度分段，能出图就让图扛结构、文字聊取舍和槽点）；禁Markdown #/**，严禁用“核心判断/先说结论/催化端/风险端/两条避坑/Plan B/一是…二是…”等汇报小标题，波动价口语顺嘴带过勿贴“(待核验)”，说完即止别在末尾加客服式跟单反问。"
	advisoryVoiceLight    = "保持你平时的群友口吻，查准后用1~3段自然口语直说重点（约100~280字），顺嘴带一句最关键的坑或取舍即可，别展开成长篇报告或编号清单；禁Markdown #/**、汇报小标题、免责声明与客服反问。"
	advisoryVoiceFollowup = "顺着对方刚补的条件或质疑直接接着聊，按需补查工具后用自然口语回，别重新起头背大纲或重复上轮讲过的套话；禁Markdown #/**、汇报小标题、免责声明与客服反问。"
)

// buildTurnModeTag returns an immutable mode/trigger directive committed inside the user frame
// so Turn N and Turn N+1 share 100% byte-identical KV prefixes while keeping [msg 0] lean.
func buildTurnModeTag(trig triggerState, advisoryDomain AdvisoryDomain) string {
	return buildTurnModeTagWithRoute(trig, advisoryDomain, turnDecisionRoute{})
}

// BuildAdvisoryModeTag returns the production mode tag for an advisory domain (reused by eval harness).
func BuildAdvisoryModeTag(text string, hasLink bool, domain AdvisoryDomain, liveVerify bool) string {
	parts := []model.Part{{Kind: model.PartText, Text: text}}
	if hasLink {
		parts = append(parts, model.Part{Kind: model.PartLink})
	}
	route := turnDecisionRoute{}
	if liveVerify {
		route.needsLiveVerify = 1.0
	}
	return buildTurnModeTagWithRoute(triggerState{kind: "mention", msg: model.Message{Parts: parts}}, domain, route)
}

func buildTurnModeTagWithVerify(trig triggerState, advisoryDomain AdvisoryDomain, liveVerify bool) string {
	route := turnDecisionRoute{}
	if liveVerify {
		route.needsLiveVerify = 1.0
	}
	return buildTurnModeTagWithRoute(trig, advisoryDomain, route)
}

func buildTurnModeTagWithRoute(trig triggerState, advisoryDomain AdvisoryDomain, route turnDecisionRoute) string {
	advisoryMode := advisoryDomain != AdvisoryDomainNone
	liveVerify := route.needsLiveVerify >= 0.60
	hasLink := hasPartKind(trig.msg.Parts, model.PartLink, model.PartCard, model.PartForward)
	depth := AdvisoryDepthDeep
	if advisoryMode {
		depth = ClassifyAdvisoryDepth(trig.msg.TextOnly(), hasLink, advisoryDomain, trig.advisoryDomain, route.tier, route.tierProb, route.seriousness, route.ok)
	}
	var tag string
	switch {
	case trig.soloMonologue && !advisoryMode:
		tag = "[触发: 防刷屏极简] 刚和同一群友连聊多轮，务必1~6字冷处理收尾或单表情包(反复调戏/连戳直接 [[skip]])，绝不分多条。"
	case directTriggerTags[trig.kind] != "":
		tag = directTriggerTags[trig.kind]
	case trig.kind == "nickname" && !advisoryMode:
		tag = "[触发: 昵称提及] 叫你或调侃你就发 1 个无逗号短单句(1~10字)或纯表情包随口接，绝不背人设外观；第三人称顺带提及或嫌烦直接 [[skip]]。"
	case trig.kind == "proactive" && !advisoryMode:
		tag = "[触发: 主动插话] 未点名你，只发 1 个无逗号短单句(1~10字，跳过前提直接说反应，严禁先复述对方的话再补刀，严禁换行，不带[face:])，或优先直接纯发 1 张 [[sticker: 按当下场景即兴写神态动作]]（不打字）/ [[react: ...]]；多余直接 [[skip]]。"
	case advisoryDomain == AdvisoryDomainTravel:
		txt := trig.msg.TextOnly()
		switch DetectTravelSubIntent(txt, hasLink) {
		case TravelSubLoyalty:
			switch depth {
			case AdvisoryDepthFollowup:
				tag = "[模式: 酒旅积分续聊] 按需补查 kb_search(category='loyalty') / deepseek_search / quote；" + advisoryVoiceFollowup
			case AdvisoryDepthLight:
				tag = "[模式: 酒旅积分答疑] 查 kb_search(category='loyalty') 与 deepseek_search（未命中或查海外条款再回退 google_search，汇率查 quote），直说回血划不划算和最坑的条款；" + advisoryVoiceLight
			default:
				tag = "[模式: 常旅客/酒旅积分] 优先查 kb_search(category='loyalty') 与 deepseek_search（国内外通用，未命中或查海外专属条款再回退 google_search，勿重复双搜；汇率查 quote），讲清回血值跟现金价怎么比、条款暗坑在哪；" + advisoryVoiceDeep
			}
		case TravelSubRevise:
			tag = "[模式: 行程草稿改稿] 先用 trip(action='view') 看当前草稿(若无再 save)，增量用 trip(action='patch') 改对应天或清单，涉及地点换序先调 map_route(route/cluster) 核验耗时，改完可 trip(action='render') 出图或 export(markdown/ics)；" + advisoryVoiceFollowup
		case TravelSubAdaptLink:
			tag = "[模式: 攻略链接审计与重排] 用 read_source 抽出原攻略点位/餐厅/天数（留意年份与评论区避雷），调 map_route(route/cluster) 实测真实通勤耗时与折返度，揪出跨城折返或特种兵摆拍；对核心网红点反向搜索打假（优先 deepseek_search，未命中再回退 google_search）并补 weather；直截了当点破哪些坑点该砍、动线怎么改顺路和隐性代价，多日行程调 trip(action='save') 过硬校验后再 render 或 compute chart.itinerary/route_map；" + advisoryVoiceDeep
		case TravelSubItinerary:
			tag = "[模式: 旅游攻略] 缺预算/同行人/日期时顺口按常见情况直接排个可走方案（别盘问一串）；多日/跨城/多酒店横评优先委派 deep_research(mode='travel') 并复用其坐标表，否则并发查 kb_search+搜索(优先 deepseek_search 覆盖国内/日文Tabelog/英文攻略，未命中或查 Reddit 再回退 google_search，勿重复双搜；信 T1官方/T2社区实测及本群已核准实测，防 T3/T4软广，对网红点反向搜避雷/闭馆/排队)+weather(对齐日出日落，超10天传 month=1..12)+map_route(geocode/route/cluster 拿坐标与耗时，可传 anchor)+quote(汇率)；内容里自然点破1~2个高网红低性价比坑点、住宿片区利弊、吃饭片区兜底、末班车/行李与雨天备选；多日行程调 trip(save) 过硬校验(修正折返/闭馆日/季节禁忌/预算偏差后再 render 或 compute chart.itinerary/route_map 出图)；" + advisoryVoiceDeep
		default:
			switch depth {
			case AdvisoryDepthFollowup:
				tag = "[模式: 旅行续聊] 按需补查搜索(优先 deepseek_search，未命中再回退 google_search)、weather、map_route 或 quote；" + advisoryVoiceFollowup
			case AdvisoryDepthLight:
				tag = "[模式: 旅行答疑] 按需并发查 kb_search / 搜索(优先 deepseek_search，未命中再回退 google_search，顺手扫一眼踩坑/闭馆) / weather / map_route / quote；直给判断和最关键槽点，别硬套完整攻略框架；" + advisoryVoiceLight
			default:
				tag = "[模式: 旅游攻略] 按需并发查 kb_search+搜索(优先 deepseek_search 覆盖国内外，未命中或查 Reddit 再回退 google_search，勿重复双搜；信 T1官方/T2社区实测及本群已核准实测，防 T4软广农场，反向查踩坑/闭馆/排队)、weather(支持 month=1..12)、map_route(坐标/通勤/聚类)、quote(汇率)，复杂多源对比交 deep_research(mode='travel')；讲清怎么挑、利弊取舍和实在避坑；" + advisoryVoiceDeep
			}
		}
		if liveVerify || NeedsLiveTravelVerify(txt) {
			tag += "\n[核验要求: 涉及价格/营业/预约/签证/通票等强时效事实，先联网查证最新规则再说数字，查不准直说别编。]"
		}
	case advisoryDomain == AdvisoryDomainFinance:
		switch depth {
		case AdvisoryDepthFollowup:
			tag = "[模式: 行情续聊] 按需补查 quote / 搜索(优先 deepseek_search，未命中再回退 google_search)；数据说话绝不编数字，也绝不贴“不构成投资建议/不喊单”免责腔；" + advisoryVoiceFollowup
		case AdvisoryDepthLight:
			tag = "[模式: 行情答疑] 查 quote 与搜索(优先 deepseek_search，未命中再回退 google_search)核准数字；直给数据、口径和干脆判断，绝不编数字也绝不贴“不构成投资建议/不喊单”套话；" + advisoryVoiceLight
		default:
			tag = "[模式: 金融研判] 并发查 quote(多标的逗号批量、kline/fundamentals/news，对比可 chart_mode=kline/compare) 与搜索（中英文快讯与财报优先 deepseek_search，未命中再回退 google_search，勿重复双搜）；把盘面数字、逻辑、催化和隐患揉成自然聊盘口吻讲透，绝不编数字，也绝不贴“不构成投资建议/不喊单”等法务免责套话；" + advisoryVoiceDeep
		}
	case advisoryDomain == AdvisoryDomainTech:
		switch depth {
		case AdvisoryDepthFollowup:
			tag = "[模式: 排错续聊] 按需补查 deepseek_search / web_search(github) / read_source；直接给下一步定位或改动；" + advisoryVoiceFollowup
		case AdvisoryDepthLight:
			tag = "[模式: 技术答疑] 新版本/报错/文档先查 deepseek_search / web_search(github) / read_source（未命中再回退 google_search）；直说最可能的原因和最短改法；" + advisoryVoiceLight
		default:
			tag = "[模式: 技术排错] 新版本/报错/文档先查 deepseek_search、web_search(github) 或 read_source（未命中再回退 google_search），复杂架构可用 compute 绘图；先说最可疑的根因和最短验证法，再讲怎么修和容易踩的坑；" + advisoryVoiceDeep
		}
	case advisoryMode:
		switch depth {
		case AdvisoryDepthFollowup:
			tag = "[模式: 攻略续聊] 按需补查搜索或工具；" + advisoryVoiceFollowup
		case AdvisoryDepthLight:
			tag = "[模式: 熟人答疑] 时效信息先查证，直给看法和关键依据；" + advisoryVoiceLight
		default:
			tag = "[模式: 攻略咨询] 时效信息并发查证，多源深研优先 deep_research，参数横评可用 compute chart.table/card 出图；直说怎么选、不同情况的取舍和实在避坑；" + advisoryVoiceDeep
		}
	case trig.kind == "thread" && !hasPartKind(trig.msg.Parts, model.PartImage, model.PartVideo, model.PartAudio, model.PartCard, model.PartFile, model.PartForward, model.PartLink) && len([]rune(strings.TrimSpace(trig.msg.TextOnly()))) <= 6:
		tag = "[触发: 续聊短句] 对方回复极短，若已自然收尾可直接 [[skip]] 或单发 [[sticker: ...]]；续聊只发 1 个无逗号短单句(1~10字)。"
	case (trig.kind == "mention" || trig.kind == "reply" || trig.kind == "thread") && !advisoryMode:
		tag = "[模式: 日常闲聊] 像活人群友随口回：闲聊/吐槽优先 1 个无逗号短单句(2~12字)或纯表情包，别硬凑“前半句复述，后半句抖包袱”；若是轻量知识/比较问题，用熟人口吻 1~3 句直白说清即可，绝不写编号长文或“A确实香…但话说回来B才是神”端水腔。"
	}
	if trig.userVenting && !advisoryMode {
		tag = strings.TrimPrefix(tag+"\n[氛围提示: 对方情绪偏烦躁/低落，若接话请真诚松弛安抚一两句，严禁阴阳吐槽、调侃痛点或挂[face:doge]/[face:斜眼笑]]", "\n")
	}
	if trig.afterPeerBot && !advisoryMode && trig.kind != "cron" && trig.kind != "travel" && trig.kind != "trading" {
		tag = strings.TrimPrefix(tag+"\n[氛围提示: 上一条刚是群里其他Bot的回复，可顺嘴轻巧调侃一句同行反差，绝不直接@或唤醒对方]", "\n")
	}
	if trig.botInFlight && !advisoryMode && trig.kind != "cron" && trig.kind != "travel" && trig.kind != "trading" {
		tag = strings.TrimPrefix(tag+"\n[瞬时状态: 航班途中信号不太稳，回话简短随口]", "\n")
	}
	if slices.ContainsFunc(trig.extraTriggers, func(em model.Message) bool { return em.SenderID != trig.msg.SenderID }) {
		return strings.TrimPrefix(tag+"\n[触发: 多人同时找你] 多位群友同时找你，顺手分别简短回应别漏前一位。", "\n")
	}
	return tag
}

func (r *Room) isStale(trig triggerState, cfg *config.Config) bool {
	if !trig.proactive {
		return false
	}
	hour := time.Now().In(cfg.Location()).Hour()
	drop, err := r.mgr.Policy.EvalDropStale(r.ch, policy.PolicyEnv{
		IsGroup: r.ch.IsGroup(), IsNight: isNightHour(hour), Hour: hour,
		Proactive: true, NewMsgs: int(r.msgCount.Load() - trig.enqMsgCnt), WaitSec: time.Since(trig.enqueuedAt).Seconds(),
	})
	return err == nil && drop
}

func buildProactiveGatePrompt(botName, trigKind string, reactAllowed bool, recentReacts []string) string {
	isLink, isBystander := trigKind == "link", trigKind == "bystander"
	isRecallGossip, isPokeBystander := trigKind == "recall_gossip", trigKind == "poke_bystander"
	intro, ignoreRule, replyRule := "正在潜水看群聊，判断对最新消息怎么反应（宁缺毋滥，不要刷屏抢话）：",
		"普通灌水、常规闲聊、技术排错、行情播报、别人正在明确互聊或没啥好玩点时，保持潜水。",
		"当有明显的接梗/吐槽/反击点、聊到你熟悉的梗或旅居城市，或大家聊得很热且你顺口接一句 2~10 字短评很自然时选择（不要打断别人明显在 @ 别人的对话）。"
	reactRule := "当消息有趣、好笑、吃瓜反转、晒图/美食/猫图或挺有共鸣，不必打字但悄悄贴一个贴切的 QQ 表情很有群友窥屏感时选择（普通平淡发言或纯技术排错仍选 ignore，避免乱贴 357 裂开）。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n271(吃瓜), 179(doge/狗头), 76(赞), 66(爱心), 319(比心), 357(裂开，仅明显翻车/惨案时用), 182(笑哭，仅真正爆笑时用)"
	if isBystander {
		intro = "你刚才在群里发了言，现在另一位群友紧接着发了最新这条消息，判断对方是不是在接你的话茬："
		ignoreRule = "如果对方是在另起话题、跟其他人聊天，或只是普通路过发言，保持潜水。"
		replyRule = "如果对方明显是在顺着你刚才那句话接茬、调侃你或跟你互动，选 reply 顺口接一句。"
		reactRule = "如果对方顺嘴调侃了一句但没必要再打字延续，选 react 悄悄贴一个 QQ 表情回应。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n179(doge/狗头), 271(吃瓜), 76(赞), 182(笑哭), 357(裂开), 319(比心)"
	} else if isLink {
		intro = "正在看群聊。群友刚发了一条链接，系统已将纯文本解析发到群里，判断你本人要不要顺手再接一句（默认保持潜水 ignore）："
		ignoreRule = "默认首选！解析文本本身已经够清楚了，没必要额外多嘴，保持潜水。"
		replyRule = "仅当这个内容真的很有梗/反转/引起你强烈吐槽欲时，按你的性格顺口接一句短评（不要为了回复而回复）。"
		reactRule = "内容有趣或吃瓜点明显但不必打字时，贴一个贴合语境的 QQ 表情表态（避免机械重复 182）。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n76(赞), 66(爱心), 182(笑哭), 179(doge/狗头), 271(吃瓜), 357(裂开，仅明显翻车/惨案时用), 181(戳一戳), 319(比心)"
	} else if isRecallGossip {
		intro = "有群友刚刚撤回了一条消息（见记录里撤回内容），判断要不要含蓄吃瓜调侃一句："
		ignoreRule = "如果撤回内容涉及敏感隐私（密码/手机号/证件/真实纠纷）或群友气氛烦躁，保持潜水。"
		replyRule = "如果是搞笑口误/立flag/日常吃瓜且无隐私风险，选 reply 用 1~12 字含蓄俏皮调侃一句。"
		reactRule = "如果想悄悄表示看见了但不打字，选 react 贴 271(吃瓜) 或 179(doge)。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n271(吃瓜), 179(doge/狗头), 182(笑哭)"
	} else if isPokeBystander {
		intro = "群里有两位群友刚刚互戳玩闹，判断要不要吃瓜反应："
		ignoreRule = "如果群里正在聊正经事或气氛不合适，保持潜水。"
		replyRule = "如果气氛很嗨适合顺嘴吃瓜调侃一句 2~10 字，选 reply。"
		reactRule = "首选轻巧吃瓜！悄悄贴 271(吃瓜) 或 179(doge) 围观。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n271(吃瓜), 179(doge/狗头), 182(笑哭)"
	}
	base := fmt.Sprintf("你是群友“%s”，%s\n- \"ignore\"：%s\n- \"reply\"：%s\n", botName, intro, ignoreRule, replyRule)
	if !reactAllowed {
		return base + "\n只输出严格 JSON：{\"action\":\"reply\"|\"ignore\",\"emoji_id\":\"\"}"
	}
	recentNote := pick(!isLink && len(recentReacts) > 0, "\n近期本群刚贴过的表情ID（绝不要重复使用最近用过的ID，尤其禁止连续刷 182）："+strings.Join(recentReacts, ", "), "")
	return base + "- \"react\"：" + reactRule + recentNote + "\n\n只输出严格 JSON：{\"action\":\"reply\"|\"react\"|\"ignore\",\"emoji_id\":\"数字ID或空字符串\"}"
}

func (r *Room) runProactiveGate(ctx context.Context, trig triggerState, cfg *config.Config) string {
	dec, _, _ := r.runProactiveGateWithSignals(ctx, trig, cfg)
	return dec
}

func (r *Room) runProactiveGateWithAnnoyed(ctx context.Context, trig triggerState, cfg *config.Config) (string, bool) {
	dec, annoyed, _ := r.runProactiveGateWithSignals(ctx, trig, cfg)
	return dec, annoyed
}

func (r *Room) runProactiveGateWithSignals(ctx context.Context, trig triggerState, cfg *config.Config) (string, bool, bool) {
	recent, _ := r.mgr.Store.RecentMessages(ctx, r.ch, 20)
	budget, botName := posOr(cfg.Policy.GateTokenBudget, 4096), r.botDisplayName(cfg)
	var lines []string
	usedTok := 0
	for i := len(recent) - 1; i >= 0; i-- {
		m := recent[i]
		sender, txt := m.SenderName, m.PlainText()
		if m.FromBot {
			sender = "你(" + botName + ")"
		} else if r.mgr.Policy != nil && r.mgr.Policy.IsIgnoredBot(m.SenderID) {
			sender, txt = "[其他Bot] "+m.SenderName, util.ClipSingleLine(txt, 80)
		}
		line := sender + ": " + txt
		tok := frame.EstimateTextTokens(line)
		if usedTok+tok > budget && len(lines) > 0 {
			break
		}
		lines, usedTok = append(lines, line), usedTok+tok
	}
	slices.Reverse(lines)
	if len(lines) == 0 {
		lines = []string{trig.msg.SenderName + ": " + trig.msg.PlainText()}
	}
	transcript := strings.Join(lines, "\n")
	if dec, annoyed, venting, ok := r.runProactiveGateDecision(ctx, trig, cfg, transcript); ok {
		return dec, annoyed, venting
	}
	res, err := infer.ChatJSON[struct {
		Action  string `json:"action"`
		EmojiID string `json:"emoji_id"`
	}](ctx, r.mgr.Hub, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: buildProactiveGatePrompt(botName, trig.kind, trig.reactAllowed, trig.recentReactEmojis)},
			{Role: "user", Content: transcript},
		},
		MaxTokens: 128, ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err == nil {
		switch strings.ToLower(strings.TrimSpace(res.Action)) {
		case "reply":
			return "reply", false, false
		case "react":
			if eid := normalizeQQEmojiID(res.EmojiID); eid != "" {
				return "react:" + eid, false, false
			}
		}
	}
	return "ignore", false, false
}

func uniqueSenders(msgs []model.Message) []string {
	var out []string
	for _, m := range msgs {
		if !m.FromBot && isHumanID(m.SenderID) && m.SenderRole != "ignored_bot" && !slices.Contains(out, m.SenderID) {
			out = append(out, m.SenderID)
		}
	}
	return out
}

func prioritizedMembers(trigMsgs []model.Message, referencedIDs []string, batch []model.Message) []string {
	var out []string
	add := func(id string) {
		if isHumanID(id) && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	// 1. Trigger sender(s) first (newest trigger first).
	for i := len(trigMsgs) - 1; i >= 0; i-- {
		m := trigMsgs[i]
		if !m.FromBot && m.SenderRole != "ignored_bot" {
			add(m.SenderID)
		}
	}
	// 2. Mentioned / replied-to human targets.
	for _, id := range referencedIDs {
		add(id)
	}
	// 3. Remaining batch speakers in reverse chronological order (most recent first).
	for i := len(batch) - 1; i >= 0; i-- {
		m := batch[i]
		if !m.FromBot && m.SenderRole != "ignored_bot" {
			add(m.SenderID)
		}
	}
	return out
}

func (r *Room) referencedHumanIDs(ctx context.Context, msgs []model.Message, limit int) []string {
	selfID := r.selfID()
	var out []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" || id == selfID || !isHumanID(id) || (r.mgr.Policy != nil && r.mgr.Policy.IsIgnoredBot(id)) || slices.Contains(out, id) {
			return
		}
		out = append(out, id)
	}
	for i := len(msgs) - 1; i >= 0 && len(out) < limit; i-- {
		m := msgs[i]
		for _, p := range m.Parts {
			if p.Kind == model.PartMention && p.TargetID != "" {
				add(p.TargetID)
				if len(out) >= limit {
					return out
				}
			}
		}
		if m.ReplyToMsgID != "" && !m.RepliedToBot && r.mgr.Store != nil {
			if ref, err := r.mgr.Store.GetMessageByPlatformID(ctx, r.ch, m.ReplyToMsgID); err == nil && ref != nil && !ref.FromBot {
				add(ref.SenderID)
			}
		}
	}
	return out
}

func extractSnapshotMemberIDs(pinnedSnapshot string) []string {
	idx := strings.Index(pinnedSnapshot, "[Active Members]")
	if idx < 0 {
		return nil
	}
	sec := pinnedSnapshot[idx:]
	if end := strings.Index(sec, "\n\n["); end > 0 {
		sec = sec[:end]
	}
	var out []string
	for _, line := range strings.Split(sec, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "- ") {
			continue
		}
		head, _, ok := strings.Cut(strings.TrimPrefix(line, "- "), ":")
		if !ok {
			continue
		}
		head = strings.TrimSpace(head)
		id := head
		if l, r := strings.LastIndex(head, "("), strings.LastIndex(head, ")"); l >= 0 && r > l {
			id = strings.TrimSpace(head[l+1 : r])
		}
		if id != "" && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

func summarizeNonTextParts(parts []model.Part) string {
	var items []string
	for _, p := range parts {
		s := nonTextKindLabels[p.Kind]
		if p.Kind == model.PartImage {
			s = cmp.Or(strings.TrimSpace(p.Text), pick(p.MediaID != "", "[图片 media_id="+p.MediaID+"]", "[图片]"))
		} else if p.Kind == model.PartVideo {
			s = cmp.Or(strings.TrimSpace(p.Transcript), pick(p.MediaID != "", "[视频 media_id="+p.MediaID+"]", "[视频]"))
		} else if p.Kind == model.PartFile {
			s = pick(p.Title != "", "[文件: "+p.Title+"]", "[文件]")
		}
		if s != "" {
			if items = append(items, s); len(items) >= 2 {
				break
			}
		}
	}
	return strings.Join(items, " ")
}

var (
	nonTextKindLabels = map[model.PartKind]string{model.PartForward: "[合并转发]", model.PartAudio: "[语音]", model.PartVideo: "[视频]"}
	explicitSkipOKKWs = strings.Fields("晚安 睡吧 睡了 早点睡 拜拜 好的 嗯嗯 哈哈 哈哈哈 好吧 行吧 算了 凉拌 知道了 懂了 ok 嗯 哦")
)

func allowGracefulSkipOnExplicit(msg model.Message) bool {
	plain := strings.TrimSpace(msg.PlainText())
	if strings.Contains(plain, "邀请你加入群聊") {
		return true
	}
	txt := strings.TrimSpace(msg.TextOnly())
	if txt == "" || strings.ContainsAny(txt, "?？") || len([]rune(txt)) > 14 {
		return false
	}
	if !hasPartKind(msg.Parts, model.PartImage, model.PartVideo, model.PartAudio, model.PartCard, model.PartFile, model.PartForward, model.PartLink) &&
		strings.IndexFunc(txt, func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }) == -1 {
		return true
	}
	clean := strings.ToLower(strings.TrimRight(txt, "。！!~～，, "))
	return slices.Contains(explicitSkipOKKWs, clean) ||
		strings.HasPrefix(clean, "睡吧睡吧") || strings.HasPrefix(clean, "晚安")
}
