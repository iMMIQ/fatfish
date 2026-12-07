package room

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"log/slog"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/travel"
	"github.com/iMMIQ/fatfish/internal/util"
)

// Dependencies bundles collaborating services injected into a room Manager.
type Dependencies struct {
	Config    *config.Manager
	Store     *store.Store
	Policy    *policy.Engine
	Hub       *infer.Hub
	Frames    *frame.Builder
	Runner    *agent.Runner
	Memory    *memory.Service
	Stickers  *sticker.Engine
	Travel    *travel.Service
	Registry  *tool.Registry
	Parser    *parser.Service
	Transport transport.Transport
	Logger    *slog.Logger
}

// Manager owns all Per-Channel Room Actors and routes events non-blockingly.
type Manager struct {
	Dependencies
	frames         *frame.Builder // kept for intra-package test compatibility
	httpBox        *netutil.ClientBox
	mu             sync.RWMutex
	rooms          map[model.ChannelID]*Room
	draining       atomic.Bool
	wg             sync.WaitGroup
	percSem        chan struct{} // Bounded async perception concurrency (SPEC §5.1)
	videoSem       chan struct{} // Strict 1-at-a-time video/gallery download concurrency to protect 512MiB RAM
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
}

func NewManager(deps Dependencies) *Manager {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	var allowHosts []string
	if deps.Config != nil && deps.Config.Get() != nil {
		cfg := deps.Config.Get()
		allowHosts = cfg.Tools.SSRFAllowHosts
		if deps.Parser == nil {
			opts := parserOptionsFromConfig(cfg)
			opts.Logger = deps.Logger
			deps.Parser = parser.NewService(opts)
		}
	}
	sdCtx, sdCancel := context.WithCancel(context.Background())
	return &Manager{
		Dependencies:   deps,
		frames:         deps.Frames,
		httpBox:        netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 10 * time.Second, AllowHosts: allowHosts}),
		rooms:          make(map[model.ChannelID]*Room),
		percSem:        make(chan struct{}, 16),
		videoSem:       make(chan struct{}, 1),
		shutdownCtx:    sdCtx,
		shutdownCancel: sdCancel,
	}
}

// UpdateHTTPClient hot-reloads the SSRF-safe HTTP client when ssrf_allow_hosts changes.
func (m *Manager) UpdateHTTPClient(allowHosts []string) { m.httpBox.UpdateAllowHosts(allowHosts) }

func parserOptionsFromConfig(cfg *config.Config) parser.Options {
	if cfg == nil {
		return parser.Options{}
	}
	lp := cfg.LinkParser
	return parser.Options{
		AllowHosts: cfg.Tools.SSRFAllowHosts, Timeout: time.Duration(lp.TimeoutSec) * time.Second,
		CacheTTL: time.Duration(lp.CacheTTLSec) * time.Second, TwitterAPIBase: lp.TwitterAPIBase,
		ProxyURL: lp.ProxyURL, GitHubToken: lp.GitHubToken, BilibiliCookie: lp.BilibiliCookie,
		PlatformCookies: lp.PlatformCookies, DisabledPlatforms: lp.DisabledPlatforms, IgnoreDomains: lp.IgnoreDomains,
	}
}

func (m *Manager) enqueue(ch model.ChannelID, ev model.InboundEvent, checkPolicy bool, dropLabel string) {
	if m.draining.Load() || (checkPolicy && m.Policy != nil && !m.Policy.ChannelAllowed(ch)) {
		return
	}
	select {
	case m.getOrCreate(ch).mailbox <- ev:
	default:
		m.Logger.Warn("room mailbox full, dropping "+dropLabel, "channel", ch)
	}
}

// Dispatch routes an inbound message into the target channel's mailbox without blocking the WS reader.
func (m *Manager) Dispatch(msg *model.Message) {
	if msg != nil {
		m.enqueue(msg.ChannelID, model.InboundEvent{Message: msg}, true, "event")
	}
}

// DispatchSystem routes a scheduled or administrative system trigger into the target Room Actor.
func (m *Manager) DispatchSystem(ev model.SystemTriggerEvent) {
	m.enqueue(ev.ChannelID, model.InboundEvent{System: &ev}, true, "system trigger")
}

// DispatchCommand sends an administrative command (e.g. reset, status, tr) into the target Room Actor.
func (m *Manager) DispatchCommand(cmd model.AdminCommand) {
	m.enqueue(cmd.ChannelID, model.InboundEvent{Command: &cmd}, false, "admin command")
}

// ActiveChannels returns currently live Room channel IDs for console diagnostics.
func (m *Manager) ActiveChannels() []model.ChannelID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Collect(maps.Keys(m.rooms))
}

// PrecloseIdleSegments proactively closes & summarizes open segments that have exceeded segment_idle_minutes.
func (m *Manager) PrecloseIdleSegments(ctx context.Context, now time.Time) int {
	return len(m.PrecloseIdleSegmentsDetailed(ctx, now))
}

// PrecloseIdleSegmentsDetailed closes idle open segments and returns the closed channel IDs.
func (m *Manager) PrecloseIdleSegmentsDetailed(ctx context.Context, now time.Time) []model.ChannelID {
	if m.Store == nil || m.Config == nil || m.draining.Load() {
		return nil
	}
	idleMins := cmp.Or(max(m.Config.Get().Frame.SegmentIdleMinutes, 0), 30)
	segs, err := m.Store.ListIdleOpenSegments(ctx, now.Add(-time.Duration(idleMins)*time.Minute), 10)
	if err != nil || len(segs) == 0 {
		return nil
	}
	var closedChs []model.ChannelID
	for _, seg := range segs {
		if ctx.Err() != nil || m.draining.Load() {
			break
		}
		m.mu.RLock()
		r := m.rooms[seg.ChannelID]
		m.mu.RUnlock()
		if r != nil && r.turnBusy.Load() {
			continue
		}
		if fcnt, ferr := m.Store.CountSegmentFrames(ctx, seg.ID); ferr == nil && fcnt == 0 {
			if deleted, _ := m.Store.DeleteEmptySegment(ctx, seg.ChannelID, seg.ID); !deleted {
				_ = m.Store.CloseSegment(ctx, seg.ID, "")
			}
			continue
		}
		sumCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		summary := m.generateSegmentSummary(sumCtx, seg)
		cancel()
		if err := m.Store.CloseSegment(ctx, seg.ID, summary); err != nil {
			continue
		}
		seg.SummaryText = summary
		closedChs = append(closedChs, seg.ChannelID)
		m.wg.Go(func() { m.summarizeClosedSegment(seg) })
	}
	return closedChs
}

// Drain stops accepting new events and waits up to timeout for in-flight turns and workers to finish.
func (m *Manager) Drain(timeout time.Duration) {
	m.draining.Store(true)
	m.mu.RLock()
	rooms := slices.Collect(maps.Values(m.rooms))
	m.mu.RUnlock()
	for _, r := range rooms {
		r.stop()
	}
	timedOut := !util.WaitGroupTimeout(&m.wg, timeout)
	m.shutdownCancel()
	if timedOut {
		m.Logger.Warn("room drain timed out, cancelling remaining workers", "timeout", timeout)
		util.WaitGroupTimeout(&m.wg, 500*time.Millisecond)
	}
}

func (m *Manager) getOrCreate(ch model.ChannelID) *Room {
	m.mu.RLock()
	r, ok := m.rooms[ch]
	m.mu.RUnlock()
	if ok {
		return r
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok = m.rooms[ch]; ok {
		return r
	}
	r = newRoom(m, ch)
	m.rooms[ch] = r
	m.wg.Go(r.run)
	return r
}

// --- Shared Concurrency, TTL & Window Primitives ---

type ttlSet map[string]time.Time

func (t *ttlSet) set(key string, now time.Time, maxSize int, pruneTTL time.Duration) {
	if key == "" {
		return
	}
	if *t == nil {
		*t = make(ttlSet)
	}
	(*t)[key] = now
	if maxSize > 0 && len(*t) > maxSize {
		t.prune(now, pruneTTL)
	}
}

func (t ttlSet) prune(now time.Time, ttl time.Duration) {
	cutoff := now.Add(-ttl)
	maps.DeleteFunc(t, func(_ string, ts time.Time) bool { return ts.Before(cutoff) })
}

func (t ttlSet) has(key string, now time.Time, ttl time.Duration) bool {
	ts, ok := t[key]
	if !ok {
		return false
	}
	if now.Sub(ts) > ttl {
		delete(t, key)
		return false
	}
	return true
}

func pruneWindow[T any](items []T, cutoff time.Time, at func(T) time.Time) []T {
	return slices.DeleteFunc(items, func(it T) bool { return at(it).Before(cutoff) })
}

func appendCapped[T any](s []T, maxLen int, vals ...T) []T {
	if s = append(s, vals...); len(s) > maxLen {
		return s[len(s)-maxLen:]
	}
	return s
}

func sleepOrCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func secDur(sec float64) time.Duration                    { return time.Duration(sec * float64(time.Second)) }
func intSec(sec int) time.Duration                        { return time.Duration(sec) * time.Second }
func sinceRecent(ts, now time.Time, d time.Duration) bool { return !ts.IsZero() && now.Sub(ts) < d }
func isHumanID(id string) bool                            { return id != "" && id != "system" }

func sendOrStop[T any](ch chan<- T, v T, stopCh, done <-chan struct{}) {
	select {
	case ch <- v:
	case <-stopCh:
	case <-done:
	}
}

// --- Room Actor State ---

const (
	maxPendingMsgs            = 60
	turnPhaseGenerating int32 = 0
	turnPhaseCancelling int32 = 1
	turnPhaseDelivering int32 = 2
)

// Room is a single-goroutine Per-Channel Actor serializing state, perception waits, policy checks,
// debouncing, thread tracking, +1 repeater, and epoch-guarded delivery.
type Room struct {
	mgr         *Manager
	ch          model.ChannelID
	mailbox     chan model.InboundEvent
	percPatchCh chan perceptionPatch
	linkDoneCh  chan linkPreviewOutcome
	turnDoneCh  chan turnOutcome
	stopCh      chan struct{}
	stopOne     sync.Once

	epoch, muteUntilNano, lastRiskAtNano atomic.Int64
	consecRiskHits                       atomic.Int32
	msgCount                             atomic.Uint64

	lastProactive, lastProactiveReact, lastLinkProactive time.Time
	lastPlusOne, lastPokeReply, lastReversePoke          time.Time
	lastRecallGossip, pokeWindowAt                       time.Time
	pokeStreak                                           int

	outMu   sync.Mutex
	outSent []time.Time // rolling 60s outbound message timestamps

	recentLinks, botCommandPhrases, lastReactByUser, recentBotPhrases ttlSet
	recentReactEmojis, recentTailEmojis                               []string
	seenInSegment                                                     map[string]bool
	memberCache                                                       map[string]memberCacheItem
	inflightPerc                                                      map[int64]*inflightPerception
	percLocalSeq, lastSegID                                           int64
	pendingMsgs                                                       []model.Message
	pendingTrigger                                                    *triggerState
	debounceArmed                                                     bool
	debounceAt                                                        time.Time

	// Managed single turn worker state (owned strictly by Room.run(); turnBusy mirrors turnActive)
	turnActive                         bool
	turnBusy                           atomic.Bool
	turnPhase                          atomic.Int32
	turnCancel                         context.CancelFunc
	turnTriggerKind, turnTriggerSender string
	turnEnqueuedAt                     time.Time
	turnSuperseded                     int

	// Thread continuation & annoyance cooloff state
	threadUserID                          string
	threadTurns                           int
	threadLastAt                          time.Time
	threadAdvisory                        bool
	threadAdvisoryDomain                  AdvisoryDomain
	proactiveBackoffUntil, lastBotReplyAt time.Time

	// +1 repeater & rolling sender/turn windows
	plusOnePhrase, lastHumanShortPhrase string
	plusOneUsers                        map[string]struct{}
	lastHumanShortAt                    time.Time
	recentSenders                       []senderStamp
	recentBotTurns                      []botTurnStamp
}

type botTurnStamp struct {
	userID   string
	at       time.Time
	advisory bool
}

type memberCacheItem struct {
	displayName, role string
	updatedAt         time.Time
}

type inflightPerception struct {
	key, seq, epoch                      int64
	msg                                  model.Message
	deadline                             time.Time
	blockingTurn, linkProactiveCandidate bool
	msgCntAtIngress                      uint64
}

type perceptionPatch struct {
	key, seq, epoch int64
	parts           []model.Part
	changed         bool
	parsedLinks     []parsedLinkItem
}

type linkPreviewOutcome struct {
	epoch             int64
	trigMsg           model.Message
	botMsg            *model.Message
	triggerCommentary bool
}

type turnOutcome struct {
	epoch                                                       int64
	trig                                                        triggerState
	committed, proactiveActed, skippedThread, advisory          bool
	proactiveReactEmoji, proactiveReactTarget, proactiveReactID string
	advisoryDomain                                              AdvisoryDomain
	uncommittedBatch                                            []model.Message
	segID                                                       int64
	seenMembers, botPhrases                                     []string
	tailEmoji                                                   string
}

type senderStamp struct {
	userID string
	at     time.Time
}

type parsedLinkItem struct {
	previewText string
	coverBytes  []byte
	result      *parser.Result
}

type plusOneAction int

const (
	plusOneNone plusOneAction = iota
	plusOneEcho
	plusOneBreak
)

type triggerState struct {
	msg                                    model.Message
	extraTriggers                          []model.Message
	kind                                   string
	proactive, reactAllowed, soloMonologue bool
	inAdvisoryThread                       bool
	recentReactEmojis                      []string
	advisoryDomain                         AdvisoryDomain
	enqueuedAt                             time.Time
	enqMsgCnt                              uint64
}

func newRoom(mgr *Manager, ch model.ChannelID) *Room {
	r := &Room{
		mgr: mgr, ch: ch,
		mailbox: make(chan model.InboundEvent, 256), percPatchCh: make(chan perceptionPatch, 64),
		linkDoneCh: make(chan linkPreviewOutcome, 16), turnDoneCh: make(chan turnOutcome, 1), stopCh: make(chan struct{}),
		seenInSegment: make(map[string]bool), memberCache: make(map[string]memberCacheItem),
		inflightPerc: make(map[int64]*inflightPerception), plusOneUsers: make(map[string]struct{}),
	}
	r.epoch.Store(1)
	return r
}

func (r *Room) pushPending(msgs ...model.Message) {
	r.pendingMsgs = appendCapped(r.pendingMsgs, maxPendingMsgs, msgs...)
}

func (r *Room) pushSystemNote(text string, now time.Time) {
	r.pushPending(model.Message{
		ChannelID: r.ch, SenderID: "system", SenderName: "系统", SilentNotice: true,
		Parts: []model.Part{{Kind: model.PartText, Text: text}}, CreatedAt: now,
	})
}

func (r *Room) resetThread() {
	r.threadUserID, r.threadTurns, r.threadAdvisory, r.threadAdvisoryDomain = "", 0, false, AdvisoryDomainNone
}

func (r *Room) isMentionOnly() bool { return r.mgr.Policy != nil && r.mgr.Policy.IsMentionOnly(r.ch) }

func (r *Room) closeActiveSegment(ctx context.Context, segID int64) {
	if r.mgr.Store != nil {
		_ = r.mgr.Store.CloseSegment(ctx, segID, "")
		_ = r.mgr.Store.SetChannelActiveSegment(ctx, r.ch, 0)
	}
}

// --- Outbound Rate Limit, Risk/Mute Backoff & Unified Senders ---

func (r *Room) stillValid(expEpoch int64) bool { return r.epoch.Load() == expEpoch && !r.isMuted(time.Now()) }
func (r *Room) isMuted(now time.Time) bool     { u := r.muteUntilNano.Load(); return u > 0 && now.UnixNano() < u }

func (r *Room) pruneOutboundLocked(now time.Time) {
	r.outSent = pruneWindow(r.outSent, now.Add(-60*time.Second), func(t time.Time) time.Time { return t })
}

func (r *Room) recentOutboundCount(now time.Time) int {
	r.outMu.Lock()
	r.pruneOutboundLocked(now)
	n := len(r.outSent)
	r.outMu.Unlock()
	return n
}

func (r *Room) recordOutbound(now time.Time) {
	r.outMu.Lock()
	r.pruneOutboundLocked(now)
	r.outSent = append(r.outSent, now)
	r.outMu.Unlock()
}

func (r *Room) outboundRemaining(now time.Time, maxPerMin int) int {
	if !r.ch.IsGroup() || maxPerMin <= 0 {
		return 999
	}
	return max(maxPerMin-r.recentOutboundCount(now), 0)
}

func (r *Room) waitForOutboundSlot(ctx context.Context, maxPerMin int, maxWait time.Duration) bool {
	if !r.ch.IsGroup() || maxPerMin <= 0 {
		return true
	}
	for {
		now := time.Now()
		r.outMu.Lock()
		r.pruneOutboundLocked(now)
		if len(r.outSent) < maxPerMin {
			r.outMu.Unlock()
			return true
		}
		wait := r.outSent[0].Add(61 * time.Second).Sub(now)
		r.outMu.Unlock()
		if wait > 0 && (wait > maxWait || !sleepOrCtx(ctx, wait)) {
			return false
		}
	}
}

func (r *Room) ensureSlot(ctx context.Context, cfg *config.Config) bool {
	return r.waitForOutboundSlot(ctx, cfg.Policy.MaxMsgsPerMin, 15*time.Second)
}

func (r *Room) engageMute(ctx context.Context, cfg *config.Config) { r.engageMuteWithErr(ctx, cfg, nil) }

func (r *Room) engageMuteWithErr(ctx context.Context, cfg *config.Config, cause error) {
	now := time.Now()
	if prev := r.lastRiskAtNano.Load(); prev > 0 && now.Sub(time.Unix(0, prev)) > 15*time.Minute {
		r.consecRiskHits.Store(0)
	}
	r.lastRiskAtNano.Store(now.UnixNano())
	hits := r.consecRiskHits.Add(1)

	fullSec := cmp.Or(max(cfg.Policy.MuteBackoffSec, 0), 1800)
	rlSec := cmp.Or(max(cfg.Policy.RateLimitBackoffSec, 0), 75)
	maxPerMin := cmp.Or(max(cfg.Policy.MaxMsgsPerMin, 0), 8)
	recentOut := r.recentOutboundCount(now)
	sec, reason := fullSec, "risk_mute"

	if r.ch.IsGroup() && recentOut >= max(maxPerMin-3, 5) {
		reason = "rate_limit"
		switch hits {
		case 1:
			sec = rlSec
		case 2:
			sec = min(max(300, rlSec), fullSec)
		}
	} else if r.ch.IsGroup() && hits == 1 && isTransientSendRiskErr(cause) {
		reason, sec = "risk_probe", min(max(120, rlSec), fullSec)
	}

	until := now.Add(intSec(sec))
	r.muteUntilNano.Store(until.UnixNano())
	_ = r.mgr.Store.SetChannelMuteUntil(ctx, r.ch, until)
	var causeMsg string
	if cause != nil {
		causeMsg = cause.Error()
	}
	r.mgr.Logger.Warn("risk/mute detected, engaging backoff",
		"channel", r.ch, "reason", reason, "recent_outbound_60s", recentOut,
		"consec_hits", hits, "backoff_sec", sec, "until", until, "err", causeMsg,
	)
}

func isTransientSendRiskErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "sendMsg") && strings.Contains(msg, "120") &&
		!strings.Contains(msg, "禁言") && !util.ContainsAny(strings.ToLower(msg), "shut_up", "shutup")
}

func (r *Room) sendOutbound(ctx context.Context, cfg *config.Config, timeout time.Duration, fn func(context.Context) (string, error)) (string, error) {
	sctx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		sctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	pid, err := fn(sctx)
	if errors.Is(err, transport.ErrRiskMuted) {
		r.engageMuteWithErr(ctx, cfg, err)
		return "", err
	}
	if err == nil {
		r.recordOutbound(time.Now())
	}
	return pid, err
}

func (r *Room) sendText(ctx context.Context, cfg *config.Config, timeout time.Duration, text string, opts transport.SendOptions) (string, error) {
	return r.sendOutbound(ctx, cfg, timeout, func(sctx context.Context) (string, error) {
		return r.mgr.Transport.SendText(sctx, r.ch, text, opts)
	})
}

func (r *Room) sendImage(ctx context.Context, cfg *config.Config, timeout time.Duration, data []byte, mime string, opts transport.SendOptions) (string, error) {
	return r.sendOutbound(ctx, cfg, timeout, func(sctx context.Context) (string, error) {
		return r.mgr.Transport.SendImage(sctx, r.ch, data, mime, opts)
	})
}

func (r *Room) recordBotMessage(ctx context.Context, pid, botName string, parts ...model.Part) model.Message {
	bm := model.Message{
		ChannelID: r.ch, PlatformMsgID: pid, SenderID: r.mgr.Transport.SelfID(),
		SenderName: botName, FromBot: true, Parts: parts, CreatedAt: time.Now(),
	}
	if r.mgr.Store != nil {
		_ = r.mgr.Store.AppendMessage(ctx, &bm)
	}
	return bm
}

func (r *Room) sendStickerImage(ctx context.Context, cfg *config.Config, st model.Sticker, raw []byte, intent, botName string, timeout time.Duration) (string, error) {
	mime := sticker.MimeTypeFor(st)
	pid, err := r.sendImage(ctx, cfg, timeout, raw, mime, transport.SendOptions{})
	if err != nil {
		return "", err
	}
	stkSHA, stkMime := st.SHA256, mime
	if r.mgr.Store != nil && r.mgr.Store.Blobs() != nil && len(raw) > 0 {
		if blob, berr := r.mgr.Store.Blobs().PutImage(raw); berr == nil && blob.SHA256 != "" {
			stkSHA, stkMime = blob.SHA256, blob.MimeType
		}
	}
	text := "[sticker:" + st.StickerID + "]"
	if desc := cmp.Or(strings.TrimSpace(st.IntentText), strings.TrimSpace(intent), strings.TrimSpace(st.ContentText)); desc != "" {
		text = fmt.Sprintf("[表情包: %s | sticker:%s]", util.ClipSingleLine(desc, 24), st.StickerID)
	}
	r.recordBotMessage(ctx, pid, botName, model.Part{Kind: model.PartImage, SHA256: stkSHA, MimeType: stkMime, Text: text})
	return pid, nil
}

func (r *Room) dispatchStickerAsync(expEpoch int64, intent, ctxQ string, cfg *config.Config, preSend func(context.Context) (bool, error)) {
	botName := r.botDisplayName(cfg)
	r.mgr.Stickers.DispatchAsync(
		r.mgr.shutdownCtx, r.ch, expEpoch, intent, ctxQ,
		func() int64 { return r.epoch.Load() },
		func(sctx context.Context, st model.Sticker, imgBytes []byte) error {
			if preSend != nil {
				if ok, err := preSend(sctx); err != nil || !ok {
					return err
				}
			}
			_, err := r.sendStickerImage(sctx, cfg, st, imgBytes, intent, botName, 0)
			return err
		},
	)
}

func (r *Room) schedulePoke(target string, delay time.Duration, expEpoch int64) {
	if r.mgr.Transport == nil || target == "" {
		return
	}
	r.mgr.wg.Go(func() {
		if !sleepOrCtx(r.mgr.shutdownCtx, delay) || r.epoch.Load() != expEpoch {
			return
		}
		pctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 2*time.Second)
		defer cancel()
		_ = r.mgr.Transport.SendPoke(pctx, r.ch, target)
	})
}

func (r *Room) translateAsync(text string, onDone func(out string, err error)) {
	r.mgr.wg.Go(func() {
		tctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 30*time.Second)
		defer cancel()
		out, err := r.mgr.Hub.Translate(tctx, text, "Simplified Chinese")
		onDone(out, err)
	})
}

func (r *Room) stop() { r.stopOne.Do(func() { close(r.stopCh) }) }

// --- Room Actor Event Loop ---

func (r *Room) run() {
	if r.mgr.Store != nil {
		if st, err := r.mgr.Store.EnsureChannel(r.mgr.shutdownCtx, r.ch); err == nil {
			r.epoch.Store(st.Epoch)
			if !st.MuteUntil.IsZero() {
				r.muteUntilNano.Store(st.MuteUntil.UnixNano())
			}
		}
	}

	debounceTimer := time.NewTimer(time.Hour)
	debounceTimer.Stop()
	defer debounceTimer.Stop()
	var debounceCh <-chan time.Time

	armDebounce := func(d time.Duration) {
		d = max(d, 10*time.Millisecond)
		r.debounceArmed, r.debounceAt = true, time.Now().Add(d)
		debounceTimer.Reset(d)
		debounceCh = debounceTimer.C
	}
	stopDebounce := func() {
		r.debounceArmed, r.debounceAt = false, time.Time{}
		debounceTimer.Stop()
		debounceCh = nil
	}
	launchPendingTurn := func() {
		if r.turnActive || r.pendingTrigger == nil {
			return
		}
		if waitMore := r.nextBlockingPerceptionWait(time.Now()); waitMore > 0 {
			armDebounce(waitMore)
			return
		}
		trig := *r.pendingTrigger
		r.pendingTrigger = nil
		stopDebounce()
		r.startTurn(trig)
	}

	maybeArm := func(wait time.Duration, arm bool) {
		if arm && r.pendingTrigger != nil {
			armDebounce(wait)
		}
	}

	for {
		select {
		case <-r.stopCh:
			stopDebounce()
			return
		case ev := <-r.mailbox:
			switch {
			case ev.Message != nil:
				maybeArm(r.onMessage(ev.Message))
			case ev.System != nil:
				if r.onSystemTrigger(*ev.System) && !r.turnActive {
					launchPendingTurn()
				}
			case ev.Command != nil:
				r.onAdminCommand(*ev.Command)
				if ev.Command.Name == "reset" {
					stopDebounce()
				}
			}
		case patch := <-r.percPatchCh:
			if wait, arm := r.onPerceptionPatch(patch); arm && r.pendingTrigger != nil {
				armDebounce(wait)
			} else if r.pendingTrigger != nil && !r.turnActive && (!r.debounceArmed || !time.Now().Before(r.debounceAt)) {
				launchPendingTurn()
			}
		case lp := <-r.linkDoneCh:
			maybeArm(r.onLinkPreviewDone(lp))
		case out := <-r.turnDoneCh:
			r.turnActive = false
			r.turnBusy.Store(false)
			r.turnCancel, r.turnTriggerKind, r.turnTriggerSender, r.turnEnqueuedAt = nil, "", "", time.Time{}
			if out.committed {
				r.turnSuperseded = 0
			}
			r.applyTurnOutcome(out)
			if r.pendingTrigger != nil && !r.debounceArmed {
				armDebounce(10 * time.Millisecond)
			}
		case <-debounceCh:
			debounceCh = nil
			r.debounceArmed, r.debounceAt = false, time.Time{}
			launchPendingTurn()
		}
	}
}

func (r *Room) nextBlockingPerceptionWait(now time.Time) time.Duration {
	var earliest time.Duration
	for k, ip := range r.inflightPerc {
		if !now.Before(ip.deadline) {
			ip.blockingTurn = false
			if !ip.linkProactiveCandidate {
				delete(r.inflightPerc, k)
			}
		} else if ip.blockingTurn {
			if rem := ip.deadline.Sub(now); earliest == 0 || rem < earliest {
				earliest = rem
			}
		}
	}
	return earliest
}

// --- Perception Patch & Proactive Link Preview / Media Delivery ---

func (r *Room) onPerceptionPatch(patch perceptionPatch) (time.Duration, bool) {
	ip := r.inflightPerc[patch.key]
	delete(r.inflightPerc, patch.key)
	if patch.epoch != r.epoch.Load() {
		return 0, false
	}
	if patch.changed {
		match := func(m model.Message) bool {
			return (patch.seq > 0 && m.Seq == patch.seq) || (ip != nil && ip.msg.PlatformMsgID != "" && m.PlatformMsgID == ip.msg.PlatformMsgID)
		}
		for i := range r.pendingMsgs {
			if match(r.pendingMsgs[i]) {
				r.pendingMsgs[i].Parts = patch.parts
				break
			}
		}
		if r.pendingTrigger != nil && match(r.pendingTrigger.msg) {
			r.pendingTrigger.msg.Parts = patch.parts
		}
		if ip != nil {
			ip.msg.Parts = patch.parts
		}
	}
	if len(patch.parsedLinks) == 0 || ip == nil {
		return 0, false
	}
	cfg, now := r.mgr.Config.Get(), time.Now()
	fresh := r.collectFreshLinks(patch.parsedLinks, now, intSec(cfg.LinkParser.DedupTTLSec))
	if !ip.linkProactiveCandidate || len(fresh) == 0 || r.isMuted(now) || r.isMentionOnly() ||
		(r.pendingTrigger != nil && !r.pendingTrigger.proactive) {
		return 0, false
	}
	return r.dispatchLinkPreview(fresh, ip, patch.epoch, cfg, now)
}

func (r *Room) dispatchLinkPreview(fresh []parsedLinkItem, ip *inflightPerception, expEpoch int64, cfg *config.Config, now time.Time) (time.Duration, bool) {
	var previews, previewPlatforms []string
	for _, item := range fresh {
		if t := strings.TrimSpace(item.previewText); t != "" {
			previews = append(previews, t)
			if p := strings.TrimSpace(item.result.Platform); p != "" && !slices.Contains(previewPlatforms, p) {
				previewPlatforms = append(previewPlatforms, p)
			}
		}
	}
	if len(previews) == 0 || sinceRecent(r.lastLinkProactive, now, intSec(cfg.LinkParser.CooldownSec)) {
		return 0, false
	}
	r.lastLinkProactive = now
	trigMsg, triggerCommentary := cloneMessage(ip.msg), cfg.LinkParser.ProactiveReply
	if r.mgr.Transport == nil || r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) < 2 {
		if triggerCommentary {
			return r.armProactiveLinkTrigger(trigMsg, cfg)
		}
		return 0, false
	}

	previewBody, msgCntAtIngress, botName := strings.Join(previews, "\n---\n"), ip.msgCntAtIngress, r.botDisplayName(cfg)
	textSentCh := make(chan struct{})
	var textSentOK, cardSent atomic.Bool

	if mid, emojiID := trigMsg.PlatformMsgID, strings.TrimSpace(cfg.LinkParser.ReactionEmojiID); mid != "" && emojiID != "" {
		r.pushSystemNote(fmt.Sprintf("[系统注记: 你刚刚给 %s 的链接消息贴了一个「%s」QQ表情反应]", cmp.Or(strings.TrimSpace(trigMsg.SenderName), "群友"), qqEmojiDisplayName(emojiID)), now)
		r.mgr.wg.Go(func() {
			rctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 2*time.Second)
			defer cancel()
			_ = r.mgr.Transport.SendReaction(rctx, r.ch, mid, emojiID)
		})
	}

	var videoTarget, galleryTarget *parsedLinkItem
	if r.mgr.Parser != nil {
		maxDur := cmp.Or(max(cfg.LinkParser.MaxVideoDurationSec, 0), 300)
		for i := range fresh {
			res := fresh[i].result
			if videoTarget == nil && cfg.LinkParser.IsSendVideoEnabled() &&
				((res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0) || (res.Video != nil && strings.TrimSpace(res.Video.URL) != "")) &&
				(res.DurationSec <= 0 || res.DurationSec <= maxDur) {
				videoTarget = &fresh[i]
			}
			if galleryTarget == nil && cfg.LinkParser.IsSendImagesEnabled() && len(res.Images) > 0 {
				galleryTarget = &fresh[i]
			}
		}
	}

	var cardTarget *parser.Result
	var prefetchedCover []byte
	if len(fresh) == 1 && shouldRenderLinkCard(cfg.LinkParser.RenderMode, fresh[0].result, cfg.LinkParser.MaxVideoDurationSec) {
		cardTarget, prefetchedCover = fresh[0].result, fresh[0].coverBytes
	}

	r.mgr.wg.Go(func() {
		defer close(textSentCh)
		if !r.stillValid(expEpoch) {
			return
		}
		var sendOpts transport.SendOptions
		if cfg.Policy.SmartReplyDecoration && int(r.msgCount.Load()-msgCntAtIngress) > 0 {
			sendOpts.ReplyToMsgID = trigMsg.PlatformMsgID
		}
		pid, deliveredAsCard, serr := r.sendLinkPreviewContent(cfg, cardTarget, prefetchedCover, previewBody, sendOpts)
		if deliveredAsCard {
			cardSent.Store(true)
		}
		if errors.Is(serr, transport.ErrRiskMuted) {
			return
		}
		var botMsg *model.Message
		if serr == nil {
			textSentOK.Store(true)
			l0Preview := "[自动展开的链接预览]\n" + previewBody
			if sn := strings.TrimSpace(trigMsg.SenderName); sn != "" {
				l0Preview = fmt.Sprintf("[替 %s 自动展开的链接预览]\n%s", sn, previewBody)
			}
			bm := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, model.Part{Kind: model.PartText, Text: l0Preview})
			botMsg = &bm
			r.mgr.Logger.Info("link preview sent", "channel", r.ch, "count", len(previews), "platforms", strings.Join(previewPlatforms, ","), "card", deliveredAsCard, "elapsed_ms", time.Since(now).Milliseconds())
		} else {
			r.mgr.Logger.Warn("link preview send failed", "channel", r.ch, "err", serr)
		}
		sendOrStop(r.linkDoneCh, linkPreviewOutcome{epoch: expEpoch, trigMsg: trigMsg, botMsg: botMsg, triggerCommentary: triggerCommentary}, r.stopCh, nil)
	})

	if videoTarget != nil {
		r.mgr.wg.Go(func() { r.downloadAndSendLinkVideo(*videoTarget, expEpoch, cfg, botName, textSentCh, &textSentOK) })
	} else if galleryTarget != nil {
		r.mgr.wg.Go(func() {
			r.downloadAndSendLinkGallery(*galleryTarget, expEpoch, cfg, botName, textSentCh, &textSentOK, &cardSent)
		})
	}
	return 0, false
}

func (r *Room) sendLinkPreviewContent(cfg *config.Config, cardTarget *parser.Result, coverBytes []byte, previewBody string, opts transport.SendOptions) (pid string, isCard bool, err error) {
	if cardTarget != nil && strings.TrimSpace(cfg.Tools.ChartFontPath) != "" {
		if len(coverBytes) == 0 && cardTarget.CoverURL != "" && r.mgr.Parser != nil {
			cctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 4*time.Second)
			coverBytes, _ = r.mgr.Parser.FetchMedia(cctx, parser.MediaAsset{
				Kind: parser.MediaImage, URL: cardTarget.CoverURL, Headers: cardTarget.CoverHeaders,
			}, 8<<20)
			cancel()
		}
		if pngBytes, rerr := parser.RenderLinkCard(cardTarget, coverBytes, cfg.Tools.ChartFontPath); rerr == nil && len(pngBytes) > 0 {
			if pid, err = r.sendImage(r.mgr.shutdownCtx, cfg, 8*time.Second, pngBytes, "image/png", opts); err == nil {
				return pid, true, nil
			}
			if errors.Is(err, transport.ErrRiskMuted) {
				return "", false, err
			}
		}
	}
	pid, err = r.sendText(r.mgr.shutdownCtx, cfg, 4*time.Second, previewBody, opts)
	return pid, false, err
}

func shouldRenderLinkCard(mode string, res *parser.Result, maxVideoDur int) bool {
	if res == nil {
		return false
	}
	maxVideoDur = cmp.Or(max(maxVideoDur, 0), 300)
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "card":
		return true
	case "auto":
		switch res.Platform {
		case "xiaohongshu", "weibo", "twitter", "weixin", "github", "arxiv", "huggingface", "netease":
			return true
		case "douyin":
			return res.Video == nil || len(res.Images) > 0
		case "bilibili":
			return res.AISummary != "" || len(res.Images) > 0 || (res.VideoBvid != "" && res.DurationSec > maxVideoDur && res.CoverURL != "")
		case "generic":
			return res.CoverURL != "" && len(res.Images) > 0
		}
	}
	return false
}

type linkMediaSpec struct {
	kind, platform       string
	semWait, sendTimeout time.Duration
	fetch, shouldSend    func() bool
	send                 func(context.Context) (string, error)
	recordPart           func() model.Part
	logFields            func() []any
}

func (r *Room) deliverLinkMediaAsync(expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK *atomic.Bool, spec linkMediaSpec) {
	if r.mgr.videoSem != nil {
		semCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, spec.semWait)
		select {
		case r.mgr.videoSem <- struct{}{}:
			cancel()
			defer func() { <-r.mgr.videoSem }()
		case <-r.stopCh:
			cancel()
			return
		case <-semCtx.Done():
			cancel()
			if r.mgr.shutdownCtx.Err() == nil && spec.kind == "video" {
				r.mgr.Logger.Info("skipped link video send: downloader busy", "channel", r.ch, "platform", spec.platform)
			}
			return
		}
	}
	started := time.Now()
	if !r.stillValid(expEpoch) || !spec.fetch() {
		return
	}
	select {
	case <-textSentCh:
	case <-r.stopCh:
		return
	case <-r.mgr.shutdownCtx.Done():
		return
	}
	if !textSentOK.Load() || !r.stillValid(expEpoch) || (spec.shouldSend != nil && !spec.shouldSend()) ||
		!r.ensureSlot(r.mgr.shutdownCtx, cfg) || !r.stillValid(expEpoch) {
		return
	}
	logArgs := append([]any{"channel", r.ch, "platform", spec.platform}, spec.logFields()...)
	pid, serr := r.sendOutbound(r.mgr.shutdownCtx, cfg, spec.sendTimeout, spec.send)
	if serr != nil {
		if !errors.Is(serr, transport.ErrRiskMuted) {
			r.mgr.Logger.Warn("link "+spec.kind+" send failed", append(logArgs, "err", serr)...)
		}
		return
	}
	botMsg := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, spec.recordPart())
	sendOrStop(r.linkDoneCh, linkPreviewOutcome{epoch: expEpoch, botMsg: &botMsg}, r.stopCh, r.mgr.shutdownCtx.Done())
	r.mgr.Logger.Info("link "+spec.kind+" sent", append(logArgs, "elapsed_ms", time.Since(started).Milliseconds())...)
}

func formatLinkMediaNote(kind, title, extra string) string {
	if strings.TrimSpace(title) != "" {
		return fmt.Sprintf("[已发送链接%s: %s%s]", kind, util.ClipSingleLine(title, 48), extra)
	}
	return fmt.Sprintf("[已发送链接%s%s]", kind, extra)
}

func (r *Room) downloadAndSendLinkVideo(it parsedLinkItem, expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK *atomic.Bool) {
	if r.mgr.Parser == nil || r.mgr.Transport == nil || it.result == nil {
		return
	}
	res, maxMiB := it.result, min(cmp.Or(max(cfg.LinkParser.MaxVideoMiB, 0), 20), 50)
	var videoBytes []byte

	r.deliverLinkMediaAsync(expEpoch, cfg, botName, textSentCh, textSentOK, linkMediaSpec{
		kind: "video", platform: res.Platform, semWait: 15 * time.Second, sendTimeout: 60 * time.Second,
		fetch: func() bool {
			dlTimeout := 45 * time.Second
			if res.Platform == "twitter" && strings.TrimSpace(cfg.LinkParser.ProxyURL) == "" &&
				res.Video != nil && strings.Contains(strings.ToLower(res.Video.URL), "twimg.com") {
				dlTimeout = 10 * time.Second
			}
			dlCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, dlTimeout)
			defer cancel()
			maxBytes := int64(maxMiB) << 20
			var err error
			if res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0 {
				videoBytes, err = r.mgr.Parser.FetchBilibiliVideoMP4(dlCtx, res.VideoBvid, res.VideoCid, maxBytes)
			} else if res.Video != nil {
				videoBytes, err = r.mgr.Parser.FetchMedia(dlCtx, *res.Video, maxBytes)
			}
			if errors.Is(err, parser.ErrVideoTooLarge) {
				r.mgr.Logger.Info("skipped link video send: exceeds max_video_mib", "channel", r.ch, "platform", res.Platform, "max_mib", maxMiB)
				return false
			}
			if err != nil {
				r.mgr.Logger.Warn("link video download failed", "channel", r.ch, "platform", res.Platform, "err", err)
				return false
			}
			return len(videoBytes) > 0
		},
		send: func(sctx context.Context) (string, error) {
			return r.mgr.Transport.SendVideo(sctx, r.ch, videoBytes, transport.SendOptions{})
		},
		recordPart: func() model.Part {
			return model.Part{Kind: model.PartVideo, Text: formatLinkMediaNote("视频", res.Title, "")}
		},
		logFields: func() []any { return []any{"size_kb", len(videoBytes) / 1024} },
	})
}

func (r *Room) downloadAndSendLinkGallery(it parsedLinkItem, expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK, cardSent *atomic.Bool) {
	if r.mgr.Parser == nil || r.mgr.Transport == nil || it.result == nil || len(it.result.Images) == 0 {
		return
	}
	res := it.result
	assets := res.Images[:min(len(res.Images), min(cmp.Or(max(cfg.LinkParser.MaxGalleryImages, 0), 6), 9))]
	var imgs [][]byte

	r.deliverLinkMediaAsync(expEpoch, cfg, botName, textSentCh, textSentOK, linkMediaSpec{
		kind: "gallery", platform: res.Platform, semWait: 10 * time.Second, sendTimeout: 45 * time.Second,
		fetch: func() bool {
			dlCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 25*time.Second)
			defer cancel()
			rawList := make([][]byte, len(assets))
			var totalBytes atomic.Int64
			const perImgCap, totalCap = 8 << 20, 24 << 20
			g, gctx := errgroup.WithContext(dlCtx)
			g.SetLimit(3)
			for i, asset := range assets {
				if i == 0 && len(it.coverBytes) > 0 && asset.URL != "" && asset.URL == res.CoverURL &&
					totalBytes.Add(int64(len(it.coverBytes))) <= totalCap {
					rawList[0] = it.coverBytes
					continue
				}
				g.Go(func() error {
					if totalBytes.Load() < totalCap {
						if data, err := r.mgr.Parser.FetchMedia(gctx, asset, perImgCap); err == nil && len(data) > 0 && totalBytes.Add(int64(len(data))) <= totalCap {
							rawList[i] = data
						}
					}
					return nil
				})
			}
			_ = g.Wait()
			imgs = slices.DeleteFunc(rawList, func(b []byte) bool { return len(b) == 0 })
			return len(imgs) > 0
		},
		shouldSend: func() bool {
			if len(imgs) != 1 {
				return true
			}
			if res.Video != nil || res.DurationSec > 0 {
				return false
			}
			if !cardSent.Load() {
				return true
			}
			cfgImg, _, err := image.DecodeConfig(bytes.NewReader(imgs[0]))
			return err == nil && cfgImg.Width > 0 && cfgImg.Height > 0 && float64(cfgImg.Height)/float64(cfgImg.Width) > 0.75
		},
		send: func(sctx context.Context) (string, error) {
			if len(imgs) == 1 {
				return r.mgr.Transport.SendImage(sctx, r.ch, imgs[0], "image/jpeg", transport.SendOptions{})
			}
			selfID := r.mgr.Transport.SelfID()
			nodes := make([]transport.ForwardNode, 0, len(imgs)+1)
			if header := strings.TrimSpace(it.previewText); header != "" {
				nodes = append(nodes, transport.ForwardNode{SenderID: selfID, SenderName: botName, Text: header})
			}
			for _, imgBytes := range imgs {
				nodes = append(nodes, transport.ForwardNode{SenderID: selfID, SenderName: botName, Images: [][]byte{imgBytes}})
			}
			return r.mgr.Transport.SendForward(sctx, r.ch, nodes, cmp.Or(res.Title, fmt.Sprintf("图集 (%d张)", len(imgs))))
		},
		recordPart: func() model.Part {
			return model.Part{Kind: model.PartText, Text: formatLinkMediaNote("图集", res.Title, fmt.Sprintf(" (%d张)", len(imgs)))}
		},
		logFields: func() []any { return []any{"count", len(imgs)} },
	})
}

func (r *Room) onLinkPreviewDone(lp linkPreviewOutcome) (time.Duration, bool) {
	if lp.epoch != r.epoch.Load() {
		return 0, false
	}
	if lp.botMsg != nil {
		r.pushPending(*lp.botMsg)
	}
	if !lp.triggerCommentary || r.isMuted(time.Now()) || r.isMentionOnly() || (r.pendingTrigger != nil && !r.pendingTrigger.proactive) {
		return 0, false
	}
	return r.armProactiveLinkTrigger(lp.trigMsg, r.mgr.Config.Get())
}

func (r *Room) armProactiveLinkTrigger(trigMsg model.Message, cfg *config.Config) (time.Duration, bool) {
	r.pendingTrigger = &triggerState{msg: cloneMessage(trigMsg), kind: "link", proactive: true, enqueuedAt: time.Now(), enqMsgCnt: r.msgCount.Load()}
	return secDur(cfg.Policy.InputDebounceSec), true
}

// --- Commands & Inbound Message Handling ---

func (r *Room) onAdminCommand(cmd model.AdminCommand) {
	reply := func(s string) {
		if cmd.Reply != nil {
			cmd.Reply <- s
		}
	}
	switch cmd.Name {
	case "reset":
		if newEp, err := r.mgr.Store.BumpChannelEpoch(r.mgr.shutdownCtx, r.ch); err == nil {
			r.epoch.Store(newEp)
		} else {
			r.epoch.Add(1)
		}
		if r.turnCancel != nil {
			r.turnCancel()
		}
		r.pendingMsgs, r.pendingTrigger, r.recentLinks = nil, nil, nil
		r.inflightPerc, r.seenInSegment = make(map[int64]*inflightPerception), make(map[string]bool)
		r.resetThread()
		reply(fmt.Sprintf("已重置当前频道上下文 (epoch=%d)", r.epoch.Load()))
	case "status":
		reply(fmt.Sprintf("channel=%s epoch=%d active_turn=%v pending=%d muted=%v", r.ch, r.epoch.Load(), r.turnActive, len(r.pendingMsgs), r.isMuted(time.Now())))
	case "tr":
		if cmd.Reply == nil {
			return
		}
		if r.mgr.Hub == nil {
			reply("翻译失败: inference hub unavailable")
			return
		}
		r.translateAsync(cmd.Args, func(out string, err error) {
			if err != nil {
				reply("翻译失败: " + err.Error())
				return
			}
			reply(out)
		})
	}
}

func (r *Room) onMessage(msg *model.Message) (time.Duration, bool) {
	ctx, cfg := r.mgr.shutdownCtx, r.mgr.Config.Get()
	r.msgCount.Add(1)
	if msg.FromBot {
		return 0, false
	}
	mentionOnly := r.isMentionOnly()
	r.enrichInboundEvent(ctx, msg)
	if msg.SilentNotice {
		return r.onSilentNotice(msg, cfg, mentionOnly)
	}
	if msg.ReplyToMsgID != "" {
		r.resolveQuoteChain(ctx, msg, 3)
	}

	now := time.Now()
	if prev, ok := r.memberCache[msg.SenderID]; !ok || prev.displayName != msg.SenderName || prev.role != msg.SenderRole || now.Sub(prev.updatedAt) >= 5*time.Minute {
		_ = r.mgr.Store.UpsertMember(ctx, model.Member{
			ChannelID: r.ch, MemberID: msg.SenderID, DisplayName: msg.SenderName, Role: msg.SenderRole, UpdatedAt: msg.CreatedAt,
		})
		r.memberCache[msg.SenderID] = memberCacheItem{displayName: msg.SenderName, role: msg.SenderRole, updatedAt: now}
	}
	_ = r.mgr.Store.AppendMessage(ctx, msg)

	if r.mgr.Policy.IsIgnoredBot(msg.SenderID) {
		if r.ch.IsGroup() {
			if r.lastHumanShortPhrase != "" && sinceRecent(r.lastHumanShortAt, now, 4*time.Second) {
				r.botCommandPhrases.set(r.lastHumanShortPhrase, now, 128, 6*time.Hour)
			}
			if summary := util.ClipSingleLine(msg.TextOnly(), 100); summary != "" {
				r.pushPending(model.Message{
					ChannelID: r.ch, Seq: msg.Seq, PlatformMsgID: msg.PlatformMsgID,
					SenderID: msg.SenderID, SenderName: msg.SenderName, SenderRole: "ignored_bot",
					SilentNotice: true, Parts: []model.Part{{Kind: model.PartText, Text: summary}}, CreatedAt: msg.CreatedAt,
				})
			}
		}
		return 0, false
	}

	r.recentSenders = append(r.recentSenders, senderStamp{userID: msg.SenderID, at: now})
	burstUsers := r.countBurstUsers(now, 30*time.Second)

	plain := strings.TrimSpace(msg.PlainText())
	if r.handleSlashCommand(plain, msg, cfg, mentionOnly, now) {
		return 0, false
	}

	hasLinkCandidate := r.linkParserEnabled(cfg) && len(r.mgr.Parser.ExtractMessageLinks(msg, cfg.LinkParser.MaxURLsPerMsg)) > 0
	if r.isMuted(now) {
		r.pushPending(cloneMessage(*msg))
		r.maybeLaunchPerception(msg, cfg, hasLinkCandidate, false, false, r.msgCount.Load())
		return 0, false
	}

	isPokeOnly := len(msg.Parts) == 1 && msg.Parts[0].Kind == model.PartPoke
	pokedForPolicy, pokeBystander := r.handlePokePolicy(msg, cfg, isPokeOnly, mentionOnly, now)
	if r.ch.IsGroup() && plain != "" && len([]rune(plain)) <= 16 && !strings.Contains(plain, "\n") {
		r.lastHumanShortPhrase, r.lastHumanShortAt = strings.ToLower(plain), now
	}

	mentionedOther, repliedToOther := msg.MentionedOther(), msg.RepliedToOther()
	hitNickname, textOnly := !r.mentionsIgnoredBot(msg) && r.mgr.Policy.HitNickname(msg.TextOnly()), strings.TrimSpace(msg.TextOnly())
	recentlyEngaged := sinceRecent(r.lastBotReplyAt, now, 90*time.Second) || sinceRecent(r.lastProactiveReact, now, 3*time.Minute) ||
		r.threadUserID == msg.SenderID || msg.RepliedToBot
	dismissedBot := r.ch.IsGroup() &&
		((isDismissalPhrase(textOnly) && (r.threadUserID == msg.SenderID || msg.RepliedToBot || msg.MentionedBot || hitNickname)) ||
			isBotComplaintPhrase(textOnly, hitNickname, recentlyEngaged))
	if dismissedBot {
		r.resetThread()
		if until := now.Add(12 * time.Minute); until.After(r.proactiveBackoffUntil) {
			r.proactiveBackoffUntil = until
		}
	}

	plusOneBreakTriggered := false
	backoffActive := !r.proactiveBackoffUntil.IsZero() && now.Before(r.proactiveBackoffUntil)
	if r.ch.IsGroup() && !mentionOnly && !dismissedBot && !backoffActive && cfg.Policy.PlusOne.Enabled && !msg.MentionedBot && !msg.RepliedToBot && !pokedForPolicy {
		switch r.tryPlusOne(ctx, msg, cfg) {
		case plusOneEcho:
			r.maybeLaunchPerception(msg, cfg, hasLinkCandidate, false, false, r.msgCount.Load())
			return 0, false
		case plusOneBreak:
			plusOneBreakTriggered = true
		}
	}

	hour := now.In(cfg.Location()).Hour()
	isNight := hour < 7 || hour >= 23
	botLocalHour, botSleeping, botInTransit := hour, false, false
	if r.mgr.Travel != nil {
		if bh, bs, bt, ok := r.mgr.Travel.BotClock(now); ok {
			botLocalHour, botSleeping, botInTransit = bh, bs, bt
		}
	}
	threadMax, threadWindowSec := r.mgr.Policy.ThreadMaxTurns(r.ch), cfg.Policy.ThreadContinuationSec
	if r.threadAdvisory && cfg.Policy.Advisory.IsEnabled() {
		threadMax, threadWindowSec = max(threadMax, cfg.Policy.Advisory.ThreadMaxTurns), max(threadWindowSec, cfg.Policy.Advisory.ThreadContinuationSec)
	}
	sameActiveThread := r.threadUserID == msg.SenderID && !mentionedOther && !repliedToOther && sinceRecent(r.threadLastAt, now, intSec(threadWindowSec))
	inThread := !mentionOnly && !dismissedBot && !isPokeOnly && sameActiveThread && r.threadTurns < threadMax &&
		!sinceRecent(r.threadLastAt, now, secDur(cfg.Policy.ThreadMinIntervalSec))
	cooldownOK := !backoffActive && !sinceRecent(r.lastProactive, now, intSec(r.mgr.Policy.ProactiveCooldownSec(r.ch)))

	env := policy.PolicyEnv{
		IsGroup: r.ch.IsGroup(), FromBot: msg.FromBot, IsAdmin: cfg.IsAdmin(msg.SenderID),
		Mentioned: msg.MentionedBot, MentionedOther: mentionedOther, RepliedToBot: msg.RepliedToBot, RepliedToOther: repliedToOther,
		Poked: pokedForPolicy, HitNickname: hitNickname && !dismissedBot, InThread: inThread, ThreadTurns: r.threadTurns,
		CooldownOK: cooldownOK, IsNight: isNight, Hour: hour, BotLocalHour: botLocalHour, BotSleeping: botSleeping, BotInTransit: botInTransit,
		BurstUsers: burstUsers, HasLink: hasLinkCandidate, TextLen: len([]rune(plain)), Rand: rand.Float64(),
	}

	shouldReply, pokeBystanderTriggered := !r.ch.IsGroup() || plusOneBreakTriggered, false
	switch {
	case dismissedBot:
		shouldReply = false
	case !r.ch.IsGroup() || plusOneBreakTriggered:
	case mentionOnly:
		shouldReply = msg.MentionedBot
	case pokeBystander:
		if cooldownOK && !isNight && rand.Float64() < cmp.Or(max(cfg.Policy.Poke.OtherPokeReplyProb, 0), 0.15) {
			shouldReply, pokeBystanderTriggered = true, true
		}
	default:
		shouldReply, _ = r.mgr.Policy.EvalReplyGate(r.ch, env)
	}

	msgCntAtIngress := r.msgCount.Load()
	linkProactiveCandidate := r.ch.IsGroup() && !mentionOnly && !channelInList(cfg.LinkParser.QuietChannels, r.ch) &&
		hasLinkCandidate && !shouldReply && !sinceRecent(r.lastLinkProactive, now, intSec(cfg.LinkParser.CooldownSec)) &&
		(!isNight || cfg.LinkParser.NightProactive) && !(r.pendingTrigger != nil && !r.pendingTrigger.proactive)

	r.pushPending(cloneMessage(*msg))
	r.maybeLaunchPerception(msg, cfg, hasLinkCandidate, shouldReply || r.pendingTrigger != nil, linkProactiveCandidate, msgCntAtIngress)
	if !shouldReply {
		if r.pendingTrigger != nil && r.pendingTrigger.msg.SenderID == msg.SenderID {
			return secDur(cfg.Policy.InputDebounceSec), true
		}
		return 0, false
	}

	trigKind, proactive := classifyTrigger(r.ch.IsGroup(), msg, plusOneBreakTriggered, pokedForPolicy, pokeBystanderTriggered, inThread, env.HitNickname)
	if (proactive || trigKind == "nickname") && ((trigKind != "link" && !cooldownOK) || (r.pendingTrigger != nil && !r.pendingTrigger.proactive && r.pendingTrigger.kind != "nickname")) {
		return 0, false
	}

	inAdvisoryActive := r.threadAdvisory && sameActiveThread
	soloMonologue := false
	if r.ch.IsGroup() && !inAdvisoryActive && trigKind != "dm" && trigKind != "plus_one_break" &&
		!(cfg.Policy.Advisory.IsEnabled() && DetectAdvisoryDomainWithPrev(msg.TextOnly(), trigKind, inAdvisoryActive, r.threadAdvisoryDomain) != AdvisoryDomainNone) {
		soloCount := r.countRecentSoloTurns(msg.SenderID, now)
		if soloCount >= 4 && (trigKind == "thread" || trigKind == "poke" || trigKind == "nickname" || proactive) {
			return 0, false
		}
		soloMonologue = soloCount >= 3
	}

	var extraTriggers []model.Message
	if r.pendingTrigger != nil && isExplicitTriggerKind(r.pendingTrigger.kind) && isExplicitTriggerKind(trigKind) &&
		(r.pendingTrigger.msg.SenderID != msg.SenderID || (r.pendingTrigger.msg.PlatformMsgID != "" && r.pendingTrigger.msg.PlatformMsgID != msg.PlatformMsgID)) {
		extraTriggers = appendCapped(slices.Clone(r.pendingTrigger.extraTriggers), 3, r.pendingTrigger.msg)
	}
	r.pendingTrigger = &triggerState{
		msg: cloneMessage(*msg), extraTriggers: extraTriggers, kind: trigKind, proactive: proactive,
		soloMonologue: soloMonologue, inAdvisoryThread: inAdvisoryActive, advisoryDomain: r.threadAdvisoryDomain,
		enqueuedAt: time.Now(), enqMsgCnt: r.msgCount.Load(),
	}
	r.maybeSupersedeInFlightTurn(msg.SenderID, trigKind, now)
	return triggerDebounce(msg, plain, cfg, plusOneBreakTriggered, pokedForPolicy), true
}

func (r *Room) maybeLaunchPerception(msg *model.Message, cfg *config.Config, hasLink, blockingTurn, linkCandidate bool, msgCntAtIngress uint64) {
	hasAudio := slices.ContainsFunc(msg.Parts, func(p model.Part) bool { return p.Kind == model.PartAudio })
	if !hasLink && !hasAudio && !slices.ContainsFunc(msg.Parts, func(p model.Part) bool { return p.Kind == model.PartImage || p.Kind == model.PartForward }) {
		return
	}
	waitDur := secDur(cfg.Policy.MediaWaitSec)
	if hasAudio {
		waitDur = max(waitDur, secDur(cfg.Policy.ASRWaitSec))
	}
	if hasLink {
		waitDur = max(waitDur, secDur(cfg.LinkParser.WaitSec))
	}
	waitDur = cmp.Or(max(waitDur, 0), 3*time.Second)
	r.percLocalSeq++
	pKey, startEpoch, msgCopy := r.percLocalSeq, r.epoch.Load(), cloneMessage(*msg)
	if blockingTurn || linkCandidate {
		r.inflightPerc[pKey] = &inflightPerception{
			key: pKey, seq: msgCopy.Seq, epoch: startEpoch, msg: cloneMessage(msgCopy),
			deadline: time.Now().Add(waitDur), blockingTurn: blockingTurn,
			linkProactiveCandidate: linkCandidate, msgCntAtIngress: msgCntAtIngress,
		}
	}
	r.mgr.wg.Go(func() {
		select {
		case r.mgr.percSem <- struct{}{}:
			defer func() { <-r.mgr.percSem }()
		case <-r.mgr.shutdownCtx.Done():
			return
		}
		patch := r.runPerception(&msgCopy, cfg)
		patch.key, patch.seq, patch.epoch = pKey, msgCopy.Seq, startEpoch
		sendOrStop(r.percPatchCh, patch, r.stopCh, r.mgr.shutdownCtx.Done())
	})
}

func (r *Room) onSilentNotice(msg *model.Message, cfg *config.Config, mentionOnly bool) (time.Duration, bool) {
	r.pushPending(cloneMessage(*msg))
	now := time.Now()
	if !r.ch.IsGroup() || mentionOnly || r.isMuted(now) || r.mgr.Policy.IsIgnoredBot(msg.SenderID) || cfg.Policy.RecallGossipProb <= 0 {
		return 0, false
	}
	hour := now.In(cfg.Location()).Hour()
	cd := intSec(cmp.Or(max(cfg.Policy.RecallGossipCooldownSec, 0), 300))
	if hour >= 7 && hour < 23 && !sinceRecent(r.lastRecallGossip, now, cd) &&
		(r.pendingTrigger == nil || r.pendingTrigger.proactive) && hasSubstantiveRecall(msg) && rand.Float64() < cfg.Policy.RecallGossipProb {
		r.lastRecallGossip = now
		r.pendingTrigger = &triggerState{msg: cloneMessage(*msg), kind: "recall_gossip", proactive: true, enqueuedAt: now, enqMsgCnt: r.msgCount.Load()}
		return 3 * time.Second, true
	}
	return 0, false
}

func (r *Room) handleSlashCommand(plain string, msg *model.Message, cfg *config.Config, mentionOnly bool, now time.Time) bool {
	if plain == "/reset" && (cfg.IsAdmin(msg.SenderID) || !r.ch.IsGroup()) {
		replyCh := make(chan string, 1)
		r.onAdminCommand(model.AdminCommand{ChannelID: r.ch, SenderID: msg.SenderID, Name: "reset", Reply: replyCh})
		if r.mgr.Transport != nil {
			ackText := <-replyCh
			r.mgr.wg.Go(func() { _, _ = r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, ackText, transport.SendOptions{}) })
		}
		return true
	}
	if arg, ok := strings.CutPrefix(plain, "/tr "); ok && (!mentionOnly || msg.MentionedBot) {
		if r.mgr.Hub == nil || r.isMuted(now) {
			return true
		}
		replyTo := msg.PlatformMsgID
		r.translateAsync(strings.TrimSpace(arg), func(out string, err error) {
			if err == nil && out != "" && r.mgr.Transport != nil {
				_, _ = r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, out, transport.SendOptions{ReplyToMsgID: replyTo})
			}
		})
		return true
	}
	return false
}

func (r *Room) handlePokePolicy(msg *model.Message, cfg *config.Config, isPokeOnly, mentionOnly bool, now time.Time) (pokedForPolicy, pokeBystander bool) {
	pokedForPolicy = msg.PokedBot && !mentionOnly
	if !isPokeOnly || mentionOnly {
		return pokedForPolicy, false
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Policy.Poke.Mode)) {
	case "ignore":
		pokedForPolicy = false
	case "all":
		if !msg.PokedBot {
			pokedForPolicy, pokeBystander = false, true
		}
	}
	if pokedForPolicy && r.ch.IsGroup() {
		if cfg.Policy.Poke.CooldownSec > 0 && sinceRecent(r.lastPokeReply, now, intSec(cfg.Policy.Poke.CooldownSec)) {
			pokedForPolicy = false
		} else {
			if !sinceRecent(r.pokeWindowAt, now, 10*time.Minute) {
				r.pokeStreak = 0
			}
			r.pokeStreak++
			r.pokeWindowAt = now
			if r.pokeStreak >= 3 && rand.Float64() < 0.80 {
				pokedForPolicy = false
			} else if r.pokeStreak == 2 && rand.Float64() < 0.55 {
				pokedForPolicy, r.lastPokeReply = false, now
				r.dispatchLightPokeResponse(msg, cfg)
			}
		}
	}
	if pokedForPolicy && !sinceRecent(r.lastReversePoke, now, 10*time.Second) && cfg.Policy.Poke.ReverseProb > 0 && rand.Float64() < cfg.Policy.Poke.ReverseProb {
		r.lastReversePoke = now
		r.schedulePoke(msg.SenderID, secDur(1.0+rand.Float64()*1.5), r.epoch.Load())
	}
	return pokedForPolicy, pokeBystander
}

func classifyTrigger(isGroup bool, msg *model.Message, plusOneBreak, poked, pokeBystander, inThread, hitNickname bool) (string, bool) {
	for _, c := range []struct {
		ok   bool
		kind string
		pro  bool
	}{
		{!isGroup, "dm", false}, {plusOneBreak, "plus_one_break", false}, {msg.MentionedBot, "mention", false},
		{msg.RepliedToBot, "reply", false}, {poked, "poke", false}, {pokeBystander, "poke_bystander", true},
		{inThread, "thread", false}, {hitNickname, "nickname", false},
	} {
		if c.ok {
			return c.kind, c.pro
		}
	}
	return "proactive", true
}

func isExplicitTriggerKind(k string) bool { return k == "mention" || k == "reply" || k == "dm" }

func triggerDebounce(msg *model.Message, plain string, cfg *config.Config, plusOneBreak, poked bool) time.Duration {
	switch {
	case msg.MentionedBot && plain == "":
		return secDur(cfg.Policy.MentionWaitSec)
	case msg.MentionedBot || msg.RepliedToBot:
		return secDur(max(cfg.Policy.ExplicitDebounceSec, 0))
	case plusOneBreak:
		return 0
	case poked:
		return secDur(cmp.Or(max(cfg.Policy.ExplicitDebounceSec, 0), 0.8))
	default:
		return secDur(cfg.Policy.InputDebounceSec)
	}
}

func (r *Room) resolveQuoteChain(ctx context.Context, msg *model.Message, maxDepth int) {
	curID := msg.ReplyToMsgID
	var chain []string
	for depth := 0; depth < cmp.Or(max(maxDepth, 0), 3) && curID != ""; depth++ {
		prev, err := r.mgr.Store.GetMessageByPlatformID(ctx, r.ch, curID)
		if depth == 0 && (err != nil || prev == nil) && r.mgr.Transport != nil {
			gctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			prev, err = r.mgr.Transport.GetMessage(gctx, r.ch, curID)
			cancel()
		}
		if err != nil || prev == nil {
			break
		}
		if depth == 0 && prev.FromBot {
			msg.RepliedToBot = true
		}
		prevSender := prev.SenderName
		if prev.FromBot {
			prevSender += "(你自己)"
		}
		if txt := cmp.Or(strings.TrimSpace(prev.PlainText()), summarizeNonTextParts(prev.Parts)); txt != "" {
			chain = append(chain, prevSender+": "+txt)
		}
		if depth == 0 && r.mgr.Store != nil && r.mgr.Store.Blobs() != nil {
			r.attachQuotedParts(msg, prev, curID, prevSender)
		}
		if prev.ReplyToMsgID == "" || prev.ReplyToMsgID == curID {
			break
		}
		curID = prev.ReplyToMsgID
	}
	if len(chain) > 0 {
		joined := strings.Join(chain, " <- ")
		for i := range msg.Parts {
			if msg.Parts[i].Kind == model.PartQuote && msg.Parts[i].Text == "" {
				msg.Parts[i].Text = joined
			}
		}
	}
}

func (r *Room) attachQuotedParts(msg, prev *model.Message, curID, prevSender string) {
	for _, pp := range prev.Parts {
		if pp.Kind == model.PartImage && pp.SHA256 != "" && pp.MimeType != "" &&
			!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool { return ep.Kind == model.PartImage && ep.SHA256 == pp.SHA256 }) {
			if _, err := os.Stat(r.mgr.Store.Blobs().PathFor(pp.SHA256, pp.MimeType)); err == nil {
				qImg := pp
				qImg.RefMsgID, qImg.Text = cmp.Or(prev.PlatformMsgID, curID), "原发送者: "+prevSender
				if t := strings.TrimSpace(pp.Text); t != "" && !strings.HasPrefix(t, "[sticker:") {
					qImg.Text = t + ", " + qImg.Text
				}
				msg.Parts = append(msg.Parts, qImg)
				break
			}
		}
	}
	for _, pp := range prev.Parts {
		if pp.Kind == model.PartLink && pp.Text != "" &&
			!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool { return ep.Kind == model.PartLink && ep.URL == pp.URL }) {
			msg.Parts = append(msg.Parts, pp)
			break
		}
	}
}

func (r *Room) countBurstUsers(now time.Time, window time.Duration) int {
	r.recentSenders = pruneWindow(r.recentSenders, now.Add(-window), func(s senderStamp) time.Time { return s.at })
	seen := make(map[string]struct{}, len(r.recentSenders))
	for _, s := range r.recentSenders {
		seen[s.userID] = struct{}{}
	}
	return len(seen)
}

func cloneMessage(m model.Message) model.Message { m.Parts = slices.Clone(m.Parts); return m }

// --- Async Media, ASR, Forward & Link Perception ---

func (r *Room) linkParserEnabled(cfg *config.Config) bool {
	return r.mgr.Parser != nil && cfg.LinkParser.Enabled && !channelInList(cfg.LinkParser.DisabledChannels, r.ch)
}

func (r *Room) storeImageAsset(ctx context.Context, senderID string, raw []byte, retention time.Duration) (model.MediaAsset, string, bool) {
	if r.mgr.Store != nil && len(raw) > 0 {
		if blob, err := r.mgr.Store.Blobs().PutImage(raw); err == nil {
			if asset, err := r.mgr.Store.RegisterMediaAsset(ctx, r.ch, senderID, blob, retention); err == nil {
				return asset, blob.Ext, true
			}
		}
	}
	return model.MediaAsset{}, "", false
}

func (r *Room) decodeAndAnnotateQR(p *model.Part, raw []byte, cfg *config.Config, record func([]string)) bool {
	found := parser.DecodeQRURLs(raw, cfg.LinkParser.IgnoreDomains, cfg.Tools.SSRFAllowHosts, cfg.LinkParser.MaxURLsPerMsg)
	if len(found) == 0 {
		return false
	}
	record(found)
	qrNote := "[图片含二维码链接: " + strings.Join(found, ", ") + "]"
	if strings.TrimSpace(p.Text) == "" {
		p.Text = qrNote
	} else if !strings.Contains(p.Text, found[0]) {
		p.Text = strings.TrimSpace(p.Text) + " " + qrNote
	}
	return true
}

func (r *Room) runPerception(msg *model.Message, cfg *config.Config) perceptionPatch {
	ctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 20*time.Second)
	defer cancel()

	retention, linksOn := time.Duration(cfg.Frame.MediaRetentionHours)*time.Hour, r.linkParserEnabled(cfg)
	var (
		changedFlag atomic.Bool
		linkResults []*parser.Result
		qrMu        sync.Mutex
		qrURLs      []string
	)
	recordQRURLs := func(found []string) {
		qrMu.Lock()
		for _, u := range found {
			if !slices.Contains(qrURLs, u) {
				qrURLs = append(qrURLs, u)
			}
		}
		qrMu.Unlock()
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	for i := range msg.Parts {
		switch msg.Parts[i].Kind {
		case model.PartImage:
			if msg.Parts[i].SHA256 != "" {
				continue
			}
			g.Go(func() error {
				p := &msg.Parts[i]
				raw := r.fetchInboundImage(gctx, p, int64(cfg.Frame.MaxImageMiB)<<20)
				asset, ext, ok := r.storeImageAsset(gctx, msg.SenderID, raw, retention)
				if !ok {
					return nil
				}
				p.MediaID, p.SHA256, p.MimeType, p.Width, p.Height = asset.MediaID, asset.SHA256, asset.MimeType, asset.Width, asset.Height
				changedFlag.Store(true)
				if linksOn {
					r.decodeAndAnnotateQR(p, raw, cfg, recordQRURLs)
				}
				if cfg.Sticker.AutoCollect && r.mgr.Policy != nil {
					hour := time.Now().In(cfg.Location()).Hour()
					if ok, perr := r.mgr.Policy.EvalAutoCollectSticker(r.ch, policy.PolicyEnv{
						IsGroup: r.ch.IsGroup(), FromBot: msg.FromBot, IsAdmin: cfg.IsAdmin(msg.SenderID),
						IsNight: hour < 7 || hour >= 23, Hour: hour, ImageKB: len(raw) / 1024, Rand: rand.Float64(),
					}); perr == nil && ok {
						r.autoCollectSticker(gctx, cfg, raw, ext)
					}
				}
				return nil
			})
		case model.PartAudio:
			if msg.Parts[i].Transcript != "" || msg.Parts[i].FileID == "" || r.mgr.Transport == nil {
				continue
			}
			g.Go(func() error {
				p := &msg.Parts[i]
				p.ASRStatus = "failed"
				if audioBytes, fname, err := r.mgr.Transport.FetchAudio(gctx, p.FileID, "wav"); err == nil {
					if text, terr := r.mgr.Hub.Transcribe(gctx, fname, audioBytes); terr == nil {
						p.Transcript, p.ASRStatus = text, "ok"
					}
				}
				changedFlag.Store(true)
				return nil
			})
		case model.PartForward:
			if len(msg.Parts[i].Nodes) > 0 || msg.Parts[i].FileID == "" || r.mgr.Transport == nil {
				continue
			}
			g.Go(func() error {
				p := &msg.Parts[i]
				if nodes, ferr := r.mgr.Transport.GetForward(gctx, p.FileID, 20); ferr == nil && len(nodes) > 0 {
					for ni := range nodes {
						if nodes[ni].Kind == model.PartImage && nodes[ni].URL != "" && nodes[ni].SHA256 == "" {
							if fetched, _, ok := r.fetchLinkImagePartWithRaw(gctx, msg.SenderID, nodes[ni].URL, nil, cfg, retention); ok {
								fetched.Text = nodes[ni].Text
								nodes[ni] = fetched
							}
						}
					}
					p.Nodes = nodes
					changedFlag.Store(true)
				}
				return nil
			})
		}
	}

	hasLinkPart := slices.ContainsFunc(msg.Parts, func(p model.Part) bool { return p.Kind == model.PartLink })
	linkTimeout := intSec(cmp.Or(max(cfg.LinkParser.TimeoutSec, 0), 12))
	if linksOn && !hasLinkPart {
		msgForLinks := cloneMessage(*msg)
		g.Go(func() error {
			lCtx, lCancel := context.WithTimeout(gctx, linkTimeout)
			defer lCancel()
			linkResults = r.mgr.Parser.ParseMessageLinks(lCtx, &msgForLinks, cfg.LinkParser.MaxURLsPerMsg)
			return nil
		})
	}
	_ = g.Wait()

	// Decode QR URLs from a pre-cached quoted image if no link was parsed yet.
	if linksOn && len(linkResults) == 0 && len(qrURLs) == 0 && r.mgr.Store != nil && r.mgr.Store.Blobs() != nil && !hasLinkPart {
		for i := range msg.Parts {
			if p := &msg.Parts[i]; p.Kind == model.PartImage && p.SHA256 != "" && p.MimeType != "" {
				if raw, err := os.ReadFile(r.mgr.Store.Blobs().PathFor(p.SHA256, p.MimeType)); err == nil && len(raw) > 0 && r.decodeAndAnnotateQR(p, raw, cfg, recordQRURLs) {
					changedFlag.Store(true)
					break
				}
			}
		}
	}
	if len(qrURLs) > 0 && linksOn {
		lCtx, lCancel := context.WithTimeout(ctx, linkTimeout)
		qrResults := r.mgr.Parser.ParseRawURLs(lCtx, qrURLs, cfg.LinkParser.MaxURLsPerMsg)
		lCancel()
		for _, qrRes := range qrResults {
			if qrRes != nil && (qrRes.CanonicalURL == "" || !slices.ContainsFunc(linkResults, func(ex *parser.Result) bool { return ex != nil && ex.CanonicalURL == qrRes.CanonicalURL })) {
				linkResults = append(linkResults, qrRes)
			}
		}
	}

	changed := changedFlag.Load()
	var parsedLinks []parsedLinkItem
	if len(linkResults) > 0 {
		var linkChanged bool
		parsedLinks, linkChanged = r.attachParsedLinks(ctx, msg, linkResults, cfg, retention)
		changed = changed || linkChanged
	}
	if changed {
		_ = r.mgr.Store.PatchMessageParts(ctx, msg)
	}
	return perceptionPatch{parts: slices.Clone(msg.Parts), changed: changed, parsedLinks: parsedLinks}
}

func (r *Room) fetchInboundImage(ctx context.Context, p *model.Part, maxBytes int64) []byte {
	if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
		var code int
		var err error
		for attempt := range 2 {
			var raw []byte
			if raw, _, code, err = netutil.FetchLimited(ctx, r.mgr.httpBox.Get(), p.URL, maxBytes, nil); err == nil && code < 400 && len(raw) > 0 {
				return raw
			}
			if errors.Is(err, netutil.ErrResponseTooLarge) || (code >= 400 && code < 500) || attempt == 1 || !sleepOrCtx(ctx, 300*time.Millisecond) {
				break
			}
		}
		if errors.Is(err, netutil.ErrResponseTooLarge) {
			r.mgr.Logger.Debug("image perception skipped: oversized", "channel", r.ch, "err", err)
		} else {
			r.mgr.Logger.Warn("image perception fetch failed", "channel", r.ch, "status", code, "err", err)
		}
	}
	if p.FileID != "" && filepath.IsAbs(p.FileID) {
		if data, err := os.ReadFile(p.FileID); err == nil && int64(len(data)) <= maxBytes {
			return data
		}
	}
	return nil
}

func (r *Room) attachParsedLinks(ctx context.Context, msg *model.Message, linkResults []*parser.Result, cfg *config.Config, retention time.Duration) ([]parsedLinkItem, bool) {
	var hasRichCard, hasExistingImg bool
	var cardSummaryText string
	for _, p := range msg.Parts {
		if p.Kind == model.PartCard && strings.TrimSpace(p.Title) != "" {
			hasRichCard = true
			cardSummaryText += " " + strings.TrimSpace(p.Title) + " " + strings.TrimSpace(p.Summary)
		} else if p.Kind == model.PartImage {
			hasExistingImg = true
		}
	}
	isDirectTrigger := msg.MentionedBot || msg.RepliedToBot || !r.ch.IsGroup()
	visionBudget, userNoURL := max(cfg.LinkParser.VisionImages, 0), stripURLsForDedup(msg.TextOnly())

	type visionTask struct {
		linkIdx     int
		isCover, ok bool
		url         string
		headers     map[string]string
		part        model.Part
		raw         []byte
	}
	var parsedLinks []parsedLinkItem
	var vTasks []visionTask
	changed := false

	for _, res := range linkResults {
		maxCompact := 450
		if res.Platform == "bilibili" {
			maxCompact = 700
		}
		compact := res.CompactForContext(maxCompact)
		if compact == "" {
			continue
		}
		if res.Platform == "generic" {
			resSum := strings.TrimSpace(res.Summary)
			if (hasRichCard && ((resSum == "" && strings.TrimSpace(res.Author) == "" && strings.TrimSpace(res.Stats) == "") || cardCoversGenericSummary(cardSummaryText, resSum))) ||
				(userNoURL != "" && ((resSum != "" && cardCoversGenericSummary(userNoURL, resSum)) || (res.Title != "" && cardCoversGenericSummary(userNoURL, res.Title)))) {
				continue
			}
		}
		msg.Parts = append(msg.Parts, model.Part{Kind: model.PartLink, URL: res.CanonicalURL, Title: res.Title, Summary: res.Summary, Text: compact})
		linkIdx := len(parsedLinks)
		parsedLinks = append(parsedLinks, parsedLinkItem{previewText: res.FormatForGroupText(), result: res})
		changed = true

		if !hasExistingImg && len(vTasks) < visionBudget && r.mgr.Store != nil {
			if len(res.Images) > 0 {
				for _, imgAsset := range res.Images[:min(len(res.Images), visionBudget-len(vTasks))] {
					vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isCover: imgAsset.URL == res.CoverURL || res.CoverURL == "", url: imgAsset.URL, headers: imgAsset.Headers})
				}
			} else if res.CoverURL != "" && (isDirectTrigger || !res.HasTranscript) {
				hdrs := res.CoverHeaders
				if len(hdrs) == 0 && res.Platform == "bilibili" {
					hdrs = map[string]string{"Referer": "https://www.bilibili.com/"}
				}
				vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isCover: true, url: res.CoverURL, headers: hdrs})
			}
		}
	}

	if len(vTasks) > 0 {
		vCtx, vCancel := context.WithTimeout(ctx, 3500*time.Millisecond)
		var vg errgroup.Group
		vg.SetLimit(3)
		for i := range vTasks {
			vg.Go(func() error {
				tk := &vTasks[i]
				if part, raw, ok := r.fetchLinkImagePartWithRaw(vCtx, msg.SenderID, tk.url, tk.headers, cfg, retention); ok {
					tk.part, tk.ok = part, true
					if tk.isCover && len(raw) <= 8<<20 {
						tk.raw = raw
					}
				}
				return nil
			})
		}
		_ = vg.Wait()
		vCancel()
		for _, tk := range vTasks {
			if tk.ok {
				msg.Parts = append(msg.Parts, tk.part)
				if len(tk.raw) > 0 && len(parsedLinks[tk.linkIdx].coverBytes) == 0 {
					parsedLinks[tk.linkIdx].coverBytes = tk.raw
				}
			}
		}
	}
	return parsedLinks, changed
}

func (r *Room) fetchLinkImagePartWithRaw(ctx context.Context, senderID, imgURL string, headers map[string]string, cfg *config.Config, retention time.Duration) (model.Part, []byte, bool) {
	if r.mgr.Store == nil || imgURL == "" {
		return model.Part{}, nil, false
	}
	cctx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()
	maxBytes := int64(8 << 20)
	if cfg != nil && cfg.Frame.MaxImageMiB > 0 {
		maxBytes = min(maxBytes, int64(cfg.Frame.MaxImageMiB)<<20)
	}
	var raw []byte
	var err error
	if r.mgr.Parser != nil {
		raw, err = r.mgr.Parser.FetchMedia(cctx, parser.MediaAsset{Kind: parser.MediaImage, URL: imgURL, Headers: headers}, maxBytes)
	} else if data, _, code, ferr := netutil.FetchLimited(cctx, r.mgr.httpBox.Get(), imgURL, maxBytes, headers); ferr == nil && code < 400 {
		raw = data
	}
	if err != nil || len(raw) == 0 {
		return model.Part{}, nil, false
	}
	asset, _, ok := r.storeImageAsset(cctx, senderID, raw, retention)
	if !ok {
		return model.Part{}, nil, false
	}
	return model.Part{
		Kind: model.PartImage, URL: imgURL, MediaID: asset.MediaID,
		SHA256: asset.SHA256, MimeType: asset.MimeType, Width: asset.Width, Height: asset.Height,
	}, raw, true
}

func (r *Room) collectFreshLinks(items []parsedLinkItem, now time.Time, ttl time.Duration) []parsedLinkItem {
	ttl = cmp.Or(max(ttl, 0), 30*time.Minute)
	r.recentLinks.prune(now, ttl)
	var fresh []parsedLinkItem
	for _, it := range items {
		if u := it.result.CanonicalURL; u != "" && !sinceRecent(r.recentLinks[u], now, ttl) {
			fresh = append(fresh, it)
			r.recentLinks.set(u, now, 0, 0)
		}
	}
	return fresh
}

func channelInList(list []string, ch model.ChannelID) bool {
	id, nat, sk := string(ch), ch.NativeID(), ch.ShortKey()
	return slices.ContainsFunc(list, func(s string) bool { return s == id || s == nat || (sk != "" && s == sk) })
}

func (r *Room) autoCollectSticker(ctx context.Context, cfg *config.Config, raw []byte, fallbackExt string) {
	sum := sha256.Sum256(raw)
	hash, pack, ext := hex.EncodeToString(sum[:]), cmp.Or(cfg.Sticker.DefaultPack, "default"), cmp.Or(fallbackExt, ".png")
	if len(raw) >= 4 && string(raw[:4]) == "GIF8" {
		ext = ".gif"
	}
	targetDir, name := filepath.Join(cfg.Sticker.PackDir, pack), hash[:16]+ext
	if os.MkdirAll(targetDir, 0o755) != nil {
		return
	}
	dst := filepath.Join(targetDir, name)
	if _, err := os.Stat(dst); os.IsNotExist(err) {
		_ = os.WriteFile(dst, raw, 0o644)
	}
	_ = r.mgr.Store.UpsertSticker(ctx, model.Sticker{
		StickerID: "stk_" + hash[:12], PackID: pack, SHA256: hash,
		RelPath: filepath.Join(pack, name), Status: "needs_review", CreatedAt: time.Now(),
	}, nil, nil)
}

// --- +1 Repeater & System Triggers ---

func (r *Room) isObservedBotCommand(txt string, now time.Time) bool {
	return r.botCommandPhrases.has(strings.ToLower(strings.TrimSpace(txt)), now, 6*time.Hour)
}

var (
	likelyBotCmdExact    = strings.Fields("fx poly help ping status")
	likelyBotCmdPrefixes = []string{"/", "!", ".", "！", "。", "bn", "poly ", "fx "}
)

func isLikelyBotCommandPhrase(txt string) bool {
	low := strings.ToLower(strings.TrimSpace(txt))
	return low == "" || slices.Contains(likelyBotCmdExact, low) ||
		slices.ContainsFunc(likelyBotCmdPrefixes, func(p string) bool { return strings.HasPrefix(low, p) })
}

func (r *Room) tryPlusOne(ctx context.Context, msg *model.Message, cfg *config.Config) plusOneAction {
	txt, now := strings.TrimSpace(msg.PlainText()), time.Now()
	if runes := []rune(txt); len(runes) < 2 || len(runes) > 24 || strings.Contains(txt, "\n") ||
		isLikelyBotCommandPhrase(txt) || r.isObservedBotCommand(txt, now) || r.isRecentBotPhrase(txt, now) {
		r.plusOnePhrase, r.plusOneUsers = "", make(map[string]struct{})
		return plusOneNone
	}
	if txt != r.plusOnePhrase {
		r.plusOnePhrase, r.plusOneUsers = txt, map[string]struct{}{msg.SenderID: {}}
		return plusOneNone
	}
	r.plusOneUsers[msg.SenderID] = struct{}{}
	if len(r.plusOneUsers) < cfg.Policy.PlusOne.MinUsers || sinceRecent(r.lastPlusOne, now, intSec(cfg.Policy.PlusOne.CooldownSec)) {
		return plusOneNone
	}
	roll := rand.Float64()
	r.plusOnePhrase, r.plusOneUsers = "", make(map[string]struct{})
	if roll < cfg.Policy.PlusOne.RepeatProb {
		r.lastPlusOne = now
		r.pushPending(cloneMessage(*msg))
		if r.mgr.Transport != nil && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 {
			expEpoch, botName, echoText := r.epoch.Load(), r.botDisplayName(cfg), txt
			r.pushPending(model.Message{
				ChannelID: r.ch, SenderID: r.mgr.Transport.SelfID(), SenderName: botName,
				FromBot: true, Parts: []model.Part{{Kind: model.PartText, Text: echoText}}, CreatedAt: now,
			})
			r.mgr.wg.Go(func() {
				if r.stillValid(expEpoch) {
					if pid, err := r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, echoText, transport.SendOptions{}); err == nil {
						r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, model.Part{Kind: model.PartText, Text: echoText})
					}
				}
			})
		}
		return plusOneEcho
	}
	if cfg.Policy.PlusOne.BreakProb > 0 && roll < cfg.Policy.PlusOne.RepeatProb+cfg.Policy.PlusOne.BreakProb {
		r.lastPlusOne = now
		return plusOneBreak
	}
	return plusOneNone
}

func (r *Room) onSystemTrigger(ev model.SystemTriggerEvent) bool {
	if r.isMuted(time.Now()) {
		r.mgr.Logger.Info("skipping scheduled trigger while muted", "channel", r.ch, "schedule_id", ev.ScheduleID)
		return false
	}
	if ev.Kind == "travel" && r.isMentionOnly() {
		r.mgr.Logger.Info("skipping proactive travel trigger in mention-only channel", "channel", r.ch)
		return false
	}
	prefix, trigKind := "[Scheduled Trigger] ", "cron"
	switch ev.Kind {
	case "price_alert":
		prefix = "[Price Alert Trigger] "
	case "travel":
		prefix, trigKind = "[Travel Event] ", "travel"
	}
	trigMsg := model.Message{
		ChannelID: r.ch, SenderID: "system", SenderName: "System",
		Parts: []model.Part{{Kind: model.PartText, Text: prefix + ev.Prompt}}, CreatedAt: ev.CreatedAt,
	}
	r.pushPending(trigMsg)
	r.pendingTrigger = &triggerState{msg: trigMsg, kind: trigKind, enqueuedAt: time.Now(), enqMsgCnt: r.msgCount.Load()}
	return true
}

// --- Turn Execution & Delivery ---

func (r *Room) startTurn(trig triggerState) {
	cfg, startEpoch, now := r.mgr.Config.Get(), r.epoch.Load(), time.Now()
	batch := slices.Clone(r.pendingMsgs)
	if len(batch) == 0 {
		batch = []model.Message{trig.msg}
	}
	r.pendingMsgs = nil
	seenCopy, tailEmojisCopy, lastSegID := maps.Clone(r.seenInSegment), slices.Clone(r.recentTailEmojis), r.lastSegID

	trig.reactAllowed = !(trig.kind == "link" && strings.TrimSpace(cfg.LinkParser.ReactionEmojiID) != "") &&
		!(cfg.Policy.ProactiveCooldownSec > 0 && sinceRecent(r.lastProactiveReact, now, intSec(max(cfg.Policy.ProactiveCooldownSec*15, 1200)))) &&
		!(trig.msg.SenderID != "" && r.lastReactByUser.has(trig.msg.SenderID, now, 45*time.Minute))
	trig.recentReactEmojis = slices.Clone(r.recentReactEmojis)

	turnCtx, cancel := context.WithCancel(r.mgr.shutdownCtx)
	r.turnActive = true
	r.turnBusy.Store(true)
	r.turnPhase.Store(turnPhaseGenerating)
	r.turnCancel, r.turnTriggerKind, r.turnTriggerSender, r.turnEnqueuedAt = cancel, trig.kind, trig.msg.SenderID, trig.enqueuedAt
	if trig.kind == "poke" {
		r.lastPokeReply = now
	}
	r.mgr.wg.Go(func() {
		defer cancel()
		out := r.runTurnWorker(turnCtx, trig, batch, startEpoch, lastSegID, seenCopy, tailEmojisCopy, cfg)
		sendOrStop(r.turnDoneCh, out, r.stopCh, nil)
	})
}

func (r *Room) applyTurnOutcome(out turnOutcome) {
	now := time.Now()
	if out.proactiveActed {
		if out.trig.kind == "link" {
			r.lastLinkProactive = now
		} else {
			r.lastProactive = now
		}
		if out.proactiveReactEmoji != "" {
			r.lastProactiveReact = now
			r.lastReactByUser.set(out.proactiveReactID, now, 64, 2*time.Hour)
			r.recentReactEmojis = appendCapped(r.recentReactEmojis, 3, out.proactiveReactEmoji)
			r.pushSystemNote(fmt.Sprintf("[系统注记: 你刚刚给 %s 的消息贴了一个「%s」QQ表情反应]", cmp.Or(strings.TrimSpace(out.proactiveReactTarget), "群友"), qqEmojiDisplayName(out.proactiveReactEmoji)), now)
		}
	}
	if out.skippedThread {
		r.resetThread()
	}
	if out.segID > 0 {
		if out.segID != r.lastSegID {
			r.lastSegID, r.seenInSegment, r.recentTailEmojis = out.segID, make(map[string]bool), nil
		}
		for _, id := range out.seenMembers {
			r.seenInSegment[id] = true
		}
	}
	if out.committed {
		r.lastBotReplyAt = now
		for _, phrase := range out.botPhrases {
			r.recordRecentBotPhrase(phrase, now)
		}
		if out.tailEmoji != "" {
			r.recentTailEmojis = appendCapped(r.recentTailEmojis, 3, out.tailEmoji)
		} else {
			r.recentTailEmojis = nil
		}
		switch {
		case out.trig.kind == "link":
			r.lastLinkProactive = now
		case out.trig.kind == "poke":
			r.lastPokeReply = now
		case out.trig.proactive || out.trig.kind == "nickname":
			r.lastProactive = now
		}
		if isHumanID(out.trig.msg.SenderID) {
			if r.ch.IsGroup() {
				r.recordRecentBotTurn(out.trig.msg.SenderID, out.advisory, now)
			}
			if isExplicitTriggerKind(out.trig.kind) || out.trig.kind == "thread" {
				if r.threadUserID == out.trig.msg.SenderID && out.trig.kind == "thread" {
					r.threadTurns++
				} else {
					r.threadUserID, r.threadTurns = out.trig.msg.SenderID, 1
				}
				r.threadAdvisory, r.threadAdvisoryDomain, r.threadLastAt = out.advisory, out.advisoryDomain, now
			}
		}
		return
	}
	if len(out.uncommittedBatch) > 0 && r.epoch.Load() == out.epoch {
		r.pendingMsgs = appendCapped(slices.Clone(out.uncommittedBatch), maxPendingMsgs, r.pendingMsgs...)
	}
}

func (r *Room) buildSegmentSnapshot(sctx context.Context, activeMembers []string, cfg *config.Config) (frame.SnapshotInput, error) {
	now := time.Now()
	var snap frame.SnapshotInput
	if r.mgr.Memory != nil {
		var err error
		if snap, err = r.mgr.Memory.BuildSnapshotWithTime(sctx, r.ch, activeMembers, now, cfg.Location()); err != nil {
			return snap, err
		}
	}
	if r.mgr.Travel != nil && r.mgr.Travel.Enabled() {
		snap.TravelStatus = r.mgr.Travel.SnapshotForChannel(sctx, r.ch, now, cfg.Location())
	}
	if selfID, botName := r.selfID(), r.botDisplayName(cfg); selfID != "" {
		snap.BotIdentity = fmt.Sprintf("群内昵称: %s | 你的 QQ 号(ID): %s", botName, selfID)
	} else if botName != "" {
		snap.BotIdentity = fmt.Sprintf("群内昵称: %s", botName)
	}
	return snap, nil
}

func (r *Room) runTurnWorker(ctx context.Context, trig triggerState, batch []model.Message, startEpoch, lastSegID int64, seenInSegment map[string]bool, recentTailEmojis []string, cfg *config.Config) turnOutcome {
	outcome := turnOutcome{epoch: startEpoch, trig: trig, uncommittedBatch: batch}
	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.Logger.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "pre_gen")
		return outcome
	}

	if trig.proactive && r.mgr.Hub != nil {
		decision := r.runProactiveGate(ctx, trig, cfg)
		if decision == "ignore" {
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
					outcome.proactiveActed, outcome.proactiveReactEmoji = true, emoji
					outcome.proactiveReactTarget, outcome.proactiveReactID = trig.msg.SenderName, trig.msg.SenderID
					r.mgr.Logger.Info("proactive gate reacted", "channel", r.ch, "emoji", emoji)
				}
			}
			return outcome
		}
	}

	toolsHash := ""
	if r.mgr.Registry != nil {
		toolsHash = r.mgr.Registry.Hash()
	}
	activeMembers := uniqueSenders(batch)
	seg, closedSeg, err := r.mgr.Frames.EnsureActiveSegmentWithClose(
		ctx, r.ch, startEpoch, frame.ScopeHash(cfg.PersonaHash, toolsHash, cfg.Models.Primary.Model),
		func(sctx context.Context) (frame.SnapshotInput, error) {
			return r.buildSegmentSnapshot(sctx, activeMembers, cfg)
		},
		func(sctx context.Context, closed *store.SegmentRecord) string {
			sumCtx, cancel := context.WithTimeout(sctx, 2*time.Second)
			defer cancel()
			return r.mgr.generateSegmentSummary(sumCtx, closed)
		},
	)
	if err != nil {
		r.mgr.Logger.Error("ensure segment failed", "channel", r.ch, "err", err)
		return outcome
	}
	if closedSeg != nil {
		r.mgr.wg.Go(func() { r.mgr.summarizeClosedSegment(closedSeg) })
	}
	outcome.segID = seg.ID
	if seg.ID != lastSegID {
		seenInSegment, recentTailEmojis = make(map[string]bool, len(activeMembers)), nil
		for _, id := range activeMembers {
			seenInSegment[id] = true
		}
	}

	var newMemberDelta []string
	for _, m := range batch {
		if !m.FromBot && isHumanID(m.SenderID) && m.SenderRole != "ignored_bot" && !seenInSegment[m.SenderID] {
			seenInSegment[m.SenderID] = true
			if r.mgr.Memory != nil {
				if delta := r.mgr.Memory.MemberCardDelta(ctx, r.ch, m.SenderID, m.SenderName); delta != "" {
					newMemberDelta = append(newMemberDelta, delta)
				}
			}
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

	var advisoryDomain AdvisoryDomain
	if cfg.Policy.Advisory.IsEnabled() {
		advisoryDomain = DetectAdvisoryDomainWithPrev(trig.msg.TextOnly(), trig.kind, trig.inAdvisoryThread, trig.advisoryDomain)
		for _, em := range trig.extraTriggers {
			if advisoryDomain == AdvisoryDomainNone {
				advisoryDomain = DetectAdvisoryDomainWithPrev(em.TextOnly(), trig.kind, false, AdvisoryDomainNone)
			}
		}
	}
	advisoryMode := advisoryDomain != AdvisoryDomainNone
	outcome.advisory, outcome.advisoryDomain = advisoryMode, advisoryDomain

	turnIn := agent.TurnInput{
		ChannelID: r.ch, Epoch: startEpoch, Segment: seg, PersonaText: cfg.PersonaText,
		UserPayload: userPayload, EphemeralHint: buildEphemeralHint(trig, advisoryDomain),
		SenderID: trig.msg.SenderID, SenderName: trig.msg.SenderName, IsAdmin: cfg.IsAdmin(trig.msg.SenderID),
		TriggerMsgID: trig.msg.PlatformMsgID, TriggerKind: trig.kind, AdvisoryMode: advisoryMode,
	}
	if advisoryMode {
		adv := cfg.Policy.Advisory
		turnIn.ReasoningEffort, turnIn.ThinkingType, turnIn.MaxToolIterations = adv.ReasoningEffort, adv.ThinkingType, adv.MaxToolIterations
		turnIn.Temperature, turnIn.TopP, turnIn.PresencePenalty, turnIn.FrequencyPenalty = adv.Temperature, adv.TopP, adv.PresencePenalty, adv.FrequencyPenalty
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
		return outcome
	}

	if out.Skipped && out.Text == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" {
		r.mgr.Logger.Info("turn skipped gracefully",
			"channel", r.ch, "trigger", trig.kind, "solo_monologue", trig.soloMonologue, "seg_id", seg.ID,
			"prompt_tok", out.Stats.PromptTokens, "cached_tok", out.Stats.CachedTokens, "latency_ms", out.Stats.TotalLatencyMs,
		)
		if seg.ID != lastSegID && r.mgr.Store != nil {
			if deleted, _ := r.mgr.Store.DeleteEmptySegment(ctx, r.ch, seg.ID); deleted {
				outcome.segID = lastSegID
			}
		}
		outcome.skippedThread = trig.kind == "thread"
		outcome.proactiveActed = trig.proactive || trig.kind == "nickname"
		return outcome
	}

	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.Logger.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "post_gen",
			"new_msgs", int(r.msgCount.Load()-trig.enqMsgCnt))
		return outcome
	}

	cleanOutText := SanitizeReplyMarkdown(out.Text)
	if !advisoryMode && cleanOutText != "" {
		cleanOutText = stripRepeatedTailEmoji(cleanOutText, recentTailEmojis)
	}
	outcome.tailEmoji = extractTrailingEmoji(cleanOutText)
	if cleanOutText != out.Text && len(out.NewFrames) > 0 && out.NewFrames[len(out.NewFrames)-1].Role == "assistant" {
		if cleanOutText != "" {
			out.NewFrames[len(out.NewFrames)-1].Text = cleanOutText
		} else if out.StickerIntent != "" {
			out.NewFrames[len(out.NewFrames)-1].Text = "[[sticker: " + out.StickerIntent + "]]"
		}
	}
	if cleanOutText == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" {
		r.mgr.Logger.Warn("dropped empty reply after output sanitization", "channel", r.ch, "trigger", trig.kind)
		return outcome
	}

	bubblePolicy := cfg.Policy
	if trig.soloMonologue && !advisoryMode {
		bubblePolicy.MaxReplyBubbles = 1
	}
	var forwardLead string
	var forwardNodeTexts []string
	fwdMin := cfg.Policy.Advisory.ForwardMinChars
	if len(out.DirectMedia) > 0 && fwdMin > 0 {
		fwdMin = max(fwdMin*2, 700)
	}
	cleanRuneLen := len([]rune(strings.TrimSpace(cleanOutText)))
	if r.ch.IsGroup() && fwdMin > 0 && ((advisoryMode && cleanRuneLen >= fwdMin) ||
		(!advisoryMode && len(out.DirectMedia) == 0 && cleanRuneLen >= max(fwdMin+170, 550) && IsStructuredReply(cleanOutText))) {
		if lead, fnodes := BuildForwardGuide(cleanOutText, r.botDisplayName(cfg), r.selfID()); len(fnodes) >= 2 {
			forwardLead = lead
			for _, fn := range fnodes {
				forwardNodeTexts = append(forwardNodeTexts, fn.Text)
			}
		}
	}

	replyTo, mentionUser := SmartReplyDecoration(trig, int(r.msgCount.Load()-trig.enqMsgCnt), cfg.Policy)
	pokeAfter := !trig.soloMonologue && !r.isMentionOnly() && cfg.Policy.Poke.Mode != "ignore" &&
		cfg.Policy.Poke.AfterReplyProb > 0 && isHumanID(trig.msg.SenderID) && cleanRuneLen > 0 &&
		(cfg.Policy.Poke.AfterReplyMaxChars <= 0 || cleanRuneLen <= cfg.Policy.Poke.AfterReplyMaxChars) &&
		rand.Float64() < cfg.Policy.Poke.AfterReplyProb

	plan := model.TurnPlan{
		ChannelID: r.ch, Epoch: startEpoch, SegmentID: seg.ID,
		TriggerMsgID: trig.msg.PlatformMsgID, TriggerUserID: trig.msg.SenderID, TriggerKind: trig.kind,
		Advisory: advisoryMode, RawText: cleanOutText, Bubbles: FormatBubblesWithMode(cleanOutText, bubblePolicy, advisoryMode),
		ForwardLead: forwardLead, ForwardNodes: forwardNodeTexts, DirectMedia: out.DirectMedia,
		StickerIntent: out.StickerIntent, ReplyToMsgID: replyTo, MentionUserID: mentionUser, PokeAfterReply: pokeAfter,
	}
	if !r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseDelivering) || ctx.Err() != nil {
		return outcome
	}
	if r.deliverPlan(ctx, seg, plan, out.NewFrames, out.TrimUpToIndex, out.ContentFilterRecovered, out.Stats, trig, cfg) {
		outcome.committed, outcome.uncommittedBatch, outcome.botPhrases = true, nil, plan.Bubbles
	}
	return outcome
}

func (r *Room) deliverPlan(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config) bool {
	delID, _ := r.mgr.Store.CreateDelivery(ctx, plan)
	var sent []model.SentItem
	var deliveryErr error
	status, stickerDispatched := model.DeliverySent, false

	addSent := func(kind, pid, text, mediaID string) {
		sent = append(sent, model.SentItem{Kind: kind, PlatformMsgID: pid, Text: text, MediaID: mediaID, SentAt: time.Now().UnixMilli()})
	}
	classifyErr := func(err error) model.DeliveryStatus {
		if errors.Is(err, transport.ErrRiskMuted) {
			return model.DeliveryAbortedRisk
		}
		if len(sent) > 0 {
			return model.DeliveryPartial
		}
		return model.DeliveryFailed
	}
	waitReady := func(delay time.Duration) bool {
		if delay > 0 && !sleepOrCtx(ctx, delay) {
			status = model.DeliveryPartial
			if r.epoch.Load() != plan.Epoch {
				status = model.DeliveryAbortedEpoch
			}
			return false
		}
		if r.epoch.Load() != plan.Epoch {
			status = model.DeliveryAbortedEpoch
			return false
		}
		_ = r.ensureSlot(ctx, cfg)
		return true
	}

	if r.mgr.Transport != nil {
		_ = r.mgr.Store.UpdateDelivery(ctx, delID, model.DeliverySending, nil)
		botName, selfID, maxPerMin := r.botDisplayName(cfg), r.mgr.Transport.SelfID(), cfg.Policy.MaxMsgsPerMin
		firstOpts := transport.SendOptions{ReplyToMsgID: plan.ReplyToMsgID, MentionUserID: plan.MentionUserID}

		if r.ch.IsGroup() && maxPerMin > 0 {
			rem, needed := r.outboundRemaining(time.Now(), maxPerMin), len(plan.Bubbles)+len(plan.DirectMedia)
			if len(plan.Bubbles) > 1 && rem <= needed {
				plan.Bubbles = []string{strings.Join(plan.Bubbles, "\n")}
				r.mgr.Logger.Info("collapsed bubbles for rate-limit headroom", "channel", r.ch, "remaining", rem, "needed", needed)
			}
			if rem <= 0 {
				_ = r.ensureSlot(ctx, cfg)
			}
		}

		// 1. Send merged-forward guide card or plain text bubbles.
		forwardDelivered := false
		if len(plan.ForwardNodes) >= 2 && r.epoch.Load() == plan.Epoch {
			_ = r.ensureSlot(ctx, cfg)
			fnodes := make([]transport.ForwardNode, len(plan.ForwardNodes))
			for i, txt := range plan.ForwardNodes {
				fnodes[i] = transport.ForwardNode{SenderID: selfID, SenderName: botName, Text: txt}
			}
			fpid, ferr := r.sendOutbound(ctx, cfg, 0, func(sctx context.Context) (string, error) {
				return r.mgr.Transport.SendForward(sctx, r.ch, fnodes, ExtractGuideTitle(plan.RawText, botName))
			})
			switch {
			case ferr == nil:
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
			case errors.Is(ferr, transport.ErrRiskMuted):
				deliveryErr, status, forwardDelivered = ferr, model.DeliveryAbortedRisk, true
			default:
				r.mgr.Logger.Warn("forward guide delivery failed, falling back to plain bubbles", "channel", r.ch, "err", ferr)
			}
		}

		if !forwardDelivered {
			for i, b := range plan.Bubbles {
				delay, opts := time.Duration(0), firstOpts
				if i > 0 {
					delay, opts = bubbleDelay(b, cfg.Policy.BubbleTypingDelayMax), transport.SendOptions{}
				}
				if !waitReady(delay) {
					break
				}
				pid, err := r.sendText(ctx, cfg, 0, b, opts)
				if err != nil {
					deliveryErr, status = err, classifyErr(err)
					break
				}
				addSent("text", pid, b, "")
				r.recordBotMessage(ctx, pid, botName, model.Part{Kind: model.PartText, Text: b})
			}
		}

		// 2. Send DirectMedia (e.g. PNG charts) if text succeeded.
		if status == model.DeliverySent {
			retention := time.Duration(cfg.Frame.MediaRetentionHours) * time.Hour
			for di, dm := range plan.DirectMedia {
				var delay time.Duration
				if len(sent) > 0 || di > 0 {
					delay = 400 * time.Millisecond
				}
				if !waitReady(delay) {
					break
				}
				pid, err := r.sendImage(ctx, cfg, 0, dm.Data, dm.MimeType, transport.SendOptions{})
				if err != nil {
					deliveryErr, status = err, classifyErr(err)
					break
				}
				mediaID, sha, mime := dm.MediaID, dm.SHA256, dm.MimeType
				if mediaID == "" {
					if asset, _, ok := r.storeImageAsset(ctx, selfID, dm.Data, retention); ok {
						mediaID, sha, mime = asset.MediaID, asset.SHA256, asset.MimeType
					}
				}
				addSent("image", pid, "", mediaID)
				r.recordBotMessage(ctx, pid, botName, model.Part{Kind: model.PartImage, MediaID: mediaID, SHA256: sha, MimeType: mime, Text: dm.Caption})
			}
		}

		// 3. Reaction sticker: synchronous on sticker-only turns, zero-latency post-ACK async otherwise.
		stickerOnly := len(plan.Bubbles) == 0 && len(plan.DirectMedia) == 0 && len(plan.ForwardNodes) < 2
		if status == model.DeliverySent && plan.StickerIntent != "" && r.mgr.Stickers != nil &&
			(!r.ch.IsGroup() || stickerOnly || r.outboundRemaining(time.Now(), maxPerMin) >= 2) {
			ctxQ := trig.msg.PlainText() + " -> " + plan.RawText
			if stickerOnly {
				sCtx, sCancel := context.WithTimeout(ctx, 6*time.Second)
				hit, serr := r.mgr.Stickers.PickOne(sCtx, sticker.SearchOptions{ChannelID: r.ch, Query: plan.StickerIntent, ContextQuery: ctxQ})
				sCancel()
				switch {
				case serr != nil || hit == nil:
					deliveryErr, status = cmp.Or(serr, errors.New("sticker: no matching sticker found")), model.DeliveryFailed
				case !waitReady(0):
				default:
					raw, err := r.mgr.Stickers.ReadStickerFile(hit.Sticker)
					if err == nil {
						var pid string
						if pid, err = r.sendStickerImage(ctx, cfg, hit.Sticker, raw, plan.StickerIntent, botName, 12*time.Second); err == nil {
							_ = r.mgr.Store.RecordStickerUse(ctx, r.ch, hit.Sticker.StickerID)
							addSent("sticker", pid, "[sticker:"+hit.Sticker.StickerID+"]", "")
						}
					}
					if err != nil {
						deliveryErr, status = err, classifyErr(err)
					}
				}
			} else {
				stickerDispatched = true
				hasPrecedingText := strings.TrimSpace(plan.RawText) != ""
				r.dispatchStickerAsync(plan.Epoch, plan.StickerIntent, ctxQ, cfg, func(sctx context.Context) (bool, error) {
					if !hasPrecedingText {
						return true, nil
					}
					if !sleepOrCtx(sctx, secDur(0.35+rand.Float64()*0.65)) {
						return false, sctx.Err()
					}
					if r.epoch.Load() != plan.Epoch {
						return false, context.Canceled
					}
					return !r.ch.IsGroup() || maxPerMin <= 0 || r.outboundRemaining(time.Now(), maxPerMin) > 0, nil
				})
			}
		}

		// 4. Optional playful poke after concise reply.
		if status == model.DeliverySent && plan.PokeAfterReply && plan.TriggerUserID != "" {
			r.schedulePoke(plan.TriggerUserID, cmp.Or(secDur(max(cfg.Policy.Poke.AfterReplyDelaySec, 0)), 500*time.Millisecond), plan.Epoch)
		}
	}

	_ = r.mgr.Store.UpdateDelivery(ctx, delID, status, sent)
	if status == model.DeliverySent && r.consecRiskHits.Load() > 0 && r.lastRiskAtNano.Load() > 0 && time.Since(time.Unix(0, r.lastRiskAtNano.Load())) > 5*time.Minute {
		r.consecRiskHits.Store(0)
	}
	r.logTurnDelivered(seg.ID, trig.kind, plan, status, stats, len(sent), deliveryErr)

	// Invariant (SPEC §3): ONLY delivered turns enter the FrozenFrame timeline and commit deferred trims.
	if len(sent) == 0 && !stickerDispatched && r.mgr.Transport != nil {
		return false
	}
	if contentFilterRecovered {
		r.closeActiveSegment(ctx, seg.ID)
		r.mgr.Logger.Warn("rotated poisoned segment after content-filter recovery", "channel", r.ch, "segment", seg.ID)
		return true
	}
	if status != model.DeliverySent && len(newFrames) > 0 && newFrames[len(newFrames)-1].Role == "assistant" {
		var parts []string
		for _, s := range sent {
			if s.Text != "" {
				parts = append(parts, s.Text)
			}
		}
		newFrames[len(newFrames)-1].Text = strings.Join(parts, "\n")
	}
	_ = r.mgr.Frames.AppendFrozenFramesWithTrim(ctx, seg, trimUpToIdx, newFrames...)
	return true
}

func (r *Room) logTurnDelivered(segID int64, trigKind string, plan model.TurnPlan, status model.DeliveryStatus, stats agent.TurnStats, sentCount int, deliveryErr error) {
	hitPct := 0.0
	if stats.PromptTokens > 0 {
		hitPct = float64(stats.CachedTokens) * 100.0 / float64(stats.PromptTokens)
	}
	args := []any{
		"channel", r.ch, "seg_id", segID, "trigger", trigKind, "advisory", plan.Advisory, "status", status,
		"model", stats.ModelUsed, "fallback", stats.FallbackUsed, "iters", stats.Iterations,
		"tools", strings.Join(stats.ToolNames, ","), "prompt_tok", stats.PromptTokens, "cached_tok", stats.CachedTokens,
		"cache_hit_pct", fmt.Sprintf("%.1f%%", hitPct), "comp_tok", stats.CompletionTokens, "latency_ms", stats.TotalLatencyMs,
		"bubbles", sentCount, "forward", len(plan.ForwardNodes) >= 2, "sticker", plan.StickerIntent != "",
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

// --- Prompts, Proactive Gate & Segment Summarization ---

var directTriggerHints = map[string]string{
	"plus_one_break": "[提示: 多名群友正在刷屏复读同一句话（并不是在抄你的话），用一句简短俏皮的话自然打断复读队列即可（1~15字）。]",
	"poke_bystander": "[提示: 这是群友之间互戳，不是戳你；觉得有节目效果就随口吃瓜调侃一句，没必要接就回复 [[skip]]。]",
	"recall_gossip":  "[提示: 群友刚秒撤回了一条消息，顺口吃瓜调侃一句（1~12字，别原封不动复述敏感或隐私内容），没意思就直接输出 [[skip]]。]",
	"link":           "[提示: 系统已将这条链接的解析预览（文字/卡片/图文或视频）发到群里了，不要重复复读标题和播放量等基础信息；只按你的性格顺口吐槽、接梗或补一句有意思的点评，觉得解析本身已经够清楚、没必要再补话就直接输出 [[skip]]。]",
}

func buildEphemeralHint(trig triggerState, advisoryDomain AdvisoryDomain) string {
	advisoryMode := advisoryDomain != AdvisoryDomainNone
	var hint string
	switch {
	case trig.soloMonologue && !advisoryMode:
		hint = "[提示: 过去几分钟里你已经连续和同一位群友刷了好几轮闲聊，为避免霸屏惹烦其他群友，本轮务必极简冷处理（1~6字收尾，或仅发一个表情包；若是反复表白/调戏/连戳则直接输出 [[skip]] 闭嘴），绝不要分多条刷屏或陪演戏。]"
	case directTriggerHints[trig.kind] != "":
		hint = directTriggerHints[trig.kind]
	case trig.kind == "nickname" && !advisoryMode:
		hint = "[提示: 群友提到了你的昵称；若是在叫你或调侃你就自然短句接一句，若只是在和别人第三人称顺带提到你、或带抱怨嫌烦语气，直接输出 [[skip]] 闭嘴。]"
	case trig.kind == "proactive" && !advisoryMode:
		hint = "[提示: 你正在主动插话（没人点名你），务必极简轻松（最多1条短句，3~18字），只接明显好玩/有梗的点；绝不要说教、挑衅拱火，也不要抢答别人明显在问其他群友或吐槽发泄的话，觉得插嘴多余就直接输出 [[skip]]。]"
	case advisoryDomain == AdvisoryDomainTravel:
		hint = "[提示: 群友在认真问旅游/出行/酒店/美食/航旅攻略，切入“嘴硬但真懂行的旅行老哥”模式：1) 先注意对方群名片或上下文里的常驻地、出发日期、航班车次和预算；2) 先并发核验：做海外/长线/多日路线或片区选址时，并发调 kb_search（拿地理片区、经典动线骨架与人文深度）和 web_search_prime(content_size=\"high\", search_recency_filter=\"oneYear\")（核验今年最新营业状态、价格、预约、闭馆日与签证退税新政，绝不照搬旧书价格或过时店名），需要未来天气/日落调 weather，需要外币换算调 quote，顺手可用 recall(mode=\"memory\"或\"raw\", query=\"目的地\") 翻本群群友近期去过的实测经验；3) 先甩结论，按地理分区排顺路动线不折返跑，落到具体片区/地铁站或店名，补1~2条实战避坑，查不到实时房价舱位就坦诚说明并给查价动作绝不瞎编；4) 多日行程或酒店对比可直接用 compute 的 chart.card/chart.table 出图，正文保持高密度纯文本分段，不要写 Markdown #/** 符号和 AI 客服腔。]"
	case advisoryMode:
		hint = "[提示: 群友在认真问攻略/建议/研判，切入“嘴硬但真懂行的群友”模式：先给结论、给带取舍条件的方案、补1~2条实战避坑（涉及时效价格/财报/版本/新规先并发查证再答）；做多款参数横评或多日行程表可直接用 compute 的 chart.table/chart.card 出图，正文保持高密度纯文本分段，不要写 Markdown #/** 符号和 AI 客服腔。]"
	case trig.kind == "thread" && !hasRichMediaPart(trig.msg) && len([]rune(strings.TrimSpace(trig.msg.TextOnly()))) <= 6:
		hint = "[提示: 这是续聊且对方回复很简短，若已自然收尾可直接输出 [[skip]] 闭嘴，或只输出 [[sticker: 情绪]] 纯发表情包，不必硬接文字。]"
	}
	if len(trig.extraTriggers) > 0 {
		return strings.TrimPrefix(hint+"\n[提示: 本轮有两位及以上群友同时找你（均列在 [当前触发消息] 中），请顺手分别简短回应各自的问题，别漏掉前一位。]", "\n")
	}
	return hint
}

func (r *Room) isStale(trig triggerState, cfg *config.Config) bool {
	if !trig.proactive {
		return false
	}
	hour := time.Now().In(cfg.Location()).Hour()
	drop, err := r.mgr.Policy.EvalDropStale(r.ch, policy.PolicyEnv{
		IsGroup: r.ch.IsGroup(), IsNight: hour < 7 || hour >= 23, Hour: hour,
		Proactive: true, NewMsgs: int(r.msgCount.Load() - trig.enqMsgCnt), WaitSec: time.Since(trig.enqueuedAt).Seconds(),
	})
	return err == nil && drop
}

func buildProactiveGatePrompt(botName string, isLink, reactAllowed bool, recentReacts []string) string {
	intro, ignoreRule, replyRule := "正在潜水看群聊，判断对最新消息怎么反应（默认潜水、宁缺毋滥、别频繁贴表情骚扰群友）：",
		"默认首选！普通灌水、常规闲聊、日常吐槽、技术排错、行情播报、别人正在互聊或你刚发过言，保持潜水。",
		"当真的有极佳接梗/吐槽/反击点，或大家聊得很热且你顺口接一句 2~10 字短评很自然时选择（不要打断别人明显在 @ 别人的对话）。"
	reactRule := "仅在极少数真正爆笑、超级吃瓜反转或晒出惊艳好东西、不必打字但贴一个极贴切的 QQ 表情恰到好处时才选！普通发言绝不要乱贴，更不要对普通技术/生活碎碎念乱贴 357(裂开)。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n271(吃瓜), 179(doge/狗头), 76(赞), 66(爱心), 319(比心), 357(裂开，仅明显翻车/惨案时偶尔用), 182(笑哭，仅真正爆笑时偶尔用)"
	if isLink {
		intro = "正在看群聊。群友刚发了一条链接，系统已将纯文本解析发到群里，判断你本人要不要顺手再接一句（默认保持潜水 ignore）："
		ignoreRule = "默认首选！解析文本本身已经够清楚了，没必要额外多嘴，保持潜水。"
		replyRule = "仅当这个内容真的很有梗/反转/引起你强烈吐槽欲时，按你的性格顺口接一句短评（不要为了回复而回复）。"
		reactRule = "极少数真正戳中笑点或吃瓜点、但不必打字时，贴一个贴合语境的 QQ 表情表态（避免机械重复 182）。\n\n若选 \"react\"，emoji_id 必须从以下数字 ID 中选一个：\n76(赞), 66(爱心), 182(笑哭), 179(doge/狗头), 271(吃瓜), 357(裂开，仅明显翻车/惨案时用), 181(戳一戳), 319(比心)"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "你是群友“%s”，%s\n- \"ignore\"：%s\n- \"reply\"：%s\n", botName, intro, ignoreRule, replyRule)
	if reactAllowed {
		b.WriteString("- \"react\"：" + reactRule)
		if !isLink && len(recentReacts) > 0 {
			b.WriteString("\n近期本群刚贴过的表情ID（绝不要重复使用最近用过的ID，尤其禁止连续刷 182）：" + strings.Join(recentReacts, ", "))
		}
		b.WriteString("\n\n只输出严格 JSON：{\"action\":\"reply\"|\"react\"|\"ignore\",\"emoji_id\":\"数字ID或空字符串\"}")
	} else {
		b.WriteString("\n只输出严格 JSON：{\"action\":\"reply\"|\"ignore\",\"emoji_id\":\"\"}")
	}
	return b.String()
}

func (r *Room) runProactiveGate(ctx context.Context, trig triggerState, cfg *config.Config) string {
	recent, _ := r.mgr.Store.RecentMessages(ctx, r.ch, 20)
	budget, botName := cmp.Or(max(cfg.Policy.GateTokenBudget, 0), 4096), r.botDisplayName(cfg)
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
	res, err := infer.ChatJSON[struct {
		Action  string `json:"action"`
		EmojiID string `json:"emoji_id"`
	}](ctx, r.mgr.Hub, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: buildProactiveGatePrompt(botName, trig.kind == "link", trig.reactAllowed, trig.recentReactEmojis)},
			{Role: "user", Content: strings.Join(lines, "\n")},
		},
		MaxTokens:          128,
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err != nil {
		return "ignore"
	}
	switch strings.ToLower(strings.TrimSpace(res.Action)) {
	case "reply":
		return "reply"
	case "react":
		if eid := normalizeQQEmojiID(res.EmojiID); eid != "" {
			return "react:" + eid
		}
	}
	return "ignore"
}

func (m *Manager) generateSegmentSummary(ctx context.Context, seg *store.SegmentRecord) string {
	if seg == nil || m.Hub == nil || m.Store == nil {
		return ""
	}
	frames, err := m.Store.ListFrames(ctx, seg.ID)
	if err != nil || len(frames) == 0 {
		return ""
	}
	var lines []string
	for _, f := range frames {
		var p frame.StoredFramePayload
		if json.Unmarshal([]byte(f.PayloadJSON), &p) == nil && p.Text != "" {
			if cleaned := stripRuntimeHintLines(p.Text); cleaned != "" {
				lines = append(lines, f.Role+": "+cleaned)
			}
		}
	}
	if len(lines) == 0 {
		return ""
	}
	resp, err := m.Hub.Chat(ctx, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: "用简体中文简明概括这段已结束群聊的脉络与未完结话题（不超过120字），纯文本不要Markdown标题或列表；若涉及粗俗、色情、敏感或争吵细节，必须中性脱敏概括（如“聊了成人玩笑”），绝不复述露骨词汇、脏话或直接照抄原聊天记录。绝对不要输出 [[skip]] 或任何控制标签。"},
			{Role: "user", Content: strings.Join(lines, "\n")},
		},
		MaxTokens:          256,
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err != nil {
		return ""
	}
	summary := strings.TrimSpace(resp.Content)
	if summary == "" || util.ContainsAny(strings.ToLower(summary), "[[skip]]", "[[sticker:") ||
		strings.HasPrefix(summary, "user: [") || (strings.HasPrefix(summary, "[") && strings.Contains(summary, "]: ")) {
		return ""
	}
	return summary
}

func stripRuntimeHintLines(s string) string {
	if !util.ContainsAny(s, "[提示:", "[系统注记:", "[其他Bot]") {
		return strings.TrimSpace(s)
	}
	var kept []string
	for _, line := range strings.Split(s, "\n") {
		if tr := strings.TrimSpace(line); !strings.HasPrefix(tr, "[提示:") && !strings.HasPrefix(tr, "[系统注记:") && !strings.Contains(tr, "] [其他Bot] ") {
			kept = append(kept, line)
		}
	}
	return strings.TrimSpace(strings.Join(kept, "\n"))
}

func (m *Manager) summarizeClosedSegment(seg *store.SegmentRecord) {
	if strings.TrimSpace(seg.SummaryText) == "" {
		sumCtx, cancel := context.WithTimeout(m.shutdownCtx, 45*time.Second)
		if summary := m.generateSegmentSummary(sumCtx, seg); summary != "" {
			_ = m.Store.CloseSegment(sumCtx, seg.ID, summary)
		}
		cancel()
	}
	if m.Memory == nil || m.shutdownCtx.Err() != nil {
		return
	}
	role, distillTimeout := "fast", 60*time.Second
	if cfg := m.Config.Get(); cfg != nil && cfg.Models.Distill.IsEnabled() && (m.Hub == nil || !m.Hub.IsCircuitOpen("distill")) {
		role, distillTimeout = "distill", intSec(cmp.Or(max(cfg.Models.Distill.TimeoutSec, 0), 180))
	}
	endTS := seg.LastActiveAt
	if endTS.Before(seg.CreatedAt) {
		endTS = time.Now()
	}
	fetchCtx, fetchCancel := context.WithTimeout(m.shutdownCtx, 15*time.Second)
	segMsgs, merr := m.Store.MessagesInRange(fetchCtx, seg.ChannelID, seg.CreatedAt.Add(-time.Minute), endTS.Add(time.Minute), 200)
	fetchCancel()
	if merr != nil || len(segMsgs) < 3 {
		return
	}
	runDistill := func(r string, timeout time.Duration) error {
		dCtx, cancel := context.WithTimeout(m.shutdownCtx, timeout)
		defer cancel()
		_, err := m.Memory.DistillWindow(dCtx, seg.ChannelID, segMsgs, r)
		return err
	}
	if derr := runDistill(role, distillTimeout); derr != nil {
		if role == "distill" && m.shutdownCtx.Err() == nil {
			if fbErr := runDistill("fast", 60*time.Second); fbErr == nil {
				m.Logger.Info("online segment distill fell back to fast", "channel", seg.ChannelID, "segment", seg.ID, "distill_err", derr)
				return
			} else {
				derr = fmt.Errorf("distill: %w; fast fallback: %v", derr, fbErr)
			}
		}
		m.Logger.Warn("online segment distill failed", "channel", seg.ChannelID, "segment", seg.ID, "role", role, "err", derr)
	}
}

// --- Identity, Member Enrichment & Solo/Reaction/Phrase Hygiene ---

func (r *Room) selfID() string {
	if r.mgr.Transport != nil {
		if id := strings.TrimSpace(r.mgr.Transport.SelfID()); id != "" {
			return id
		}
	}
	if _, botID, _, _, ok := model.ParseChannelID(r.ch); ok {
		return strings.TrimSpace(botID)
	}
	return ""
}

func (r *Room) botDisplayName(cfg *config.Config) string {
	if cfg != nil {
		for _, n := range cfg.Policy.Nicknames {
			if t := strings.TrimSpace(n); t != "" {
				return t
			}
		}
	}
	return "fatfish"
}

func (r *Room) lookupMemberName(ctx context.Context, memberID string) string {
	if memberID == "" {
		return ""
	}
	if item, ok := r.memberCache[memberID]; ok && item.displayName != "" {
		return item.displayName
	}
	if name, err := r.mgr.Store.GetMemberName(ctx, r.ch, memberID); err == nil && name != "" {
		r.memberCache[memberID] = memberCacheItem{displayName: name}
		return name
	}
	return ""
}

func (r *Room) enrichInboundEvent(ctx context.Context, msg *model.Message) {
	if r.mgr.Store == nil || msg == nil {
		return
	}
	if msg.SenderName == "" || msg.SenderName == msg.SenderID {
		msg.SenderName = cmp.Or(r.lookupMemberName(ctx, msg.SenderID), msg.SenderName)
	}
	for i := range msg.Parts {
		p := &msg.Parts[i]
		switch p.Kind {
		case model.PartPoke:
			if msg.PokedBot {
				p.Text = "[戳了你]"
			} else if target := cmp.Or(r.lookupMemberName(ctx, p.TargetID), p.TargetID); target != "" {
				p.Text = fmt.Sprintf("[戳了 %s]", target)
			} else {
				p.Text = "[戳了别人]"
			}
		case model.PartMention:
			if tName := r.lookupMemberName(ctx, p.TargetID); tName != "" && tName != p.TargetID {
				p.Text = fmt.Sprintf("@%s(%s)", tName, p.TargetID)
			}
		case model.PartNotice:
			if p.RefMsgID != "" {
				if recalled, err := r.mgr.Store.GetMessageByPlatformID(ctx, r.ch, p.RefMsgID); err == nil && recalled != nil {
					if txt := strings.TrimSpace(recalled.PlainText()); txt != "" {
						p.Text = fmt.Sprintf("[撤回了刚才的消息: %q]", util.ClipRunes(txt, 43))
					}
				}
			}
		}
	}
}

func (r *Room) countRecentSoloTurns(userID string, now time.Time) int {
	if !isHumanID(userID) {
		return 0
	}
	r.recentBotTurns = pruneWindow(r.recentBotTurns, now.Add(-3*time.Minute), func(s botTurnStamp) time.Time { return s.at })
	streak := 0
	for i := len(r.recentBotTurns) - 1; i >= 0; i-- {
		if st := r.recentBotTurns[i]; st.advisory || st.userID != userID {
			break
		}
		streak++
	}
	return streak
}

func (r *Room) recordRecentBotTurn(userID string, advisory bool, now time.Time) {
	if isHumanID(userID) {
		r.recentBotTurns = appendCapped(pruneWindow(r.recentBotTurns, now.Add(-3*time.Minute), func(s botTurnStamp) time.Time { return s.at }), 16, botTurnStamp{userID: userID, at: now, advisory: advisory})
	}
}

func (r *Room) recordRecentBotPhrase(phrase string, now time.Time) {
	r.recentBotPhrases.set(strings.ToLower(strings.TrimSpace(phrase)), now, 32, 3*time.Minute)
}

func (r *Room) isRecentBotPhrase(phrase string, now time.Time) bool {
	return r.recentBotPhrases.has(strings.ToLower(strings.TrimSpace(phrase)), now, 2*time.Minute)
}

func (r *Room) maybeSupersedeInFlightTurn(senderID, newTrigKind string, now time.Time) {
	if !r.turnActive || r.turnCancel == nil || senderID == "" || r.turnTriggerSender != senderID ||
		(newTrigKind != "mention" && newTrigKind != "reply") {
		return
	}
	supersedeImplicit := r.turnTriggerKind == "thread" || r.turnTriggerKind == "proactive"
	supersedeRapidExplicit := (r.turnTriggerKind == "mention" || r.turnTriggerKind == "reply") &&
		sinceRecent(r.turnEnqueuedAt, now, 10*time.Second) && r.turnSuperseded < 1
	if (supersedeImplicit || supersedeRapidExplicit) && r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseCancelling) {
		if supersedeRapidExplicit {
			r.turnSuperseded++
		}
		r.turnCancel()
	}
}

func (r *Room) dispatchLightPokeResponse(msg *model.Message, cfg *config.Config) {
	if r.mgr.Transport == nil || msg == nil {
		return
	}
	expEpoch, now := r.epoch.Load(), time.Now()
	if r.mgr.Stickers != nil && cfg.Sticker.Enabled && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 && rand.Float64() < 0.65 {
		intents := []string{"无语叹气 别戳了", "气鼓鼓 哈气", "摊手摆烂 懒得理你", "暗中观察 嫌弃"}
		r.dispatchStickerAsync(expEpoch, intents[rand.Intn(len(intents))], "[戳了你]", cfg, nil)
		return
	}
	if !sinceRecent(r.lastReversePoke, now, 10*time.Second) {
		r.lastReversePoke = now
		r.schedulePoke(msg.SenderID, secDur(0.8+rand.Float64()*1.2), expEpoch)
	}
}

// --- Natural Output Formatting & Text Heuristics ---

// FormatBubbles splits prose newlines into <= maxBubbles short bubbles while keeping fenced code blocks intact.
func FormatBubbles(text string, pol config.PolicyConfig) []string {
	return FormatBubblesWithMode(text, pol, false)
}

// FormatBubblesWithMode formats reply bubbles with awareness of casual vs advisory mode.
func FormatBubblesWithMode(text string, pol config.PolicyConfig, advisory bool) []string {
	if text = SanitizeReplyMarkdown(text); text == "" {
		return nil
	}
	isCodeOrTable, isStructured := strings.Contains(text, "```") || containsMarkdownTable(text), IsStructuredReply(text)
	casualProse := !advisory && !isCodeOrTable && !isStructured
	periodLimit := 25
	if casualProse {
		periodLimit = 60
	}
	formatLine := func(s string) string {
		if pol.SoftenCasualPunctuation && casualProse {
			s = softenCasualPunctuationLine(s)
		}
		if pol.StripTrailingPeriod {
			if r := []rune(s); len(r) > 1 && len(r) <= periodLimit && r[len(r)-1] == '。' && r[len(r)-2] != '。' {
				return string(r[:len(r)-1])
			}
		}
		return s
	}
	if !pol.SplitNewlineBubbles || isCodeOrTable {
		return []string{formatLine(text)}
	}
	if isStructured {
		if paras := nonEmptyStrings(strings.Split(text, "\n\n")); len(paras) == 2 && len([]rune(paras[0])) >= 20 && len([]rune(paras[1])) >= 12 {
			return []string{formatLine(paras[0]), formatLine(paras[1])}
		}
		return []string{formatLine(text)}
	}
	bubbles := nonEmptyLines(text)
	maxB := cmp.Or(max(pol.MaxReplyBubbles, 0), 4)
	if len(bubbles) > maxB {
		tail, sep := bubbles[maxB-1:], " "
		if slices.ContainsFunc(tail, func(s string) bool { return len([]rune(s)) > 14 }) {
			sep = "\n"
		}
		bubbles = append(bubbles[:maxB-1], strings.Join(tail, sep))
	}
	for i := range bubbles {
		bubbles[i] = formatLine(bubbles[i])
	}
	return bubbles
}

var casualPunctReplacer = strings.NewReplacer("——", " ", "；", "，")

func softenCasualPunctuationLine(s string) string {
	if !util.ContainsAny(s, "——", "；") || util.ContainsAny(s, "http://", "https://") {
		return s
	}
	out := casualPunctReplacer.Replace(s)
	for strings.Contains(out, "  ") {
		out = strings.ReplaceAll(out, "  ", " ")
	}
	return strings.TrimSpace(out)
}

// SmartReplyDecoration omits quote/@ when directly below target, quotes when displaced, never quotes pokes.
func SmartReplyDecoration(trig triggerState, msgsSinceTrigger int, pol config.PolicyConfig) (string, string) {
	if pol.SmartReplyDecoration && (msgsSinceTrigger <= 0 || trig.kind == "poke" || trig.kind == "poke_bystander" || trig.kind == "cron" || trig.kind == "dm") {
		return "", ""
	}
	return trig.msg.PlatformMsgID, ""
}

func bubbleDelay(bubble string, maxSec float64) time.Duration {
	sec := (0.35 + float64(len([]rune(bubble)))*0.035) * (0.7 + rand.Float64()*0.6)
	return secDur(min(max(sec, 0.25), cmp.Or(max(maxSec, 0), 1.4)))
}

func containsMarkdownTable(s string) bool { return util.ContainsAny(s, "|---", "| ---", "|:---") }

func uniqueSenders(msgs []model.Message) []string {
	var out []string
	for _, m := range msgs {
		if !m.FromBot && isHumanID(m.SenderID) && m.SenderRole != "ignored_bot" && !slices.Contains(out, m.SenderID) {
			out = append(out, m.SenderID)
		}
	}
	return out
}

var nonTextKindLabels = map[model.PartKind]string{
	model.PartForward: "[合并转发]", model.PartAudio: "[语音]", model.PartVideo: "[视频]",
}

func summarizeNonTextParts(parts []model.Part) string {
	var items []string
	for _, p := range parts {
		s := nonTextKindLabels[p.Kind]
		switch p.Kind {
		case model.PartImage:
			if s = strings.TrimSpace(p.Text); s == "" {
				if p.MediaID != "" {
					s = fmt.Sprintf("[图片 media_id=%s]", p.MediaID)
				} else {
					s = "[图片]"
				}
			}
		case model.PartFile:
			s = "[文件]"
			if p.Title != "" {
				s = "[文件: " + p.Title + "]"
			}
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
	qqEmojiNames = map[string]string{
		"76": "赞", "66": "爱心", "182": "笑哭", "179": "doge", "271": "吃瓜",
		"357": "裂开", "424": "续火", "181": "戳一戳", "269": "思考", "319": "比心",
	}
	qqEmojiAliases = map[string]string{
		"赞": "76", "👍": "76", "like": "76", "爱心": "66", "❤": "66", "❤️": "66", "heart": "66",
		"笑哭": "182", "😂": "182", "🤣": "182", "狗头": "179", "doge": "179", "🐶": "179",
		"吃瓜": "271", "🍉": "271", "裂开": "357", "无语": "357", "💔": "357",
		"续火": "424", "🔥": "424", "戳一戳": "181", "比心": "319",
	}
	trailingEmojiRe = regexp.MustCompile("[\U0001F300-\U0001FAFF\u2600-\u27BF\U0001F000-\U0001F02F][\uFE0F\U0001F3FB-\U0001F3FF]*$")

	dismissalExact     = strings.Fields("退下 退下吧 你也退下 你也退下吧 你退下 你退下吧 闭嘴 闭嘴吧 你闭嘴 别说了 别插嘴 别插话 别接话 不用你管 没问你 没叫你 没让你说 一边去 一边玩去 先闭嘴 你先别说话 别说话 滚 滚蛋 爬 算了别说了")
	dismissalPrefixes  = strings.Fields("你也退下 你退下 先退下 别插嘴 别插话 没问你 没叫你")
	dismissalSuffixes  = strings.Fields("闭嘴 闭嘴吧 别插嘴 别插话 退下吧")
	complaintCommonKWs = strings.Fields("不要贴 很睿智 好睿智 想飞吗 真想飞 飞机票")
	complaintNickKWs   = strings.Fields("好烦 太烦 真烦 烦死 闭嘴 屏蔽 禁言 踢了 踢掉 踢出去 不想理 拉黑 吵死 刷屏 乱入 拱火 别理 滚 爬 关掉 关了 别贴 老是贴 贴表情")
	complaintEngageKWs = strings.Fields("好烦啊 太烦了 能不能禁言 给他踢了 把它踢了 给它踢了 都屏蔽了 已屏蔽 屏蔽了 随机乱入 草泥马 cnm 别插嘴 别插话 吵死了 别贴表情 老是给他发 发表情消息 送你飞 猪鼻吧")
)

func shouldSkipDuplicateReaction(emoji string, recent []string) bool {
	return emoji != "" && len(recent) > 0 && (recent[len(recent)-1] == emoji || (emoji == "182" && slices.Contains(recent, "182")))
}

func qqEmojiDisplayName(id string) string {
	id = strings.TrimSpace(id)
	return cmp.Or(qqEmojiNames[id], "表情#"+id)
}

func normalizeQQEmojiID(raw string) string {
	s := strings.TrimSpace(raw)
	if s != "" && strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' }) == -1 {
		return s
	}
	return qqEmojiAliases[strings.ToLower(s)]
}

func isDismissalPhrase(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || len([]rune(trimmed)) > 16 {
		return false
	}
	clean := strings.TrimRight(trimmed, "。！!？?~～，, ")
	return slices.Contains(dismissalExact, clean) || (len([]rune(clean)) <= 10 &&
		(slices.ContainsFunc(dismissalPrefixes, func(p string) bool { return strings.HasPrefix(clean, p) }) ||
			slices.ContainsFunc(dismissalSuffixes, func(sf string) bool { return strings.HasSuffix(clean, sf) })))
}

func isBotComplaintPhrase(s string, hitNickname, recentlyEngaged bool) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || len([]rune(trimmed)) > 36 || (!hitNickname && !recentlyEngaged) {
		return false
	}
	low := strings.ToLower(trimmed)
	return util.ContainsAny(low, complaintCommonKWs...) ||
		(hitNickname && util.ContainsAny(low, complaintNickKWs...)) ||
		(recentlyEngaged && util.ContainsAny(low, complaintEngageKWs...))
}

func stripURLsForDedup(s string) string {
	return strings.Join(slices.DeleteFunc(strings.Fields(s), func(f string) bool {
		low := strings.ToLower(f)
		return strings.HasPrefix(low, "http://") || strings.HasPrefix(low, "https://")
	}), " ")
}

func cardCoversGenericSummary(cardText, resSummary string) bool {
	c, s := strings.Join(strings.Fields(cardText), ""), strings.Join(strings.Fields(resSummary), "")
	cr, sr := []rune(c), []rune(s)
	return len(cr) >= 24 && len(sr) >= 16 && strings.Contains(c, string(sr[:min(24, len(sr))])) && len(sr) <= len(cr)+40
}

func extractTrailingEmoji(s string) string {
	return trailingEmojiRe.FindString(strings.TrimRightFunc(s, unicode.IsSpace))
}

func stripRepeatedTailEmoji(text string, recent []string) string {
	tail := extractTrailingEmoji(text)
	if tail == "" || len(recent) < 2 || recent[len(recent)-1] != tail || recent[len(recent)-2] != tail {
		return text
	}
	stripped := strings.TrimRightFunc(strings.TrimSuffix(strings.TrimRightFunc(text, unicode.IsSpace), tail), unicode.IsSpace)
	return cmp.Or(stripped, text)
}

func (r *Room) mentionsIgnoredBot(msg *model.Message) bool {
	return msg != nil && r.mgr.Policy != nil && slices.ContainsFunc(msg.Parts, func(p model.Part) bool {
		return p.Kind == model.PartMention && p.TargetID != "" && r.mgr.Policy.IsIgnoredBot(p.TargetID)
	})
}

func hasSubstantiveRecall(msg *model.Message) bool {
	return msg != nil && slices.ContainsFunc(msg.Parts, func(p model.Part) bool {
		return p.Kind == model.PartNotice && strings.HasPrefix(p.Text, "[撤回了刚才的消息:") && len([]rune(p.Text)) >= 16
	})
}

func hasRichMediaPart(msg model.Message) bool {
	return slices.ContainsFunc(msg.Parts, func(p model.Part) bool {
		return p.Kind == model.PartImage || p.Kind == model.PartAudio || p.Kind == model.PartCard ||
			p.Kind == model.PartFile || p.Kind == model.PartForward || p.Kind == model.PartLink
	})
}
