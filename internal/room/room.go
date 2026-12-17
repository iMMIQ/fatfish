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

	"github.com/hashicorp/golang-lru/v2/simplelru"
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

type decisionThumbEntry struct {
	data []byte
	mime string
}

// Manager owns all Per-Channel Room Actors and routes events non-blockingly.
type Manager struct {
	Dependencies
	frames                                                *frame.Builder // intra-package test compatibility
	httpBox                                               *netutil.ClientBox
	mu                                                    sync.RWMutex
	rooms                                                 map[model.ChannelID]*Room
	draining                                              atomic.Bool
	wg                                                    sync.WaitGroup
	percSem, videoSem, videoPercSem, sumSem, autoCollSem  chan struct{}
	decThumbMu                                            sync.Mutex
	decThumbCache                                         *simplelru.LRU[string, decisionThumbEntry]
	shutdownCtx                                           context.Context
	shutdownCancel                                        context.CancelFunc
}

func NewManager(deps Dependencies) *Manager {
	deps.Logger = cmp.Or(deps.Logger, slog.Default())
	var allowHosts []string
	var overseasProxy string
	if deps.Config != nil && deps.Config.Get() != nil {
		cfg := deps.Config.Get()
		allowHosts = cfg.Tools.SSRFAllowHosts
		overseasProxy = cfg.Tools.OverseasProxyURL
		if deps.Parser == nil {
			deps.Parser = parser.NewService(parser.OptionsFromConfig(cfg, deps.Logger))
		}
	}
	sdCtx, sdCancel := context.WithCancel(context.Background())
	decThumbs, _ := simplelru.NewLRU[string, decisionThumbEntry](64, nil)
	return &Manager{
		Dependencies: deps, frames: deps.Frames,
		httpBox:       netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 10 * time.Second, AllowHosts: allowHosts, OverseasProxyURL: overseasProxy}),
		rooms:         make(map[model.ChannelID]*Room),
		percSem:       make(chan struct{}, 16),
		videoSem:      make(chan struct{}, 1),
		videoPercSem:  make(chan struct{}, 2),
		sumSem:        make(chan struct{}, 2),
		autoCollSem:   make(chan struct{}, 2),
		decThumbCache: decThumbs,
		shutdownCtx:   sdCtx, shutdownCancel: sdCancel,
	}
}

func (m *Manager) getDecisionThumb(sha string) ([]byte, string, bool) {
	if m == nil || m.decThumbCache == nil || sha == "" {
		return nil, "", false
	}
	m.decThumbMu.Lock()
	ent, ok := m.decThumbCache.Get(sha)
	m.decThumbMu.Unlock()
	if !ok {
		return nil, "", false
	}
	return ent.data, ent.mime, true
}

func (m *Manager) putDecisionThumb(sha string, data []byte, mime string) {
	if m == nil || m.decThumbCache == nil || sha == "" || len(data) == 0 {
		return
	}
	m.decThumbMu.Lock()
	m.decThumbCache.Add(sha, decisionThumbEntry{data: data, mime: mime})
	m.decThumbMu.Unlock()
}

func (m *Manager) UpdateHTTPClient(allowHosts []string) { m.httpBox.UpdateAllowHosts(allowHosts) }
func (m *Manager) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	m.httpBox.UpdateConfig(allowHosts, overseasProxyURL)
}
func (m *Manager) DispatchSystem(ev model.SystemTriggerEvent) {
	m.enqueue(ev.ChannelID, model.InboundEvent{System: &ev}, true, "system trigger")
}
func (m *Manager) DispatchCommand(cmd model.AdminCommand) {
	m.enqueue(cmd.ChannelID, model.InboundEvent{Command: &cmd}, false, "admin command")
}
func (m *Manager) PrecloseIdleSegments(ctx context.Context, now time.Time) int {
	return len(m.PrecloseIdleSegmentsDetailed(ctx, now))
}
func (m *Manager) ActiveChannels() []model.ChannelID {
	return rlock(&m.mu, func() []model.ChannelID { return slices.Collect(maps.Keys(m.rooms)) })
}

func (m *Manager) Dispatch(msg *model.Message) {
	if msg != nil {
		m.enqueue(msg.ChannelID, model.InboundEvent{Message: msg}, true, "event")
	}
}

func (m *Manager) enqueue(ch model.ChannelID, ev model.InboundEvent, checkPolicy bool, label string) {
	if m.draining.Load() || (checkPolicy && m.Policy != nil && !m.Policy.ChannelAllowed(ch)) {
		return
	}
	select {
	case m.getOrCreate(ch).mailbox <- ev:
	default:
		m.Logger.Warn("room mailbox full, dropping "+label, "channel", ch)
	}
}

// PrecloseIdleSegmentsDetailed closes idle open segments and returns the closed channel IDs.
func (m *Manager) PrecloseIdleSegmentsDetailed(ctx context.Context, now time.Time) []model.ChannelID {
	if m.Store == nil || m.Config == nil || m.draining.Load() {
		return nil
	}
	segs, err := m.Store.ListIdleOpenSegments(ctx, now.Add(-time.Duration(posOr(m.Config.Get().Frame.SegmentIdleMinutes, 30))*time.Minute), 10)
	if err != nil || len(segs) == 0 {
		return nil
	}
	var closedChs []model.ChannelID
	for _, seg := range segs {
		if ctx.Err() != nil || m.draining.Load() {
			break
		}
		if r := rlock(&m.mu, func() *Room { return m.rooms[seg.ChannelID] }); r != nil && r.turnBusy.Load() {
			continue
		}
		if fcnt, ferr := m.Store.CountSegmentFrames(ctx, seg.ID); ferr == nil && fcnt == 0 {
			if deleted, _ := m.Store.DeleteEmptySegment(ctx, seg.ChannelID, seg.ID); !deleted {
				_ = m.Store.CloseSegment(ctx, seg.ID, "")
			}
			continue
		}
		summary := withTimeout(ctx, 15*time.Second, func(c context.Context) string { return m.generateSegmentSummary(c, seg) })
		if m.Store.CloseSegment(ctx, seg.ID, summary) != nil {
			continue
		}
		seg.SummaryText = summary
		closedChs = append(closedChs, seg.ChannelID)
		m.wg.Go(func() {
			select {
			case m.sumSem <- struct{}{}:
				defer func() { <-m.sumSem }()
			case <-m.shutdownCtx.Done():
				return
			}
			m.summarizeClosedSegment(seg)
		})
	}
	return closedChs
}

// Drain stops accepting new events and waits up to timeout for in-flight turns and workers to finish.
func (m *Manager) Drain(timeout time.Duration) {
	m.draining.Store(true)
	for _, r := range rlock(&m.mu, func() []*Room { return slices.Collect(maps.Values(m.rooms)) }) {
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
	if r := rlock(&m.mu, func() *Room { return m.rooms[ch] }); r != nil {
		return r
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.rooms[ch]; r != nil {
		return r
	}
	r := newRoom(m, ch)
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
	maps.DeleteFunc(t, func(_ string, ts time.Time) bool { return ts.Before(now.Add(-ttl)) })
}
func (t ttlSet) has(key string, now time.Time, ttl time.Duration) bool {
	ts, ok := t[key]
	if ok && now.Sub(ts) > ttl {
		delete(t, key)
		return false
	}
	return ok
}

func rlock[T any](mu *sync.RWMutex, fn func() T) T {
	mu.RLock()
	defer mu.RUnlock()
	return fn()
}
func posOr[T ~int | ~int64 | ~float64](v, def T) T {
	if v > 0 {
		return v
	}
	return def
}
func pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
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
func withTimeout[T any](parent context.Context, d time.Duration, fn func(context.Context) T) T {
	ctx, cancel := context.WithTimeout(parent, d)
	defer cancel()
	return fn(ctx)
}
func doTimeout(parent context.Context, d time.Duration, fn func(context.Context)) {
	ctx, cancel := context.WithTimeout(parent, d)
	defer cancel()
	fn(ctx)
}
func pruneStamps(items []userStamp, cutoff time.Time) []userStamp {
	return slices.DeleteFunc(items, func(s userStamp) bool { return s.at.Before(cutoff) })
}
func hasPartKind(parts []model.Part, kinds ...model.PartKind) bool {
	return slices.ContainsFunc(parts, func(p model.Part) bool { return slices.Contains(kinds, p.Kind) })
}
func secDur(sec float64) time.Duration                    { return time.Duration(sec * float64(time.Second)) }
func intSec(sec int) time.Duration                        { return time.Duration(sec) * time.Second }
func sinceRecent(ts, now time.Time, d time.Duration) bool { return !ts.IsZero() && now.Sub(ts) < d }
func isHumanID(id string) bool                            { return id != "" && id != "system" }
func isNightHour(h int) bool                              { return h < 7 || h >= 23 }
func cloneMessage(m model.Message) model.Message          { m.Parts = slices.Clone(m.Parts); return m }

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
	mgr     *Manager
	ch      model.ChannelID
	mailbox chan model.InboundEvent
	actorCh chan func()
	stopCh  chan struct{}
	stopOne sync.Once

	epoch, muteUntilNano, lastRiskAtNano atomic.Int64
	consecRiskHits, turnPhase            atomic.Int32
	msgCount                             atomic.Uint64
	turnBusy                             atomic.Bool

	outMu   sync.Mutex
	outSent []time.Time // rolling 60s outbound timestamps

	lastProactive, lastProactiveReact, lastLinkProactive, lastPlusOne time.Time
	lastPokeReply, lastReversePoke, lastRecallGossip, pokeWindowAt    time.Time
	debounceAt, turnEnqueuedAt, threadLastAt, proactiveBackoffUntil   time.Time
	lastBotReplyAt, lastHumanShortAt                                  time.Time
	pokeStreak, turnSuperseded, threadTurns                           int
	debounceArmed, turnActive                                         bool
	turnTriggerKind, turnTriggerSender, threadUserID                  string
	turnTriggerMsg                                                    model.Message
	plusOnePhrase, lastHumanShortPhrase                               string
	threadAdvisoryDomain                                              AdvisoryDomain
	percLocalSeq, lastSegID                                           int64
	recentLinks, botCommandPhrases, lastReactByUser, recentBotPhrases, recentPlusOnePhrases, missingMsgCache ttlSet
	recentReactEmojis, recentTailEmojis, loreTerms                    []string
	loreLoadedAt                                                      time.Time
	seenInSegment                                                     map[string]bool
	memberCache                                                       map[string]memberCacheItem
	quietCache                                                        map[string]quietCacheEntry
	inflightPerc                                                      map[int64]*inflightPerception
	plusOneUsers                                                      map[string]struct{}
	pendingMsgs                                                       []model.Message
	pendingTrigger                                                    *triggerState
	debounceTimer                                                     *time.Timer
	debounceCh                                                        <-chan time.Time
	turnCancel                                                        context.CancelFunc
	recentSenders, recentBotTurns                                     []userStamp
}

type (
	userStamp struct {
		userID   string
		at       time.Time
		advisory bool
	}
	memberCacheItem struct {
		displayName, role string
		updatedAt         time.Time
	}
	quietCacheEntry struct {
		quiet     bool
		checkedAt time.Time
	}
	parsedLink struct {
		res   *parser.Result
		cover []byte
	}
	plusOneAction int
)

const (
	plusOneNone plusOneAction = iota
	plusOneEcho
	plusOneBreak
)

type inflightPerception struct {
	msg                                  model.Message
	deadline                             time.Time
	blockingTurn, linkProactiveCandidate bool
	msgCntAtIngress                      uint64
}

type turnOutcome struct {
	epoch, segID                              int64
	trig                                      triggerState
	committed, proactiveActed, skippedThread  bool
	proactiveAnnoyed                          bool
	advisoryDomain                            AdvisoryDomain
	proactiveReactEmoji, proactiveReactTarget string
	uncommittedBatch                          []model.Message
	seenMembers, botPhrases                   []string
	tailEmoji                                 string
}

type triggerState struct {
	msg                                    model.Message
	extraTriggers                          []model.Message
	kind                                   string
	proactive, reactAllowed, soloMonologue bool
	botSleeping, botInFlight, isLateNight, travelPresenceOK bool
	recentReactEmojis                      []string
	advisoryDomain                         AdvisoryDomain
	enqueuedAt                             time.Time
	enqMsgCnt                              uint64
}

func newRoom(mgr *Manager, ch model.ChannelID) *Room {
	r := &Room{
		mgr: mgr, ch: ch,
		mailbox: make(chan model.InboundEvent, 256), actorCh: make(chan func(), 128), stopCh: make(chan struct{}),
		seenInSegment: make(map[string]bool), memberCache: make(map[string]memberCacheItem),
		inflightPerc: make(map[int64]*inflightPerception), plusOneUsers: make(map[string]struct{}),
	}
	r.epoch.Store(1)
	return r
}

func (r *Room) post(fn func()) {
	var done <-chan struct{}
	if r.mgr != nil {
		done = r.mgr.shutdownCtx.Done()
	}
	select {
	case r.actorCh <- fn:
	case <-r.stopCh:
	case <-done:
	}
}
func (r *Room) goTimeout(d time.Duration, fn func(context.Context)) {
	r.mgr.wg.Go(func() { doTimeout(r.mgr.shutdownCtx, d, fn) })
}
func (r *Room) pushPending(msgs ...model.Message) {
	r.pendingMsgs = appendCapped(r.pendingMsgs, maxPendingMsgs, msgs...)
}
func (r *Room) armTrigger(msg model.Message, kind string, proactive bool, now time.Time) {
	r.pendingTrigger = &triggerState{msg: msg, kind: kind, proactive: proactive, enqueuedAt: now, enqMsgCnt: r.msgCount.Load()}
}
func (r *Room) resetThread() {
	r.threadUserID, r.threadTurns, r.threadAdvisoryDomain = "", 0, AdvisoryDomainNone
}
func (r *Room) isMentionOnly() bool { return r.mgr.Policy != nil && r.mgr.Policy.IsMentionOnly(r.ch) }
func (r *Room) stop()               { r.stopOne.Do(func() { close(r.stopCh) }) }
func (r *Room) stillValid(expEpoch int64) bool {
	return r.epoch.Load() == expEpoch && !r.isMuted(time.Now())
}
func (r *Room) isMuted(now time.Time) bool { return r.muteUntilNano.Load() > now.UnixNano() }
func (r *Room) noteReaction(senderName, msgLabel, emojiID string, now time.Time) {
	r.pushPending(model.Message{
		ChannelID: r.ch, SenderID: "system", SenderName: "系统", SilentNotice: true, CreatedAt: now,
		Parts: []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("[系统注记: 你刚刚给 %s 的%s贴了一个「%s」QQ表情反应]",
			cmp.Or(strings.TrimSpace(senderName), "群友"), msgLabel, qqEmojiDisplayName(emojiID))}},
	})
}
func (r *Room) closeActiveSegment(ctx context.Context, segID int64) {
	if r.mgr.Store != nil {
		_ = r.mgr.Store.CloseSegment(ctx, segID, "")
		_ = r.mgr.Store.SetChannelActiveSegment(ctx, r.ch, 0)
	}
}

// --- Outbound Rate Limit, Risk/Mute Backoff & Unified Senders ---

func (r *Room) outCount(now time.Time, fn func()) int {
	r.outMu.Lock()
	defer r.outMu.Unlock()
	r.outSent = slices.DeleteFunc(r.outSent, func(t time.Time) bool { return t.Before(now.Add(-60 * time.Second)) })
	if fn != nil {
		fn()
	}
	return len(r.outSent)
}
func (r *Room) recordOutbound(now time.Time) {
	r.outCount(now, func() { r.outSent = append(r.outSent, now) })
}
func (r *Room) outboundRemaining(now time.Time, maxPerMin int) int {
	return pick(!r.ch.IsGroup() || maxPerMin <= 0, 999, max(maxPerMin-r.outCount(now, nil), 0))
}
func (r *Room) engageMute(ctx context.Context, cfg *config.Config) {
	r.engageMuteWithErr(ctx, cfg, nil)
}

func (r *Room) blobs() *store.BlobStore {
	if r.mgr.Store != nil {
		return r.mgr.Store.Blobs()
	}
	return nil
}

func (r *Room) ensureSlot(ctx context.Context, cfg *config.Config) bool {
	maxPerMin := cfg.Policy.MaxMsgsPerMin
	for r.ch.IsGroup() && maxPerMin > 0 {
		var wait time.Duration
		now := time.Now()
		r.outCount(now, func() {
			if len(r.outSent) >= maxPerMin {
				wait = r.outSent[0].Add(61 * time.Second).Sub(now)
			}
		})
		if wait <= 0 {
			return true
		}
		if wait > 15*time.Second || !sleepOrCtx(ctx, wait) {
			return false
		}
	}
	return true
}

func (r *Room) engageMuteWithErr(ctx context.Context, cfg *config.Config, cause error) {
	now := time.Now()
	if prev := r.lastRiskAtNano.Load(); prev > 0 && now.Sub(time.Unix(0, prev)) > 15*time.Minute {
		r.consecRiskHits.Store(0)
	}
	r.lastRiskAtNano.Store(now.UnixNano())
	hits := r.consecRiskHits.Add(1)
	fullSec, rlSec, maxPerMin := posOr(cfg.Policy.MuteBackoffSec, 1800), posOr(cfg.Policy.RateLimitBackoffSec, 75), posOr(cfg.Policy.MaxMsgsPerMin, 8)
	recentOut, sec, reason := r.outCount(now, nil), fullSec, "risk_mute"
	if r.ch.IsGroup() && isRemovedFromGroupErr(cause) {
		reason, sec = "removed_from_group", 30*24*3600
	} else if r.ch.IsGroup() && recentOut >= max(maxPerMin-3, 5) {
		reason, sec = "rate_limit", pick(hits == 1, rlSec, pick(hits == 2, min(max(300, rlSec), fullSec), fullSec))
	} else if r.ch.IsGroup() && hits == 1 && cause != nil {
		if msg := cause.Error(); strings.Contains(msg, "sendMsg") && strings.Contains(msg, "120") &&
			!strings.Contains(msg, "禁言") && !util.ContainsAny(strings.ToLower(msg), "shut_up", "shutup") {
			reason, sec = "risk_probe", min(max(120, rlSec), fullSec)
		}
	}
	until := now.Add(intSec(sec))
	r.muteUntilNano.Store(until.UnixNano())
	_ = r.mgr.Store.SetChannelMuteUntil(ctx, r.ch, until)
	r.mgr.Logger.Warn("risk/mute detected, engaging backoff",
		"channel", r.ch, "reason", reason, "recent_outbound_60s", recentOut,
		"consec_hits", hits, "backoff_sec", sec, "until", until, "err", cause)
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
	return r.sendOutbound(ctx, cfg, timeout, func(c context.Context) (string, error) { return r.mgr.Transport.SendText(c, r.ch, text, opts) })
}
func (r *Room) sendImage(ctx context.Context, cfg *config.Config, timeout time.Duration, data []byte, mime string, opts transport.SendOptions) (string, error) {
	return r.sendOutbound(ctx, cfg, timeout, func(c context.Context) (string, error) { return r.mgr.Transport.SendImage(c, r.ch, data, mime, opts) })
}

func (r *Room) recordBotMessage(ctx context.Context, pid, botName string, parts ...model.Part) model.Message {
	bm := model.Message{ChannelID: r.ch, PlatformMsgID: pid, SenderID: r.mgr.Transport.SelfID(), SenderName: botName, FromBot: true, Parts: parts, CreatedAt: time.Now()}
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
	if len(raw) > 0 {
		retention := time.Duration(posOr(cfg.Frame.MediaRetentionHours, 24)) * time.Hour
		if asset, _, ok := r.storeImageAsset(ctx, r.selfID(), raw, retention); ok && asset.SHA256 != "" {
			stkSHA, stkMime = asset.SHA256, asset.MimeType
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
	r.mgr.Stickers.DispatchAsync(r.mgr.shutdownCtx, r.ch, expEpoch, intent, ctxQ, r.epoch.Load,
		func(sctx context.Context, st model.Sticker, imgBytes []byte) error {
			if preSend != nil {
				if ok, err := preSend(sctx); err != nil || !ok {
					return err
				}
			}
			_, err := r.sendStickerImage(sctx, cfg, st, imgBytes, intent, botName, 0)
			return err
		})
}

func (r *Room) schedulePoke(target string, delay time.Duration, expEpoch int64) {
	if r.mgr.Transport != nil && target != "" {
		r.mgr.wg.Go(func() {
			if sleepOrCtx(r.mgr.shutdownCtx, delay) && r.epoch.Load() == expEpoch {
				doTimeout(r.mgr.shutdownCtx, 2*time.Second, func(c context.Context) { _ = r.mgr.Transport.SendPoke(c, r.ch, target) })
			}
		})
	}
}

func (r *Room) translateAsync(text string, onDone func(string, error)) {
	r.goTimeout(30*time.Second, func(c context.Context) {
		out, err := r.mgr.Hub.Translate(c, text, "Simplified Chinese")
		onDone(out, err)
	})
}

// --- Room Actor Event Loop ---

func (r *Room) armDebounce(d time.Duration) {
	d = max(d, 10*time.Millisecond)
	r.debounceArmed, r.debounceAt = true, time.Now().Add(d)
	if r.debounceTimer != nil {
		r.debounceTimer.Reset(d)
		r.debounceCh = r.debounceTimer.C
	}
}
func (r *Room) stopDebounce() {
	r.debounceArmed, r.debounceAt, r.debounceCh = false, time.Time{}, nil
	if r.debounceTimer != nil {
		r.debounceTimer.Stop()
	}
}

func (r *Room) launchPendingTurn() {
	if r.turnActive || r.pendingTrigger == nil {
		return
	}
	now := time.Now()
	var earliest time.Duration
	for k, ip := range r.inflightPerc {
		if !now.Before(ip.deadline) {
			ip.blockingTurn = false
			if !ip.linkProactiveCandidate {
				delete(r.inflightPerc, k)
			}
		} else if ip.blockingTurn && (earliest == 0 || ip.deadline.Sub(now) < earliest) {
			earliest = ip.deadline.Sub(now)
		}
	}
	if earliest > 0 {
		r.armDebounce(earliest)
		return
	}
	trig := *r.pendingTrigger
	r.pendingTrigger = nil
	r.stopDebounce()
	r.startTurn(trig)
}

func (r *Room) run() {
	if r.mgr.Store != nil {
		if st, err := r.mgr.Store.EnsureChannel(r.mgr.shutdownCtx, r.ch); err == nil {
			r.epoch.Store(st.Epoch)
			if !st.MuteUntil.IsZero() {
				r.muteUntilNano.Store(st.MuteUntil.UnixNano())
			}
		}
	}
	r.debounceTimer = time.NewTimer(time.Hour)
	r.debounceTimer.Stop()
	defer r.debounceTimer.Stop()
	for {
		select {
		case <-r.stopCh:
			r.stopDebounce()
			return
		case ev := <-r.mailbox:
			switch {
			case ev.Message != nil:
				if wait, arm := r.onMessage(ev.Message); arm && r.pendingTrigger != nil {
					r.armDebounce(wait)
				}
			case ev.System != nil:
				if r.onSystemTrigger(*ev.System) && !r.turnActive {
					r.launchPendingTurn()
				}
			case ev.Command != nil:
				r.onAdminCommand(*ev.Command)
				if ev.Command.Name == "reset" {
					r.stopDebounce()
				}
			}
		case fn := <-r.actorCh:
			fn()
		case <-r.debounceCh:
			r.stopDebounce()
			r.launchPendingTurn()
		}
	}
}

// --- Perception Patch & Proactive Link Preview / Media Delivery ---

func (r *Room) onPerceptionPatch(key, seq, expEpoch int64, parts []model.Part, changed bool, links []parsedLink) (time.Duration, bool) {
	ip := r.inflightPerc[key]
	delete(r.inflightPerc, key)
	if expEpoch != r.epoch.Load() {
		return 0, false
	}
	if changed {
		match := func(m model.Message) bool {
			return (seq > 0 && m.Seq == seq) || (ip != nil && ip.msg.PlatformMsgID != "" && m.PlatformMsgID == ip.msg.PlatformMsgID)
		}
		if idx := slices.IndexFunc(r.pendingMsgs, match); idx >= 0 {
			r.pendingMsgs[idx].Parts = parts
		}
		if r.pendingTrigger != nil && match(r.pendingTrigger.msg) {
			r.pendingTrigger.msg.Parts = parts
		}
		if ip != nil {
			ip.msg.Parts = parts
		}
	}
	if len(links) == 0 || ip == nil {
		return 0, false
	}
	cfg, now := r.mgr.Config.Get(), time.Now()
	ttl := posOr(intSec(cfg.LinkParser.DedupTTLSec), 30*time.Minute)
	r.recentLinks.prune(now, ttl)
	var fresh []parsedLink
	for _, it := range links {
		if u := it.res.CanonicalURL; u != "" && !sinceRecent(r.recentLinks[u], now, ttl) {
			fresh = append(fresh, it)
			r.recentLinks.set(u, now, 0, 0)
		}
	}
	if !ip.linkProactiveCandidate || len(fresh) == 0 || r.isMuted(now) || r.isMentionOnly() || (r.pendingTrigger != nil && !r.pendingTrigger.proactive) {
		return 0, false
	}
	return r.dispatchLinkPreview(fresh, ip, expEpoch, cfg, now)
}

func (r *Room) dispatchLinkPreview(fresh []parsedLink, ip *inflightPerception, expEpoch int64, cfg *config.Config, now time.Time) (time.Duration, bool) {
	var previews, platforms []string
	var videoTarget, galleryTarget, cardItem *parsedLink
	maxDur := posOr(cfg.LinkParser.MaxVideoDurationSec, 300)
	for i := range fresh {
		res := fresh[i].res
		if t := strings.TrimSpace(res.FormatForGroupText()); t != "" {
			previews = append(previews, t)
			if p := strings.TrimSpace(res.Platform); p != "" && !slices.Contains(platforms, p) {
				platforms = append(platforms, p)
			}
		}
		if r.mgr.Parser != nil {
			if videoTarget == nil && cfg.LinkParser.IsSendVideoEnabled() && (res.DurationSec <= 0 || res.DurationSec <= maxDur) &&
				((res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0) || (res.Video != nil && strings.TrimSpace(res.Video.URL) != "")) {
				videoTarget = &fresh[i]
			}
			if galleryTarget == nil && cfg.LinkParser.IsSendImagesEnabled() && len(res.Images) > 0 {
				galleryTarget = &fresh[i]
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
			r.armTrigger(cloneMessage(trigMsg), "link", true, time.Now())
			return secDur(cfg.Policy.InputDebounceSec), true
		}
		return 0, false
	}
	if len(fresh) == 1 && shouldRenderLinkCard(cfg.LinkParser.RenderMode, fresh[0].res, cfg.LinkParser.MaxVideoDurationSec) {
		cardItem = &fresh[0]
	}

	previewBody, msgCntAtIngress, botName := strings.Join(previews, "\n---\n"), ip.msgCntAtIngress, r.botDisplayName(cfg)
	textSentCh := make(chan struct{})
	var textSentOK, cardSent, mediaAllowed atomic.Bool
	mediaAllowed.Store(true)
	mid, emojiID := trigMsg.PlatformMsgID, strings.TrimSpace(cfg.LinkParser.ReactionEmojiID)
	sendLinkReaction := func() {
		if mid != "" && emojiID != "" {
			r.post(func() {
				if expEpoch == r.epoch.Load() {
					r.noteReaction(trigMsg.SenderName, "链接消息", emojiID, time.Now())
				}
			})
			r.goTimeout(2*time.Second, func(c context.Context) { _ = r.mgr.Transport.SendReaction(c, r.ch, mid, emojiID) })
		}
	}
	if !r.decisionEnabled(cfg) && mid != "" && emojiID != "" {
		r.noteReaction(trigMsg.SenderName, "链接消息", emojiID, now)
		r.goTimeout(2*time.Second, func(c context.Context) { _ = r.mgr.Transport.SendReaction(c, r.ch, mid, emojiID) })
		sendLinkReaction = nil
	}

	r.mgr.wg.Go(func() {
		defer close(textSentCh)
		if !r.stillValid(expEpoch) {
			return
		}
		switch r.checkLinkPreviewDecision(r.mgr.shutdownCtx, previewBody, fresh, cfg) {
		case linkExpandSilent:
			return
		case linkExpandCardOnly:
			mediaAllowed.Store(false)
		}
		if sendLinkReaction != nil {
			sendLinkReaction()
		}
		opts := transport.SendOptions{ReplyToMsgID: pick(cfg.Policy.SmartReplyDecoration && int(r.msgCount.Load()-msgCntAtIngress) > 0, trigMsg.PlatformMsgID, "")}
		pid, asCard, serr := r.sendLinkPreviewContent(cfg, cardItem, previewBody, opts)
		cardSent.Store(asCard)
		if errors.Is(serr, transport.ErrRiskMuted) {
			return
		}
		var botMsg *model.Message
		if serr == nil {
			textSentOK.Store(true)
			l0 := pick(strings.TrimSpace(trigMsg.SenderName) != "", fmt.Sprintf("[替 %s 自动展开的链接预览]\n%s", strings.TrimSpace(trigMsg.SenderName), previewBody), "[自动展开的链接预览]\n"+previewBody)
			bm := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, model.Part{Kind: model.PartText, Text: l0})
			botMsg = &bm
			r.mgr.Logger.Info("link preview sent", "channel", r.ch, "count", len(previews), "platforms", strings.Join(platforms, ","), "card", asCard, "elapsed_ms", time.Since(now).Milliseconds())
		} else {
			r.mgr.Logger.Warn("link preview send failed", "channel", r.ch, "err", serr)
		}
		r.post(func() {
			if expEpoch != r.epoch.Load() {
				return
			}
			if botMsg != nil {
				r.pushPending(*botMsg)
			}
			if triggerCommentary && !r.isMuted(time.Now()) && !r.isMentionOnly() && (r.pendingTrigger == nil || r.pendingTrigger.proactive) {
				r.armTrigger(cloneMessage(trigMsg), "link", true, time.Now())
				r.armDebounce(secDur(r.mgr.Config.Get().Policy.InputDebounceSec))
			}
		})
	})

	if videoTarget != nil {
		r.mgr.wg.Go(func() { r.downloadAndSendLinkVideo(*videoTarget, expEpoch, cfg, botName, textSentCh, &textSentOK, &mediaAllowed) })
	} else if galleryTarget != nil {
		r.mgr.wg.Go(func() {
			r.downloadAndSendLinkGallery(*galleryTarget, expEpoch, cfg, botName, textSentCh, &textSentOK, &mediaAllowed, &cardSent)
		})
	}
	return 0, false
}

func (r *Room) sendLinkPreviewContent(cfg *config.Config, cardItem *parsedLink, previewBody string, opts transport.SendOptions) (string, bool, error) {
	if cardItem != nil && cardItem.res != nil && strings.TrimSpace(cfg.Tools.ChartFontPath) != "" {
		res, cover := cardItem.res, cardItem.cover
		if len(cover) == 0 && res.CoverURL != "" && r.mgr.Parser != nil {
			cover = withTimeout(r.mgr.shutdownCtx, 4*time.Second, func(c context.Context) []byte {
				b, _ := r.mgr.Parser.FetchMedia(c, parser.MediaAsset{Kind: parser.MediaImage, URL: res.CoverURL, Headers: res.CoverHeaders}, 8<<20)
				return b
			})
		}
		if pngBytes, rerr := parser.RenderLinkCardWithContext(r.mgr.shutdownCtx, res, cover, cfg.Tools.ChartFontPath); rerr == nil && len(pngBytes) > 0 {
			if pid, err := r.sendImage(r.mgr.shutdownCtx, cfg, 15*time.Second, pngBytes, "image/png", opts); err == nil || errors.Is(err, transport.ErrRiskMuted) {
				return pid, err == nil, err
			}
		}
	}
	pid, err := r.sendText(r.mgr.shutdownCtx, cfg, 10*time.Second, previewBody, opts)
	return pid, false, err
}

func shouldRenderLinkCard(mode string, res *parser.Result, maxVideoDur int) bool {
	m := strings.ToLower(strings.TrimSpace(mode))
	if res == nil || (m != "card" && m != "auto") {
		return false
	}
	return m == "card" || map[string]bool{
		"xiaohongshu": true, "weibo": true, "twitter": true, "weixin": true,
		"github": true, "arxiv": true, "huggingface": true, "netease": true,
		"douyin":   res.Video == nil || len(res.Images) > 0,
		"bilibili": res.AISummary != "" || len(res.Images) > 0 || (res.VideoBvid != "" && res.DurationSec > posOr(maxVideoDur, 300) && res.CoverURL != ""),
		"generic":  res.CoverURL != "" && len(res.Images) > 0,
	}[res.Platform]
}

func (r *Room) deliverLinkMedia(
	expEpoch int64, cfg *config.Config, botName, kind, platform string,
	semWait, sendTimeout time.Duration, textSentCh <-chan struct{}, textSentOK *atomic.Bool,
	prepare func() (check func() bool, send func(context.Context) (string, error), finalizePart func(wait bool) model.Part, val int),
) {
	if r.mgr.videoSem != nil {
		semCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, semWait)
		defer cancel()
		select {
		case r.mgr.videoSem <- struct{}{}:
			defer func() { <-r.mgr.videoSem }()
		case <-r.stopCh:
			return
		case <-semCtx.Done():
			if r.mgr.shutdownCtx.Err() == nil && kind == "video" {
				r.mgr.Logger.Info("skipped link video send: downloader busy", "channel", r.ch, "platform", platform)
			}
			return
		}
	}
	started := time.Now()
	if !r.stillValid(expEpoch) {
		return
	}
	check, send, finalizePart, val := prepare()
	if send == nil {
		return
	}
	finalized := false
	defer func() {
		if !finalized && finalizePart != nil {
			finalizePart(false)
		}
	}()
	select {
	case <-textSentCh:
	case <-r.stopCh:
		return
	case <-r.mgr.shutdownCtx.Done():
		return
	}
	if !textSentOK.Load() || !r.stillValid(expEpoch) || (check != nil && !check()) || !r.ensureSlot(r.mgr.shutdownCtx, cfg) || !r.stillValid(expEpoch) {
		return
	}
	metric := pick(kind == "video", "size_kb", "count")
	pid, serr := r.sendOutbound(r.mgr.shutdownCtx, cfg, sendTimeout, send)
	if serr != nil {
		if !errors.Is(serr, transport.ErrRiskMuted) {
			r.mgr.Logger.Warn("link "+kind+" send failed", "channel", r.ch, "platform", platform, metric, val, "err", serr)
		}
		return
	}
	finalized = true
	part := finalizePart(true)
	botMsg := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, part)
	r.post(func() {
		if expEpoch == r.epoch.Load() {
			r.pushPending(botMsg)
		}
	})
	r.mgr.Logger.Info("link "+kind+" sent", "channel", r.ch, "platform", platform, metric, val, "elapsed_ms", time.Since(started).Milliseconds())
}

func formatLinkMediaNote(kind, title, extra string) string {
	return pick(strings.TrimSpace(title) != "", fmt.Sprintf("[已发送链接%s: %s%s]", kind, util.ClipSingleLine(title, 48), extra), fmt.Sprintf("[已发送链接%s%s]", kind, extra))
}

func (r *Room) downloadAndSendLinkVideo(it parsedLink, expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK, mediaAllowed *atomic.Bool) {
	res, maxMiB := it.res, min(posOr(cfg.LinkParser.MaxVideoMiB, 20), 50)
	r.deliverLinkMedia(expEpoch, cfg, botName, "video", res.Platform, 15*time.Second, 90*time.Second, textSentCh, textSentOK, func() (func() bool, func(context.Context) (string, error), func(bool) model.Part, int) {
		dlTimeout := pick(res.Platform == "twitter" && strings.TrimSpace(cfg.LinkParser.ProxyURL) == "" &&
			res.Video != nil && strings.Contains(strings.ToLower(res.Video.URL), "twimg.com"), 10*time.Second, 45*time.Second)
		dlCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, dlTimeout)
		defer cancel()
		var videoBytes []byte
		var err error
		if maxBytes := int64(maxMiB) << 20; res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0 {
			videoBytes, err = r.mgr.Parser.FetchBilibiliVideoMP4(dlCtx, res.VideoBvid, res.VideoCid, maxBytes)
		} else if res.Video != nil {
			videoBytes, err = r.mgr.Parser.FetchMedia(dlCtx, *res.Video, maxBytes)
		}
		if errors.Is(err, parser.ErrVideoTooLarge) {
			r.mgr.Logger.Info("skipped link video send: exceeds max_video_mib", "channel", r.ch, "platform", res.Platform, "max_mib", maxMiB)
			return nil, nil, nil, 0
		}
		if err != nil || len(videoBytes) == 0 {
			if err != nil {
				r.mgr.Logger.Warn("link video download failed", "channel", r.ch, "platform", res.Platform, "err", err)
			}
			return nil, nil, nil, 0
		}
		basePart := model.Part{Kind: model.PartVideo, Text: formatLinkMediaNote("视频", res.Title, ""), DurationMs: res.DurationSec * 1000}
		finalizePart := func(bool) model.Part { return basePart }
		// Overlap visual storyboard (+ optional ASR) extraction with OneBot video upload so delivery isn't delayed.
		if cfg.Frame.IsVideoEnabled() && r.mgr.Parser != nil && r.mgr.Parser.HasSidecar() && r.mgr.Store != nil &&
			(!res.HasTranscript && strings.TrimSpace(res.AISummary) == "") && (res.DurationSec <= 0 || res.DurationSec <= posOr(cfg.Frame.MaxVideoDurationSec, 180)) {
			anCtx, anCancel := context.WithTimeout(r.mgr.shutdownCtx, 40*time.Second)
			wantASR := cfg.Frame.IsVideoASREnabled() && r.mgr.Hub != nil && !r.mgr.Hub.IsCircuitOpen("asr")
			anDone, analyzedPart := make(chan struct{}), basePart
			go func() {
				defer close(anDone)
				defer anCancel()
				analysis, aerr := r.mgr.Parser.AnalyzeVideoBytes(anCtx, videoBytes, parser.VideoAnalyzeOptions{
					MaxFrames: cfg.Frame.VideoGridFrames, MaxDim: cfg.Frame.ImageMaxDim,
					ExtractAudio: wantASR, MaxAudioDurationSec: cfg.Frame.MaxVideoDurationSec,
				})
				if aerr != nil {
					if r.mgr.shutdownCtx.Err() == nil && anCtx.Err() != context.Canceled {
						r.mgr.Logger.Warn("link video storyboard analyze failed", "channel", r.ch, "platform", res.Platform, "err", aerr)
					}
					return
				}
				if analysis == nil || len(analysis.StoryboardJPEG) == 0 {
					return
				}
				retention := time.Duration(posOr(cfg.Frame.MediaRetentionHours, 24)) * time.Hour
				if asset, blob, ok := r.storeVideoStoryboard(anCtx, r.selfID(), analysis.StoryboardJPEG, videoBytes, analysis.FrameCount, analysis.DurationMs, retention); ok {
					analyzedPart.MediaID, analyzedPart.SHA256, analyzedPart.MimeType = asset.MediaID, asset.SHA256, asset.MimeType
					analyzedPart.Width, analyzedPart.Height, analyzedPart.FrameCount, analyzedPart.MediaStatus = asset.Width, asset.Height, blob.FrameCount, "ok"
					if analysis.DurationMs > 0 {
						analyzedPart.DurationMs = analysis.DurationMs
					}
				}
				if wantASR && len(analysis.AudioBytes) > 0 {
					if tr, terr := r.mgr.Hub.TranscribeWithTimeout(anCtx, analysis.AudioFilename, analysis.AudioBytes, 15*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
						analyzedPart.Transcript, analyzedPart.ASRStatus = strings.TrimSpace(tr), "ok"
					}
				}
			}()
			finalizePart = func(wait bool) model.Part {
				if !wait {
					anCancel()
					return model.Part{}
				}
				select {
				case <-anDone:
					return analyzedPart
				case <-r.stopCh:
					anCancel()
					return basePart
				case <-r.mgr.shutdownCtx.Done():
					anCancel()
					return basePart
				}
			}
		}
		check := func() bool { return mediaAllowed == nil || mediaAllowed.Load() }
		return check, func(c context.Context) (string, error) {
				return r.mgr.Transport.SendVideo(c, r.ch, videoBytes, transport.SendOptions{})
			},
			finalizePart, len(videoBytes) / 1024
	})
}

func (r *Room) downloadAndSendLinkGallery(it parsedLink, expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK, mediaAllowed, cardSent *atomic.Bool) {
	res := it.res
	assets := res.Images[:min(len(res.Images), min(posOr(cfg.LinkParser.MaxGalleryImages, 6), 9))]
	r.deliverLinkMedia(expEpoch, cfg, botName, "gallery", res.Platform, 10*time.Second, 45*time.Second, textSentCh, textSentOK, func() (func() bool, func(context.Context) (string, error), func(bool) model.Part, int) {
		dlCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 25*time.Second)
		defer cancel()
		rawList := make([][]byte, len(assets))
		var totalBytes atomic.Int64
		const perImgCap, totalCap = 8 << 20, 24 << 20
		g, gctx := errgroup.WithContext(dlCtx)
		g.SetLimit(3)
		for i, asset := range assets {
			if i == 0 && len(it.cover) > 0 && asset.URL != "" && asset.URL == res.CoverURL && totalBytes.Add(int64(len(it.cover))) <= totalCap {
				rawList[0] = it.cover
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
		imgs := slices.DeleteFunc(rawList, func(b []byte) bool { return len(b) == 0 })
		if len(imgs) == 0 || (len(imgs) == 1 && (res.Video != nil || res.DurationSec > 0)) {
			return nil, nil, nil, 0
		}
		check := func() bool {
			if mediaAllowed != nil && !mediaAllowed.Load() {
				return false
			}
			if len(imgs) != 1 || !cardSent.Load() {
				return true
			}
			cfgImg, _, err := image.DecodeConfig(bytes.NewReader(imgs[0]))
			return err == nil && cfgImg.Width > 0 && cfgImg.Height > 0 && float64(cfgImg.Height)/float64(cfgImg.Width) > 0.75
		}
		send := func(c context.Context) (string, error) {
			if len(imgs) == 1 {
				return r.mgr.Transport.SendImage(c, r.ch, imgs[0], "image/jpeg", transport.SendOptions{})
			}
			selfID, nodes := r.mgr.Transport.SelfID(), make([]transport.ForwardNode, 0, len(imgs)+1)
			if hdr := strings.TrimSpace(res.FormatForGroupText()); hdr != "" {
				nodes = append(nodes, transport.ForwardNode{SenderID: selfID, SenderName: botName, Text: hdr})
			}
			for _, b := range imgs {
				nodes = append(nodes, transport.ForwardNode{SenderID: selfID, SenderName: botName, Images: [][]byte{b}})
			}
			pid, err := r.mgr.Transport.SendForward(c, r.ch, nodes, cmp.Or(res.Title, fmt.Sprintf("图集 (%d张)", len(imgs))))
			if err == nil || errors.Is(err, transport.ErrRiskMuted) || c.Err() != nil {
				return pid, err
			}
			// Fallback: when NapCat merged-forward resource upload fails (e.g. 5/6), send up to 4 images individually.
			r.mgr.Logger.Info("link gallery forward failed, falling back to individual images", "channel", r.ch, "platform", res.Platform, "count", len(imgs), "err", err)
			var lastPID string
			sentCnt := 0
			for _, b := range imgs[:min(len(imgs), 4)] {
				if c.Err() != nil {
					break
				}
				p, ierr := r.mgr.Transport.SendImage(c, r.ch, b, "image/jpeg", transport.SendOptions{})
				if errors.Is(ierr, transport.ErrRiskMuted) {
					return lastPID, ierr
				}
				if ierr == nil {
					lastPID, sentCnt = p, sentCnt+1
				}
			}
			if sentCnt > 0 {
				return lastPID, nil
			}
			return "", err
		}
		part := model.Part{Kind: model.PartText, Text: formatLinkMediaNote("图集", res.Title, fmt.Sprintf(" (%d张)", len(imgs)))}
		return check, send, func(bool) model.Part { return part }, len(imgs)
	})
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
		if cmd.Reply != nil {
			if r.mgr.Hub == nil {
				reply("翻译失败: inference hub unavailable")
			} else {
				r.translateAsync(cmd.Args, func(out string, err error) { reply(pick(err != nil, "翻译失败: "+fmt.Sprint(err), out)) })
			}
		}
	}
}

func (r *Room) onMessage(msg *model.Message) (time.Duration, bool) {
	ctx, cfg, isGroup := r.mgr.shutdownCtx, r.mgr.Config.Get(), r.ch.IsGroup()
	pol := cfg.Policy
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
	// Receiving a live inbound group message proves the bot is back in the group; clear any long-term removed_from_group mute.
	if isGroup && r.muteUntilNano.Load() > now.Add(24*time.Hour).UnixNano() {
		r.muteUntilNano.Store(0)
		_ = r.mgr.Store.SetChannelMuteUntil(ctx, r.ch, time.Time{})
		r.mgr.Logger.Info("cleared long-term removed-group mute on fresh inbound message", "channel", r.ch)
	}
	if prev, ok := r.memberCache[msg.SenderID]; !ok || prev.displayName != msg.SenderName || prev.role != msg.SenderRole || now.Sub(prev.updatedAt) >= 5*time.Minute {
		_ = r.mgr.Store.UpsertMember(ctx, model.Member{ChannelID: r.ch, MemberID: msg.SenderID, DisplayName: msg.SenderName, Role: msg.SenderRole, UpdatedAt: msg.CreatedAt})
		r.memberCache[msg.SenderID] = memberCacheItem{displayName: msg.SenderName, role: msg.SenderRole, updatedAt: now}
	}
	_ = r.mgr.Store.AppendMessage(ctx, msg)

	if r.mgr.Policy.IsIgnoredBot(msg.SenderID) {
		if isGroup {
			if r.lastHumanShortPhrase != "" && sinceRecent(r.lastHumanShortAt, now, 4*time.Second) {
				r.botCommandPhrases.set(r.lastHumanShortPhrase, now, 128, 6*time.Hour)
			}
			if summary := util.ClipSingleLine(msg.TextOnly(), 100); summary != "" {
				r.pushPending(model.Message{
					ChannelID: r.ch, Seq: msg.Seq, PlatformMsgID: msg.PlatformMsgID, SenderID: msg.SenderID,
					SenderName: msg.SenderName, SenderRole: "ignored_bot", SilentNotice: true,
					Parts: []model.Part{{Kind: model.PartText, Text: summary}}, CreatedAt: msg.CreatedAt,
				})
			}
		}
		return 0, false
	}

	r.recentSenders = pruneStamps(append(r.recentSenders, userStamp{userID: msg.SenderID, at: now}), now.Add(-30*time.Second))
	burstSeen := make(map[string]struct{}, len(r.recentSenders))
	for _, s := range r.recentSenders {
		burstSeen[s.userID] = struct{}{}
	}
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
	if isGroup && plain != "" && len([]rune(plain)) <= 16 && !strings.Contains(plain, "\n") {
		r.lastHumanShortPhrase, r.lastHumanShortAt = strings.ToLower(plain), now
	}

	mentionedOther, repliedToOther := msg.MentionedOther(), msg.RepliedToOther()
	mentionsIgnored := r.mgr.Policy != nil && slices.ContainsFunc(msg.Parts, func(p model.Part) bool {
		return p.Kind == model.PartMention && p.TargetID != "" && r.mgr.Policy.IsIgnoredBot(p.TargetID)
	})
	hitNickname, textOnly := !mentionsIgnored && r.mgr.Policy.HitNickname(msg.TextOnly()), strings.TrimSpace(msg.TextOnly())
	recentlyEngaged := sinceRecent(r.lastBotReplyAt, now, 90*time.Second) || sinceRecent(r.lastProactiveReact, now, 3*time.Minute) || r.threadUserID == msg.SenderID || msg.RepliedToBot
	dismissedBot := isGroup && ((isDismissalPhrase(textOnly) && (r.threadUserID == msg.SenderID || msg.RepliedToBot || msg.MentionedBot || hitNickname)) ||
		isBotComplaintPhrase(textOnly, hitNickname, recentlyEngaged))
	if dismissedBot {
		r.resetThread()
		if until := now.Add(12 * time.Minute); until.After(r.proactiveBackoffUntil) {
			r.proactiveBackoffUntil = until
		}
		if r.mgr.Memory != nil && isHumanID(msg.SenderID) {
			uid := msg.SenderID
			if r.quietCache == nil {
				r.quietCache = make(map[string]quietCacheEntry)
			}
			r.quietCache[uid] = quietCacheEntry{quiet: true, checkedAt: now}
			r.goTimeout(3*time.Second, func(c context.Context) { _ = r.mgr.Memory.RecordMemberDismissal(c, r.ch, uid) })
		}
	}

	memberQuiet := isGroup && !dismissedBot && r.isMemberQuiet(ctx, msg.SenderID, now)
	if memberQuiet {
		pokeBystander = false
	}

	plusOneBreakTriggered, backoffActive := false, !r.proactiveBackoffUntil.IsZero() && now.Before(r.proactiveBackoffUntil)
	if isGroup && !mentionOnly && !dismissedBot && !memberQuiet && !backoffActive && pol.PlusOne.Enabled && !msg.MentionedBot && !msg.RepliedToBot && !pokedForPolicy {
		switch r.tryPlusOne(ctx, msg, cfg) {
		case plusOneEcho:
			r.maybeLaunchPerception(msg, cfg, hasLinkCandidate, false, false, r.msgCount.Load())
			return 0, false
		case plusOneBreak:
			plusOneBreakTriggered = true
		}
	}

	hour := now.In(cfg.Location()).Hour()
	isNight, isLateNight, botLocalHour, botSleeping, botInTransit, botInFlight, travelPresenceOK := isNightHour(hour), hour >= 1 && hour < 6, hour, false, false, false, false
	if r.mgr.Travel != nil {
		if p := r.mgr.Travel.BotPresence(now); p.OK {
			travelPresenceOK, botLocalHour, botSleeping, botInTransit, botInFlight = true, p.LocalHour, p.Sleeping, p.InTransit, p.InFlight
		}
	}
	threadMax, threadWindowSec := r.mgr.Policy.ThreadMaxTurns(r.ch), pol.ThreadContinuationSec
	if r.threadAdvisoryDomain != AdvisoryDomainNone && pol.Advisory.IsEnabled() {
		threadMax, threadWindowSec = max(threadMax, pol.Advisory.ThreadMaxTurns), max(threadWindowSec, pol.Advisory.ThreadContinuationSec)
	}
	sameActiveThread := r.threadUserID == msg.SenderID && !mentionedOther && !repliedToOther && sinceRecent(r.threadLastAt, now, intSec(threadWindowSec))
	inThread := !mentionOnly && !dismissedBot && !memberQuiet && !isPokeOnly && sameActiveThread && r.threadTurns < threadMax && !sinceRecent(r.threadLastAt, now, secDur(pol.ThreadMinIntervalSec))
	cooldownOK := !backoffActive && !memberQuiet && !sinceRecent(r.lastProactive, now, intSec(r.mgr.Policy.ProactiveCooldownSec(r.ch)))
	hasImage := hasPartKind(msg.Parts, model.PartImage)
	hitLore := isGroup && !mentionOnly && !dismissedBot && !memberQuiet && r.matchChannelLore(ctx, textOnly, now)
	hitTravelCity := isGroup && !mentionOnly && !dismissedBot && !memberQuiet && r.mgr.Travel != nil && matchAnyKeyword(textOnly, r.mgr.Travel.CurrentCityKeywords())
	recentBotSec := 99999.0
	if !r.lastBotReplyAt.IsZero() {
		recentBotSec = now.Sub(r.lastBotReplyAt).Seconds()
	}
	bystanderFollowup := isGroup && !mentionOnly && !dismissedBot && !memberQuiet && !isPokeOnly && !sameActiveThread &&
		!mentionedOther && !repliedToOther && !msg.MentionedBot && !msg.RepliedToBot &&
		recentBotSec >= 2.0 && recentBotSec <= 35.0 && len([]rune(plain)) >= 2 && len([]rune(plain)) <= 45 && !isDismissalPhrase(plain)

	hasQuestion := strings.ContainsAny(plain, "?？") || util.ContainsAny(plain, "怎么", "咋办", "哪个", "哪家", "推荐", "求助", "请问", "多少钱", "值不值得", "靠谱吗", "行不行")
	env := policy.PolicyEnv{
		IsGroup: isGroup, FromBot: msg.FromBot, IsAdmin: cfg.IsAdmin(msg.SenderID),
		Mentioned: msg.MentionedBot, MentionedOther: mentionedOther, RepliedToBot: msg.RepliedToBot, RepliedToOther: repliedToOther,
		Poked: pokedForPolicy, HitNickname: hitNickname && !dismissedBot, InThread: inThread, ThreadTurns: r.threadTurns,
		CooldownOK: cooldownOK, IsNight: isNight, Hour: hour, BotLocalHour: botLocalHour, BotSleeping: botSleeping, BotInTransit: botInTransit, BotInFlight: botInFlight,
		BurstUsers: len(burstSeen), HasLink: hasLinkCandidate, HasImage: hasImage, HasFile: hasPartKind(msg.Parts, model.PartFile), HasQuestion: hasQuestion, HitLore: hitLore, HitTravelCity: hitTravelCity,
		RecentBotReplySec: recentBotSec, BystanderFollowup: bystanderFollowup, TextLen: len([]rune(plain)), Rand: rand.Float64(),
	}

	var shouldReply, pokeBystanderTriggered bool
	switch {
	case dismissedBot:
	case !isGroup || plusOneBreakTriggered:
		shouldReply = true
	case mentionOnly:
		shouldReply = msg.MentionedBot
	case pokeBystander:
		shouldReply = cooldownOK && !isNight && rand.Float64() < posOr(pol.Poke.OtherPokeReplyProb, 0.15)
		pokeBystanderTriggered = shouldReply
	default:
		shouldReply, _ = r.mgr.Policy.EvalReplyGate(r.ch, env)
	}

	msgCntAtIngress := r.msgCount.Load()
	linkProactiveCandidate := isGroup && !mentionOnly && !channelInList(cfg.LinkParser.QuietChannels, r.ch) &&
		hasLinkCandidate && !shouldReply && !sinceRecent(r.lastLinkProactive, now, intSec(cfg.LinkParser.CooldownSec)) &&
		(!isNight || cfg.LinkParser.NightProactive) && !(r.pendingTrigger != nil && !r.pendingTrigger.proactive)

	r.pushPending(cloneMessage(*msg))
	r.maybeLaunchPerception(msg, cfg, hasLinkCandidate, shouldReply || r.pendingTrigger != nil, linkProactiveCandidate, msgCntAtIngress)
	if !shouldReply {
		if !mentionedOther && !repliedToOther && !dismissedBot {
			if r.pendingTrigger != nil && r.pendingTrigger.msg.SenderID == msg.SenderID {
				r.pendingTrigger.extraTriggers = appendCapped(r.pendingTrigger.extraTriggers, 3, cloneMessage(*msg))
				return secDur(posOr(pol.InputDebounceSec, 0.8)), true
			}
			if wait, merged := r.tryMergeSameSenderBurst(msg, pol, botSleeping, botInFlight, isLateNight, travelPresenceOK, now); merged {
				return wait, true
			}
		}
		return 0, false
	}

	trigKind, proactive := classifyTrigger(isGroup, msg, plusOneBreakTriggered, pokedForPolicy, pokeBystanderTriggered, inThread, env.HitNickname, bystanderFollowup)
	if (proactive || trigKind == "nickname") && (!cooldownOK || (r.pendingTrigger != nil && !r.pendingTrigger.proactive && r.pendingTrigger.kind != "nickname")) {
		return 0, false
	}

	activeAdvDomain, soloMonologue := pick(sameActiveThread, r.threadAdvisoryDomain, AdvisoryDomainNone), false
	if isGroup && activeAdvDomain == AdvisoryDomainNone && trigKind != "dm" && trigKind != "plus_one_break" &&
		!(pol.Advisory.IsEnabled() && DetectAdvisoryDomainWithPrev(msg.TextOnly(), trigKind, false, AdvisoryDomainNone) != AdvisoryDomainNone) {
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
		soloMonologue: soloMonologue, botSleeping: botSleeping, botInFlight: botInFlight, isLateNight: isLateNight,
		travelPresenceOK: travelPresenceOK, advisoryDomain: activeAdvDomain, enqueuedAt: time.Now(), enqMsgCnt: r.msgCount.Load(),
	}
	r.maybeSupersedeInFlightTurn(msg.SenderID, trigKind, now)
	extraWait := presenceExtraDelay(isGroup, activeAdvDomain != AdvisoryDomainNone || (pol.Advisory.IsEnabled() && DetectAdvisoryDomainWithPrev(msg.TextOnly(), trigKind, false, activeAdvDomain) != AdvisoryDomainNone), pol.ExplicitDebounceSec, botSleeping, botInFlight)
	switch {
	case msg.MentionedBot && plain == "":
		return secDur(pol.MentionWaitSec) + extraWait, true
	case msg.MentionedBot || msg.RepliedToBot:
		return secDur(max(pol.ExplicitDebounceSec, 0)) + extraWait, true
	case plusOneBreakTriggered:
		return 0, true
	case pokedForPolicy:
		return secDur(posOr(pol.ExplicitDebounceSec, 0.8)) + extraWait, true
	default:
		return secDur(pol.InputDebounceSec) + extraWait, true
	}
}

func (r *Room) maybeLaunchPerception(msg *model.Message, cfg *config.Config, hasLink, blockingTurn, linkCandidate bool, msgCntAtIngress uint64) {
	hasAudio := hasPartKind(msg.Parts, model.PartAudio)
	hasVideo := cfg.Frame.IsVideoEnabled() && hasPartKind(msg.Parts, model.PartVideo)
	hasFile := hasSupportedFilePart(msg.Parts)
	if !hasLink && !hasAudio && !hasVideo && !hasFile && !hasPartKind(msg.Parts, model.PartImage, model.PartForward) {
		return
	}
	waitDur := posOr(max(
		secDur(cfg.Policy.MediaWaitSec),
		pick(hasAudio, secDur(cfg.Policy.ASRWaitSec), 0),
		pick(hasVideo, secDur(posOr(cfg.Policy.VideoWaitSec, 8.0)), 0),
		pick(hasLink, secDur(cfg.LinkParser.WaitSec), 0),
	), 3*time.Second)
	r.percLocalSeq++
	pKey, startEpoch, msgCopy := r.percLocalSeq, r.epoch.Load(), cloneMessage(*msg)
	if blockingTurn || linkCandidate {
		r.inflightPerc[pKey] = &inflightPerception{
			msg: cloneMessage(msgCopy), deadline: time.Now().Add(waitDur),
			blockingTurn: blockingTurn, linkProactiveCandidate: linkCandidate, msgCntAtIngress: msgCntAtIngress,
		}
	}
	r.mgr.wg.Go(func() {
		select {
		case r.mgr.percSem <- struct{}{}:
			defer func() { <-r.mgr.percSem }()
		case <-r.mgr.shutdownCtx.Done():
			return
		}
		parts, changed, links := r.runPerception(&msgCopy, cfg, blockingTurn)
		r.post(func() {
			if wait, arm := r.onPerceptionPatch(pKey, msgCopy.Seq, startEpoch, parts, changed, links); arm && r.pendingTrigger != nil {
				r.armDebounce(wait)
			} else if r.pendingTrigger != nil && !r.turnActive && (!r.debounceArmed || !time.Now().Before(r.debounceAt)) {
				r.launchPendingTurn()
			}
		})
	})
}

func (r *Room) onSilentNotice(msg *model.Message, cfg *config.Config, mentionOnly bool) (time.Duration, bool) {
	r.pushPending(cloneMessage(*msg))
	now := time.Now()
	if !r.ch.IsGroup() || mentionOnly || r.isMuted(now) || r.mgr.Policy.IsIgnoredBot(msg.SenderID) || cfg.Policy.RecallGossipProb <= 0 {
		return 0, false
	}
	hasRecall := slices.ContainsFunc(msg.Parts, func(p model.Part) bool {
		return p.Kind == model.PartNotice && strings.HasPrefix(p.Text, "[撤回了刚才的消息:") && len([]rune(p.Text)) >= 16
	})
	if !isNightHour(now.In(cfg.Location()).Hour()) && !sinceRecent(r.lastRecallGossip, now, intSec(posOr(cfg.Policy.RecallGossipCooldownSec, 300))) &&
		(r.pendingTrigger == nil || r.pendingTrigger.proactive) && hasRecall && rand.Float64() < cfg.Policy.RecallGossipProb {
		r.lastRecallGossip = now
		r.armTrigger(cloneMessage(*msg), "recall_gossip", true, now)
		return 3 * time.Second, true
	}
	return 0, false
}

func (r *Room) handleSlashCommand(plain string, msg *model.Message, cfg *config.Config, mentionOnly bool, now time.Time) bool {
	if plain == "/reset" && (cfg.IsAdmin(msg.SenderID) || !r.ch.IsGroup()) {
		replyCh := make(chan string, 1)
		r.onAdminCommand(model.AdminCommand{ChannelID: r.ch, SenderID: msg.SenderID, Name: "reset", Reply: replyCh})
		if r.mgr.Transport != nil {
			ack := <-replyCh
			r.mgr.wg.Go(func() { _, _ = r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, ack, transport.SendOptions{}) })
		}
		return true
	}
	if arg, ok := strings.CutPrefix(plain, "/tr "); ok && (!mentionOnly || msg.MentionedBot) {
		if r.mgr.Hub != nil && !r.isMuted(now) {
			replyTo := msg.PlatformMsgID
			r.translateAsync(strings.TrimSpace(arg), func(out string, err error) {
				if err == nil && out != "" && r.mgr.Transport != nil {
					_, _ = r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, out, transport.SendOptions{ReplyToMsgID: replyTo})
				}
			})
		}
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
				if expEpoch := r.epoch.Load(); r.mgr.Transport != nil {
					if r.mgr.Stickers != nil && cfg.Sticker.Enabled && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 && rand.Float64() < 0.65 {
						intents := [...]string{"无语叹气 别戳了", "气鼓鼓 哈气", "摊手摆烂 懒得理你", "暗中观察 嫌弃"}
						r.dispatchStickerAsync(expEpoch, intents[rand.Intn(len(intents))], "[戳了你]", cfg, nil)
					} else if !sinceRecent(r.lastReversePoke, now, 10*time.Second) {
						r.lastReversePoke = now
						r.schedulePoke(msg.SenderID, secDur(0.8+rand.Float64()*1.2), expEpoch)
					}
				}
			}
		}
	}
	if pokedForPolicy && !sinceRecent(r.lastReversePoke, now, 10*time.Second) && cfg.Policy.Poke.ReverseProb > 0 && rand.Float64() < cfg.Policy.Poke.ReverseProb {
		r.lastReversePoke = now
		r.schedulePoke(msg.SenderID, secDur(1.0+rand.Float64()*1.5), r.epoch.Load())
	}
	return pokedForPolicy, pokeBystander
}

func classifyTrigger(isGroup bool, msg *model.Message, plusOneBreak, poked, pokeBystander, inThread, hitNickname, bystanderFollowup bool) (string, bool) {
	type cond struct {
		ok   bool
		kind string
		pro  bool
	}
	for _, c := range [...]cond{
		{!isGroup, "dm", false}, {plusOneBreak, "plus_one_break", false}, {msg.MentionedBot, "mention", false},
		{msg.RepliedToBot, "reply", false}, {poked, "poke", false}, {pokeBystander, "poke_bystander", true},
		{inThread, "thread", false}, {hitNickname, "nickname", false}, {bystanderFollowup, "bystander", true},
	} {
		if c.ok {
			return c.kind, c.pro
		}
	}
	return "proactive", true
}
func isExplicitTriggerKind(k string) bool { return k == "mention" || k == "reply" || k == "dm" }

func (r *Room) resolveQuoteChain(ctx context.Context, msg *model.Message, maxDepth int) {
	curID := msg.ReplyToMsgID
	var chain []string
	for depth := 0; depth < posOr(maxDepth, 3) && curID != ""; depth++ {
		prev, err := r.mgr.Store.GetMessageByPlatformID(ctx, r.ch, curID)
		if depth == 0 && (err != nil || prev == nil) && r.mgr.Transport != nil && !r.missingMsgCache.has(curID, time.Now(), 5*time.Minute) {
			doTimeout(ctx, 600*time.Millisecond, func(c context.Context) { prev, err = r.mgr.Transport.GetMessage(c, r.ch, curID) })
			if err != nil || prev == nil {
				r.missingMsgCache.set(curID, time.Now(), 128, 5*time.Minute)
			}
		}
		if err != nil || prev == nil {
			break
		}
		if depth == 0 && prev.FromBot {
			msg.RepliedToBot = true
		}
		prevSender := prev.SenderName + pick(prev.FromBot, "(你自己)", "")
		if txt := cmp.Or(strings.TrimSpace(prev.PlainText()), summarizeNonTextParts(prev.Parts)); txt != "" {
			chain = append(chain, prevSender+": "+txt)
		}
		if depth == 0 {
			if blobs := r.blobs(); blobs != nil {
				var attachedImg, attachedVid, attachedLink bool
				for _, pp := range prev.Parts {
					if !attachedImg && pp.Kind == model.PartImage && pp.SHA256 != "" && pp.MimeType != "" &&
						!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool { return ep.Kind == model.PartImage && ep.SHA256 == pp.SHA256 }) {
						if _, serr := os.Stat(blobs.PathFor(pp.SHA256, pp.MimeType)); serr == nil {
							qImg := pp
							t := strings.TrimSpace(pp.Text)
							qImg.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
							qImg.Text = pick(t != "" && !strings.HasPrefix(t, "[sticker:"), t+", 原发送者: "+prevSender, "原发送者: "+prevSender)
							msg.Parts, attachedImg = append(msg.Parts, qImg), true
						}
					} else if !attachedVid && pp.Kind == model.PartVideo &&
						!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool {
							return ep.Kind == model.PartVideo && ((pp.SHA256 != "" && ep.SHA256 == pp.SHA256) || (pp.FileID != "" && ep.FileID == pp.FileID))
						}) {
						if pp.SHA256 != "" && pp.MimeType != "" {
							if _, serr := os.Stat(blobs.PathFor(pp.SHA256, pp.MimeType)); serr == nil {
								qVid := pp
								qVid.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
								msg.Parts, attachedVid = append(msg.Parts, qVid), true
							}
						} else if pp.URL != "" || pp.FileID != "" {
							// Quoted video was skipped or pending in background; attach for on-demand perception.
							qVid := pp
							qVid.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
							qVid.MediaStatus = "pending"
							msg.Parts, attachedVid = append(msg.Parts, qVid), true
						}
					} else if !attachedLink && pp.Kind == model.PartLink && pp.Text != "" &&
						!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool { return ep.Kind == model.PartLink && ep.URL == pp.URL }) {
						msg.Parts, attachedLink = append(msg.Parts, pp), true
					}
				}
			}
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

// --- Async Media, ASR, Forward & Link Perception ---

func (r *Room) linkParserEnabled(cfg *config.Config) bool {
	return r.mgr.Parser != nil && cfg.LinkParser.Enabled && !channelInList(cfg.LinkParser.DisabledChannels, r.ch)
}

func (r *Room) storeImageAsset(ctx context.Context, senderID string, raw []byte, retention time.Duration) (model.MediaAsset, string, bool) {
	asset, blob, ok := r.storeImageAssetBlob(ctx, senderID, raw, retention)
	return asset, blob.Ext, ok
}

func (r *Room) storeImageAssetBlob(ctx context.Context, senderID string, raw []byte, retention time.Duration) (model.MediaAsset, store.CanonicalBlob, bool) {
	if r.mgr.Store != nil && len(raw) > 0 {
		if blob, err := r.mgr.Store.Blobs().PutImage(raw); err == nil {
			if asset, err := r.mgr.Store.RegisterMediaAsset(ctx, r.ch, senderID, blob, retention); err == nil {
				return asset, blob, true
			}
		}
	}
	return model.MediaAsset{}, store.CanonicalBlob{}, false
}

func (r *Room) storeVideoStoryboard(ctx context.Context, senderID string, storyboardJPEG, rawVideo []byte, frameCount, durationMs int, retention time.Duration) (model.MediaAsset, store.CanonicalBlob, bool) {
	if r.mgr.Store == nil || len(storyboardJPEG) == 0 {
		return model.MediaAsset{}, store.CanonicalBlob{}, false
	}
	compExt, compRaw := "", []byte(nil)
	if len(rawVideo) > 0 && len(rawVideo) <= (25<<20) {
		compExt, compRaw = ".raw.mp4", rawVideo
	}
	blob, err := r.mgr.Store.Blobs().PutStoryboard(storyboardJPEG, compExt, compRaw, frameCount, durationMs)
	if err != nil {
		return model.MediaAsset{}, store.CanonicalBlob{}, false
	}
	asset, err := r.mgr.Store.RegisterMediaAsset(ctx, r.ch, senderID, blob, retention)
	if err != nil {
		return model.MediaAsset{}, store.CanonicalBlob{}, false
	}
	return asset, blob, true
}

func (r *Room) perceiveVideoPart(ctx context.Context, senderID string, p *model.Part, cfg *config.Config, retention time.Duration, wantASR bool) bool {
	if p == nil || !cfg.Frame.IsVideoEnabled() || r.mgr.Parser == nil || !r.mgr.Parser.HasSidecar() || r.mgr.Store == nil {
		return false
	}
	if r.mgr.videoPercSem != nil {
		select {
		case r.mgr.videoPercSem <- struct{}{}:
			defer func() { <-r.mgr.videoPercSem }()
		case <-ctx.Done():
			return false
		}
	}
	// Backfill ASR only when a quoted video already has a cached storyboard + raw MP4 companion.
	asrReady := wantASR && r.mgr.Hub != nil && !r.mgr.Hub.IsCircuitOpen("asr")
	if p.SHA256 != "" {
		if !asrReady || p.Transcript != "" || p.ASRStatus != "" {
			return false
		}
		rawVid, err := r.mgr.Store.Blobs().ReadVideoCompanion(p.SHA256)
		if err != nil || len(rawVid) == 0 {
			return false
		}
		p.ASRStatus = "failed"
		if analysis, aerr := r.mgr.Parser.AnalyzeVideoBytes(ctx, rawVid, parser.VideoAnalyzeOptions{
			MaxFrames: 0, AudioOnly: true, ExtractAudio: true, MaxAudioDurationSec: cfg.Frame.MaxVideoDurationSec,
		}); aerr == nil && analysis != nil && len(analysis.AudioBytes) > 0 {
			if tr, terr := r.mgr.Hub.TranscribeWithTimeout(ctx, analysis.AudioFilename, analysis.AudioBytes, 20*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
				p.Transcript, p.ASRStatus = strings.TrimSpace(tr), "ok"
			}
		}
		return true
	}

	maxBytes := int64(posOr(cfg.Frame.MaxInboundVideoMiB, 25)) << 20
	if p.FileSize > 0 && p.FileSize > maxBytes {
		p.MediaStatus = "too_large"
		return true
	}
	var rawVid []byte
	var err error
	if r.mgr.Transport != nil {
		rawVid, _, err = r.mgr.Transport.FetchVideo(ctx, p.URL, p.FileID, maxBytes)
	} else if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
		rawVid, _, _, err = netutil.FetchLimited(ctx, r.mgr.httpBox.Get(), p.URL, maxBytes, nil)
	}
	if errors.Is(err, netutil.ErrResponseTooLarge) {
		p.MediaStatus = "too_large"
		return true
	}
	if err != nil || len(rawVid) == 0 {
		p.MediaStatus = "failed"
		if err != nil {
			r.mgr.Logger.Warn("video perception fetch failed", "channel", r.ch, "err", err)
		}
		return true
	}

	analysis, aerr := r.mgr.Parser.AnalyzeVideoBytes(ctx, rawVid, parser.VideoAnalyzeOptions{
		MaxFrames:           posOr(cfg.Frame.VideoGridFrames, 6),
		MaxDim:              posOr(cfg.Frame.ImageMaxDim, 1280),
		ExtractAudio:        asrReady,
		MaxAudioDurationSec: posOr(cfg.Frame.MaxVideoDurationSec, 180),
	})
	if aerr != nil || analysis == nil || len(analysis.StoryboardJPEG) == 0 {
		p.MediaStatus = pick(errors.Is(aerr, parser.ErrVideoTooLarge), "too_large", "failed")
		if aerr != nil {
			r.mgr.Logger.Warn("video perception analyze failed", "channel", r.ch, "err", aerr)
		}
		return true
	}
	if analysis.DurationMs > 0 {
		p.DurationMs = analysis.DurationMs
	}
	asset, blob, ok := r.storeVideoStoryboard(ctx, senderID, analysis.StoryboardJPEG, rawVid, analysis.FrameCount, p.DurationMs, retention)
	if !ok {
		p.MediaStatus = "failed"
		return true
	}
	p.MediaID, p.SHA256, p.MimeType, p.Width, p.Height, p.FrameCount = asset.MediaID, asset.SHA256, asset.MimeType, asset.Width, asset.Height, blob.FrameCount
	p.MediaStatus = "ok"
	if wantASR && len(analysis.AudioBytes) > 0 && r.mgr.Hub != nil {
		p.ASRStatus = "failed"
		if tr, terr := r.mgr.Hub.TranscribeWithTimeout(ctx, analysis.AudioFilename, analysis.AudioBytes, 20*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
			p.Transcript, p.ASRStatus = strings.TrimSpace(tr), "ok"
		}
	}
	return true
}

const maxInboundFileBytes int64 = 10 << 20

var memoryRecallCues = []string{"上次", "之前", "以前", "谁说", "谁推荐", "记得", "还记得", "推荐过", "避坑", "黑榜", "红黑榜", "踩过坑", "买过", "去过", "聊过", "发过", "笔记", "备忘", "啥意思", "什么意思", "黑话", "什么梗", "啥梗", "谁懂", "谁常驻", "群里有谁"}

func hasMemoryRecallCue(text string) bool {
	return strings.TrimSpace(text) != "" && util.ContainsAny(text, memoryRecallCues...)
}

func hasSupportedFilePart(parts []model.Part) bool {
	return slices.ContainsFunc(parts, func(p model.Part) bool {
		return p.Kind == model.PartFile && p.Summary == "" && p.MediaStatus == "" && parser.IsSupportedDocFilename(p.Title)
	})
}

func (r *Room) perceiveFilePart(ctx context.Context, p *model.Part) bool {
	if p == nil || p.Kind != model.PartFile || p.Summary != "" {
		return false
	}
	if p.FileSize > 0 && p.FileSize > maxInboundFileBytes {
		p.MediaStatus = "too_large"
		return true
	}
	var (
		raw   []byte
		fname string
		err   error
	)
	if ff, ok := r.mgr.Transport.(transport.FileFetcher); ok {
		raw, fname, err = ff.FetchFile(ctx, r.ch, p.URL, p.FileID, maxInboundFileBytes)
	} else if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
		raw, _, _, err = netutil.FetchLimited(ctx, r.mgr.httpBox.Get(), p.URL, maxInboundFileBytes, nil)
	} else {
		return false
	}
	if errors.Is(err, netutil.ErrResponseTooLarge) {
		p.MediaStatus = "too_large"
		return true
	}
	if err != nil || len(raw) == 0 {
		p.MediaStatus = "failed"
		if err != nil {
			r.mgr.Logger.Debug("group file perception fetch failed", "channel", r.ch, "title", p.Title, "err", err)
		}
		return true
	}
	name := cmp.Or(strings.TrimSpace(p.Title), strings.TrimSpace(fname))
	summary, ok := parser.ExtractDocumentText(ctx, name, p.MimeType, raw, 2500)
	if !ok {
		p.MediaStatus = "failed"
		return true
	}
	p.Summary, p.MediaStatus = summary, "ok"
	return true
}

func (r *Room) decodeAndAnnotateQR(p *model.Part, raw []byte, cfg *config.Config, record func([]string)) bool {
	found := parser.DecodeQRURLs(raw, cfg.LinkParser.IgnoreDomains, cfg.Tools.SSRFAllowHosts, cfg.LinkParser.MaxURLsPerMsg)
	if len(found) == 0 {
		return false
	}
	record(found)
	if qrNote := "[图片含二维码链接: " + strings.Join(found, ", ") + "]"; strings.TrimSpace(p.Text) == "" {
		p.Text = qrNote
	} else if !strings.Contains(p.Text, found[0]) {
		p.Text = strings.TrimSpace(p.Text) + " " + qrNote
	}
	return true
}

func (r *Room) runPerception(msg *model.Message, cfg *config.Config, blockingTurn bool) ([]model.Part, bool, []parsedLink) {
	percTimeout := pick(hasPartKind(msg.Parts, model.PartVideo), 45*time.Second, 20*time.Second)
	ctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, percTimeout)
	defer cancel()
	retention, linksOn := time.Duration(cfg.Frame.MediaRetentionHours)*time.Hour, r.linkParserEnabled(cfg)
	var changedFlag atomic.Bool
	var linkResults []*parser.Result
	var qrMu sync.Mutex
	var qrURLs []string
	recordQR := func(found []string) {
		qrMu.Lock()
		for _, u := range found {
			if !slices.Contains(qrURLs, u) {
				qrURLs = append(qrURLs, u)
			}
		}
		qrMu.Unlock()
	}

	hasLinkPart, linkTimeout := hasPartKind(msg.Parts, model.PartLink), intSec(posOr(cfg.LinkParser.TimeoutSec, 12))
	var msgForLinks model.Message
	if linksOn && !hasLinkPart {
		msgForLinks = cloneMessage(*msg)
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	qrScanned := make([]bool, len(msg.Parts))
	for i := range msg.Parts {
		switch p := &msg.Parts[i]; p.Kind {
		case model.PartImage:
			if p.SHA256 == "" {
				idx := i
				g.Go(func() error {
					raw := r.fetchInboundImage(gctx, p, int64(cfg.Frame.MaxImageMiB)<<20)
					asset, blob, ok := r.storeImageAssetBlob(gctx, msg.SenderID, raw, retention)
					if !ok {
						return nil
					}
					p.MediaID, p.SHA256, p.MimeType, p.Width, p.Height = asset.MediaID, asset.SHA256, asset.MimeType, asset.Width, asset.Height
					p.FrameCount, p.DurationMs = blob.FrameCount, blob.DurationMs
					changedFlag.Store(true)
					qrScanned[idx] = true
					if linksOn && blob.FrameCount <= 1 {
						r.decodeAndAnnotateQR(p, raw, cfg, recordQR)
					}
					if cfg.Sticker.AutoCollect && r.mgr.Policy != nil && !r.isMentionOnly() {
						hour := time.Now().In(cfg.Location()).Hour()
						if ok, err := r.mgr.Policy.EvalAutoCollectSticker(r.ch, policy.PolicyEnv{
							IsGroup: r.ch.IsGroup(), FromBot: msg.FromBot, IsAdmin: cfg.IsAdmin(msg.SenderID),
							IsNight: isNightHour(hour), Hour: hour, ImageKB: len(raw) / 1024, Rand: rand.Float64(),
						}); err == nil && ok {
							rawCopy := raw
							ext, sha, mime := blob.Ext, asset.SHA256, asset.MimeType
							select {
							case r.mgr.autoCollSem <- struct{}{}:
								r.mgr.wg.Go(func() {
									defer func() { <-r.mgr.autoCollSem }()
									acCtx, acCancel := context.WithTimeout(r.mgr.shutdownCtx, 15*time.Second)
									defer acCancel()
									r.autoCollectSticker(acCtx, cfg, rawCopy, ext, sha, mime)
								})
							default:
							}
						}
					}
					return nil
				})
			}
		case model.PartVideo:
			if cfg.Frame.IsVideoEnabled() && (p.SHA256 == "" || (blockingTurn && cfg.Frame.IsVideoASREnabled() && p.Transcript == "" && p.ASRStatus == "")) {
				if !blockingTurn && p.SHA256 == "" && cfg.Frame.VideoBGPerception == "off" {
					p.MediaStatus = "skipped"
					changedFlag.Store(true)
					continue
				}
				wantASR := cfg.Frame.IsVideoASREnabled() && (blockingTurn || cfg.Frame.VideoBGPerception == "full")
				g.Go(func() error {
					if r.perceiveVideoPart(gctx, msg.SenderID, p, cfg, retention, wantASR) {
						changedFlag.Store(true)
					}
					return nil
				})
			}
		case model.PartAudio:
			if p.Transcript == "" && p.FileID != "" && r.mgr.Transport != nil {
				g.Go(func() error {
					p.ASRStatus = "failed"
					if audioBytes, fname, err := r.mgr.Transport.FetchAudio(gctx, p.FileID, "wav"); err == nil {
						if text, terr := r.mgr.Hub.Transcribe(gctx, fname, audioBytes); terr == nil {
							p.Transcript, p.ASRStatus = text, "ok"
						}
					}
					changedFlag.Store(true)
					return nil
				})
			}
		case model.PartFile:
			if p.Summary == "" && p.MediaStatus == "" && (blockingTurn || parser.IsSupportedDocFilename(p.Title)) {
				if !parser.IsSupportedDocFilename(p.Title) {
					p.MediaStatus = "unsupported"
					continue
				}
				g.Go(func() error {
					if r.perceiveFilePart(gctx, p) {
						changedFlag.Store(true)
					}
					return nil
				})
			}
		case model.PartForward:
			if len(p.Nodes) == 0 && p.FileID != "" && r.mgr.Transport != nil {
				g.Go(func() error {
					if nodes, err := r.mgr.Transport.GetForward(gctx, p.FileID, 20); err == nil && len(nodes) > 0 {
						fg, fgCtx := errgroup.WithContext(gctx)
						fg.SetLimit(3)
						for ni := range nodes {
							idx := ni
							if nodes[idx].Kind == model.PartImage && nodes[idx].URL != "" && nodes[idx].SHA256 == "" {
								fg.Go(func() error {
									if fetched, _, ok := r.fetchLinkImagePartWithRaw(fgCtx, msg.SenderID, nodes[idx].URL, nil, cfg, retention); ok {
										fetched.Text, nodes[idx] = nodes[idx].Text, fetched
									}
									return nil
								})
							} else if nodes[idx].Kind == model.PartVideo && nodes[idx].SHA256 == "" && cfg.Frame.IsVideoEnabled() {
								fg.Go(func() error {
									r.perceiveVideoPart(fgCtx, msg.SenderID, &nodes[idx], cfg, retention, blockingTurn && cfg.Frame.IsVideoASREnabled())
									return nil
								})
							}
						}
						_ = fg.Wait()
						p.Nodes = nodes
						changedFlag.Store(true)
					}
					return nil
				})
			}
		}
	}

	if linksOn && !hasLinkPart {
		g.Go(func() error {
			lCtx, lCancel := context.WithTimeout(gctx, linkTimeout)
			defer lCancel()
			linkResults = r.mgr.Parser.ParseMessageLinks(lCtx, &msgForLinks, cfg.LinkParser.MaxURLsPerMsg)
			return nil
		})
	}
	_ = g.Wait()

	if blobs := r.blobs(); linksOn && len(linkResults) == 0 && len(qrURLs) == 0 && !hasLinkPart && blobs != nil {
		for i := range msg.Parts {
			if qrScanned[i] {
				continue
			}
			if p := &msg.Parts[i]; p.Kind == model.PartImage && p.SHA256 != "" && p.MimeType != "" && p.FrameCount <= 1 {
				if raw, err := os.ReadFile(blobs.PathFor(p.SHA256, p.MimeType)); err == nil && len(raw) > 0 && r.decodeAndAnnotateQR(p, raw, cfg, recordQR) {
					changedFlag.Store(true)
					break
				}
			}
		}
	}
	if len(qrURLs) > 0 && linksOn {
		for _, qr := range withTimeout(ctx, linkTimeout, func(c context.Context) []*parser.Result {
			return r.mgr.Parser.ParseRawURLs(c, qrURLs, cfg.LinkParser.MaxURLsPerMsg)
		}) {
			if qr != nil && (qr.CanonicalURL == "" || !slices.ContainsFunc(linkResults, func(ex *parser.Result) bool { return ex != nil && ex.CanonicalURL == qr.CanonicalURL })) {
				linkResults = append(linkResults, qr)
			}
		}
	}

	changed := changedFlag.Load()
	var parsedLinks []parsedLink
	if len(linkResults) > 0 {
		var linkChanged bool
		parsedLinks, linkChanged = r.attachParsedLinks(ctx, msg, linkResults, cfg, retention)
		changed = changed || linkChanged
	}
	if changed {
		_ = r.mgr.Store.PatchMessageParts(ctx, msg)
	}
	return slices.Clone(msg.Parts), changed, parsedLinks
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

func (r *Room) attachParsedLinks(ctx context.Context, msg *model.Message, linkResults []*parser.Result, cfg *config.Config, retention time.Duration) ([]parsedLink, bool) {
	var hasRichCard, hasExistingImg bool
	var cardSummaryText string
	for _, p := range msg.Parts {
		if p.Kind == model.PartCard && strings.TrimSpace(p.Title) != "" {
			hasRichCard, cardSummaryText = true, cardSummaryText+" "+strings.TrimSpace(p.Title)+" "+strings.TrimSpace(p.Summary)
		} else if p.Kind == model.PartImage {
			hasExistingImg = true
		}
	}
	isDirectTrigger, visionBudget, userNoURL := msg.MentionedBot || msg.RepliedToBot || !r.ch.IsGroup(), max(cfg.LinkParser.VisionImages, 0), stripURLsForDedup(msg.TextOnly())

	type visionTask struct {
		linkIdx          int
		isCover, ok      bool
		isVideoSB        bool
		res              *parser.Result
		url              string
		headers          map[string]string
		part             model.Part
		raw              []byte
	}
	var parsedLinks []parsedLink
	var vTasks []visionTask
	changed := false

	for _, res := range linkResults {
		compact := res.CompactForContext(pick(res.Platform == "bilibili", 700, 450))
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
		parsedLinks, changed = append(parsedLinks, parsedLink{res: res}), true

		if !hasExistingImg && len(vTasks) < visionBudget && r.mgr.Store != nil {
			canVideoSB := isDirectTrigger && cfg.Frame.IsVideoEnabled() && r.mgr.Parser != nil && r.mgr.Parser.HasSidecar() &&
				!res.HasTranscript && strings.TrimSpace(res.AISummary) == "" && len(res.Images) == 0 &&
				(res.DurationSec <= 0 || res.DurationSec <= posOr(cfg.Frame.MaxVideoDurationSec, 180)) &&
				((res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0) || (res.Video != nil && strings.TrimSpace(res.Video.URL) != ""))
			if canVideoSB {
				vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isVideoSB: true, res: res})
			} else if len(res.Images) > 0 {
				for _, img := range res.Images[:min(len(res.Images), visionBudget-len(vTasks))] {
					vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isCover: img.URL == res.CoverURL || res.CoverURL == "", url: img.URL, headers: img.Headers})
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
		hasVidTask := slices.ContainsFunc(vTasks, func(tk visionTask) bool { return tk.isVideoSB })
		vCtx, vCancel := context.WithTimeout(ctx, pick(hasVidTask, 12*time.Second, 3500*time.Millisecond))
		var vg errgroup.Group
		vg.SetLimit(3)
		for i := range vTasks {
			vg.Go(func() error {
				tk := &vTasks[i]
				if tk.isVideoSB && tk.res != nil {
					vURL, hdrs := "", map[string]string(nil)
					if tk.res.Video != nil {
						vURL, hdrs = tk.res.Video.URL, tk.res.Video.Headers
					}
					wantASR := cfg.Frame.IsVideoASREnabled() && r.mgr.Hub != nil
					if analysis, aerr := r.mgr.Parser.AnalyzeVideoRemote(vCtx, vURL, tk.res.VideoBvid, tk.res.VideoCid, hdrs, parser.VideoAnalyzeOptions{
						MaxFrames: posOr(cfg.Frame.VideoGridFrames, 6), MaxDim: posOr(cfg.Frame.ImageMaxDim, 1280),
						ExtractAudio: wantASR, MaxAudioDurationSec: posOr(cfg.Frame.MaxVideoDurationSec, 180),
						MaxBytes: int64(posOr(cfg.LinkParser.MaxVideoMiB, 20)) << 20,
					}); aerr == nil && analysis != nil && len(analysis.StoryboardJPEG) > 0 {
						if asset, blob, ok := r.storeVideoStoryboard(vCtx, msg.SenderID, analysis.StoryboardJPEG, nil, analysis.FrameCount, cmp.Or(analysis.DurationMs, tk.res.DurationSec*1000), retention); ok {
							vp := model.Part{
								Kind: model.PartVideo, URL: tk.res.CanonicalURL, MediaID: asset.MediaID, SHA256: asset.SHA256,
								MimeType: asset.MimeType, Width: asset.Width, Height: asset.Height, FrameCount: blob.FrameCount,
								DurationMs: cmp.Or(analysis.DurationMs, tk.res.DurationSec*1000), MediaStatus: "ok",
							}
							if wantASR && len(analysis.AudioBytes) > 0 {
								if tr, terr := r.mgr.Hub.TranscribeWithTimeout(vCtx, analysis.AudioFilename, analysis.AudioBytes, 10*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
									vp.Transcript, vp.ASRStatus = strings.TrimSpace(tr), "ok"
								}
							}
							tk.part, tk.ok = vp, true
							return nil
						}
					}
					// Fallback to cover thumbnail if video storyboard extraction failed.
					if tk.res.CoverURL != "" {
						hdrs := tk.res.CoverHeaders
						if len(hdrs) == 0 && tk.res.Platform == "bilibili" {
							hdrs = map[string]string{"Referer": "https://www.bilibili.com/"}
						}
						if part, raw, ok := r.fetchLinkImagePartWithRaw(vCtx, msg.SenderID, tk.res.CoverURL, hdrs, cfg, retention); ok {
							tk.part, tk.ok = part, true
							if len(raw) <= 8<<20 {
								tk.raw = raw
							}
						}
					}
					return nil
				}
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
				if len(tk.raw) > 0 && len(parsedLinks[tk.linkIdx].cover) == 0 {
					parsedLinks[tk.linkIdx].cover = tk.raw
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
	if asset, blob, ok := r.storeImageAssetBlob(cctx, senderID, raw, retention); ok {
		return model.Part{Kind: model.PartImage, URL: imgURL, MediaID: asset.MediaID, SHA256: asset.SHA256, MimeType: asset.MimeType, Width: asset.Width, Height: asset.Height, FrameCount: blob.FrameCount, DurationMs: blob.DurationMs}, raw, true
	}
	return model.Part{}, nil, false
}

func channelInList(list []string, ch model.ChannelID) bool {
	id, nat, sk := string(ch), ch.NativeID(), ch.ShortKey()
	return slices.ContainsFunc(list, func(s string) bool { return s == id || s == nat || (sk != "" && s == sk) })
}

func (r *Room) autoCollectSticker(ctx context.Context, cfg *config.Config, raw []byte, fallbackExt, canonicalSHA, canonicalMime string) {
	var draftIntent string
	if r.decisionConfigured(cfg) {
		checkBytes, checkMime := raw, cmp.Or(canonicalMime, "image/jpeg")
		if blobs := r.blobs(); blobs != nil && canonicalSHA != "" && canonicalMime != "" {
			if canon, err := os.ReadFile(blobs.PathFor(canonicalSHA, canonicalMime)); err == nil && len(canon) > 0 {
				checkBytes, checkMime = canon, canonicalMime
			}
		}
		allow, mood := r.checkAutoCollectStickerDecision(ctx, cfg, checkBytes, checkMime)
		if !allow {
			return
		}
		if desc := strings.TrimSpace(stickerMoodChoiceCriteria[mood]); desc != "" {
			draftIntent = desc
		}
	}
	sum := sha256.Sum256(raw)
	ext := cmp.Or(fallbackExt, ".png")
	if ce, _, ok := store.DetectAnimatedKind(raw); ok {
		switch ce {
		case ".raw.gif":
			ext = ".gif"
		case ".raw.webp":
			ext = ".webp"
		case ".raw.apng":
			ext = ".png"
		}
	}
	hash, pack := hex.EncodeToString(sum[:]), cmp.Or(cfg.Sticker.DefaultPack, "default")
	dir, name := filepath.Join(cfg.Sticker.PackDir, pack), hash[:16]+ext
	if os.MkdirAll(dir, 0o755) != nil {
		return
	}
	dst := filepath.Join(dir, name)
	if _, err := os.Stat(dst); os.IsNotExist(err) {
		_ = os.WriteFile(dst, raw, 0o644)
	}
	_ = r.mgr.Store.UpsertSticker(ctx, model.Sticker{StickerID: "stk_" + hash[:12], PackID: pack, SHA256: hash, RelPath: filepath.Join(pack, name), Status: "needs_review", IntentText: draftIntent, CreatedAt: time.Now()}, nil, nil)
}

// --- +1 Repeater & System Triggers ---

var (
	likelyBotCmdExact    = strings.Fields("fx poly help ping status")
	likelyBotCmdPrefixes = []string{"/", "!", ".", "！", "。", "bn", "poly ", "fx "}
)

func (r *Room) isObservedBotCommand(txt string, now time.Time) bool {
	return r.botCommandPhrases.has(strings.ToLower(strings.TrimSpace(txt)), now, 6*time.Hour)
}
func isLikelyBotCommandPhrase(txt string) bool {
	low := strings.ToLower(strings.TrimSpace(txt))
	return low == "" || slices.Contains(likelyBotCmdExact, low) || slices.ContainsFunc(likelyBotCmdPrefixes, func(p string) bool { return strings.HasPrefix(low, p) })
}

func (r *Room) tryPlusOne(ctx context.Context, msg *model.Message, cfg *config.Config) plusOneAction {
	txt, now := strings.TrimSpace(msg.PlainText()), time.Now()
	norm := strings.ToLower(txt)
	if runes := []rune(txt); len(runes) < 2 || len(runes) > 24 || strings.Contains(txt, "\n") ||
		isLikelyBotCommandPhrase(txt) || r.isObservedBotCommand(txt, now) || r.isRecentBotPhrase(txt, now) ||
		r.recentPlusOnePhrases.has(norm, now, 3*time.Hour) || isUnsafePlusOnePhrase(txt) {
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
		r.recentPlusOnePhrases.set(norm, now, 64, 3*time.Hour)
		r.pushPending(cloneMessage(*msg))
		if r.mgr.Transport != nil && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 {
			expEpoch, botName, msgCntAtTrig := r.epoch.Load(), r.botDisplayName(cfg), r.msgCount.Load()
			delay := secDur(1.2 + rand.Float64()*2.0)
			useDecisionSafe := r.decisionEnabled(cfg)
			r.mgr.wg.Go(func() {
				safeCh := make(chan bool, 1)
				if useDecisionSafe {
					go func() { safeCh <- r.checkPlusOneSafe(r.mgr.shutdownCtx, txt) }()
				} else {
					safeCh <- true
				}
				if !sleepOrCtx(r.mgr.shutdownCtx, delay) || !r.stillValid(expEpoch) || r.msgCount.Load() > msgCntAtTrig+1 {
					return
				}
				select {
				case safe := <-safeCh:
					if !safe {
						return
					}
				case <-time.After(800 * time.Millisecond):
					return
				case <-r.mgr.shutdownCtx.Done():
					return
				}
				if pid, err := r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, txt, transport.SendOptions{}); err == nil {
					bm := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, model.Part{Kind: model.PartText, Text: txt})
					r.post(func() {
						if expEpoch == r.epoch.Load() {
							r.pushPending(bm)
						}
					})
				}
			})
		}
		return plusOneEcho
	}
	if cfg.Policy.PlusOne.BreakProb > 0 && roll < cfg.Policy.PlusOne.RepeatProb+cfg.Policy.PlusOne.BreakProb {
		r.lastPlusOne = now
		r.recentPlusOnePhrases.set(norm, now, 64, 3*time.Hour)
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
	prefix := pick(ev.Kind == "price_alert", "[Price Alert Trigger] ", pick(ev.Kind == "travel", "[Travel Event] ", "[Scheduled Trigger] "))
	trigMsg := model.Message{ChannelID: r.ch, SenderID: "system", SenderName: "System", Parts: []model.Part{{Kind: model.PartText, Text: prefix + ev.Prompt}}, CreatedAt: ev.CreatedAt}
	r.pushPending(trigMsg)
	r.armTrigger(trigMsg, pick(ev.Kind == "travel", "travel", "cron"), false, time.Now())
	return true
}

// --- Turn Execution & Delivery ---

func (r *Room) startTurn(trig triggerState) {
	cfg, startEpoch, now := r.mgr.Config.Get(), r.epoch.Load(), time.Now()
	batch := pick(len(r.pendingMsgs) > 0, slices.Clone(r.pendingMsgs), []model.Message{trig.msg})
	r.pendingMsgs = nil
	seenCopy, tailEmojisCopy, lastSegID := maps.Clone(r.seenInSegment), slices.Clone(r.recentTailEmojis), r.lastSegID

	trig.reactAllowed = !(trig.kind == "link" && strings.TrimSpace(cfg.LinkParser.ReactionEmojiID) != "") &&
		!(cfg.Policy.ProactiveCooldownSec > 0 && sinceRecent(r.lastProactiveReact, now, intSec(max(cfg.Policy.ProactiveCooldownSec*5, 300)))) &&
		!(trig.msg.SenderID != "" && r.lastReactByUser.has(trig.msg.SenderID, now, 15*time.Minute))
	trig.recentReactEmojis = slices.Clone(r.recentReactEmojis)

	turnCtx, cancel := context.WithCancel(r.mgr.shutdownCtx)
	r.turnActive = true
	r.turnBusy.Store(true)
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
			r.turnCancel, r.turnTriggerKind, r.turnTriggerSender, r.turnTriggerMsg, r.turnEnqueuedAt = nil, "", "", model.Message{}, time.Time{}
			if out.committed {
				r.turnSuperseded = 0
			}
			r.applyTurnOutcome(out)
			if r.pendingTrigger != nil && !r.debounceArmed {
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
		r.recentTailEmojis = pick(out.tailEmoji != "", appendCapped(r.recentTailEmojis, 3, out.tailEmoji), nil)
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
	if selfID, botName := r.selfID(), r.botDisplayName(cfg); botName != "" {
		snap.BotIdentity = "群内昵称: " + botName + pick(selfID != "", " | 你的 QQ 号(ID): "+selfID, "")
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
		decision, annoyed := r.runProactiveGateWithAnnoyed(ctx, trig, cfg)
		if annoyed {
			outcome.proactiveAnnoyed = true
		}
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
					outcome.proactiveActed, outcome.proactiveReactEmoji, outcome.proactiveReactTarget = true, emoji, trig.msg.SenderName
					r.mgr.Logger.Info("proactive gate reacted", "channel", r.ch, "emoji", emoji)
				}
			}
			return outcome
		}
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

	// Run bounded pre-turn recall concurrently with decision routing + segment setup so
	// its latency (15..400ms) is hidden behind the routing call instead of serialized.
	var recallCh chan memory.QuickRecallMeta
	var cancelRecall context.CancelFunc
	if r.mgr.Memory != nil && (isExplicitTriggerKind(trig.kind) || trig.kind == "thread") && (routeCh != nil || regexDomain != AdvisoryDomainNone || regexRecall) {
		if qText := buildQuickRecallQuery(trig, batch); qText != "" {
			var recallCtx context.Context
			recallCtx, cancelRecall = context.WithCancel(ctx)
			defer cancelRecall()
			recallCh = make(chan memory.QuickRecallMeta, 1)
			go func() { recallCh <- r.mgr.Memory.QuickRecallWithMeta(recallCtx, r.ch, qText, 3) }()
		}
	}

	var toolsHash string
	if r.mgr.Registry != nil {
		toolsHash = r.mgr.Registry.Hash()
	}
	trigMsgs := append(slices.Clone(trig.extraTriggers), trig.msg)
	referencedTargets := r.referencedHumanIDs(ctx, trigMsgs, 2)
	activeMembers := prioritizedMembers(trigMsgs, referencedTargets, batch)
	seg, closedSeg, err := r.mgr.Frames.EnsureActiveSegmentWithClose(
		ctx, r.ch, startEpoch, frame.ScopeHash(cfg.PersonaHash, toolsHash, cfg.Models.Primary.Model),
		func(sctx context.Context) (frame.SnapshotInput, error) {
			return r.buildSegmentSnapshot(sctx, activeMembers, cfg)
		},
		func(sctx context.Context, closed *store.SegmentRecord) string {
			return withTimeout(sctx, 2*time.Second, func(c context.Context) string { return r.mgr.generateSegmentSummary(c, closed) })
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
	var newMemberDelta []string
	if seg.ID != lastSegID {
		// Only mark members whose cards actually survived snapshot budget truncation as seen,
		// so truncated members are cleanly injected via MemberCardDelta when they speak later.
		included := extractSnapshotMemberIDs(seg.PinnedSnapshot)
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
	if needQuickRecall && recallCh != nil {
		var qr memory.QuickRecallMeta
		select {
		case qr = <-recallCh:
		case <-ctx.Done():
		}
		if qr.Text != "" {
			block := "[相关群记忆参考]\n" + util.ClipRunes(strings.TrimSpace(qr.Text), 360)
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

	if modeTag := buildTurnModeTag(trig, advisoryDomain); modeTag != "" {
		if strings.TrimSpace(userPayload.Text) != "" {
			userPayload.Text += "\n" + modeTag
		} else {
			userPayload.Text = modeTag
		}
	}
	ephemeralHint := buildPresenceEphemeralHint(trig, advisoryMode)

	turnIn := agent.TurnInput{
		ChannelID: r.ch, Epoch: startEpoch, Segment: seg, PersonaText: cfg.PersonaText,
		UserPayload: userPayload, EphemeralHint: ephemeralHint,
		SenderID: trig.msg.SenderID, SenderName: trig.msg.SenderName, IsAdmin: cfg.IsAdmin(trig.msg.SenderID),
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
			// Cap casual-chat primary latency so upstream tail stalls fail over promptly to primary_fallback.
			turnIn.PrimaryTimeout = 35 * time.Second
		}
	}
	var earlySentItem *model.SentItem
	if !advisoryMode && isExplicitTriggerKind(trig.kind) && !trig.soloMonologue && r.mgr.Transport != nil && cfg.Policy.MaxReplyBubbles != 1 {
		turnIn.OnEarlyBubble = func(cand string) bool {
			if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
				return false
			}
			if r.ch.IsGroup() && cfg.Policy.MaxMsgsPerMin > 0 && r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin) < 3 {
				return false
			}
			sanitized := SanitizeReplyMarkdown(cand)
			sanitized = stripRepeatedTailEmoji(sanitized, recentTailEmojis)
			if sanitized != cand || sanitized == "" {
				return false
			}
			replyTo, mentionUser := SmartReplyDecoration(trig, int(r.msgCount.Load()-trig.enqMsgCnt), cfg.Policy)
			if !r.ensureSlot(ctx, cfg) || r.epoch.Load() != startEpoch {
				return false
			}
			pid, serr := r.sendText(ctx, cfg, 0, sanitized, transport.SendOptions{ReplyToMsgID: replyTo, MentionUserID: mentionUser})
			if serr != nil {
				return false
			}
			botName := r.botDisplayName(cfg)
			r.recordBotMessage(ctx, pid, botName, model.Part{Kind: model.PartText, Text: sanitized})
			earlySentItem = &model.SentItem{Kind: "text", PlatformMsgID: pid, Text: sanitized, SentAt: time.Now().UnixMilli()}
			return true
		}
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

	if out.Skipped && out.Text == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" && out.ReactEmoji == "" && out.StealMediaID == "" {
		if (trig.kind == "mention" || trig.kind == "dm") && !trig.soloMonologue && !allowGracefulSkipOnExplicit(trig.msg) {
			r.mgr.Logger.Warn("overrode unexpected skip on explicit trigger", "channel", r.ch, "trigger", trig.kind, "seg_id", seg.ID)
			out.Skipped = false
			if r.mgr.Stickers != nil && cfg.Sticker.Enabled {
				out.StickerIntent = "歪头疑惑 探头看你"
				out.NewFrames = append(out.NewFrames, frame.StoredFramePayload{Role: "assistant", Text: "[[sticker: " + out.StickerIntent + "]]"})
			} else {
				out.Text = "？"
				out.NewFrames = append(out.NewFrames, frame.StoredFramePayload{Role: "assistant", Text: out.Text})
			}
		} else {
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
		return outcome
	}

	cleanOutText := SanitizeReplyMarkdown(out.Text)
	reactEmoji := normalizeQQEmojiID(out.ReactEmoji)
	if !advisoryMode && cleanOutText != "" {
		cleanOutText = stripRepeatedTailEmoji(cleanOutText, recentTailEmojis)
	}
	outcome.tailEmoji = extractTrailingEmoji(cleanOutText)
	if cleanOutText != out.Text && len(out.NewFrames) > 0 && out.NewFrames[len(out.NewFrames)-1].Role == "assistant" {
		if repl := cmp.Or(cleanOutText, pick(out.StickerIntent != "", "[[sticker: "+out.StickerIntent+"]]", ""), pick(out.StealMediaID != "", "[[steal: "+out.StealMediaID+"]]", ""), pick(reactEmoji != "", "[[react: "+qqEmojiDisplayName(reactEmoji)+"]]", "")); repl != "" {
			out.NewFrames[len(out.NewFrames)-1].Text = repl
		}
	}
	if cleanOutText == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" && reactEmoji == "" && out.StealMediaID == "" {
		r.mgr.Logger.Warn("dropped empty reply after output sanitization", "channel", r.ch, "trigger", trig.kind)
		return outcome
	}

	bubblePolicy, cleanRuneLen := cfg.Policy, len([]rune(strings.TrimSpace(cleanOutText)))
	if trig.soloMonologue && !advisoryMode {
		bubblePolicy.MaxReplyBubbles = 1
	} else if r.ch.IsGroup() && !advisoryMode && cfg.Policy.MaxMsgsPerMin > 0 {
		if rem := r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin); rem <= 2 {
			bubblePolicy.MaxReplyBubbles = 1
		} else if rem <= 4 {
			bubblePolicy.MaxReplyBubbles = min(posOr(bubblePolicy.MaxReplyBubbles, 3), 2)
		}
	}
	var forwardLead string
	var forwardNodeTexts []string
	fwdMin := pick(len(out.DirectMedia) > 0 && cfg.Policy.Advisory.ForwardMinChars > 0, max(cfg.Policy.Advisory.ForwardMinChars*2, 700), cfg.Policy.Advisory.ForwardMinChars)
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
		(cfg.Policy.Poke.AfterReplyMaxChars <= 0 || cleanRuneLen <= cfg.Policy.Poke.AfterReplyMaxChars) && rand.Float64() < cfg.Policy.Poke.AfterReplyProb

	plan := model.TurnPlan{
		ChannelID: r.ch, Epoch: startEpoch, SegmentID: seg.ID, TriggerMsgID: trig.msg.PlatformMsgID, TriggerUserID: trig.msg.SenderID,
		TriggerKind: trig.kind, Advisory: advisoryMode, RawText: cleanOutText, Bubbles: FormatBubblesWithMode(cleanOutText, bubblePolicy, advisoryMode),
		ForwardLead: forwardLead, ForwardNodes: forwardNodeTexts, DirectMedia: out.DirectMedia,
		StickerIntent: out.StickerIntent, ReactEmoji: reactEmoji, StealMediaID: out.StealMediaID,
		ReplyToMsgID: replyTo, MentionUserID: mentionUser, PokeAfterReply: pokeAfter,
	}
	if !r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseDelivering) || ctx.Err() != nil {
		return outcome
	}
	if r.deliverPlanWithEarly(ctx, seg, plan, out.NewFrames, out.TrimUpToIndex, out.ContentFilterRecovered, out.Stats, trig, cfg, earlySentItem) {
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

func (r *Room) deliverPlan(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config) bool {
	return r.deliverPlanWithEarly(ctx, seg, plan, newFrames, trimUpToIdx, contentFilterRecovered, stats, trig, cfg, nil)
}

func (r *Room) deliverPlanWithEarly(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config, earlySent *model.SentItem) bool {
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
		var bubblesOK atomic.Bool
		if !stickerOnly && plan.StickerIntent != "" && r.mgr.Stickers != nil &&
			(!r.ch.IsGroup() || r.outboundRemaining(time.Now(), maxPerMin) >= 2) {
			bubblesDoneCh = make(chan struct{})
			defer close(bubblesDoneCh)
			ctxQ := trig.msg.PlainText() + " -> " + plan.RawText
			stickerDispatched = true
			r.dispatchStickerAsync(plan.Epoch, plan.StickerIntent, ctxQ, cfg, func(sctx context.Context) (bool, error) {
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
				return r.mgr.Transport.SendForward(c, r.ch, fnodes, ExtractGuideTitle(plan.RawText, botName))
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
				if len(plan.Bubbles) > 0 && strings.TrimSpace(plan.Bubbles[0]) == earlySent.Text {
					startIdx = 1
				}
			}
			for i := startIdx; i < len(plan.Bubbles); i++ {
				b := plan.Bubbles[i]
				if !waitReady(pick(i > 0, bubbleDelay(b, cfg.Policy.BubbleTypingDelayMax), 0)) {
					break
				}
				pid, err := r.sendText(ctx, cfg, 0, b, pick(i == 0, firstOpts, transport.SendOptions{}))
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
					fail(err)
				} else {
					addSent("react", plan.TriggerMsgID, plan.ReactEmoji, "")
				}
			} else {
				mid, emoji, expEp := plan.TriggerMsgID, plan.ReactEmoji, plan.Epoch
				r.mgr.wg.Go(func() {
					if sleepOrCtx(r.mgr.shutdownCtx, 350*time.Millisecond) && r.stillValid(expEp) {
						doTimeout(r.mgr.shutdownCtx, 3*time.Second, func(c context.Context) { _ = r.mgr.Transport.SendReaction(c, r.ch, mid, emoji) })
					}
				})
			}
		}

		// 4. Optional playful poke after concise reply.
		if status == model.DeliverySent && plan.PokeAfterReply && plan.TriggerUserID != "" {
			r.schedulePoke(plan.TriggerUserID, posOr(secDur(cfg.Policy.Poke.AfterReplyDelaySec), 500*time.Millisecond), plan.Epoch)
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
	hitPct := pick(stats.PromptTokens > 0, float64(stats.CachedTokens)*100.0/float64(max(stats.PromptTokens, 1)), 0.0)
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

var directTriggerTags = map[string]string{
	"plus_one_break": "[触发: 复读打断]",
	"poke_bystander": "[触发: 旁观互戳]",
	"recall_gossip":  "[触发: 撤回吃瓜]",
	"link":           "[触发: 链接点评]",
	"bystander":      "[触发: 群友接茬]",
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

// buildTurnModeTag returns a tiny, immutable mode/trigger marker committed inside the user frame
// so Turn N and Turn N+1 share 100% byte-identical KV prefixes (static SOP rules live in [msg 0]).
func buildTurnModeTag(trig triggerState, advisoryDomain AdvisoryDomain) string {
	advisoryMode := advisoryDomain != AdvisoryDomainNone
	var tag string
	switch {
	case trig.soloMonologue && !advisoryMode:
		tag = "[触发: 防刷屏极简]"
	case directTriggerTags[trig.kind] != "":
		tag = directTriggerTags[trig.kind]
	case trig.kind == "nickname" && !advisoryMode:
		tag = "[触发: 昵称提及]"
	case trig.kind == "proactive" && !advisoryMode:
		tag = "[触发: 主动插话]"
	case advisoryDomain == AdvisoryDomainTravel:
		tag = "[模式: 旅游攻略]"
	case advisoryDomain == AdvisoryDomainFinance:
		tag = "[模式: 金融研判]"
	case advisoryDomain == AdvisoryDomainTech:
		tag = "[模式: 技术排错]"
	case advisoryMode:
		tag = "[模式: 攻略咨询]"
	case trig.kind == "thread" && !hasPartKind(trig.msg.Parts, model.PartImage, model.PartVideo, model.PartAudio, model.PartCard, model.PartFile, model.PartForward, model.PartLink) && len([]rune(strings.TrimSpace(trig.msg.TextOnly()))) <= 6:
		tag = "[触发: 续聊短句]"
	}
	if trig.botInFlight && !advisoryMode && trig.kind != "cron" && trig.kind != "travel" {
		tag = strings.TrimPrefix(tag+"\n[瞬时状态: 航班途中信号不太稳，回话简短随口]", "\n")
	}
	if len(trig.extraTriggers) > 0 {
		return strings.TrimPrefix(tag+"\n[触发: 多人同时找你]", "\n")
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
	}
	base := fmt.Sprintf("你是群友“%s”，%s\n- \"ignore\"：%s\n- \"reply\"：%s\n", botName, intro, ignoreRule, replyRule)
	if !reactAllowed {
		return base + "\n只输出严格 JSON：{\"action\":\"reply\"|\"ignore\",\"emoji_id\":\"\"}"
	}
	recentNote := pick(!isLink && len(recentReacts) > 0, "\n近期本群刚贴过的表情ID（绝不要重复使用最近用过的ID，尤其禁止连续刷 182）："+strings.Join(recentReacts, ", "), "")
	return base + "- \"react\"：" + reactRule + recentNote + "\n\n只输出严格 JSON：{\"action\":\"reply\"|\"react\"|\"ignore\",\"emoji_id\":\"数字ID或空字符串\"}"
}

func (r *Room) runProactiveGate(ctx context.Context, trig triggerState, cfg *config.Config) string {
	dec, _ := r.runProactiveGateWithAnnoyed(ctx, trig, cfg)
	return dec
}

func (r *Room) runProactiveGateWithAnnoyed(ctx context.Context, trig triggerState, cfg *config.Config) (string, bool) {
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
	if dec, annoyed, ok := r.runProactiveGateDecision(ctx, trig, cfg, transcript); ok {
		return dec, annoyed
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
			return "reply", false
		case "react":
			if eid := normalizeQQEmojiID(res.EmojiID); eid != "" {
				return "react:" + eid, false
			}
		}
	}
	return "ignore", false
}

func (m *Manager) defaultBotName() string {
	if m != nil && m.Config != nil {
		if cfg := m.Config.Get(); cfg != nil {
			for _, n := range cfg.Policy.Nicknames {
				if t := strings.TrimSpace(n); t != "" {
					return t
				}
			}
		}
	}
	return "fatfish"
}

func (m *Manager) generateSegmentSummary(ctx context.Context, seg *store.SegmentRecord) string {
	if seg == nil || m.Hub == nil || m.Store == nil {
		return ""
	}
	frames, err := m.Store.ListFrames(ctx, seg.ID)
	if err != nil || len(frames) == 0 {
		return ""
	}
	botName := m.defaultBotName()
	var lines []string
	for _, f := range frames {
		if f.Role == "tool" {
			continue
		}
		var p frame.StoredFramePayload
		if json.Unmarshal([]byte(f.PayloadJSON), &p) == nil && p.Text != "" {
			if cleaned := stripRuntimeHintLines(p.Text); cleaned != "" {
				prefix := "群聊记录: "
				if f.Role == "assistant" {
					prefix = botName + "(你自己): "
				}
				lines = append(lines, prefix+cleaned)
			}
		}
	}
	if len(lines) == 0 {
		return ""
	}
	resp, err := m.Hub.Chat(ctx, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: fmt.Sprintf("你是群友“%s”。用简体中文简明概括这段已结束群聊的脉络与未完结话题（不超过120字），纯文本不要Markdown标题或列表；严格区分群友发言与「%s(你自己)」的回复，绝不要把群友提问写成“你询问...”或把自己称作“助手”；若涉及粗俗、色情、敏感或争吵细节，必须中性脱敏概括（如“聊了成人玩笑”），绝不复述露骨词汇、脏话或直接照抄原聊天记录。绝对不要输出 [[skip]] 或任何控制标签。", botName, botName)},
			{Role: "user", Content: strings.Join(lines, "\n")},
		},
		MaxTokens: 256, ChatTemplateKwargs: map[string]any{"enable_thinking": false},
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
	if !util.ContainsAny(s, "[提示:", "[模式:", "[触发:", "[系统注记:", "[其他Bot]") {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(strings.Join(slices.DeleteFunc(strings.Split(s, "\n"), func(line string) bool {
		tr := strings.TrimSpace(line)
		return strings.HasPrefix(tr, "[提示:") || strings.HasPrefix(tr, "[模式:") || strings.HasPrefix(tr, "[触发:") || strings.HasPrefix(tr, "[系统注记:") || strings.Contains(tr, "] [其他Bot] ")
	}), "\n"))
}

func (m *Manager) summarizeClosedSegment(seg *store.SegmentRecord) {
	if strings.TrimSpace(seg.SummaryText) == "" {
		sCtx, cancel := context.WithTimeout(m.shutdownCtx, 45*time.Second)
		if summary := m.generateSegmentSummary(sCtx, seg); summary != "" {
			_ = m.Store.CloseSegment(sCtx, seg.ID, summary)
		}
		cancel()
	}
	if m.Memory == nil || m.shutdownCtx.Err() != nil {
		return
	}
	// Run ordered, checkpoint-advancing incremental distillation (non-blocking if hourly distill
	// already holds the channel lock) instead of carving out-of-band range episodes that cause
	// partial-overlap window skips.
	role, distillTimeout := "fast", 60*time.Second
	if cfg := m.Config.Get(); cfg != nil && cfg.Models.Distill.IsEnabled() && (m.Hub == nil || !m.Hub.IsCircuitOpen("distill")) {
		role, distillTimeout = "distill", intSec(posOr(cfg.Models.Distill.TimeoutSec, 180))
	}
	runDistill := func(r string, timeout time.Duration) (int, error) {
		var n int
		err := withTimeout(m.shutdownCtx, timeout, func(c context.Context) error {
			var derr error
			n, derr = m.Memory.TryDistillIncrementalWithRole(c, seg.ChannelID, r, 2)
			return derr
		})
		return n, err
	}
	if _, derr := runDistill(role, distillTimeout); derr != nil {
		if role == "distill" && m.shutdownCtx.Err() == nil {
			if _, fbErr := runDistill("fast", 60*time.Second); fbErr == nil {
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
	_, botID, _, _, _ := model.ParseChannelID(r.ch)
	return strings.TrimSpace(botID)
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
	now := time.Now()
	if item, ok := r.memberCache[memberID]; ok {
		if item.displayName != "" {
			return item.displayName
		}
		if now.Sub(item.updatedAt) < 5*time.Minute {
			return ""
		}
	}
	if name, err := r.mgr.Store.GetMemberName(ctx, r.ch, memberID); err == nil && name != "" {
		r.memberCache[memberID] = memberCacheItem{displayName: name, updatedAt: now}
		return name
	}
	r.memberCache[memberID] = memberCacheItem{updatedAt: now}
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
			target := cmp.Or(r.lookupMemberName(ctx, p.TargetID), p.TargetID)
			p.Text = pick(msg.PokedBot, "[戳了你]", pick(target != "", "[戳了 "+target+"]", "[戳了别人]"))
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
	r.recentBotTurns = pruneStamps(r.recentBotTurns, now.Add(-3*time.Minute))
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
		r.recentBotTurns = appendCapped(pruneStamps(r.recentBotTurns, now.Add(-3*time.Minute)), 16, userStamp{userID: userID, at: now, advisory: advisory})
	}
}
func (r *Room) recordRecentBotPhrase(phrase string, now time.Time) {
	r.recentBotPhrases.set(strings.ToLower(strings.TrimSpace(phrase)), now, 32, 3*time.Minute)
}
func (r *Room) isRecentBotPhrase(phrase string, now time.Time) bool {
	return r.recentBotPhrases.has(strings.ToLower(strings.TrimSpace(phrase)), now, 2*time.Minute)
}

func (r *Room) maybeSupersedeInFlightTurn(senderID, newTrigKind string, now time.Time) {
	if !r.turnActive || r.turnCancel == nil || senderID == "" || r.turnTriggerSender != senderID || (newTrigKind != "mention" && newTrigKind != "reply") {
		return
	}
	supersedeImplicit := r.turnTriggerKind == "thread" || r.turnTriggerKind == "proactive"
	supersedeRapid := (r.turnTriggerKind == "mention" || r.turnTriggerKind == "reply") && sinceRecent(r.turnEnqueuedAt, now, 10*time.Second) && r.turnSuperseded < 1
	if (supersedeImplicit || supersedeRapid) && r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseCancelling) {
		if supersedeRapid {
			r.turnSuperseded++
		}
		r.turnCancel()
	}
}

// tryMergeSameSenderBurst cancels an early in-flight explicit turn when the same user rapidly sends
// a follow-up message or image without re-@mentioning, so both messages are answered together.
func (r *Room) tryMergeSameSenderBurst(msg *model.Message, pol config.PolicyConfig, botSleeping, botInFlight, isLateNight, travelPresenceOK bool, now time.Time) (time.Duration, bool) {
	if !r.turnActive || r.turnCancel == nil || msg.SenderID == "" || r.turnTriggerSender != msg.SenderID ||
		!isExplicitTriggerKind(r.turnTriggerKind) || !sinceRecent(r.turnEnqueuedAt, now, 3500*time.Millisecond) || r.turnSuperseded >= 1 {
		return 0, false
	}
	if !r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseCancelling) {
		return 0, false
	}
	r.turnSuperseded++
	orig := cloneMessage(r.turnTriggerMsg)
	r.pendingTrigger = &triggerState{
		msg: cloneMessage(*msg), extraTriggers: []model.Message{orig}, kind: r.turnTriggerKind,
		botSleeping: botSleeping, botInFlight: botInFlight, isLateNight: isLateNight, travelPresenceOK: travelPresenceOK,
		advisoryDomain: r.threadAdvisoryDomain, enqueuedAt: now, enqMsgCnt: r.msgCount.Load(),
	}
	r.turnCancel()
	return secDur(posOr(pol.ExplicitDebounceSec, 0.8)), true
}

func (r *Room) matchChannelLore(ctx context.Context, text string, now time.Time) bool {
	if strings.TrimSpace(text) == "" || r.mgr == nil || r.mgr.Store == nil {
		return false
	}
	if r.loreLoadedAt.IsZero() || now.Sub(r.loreLoadedAt) >= 10*time.Minute {
		r.loreLoadedAt = now
		r.loreTerms = r.loreTerms[:0]
		if entries, err := r.mgr.Store.ListLore(ctx, r.ch, 20); err == nil {
			for _, l := range entries {
				if l.Confidence >= 0.55 {
					if term := strings.ToLower(strings.TrimSpace(l.Term)); len([]rune(term)) >= 2 {
						r.loreTerms = append(r.loreTerms, term)
					}
				}
			}
		}
	}
	return matchAnyKeyword(text, r.loreTerms)
}

func matchAnyKeyword(text string, keywords []string) bool {
	if len(keywords) == 0 || strings.TrimSpace(text) == "" {
		return false
	}
	return util.ContainsAny(strings.ToLower(text), keywords...)
}

// --- Natural Output Formatting & Text Heuristics ---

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
	periodLimit := pick(casualProse, 60, 25)
	formatLine := func(s string) string {
		if pol.SoftenCasualPunctuation && casualProse && util.ContainsAny(s, "——", "；") && !util.ContainsAny(s, "http://", "https://") {
			s = strings.TrimSpace(casualPunctReplacer.Replace(s))
			for strings.Contains(s, "  ") {
				s = strings.ReplaceAll(s, "  ", " ")
			}
		}
		if pol.StripTrailingPeriod {
			if rn := []rune(s); len(rn) > 1 && len(rn) <= periodLimit && rn[len(rn)-1] == '。' && rn[len(rn)-2] != '。' {
				return string(rn[:len(rn)-1])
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

// SmartReplyDecoration omits quote/@ when directly below target, quotes when displaced, never quotes pokes.
func SmartReplyDecoration(trig triggerState, msgsSinceTrigger int, pol config.PolicyConfig) (string, string) {
	if pol.SmartReplyDecoration && (msgsSinceTrigger <= 0 || trig.kind == "poke" || trig.kind == "poke_bystander" || trig.kind == "cron" || trig.kind == "dm") {
		return "", ""
	}
	return trig.msg.PlatformMsgID, ""
}

func bubbleDelay(bubble string, maxSec float64) time.Duration {
	return secDur(min(max((0.35+float64(len([]rune(bubble)))*0.035)*(0.7+rand.Float64()*0.6), 0.25), posOr(maxSec, 1.4)))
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

func (r *Room) isMemberQuiet(ctx context.Context, memberID string, now time.Time) bool {
	if r.mgr.Memory == nil || !isHumanID(memberID) {
		return false
	}
	if entry, ok := r.quietCache[memberID]; ok && now.Sub(entry.checkedAt) < 5*time.Minute {
		return entry.quiet
	}
	quiet := r.mgr.Memory.IsMemberQuiet(ctx, r.ch, memberID, now)
	if r.quietCache == nil {
		r.quietCache = make(map[string]quietCacheEntry)
	}
	if len(r.quietCache) > 256 {
		maps.DeleteFunc(r.quietCache, func(_ string, v quietCacheEntry) bool { return now.Sub(v.checkedAt) >= 5*time.Minute })
	}
	r.quietCache[memberID] = quietCacheEntry{quiet: quiet, checkedAt: now}
	return quiet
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
	casualPunctReplacer = strings.NewReplacer("——", " ", "；", "，")
	nonTextKindLabels   = map[model.PartKind]string{model.PartForward: "[合并转发]", model.PartAudio: "[语音]", model.PartVideo: "[视频]"}
	qqEmojiNames        = map[string]string{
		"76": "赞", "66": "爱心", "182": "笑哭", "179": "doge", "271": "吃瓜",
		"357": "裂开", "424": "续火", "181": "戳一戳", "269": "思考", "319": "比心",
	}
	qqEmojiAliases = map[string]string{
		"赞": "76", "👍": "76", "like": "76", "爱心": "66", "❤": "66", "❤️": "66", "heart": "66",
		"笑哭": "182", "😂": "182", "🤣": "182", "狗头": "179", "doge": "179", "🐶": "179",
		"吃瓜": "271", "🍉": "271", "裂开": "357", "无语": "357", "💔": "357",
		"续火": "424", "🔥": "424", "戳一戳": "181", "比心": "319",
	}
	trailingEmojiRe    = regexp.MustCompile("[\U0001F300-\U0001FAFF\u2600-\u27BF\U0001F000-\U0001F02F][\uFE0F\U0001F3FB-\U0001F3FF]*$")
	dismissalExact     = strings.Fields("退下 退下吧 你也退下 你也退下吧 你退下 你退下吧 闭嘴 闭嘴吧 你闭嘴 别说了 别插嘴 别插话 别接话 不用你管 没问你 没叫你 没让你说 一边去 一边玩去 先闭嘴 你先别说话 别说话 滚 滚蛋 爬 算了别说了")
	dismissalPrefixes  = strings.Fields("你也退下 你退下 先退下 别插嘴 别插话 没问你 没叫你")
	dismissalSuffixes  = strings.Fields("闭嘴 闭嘴吧 别插嘴 别插话 退下吧")
	complaintCommonKWs = strings.Fields("不要贴 很睿智 好睿智 想飞吗 真想飞 飞机票")
	complaintNickKWs   = strings.Fields("好烦 太烦 真烦 烦死 闭嘴 屏蔽 禁言 踢了 踢掉 踢出去 不想理 拉黑 吵死 刷屏 乱入 拱火 别理 滚 爬 关掉 关了 别贴 老是贴 贴表情")
	complaintEngageKWs = strings.Fields("好烦啊 太烦了 能不能禁言 给他踢了 把它踢了 给它踢了 都屏蔽了 已屏蔽 屏蔽了 随机乱入 草泥马 cnm 别插嘴 别插话 吵死了 别贴表情 老是给他发 发表情消息 送你飞 猪鼻吧 发错群了 谁问你了")
	unsafePlusOneKWs   = strings.Fields("前面的尾巴 鸡巴 几把 操你 草泥马 艹你 肏 死妈 尼玛 傻逼 猪鼻 弱智 智障 强奸 围奸 黄片 约炮 卖淫 卖银 性爱 做爱 口交 自慰 射精 高潮 阳痿 奶子 屁股 裸照 色图 涩图 瑟图 裸奔 吃屎 去死 自杀 紫砂 重开")
	explicitSkipOKKWs  = strings.Fields("晚安 睡吧 睡了 早点睡 拜拜 好的 嗯嗯 哈哈 哈哈哈 好吧 行吧 算了 凉拌 知道了 懂了 ok 嗯 哦")
)

func isRemovedFromGroupErr(err error) bool {
	if err == nil {
		return false
	}
	low := strings.ToLower(err.Error())
	return util.ContainsAny(low, "已被移出该群", "移出该群", "不在该群", "not in group") ||
		(strings.Contains(low, "sendmsg") && (strings.Contains(low, `"result": 110`) || strings.Contains(low, `"result":110`)))
}
func isUnsafePlusOnePhrase(txt string) bool {
	low := strings.ToLower(strings.TrimSpace(txt))
	return low == "" || util.ContainsAny(low, unsafePlusOneKWs...)
}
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
	return util.ContainsAny(low, complaintCommonKWs...) || (hitNickname && util.ContainsAny(low, complaintNickKWs...)) || (recentlyEngaged && util.ContainsAny(low, complaintEngageKWs...))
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
	return cmp.Or(strings.TrimRightFunc(strings.TrimSuffix(strings.TrimRightFunc(text, unicode.IsSpace), tail), unicode.IsSpace), text)
}
