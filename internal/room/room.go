package room

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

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
)

// Manager owns all Per-Channel Room Actors and routes events non-blockingly.
type Manager struct {
	cfgMgr   *config.Manager
	store    *store.Store
	policy   *policy.Engine
	hub      *infer.Hub
	frames   *frame.Builder
	runner   *agent.Runner
	memory   *memory.Service
	stickers *sticker.Engine
	travel   *travel.Service
	registry *tool.Registry
	parser   *parser.Service
	tr       transport.Transport
	httpMu   sync.RWMutex
	httpCli  *http.Client
	log      *slog.Logger

	mu       sync.RWMutex
	rooms    map[model.ChannelID]*Room
	draining atomic.Bool
	wg       sync.WaitGroup

	percSem        chan struct{} // Bounded async perception concurrency (SPEC §5.1)
	videoSem       chan struct{} // Strict 1-at-a-time video download/upload concurrency to protect 512MiB RAM
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
}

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

func NewManager(deps Dependencies) *Manager {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	var allowHosts []string
	linkParser := deps.Parser
	if deps.Config != nil && deps.Config.Get() != nil {
		cfg := deps.Config.Get()
		allowHosts = cfg.Tools.SSRFAllowHosts
		if linkParser == nil {
			opts := parserOptionsFromConfig(cfg)
			opts.Logger = deps.Logger
			linkParser = parser.NewService(opts)
		}
	}
	sdCtx, sdCancel := context.WithCancel(context.Background())
	return &Manager{
		cfgMgr:         deps.Config,
		store:          deps.Store,
		policy:         deps.Policy,
		hub:            deps.Hub,
		frames:         deps.Frames,
		runner:         deps.Runner,
		memory:         deps.Memory,
		stickers:       deps.Stickers,
		travel:         deps.Travel,
		registry:       deps.Registry,
		parser:         linkParser,
		tr:             deps.Transport,
		httpCli:        netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: 10 * time.Second, AllowHosts: allowHosts}),
		log:            deps.Logger,
		rooms:          make(map[model.ChannelID]*Room),
		percSem:        make(chan struct{}, 16),
		videoSem:       make(chan struct{}, 1),
		shutdownCtx:    sdCtx,
		shutdownCancel: sdCancel,
	}
}

// UpdateHTTPClient hot-reloads the SSRF-safe HTTP client when ssrf_allow_hosts changes.
func (m *Manager) UpdateHTTPClient(allowHosts []string) {
	cli := netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: 10 * time.Second, AllowHosts: allowHosts})
	m.httpMu.Lock()
	m.httpCli = cli
	m.httpMu.Unlock()
}

func parserOptionsFromConfig(cfg *config.Config) parser.Options {
	if cfg == nil {
		return parser.Options{}
	}
	return parser.Options{
		AllowHosts:        cfg.Tools.SSRFAllowHosts,
		Timeout:           time.Duration(cfg.LinkParser.TimeoutSec) * time.Second,
		CacheTTL:          time.Duration(cfg.LinkParser.CacheTTLSec) * time.Second,
		TwitterAPIBase:    cfg.LinkParser.TwitterAPIBase,
		ProxyURL:          cfg.LinkParser.ProxyURL,
		GitHubToken:       cfg.LinkParser.GitHubToken,
		BilibiliCookie:    cfg.LinkParser.BilibiliCookie,
		PlatformCookies:   cfg.LinkParser.PlatformCookies,
		DisabledPlatforms: cfg.LinkParser.DisabledPlatforms,
		IgnoreDomains:     cfg.LinkParser.IgnoreDomains,
	}
}

func (m *Manager) httpClient() *http.Client {
	m.httpMu.RLock()
	cli := m.httpCli
	m.httpMu.RUnlock()
	return cli
}

// Dispatch routes an inbound message into the target channel's mailbox without blocking the WS reader.
func (m *Manager) Dispatch(msg *model.Message) {
	if msg == nil || m.draining.Load() {
		return
	}
	if !m.policy.ChannelAllowed(msg.ChannelID) {
		return
	}
	r := m.getOrCreate(msg.ChannelID)
	select {
	case r.mailbox <- model.InboundEvent{Message: msg}:
	default:
		m.log.Warn("room mailbox full, dropping event", "channel", msg.ChannelID)
	}
}

// DispatchSystem routes a scheduled or administrative system trigger into the target Room Actor.
func (m *Manager) DispatchSystem(ev model.SystemTriggerEvent) {
	if m.draining.Load() {
		return
	}
	if m.policy != nil && !m.policy.ChannelAllowed(ev.ChannelID) {
		return
	}
	r := m.getOrCreate(ev.ChannelID)
	select {
	case r.mailbox <- model.InboundEvent{System: &ev}:
	default:
		m.log.Warn("room mailbox full, dropping system trigger", "channel", ev.ChannelID)
	}
}

// DispatchCommand sends an administrative command (e.g. reset, status, tr) into the target Room Actor.
func (m *Manager) DispatchCommand(cmd model.AdminCommand) {
	if m.draining.Load() {
		return
	}
	r := m.getOrCreate(cmd.ChannelID)
	select {
	case r.mailbox <- model.InboundEvent{Command: &cmd}:
	default:
		m.log.Warn("room mailbox full, dropping admin command", "channel", cmd.ChannelID, "cmd", cmd.Name)
	}
}

// ActiveChannels returns currently live Room channel IDs for console diagnostics.
func (m *Manager) ActiveChannels() []model.ChannelID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]model.ChannelID, 0, len(m.rooms))
	for id := range m.rooms {
		out = append(out, id)
	}
	return out
}

// PrecloseIdleSegments proactively closes & summarizes open segments that have exceeded
// segment_idle_minutes while their channel is idle, eliminating the 1-6s inline summary wait
// on the next user message.
func (m *Manager) PrecloseIdleSegments(ctx context.Context, now time.Time) int {
	return len(m.PrecloseIdleSegmentsDetailed(ctx, now))
}

// PrecloseIdleSegmentsDetailed closes idle open segments and returns the closed channel IDs.
// Empty 0-frame segments (e.g. from skipped/failed turns) are pruned directly without wasting
// summary or online-distill calls.
func (m *Manager) PrecloseIdleSegmentsDetailed(ctx context.Context, now time.Time) []model.ChannelID {
	if m.store == nil || m.cfgMgr == nil || m.draining.Load() {
		return nil
	}
	cfg := m.cfgMgr.Get()
	idleMins := cfg.Frame.SegmentIdleMinutes
	if idleMins <= 0 {
		idleMins = 30
	}
	idleCutoff := now.Add(-time.Duration(idleMins) * time.Minute)
	segs, err := m.store.ListIdleOpenSegments(ctx, idleCutoff, 10)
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
		if fcnt, ferr := m.store.CountSegmentFrames(ctx, seg.ID); ferr == nil && fcnt == 0 {
			deleted, _ := m.store.DeleteEmptySegment(ctx, seg.ChannelID, seg.ID)
			if !deleted {
				_ = m.store.CloseSegment(ctx, seg.ID, "")
			}
			continue
		}
		sumCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		summary := m.generateSegmentSummary(sumCtx, seg)
		cancel()
		if err := m.store.CloseSegment(ctx, seg.ID, summary); err != nil {
			continue
		}
		seg.SummaryText = summary
		closedChs = append(closedChs, seg.ChannelID)
		m.wg.Add(1)
		go func(cseg *store.SegmentRecord) {
			defer m.wg.Done()
			m.summarizeClosedSegment(cseg)
		}(seg)
	}
	return closedChs
}

// Drain stops accepting new events and waits up to timeout for in-flight turns, deliveries,
// and background room tasks to finish before cancelling remaining contexts.
func (m *Manager) Drain(timeout time.Duration) {
	m.draining.Store(true)
	m.mu.RLock()
	rooms := make([]*Room, 0, len(m.rooms))
	for _, r := range m.rooms {
		rooms = append(rooms, r)
	}
	m.mu.RUnlock()

	for _, r := range rooms {
		r.stop()
	}
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		m.shutdownCancel()
	case <-time.After(timeout):
		m.log.Warn("room drain timed out, cancelling remaining workers", "timeout", timeout)
		m.shutdownCancel()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
		}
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
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		r.run()
	}()
	return r
}

// Room is a single-goroutine Per-Channel Actor serializing state, perception waits, policy checks,
// debouncing, thread tracking, +1 repeater, and epoch-guarded delivery.
// Blocking LLM inference and bubble delivery execute on a single managed turn worker so the actor
// keeps draining mailbox events (/reset epoch cancellation, live msgCount for post-gen stale drop,
// and background perception patches).
type Room struct {
	mgr         *Manager
	ch          model.ChannelID
	mailbox     chan model.InboundEvent
	percPatchCh chan perceptionPatch
	linkDoneCh  chan linkPreviewOutcome
	turnDoneCh  chan turnOutcome
	stopCh      chan struct{}
	stopOne     sync.Once

	epoch             atomic.Int64
	muteUntilNano     atomic.Int64 // UnixNano; atomic so actor & turn worker share safely
	consecRiskHits    atomic.Int32 // consecutive risk/rate-limit hits for tiered backoff
	lastRiskAtNano    atomic.Int64
	msgCount          atomic.Uint64
	lastProactive      time.Time
	lastProactiveReact time.Time
	lastReactByUser    map[string]time.Time // per-user proactive reaction cooldown so no single member gets spammed
	recentReactEmojis  []string
	lastLinkProactive  time.Time
	lastPlusOne       time.Time
	lastPokeReply     time.Time
	lastReversePoke   time.Time
	lastRecallGossip  time.Time
	pokeWindowAt      time.Time
	pokeStreak        int
	outMu             sync.Mutex
	outSent           []time.Time                // rolling 60s outbound message timestamps (group rate-limit guard)
	recentLinks       map[string]time.Time       // per-channel canonical URL dedup map (actor-owned)
	seenInSegment     map[string]bool            // tracks members already introduced in active segment
	memberCache       map[string]memberCacheItem // actor-owned cache to coalesce redundant UpsertMember writes
	inflightPerc      map[int64]*inflightPerception
	percLocalSeq      int64
	lastSegID         int64
	pendingMsgs       []model.Message // messages accumulated since last LLM turn
	pendingTrigger    *triggerState
	debounceArmed     bool
	debounceAt        time.Time

	// Managed single turn worker state (owned strictly by Room.run(); turnBusy mirrors turnActive for lock-free checks)
	turnActive        bool
	turnBusy          atomic.Bool
	turnPhase         atomic.Int32 // 0=generating, 1=cancelling, 2=delivering
	turnCancel        context.CancelFunc
	turnTriggerKind   string
	turnTriggerSender string
	turnEnqueuedAt    time.Time
	turnSuperseded    int

	// Thread continuation state
	threadUserID         string
	threadTurns          int
	threadLastAt         time.Time
	threadAdvisory       bool
	threadAdvisoryDomain AdvisoryDomain

	// Annoyance/dismissal cooloff & recent bot reply timestamp (suppresses unsolicited follow-ups after complaints)
	proactiveBackoffUntil time.Time
	lastBotReplyAt        time.Time

	// +1 repeater state & adaptive third-party bot command avoidance
	plusOnePhrase        string
	plusOneUsers         map[string]struct{}
	lastHumanShortPhrase string
	lastHumanShortAt     time.Time
	botCommandPhrases    map[string]time.Time
	recentBotPhrases     map[string]time.Time // recent bot-authored bubbles so +1 never echoes the bot's own line

	// Burst user tracking (rolling 30s window for PolicyEnv.BurstUsers)
	recentSenders []senderStamp

	// Recent non-advisory group replies (rolling 3m window for solo-monologue spam guard)
	recentBotTurns []botTurnStamp

	// Recent trailing emojis emitted in the active segment (breaks autoregressive suffix lock-in like 20x "😤")
	recentTailEmojis []string
}

type botTurnStamp struct {
	userID   string
	at       time.Time
	advisory bool
}

type memberCacheItem struct {
	displayName string
	role        string
	updatedAt   time.Time
}

type inflightPerception struct {
	key                    int64
	seq                    int64
	epoch                  int64
	msg                    model.Message
	deadline               time.Time
	blockingTurn           bool
	linkProactiveCandidate bool
	msgCntAtIngress        uint64
}

type perceptionPatch struct {
	key         int64
	seq         int64
	epoch       int64
	parts       []model.Part
	changed     bool
	parsedLinks []parsedLinkItem
}

type linkPreviewOutcome struct {
	epoch             int64
	trigMsg           model.Message
	botMsg            *model.Message
	triggerCommentary bool
}

type turnOutcome struct {
	epoch                  int64
	trig                   triggerState
	committed              bool
	proactiveActed         bool
	proactiveReactEmoji    string
	proactiveReactTarget   string
	proactiveReactTargetID string
	skippedThread          bool
	advisory               bool
	advisoryDomain         AdvisoryDomain
	uncommittedBatch       []model.Message
	segID                  int64
	seenMembers            []string
	tailEmoji              string
	botPhrases             []string
}

const (
	turnPhaseGenerating int32 = 0
	turnPhaseCancelling int32 = 1
	turnPhaseDelivering int32 = 2
)

type senderStamp struct {
	userID string
	at     time.Time
}

type parsedLinkItem struct {
	canonicalURL string
	previewText  string
	platform     string
	videoBvid    string
	videoCid     int64
	durationSec  int
	coverBytes   []byte
	result       *parser.Result
}

type perceptionResult struct {
	parts       []model.Part
	changed     bool
	imageKB     int
	parsedLinks []parsedLinkItem
}

type plusOneAction int

const (
	plusOneNone plusOneAction = iota
	plusOneEcho
	plusOneBreak
)

type triggerState struct {
	msg               model.Message
	extraTriggers     []model.Message // concurrent explicit mention/reply triggers from other senders within debounce window
	kind              string          // "mention" | "reply" | "poke" | "thread" | "nickname" | "proactive" | "dm" | "cron"
	proactive         bool
	reactAllowed      bool
	recentReactEmojis []string
	soloMonologue     bool
	inAdvisoryThread  bool
	advisoryDomain    AdvisoryDomain
	enqueuedAt        time.Time
	enqMsgCnt         uint64
}

func newRoom(mgr *Manager, ch model.ChannelID) *Room {
	r := &Room{
		mgr:               mgr,
		ch:                ch,
		mailbox:           make(chan model.InboundEvent, 256),
		percPatchCh:       make(chan perceptionPatch, 64),
		linkDoneCh:        make(chan linkPreviewOutcome, 16),
		turnDoneCh:        make(chan turnOutcome, 1),
		stopCh:            make(chan struct{}),
		recentLinks:       make(map[string]time.Time),
		seenInSegment:     make(map[string]bool),
		memberCache:       make(map[string]memberCacheItem),
		inflightPerc:      make(map[int64]*inflightPerception),
		plusOneUsers:      make(map[string]struct{}),
		botCommandPhrases: make(map[string]time.Time),
		lastReactByUser:   make(map[string]time.Time),
		recentBotPhrases:  make(map[string]time.Time),
	}
	r.epoch.Store(1)
	return r
}

func (r *Room) isMuted(now time.Time) bool {
	until := r.muteUntilNano.Load()
	return until > 0 && now.UnixNano() < until
}

func (r *Room) pruneOutboundLocked(now time.Time) {
	cutoff := now.Add(-60 * time.Second)
	kept := r.outSent[:0]
	for _, ts := range r.outSent {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	r.outSent = kept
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
	rem := maxPerMin - r.recentOutboundCount(now)
	if rem < 0 {
		return 0
	}
	return rem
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
		if wait <= 0 {
			continue
		}
		if wait > maxWait {
			return false
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return false
		}
	}
}

func (r *Room) engageMute(ctx context.Context, cfg *config.Config) {
	r.engageMuteWithErr(ctx, cfg, nil)
}

func (r *Room) engageMuteWithErr(ctx context.Context, cfg *config.Config, cause error) {
	now := time.Now()
	if prev := r.lastRiskAtNano.Load(); prev > 0 && now.Sub(time.Unix(0, prev)) > 15*time.Minute {
		r.consecRiskHits.Store(0)
	}
	r.lastRiskAtNano.Store(now.UnixNano())
	hits := r.consecRiskHits.Add(1)

	fullSec := cfg.Policy.MuteBackoffSec
	if fullSec <= 0 {
		fullSec = 1800
	}
	rlSec := cfg.Policy.RateLimitBackoffSec
	if rlSec <= 0 {
		rlSec = 75
	}
	maxPerMin := cfg.Policy.MaxMsgsPerMin
	if maxPerMin <= 0 {
		maxPerMin = 8
	}

	recentOut := r.recentOutboundCount(now)
	sec := fullSec
	reason := "risk_mute"
	// High outbound volume within 60s indicates platform per-minute group rate limit (e.g. QQ 10 msgs/min)
	// rather than a real admin mute: apply tiered backoff (75s -> 5m -> full mute_backoff_sec).
	threshold := maxPerMin - 3
	if threshold < 5 {
		threshold = 5
	}
	if r.ch.IsGroup() && recentOut >= threshold {
		reason = "rate_limit"
		switch hits {
		case 1:
			sec = rlSec
		case 2:
			sec = 300
			if sec < rlSec {
				sec = rlSec
			}
			if sec > fullSec {
				sec = fullSec
			}
		default:
			sec = fullSec
		}
	} else if r.ch.IsGroup() && hits == 1 && isTransientSendRiskErr(cause) {
		// Single low-volume NTQQ sendMsg result:120 is often a per-message content risk rejection
		// rather than a real admin group mute; probe with a short 120s backoff first and escalate to
		// full mute_backoff_sec on a second consecutive hit.
		reason = "risk_probe"
		sec = 120
		if sec < rlSec {
			sec = rlSec
		}
		if sec > fullSec {
			sec = fullSec
		}
	}

	until := now.Add(time.Duration(sec) * time.Second)
	r.muteUntilNano.Store(until.UnixNano())
	_ = r.mgr.store.SetChannelMuteUntil(ctx, r.ch, until)
	causeMsg := ""
	if cause != nil {
		causeMsg = cause.Error()
	}
	r.mgr.log.Warn("risk/mute detected, engaging backoff",
		"channel", r.ch,
		"reason", reason,
		"recent_outbound_60s", recentOut,
		"consec_hits", hits,
		"backoff_sec", sec,
		"until", until,
		"err", causeMsg,
	)
}

func isTransientSendRiskErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	low := strings.ToLower(msg)
	if strings.Contains(msg, "禁言") || strings.Contains(low, "shut_up") || strings.Contains(low, "shutup") {
		return false
	}
	return strings.Contains(msg, "sendMsg") && strings.Contains(msg, "120")
}

func (r *Room) stop() {
	r.stopOne.Do(func() { close(r.stopCh) })
}

func (r *Room) run() {
	// Load persistent channel epoch & mute backoff inside the Room goroutine (never blocking WS reader Dispatch).
	if r.mgr.store != nil {
		if st, err := r.mgr.store.EnsureChannel(r.mgr.shutdownCtx, r.ch); err == nil {
			r.epoch.Store(st.Epoch)
			if !st.MuteUntil.IsZero() {
				r.muteUntilNano.Store(st.MuteUntil.UnixNano())
			}
		}
	}

	var debounceTimer *time.Timer
	var debounceCh <-chan time.Time

	armDebounce := func(d time.Duration) {
		if d <= 0 {
			d = 10 * time.Millisecond
		}
		r.debounceArmed = true
		r.debounceAt = time.Now().Add(d)
		if debounceTimer == nil {
			debounceTimer = time.NewTimer(d)
			debounceCh = debounceTimer.C
		} else {
			if !debounceTimer.Stop() {
				select {
				case <-debounceTimer.C:
				default:
				}
			}
			debounceTimer.Reset(d)
			debounceCh = debounceTimer.C
		}
	}

	stopDebounce := func() {
		r.debounceArmed = false
		r.debounceAt = time.Time{}
		if debounceTimer != nil {
			if !debounceTimer.Stop() {
				select {
				case <-debounceTimer.C:
				default:
				}
			}
			debounceTimer = nil
			debounceCh = nil
		}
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

	for {
		select {
		case <-r.stopCh:
			stopDebounce()
			return

		case ev := <-r.mailbox:
			if ev.Message != nil {
				wait, arm := r.onMessage(ev.Message)
				if arm && r.pendingTrigger != nil {
					armDebounce(wait)
				}
			} else if ev.System != nil {
				if r.onSystemTrigger(*ev.System) && !r.turnActive {
					launchPendingTurn()
				}
			} else if ev.Command != nil {
				r.onAdminCommand(*ev.Command)
				if ev.Command.Name == "reset" {
					stopDebounce()
				}
			}

		case patch := <-r.percPatchCh:
			if wait, arm := r.onPerceptionPatch(patch); arm && r.pendingTrigger != nil {
				armDebounce(wait)
			} else if r.pendingTrigger != nil && !r.turnActive && !r.debounceArmed {
				launchPendingTurn()
			} else if r.pendingTrigger != nil && !r.turnActive && r.debounceArmed && !time.Now().Before(r.debounceAt) {
				launchPendingTurn()
			}

		case lp := <-r.linkDoneCh:
			if wait, arm := r.onLinkPreviewDone(lp); arm && r.pendingTrigger != nil {
				armDebounce(wait)
			}

		case out := <-r.turnDoneCh:
			r.turnActive = false
			r.turnBusy.Store(false)
			r.turnCancel = nil
			r.turnTriggerKind = ""
			r.turnTriggerSender = ""
			r.turnEnqueuedAt = time.Time{}
			if out.committed {
				r.turnSuperseded = 0
			}
			r.applyTurnOutcome(out)
			if r.pendingTrigger != nil && !r.debounceArmed {
				armDebounce(10 * time.Millisecond)
			}

		case <-debounceCh:
			debounceCh = nil
			debounceTimer = nil
			r.debounceArmed = false
			r.debounceAt = time.Time{}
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
			continue
		}
		if !ip.blockingTurn {
			continue
		}
		rem := ip.deadline.Sub(now)
		if earliest == 0 || rem < earliest {
			earliest = rem
		}
	}
	return earliest
}

func (r *Room) onPerceptionPatch(patch perceptionPatch) (time.Duration, bool) {
	ip := r.inflightPerc[patch.key]
	delete(r.inflightPerc, patch.key)

	if patch.epoch != r.epoch.Load() {
		return 0, false
	}

	if patch.changed {
		for i := range r.pendingMsgs {
			if (patch.seq > 0 && r.pendingMsgs[i].Seq == patch.seq) ||
				(ip != nil && ip.msg.PlatformMsgID != "" && r.pendingMsgs[i].PlatformMsgID == ip.msg.PlatformMsgID) {
				r.pendingMsgs[i].Parts = patch.parts
				break
			}
		}
		if r.pendingTrigger != nil &&
			((patch.seq > 0 && r.pendingTrigger.msg.Seq == patch.seq) ||
				(ip != nil && ip.msg.PlatformMsgID != "" && r.pendingTrigger.msg.PlatformMsgID == ip.msg.PlatformMsgID)) {
			r.pendingTrigger.msg.Parts = patch.parts
		}
		if ip != nil {
			ip.msg.Parts = patch.parts
		}
	}

	cfg := r.mgr.cfgMgr.Get()
	now := time.Now()
	if len(patch.parsedLinks) > 0 && ip != nil {
		dedupTTL := time.Duration(cfg.LinkParser.DedupTTLSec) * time.Second
		fresh := r.collectFreshLinks(patch.parsedLinks, now, dedupTTL)
		if ip.linkProactiveCandidate && len(fresh) > 0 && !r.isMuted(now) &&
			!(r.mgr.policy != nil && r.mgr.policy.IsMentionOnly(r.ch)) &&
			!(r.pendingTrigger != nil && !r.pendingTrigger.proactive) {
			var previews []string
			var previewPlatforms []string
			seenPlat := make(map[string]struct{}, len(fresh))
			for _, item := range fresh {
				if t := strings.TrimSpace(item.previewText); t != "" {
					previews = append(previews, t)
					if p := strings.TrimSpace(item.platform); p != "" {
						if _, dup := seenPlat[p]; !dup {
							seenPlat[p] = struct{}{}
							previewPlatforms = append(previewPlatforms, p)
						}
					}
				}
			}
			linkCooldownOK := r.lastLinkProactive.IsZero() || now.Sub(r.lastLinkProactive) >= time.Duration(cfg.LinkParser.CooldownSec)*time.Second
			if len(previews) > 0 && linkCooldownOK {
				r.lastLinkProactive = now
				previewBody := strings.Join(previews, "\n---\n")
				trigMsg := cloneMessage(ip.msg)
				expEpoch := patch.epoch
				msgCntAtIngress := ip.msgCntAtIngress
				triggerCommentary := cfg.LinkParser.ProactiveReply
				if r.mgr.tr != nil && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 {
					botName := r.botDisplayName(cfg)
					textSentCh := make(chan struct{})
					var textSentOK atomic.Bool
					var cardSent atomic.Bool

					// Send emoji reaction only after link parsing actually succeeded (avoids ghost reactions on blocked/failed links).
					if trigMsg.PlatformMsgID != "" {
						if emojiID := strings.TrimSpace(cfg.LinkParser.ReactionEmojiID); emojiID != "" {
							mid := trigMsg.PlatformMsgID
							target := strings.TrimSpace(trigMsg.SenderName)
							if target == "" {
								target = "群友"
							}
							r.pendingMsgs = append(r.pendingMsgs, model.Message{
								ChannelID:    r.ch,
								SenderID:     "system",
								SenderName:   "系统",
								SilentNotice: true,
								Parts: []model.Part{{
									Kind: model.PartText,
									Text: fmt.Sprintf("[系统注记: 你刚刚给 %s 的链接消息贴了一个「%s」QQ表情反应]", target, qqEmojiDisplayName(emojiID)),
								}},
								CreatedAt: now,
							})
							if len(r.pendingMsgs) > 60 {
								r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
							}
							r.mgr.wg.Add(1)
							go func() {
								defer r.mgr.wg.Done()
								rctx, rcancel := context.WithTimeout(r.mgr.shutdownCtx, 2*time.Second)
								defer rcancel()
								_ = r.mgr.tr.SendReaction(rctx, r.ch, mid, emojiID)
							}()
						}
					}

					// Pick at most one eligible short/medium video (Bilibili, Douyin, Xiaohongshu, Weibo, Kuaishou, X)
					// OR one image gallery to download IN PARALLEL with preview delivery.
					var videoTarget *parsedLinkItem
					var galleryTarget *parsedLinkItem
					if cfg.LinkParser.IsSendVideoEnabled() && r.mgr.parser != nil {
						maxDur := cfg.LinkParser.MaxVideoDurationSec
						if maxDur <= 0 {
							maxDur = 300
						}
						for i := range fresh {
							it := &fresh[i]
							hasBiliVid := it.platform == "bilibili" && it.videoBvid != "" && it.videoCid > 0
							hasGenericVid := it.result != nil && it.result.Video != nil && strings.TrimSpace(it.result.Video.URL) != ""
							if (hasBiliVid || hasGenericVid) && (it.durationSec <= 0 || it.durationSec <= maxDur) {
								cp := *it
								videoTarget = &cp
								break
							}
						}
					}
					if videoTarget == nil && cfg.LinkParser.IsSendImagesEnabled() && r.mgr.parser != nil {
						for i := range fresh {
							it := &fresh[i]
							if it.result != nil && len(it.result.Images) > 0 {
								cp := *it
								galleryTarget = &cp
								break
							}
						}
					}

					var cardTarget *parser.Result
					var prefetchedCover []byte
					if len(fresh) == 1 && fresh[0].result != nil && shouldRenderLinkCard(cfg.LinkParser.RenderMode, fresh[0].result, cfg.LinkParser.MaxVideoDurationSec) {
						cardTarget = fresh[0].result
						prefetchedCover = fresh[0].coverBytes
					}

					r.mgr.wg.Add(1)
					go func() {
						defer r.mgr.wg.Done()
						defer close(textSentCh)
						if r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
							return
						}
						sendOpts := transport.SendOptions{}
						if cfg.Policy.SmartReplyDecoration && int(r.msgCount.Load()-msgCntAtIngress) > 0 {
							sendOpts.ReplyToMsgID = trigMsg.PlatformMsgID
						}

						var pid string
						var serr error
						deliveredAsCard := false
						previewStart := time.Now()
						if cardTarget != nil && strings.TrimSpace(cfg.Tools.ChartFontPath) != "" {
							coverBytes := prefetchedCover
							if len(coverBytes) == 0 && cardTarget.CoverURL != "" && r.mgr.parser != nil {
								cctx, ccancel := context.WithTimeout(r.mgr.shutdownCtx, 4*time.Second)
								coverBytes, _ = r.mgr.parser.FetchMedia(cctx, parser.MediaAsset{
									Kind:    parser.MediaImage,
									URL:     cardTarget.CoverURL,
									Headers: cardTarget.CoverHeaders,
								}, 8<<20)
								ccancel()
							}
							if pngBytes, rerr := parser.RenderLinkCard(cardTarget, coverBytes, cfg.Tools.ChartFontPath); rerr == nil && len(pngBytes) > 0 {
								sctx, scancel := context.WithTimeout(r.mgr.shutdownCtx, 8*time.Second)
								pid, serr = r.mgr.tr.SendImage(sctx, r.ch, pngBytes, "image/png", sendOpts)
								scancel()
								if serr == nil {
									deliveredAsCard = true
									cardSent.Store(true)
								}
							}
						}
						if !deliveredAsCard {
							sctx, scancel := context.WithTimeout(r.mgr.shutdownCtx, 4*time.Second)
							pid, serr = r.mgr.tr.SendText(sctx, r.ch, previewBody, sendOpts)
							scancel()
						}
						if errors.Is(serr, transport.ErrRiskMuted) {
							r.engageMuteWithErr(r.mgr.shutdownCtx, cfg, serr)
							return
						}
						var botMsg *model.Message
						if serr == nil {
							textSentOK.Store(true)
							r.recordOutbound(time.Now())
							l0Preview := "[自动展开的链接预览]\n" + previewBody
							if sn := strings.TrimSpace(trigMsg.SenderName); sn != "" {
								l0Preview = fmt.Sprintf("[替 %s 自动展开的链接预览]\n%s", sn, previewBody)
							}
							bm := model.Message{
								ChannelID:     r.ch,
								PlatformMsgID: pid,
								SenderID:      r.mgr.tr.SelfID(),
								SenderName:    botName,
								FromBot:       true,
								Parts:         []model.Part{{Kind: model.PartText, Text: l0Preview}},
								CreatedAt:     time.Now(),
							}
							_ = r.mgr.store.AppendMessage(r.mgr.shutdownCtx, &bm)
							botMsg = &bm
							r.mgr.log.Info("link preview sent",
								"channel", r.ch,
								"count", len(previews),
								"platforms", strings.Join(previewPlatforms, ","),
								"card", deliveredAsCard,
								"elapsed_ms", time.Since(previewStart).Milliseconds(),
							)
						} else {
							r.mgr.log.Warn("link preview send failed", "channel", r.ch, "err", serr)
						}
						select {
						case r.linkDoneCh <- linkPreviewOutcome{
							epoch:             expEpoch,
							trigMsg:           trigMsg,
							botMsg:            botMsg,
							triggerCommentary: triggerCommentary,
						}:
						case <-r.stopCh:
						}
					}()

					if videoTarget != nil {
						vt := *videoTarget
						r.mgr.wg.Add(1)
						go func() {
							defer r.mgr.wg.Done()
							r.downloadAndSendLinkVideo(vt, expEpoch, cfg, textSentCh, &textSentOK)
						}()
					} else if galleryTarget != nil {
						gt := *galleryTarget
						r.mgr.wg.Add(1)
						go func() {
							defer r.mgr.wg.Done()
							r.downloadAndSendLinkGallery(gt, expEpoch, cfg, botName, textSentCh, &textSentOK, &cardSent)
						}()
					}
					return 0, false
				}
				if triggerCommentary {
					return r.armProactiveLinkTrigger(trigMsg, cfg)
				}
			}
		}
	}
	return 0, false
}

func shouldRenderLinkCard(mode string, res *parser.Result, maxVideoDur int) bool {
	if res == nil {
		return false
	}
	if maxVideoDur <= 0 {
		maxVideoDur = 300
	}
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "card":
		return true
	case "auto":
		switch res.Platform {
		case "xiaohongshu", "weibo", "twitter", "weixin", "github", "arxiv", "huggingface", "netease":
			return true
		case "douyin":
			// Render rich cover card when there is no playable MP4 stream (SSR fallback or image slides).
			return res.Video == nil || len(res.Images) > 0
		case "bilibili":
			// Render card for opus galleries, videos with AI summary, or long videos that skip direct MP4 delivery.
			return res.AISummary != "" || len(res.Images) > 0 || (res.VideoBvid != "" && res.DurationSec > maxVideoDur && res.CoverURL != "")
		case "generic":
			return res.CoverURL != "" && len(res.Images) > 0
		}
	}
	return false
}

// downloadAndSendLinkVideo downloads a short/medium video MP4 (Bilibili or generic social platform)
// in parallel with preview delivery (capped at max_video_mib and serialized via videoSem to protect RAM),
// then waits for the preview message to finish sending before delivering the video.
func (r *Room) downloadAndSendLinkVideo(
	it parsedLinkItem,
	expEpoch int64,
	cfg *config.Config,
	textSentCh <-chan struct{},
	textSentOK *atomic.Bool,
) {
	if r.mgr.parser == nil || r.mgr.tr == nil {
		return
	}
	maxMiB := cfg.LinkParser.MaxVideoMiB
	if maxMiB <= 0 {
		maxMiB = 20
	}
	if maxMiB > 50 {
		maxMiB = 50
	}
	maxBytes := int64(maxMiB) << 20

	// Acquire global video concurrency slot (1 at a time) so concurrent channels never stack video buffers in RAM.
	if r.mgr.videoSem != nil {
		select {
		case r.mgr.videoSem <- struct{}{}:
			defer func() { <-r.mgr.videoSem }()
		case <-r.stopCh:
			return
		case <-r.mgr.shutdownCtx.Done():
			return
		case <-time.After(15 * time.Second):
			r.mgr.log.Info("skipped link video send: downloader busy", "channel", r.ch, "platform", it.platform)
			return
		}
	}

	if r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
		return
	}

	started := time.Now()
	dlTimeout := 45 * time.Second
	if it.platform == "twitter" && strings.TrimSpace(cfg.LinkParser.ProxyURL) == "" &&
		it.result != nil && it.result.Video != nil && strings.Contains(strings.ToLower(it.result.Video.URL), "twimg.com") {
		// Without an overseas proxy configured, fail fast on blocked twimg video CDNs instead of holding videoSem for 45s.
		dlTimeout = 10 * time.Second
	}
	dlCtx, dlCancel := context.WithTimeout(r.mgr.shutdownCtx, dlTimeout)
	var videoBytes []byte
	var err error
	if it.platform == "bilibili" && it.videoBvid != "" && it.videoCid > 0 {
		videoBytes, err = r.mgr.parser.FetchBilibiliVideoMP4(dlCtx, it.videoBvid, it.videoCid, maxBytes)
	} else if it.result != nil && it.result.Video != nil {
		videoBytes, err = r.mgr.parser.FetchMedia(dlCtx, *it.result.Video, maxBytes)
	}
	dlCancel()
	if err != nil {
		if errors.Is(err, parser.ErrVideoTooLarge) {
			r.mgr.log.Info("skipped link video send: exceeds max_video_mib",
				"channel", r.ch, "platform", it.platform, "max_mib", maxMiB)
		} else {
			r.mgr.log.Warn("link video download failed",
				"channel", r.ch, "platform", it.platform, "err", err)
		}
		return
	}
	if len(videoBytes) == 0 {
		return
	}

	// Ensure strict ordering: only send the video AFTER the preview message has been delivered.
	select {
	case <-textSentCh:
	case <-r.stopCh:
		return
	case <-r.mgr.shutdownCtx.Done():
		return
	}
	if !textSentOK.Load() || r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
		return
	}

	if r.ch.IsGroup() && cfg.Policy.MaxMsgsPerMin > 0 && r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin) <= 0 {
		if !r.waitForOutboundSlot(r.mgr.shutdownCtx, cfg.Policy.MaxMsgsPerMin, 15*time.Second) {
			return
		}
	}
	if r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
		return
	}

	sendCtx, sendCancel := context.WithTimeout(r.mgr.shutdownCtx, 60*time.Second)
	pid, serr := r.mgr.tr.SendVideo(sendCtx, r.ch, videoBytes, transport.SendOptions{})
	sendCancel()
	if errors.Is(serr, transport.ErrRiskMuted) {
		r.engageMuteWithErr(r.mgr.shutdownCtx, cfg, serr)
		return
	}
	if serr != nil {
		r.mgr.log.Warn("link video send failed",
			"channel", r.ch, "platform", it.platform, "size_kb", len(videoBytes)/1024, "err", serr)
		return
	}
	r.recordOutbound(time.Now())
	// Persist the sent link video into L0 and actor pendingMsgs so quoting/asking about it never causes bot self-amnesia.
	vidLabel := "[已发送链接视频]"
	if it.result != nil && strings.TrimSpace(it.result.Title) != "" {
		vidLabel = fmt.Sprintf("[已发送链接视频: %s]", clipSingleLineRunes(it.result.Title, 48))
	}
	botMsg := model.Message{
		ChannelID:     r.ch,
		PlatformMsgID: pid,
		SenderID:      r.mgr.tr.SelfID(),
		SenderName:    r.botDisplayName(cfg),
		FromBot:       true,
		Parts:         []model.Part{{Kind: model.PartVideo, Text: vidLabel}},
		CreatedAt:     time.Now(),
	}
	if r.mgr.store != nil {
		_ = r.mgr.store.AppendMessage(r.mgr.shutdownCtx, &botMsg)
	}
	select {
	case r.linkDoneCh <- linkPreviewOutcome{epoch: expEpoch, botMsg: &botMsg, triggerCommentary: false}:
	case <-r.stopCh:
	case <-r.mgr.shutdownCtx.Done():
	}
	r.mgr.log.Info("link video sent",
		"channel", r.ch, "platform", it.platform, "size_kb", len(videoBytes)/1024, "elapsed_ms", time.Since(started).Milliseconds())
}

// downloadAndSendLinkGallery downloads parsed gallery images (capped in count & total bytes via videoSem)
// in parallel with preview delivery, then sends a single image directly or packs >=2 images into a merged forward card.
func (r *Room) downloadAndSendLinkGallery(
	it parsedLinkItem,
	expEpoch int64,
	cfg *config.Config,
	botName string,
	textSentCh <-chan struct{},
	textSentOK *atomic.Bool,
	cardSent *atomic.Bool,
) {
	if r.mgr.parser == nil || r.mgr.tr == nil || it.result == nil || len(it.result.Images) == 0 {
		return
	}
	maxImgs := cfg.LinkParser.MaxGalleryImages
	if maxImgs <= 0 {
		maxImgs = 6
	}
	if maxImgs > 9 {
		maxImgs = 9
	}
	assets := it.result.Images
	if len(assets) > maxImgs {
		assets = assets[:maxImgs]
	}

	if r.mgr.videoSem != nil {
		select {
		case r.mgr.videoSem <- struct{}{}:
			defer func() { <-r.mgr.videoSem }()
		case <-r.stopCh:
			return
		case <-r.mgr.shutdownCtx.Done():
			return
		case <-time.After(10 * time.Second):
			return
		}
	}
	if r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
		return
	}

	started := time.Now()
	dlCtx, dlCancel := context.WithTimeout(r.mgr.shutdownCtx, 25*time.Second)
	rawList := make([][]byte, len(assets))
	var totalBytes atomic.Int64
	const perImgCap = 8 << 20
	const totalCap = 24 << 20

	g, gctx := errgroup.WithContext(dlCtx)
	g.SetLimit(3)
	for i := range assets {
		idx, asset := i, assets[i]
		// Reuse cover bytes already fetched during vision perception to avoid a duplicate download.
		if idx == 0 && len(it.coverBytes) > 0 && asset.URL != "" && asset.URL == it.result.CoverURL {
			if totalBytes.Add(int64(len(it.coverBytes))) <= totalCap {
				rawList[idx] = it.coverBytes
				continue
			}
		}
		g.Go(func() error {
			if totalBytes.Load() >= totalCap {
				return nil
			}
			data, err := r.mgr.parser.FetchMedia(gctx, asset, perImgCap)
			if err != nil || len(data) == 0 {
				return nil
			}
			if totalBytes.Add(int64(len(data))) > totalCap {
				return nil
			}
			rawList[idx] = data
			return nil
		})
	}
	_ = g.Wait()
	dlCancel()

	var imgs [][]byte
	for _, b := range rawList {
		if len(b) > 0 {
			imgs = append(imgs, b)
		}
	}
	if len(imgs) == 0 {
		return
	}

	select {
	case <-textSentCh:
	case <-r.stopCh:
		return
	case <-r.mgr.shutdownCtx.Done():
		return
	}
	if !textSentOK.Load() || r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
		return
	}
	// Skip sending a redundant 1-image "gallery" when the link is a video post (its single image is just the video cover).
	if len(imgs) == 1 && (it.result.Video != nil || it.durationSec > 0) {
		return
	}
	// If the single image is landscape (height/width <= 0.75) and was already rendered cleanly
	// inside the preview card, skip sending a duplicate. Tall/portrait images (e.g. vertical screenshots,
	// infographics, or XHS photos) are cropped inside the card, so still send the full uncropped image.
	if len(imgs) == 1 && cardSent.Load() {
		if cfgImg, _, derr := image.DecodeConfig(bytes.NewReader(imgs[0])); derr == nil && cfgImg.Width > 0 && cfgImg.Height > 0 {
			if float64(cfgImg.Height)/float64(cfgImg.Width) <= 0.75 {
				return
			}
		} else {
			return
		}
	}

	if r.ch.IsGroup() && cfg.Policy.MaxMsgsPerMin > 0 && r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin) <= 0 {
		if !r.waitForOutboundSlot(r.mgr.shutdownCtx, cfg.Policy.MaxMsgsPerMin, 15*time.Second) {
			return
		}
	}
	if r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
		return
	}

	sendCtx, sendCancel := context.WithTimeout(r.mgr.shutdownCtx, 45*time.Second)
	defer sendCancel()

	var (
		pid  string
		serr error
	)
	if len(imgs) == 1 {
		pid, serr = r.mgr.tr.SendImage(sendCtx, r.ch, imgs[0], "image/jpeg", transport.SendOptions{})
	} else {
		selfID := r.mgr.tr.SelfID()
		nodes := make([]transport.ForwardNode, 0, len(imgs)+1)
		header := strings.TrimSpace(it.previewText)
		if header != "" {
			nodes = append(nodes, transport.ForwardNode{
				SenderID:   selfID,
				SenderName: botName,
				Text:       header,
			})
		}
		for _, imgBytes := range imgs {
			nodes = append(nodes, transport.ForwardNode{
				SenderID:   selfID,
				SenderName: botName,
				Images:     [][]byte{imgBytes},
			})
		}
		summary := fmt.Sprintf("图集 (%d张)", len(imgs))
		if it.result.Title != "" {
			summary = it.result.Title
		}
		pid, serr = r.mgr.tr.SendForward(sendCtx, r.ch, nodes, summary)
	}
	if errors.Is(serr, transport.ErrRiskMuted) {
		r.engageMuteWithErr(r.mgr.shutdownCtx, cfg, serr)
		return
	}
	if serr != nil {
		r.mgr.log.Warn("link gallery send failed", "channel", r.ch, "platform", it.platform, "count", len(imgs), "err", serr)
		return
	}
	r.recordOutbound(time.Now())
	galLabel := fmt.Sprintf("[已发送链接图集 (%d张)]", len(imgs))
	if it.result != nil && strings.TrimSpace(it.result.Title) != "" {
		galLabel = fmt.Sprintf("[已发送链接图集: %s (%d张)]", clipSingleLineRunes(it.result.Title, 48), len(imgs))
	}
	botMsg := model.Message{
		ChannelID:     r.ch,
		PlatformMsgID: pid,
		SenderID:      r.mgr.tr.SelfID(),
		SenderName:    botName,
		FromBot:       true,
		Parts:         []model.Part{{Kind: model.PartText, Text: galLabel}},
		CreatedAt:     time.Now(),
	}
	if r.mgr.store != nil {
		_ = r.mgr.store.AppendMessage(r.mgr.shutdownCtx, &botMsg)
	}
	select {
	case r.linkDoneCh <- linkPreviewOutcome{epoch: expEpoch, botMsg: &botMsg, triggerCommentary: false}:
	case <-r.stopCh:
	case <-r.mgr.shutdownCtx.Done():
	}
	r.mgr.log.Info("link gallery sent", "channel", r.ch, "platform", it.platform, "count", len(imgs), "elapsed_ms", time.Since(started).Milliseconds())
}

func (r *Room) onLinkPreviewDone(lp linkPreviewOutcome) (time.Duration, bool) {
	if lp.epoch != r.epoch.Load() {
		return 0, false
	}
	if lp.botMsg != nil {
		r.pendingMsgs = append(r.pendingMsgs, *lp.botMsg)
		if len(r.pendingMsgs) > 60 {
			r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
		}
	}
	if !lp.triggerCommentary || r.isMuted(time.Now()) || (r.mgr.policy != nil && r.mgr.policy.IsMentionOnly(r.ch)) {
		return 0, false
	}
	if r.pendingTrigger != nil && !r.pendingTrigger.proactive {
		return 0, false
	}
	return r.armProactiveLinkTrigger(lp.trigMsg, r.mgr.cfgMgr.Get())
}

func (r *Room) armProactiveLinkTrigger(trigMsg model.Message, cfg *config.Config) (time.Duration, bool) {
	r.pendingTrigger = &triggerState{
		msg:        cloneMessage(trigMsg),
		kind:       "link",
		proactive:  true,
		enqueuedAt: time.Now(),
		enqMsgCnt:  r.msgCount.Load(),
	}
	return time.Duration(cfg.Policy.InputDebounceSec * float64(time.Second)), true
}

func (r *Room) onAdminCommand(cmd model.AdminCommand) {
	ctx := r.mgr.shutdownCtx
	switch cmd.Name {
	case "reset":
		newEp, err := r.mgr.store.BumpChannelEpoch(ctx, r.ch)
		if err == nil {
			r.epoch.Store(newEp)
		} else {
			r.epoch.Add(1)
		}
		if r.turnCancel != nil {
			r.turnCancel()
		}
		r.pendingMsgs = nil
		r.pendingTrigger = nil
		r.inflightPerc = make(map[int64]*inflightPerception)
		r.recentLinks = make(map[string]time.Time)
		r.seenInSegment = make(map[string]bool)
		r.threadUserID = ""
		r.threadTurns = 0
		r.threadAdvisory = false
		r.threadAdvisoryDomain = AdvisoryDomainNone
		if cmd.Reply != nil {
			cmd.Reply <- fmt.Sprintf("已重置当前频道上下文 (epoch=%d)", r.epoch.Load())
		}
	case "status":
		if cmd.Reply != nil {
			cmd.Reply <- fmt.Sprintf("channel=%s epoch=%d active_turn=%v pending=%d muted=%v",
				r.ch, r.epoch.Load(), r.turnActive, len(r.pendingMsgs), r.isMuted(time.Now()))
		}
	case "tr":
		if cmd.Reply != nil {
			if r.mgr.hub == nil {
				cmd.Reply <- "翻译失败: inference hub unavailable"
				return
			}
			args := cmd.Args
			replyCh := cmd.Reply
			r.mgr.wg.Add(1)
			go func() {
				defer r.mgr.wg.Done()
				trCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 30*time.Second)
				defer cancel()
				out, err := r.mgr.hub.Translate(trCtx, args, "Simplified Chinese")
				if err != nil {
					replyCh <- "翻译失败: " + err.Error()
				} else {
					replyCh <- out
				}
			}()
		}
	}
}

func (r *Room) onMessage(msg *model.Message) (time.Duration, bool) {
	ctx := r.mgr.shutdownCtx
	cfg := r.mgr.cfgMgr.Get()
	r.msgCount.Add(1)
	mentionOnly := r.ch.IsGroup() && r.mgr.policy != nil && r.mgr.policy.IsMentionOnly(r.ch)

	// Ignore our own outbound echoes (message_sent) before persisting L0 since outbound paths already recorded them.
	if msg.FromBot {
		return 0, false
	}

	// Enrich poke targets, @mentions, and silent group notices (recall/join) with known member display names.
	r.enrichInboundEvent(ctx, msg)

	// Silent background notices (e.g. group_recall, group_increase) enter pendingMsgs without triggering a turn,
	// except optional low-probability playful recall gossip when substantive text was recalled during daytime.
	if msg.SilentNotice {
		r.pendingMsgs = append(r.pendingMsgs, cloneMessage(*msg))
		if len(r.pendingMsgs) > 60 {
			r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
		}
		if r.ch.IsGroup() && !mentionOnly && !r.isMuted(time.Now()) && !r.mgr.policy.IsIgnoredBot(msg.SenderID) && cfg.Policy.RecallGossipProb > 0 {
			now := time.Now()
			hour := now.In(cfg.Location()).Hour()
			isNight := hour < 7 || hour >= 23
			cd := time.Duration(cfg.Policy.RecallGossipCooldownSec) * time.Second
			if cd <= 0 {
				cd = 300 * time.Second
			}
			if !isNight && (r.lastRecallGossip.IsZero() || now.Sub(r.lastRecallGossip) >= cd) &&
				(r.pendingTrigger == nil || r.pendingTrigger.proactive) &&
				hasSubstantiveRecall(msg) && rand.Float64() < cfg.Policy.RecallGossipProb {
				r.lastRecallGossip = now
				r.pendingTrigger = &triggerState{
					msg:        cloneMessage(*msg),
					kind:       "recall_gossip",
					proactive:  true,
					enqueuedAt: now,
					enqMsgCnt:  r.msgCount.Load(),
				}
				return 3 * time.Second, true
			}
		}
		return 0, false
	}

	// Resolve RepliedToBot and bounded quote chain (depth <= 3) via local L0 + transport.GetMessage fallback.
	if msg.ReplyToMsgID != "" {
		r.resolveQuoteChain(ctx, msg, 3)
	}

	// Update immutable member identity & alias ledger (coalescing unchanged entries within 5m).
	now := time.Now()
	needMemberUpsert := true
	if prev, ok := r.memberCache[msg.SenderID]; ok &&
		prev.displayName == msg.SenderName &&
		prev.role == msg.SenderRole &&
		now.Sub(prev.updatedAt) < 5*time.Minute {
		needMemberUpsert = false
	}
	if needMemberUpsert {
		_ = r.mgr.store.UpsertMember(ctx, model.Member{
			ChannelID:   r.ch,
			MemberID:    msg.SenderID,
			DisplayName: msg.SenderName,
			Role:        msg.SenderRole,
			UpdatedAt:   msg.CreatedAt,
		})
		r.memberCache[msg.SenderID] = memberCacheItem{
			displayName: msg.SenderName,
			role:        msg.SenderRole,
			updatedAt:   now,
		}
	}

	// Persist L0 raw message immediately so seq is strictly monotonic.
	_ = r.mgr.store.AppendMessage(ctx, msg)

	// Ignore configured ignored bots for trigger logic (after persisting to L0),
	// while keeping a compact read-only text summary in pendingMsgs so group replies
	// directed at other bots never look like broken half-conversations.
	if r.mgr.policy.IsIgnoredBot(msg.SenderID) {
		if r.ch.IsGroup() {
			// If a short human phrase was sent right before an ignored bot replied, record it
			// as a third-party bot command trigger so +1 echo never accidentally fires that bot.
			if r.lastHumanShortPhrase != "" && now.Sub(r.lastHumanShortAt) <= 4*time.Second {
				r.recordBotCommandPhrase(r.lastHumanShortPhrase, now)
			}
			if summary := clipSingleLineRunes(msg.TextOnly(), 100); summary != "" {
				r.pendingMsgs = append(r.pendingMsgs, model.Message{
					ChannelID:     r.ch,
					Seq:           msg.Seq,
					PlatformMsgID: msg.PlatformMsgID,
					SenderID:      msg.SenderID,
					SenderName:    msg.SenderName,
					SenderRole:    "ignored_bot",
					SilentNotice:  true,
					Parts:         []model.Part{{Kind: model.PartText, Text: summary}},
					CreatedAt:     msg.CreatedAt,
				})
				if len(r.pendingMsgs) > 60 {
					r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
				}
			}
		}
		return 0, false
	}

	// Track distinct senders in a rolling 30s window for PolicyEnv.BurstUsers.
	r.recentSenders = append(r.recentSenders, senderStamp{userID: msg.SenderID, at: now})
	burstUsers := r.countBurstUsers(now, 30*time.Second)

	// Built-in slash commands: /reset, /tr
	plain := strings.TrimSpace(msg.PlainText())
	if plain == "/reset" && (cfg.IsAdmin(msg.SenderID) || !r.ch.IsGroup()) {
		replyCh := make(chan string, 1)
		r.onAdminCommand(model.AdminCommand{ChannelID: r.ch, SenderID: msg.SenderID, Name: "reset", Reply: replyCh})
		if r.mgr.tr != nil {
			ackText := <-replyCh
			r.mgr.wg.Add(1)
			go func() {
				defer r.mgr.wg.Done()
				sctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 5*time.Second)
				defer cancel()
				if _, err := r.mgr.tr.SendText(sctx, r.ch, ackText, transport.SendOptions{}); errors.Is(err, transport.ErrRiskMuted) {
					r.engageMuteWithErr(r.mgr.shutdownCtx, cfg, err)
				} else if err == nil {
					r.recordOutbound(time.Now())
				}
			}()
		}
		return 0, false
	}
	if strings.HasPrefix(plain, "/tr ") && (!mentionOnly || msg.MentionedBot) {
		if r.mgr.hub == nil || r.isMuted(now) {
			return 0, false
		}
		arg := strings.TrimSpace(strings.TrimPrefix(plain, "/tr "))
		replyTo := msg.PlatformMsgID
		r.mgr.wg.Add(1)
		go func() {
			defer r.mgr.wg.Done()
			tctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 30*time.Second)
			defer cancel()
			out, err := r.mgr.hub.Translate(tctx, arg, "Simplified Chinese")
			if err == nil && out != "" && r.mgr.tr != nil {
				if _, serr := r.mgr.tr.SendText(tctx, r.ch, out, transport.SendOptions{ReplyToMsgID: replyTo}); errors.Is(serr, transport.ErrRiskMuted) {
					r.engageMuteWithErr(tctx, cfg, serr)
				} else if serr == nil {
					r.recordOutbound(time.Now())
				}
			}
		}()
		return 0, false
	}

	// Detect async perception candidates (images, voice ASR, forward nodes, web links).
	// Launched strictly non-blockingly after policy evaluation so Room.run() never stalls!
	hasMedia, hasAudio, hasForward := false, false, false
	for _, p := range msg.Parts {
		switch p.Kind {
		case model.PartImage:
			hasMedia = true
		case model.PartAudio:
			hasAudio = true
		case model.PartForward:
			hasForward = true
		}
	}
	hasLinkCandidate := r.mgr.parser != nil &&
		cfg.LinkParser.Enabled &&
		!linkChannelDisabled(cfg.LinkParser.DisabledChannels, r.ch) &&
		len(r.mgr.parser.ExtractMessageLinks(msg, cfg.LinkParser.MaxURLsPerMsg)) > 0
	needsPerception := hasMedia || hasAudio || hasForward || hasLinkCandidate

	launchPerception := func(blockingTurn, linkCandidate bool, msgCntAtIngress uint64) {
		if !needsPerception {
			return
		}
		waitDur := time.Duration(cfg.Policy.MediaWaitSec * float64(time.Second))
		if hasAudio {
			if asrW := time.Duration(cfg.Policy.ASRWaitSec * float64(time.Second)); asrW > waitDur {
				waitDur = asrW
			}
		}
		if hasLinkCandidate {
			if linkW := time.Duration(cfg.LinkParser.WaitSec * float64(time.Second)); linkW > waitDur {
				waitDur = linkW
			}
		}
		if waitDur <= 0 {
			waitDur = 3 * time.Second
		}
		r.percLocalSeq++
		pKey := r.percLocalSeq
		startEpoch := r.epoch.Load()
		msgCopy := cloneMessage(*msg)
		if blockingTurn || linkCandidate {
			r.inflightPerc[pKey] = &inflightPerception{
				key:                    pKey,
				seq:                    msgCopy.Seq,
				epoch:                  startEpoch,
				msg:                    cloneMessage(msgCopy),
				deadline:               time.Now().Add(waitDur),
				blockingTurn:           blockingTurn,
				linkProactiveCandidate: linkCandidate,
				msgCntAtIngress:        msgCntAtIngress,
			}
		}
		r.mgr.wg.Add(1)
		go func() {
			defer r.mgr.wg.Done()
			select {
			case r.mgr.percSem <- struct{}{}:
				defer func() { <-r.mgr.percSem }()
			case <-r.mgr.shutdownCtx.Done():
				return
			}
			res := r.runPerception(&msgCopy, cfg)
			patch := perceptionPatch{
				key:         pKey,
				seq:         msgCopy.Seq,
				epoch:       startEpoch,
				parts:       res.parts,
				changed:     res.changed,
				parsedLinks: res.parsedLinks,
			}
			select {
			case r.percPatchCh <- patch:
			case <-r.stopCh:
			case <-r.mgr.shutdownCtx.Done():
			}
		}()
	}

	// Check mute backoff before deciding whether to respond.
	if r.isMuted(now) {
		r.pendingMsgs = append(r.pendingMsgs, cloneMessage(*msg))
		launchPerception(false, false, r.msgCount.Load())
		return 0, false
	}

	// Poke mode filtering & delayed natural reverse poke (SPEC §5.3 / PokeConfig).
	isPokeOnly := len(msg.Parts) == 1 && msg.Parts[0].Kind == model.PartPoke
	pokedForPolicy := msg.PokedBot && !mentionOnly
	pokeBystander := false
	if isPokeOnly && !mentionOnly {
		switch strings.ToLower(strings.TrimSpace(cfg.Policy.Poke.Mode)) {
		case "ignore":
			pokedForPolicy = false
		case "all":
			if msg.PokedBot {
				pokedForPolicy = true
			} else {
				pokedForPolicy = false
				pokeBystander = true
			}
		default: // "bot_only"
			pokedForPolicy = msg.PokedBot
		}
		// Enforce per-channel direct-poke reply cooldown and humanlike poke fatigue curve
		// so rapid poke storms coalesce or respond lightly (reverse-poke / sticker / ignore) instead of spamming LLM turns.
		if msg.PokedBot && pokedForPolicy && r.ch.IsGroup() && cfg.Policy.Poke.CooldownSec > 0 {
			if !r.lastPokeReply.IsZero() && now.Sub(r.lastPokeReply) < time.Duration(cfg.Policy.Poke.CooldownSec)*time.Second {
				pokedForPolicy = false
			}
		}
		if msg.PokedBot && pokedForPolicy && r.ch.IsGroup() {
			if r.pokeWindowAt.IsZero() || now.Sub(r.pokeWindowAt) > 10*time.Minute {
				r.pokeStreak = 0
			}
			r.pokeStreak++
			r.pokeWindowAt = now
			if r.pokeStreak >= 3 && rand.Float64() < 0.80 {
				pokedForPolicy = false
			} else if r.pokeStreak == 2 && rand.Float64() < 0.55 {
				// Second poke in 2 minutes: respond lightly without burning an LLM turn (sticker or reverse poke).
				pokedForPolicy = false
				r.lastPokeReply = now
				r.dispatchLightPokeResponse(msg, cfg)
			}
		}
		// Only reverse-poke when the bot itself was poked, with a humanlike 1.0~2.5s delay and 10s anti-spam cooldown.
		reverseOK := r.lastReversePoke.IsZero() || now.Sub(r.lastReversePoke) >= 10*time.Second
		if msg.PokedBot && pokedForPolicy && reverseOK && cfg.Policy.Poke.ReverseProb > 0 && rand.Float64() < cfg.Policy.Poke.ReverseProb && r.mgr.tr != nil {
			r.lastReversePoke = now
			expEpoch := r.epoch.Load()
			delay := time.Duration((1.0 + rand.Float64()*1.5) * float64(time.Second))
			r.mgr.wg.Add(1)
			go func(target string, d time.Duration, ep int64) {
				defer r.mgr.wg.Done()
				select {
				case <-time.After(d):
				case <-r.mgr.shutdownCtx.Done():
					return
				}
				if r.epoch.Load() != ep {
					return
				}
				pctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 2*time.Second)
				defer cancel()
				_ = r.mgr.tr.SendPoke(pctx, r.ch, target)
			}(msg.SenderID, delay, expEpoch)
		}
	}

	// Track short human phrases so immediate ignored_bot replies teach +1 which words are third-party commands.
	if r.ch.IsGroup() && !msg.FromBot && plain != "" && len([]rune(plain)) <= 16 && !strings.Contains(plain, "\n") {
		r.lastHumanShortPhrase = strings.ToLower(plain)
		r.lastHumanShortAt = now
	}

	mentionedOther := msg.MentionedOther()
	repliedToOther := msg.RepliedToOther()
	mentionedIgnoredBot := r.mentionsIgnoredBot(msg)
	hitNickname := !mentionedIgnoredBot && r.mgr.policy.HitNickname(msg.TextOnly())
	textOnly := strings.TrimSpace(msg.TextOnly())
	recentlySpoke := !r.lastBotReplyAt.IsZero() && now.Sub(r.lastBotReplyAt) <= 90*time.Second
	recentlyReacted := !r.lastProactiveReact.IsZero() && now.Sub(r.lastProactiveReact) <= 3*time.Minute
	dismissedDirect := r.ch.IsGroup() && isDismissalPhrase(textOnly) && (r.threadUserID == msg.SenderID || msg.RepliedToBot || msg.MentionedBot || hitNickname)
	complainedAboutBot := r.ch.IsGroup() && isBotComplaintPhrase(textOnly, hitNickname, recentlySpoke || recentlyReacted || r.threadUserID == msg.SenderID || msg.RepliedToBot)
	dismissedBot := dismissedDirect || complainedAboutBot
	if dismissedBot {
		r.threadUserID = ""
		r.threadTurns = 0
		r.threadAdvisory = false
		r.threadAdvisoryDomain = AdvisoryDomainNone
		// Give the room breathing room after any dismissal or annoyance complaint instead of jumping back in.
		backoffUntil := now.Add(12 * time.Minute)
		if backoffUntil.After(r.proactiveBackoffUntil) {
			r.proactiveBackoffUntil = backoffUntil
		}
	}

	// Zero-latency +1 repeater & playful chain break (group only, >= min_users distinct users).
	// Never +1 during complaint backoff or on dismissal messages (avoids echoing insults aimed at the bot).
	plusOneBreakTriggered := false
	backoffActive := !r.proactiveBackoffUntil.IsZero() && now.Before(r.proactiveBackoffUntil)
	if r.ch.IsGroup() && !mentionOnly && !dismissedBot && !backoffActive && cfg.Policy.PlusOne.Enabled && !msg.MentionedBot && !msg.RepliedToBot && !pokedForPolicy {
		switch r.tryPlusOne(ctx, msg, cfg) {
		case plusOneEcho:
			launchPerception(false, false, r.msgCount.Load())
			return 0, false
		case plusOneBreak:
			plusOneBreakTriggered = true
		}
	}

	// Evaluate policy rules using per-channel overrides for cooldown & thread_max_turns.
	nowLocal := now.In(cfg.Location())
	hour := nowLocal.Hour()
	isNight := hour < 7 || hour >= 23
	botLocalHour, botSleeping, botInTransit := hour, false, false
	if r.mgr.travel != nil {
		if bh, bs, bt, ok := r.mgr.travel.BotClock(now); ok {
			botLocalHour, botSleeping, botInTransit = bh, bs, bt
		}
	}
	threadMax := r.mgr.policy.ThreadMaxTurns(r.ch)
	threadWindowSec := cfg.Policy.ThreadContinuationSec
	if r.threadAdvisory && cfg.Policy.Advisory.IsEnabled() {
		if cfg.Policy.Advisory.ThreadMaxTurns > threadMax {
			threadMax = cfg.Policy.Advisory.ThreadMaxTurns
		}
		if cfg.Policy.Advisory.ThreadContinuationSec > threadWindowSec {
			threadWindowSec = cfg.Policy.Advisory.ThreadContinuationSec
		}
	}
	inThread := !mentionOnly &&
		!dismissedBot &&
		!isPokeOnly &&
		r.threadUserID == msg.SenderID &&
		!mentionedOther &&
		!repliedToOther &&
		r.threadTurns < threadMax &&
		time.Since(r.threadLastAt) <= time.Duration(threadWindowSec)*time.Second &&
		time.Since(r.threadLastAt) >= time.Duration(cfg.Policy.ThreadMinIntervalSec*float64(time.Second))
	cooldownSec := r.mgr.policy.ProactiveCooldownSec(r.ch)
	cooldownOK := time.Since(r.lastProactive) >= time.Duration(cooldownSec)*time.Second &&
		(r.proactiveBackoffUntil.IsZero() || !now.Before(r.proactiveBackoffUntil))

	env := policy.PolicyEnv{
		IsGroup:        r.ch.IsGroup(),
		FromBot:        msg.FromBot,
		IsAdmin:        cfg.IsAdmin(msg.SenderID),
		Mentioned:      msg.MentionedBot,
		MentionedOther: mentionedOther,
		RepliedToBot:   msg.RepliedToBot,
		RepliedToOther: repliedToOther,
		Poked:          pokedForPolicy,
		HitNickname:    hitNickname && !dismissedBot,
		InThread:       inThread,
		ThreadTurns:    r.threadTurns,
		CooldownOK:     cooldownOK,
		IsNight:        isNight,
		Hour:           hour,
		BotLocalHour:   botLocalHour,
		BotSleeping:    botSleeping,
		BotInTransit:   botInTransit,
		BurstUsers:     burstUsers,
		HasLink:        hasLinkCandidate,
		TextLen:        len([]rune(plain)),
		Rand:           rand.Float64(),
	}

	shouldReply := !r.ch.IsGroup() || plusOneBreakTriggered // Always reply in DMs or +1 chain break
	pokeBystanderTriggered := false
	if dismissedBot {
		shouldReply = false
	} else if r.ch.IsGroup() && !plusOneBreakTriggered {
		if mentionOnly {
			shouldReply = msg.MentionedBot
		} else if pokeBystander {
			prob := cfg.Policy.Poke.OtherPokeReplyProb
			if prob <= 0 {
				prob = 0.15
			}
			if cooldownOK && !isNight && rand.Float64() < prob {
				shouldReply = true
				pokeBystanderTriggered = true
			}
		} else if ok, err := r.mgr.policy.EvalReplyGate(r.ch, env); err == nil {
			shouldReply = ok
		}
	}

	// Proactive link parsing candidate: handled asynchronously in onPerceptionPatch when link parsing completes
	// so Room.run() never blocks waiting for slow external websites.
	msgCntAtIngress := r.msgCount.Load()
	linkCooldownOK := r.lastLinkProactive.IsZero() || time.Since(r.lastLinkProactive) >= time.Duration(cfg.LinkParser.CooldownSec)*time.Second
	linkProactiveCandidate := r.ch.IsGroup() &&
		!mentionOnly &&
		!linkChannelDisabled(cfg.LinkParser.QuietChannels, r.ch) &&
		hasLinkCandidate &&
		!shouldReply &&
		linkCooldownOK &&
		(!isNight || cfg.LinkParser.NightProactive) &&
		!(r.pendingTrigger != nil && !r.pendingTrigger.proactive)

	r.pendingMsgs = append(r.pendingMsgs, cloneMessage(*msg))
	if len(r.pendingMsgs) > 60 {
		r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
	}

	// Launch non-blocking perception: wait until deadline inside Room.run() before starting turn
	// if this message triggers or joins a pending trigger; proactive links self-trigger on completion.
	launchPerception(shouldReply || r.pendingTrigger != nil, linkProactiveCandidate, msgCntAtIngress)

	if !shouldReply {
		// Same-sender burst follow-up coalesces into an active pending trigger (e.g. pure @bot followed by text).
		if r.pendingTrigger != nil && r.pendingTrigger.msg.SenderID == msg.SenderID {
			return time.Duration(cfg.Policy.InputDebounceSec * float64(time.Second)), true
		}
		// Unrelated user message must NEVER disturb or shorten an active debounce timer.
		return 0, false
	}

	trigKind := "proactive"
	proactive := true
	switch {
	case !r.ch.IsGroup():
		trigKind = "dm"
		proactive = false
	case plusOneBreakTriggered:
		trigKind = "plus_one_break"
		proactive = false
	case msg.MentionedBot:
		trigKind = "mention"
		proactive = false
	case msg.RepliedToBot:
		trigKind = "reply"
		proactive = false
	case pokedForPolicy:
		trigKind = "poke"
		proactive = false
	case pokeBystanderTriggered:
		trigKind = "poke_bystander"
		proactive = true
	case inThread:
		trigKind = "thread"
		proactive = false
	case env.HitNickname:
		trigKind = "nickname"
		proactive = false
	}

	// Enforce hard proactive cooldown in Go regardless of custom reply_gate expressions (SPEC §5.3).
	// Link proactive triggers use their own dedicated link_parser.cooldown_sec already checked above.
	if (proactive || trigKind == "nickname") && trigKind != "link" && !cooldownOK {
		return 0, false
	}
	// Never let a lower-priority proactive or nickname trigger overwrite a queued explicit trigger (e.g. pure @bot wait).
	if (proactive || trigKind == "nickname") && r.pendingTrigger != nil && !r.pendingTrigger.proactive && r.pendingTrigger.kind != "nickname" {
		return 0, false
	}

	inAdvisoryActive := r.threadAdvisory &&
		r.threadUserID == msg.SenderID &&
		!mentionedOther &&
		!repliedToOther &&
		time.Since(r.threadLastAt) <= time.Duration(threadWindowSec)*time.Second

	// Solo-monologue guard: prevent one user poking/flirting/teasing the bot for many consecutive turns
	// in a group chat (hogging the room with AI banter), while never throttling genuine advisory Q&A.
	soloMonologue := false
	if r.ch.IsGroup() && !inAdvisoryActive && trigKind != "dm" && trigKind != "plus_one_break" {
		looksAdvisory := cfg.Policy.Advisory.IsEnabled() &&
			DetectAdvisoryDomainWithPrev(msg.TextOnly(), trigKind, inAdvisoryActive, r.threadAdvisoryDomain) != AdvisoryDomainNone
		if !looksAdvisory {
			soloCount := r.countRecentSoloTurns(msg.SenderID, now)
			if soloCount >= 4 && (trigKind == "thread" || trigKind == "poke" || trigKind == "nickname" || proactive) {
				return 0, false
			}
			if soloCount >= 3 {
				soloMonologue = true
			}
		}
	}

	// Preserve concurrent explicit triggers from other senders within the debounce/in-flight window
	// so two people @mentioning/replying to the bot back-to-back never drop the earlier question.
	var extraTriggers []model.Message
	isExplicitKind := func(k string) bool {
		return k == "mention" || k == "reply" || k == "dm"
	}
	if r.pendingTrigger != nil && isExplicitKind(r.pendingTrigger.kind) && isExplicitKind(trigKind) {
		if r.pendingTrigger.msg.SenderID != msg.SenderID ||
			(r.pendingTrigger.msg.PlatformMsgID != "" && r.pendingTrigger.msg.PlatformMsgID != msg.PlatformMsgID) {
			extraTriggers = append(extraTriggers, r.pendingTrigger.extraTriggers...)
			extraTriggers = append(extraTriggers, r.pendingTrigger.msg)
			if len(extraTriggers) > 3 {
				extraTriggers = extraTriggers[len(extraTriggers)-3:]
			}
		}
	}

	r.pendingTrigger = &triggerState{
		msg:              cloneMessage(*msg),
		extraTriggers:    extraTriggers,
		kind:             trigKind,
		proactive:        proactive,
		soloMonologue:    soloMonologue,
		inAdvisoryThread: inAdvisoryActive,
		advisoryDomain:   r.threadAdvisoryDomain,
		enqueuedAt:       time.Now(),
		enqMsgCnt:        r.msgCount.Load(),
	}

	// If an in-flight pre-delivery turn from the SAME sender is still generating (e.g. implicit thread
	// on an image immediately followed by an explicit mention, or an early-enter typo followed within
	// seconds by a correction), cancel the stale generation cleanly so both messages coalesce into one reply.
	r.maybeSupersedeInFlightTurn(msg.SenderID, trigKind, now)

	// Pure @mention with no text waits mention_wait_sec for follow-up message from same sender.
	if msg.MentionedBot && plain == "" {
		return time.Duration(cfg.Policy.MentionWaitSec * float64(time.Second)), true
	}
	// Explicit @mention (with content) / reply optionally coalesces brief multi-bubble bursts via explicit_debounce_sec.
	if msg.MentionedBot || msg.RepliedToBot {
		if cfg.Policy.ExplicitDebounceSec > 0 {
			return time.Duration(cfg.Policy.ExplicitDebounceSec * float64(time.Second)), true
		}
		return 0, true
	}
	// +1 break wakes immediately; direct poke coalesces rapid poke bursts briefly before waking.
	if plusOneBreakTriggered {
		return 0, true
	}
	if pokedForPolicy {
		d := cfg.Policy.ExplicitDebounceSec
		if d <= 0 {
			d = 0.8
		}
		return time.Duration(d * float64(time.Second)), true
	}
	// DMs, thread continuations, and proactive triggers debounce over input_debounce_sec.
	return time.Duration(cfg.Policy.InputDebounceSec * float64(time.Second)), true
}

func (r *Room) resolveQuoteChain(ctx context.Context, msg *model.Message, maxDepth int) {
	if maxDepth <= 0 {
		maxDepth = 3
	}
	curID := msg.ReplyToMsgID
	var chain []string
	for depth := 0; depth < maxDepth && curID != ""; depth++ {
		prev, err := r.mgr.store.GetMessageByPlatformID(ctx, r.ch, curID)
		// Only fall back to remote OneBot GetMessage on depth 0 (needed to detect RepliedToBot
		// on pre-restart messages) with a tight 1.5s cap so deep quote chains never stall Room.run().
		if depth == 0 && (err != nil || prev == nil) && r.mgr.tr != nil {
			gctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			prev, err = r.mgr.tr.GetMessage(gctx, r.ch, curID)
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
		txt := strings.TrimSpace(prev.PlainText())
		if txt == "" {
			txt = summarizeNonTextParts(prev.Parts)
		}
		if txt != "" {
			chain = append(chain, fmt.Sprintf("%s: %s", prevSender, txt))
		}
		// For the directly quoted message, surface its cached image/sticker directly onto the trigger
		// message (tagged with RefMsgID) so VLM sees the exact quoted visual instead of grabbing a stale background image.
		if depth == 0 && r.mgr.store != nil && r.mgr.store.Blobs() != nil {
			existingSHAs := make(map[string]bool)
			for _, ep := range msg.Parts {
				if ep.Kind == model.PartImage && ep.SHA256 != "" {
					existingSHAs[ep.SHA256] = true
				}
			}
			for _, pp := range prev.Parts {
				if pp.Kind != model.PartImage || pp.SHA256 == "" || pp.MimeType == "" || existingSHAs[pp.SHA256] {
					continue
				}
				if _, serr := os.Stat(r.mgr.store.Blobs().PathFor(pp.SHA256, pp.MimeType)); serr != nil {
					continue
				}
				qImg := pp
				qImg.RefMsgID = prev.PlatformMsgID
				if qImg.RefMsgID == "" {
					qImg.RefMsgID = curID
				}
				desc := "原发送者: " + prevSender
				if t := strings.TrimSpace(pp.Text); t != "" && !strings.HasPrefix(t, "[sticker:") {
					desc = t + ", " + desc
				}
				qImg.Text = desc
				msg.Parts = append(msg.Parts, qImg)
				break // At most 1 quoted image attached per quote chain
			}
			// Also carry over a parsed link (including QR-decoded article links) from the directly quoted message.
			hasLinkURL := make(map[string]bool)
			for _, ep := range msg.Parts {
				if ep.Kind == model.PartLink && ep.URL != "" {
					hasLinkURL[ep.URL] = true
				}
			}
			for _, pp := range prev.Parts {
				if pp.Kind == model.PartLink && pp.Text != "" && !hasLinkURL[pp.URL] {
					msg.Parts = append(msg.Parts, pp)
					break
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

func (r *Room) countBurstUsers(now time.Time, window time.Duration) int {
	cutoff := now.Add(-window)
	kept := r.recentSenders[:0]
	seen := make(map[string]struct{})
	for _, s := range r.recentSenders {
		if s.at.After(cutoff) {
			kept = append(kept, s)
			seen[s.userID] = struct{}{}
		}
	}
	r.recentSenders = kept
	return len(seen)
}

func cloneMessage(m model.Message) model.Message {
	cp := m
	if len(m.Parts) > 0 {
		cp.Parts = make([]model.Part, len(m.Parts))
		copy(cp.Parts, m.Parts)
	}
	return cp
}

func (r *Room) runPerception(msg *model.Message, cfg *config.Config) perceptionResult {
	ctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 20*time.Second)
	defer cancel()

	retention := time.Duration(cfg.Frame.MediaRetentionHours) * time.Hour

	var (
		changedFlag atomic.Bool
		maxImgKB    atomic.Int64
		linkResults []*parser.Result
		qrMu        sync.Mutex
		qrURLs      []string
	)
	recordQRURLs := func(found []string) {
		if len(found) == 0 {
			return
		}
		qrMu.Lock()
		for _, u := range found {
			dup := false
			for _, ex := range qrURLs {
				if ex == u {
					dup = true
					break
				}
			}
			if !dup {
				qrURLs = append(qrURLs, u)
			}
		}
		qrMu.Unlock()
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)

	for i := range msg.Parts {
		idx := i
		switch msg.Parts[idx].Kind {
		case model.PartImage:
			if msg.Parts[idx].SHA256 != "" {
				continue
			}
			g.Go(func() error {
				p := &msg.Parts[idx]
				var raw []byte
				var err error
				if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
					imgHeaders := map[string]string{
						"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
					}
					var code int
					for attempt := 0; attempt < 2; attempt++ {
						raw, _, code, err = netutil.FetchLimited(gctx, r.mgr.httpClient(), p.URL, int64(cfg.Frame.MaxImageMiB)<<20, imgHeaders)
						if err == nil && code < 400 && len(raw) > 0 {
							break
						}
						raw = nil
						// Never retry deterministic failures (oversized body or 4xx client errors).
						if errors.Is(err, netutil.ErrResponseTooLarge) || (code >= 400 && code < 500) {
							break
						}
						if attempt == 0 && gctx.Err() == nil {
							select {
							case <-time.After(300 * time.Millisecond):
							case <-gctx.Done():
							}
						}
					}
					if len(raw) == 0 {
						if errors.Is(err, netutil.ErrResponseTooLarge) {
							r.mgr.log.Debug("image perception skipped: oversized", "channel", r.ch, "err", err)
						} else {
							r.mgr.log.Warn("image perception fetch failed", "channel", r.ch, "status", code, "err", err)
						}
					}
				}
				// Fallback to NapCat local file path when configured locally.
				if len(raw) == 0 && p.FileID != "" && filepath.IsAbs(p.FileID) {
					if data, rerr := os.ReadFile(p.FileID); rerr == nil && int64(len(data)) <= int64(cfg.Frame.MaxImageMiB)<<20 {
						raw = data
					}
				}
				if len(raw) == 0 {
					return nil
				}
				kb := int64(len(raw) / 1024)
				for {
					cur := maxImgKB.Load()
					if kb <= cur || maxImgKB.CompareAndSwap(cur, kb) {
						break
					}
				}
				blob, err := r.mgr.store.Blobs().PutImage(raw)
				if err != nil {
					return nil
				}
				asset, err := r.mgr.store.RegisterMediaAsset(gctx, r.ch, msg.SenderID, blob, retention)
				if err != nil {
					return nil
				}
				p.MediaID = asset.MediaID
				p.SHA256 = asset.SHA256
				p.MimeType = asset.MimeType
				p.Width = asset.Width
				p.Height = asset.Height
				changedFlag.Store(true)

				// Pure-Go QR code URL extraction (e.g. WeChat article / poster QR screenshots).
				if r.mgr.parser != nil && cfg.LinkParser.Enabled && !linkChannelDisabled(cfg.LinkParser.DisabledChannels, r.ch) {
					if found := parser.DecodeQRURLs(raw, cfg.LinkParser.IgnoreDomains, cfg.Tools.SSRFAllowHosts, cfg.LinkParser.MaxURLsPerMsg); len(found) > 0 {
						recordQRURLs(found)
						qrNote := "[图片含二维码链接: " + strings.Join(found, ", ") + "]"
						if strings.TrimSpace(p.Text) == "" {
							p.Text = qrNote
						} else if !strings.Contains(p.Text, found[0]) {
							p.Text = strings.TrimSpace(p.Text) + " " + qrNote
						}
					}
				}

				// Optional auto-collect candidate sticker when enabled and policy expr passes (SPEC §5.2).
				if cfg.Sticker.AutoCollect && r.mgr.policy != nil {
					nowLocal := time.Now().In(cfg.Location())
					hour := nowLocal.Hour()
					if ok, perr := r.mgr.policy.EvalAutoCollectSticker(r.ch, policy.PolicyEnv{
						IsGroup: r.ch.IsGroup(),
						FromBot: msg.FromBot,
						IsAdmin: cfg.IsAdmin(msg.SenderID),
						IsNight: hour < 7 || hour >= 23,
						Hour:    hour,
						ImageKB: int(kb),
						Rand:    rand.Float64(),
					}); perr == nil && ok {
						r.autoCollectSticker(gctx, cfg, raw, blob.Ext)
					}
				}
				return nil
			})

		case model.PartAudio:
			if msg.Parts[idx].Transcript != "" || msg.Parts[idx].FileID == "" || r.mgr.tr == nil {
				continue
			}
			g.Go(func() error {
				p := &msg.Parts[idx]
				audioBytes, fname, err := r.mgr.tr.FetchAudio(gctx, p.FileID, "wav")
				if err != nil {
					p.ASRStatus = "failed"
					changedFlag.Store(true)
					return nil
				}
				text, err := r.mgr.hub.Transcribe(gctx, fname, audioBytes)
				if err != nil {
					p.ASRStatus = "failed"
					changedFlag.Store(true)
					return nil
				}
				p.Transcript = text
				p.ASRStatus = "ok"
				changedFlag.Store(true)
				return nil
			})

		case model.PartForward:
			if len(msg.Parts[idx].Nodes) > 0 || msg.Parts[idx].FileID == "" || r.mgr.tr == nil {
				continue
			}
			g.Go(func() error {
				p := &msg.Parts[idx]
				if nodes, ferr := r.mgr.tr.GetForward(gctx, p.FileID, 20); ferr == nil && len(nodes) > 0 {
					imgHeaders := map[string]string{
						"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
					}
					for ni := range nodes {
						if nodes[ni].Kind == model.PartImage && nodes[ni].URL != "" && nodes[ni].SHA256 == "" {
							if fetched, ok := r.fetchLinkImagePart(gctx, msg.SenderID, nodes[ni].URL, imgHeaders, cfg, retention); ok {
								senderName := nodes[ni].Text
								nodes[ni] = fetched
								nodes[ni].Text = senderName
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

	// Run proactive link parsing concurrently alongside media/ASR/forward perception.
	if r.mgr.parser != nil && cfg.LinkParser.Enabled && !linkChannelDisabled(cfg.LinkParser.DisabledChannels, r.ch) {
		alreadyHasLink := false
		for _, p := range msg.Parts {
			if p.Kind == model.PartLink {
				alreadyHasLink = true
				break
			}
		}
		if !alreadyHasLink {
			msgForLinks := cloneMessage(*msg)
			g.Go(func() error {
				lTimeout := time.Duration(cfg.LinkParser.TimeoutSec) * time.Second
				if lTimeout <= 0 {
					lTimeout = 12 * time.Second
				}
				lCtx, lCancel := context.WithTimeout(gctx, lTimeout)
				defer lCancel()
				linkResults = r.mgr.parser.ParseMessageLinks(lCtx, &msgForLinks, cfg.LinkParser.MaxURLsPerMsg)
				return nil
			})
		}
	}

	_ = g.Wait()

	// If the message carried a pre-cached image (e.g. a quoted QR screenshot copied by resolveQuoteChain)
	// and has no parsed link yet, decode QR URLs directly from the cached blob.
	if r.mgr.parser != nil && cfg.LinkParser.Enabled && !linkChannelDisabled(cfg.LinkParser.DisabledChannels, r.ch) &&
		len(linkResults) == 0 && len(qrURLs) == 0 && r.mgr.store != nil && r.mgr.store.Blobs() != nil {
		hasParsedLink := false
		for _, p := range msg.Parts {
			if p.Kind == model.PartLink {
				hasParsedLink = true
				break
			}
		}
		if !hasParsedLink {
			for i := range msg.Parts {
				p := &msg.Parts[i]
				if p.Kind != model.PartImage || p.SHA256 == "" || p.MimeType == "" {
					continue
				}
				if raw, rerr := os.ReadFile(r.mgr.store.Blobs().PathFor(p.SHA256, p.MimeType)); rerr == nil && len(raw) > 0 {
					if found := parser.DecodeQRURLs(raw, cfg.LinkParser.IgnoreDomains, cfg.Tools.SSRFAllowHosts, cfg.LinkParser.MaxURLsPerMsg); len(found) > 0 {
						recordQRURLs(found)
						qrNote := "[图片含二维码链接: " + strings.Join(found, ", ") + "]"
						if strings.TrimSpace(p.Text) == "" {
							p.Text = qrNote
						} else if !strings.Contains(p.Text, found[0]) {
							p.Text = strings.TrimSpace(p.Text) + " " + qrNote
						}
						changedFlag.Store(true)
						break
					}
				}
			}
		}
	}

	// Parse any URLs extracted from QR code images so the bot can immediately read/summarize them.
	if len(qrURLs) > 0 && r.mgr.parser != nil && cfg.LinkParser.Enabled && !linkChannelDisabled(cfg.LinkParser.DisabledChannels, r.ch) {
		lTimeout := time.Duration(cfg.LinkParser.TimeoutSec) * time.Second
		if lTimeout <= 0 {
			lTimeout = 12 * time.Second
		}
		lCtx, lCancel := context.WithTimeout(ctx, lTimeout)
		qrResults := r.mgr.parser.ParseRawURLs(lCtx, qrURLs, cfg.LinkParser.MaxURLsPerMsg)
		lCancel()
		if len(qrResults) > 0 {
			seenCanon := make(map[string]struct{}, len(linkResults))
			for _, ex := range linkResults {
				if ex != nil && ex.CanonicalURL != "" {
					seenCanon[ex.CanonicalURL] = struct{}{}
				}
			}
			for _, qrRes := range qrResults {
				if qrRes == nil {
					continue
				}
				if qrRes.CanonicalURL != "" {
					if _, dup := seenCanon[qrRes.CanonicalURL]; dup {
						continue
					}
					seenCanon[qrRes.CanonicalURL] = struct{}{}
				}
				linkResults = append(linkResults, qrRes)
			}
		}
	}

	changed := changedFlag.Load()
	var parsedLinks []parsedLinkItem
	if len(linkResults) > 0 {
		hasRichCard := false
		hasExistingImg := false
		var cardSummaryText string
		for _, p := range msg.Parts {
			if p.Kind == model.PartCard && strings.TrimSpace(p.Title) != "" {
				hasRichCard = true
				cardSummaryText += " " + strings.TrimSpace(p.Title) + " " + strings.TrimSpace(p.Summary)
			}
			if p.Kind == model.PartImage {
				hasExistingImg = true
			}
		}
		isDirectTrigger := msg.MentionedBot || msg.RepliedToBot || !r.ch.IsGroup()
		visionBudget := cfg.LinkParser.VisionImages
		if visionBudget < 0 {
			visionBudget = 0
		}
		type visionTask struct {
			linkIdx int
			isCover bool
			url     string
			headers map[string]string
		}
		var vTasks []visionTask
		for _, res := range linkResults {
			maxCompact := 450
			if res.Platform == "bilibili" {
				maxCompact = 700
			}
			compact := res.CompactForContext(maxCompact)
			if compact == "" {
				continue
			}
			// Skip redundant low-info or verbatim-duplicate generic preview when the QQ share card
			// OR the user's own plain text already carries the title/summary verbatim (e.g. news alerts / pasted translations).
			resSum := strings.TrimSpace(res.Summary)
			userNoURL := stripURLsForDedup(msg.TextOnly())
			isRedundantCard := hasRichCard &&
				((resSum == "" && strings.TrimSpace(res.Author) == "" && strings.TrimSpace(res.Stats) == "") ||
					cardCoversGenericSummary(cardSummaryText, resSum))
			isRedundantPlainText := userNoURL != "" &&
				((resSum != "" && cardCoversGenericSummary(userNoURL, resSum)) ||
					(res.Title != "" && cardCoversGenericSummary(userNoURL, res.Title)))
			isRedundantGeneric := res.Platform == "generic" && (isRedundantCard || isRedundantPlainText)
			if isRedundantGeneric {
				continue
			}
			msg.Parts = append(msg.Parts, model.Part{
				Kind:    model.PartLink,
				URL:     res.CanonicalURL,
				Title:   res.Title,
				Summary: res.Summary,
				Text:    compact,
			})
			linkIdx := len(parsedLinks)
			parsedLinks = append(parsedLinks, parsedLinkItem{
				canonicalURL: res.CanonicalURL,
				previewText:  res.FormatForGroupText(),
				platform:     res.Platform,
				videoBvid:    res.VideoBvid,
				videoCid:     res.VideoCid,
				durationSec:  res.DurationSec,
				result:       res,
			})
			changed = true

			// Queue up to visionBudget link visuals for concurrent fetch before frame freezing,
			// reusing cover bytes for RenderLinkCard to eliminate duplicate downloads.
			if !hasExistingImg && len(vTasks) < visionBudget && r.mgr.store != nil {
				if len(res.Images) > 0 {
					for _, imgAsset := range res.Images {
						if len(vTasks) >= visionBudget {
							break
						}
						vTasks = append(vTasks, visionTask{
							linkIdx: linkIdx,
							isCover: imgAsset.URL == res.CoverURL || res.CoverURL == "",
							url:     imgAsset.URL,
							headers: imgAsset.Headers,
						})
					}
				} else if res.CoverURL != "" && (isDirectTrigger || !res.HasTranscript) {
					hdrs := res.CoverHeaders
					if len(hdrs) == 0 && res.Platform == "bilibili" {
						hdrs = map[string]string{"Referer": "https://www.bilibili.com/"}
					}
					vTasks = append(vTasks, visionTask{
						linkIdx: linkIdx,
						isCover: true,
						url:     res.CoverURL,
						headers: hdrs,
					})
				}
			}
		}

		if len(vTasks) > 0 {
			// Tight shared timeout so unreachable overseas CDNs never stall preview delivery sequentially.
			vCtx, vCancel := context.WithTimeout(ctx, 3500*time.Millisecond)
			fetchedParts := make([]model.Part, len(vTasks))
			fetchedRaw := make([][]byte, len(vTasks))
			fetchedOK := make([]bool, len(vTasks))
			var vg errgroup.Group
			vg.SetLimit(3)
			for i := range vTasks {
				idx, tk := i, vTasks[i]
				vg.Go(func() error {
					if part, raw, ok := r.fetchLinkImagePartWithRaw(vCtx, msg.SenderID, tk.url, tk.headers, cfg, retention); ok {
						fetchedParts[idx] = part
						if tk.isCover && len(raw) <= 8<<20 {
							fetchedRaw[idx] = raw
						}
						fetchedOK[idx] = true
					}
					return nil
				})
			}
			_ = vg.Wait()
			vCancel()

			for i, tk := range vTasks {
				if !fetchedOK[i] {
					continue
				}
				msg.Parts = append(msg.Parts, fetchedParts[i])
				if len(fetchedRaw[i]) > 0 && tk.linkIdx >= 0 && tk.linkIdx < len(parsedLinks) && len(parsedLinks[tk.linkIdx].coverBytes) == 0 {
					parsedLinks[tk.linkIdx].coverBytes = fetchedRaw[i]
				}
			}
		}
	}

	if changed {
		_ = r.mgr.store.PatchMessageParts(ctx, msg)
	}
	partsOut := append([]model.Part(nil), msg.Parts...)
	return perceptionResult{parts: partsOut, changed: changed, imageKB: int(maxImgKB.Load()), parsedLinks: parsedLinks}
}

func (r *Room) fetchLinkImagePart(ctx context.Context, senderID, imgURL string, headers map[string]string, cfg *config.Config, retention time.Duration) (model.Part, bool) {
	part, _, ok := r.fetchLinkImagePartWithRaw(ctx, senderID, imgURL, headers, cfg, retention)
	return part, ok
}

func (r *Room) fetchLinkImagePartWithRaw(ctx context.Context, senderID, imgURL string, headers map[string]string, cfg *config.Config, retention time.Duration) (model.Part, []byte, bool) {
	if r.mgr.store == nil || imgURL == "" {
		return model.Part{}, nil, false
	}
	cctx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()
	maxBytes := int64(8 << 20)
	if cfg != nil && cfg.Frame.MaxImageMiB > 0 && int64(cfg.Frame.MaxImageMiB)<<20 < maxBytes {
		maxBytes = int64(cfg.Frame.MaxImageMiB) << 20
	}
	var raw []byte
	var err error
	if r.mgr.parser != nil {
		raw, err = r.mgr.parser.FetchMedia(cctx, parser.MediaAsset{
			Kind:    parser.MediaImage,
			URL:     imgURL,
			Headers: headers,
		}, maxBytes)
	} else {
		var code int
		raw, _, code, err = netutil.FetchLimited(cctx, r.mgr.httpClient(), imgURL, maxBytes, headers)
		if code >= 400 {
			err = fmt.Errorf("HTTP %d", code)
		}
	}
	if err != nil || len(raw) == 0 {
		return model.Part{}, nil, false
	}
	blob, err := r.mgr.store.Blobs().PutImage(raw)
	if err != nil {
		return model.Part{}, nil, false
	}
	asset, err := r.mgr.store.RegisterMediaAsset(cctx, r.ch, senderID, blob, retention)
	if err != nil {
		return model.Part{}, nil, false
	}
	return model.Part{
		Kind:     model.PartImage,
		URL:      imgURL,
		MediaID:  asset.MediaID,
		SHA256:   asset.SHA256,
		MimeType: asset.MimeType,
		Width:    asset.Width,
		Height:   asset.Height,
	}, raw, true
}

func (r *Room) collectFreshLinks(items []parsedLinkItem, now time.Time, ttl time.Duration) []parsedLinkItem {
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	// Prune expired entries.
	for u, ts := range r.recentLinks {
		if now.Sub(ts) >= ttl {
			delete(r.recentLinks, u)
		}
	}
	var fresh []parsedLinkItem
	for _, it := range items {
		if it.canonicalURL == "" {
			continue
		}
		if ts, ok := r.recentLinks[it.canonicalURL]; !ok || now.Sub(ts) >= ttl {
			fresh = append(fresh, it)
			r.recentLinks[it.canonicalURL] = now
		}
	}
	return fresh
}

func linkChannelDisabled(disabled []string, ch model.ChannelID) bool {
	if len(disabled) == 0 {
		return false
	}
	idStr := string(ch)
	nativeID := ch.NativeID()
	shortKey := ""
	if _, _, kind, nid, ok := model.ParseChannelID(ch); ok {
		shortKey = string(kind) + ":" + nid
	}
	for _, item := range disabled {
		if item == idStr || item == nativeID || (shortKey != "" && item == shortKey) {
			return true
		}
	}
	return false
}

func (r *Room) autoCollectSticker(ctx context.Context, cfg *config.Config, raw []byte, fallbackExt string) {
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:])
	pack := cfg.Sticker.DefaultPack
	if pack == "" {
		pack = "default"
	}
	ext := fallbackExt
	if len(raw) >= 4 && string(raw[:4]) == "GIF8" {
		ext = ".gif"
	} else if ext == "" {
		ext = ".png"
	}
	targetDir := filepath.Join(cfg.Sticker.PackDir, pack)
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return
	}
	name := hash[:16] + ext
	dst := filepath.Join(targetDir, name)
	if _, err := os.Stat(dst); os.IsNotExist(err) {
		_ = os.WriteFile(dst, raw, 0o644)
	}
	_ = r.mgr.store.UpsertSticker(ctx, model.Sticker{
		StickerID: "stk_" + hash[:12],
		PackID:    pack,
		SHA256:    hash,
		RelPath:   filepath.Join(pack, name),
		Status:    "needs_review",
		CreatedAt: time.Now(),
	}, nil, nil)
}

func (r *Room) recordBotCommandPhrase(normPhrase string, now time.Time) {
	if normPhrase == "" {
		return
	}
	if r.botCommandPhrases == nil {
		r.botCommandPhrases = make(map[string]time.Time)
	}
	r.botCommandPhrases[normPhrase] = now
	if len(r.botCommandPhrases) > 128 {
		cutoff := now.Add(-6 * time.Hour)
		for k, ts := range r.botCommandPhrases {
			if ts.Before(cutoff) {
				delete(r.botCommandPhrases, k)
			}
		}
	}
}

func (r *Room) isObservedBotCommand(txt string, now time.Time) bool {
	if len(r.botCommandPhrases) == 0 {
		return false
	}
	ts, ok := r.botCommandPhrases[strings.ToLower(strings.TrimSpace(txt))]
	if !ok {
		return false
	}
	return now.Sub(ts) <= 6*time.Hour
}

func isLikelyBotCommandPhrase(txt string) bool {
	s := strings.TrimSpace(txt)
	if s == "" {
		return true
	}
	low := strings.ToLower(s)
	for _, pref := range []string{"/", "!", ".", "！", "。", "bn", "poly ", "fx "} {
		if strings.HasPrefix(low, pref) {
			return true
		}
	}
	switch low {
	case "fx", "poly", "help", "ping", "status":
		return true
	}
	return false
}

func (r *Room) tryPlusOne(ctx context.Context, msg *model.Message, cfg *config.Config) plusOneAction {
	txt := strings.TrimSpace(msg.PlainText())
	runes := []rune(txt)
	now := time.Now()
	if txt == "" || len(runes) < 2 || len(runes) > 24 || strings.Contains(txt, "\n") ||
		isLikelyBotCommandPhrase(txt) || r.isObservedBotCommand(txt, now) || r.isRecentBotPhrase(txt, now) {
		r.plusOnePhrase = ""
		r.plusOneUsers = make(map[string]struct{})
		return plusOneNone
	}
	if txt != r.plusOnePhrase {
		r.plusOnePhrase = txt
		r.plusOneUsers = map[string]struct{}{msg.SenderID: {}}
		return plusOneNone
	}
	r.plusOneUsers[msg.SenderID] = struct{}{}
	if len(r.plusOneUsers) < cfg.Policy.PlusOne.MinUsers {
		return plusOneNone
	}
	if time.Since(r.lastPlusOne) < time.Duration(cfg.Policy.PlusOne.CooldownSec)*time.Second {
		return plusOneNone
	}
	roll := rand.Float64()
	// Reset tracking once the threshold is reached so 4th/5th identical messages don't re-roll repeatedly.
	r.plusOnePhrase = ""
	r.plusOneUsers = make(map[string]struct{})
	if roll < cfg.Policy.PlusOne.RepeatProb {
		r.lastPlusOne = time.Now()
		r.pendingMsgs = append(r.pendingMsgs, cloneMessage(*msg))
		if r.mgr.tr != nil && r.outboundRemaining(time.Now(), cfg.Policy.MaxMsgsPerMin) >= 2 {
			expEpoch := r.epoch.Load()
			botName := r.botDisplayName(cfg)
			echoText := txt
			r.pendingMsgs = append(r.pendingMsgs, model.Message{
				ChannelID:  r.ch,
				SenderID:   r.mgr.tr.SelfID(),
				SenderName: botName,
				FromBot:    true,
				Parts:      []model.Part{{Kind: model.PartText, Text: echoText}},
				CreatedAt:  time.Now(),
			})
			r.mgr.wg.Add(1)
			go func() {
				defer r.mgr.wg.Done()
				if r.epoch.Load() != expEpoch || r.isMuted(time.Now()) {
					return
				}
				sctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 5*time.Second)
				defer cancel()
				pid, err := r.mgr.tr.SendText(sctx, r.ch, echoText, transport.SendOptions{})
				if errors.Is(err, transport.ErrRiskMuted) {
					r.engageMuteWithErr(r.mgr.shutdownCtx, cfg, err)
					return
				}
				if err == nil {
					r.recordOutbound(time.Now())
					botMsg := model.Message{
						ChannelID:     r.ch,
						PlatformMsgID: pid,
						SenderID:      r.mgr.tr.SelfID(),
						SenderName:    botName,
						FromBot:       true,
						Parts:         []model.Part{{Kind: model.PartText, Text: echoText}},
						CreatedAt:     time.Now(),
					}
					_ = r.mgr.store.AppendMessage(r.mgr.shutdownCtx, &botMsg)
				}
			}()
		}
		if len(r.pendingMsgs) > 60 {
			r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
		}
		return plusOneEcho
	}
	if cfg.Policy.PlusOne.BreakProb > 0 && roll < cfg.Policy.PlusOne.RepeatProb+cfg.Policy.PlusOne.BreakProb {
		r.lastPlusOne = time.Now()
		return plusOneBreak
	}
	return plusOneNone
}

func (r *Room) onSystemTrigger(ev model.SystemTriggerEvent) bool {
	if r.isMuted(time.Now()) {
		r.mgr.log.Info("skipping scheduled trigger while muted", "channel", r.ch, "schedule_id", ev.ScheduleID)
		return false
	}
	if ev.Kind == "travel" && r.mgr.policy != nil && r.mgr.policy.IsMentionOnly(r.ch) {
		r.mgr.log.Info("skipping proactive travel trigger in mention-only channel", "channel", r.ch)
		return false
	}
	prefix := "[Scheduled Trigger] "
	trigKind := "cron"
	if ev.Kind == "price_alert" {
		prefix = "[Price Alert Trigger] "
	} else if ev.Kind == "travel" {
		prefix = "[Travel Event] "
		trigKind = "travel"
	}
	trigMsg := model.Message{
		ChannelID:  r.ch,
		SenderID:   "system",
		SenderName: "System",
		Parts:      []model.Part{{Kind: model.PartText, Text: prefix + ev.Prompt}},
		CreatedAt:  ev.CreatedAt,
	}
	r.pendingMsgs = append(r.pendingMsgs, trigMsg)
	r.pendingTrigger = &triggerState{
		msg:        trigMsg,
		kind:       trigKind,
		proactive:  false,
		enqueuedAt: time.Now(),
		enqMsgCnt:  r.msgCount.Load(),
	}
	return true
}

// startTurn hands off blocking Gate/LLM/delivery execution to a single managed worker goroutine
// so Room.run() continues draining r.mailbox (/reset, live msgCount, perception patches).
func (r *Room) startTurn(trig triggerState) {
	cfg := r.mgr.cfgMgr.Get()
	startEpoch := r.epoch.Load()
	batch := append([]model.Message(nil), r.pendingMsgs...)
	if len(batch) == 0 {
		batch = []model.Message{trig.msg}
	}
	r.pendingMsgs = nil

	seenCopy := make(map[string]bool, len(r.seenInSegment))
	for k, v := range r.seenInSegment {
		seenCopy[k] = v
	}
	tailEmojisCopy := append([]string(nil), r.recentTailEmojis...)
	lastSegID := r.lastSegID

	// Determine whether proactive gate is allowed to emit an emoji reaction on this turn:
	// - Never double-react on link messages that already received link_parser.reaction_emoji_id.
	// - Enforce a dedicated channel reaction cooldown (max(proactive_cooldown*15, 1200s)) AND a
	//   45-minute per-user cooldown so no single active member gets repeatedly poked with reactions.
	trig.reactAllowed = true
	if trig.kind == "link" && strings.TrimSpace(cfg.LinkParser.ReactionEmojiID) != "" {
		trig.reactAllowed = false
	} else {
		if cfg.Policy.ProactiveCooldownSec > 0 && !r.lastProactiveReact.IsZero() {
			reactCD := cfg.Policy.ProactiveCooldownSec * 15
			if reactCD < 1200 {
				reactCD = 1200
			}
			if time.Since(r.lastProactiveReact) < time.Duration(reactCD)*time.Second {
				trig.reactAllowed = false
			}
		}
		if trig.reactAllowed && trig.msg.SenderID != "" {
			if lastU, ok := r.lastReactByUser[trig.msg.SenderID]; ok && time.Since(lastU) < 45*time.Minute {
				trig.reactAllowed = false
			}
		}
	}
	if len(r.recentReactEmojis) > 0 {
		trig.recentReactEmojis = append([]string(nil), r.recentReactEmojis...)
	}

	turnCtx, cancel := context.WithCancel(r.mgr.shutdownCtx)
	r.turnActive = true
	r.turnBusy.Store(true)
	r.turnPhase.Store(turnPhaseGenerating)
	r.turnCancel = cancel
	r.turnTriggerKind = trig.kind
	r.turnTriggerSender = trig.msg.SenderID
	r.turnEnqueuedAt = trig.enqueuedAt
	if trig.kind == "poke" {
		r.lastPokeReply = time.Now()
	}

	r.mgr.wg.Add(1)
	go func() {
		defer r.mgr.wg.Done()
		defer cancel()
		out := r.runTurnWorker(turnCtx, trig, batch, startEpoch, lastSegID, seenCopy, tailEmojisCopy, cfg)
		select {
		case r.turnDoneCh <- out:
		case <-r.stopCh:
		}
	}()
}

func (r *Room) applyTurnOutcome(out turnOutcome) {
	if out.proactiveActed {
		now := time.Now()
		if out.trig.kind == "link" {
			r.lastLinkProactive = now
		} else {
			r.lastProactive = now
		}
		if out.proactiveReactEmoji != "" {
			r.lastProactiveReact = now
			if out.proactiveReactTargetID != "" {
				r.recordUserReaction(out.proactiveReactTargetID, now)
			}
			r.recentReactEmojis = append(r.recentReactEmojis, out.proactiveReactEmoji)
			if len(r.recentReactEmojis) > 3 {
				r.recentReactEmojis = r.recentReactEmojis[len(r.recentReactEmojis)-3:]
			}
			// Record a lightweight notice in pendingMsgs so the bot remembers its own reaction if someone asks about it.
			target := strings.TrimSpace(out.proactiveReactTarget)
			if target == "" {
				target = "群友"
			}
			r.pendingMsgs = append(r.pendingMsgs, model.Message{
				ChannelID:    r.ch,
				SenderID:     "system",
				SenderName:   "系统",
				SilentNotice: true,
				Parts: []model.Part{{
					Kind: model.PartText,
					Text: fmt.Sprintf("[系统注记: 你刚刚给 %s 的消息贴了一个「%s」QQ表情反应]", target, qqEmojiDisplayName(out.proactiveReactEmoji)),
				}},
				CreatedAt: now,
			})
			if len(r.pendingMsgs) > 60 {
				r.pendingMsgs = r.pendingMsgs[len(r.pendingMsgs)-60:]
			}
		}
	}
	if out.skippedThread {
		r.threadUserID = ""
		r.threadTurns = 0
		r.threadAdvisory = false
		r.threadAdvisoryDomain = AdvisoryDomainNone
	}
	if out.segID > 0 {
		if out.segID != r.lastSegID {
			r.lastSegID = out.segID
			r.seenInSegment = make(map[string]bool)
			r.recentTailEmojis = nil
		}
		for _, id := range out.seenMembers {
			r.seenInSegment[id] = true
		}
	}
	if out.committed {
		now := time.Now()
		r.lastBotReplyAt = now
		for _, phrase := range out.botPhrases {
			r.recordRecentBotPhrase(phrase, now)
		}
		if out.tailEmoji != "" {
			r.recentTailEmojis = append(r.recentTailEmojis, out.tailEmoji)
			if len(r.recentTailEmojis) > 3 {
				r.recentTailEmojis = r.recentTailEmojis[len(r.recentTailEmojis)-3:]
			}
		} else {
			r.recentTailEmojis = nil
		}
		if out.trig.kind == "link" {
			r.lastLinkProactive = now
		} else if out.trig.kind == "poke" {
			r.lastPokeReply = now
		} else if out.trig.proactive || out.trig.kind == "nickname" {
			r.lastProactive = now
		}
		if r.ch.IsGroup() && out.trig.msg.SenderID != "" && out.trig.msg.SenderID != "system" {
			r.recordRecentBotTurn(out.trig.msg.SenderID, out.advisory, now)
		}
		// Only explicit user-initiated interactions open or extend a thread continuation window.
		// Unsolicited interjections (proactive/nickname/link/recall_gossip/plus_one_break/poke) must NEVER
		// hijack a human's subsequent messages into unsolicited multi-turn chatter.
		if out.trig.msg.SenderID != "" && out.trig.msg.SenderID != "system" &&
			(out.trig.kind == "mention" || out.trig.kind == "reply" || out.trig.kind == "thread" || out.trig.kind == "dm") {
			// Reset threadTurns to 1 on a fresh explicit mention/reply so a user is never permanently locked out.
			if r.threadUserID == out.trig.msg.SenderID && out.trig.kind == "thread" {
				r.threadTurns++
			} else {
				r.threadUserID = out.trig.msg.SenderID
				r.threadTurns = 1
			}
			r.threadAdvisory = out.advisory
			r.threadAdvisoryDomain = out.advisoryDomain
			r.threadLastAt = now
		}
		return
	}
	// Restore uncommitted batch if epoch didn't change (e.g. LLM error / stale drop / 0 sent) so background context isn't lost.
	if len(out.uncommittedBatch) > 0 && r.epoch.Load() == out.epoch {
		merged := make([]model.Message, 0, len(out.uncommittedBatch)+len(r.pendingMsgs))
		merged = append(merged, out.uncommittedBatch...)
		merged = append(merged, r.pendingMsgs...)
		if len(merged) > 60 {
			merged = merged[len(merged)-60:]
		}
		r.pendingMsgs = merged
	}
}

func (r *Room) runTurnWorker(
	ctx context.Context,
	trig triggerState,
	batch []model.Message,
	startEpoch int64,
	lastSegID int64,
	seenInSegment map[string]bool,
	recentTailEmojis []string,
	cfg *config.Config,
) turnOutcome {
	outcome := turnOutcome{
		epoch:            startEpoch,
		trig:             trig,
		uncommittedBatch: batch,
	}

	// Stale-drop check #1 (before generation).
	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.log.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "pre_gen")
		return outcome
	}

	// Proactive fast-model JSON Gate (reply | react:<emoji> | ignore).
	if trig.proactive && r.mgr.hub != nil {
		decision := r.runProactiveGate(ctx, trig, cfg)
		if decision == "ignore" {
			return outcome
		}
		if strings.HasPrefix(decision, "react:") {
			if !trig.reactAllowed {
				return outcome
			}
			emoji := strings.TrimSpace(strings.TrimPrefix(decision, "react:"))
			if shouldSkipDuplicateReaction(emoji, trig.recentReactEmojis) {
				return outcome
			}
			if r.mgr.tr != nil && trig.msg.PlatformMsgID != "" && emoji != "" {
				if err := r.mgr.tr.SendReaction(ctx, r.ch, trig.msg.PlatformMsgID, emoji); errors.Is(err, transport.ErrRiskMuted) {
					r.engageMuteWithErr(ctx, cfg, err)
				} else if err != nil {
					r.mgr.log.Warn("proactive gate reaction failed", "channel", r.ch, "emoji", emoji, "err", err)
				} else {
					outcome.proactiveActed = true
					outcome.proactiveReactEmoji = emoji
					outcome.proactiveReactTarget = trig.msg.SenderName
					outcome.proactiveReactTargetID = trig.msg.SenderID
					r.mgr.log.Info("proactive gate reacted", "channel", r.ch, "emoji", emoji)
				}
			}
			return outcome
		}
	}

	// Ensure active segment (with Segment-Pinned Memory Snapshot frozen ONCE at segment creation).
	toolsHash := ""
	if r.mgr.registry != nil {
		toolsHash = r.mgr.registry.Hash()
	}
	scopeHash := frame.ScopeHash(cfg.PersonaHash, toolsHash, cfg.Models.Primary.Model)

	activeMembers := uniqueSenders(batch)
	seg, closedSeg, err := r.mgr.frames.EnsureActiveSegmentWithClose(
		ctx, r.ch, startEpoch, scopeHash,
		func(sctx context.Context) (frame.SnapshotInput, error) {
			now := time.Now()
			var snap frame.SnapshotInput
			if r.mgr.memory != nil {
				var serr error
				snap, serr = r.mgr.memory.BuildSnapshotWithTime(sctx, r.ch, activeMembers, now, cfg.Location())
				if serr != nil {
					return snap, serr
				}
			}
			if r.mgr.travel != nil && r.mgr.travel.Enabled() {
				snap.TravelStatus = r.mgr.travel.SnapshotForChannel(sctx, r.ch, now, cfg.Location())
			}
			selfID := ""
			if r.mgr.tr != nil {
				selfID = strings.TrimSpace(r.mgr.tr.SelfID())
			}
			if selfID == "" {
				if _, botID, _, _, ok := model.ParseChannelID(r.ch); ok {
					selfID = strings.TrimSpace(botID)
				}
			}
			botName := r.botDisplayName(cfg)
			if selfID != "" {
				snap.BotIdentity = fmt.Sprintf("群内昵称: %s | 你的 QQ 号(ID): %s", botName, selfID)
			} else if botName != "" {
				snap.BotIdentity = fmt.Sprintf("群内昵称: %s", botName)
			}
			return snap, nil
		},
		func(sctx context.Context, closed *store.SegmentRecord) string {
			// Idle segments are normally pre-closed in the background; keep inline fallback brief (2s)
			// so passive rotations (e.g. hot-reload) never stall first-token latency.
			sumCtx, cancel := context.WithTimeout(sctx, 2*time.Second)
			defer cancel()
			return r.mgr.generateSegmentSummary(sumCtx, closed)
		},
	)
	if err != nil {
		r.mgr.log.Error("ensure segment failed", "channel", r.ch, "err", err)
		return outcome
	}
	if closedSeg != nil {
		r.mgr.wg.Add(1)
		go func(cseg *store.SegmentRecord) {
			defer r.mgr.wg.Done()
			r.mgr.summarizeClosedSegment(cseg)
		}(closedSeg)
	}
	outcome.segID = seg.ID
	if seg.ID != lastSegID {
		seenInSegment = make(map[string]bool)
		recentTailEmojis = nil
		for _, id := range activeMembers {
			seenInSegment[id] = true
		}
	}

	// Mid-segment new member compact one-time delta lines (keeps msg[1] byte-identical!).
	var newMemberDelta []string
	for _, m := range batch {
		if m.FromBot || m.SenderID == "system" || m.SenderRole == "ignored_bot" || seenInSegment[m.SenderID] {
			continue
		}
		seenInSegment[m.SenderID] = true
		if r.mgr.memory != nil {
			if delta := r.mgr.memory.MemberCardDelta(ctx, r.ch, m.SenderID, m.SenderName); delta != "" {
				newMemberDelta = append(newMemberDelta, delta)
			}
		}
	}
	for id := range seenInSegment {
		outcome.seenMembers = append(outcome.seenMembers, id)
	}

	trigIDs := make([]string, 0, len(trig.extraTriggers)+1)
	for _, em := range trig.extraTriggers {
		if em.PlatformMsgID != "" {
			trigIDs = append(trigIDs, em.PlatformMsgID)
		}
	}
	if trig.msg.PlatformMsgID != "" {
		trigIDs = append(trigIDs, trig.msg.PlatformMsgID)
	}
	userPayload := frame.FormatUserTurnWithTriggers(
		batch, cfg.Location(), newMemberDelta, trigIDs,
		cfg.Frame.MaxBackgroundImages, cfg.Frame.MaxImagesPerRequest,
	)
	advisoryDomain := AdvisoryDomainNone
	if cfg.Policy.Advisory.IsEnabled() {
		advisoryDomain = DetectAdvisoryDomainWithPrev(trig.msg.TextOnly(), trig.kind, trig.inAdvisoryThread, trig.advisoryDomain)
		if advisoryDomain == AdvisoryDomainNone {
			for _, em := range trig.extraTriggers {
				if d := DetectAdvisoryDomainWithPrev(em.TextOnly(), trig.kind, false, AdvisoryDomainNone); d != AdvisoryDomainNone {
					advisoryDomain = d
					break
				}
			}
		}
	}
	advisoryMode := advisoryDomain != AdvisoryDomainNone
	outcome.advisory = advisoryMode
	outcome.advisoryDomain = advisoryDomain

	var ephemeralHint string
	if trig.soloMonologue && !advisoryMode {
		ephemeralHint = "[提示: 过去几分钟里你已经连续和同一位群友刷了好几轮闲聊，为避免霸屏惹烦其他群友，本轮务必极简冷处理（1~6字收尾，或仅发一个表情包；若是反复表白/调戏/连戳则直接输出 [[skip]] 闭嘴），绝不要分多条刷屏或陪演戏。]"
	} else if trig.kind == "plus_one_break" {
		ephemeralHint = "[提示: 多名群友正在刷屏复读同一句话（并不是在抄你的话），用一句简短俏皮的话自然打断复读队列即可（1~15字）。]"
	} else if trig.kind == "poke_bystander" {
		ephemeralHint = "[提示: 这是群友之间互戳，不是戳你；觉得有节目效果就随口吃瓜调侃一句，没必要接就回复 [[skip]]。]"
	} else if trig.kind == "recall_gossip" {
		ephemeralHint = "[提示: 群友刚秒撤回了一条消息，顺口吃瓜调侃一句（1~12字，别原封不动复述敏感或隐私内容），没意思就直接输出 [[skip]]。]"
	} else if trig.kind == "nickname" && !advisoryMode {
		ephemeralHint = "[提示: 群友提到了你的昵称；若是在叫你或调侃你就自然短句接一句，若只是在和别人第三人称顺带提到你、或带抱怨嫌烦语气，直接输出 [[skip]] 闭嘴。]"
	} else if trig.kind == "proactive" && !advisoryMode {
		ephemeralHint = "[提示: 你正在主动插话（没人点名你），务必极简轻松（最多1条短句，3~18字），只接明显好玩/有梗的点；绝不要说教、挑衅拱火，也不要抢答别人明显在问其他群友或吐槽发泄的话，觉得插嘴多余就直接输出 [[skip]]。]"
	} else if trig.kind == "link" {
		ephemeralHint = "[提示: 系统已将这条链接的解析预览（文字/卡片/图文或视频）发到群里了，不要重复复读标题和播放量等基础信息；只按你的性格顺口吐槽、接梗或补一句有意思的点评，觉得解析本身已经够清楚、没必要再补话就直接输出 [[skip]]。]"
	} else if advisoryDomain == AdvisoryDomainTravel {
		ephemeralHint = "[提示: 群友在认真问旅游/出行/酒店/美食/航旅攻略，切入“嘴硬但真懂行的旅行老哥”模式：1) 先注意对方群名片或上下文里的常驻地、出发日期、航班车次和预算；2) 先并发核验：做海外/长线/多日路线或片区选址时，并发调 kb_search（拿地理片区、经典动线骨架与人文深度）和 web_search_prime(content_size=\"high\", search_recency_filter=\"oneYear\")（核验今年最新营业状态、价格、预约、闭馆日与签证退税新政，绝不照搬旧书价格或过时店名），需要未来天气/日落调 weather，需要外币换算调 quote，顺手可用 recall(mode=\"memory\"或\"raw\", query=\"目的地\") 翻本群群友近期去过的实测经验；3) 先甩结论，按地理分区排顺路动线不折返跑，落到具体片区/地铁站或店名，补1~2条实战避坑，查不到实时房价舱位就坦诚说明并给查价动作绝不瞎编；4) 多日行程或酒店对比可直接用 compute 的 chart.card/chart.table 出图，正文保持高密度纯文本分段，不要写 Markdown #/** 符号和 AI 客服腔。]"
	} else if advisoryMode {
		ephemeralHint = "[提示: 群友在认真问攻略/建议/研判，切入“嘴硬但真懂行的群友”模式：先给结论、给带取舍条件的方案、补1~2条实战避坑（涉及时效价格/财报/版本/新规先并发查证再答）；做多款参数横评或多日行程表可直接用 compute 的 chart.table/chart.card 出图，正文保持高密度纯文本分段，不要写 Markdown #/** 符号和 AI 客服腔。]"
	} else if trig.kind == "thread" && !hasRichMediaPart(trig.msg) && len([]rune(strings.TrimSpace(trig.msg.TextOnly()))) <= 6 {
		ephemeralHint = "[提示: 这是续聊且对方回复很简短，若已自然收尾可直接输出 [[skip]] 闭嘴，或只输出 [[sticker: 情绪]] 纯发表情包，不必硬接文字。]"
	}
	if len(trig.extraTriggers) > 0 {
		multiNote := "[提示: 本轮有两位及以上群友同时找你（均列在 [当前触发消息] 中），请顺手分别简短回应各自的问题，别漏掉前一位。]"
		if ephemeralHint != "" {
			ephemeralHint += "\n" + multiNote
		} else {
			ephemeralHint = multiNote
		}
	}
	turnIn := agent.TurnInput{
		ChannelID:     r.ch,
		Epoch:         startEpoch,
		Segment:       seg,
		PersonaText:   cfg.PersonaText,
		UserPayload:   userPayload,
		EphemeralHint: ephemeralHint,
		SenderID:      trig.msg.SenderID,
		SenderName:    trig.msg.SenderName,
		IsAdmin:       cfg.IsAdmin(trig.msg.SenderID),
		TriggerMsgID:  trig.msg.PlatformMsgID,
		TriggerKind:   trig.kind,
		AdvisoryMode:  advisoryMode,
	}
	if advisoryMode {
		turnIn.ReasoningEffort = cfg.Policy.Advisory.ReasoningEffort
		turnIn.ThinkingType = cfg.Policy.Advisory.ThinkingType
		turnIn.Temperature = cfg.Policy.Advisory.Temperature
		turnIn.TopP = cfg.Policy.Advisory.TopP
		turnIn.PresencePenalty = cfg.Policy.Advisory.PresencePenalty
		turnIn.FrequencyPenalty = cfg.Policy.Advisory.FrequencyPenalty
		turnIn.MaxToolIterations = cfg.Policy.Advisory.MaxToolIterations
	}
	out, err := r.mgr.runner.Run(ctx, turnIn)
	if err != nil {
		if infer.IsContentFiltered(err) && r.mgr.store != nil {
			_ = r.mgr.store.CloseSegment(ctx, seg.ID, "")
			_ = r.mgr.store.SetChannelActiveSegment(ctx, r.ch, 0)
			r.mgr.log.Warn("closed content-filtered segment to prevent sticky failure", "channel", r.ch, "segment", seg.ID)
		}
		if ctx.Err() == nil {
			r.mgr.log.Error("agent turn failed", "channel", r.ch, "err", err)
		}
		return outcome
	}

	// Graceful natural silence when the model outputs [[skip]] with no text/media/sticker.
	if out.Skipped && out.Text == "" && len(out.DirectMedia) == 0 && out.StickerIntent == "" {
		r.mgr.log.Info("turn skipped gracefully",
			"channel", r.ch,
			"trigger", trig.kind,
			"solo_monologue", trig.soloMonologue,
			"seg_id", seg.ID,
			"prompt_tok", out.Stats.PromptTokens,
			"cached_tok", out.Stats.CachedTokens,
			"latency_ms", out.Stats.TotalLatencyMs,
		)
		// Avoid leaving an empty 0-frame shell segment open when a brand-new segment skipped immediately.
		if seg.ID != lastSegID && r.mgr.store != nil {
			if deleted, _ := r.mgr.store.DeleteEmptySegment(ctx, r.ch, seg.ID); deleted {
				outcome.segID = lastSegID
			}
		}
		if trig.kind == "thread" {
			outcome.skippedThread = true
		}
		if trig.proactive || trig.kind == "nickname" {
			outcome.proactiveActed = true
		}
		return outcome
	}

	// Abort if /reset happened or channel moved on while LLM was thinking.
	// Because Room.run() keeps draining mailbox concurrently, r.epoch and r.msgCount are LIVE here!
	if r.epoch.Load() != startEpoch || r.isStale(trig, cfg) {
		r.mgr.log.Info("turn dropped stale", "channel", r.ch, "trigger", trig.kind, "stage", "post_gen",
			"new_msgs", int(r.msgCount.Load()-trig.enqMsgCnt))
		return outcome
	}

	// Build TurnPlan with natural output formatting using LIVE message displacement count.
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
		r.mgr.log.Warn("dropped empty reply after output sanitization", "channel", r.ch, "trigger", trig.kind)
		return outcome
	}
	bubblePolicy := cfg.Policy
	if trig.soloMonologue && !advisoryMode {
		bubblePolicy.MaxReplyBubbles = 1
	}
	bubbles := FormatBubblesWithMode(cleanOutText, bubblePolicy, advisoryMode)
	var forwardLead string
	var forwardNodeTexts []string
	fwdMin := cfg.Policy.Advisory.ForwardMinChars
	if len(out.DirectMedia) > 0 && fwdMin > 0 {
		// When a guide/comparison PNG card was already generated, avoid redundant forward-card wrapping
		// unless the accompanying prose itself is very long.
		if doubled := fwdMin * 2; doubled > 700 {
			fwdMin = doubled
		} else {
			fwdMin = 700
		}
	}
	cleanRuneLen := len([]rune(strings.TrimSpace(cleanOutText)))
	nonAdvFwdMin := fwdMin + 170
	if nonAdvFwdMin < 550 {
		nonAdvFwdMin = 550
	}
	shouldForward := r.ch.IsGroup() && fwdMin > 0 && ((advisoryMode && cleanRuneLen >= fwdMin) ||
		(!advisoryMode && len(out.DirectMedia) == 0 && cleanRuneLen >= nonAdvFwdMin && IsStructuredReply(cleanOutText)))
	if shouldForward {
		selfID := ""
		if r.mgr.tr != nil {
			selfID = r.mgr.tr.SelfID()
		}
		if lead, fnodes := BuildForwardGuide(cleanOutText, r.botDisplayName(cfg), selfID); len(fnodes) >= 2 {
			forwardLead = lead
			for _, fn := range fnodes {
				forwardNodeTexts = append(forwardNodeTexts, fn.Text)
			}
		}
	}
	replyTo, mentionUser := SmartReplyDecoration(trig, int(r.msgCount.Load()-trig.enqMsgCnt), cfg.Policy)
	pokeAfter := false
	if !trig.soloMonologue &&
		!(r.mgr.policy != nil && r.mgr.policy.IsMentionOnly(r.ch)) &&
		cfg.Policy.Poke.Mode != "ignore" &&
		cfg.Policy.Poke.AfterReplyProb > 0 &&
		trig.msg.SenderID != "" && trig.msg.SenderID != "system" &&
		len([]rune(cleanOutText)) > 0 &&
		(cfg.Policy.Poke.AfterReplyMaxChars <= 0 || len([]rune(cleanOutText)) <= cfg.Policy.Poke.AfterReplyMaxChars) &&
		rand.Float64() < cfg.Policy.Poke.AfterReplyProb {
		pokeAfter = true
	}
	plan := model.TurnPlan{
		ChannelID:      r.ch,
		Epoch:          startEpoch,
		SegmentID:      seg.ID,
		TriggerMsgID:   trig.msg.PlatformMsgID,
		TriggerUserID:  trig.msg.SenderID,
		TriggerKind:    trig.kind,
		Advisory:       advisoryMode,
		RawText:        cleanOutText,
		Bubbles:        bubbles,
		ForwardLead:    forwardLead,
		ForwardNodes:   forwardNodeTexts,
		DirectMedia:    out.DirectMedia,
		StickerIntent:  out.StickerIntent,
		ReplyToMsgID:   replyTo,
		MentionUserID:  mentionUser,
		PokeAfterReply: pokeAfter,
	}

	// Atomically transition generating -> delivering so an incoming same-sender superseding trigger
	// can never cancel mid-delivery, and an already-superseded turn exits cleanly with zero frames committed.
	if !r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseDelivering) || ctx.Err() != nil {
		return outcome
	}

	committed := r.deliverPlan(ctx, seg, plan, out.NewFrames, out.TrimUpToIndex, out.ContentFilterRecovered, out.Stats, trig, cfg)
	if committed {
		outcome.committed = true
		outcome.uncommittedBatch = nil
		outcome.botPhrases = plan.Bubbles
	}
	return outcome
}

func (r *Room) deliverPlan(ctx context.Context, seg *store.SegmentRecord, plan model.TurnPlan, newFrames []frame.StoredFramePayload, trimUpToIdx int, contentFilterRecovered bool, stats agent.TurnStats, trig triggerState, cfg *config.Config) bool {
	delID, _ := r.mgr.store.CreateDelivery(ctx, plan)
	var sent []model.SentItem
	var deliveryErr error
	status := model.DeliverySent
	stickerDispatched := false

	if r.mgr.tr != nil {
		// Transition ledger planned -> sending before outbound transport calls (SPEC §3).
		_ = r.mgr.store.UpdateDelivery(ctx, delID, model.DeliverySending, nil)

		// Per-channel group rate-limit protection: collapse multi-bubbles into 1 when 60s quota is tight,
		// and wait briefly if the rolling window is currently full so we stay below QQ's 10 msgs/min hard cap.
		maxPerMin := cfg.Policy.MaxMsgsPerMin
		if r.ch.IsGroup() && maxPerMin > 0 {
			rem := r.outboundRemaining(time.Now(), maxPerMin)
			needed := len(plan.Bubbles) + len(plan.DirectMedia)
			if len(plan.Bubbles) > 1 && rem <= needed {
				plan.Bubbles = []string{strings.Join(plan.Bubbles, "\n")}
				r.mgr.log.Info("collapsed bubbles for rate-limit headroom", "channel", r.ch, "remaining", rem, "needed", needed)
			}
			if rem <= 0 {
				_ = r.waitForOutboundSlot(ctx, maxPerMin, 15*time.Second)
			}
		}

		// 1. Send text bubbles (or concise lead-in + merged-forward card for long group guides).
		forwardDelivered := false
		if len(plan.ForwardNodes) >= 2 && r.epoch.Load() == plan.Epoch {
			if r.ch.IsGroup() && maxPerMin > 0 && r.outboundRemaining(time.Now(), maxPerMin) <= 0 {
				_ = r.waitForOutboundSlot(ctx, maxPerMin, 15*time.Second)
			}
			botName := r.botDisplayName(cfg)
			selfID := r.mgr.tr.SelfID()
			fnodes := make([]transport.ForwardNode, 0, len(plan.ForwardNodes))
			for _, txt := range plan.ForwardNodes {
				fnodes = append(fnodes, transport.ForwardNode{
					SenderID:   selfID,
					SenderName: botName,
					Text:       txt,
				})
			}
			fpid, ferr := r.mgr.tr.SendForward(ctx, r.ch, fnodes, ExtractGuideTitle(plan.RawText, botName))
			if ferr == nil {
				forwardDelivered = true
				r.recordOutbound(time.Now())
				sent = append(sent, model.SentItem{
					Kind:          "forward",
					PlatformMsgID: fpid,
					Text:          plan.RawText,
					SentAt:        time.Now().UnixMilli(),
				})
				if strings.TrimSpace(plan.ForwardLead) != "" && r.epoch.Load() == plan.Epoch {
					opts := transport.SendOptions{
						ReplyToMsgID:  plan.ReplyToMsgID,
						MentionUserID: plan.MentionUserID,
					}
					if lpid, lerr := r.mgr.tr.SendText(ctx, r.ch, plan.ForwardLead, opts); lerr == nil {
						r.recordOutbound(time.Now())
						sent = append(sent, model.SentItem{
							Kind:          "text",
							PlatformMsgID: lpid,
							Text:          plan.ForwardLead,
							SentAt:        time.Now().UnixMilli(),
						})
					} else if errors.Is(lerr, transport.ErrRiskMuted) {
						deliveryErr = lerr
						status = model.DeliveryAbortedRisk
						r.engageMuteWithErr(ctx, cfg, lerr)
					}
				}
				_ = r.mgr.store.AppendMessage(ctx, &model.Message{
					ChannelID:     r.ch,
					PlatformMsgID: fpid,
					SenderID:      selfID,
					SenderName:    botName,
					FromBot:       true,
					Parts:         []model.Part{{Kind: model.PartText, Text: plan.RawText}},
					CreatedAt:     time.Now(),
				})
			} else if errors.Is(ferr, transport.ErrRiskMuted) {
				deliveryErr = ferr
				status = model.DeliveryAbortedRisk
				r.engageMuteWithErr(ctx, cfg, ferr)
				forwardDelivered = true // Stop without falling back when risk-muted
			} else {
				r.mgr.log.Warn("forward guide delivery failed, falling back to plain bubbles", "channel", r.ch, "err", ferr)
			}
		}

		if !forwardDelivered {
		bubbleLoop:
			for i, b := range plan.Bubbles {
				if r.epoch.Load() != plan.Epoch {
					status = model.DeliveryAbortedEpoch
					break bubbleLoop
				}
				if i > 0 {
					delay := bubbleDelay(b, cfg.Policy.BubbleTypingDelayMax)
					select {
					case <-time.After(delay):
					case <-ctx.Done():
						if r.epoch.Load() != plan.Epoch {
							status = model.DeliveryAbortedEpoch
						} else {
							status = model.DeliveryPartial
						}
						break bubbleLoop
					}
					if r.epoch.Load() != plan.Epoch {
						status = model.DeliveryAbortedEpoch
						break bubbleLoop
					}
				}
				if r.ch.IsGroup() && maxPerMin > 0 && r.outboundRemaining(time.Now(), maxPerMin) <= 0 {
					_ = r.waitForOutboundSlot(ctx, maxPerMin, 15*time.Second)
				}
				opts := transport.SendOptions{}
				if i == 0 {
					opts.ReplyToMsgID = plan.ReplyToMsgID
					opts.MentionUserID = plan.MentionUserID
				}
				pid, err := r.mgr.tr.SendText(ctx, r.ch, b, opts)
				if err != nil {
					deliveryErr = err
					if errors.Is(err, transport.ErrRiskMuted) {
						status = model.DeliveryAbortedRisk
						r.engageMuteWithErr(ctx, cfg, err)
					} else if len(sent) > 0 {
						status = model.DeliveryPartial
					} else {
						status = model.DeliveryFailed
					}
					break bubbleLoop
				}
				r.recordOutbound(time.Now())
				sent = append(sent, model.SentItem{
					Kind:          "text",
					PlatformMsgID: pid,
					Text:          b,
					SentAt:        time.Now().UnixMilli(),
				})
				// Record bot reply in L0 timeline.
				_ = r.mgr.store.AppendMessage(ctx, &model.Message{
					ChannelID:     r.ch,
					PlatformMsgID: pid,
					SenderID:      r.mgr.tr.SelfID(),
					SenderName:    r.botDisplayName(cfg),
					FromBot:       true,
					Parts:         []model.Part{{Kind: model.PartText, Text: b}},
					CreatedAt:     time.Now(),
				})
			}
		}

		// 2. Send DirectMedia (e.g. PNG charts from compute/quote) if text succeeded.
		if status == model.DeliverySent {
			retention := time.Duration(cfg.Frame.MediaRetentionHours) * time.Hour
		mediaLoop:
			for di, dm := range plan.DirectMedia {
				if len(sent) > 0 || di > 0 {
					select {
					case <-time.After(400 * time.Millisecond):
					case <-ctx.Done():
						status = model.DeliveryPartial
						break mediaLoop
					}
				}
				if r.epoch.Load() != plan.Epoch {
					status = model.DeliveryAbortedEpoch
					break mediaLoop
				}
				if r.ch.IsGroup() && maxPerMin > 0 && r.outboundRemaining(time.Now(), maxPerMin) <= 0 {
					_ = r.waitForOutboundSlot(ctx, maxPerMin, 15*time.Second)
				}
				pid, err := r.mgr.tr.SendImage(ctx, r.ch, dm.Data, dm.MimeType, transport.SendOptions{})
				if err != nil {
					deliveryErr = err
					if errors.Is(err, transport.ErrRiskMuted) {
						status = model.DeliveryAbortedRisk
						r.engageMuteWithErr(ctx, cfg, err)
					} else if len(sent) > 0 {
						status = model.DeliveryPartial
					} else {
						status = model.DeliveryFailed
					}
					break
				}
				r.recordOutbound(time.Now())
				mediaID := dm.MediaID
				sha := dm.SHA256
				mime := dm.MimeType
				if mediaID == "" && len(dm.Data) > 0 {
					if blob, berr := r.mgr.store.Blobs().PutImage(dm.Data); berr == nil {
						if asset, aerr := r.mgr.store.RegisterMediaAsset(ctx, r.ch, r.mgr.tr.SelfID(), blob, retention); aerr == nil {
							mediaID = asset.MediaID
							sha = asset.SHA256
							mime = asset.MimeType
						}
					}
				}
				sent = append(sent, model.SentItem{
					Kind:          "image",
					PlatformMsgID: pid,
					MediaID:       mediaID,
					SentAt:        time.Now().UnixMilli(),
				})
				// Record delivered media into public L0 timeline (SPEC §3).
				_ = r.mgr.store.AppendMessage(ctx, &model.Message{
					ChannelID:     r.ch,
					PlatformMsgID: pid,
					SenderID:      r.mgr.tr.SelfID(),
					SenderName:    r.botDisplayName(cfg),
					FromBot:       true,
					Parts: []model.Part{{
						Kind:     model.PartImage,
						MediaID:  mediaID,
						SHA256:   sha,
						MimeType: mime,
						Text:     dm.Caption,
					}},
					CreatedAt: time.Now(),
				})
			}
		}

		// 3. Reaction sticker:
		// - When the turn has NO text/media/forward (sticker-only turn), send synchronously so delivery
		//   status, error telemetry, and FrozenFrame commit accurately reflect whether the sticker was delivered.
		// - Otherwise, dispatch zero-latency post-ACK asynchronously when rate-limit headroom allows.
		stickerOnly := len(plan.Bubbles) == 0 && len(plan.DirectMedia) == 0 && len(plan.ForwardNodes) < 2
		stickerRoomOK := !r.ch.IsGroup() || stickerOnly || r.outboundRemaining(time.Now(), maxPerMin) >= 2
		if status == model.DeliverySent && plan.StickerIntent != "" && r.mgr.stickers != nil && stickerRoomOK {
			ctxQ := trig.msg.PlainText() + " -> " + plan.RawText
			botName := r.botDisplayName(cfg)
			if stickerOnly {
				searchCtx, searchCancel := context.WithTimeout(ctx, 6*time.Second)
				hit, serr := r.mgr.stickers.PickOne(searchCtx, sticker.SearchOptions{
					ChannelID:      r.ch,
					Query:          plan.StickerIntent,
					ContextQuery:   ctxQ,
					ExplicitLookup: false,
				})
				searchCancel()
				if serr != nil || hit == nil {
					if serr != nil {
						deliveryErr = serr
					} else {
						deliveryErr = errors.New("sticker: no matching sticker found")
					}
					status = model.DeliveryFailed
				} else if r.epoch.Load() != plan.Epoch {
					status = model.DeliveryAbortedEpoch
				} else if raw, rerr := r.mgr.stickers.ReadStickerFile(hit.Sticker); rerr != nil {
					deliveryErr = rerr
					status = model.DeliveryFailed
				} else {
					if r.ch.IsGroup() && maxPerMin > 0 && r.outboundRemaining(time.Now(), maxPerMin) <= 0 {
						_ = r.waitForOutboundSlot(ctx, maxPerMin, 15*time.Second)
					}
					mime := sticker.MimeTypeFor(hit.Sticker)
					sendCtx, sendCancel := context.WithTimeout(ctx, 12*time.Second)
					pid, ierr := r.mgr.tr.SendImage(sendCtx, r.ch, raw, mime, transport.SendOptions{})
					sendCancel()
					if ierr != nil {
						deliveryErr = ierr
						if errors.Is(ierr, transport.ErrRiskMuted) {
							status = model.DeliveryAbortedRisk
							r.engageMuteWithErr(ctx, cfg, ierr)
						} else {
							status = model.DeliveryFailed
						}
					} else {
						r.recordOutbound(time.Now())
						_ = r.mgr.store.RecordStickerUse(ctx, r.ch, hit.Sticker.StickerID)
						sent = append(sent, model.SentItem{
							Kind:          "sticker",
							PlatformMsgID: pid,
							Text:          "[sticker:" + hit.Sticker.StickerID + "]",
							SentAt:        time.Now().UnixMilli(),
						})
						stkSHA, stkMime := r.cacheStickerBlob(hit.Sticker, raw, mime)
						_ = r.mgr.store.AppendMessage(ctx, &model.Message{
							ChannelID:     r.ch,
							PlatformMsgID: pid,
							SenderID:      r.mgr.tr.SelfID(),
							SenderName:    botName,
							FromBot:       true,
							Parts: []model.Part{{
								Kind:     model.PartImage,
								SHA256:   stkSHA,
								MimeType: stkMime,
								Text:     formatStickerL0Text(hit.Sticker, plan.StickerIntent),
							}},
							CreatedAt: time.Now(),
						})
					}
				}
			} else {
				stickerDispatched = true
				hasPrecedingText := strings.TrimSpace(plan.RawText) != ""
				r.mgr.stickers.DispatchAsync(
					r.mgr.shutdownCtx,
					r.ch,
					plan.Epoch,
					plan.StickerIntent,
					ctxQ,
					func() int64 { return r.epoch.Load() },
					func(sctx context.Context, st model.Sticker, imgBytes []byte) error {
						if hasPrecedingText {
							delay := time.Duration((0.35 + rand.Float64()*0.65) * float64(time.Second))
							select {
							case <-time.After(delay):
							case <-sctx.Done():
								return sctx.Err()
							}
							if r.epoch.Load() != plan.Epoch {
								return context.Canceled
							}
							if r.ch.IsGroup() && maxPerMin > 0 && r.outboundRemaining(time.Now(), maxPerMin) <= 0 {
								return nil // Drop optional reaction sticker if quota became tight during delay
							}
						}
						mime := sticker.MimeTypeFor(st)
						pid, err := r.mgr.tr.SendImage(sctx, r.ch, imgBytes, mime, transport.SendOptions{})
						if err != nil {
							if errors.Is(err, transport.ErrRiskMuted) {
								r.engageMuteWithErr(sctx, cfg, err)
							}
							return err
						}
						r.recordOutbound(time.Now())
						// Record sent reaction sticker into public L0 media timeline (SPEC §9) and BlobStore
						// so quoting the bot's own sticker immediately surfaces both its visual and intent.
						stkSHA, stkMime := r.cacheStickerBlob(st, imgBytes, mime)
						_ = r.mgr.store.AppendMessage(sctx, &model.Message{
							ChannelID:     r.ch,
							PlatformMsgID: pid,
							SenderID:      r.mgr.tr.SelfID(),
							SenderName:    botName,
							FromBot:       true,
							Parts: []model.Part{{
								Kind:     model.PartImage,
								SHA256:   stkSHA,
								MimeType: stkMime,
								Text:     formatStickerL0Text(st, plan.StickerIntent),
							}},
							CreatedAt: time.Now(),
						})
						return nil
					},
				)
			}
		}

		// 4. Optional playful poke after concise reply (SPEC §5.3 / PokeConfig).
		if status == model.DeliverySent && plan.PokeAfterReply && plan.TriggerUserID != "" {
			delay := time.Duration(cfg.Policy.Poke.AfterReplyDelaySec * float64(time.Second))
			if delay <= 0 {
				delay = 500 * time.Millisecond
			}
			r.mgr.wg.Add(1)
			go func(target string, expEpoch int64) {
				defer r.mgr.wg.Done()
				select {
				case <-time.After(delay):
				case <-r.mgr.shutdownCtx.Done():
					return
				}
				if r.epoch.Load() != expEpoch {
					return
				}
				pctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 2*time.Second)
				defer cancel()
				_ = r.mgr.tr.SendPoke(pctx, r.ch, target)
			}(plan.TriggerUserID, plan.Epoch)
		}
	}

	_ = r.mgr.store.UpdateDelivery(ctx, delID, status, sent)
	if status == model.DeliverySent && r.consecRiskHits.Load() > 0 {
		if last := r.lastRiskAtNano.Load(); last > 0 && time.Since(time.Unix(0, last)) > 5*time.Minute {
			r.consecRiskHits.Store(0)
		}
	}

	hitPct := 0.0
	if stats.PromptTokens > 0 {
		hitPct = float64(stats.CachedTokens) * 100.0 / float64(stats.PromptTokens)
	}
	logArgs := []any{
		"channel", r.ch,
		"seg_id", seg.ID,
		"trigger", trig.kind,
		"advisory", plan.Advisory,
		"status", status,
		"model", stats.ModelUsed,
		"fallback", stats.FallbackUsed,
		"iters", stats.Iterations,
		"tools", strings.Join(stats.ToolNames, ","),
		"prompt_tok", stats.PromptTokens,
		"cached_tok", stats.CachedTokens,
		"cache_hit_pct", fmt.Sprintf("%.1f%%", hitPct),
		"comp_tok", stats.CompletionTokens,
		"latency_ms", stats.TotalLatencyMs,
		"bubbles", len(sent),
		"forward", len(plan.ForwardNodes) >= 2,
		"sticker", plan.StickerIntent != "",
	}
	if stats.FirstMissReason != "" {
		logArgs = append(logArgs, "miss_reason", stats.FirstMissReason)
	}
	if stats.ToolErrors > 0 {
		logArgs = append(logArgs, "tool_errs", stats.ToolErrors)
	}
	if deliveryErr != nil {
		logArgs = append(logArgs, "err", deliveryErr.Error())
	}
	r.mgr.log.Info("turn delivered", logArgs...)

	// Invariant (SPEC Section 3): ONLY delivered turns enter the FrozenFrame timeline
	// and commit any deferred whole-turn frame trim!
	if len(sent) > 0 || stickerDispatched || r.mgr.tr == nil {
		// If this turn succeeded via content-filter safe fallback (bypassing poisoned segment history),
		// rotate the poisoned segment cleanly so subsequent turns start from a fresh segment.
		if contentFilterRecovered {
			if r.mgr.store != nil {
				_ = r.mgr.store.CloseSegment(ctx, seg.ID, "")
				_ = r.mgr.store.SetChannelActiveSegment(ctx, r.ch, 0)
			}
			r.mgr.log.Warn("rotated poisoned segment after content-filter recovery", "channel", r.ch, "segment", seg.ID)
			return true
		}
		// If partial delivery occurred, trim assistant frame text to what was actually sent.
		if status != model.DeliverySent && len(newFrames) > 0 && newFrames[len(newFrames)-1].Role == "assistant" {
			var parts []string
			for _, s := range sent {
				if s.Text != "" {
					parts = append(parts, s.Text)
				}
			}
			newFrames[len(newFrames)-1].Text = strings.Join(parts, "\n")
		}
		_ = r.mgr.frames.AppendFrozenFramesWithTrim(ctx, seg, trimUpToIdx, newFrames...)
		return true
	}
	return false
}

func (r *Room) isStale(trig triggerState, cfg *config.Config) bool {
	if !trig.proactive {
		return false
	}
	nowLocal := time.Now().In(cfg.Location())
	hour := nowLocal.Hour()
	drop, err := r.mgr.policy.EvalDropStale(r.ch, policy.PolicyEnv{
		IsGroup:   r.ch.IsGroup(),
		IsNight:   hour < 7 || hour >= 23,
		Hour:      hour,
		Proactive: true,
		NewMsgs:   int(r.msgCount.Load() - trig.enqMsgCnt),
		WaitSec:   time.Since(trig.enqueuedAt).Seconds(),
	})
	return err == nil && drop
}

func (r *Room) runProactiveGate(ctx context.Context, trig triggerState, cfg *config.Config) string {
	recent, _ := r.mgr.store.RecentMessages(ctx, r.ch, 20)
	budget := cfg.Policy.GateTokenBudget
	if budget <= 0 {
		budget = 4096
	}
	botName := r.botDisplayName(cfg)
	var lines []string
	usedTok := 0
	for i := len(recent) - 1; i >= 0; i-- {
		m := recent[i]
		sender := m.SenderName
		txt := m.PlainText()
		if m.FromBot {
			sender = "你(" + botName + ")"
		} else if r.mgr.policy != nil && r.mgr.policy.IsIgnoredBot(m.SenderID) {
			sender = "[其他Bot] " + m.SenderName
			txt = clipSingleLineRunes(txt, 80)
		}
		line := fmt.Sprintf("%s: %s", sender, txt)
		tok := frame.EstimateTextTokens(line)
		if usedTok+tok > budget && len(lines) > 0 {
			break
		}
		lines = append(lines, line)
		usedTok += tok
	}
	for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
		lines[i], lines[j] = lines[j], lines[i]
	}
	if len(lines) == 0 {
		lines = append(lines, fmt.Sprintf("%s: %s", trig.msg.SenderName, trig.msg.PlainText()))
	}
	var gatePrompt string
	if trig.kind == "link" {
		if trig.reactAllowed {
			gatePrompt = fmt.Sprintf(`你是群友“%s”，正在看群聊。群友刚发了一条链接，系统已经把纯文本解析发到群里了。现在判断你本人要不要顺手再接一句（默认保持潜水 ignore）：
- "ignore"：默认首选！解析文本本身已经够清楚了，没必要额外多嘴，保持潜水。
- "reply"：仅当这个内容真的很有梗/反转/引起你强烈吐槽欲时，按你的性格顺口接一句短评（不要为了回复而回复）。
- "react"：极少数真正戳中笑点或吃瓜点、但不必打字时，贴一个贴合语境的 QQ 表情表态（避免机械重复 182）。

若选 "react"，emoji_id 必须从以下数字 ID 中选一个：
76(赞), 66(爱心), 182(笑哭), 179(doge/狗头), 271(吃瓜), 357(裂开，仅明显翻车/惨案时用), 181(戳一戳), 319(比心)

只输出严格 JSON：{"action":"reply"|"react"|"ignore","emoji_id":"数字ID或空字符串"}`, botName)
		} else {
			gatePrompt = fmt.Sprintf(`你是群友“%s”，正在看群聊。群友刚发了一条链接，系统已贴过接收表情并把纯文本解析发到群里了。现在判断你本人要不要顺手再接一句文字（默认保持潜水 ignore）：
- "ignore"：默认首选！解析文本本身已经够清楚了，没必要额外多嘴，保持潜水。
- "reply"：仅当这个内容真的很有梗/反转/引起你强烈吐槽欲时，按你的性格顺口接一句短评（不要为了回复而回复）。

只输出严格 JSON：{"action":"reply"|"ignore","emoji_id":""}`, botName)
		}
	} else if trig.reactAllowed {
		recentHint := ""
		if len(trig.recentReactEmojis) > 0 {
			recentHint = "\n近期本群刚贴过的表情ID（绝不要重复使用最近用过的ID，尤其禁止连续刷 182）：" + strings.Join(trig.recentReactEmojis, ", ")
		}
		gatePrompt = fmt.Sprintf(`你是群友“%s”，正在潜水看群聊。判断对最新一条消息应该怎么反应，核心原则是“默认潜水、宁缺毋滥、别频繁贴表情骚扰群友”：
- "ignore"：默认首选！普通灌水、常规闲聊、日常吐槽、技术排错、行情播报、别人正在互聊或你刚发过言，保持潜水。
- "reply"：当真的有极佳接梗/吐槽/反击点，或大家聊得很热且你顺口接一句 2~10 字短评会很有意思时选择（不要打断别人明显在 @ 别人的对话）。
- "react"：仅在极少数真正爆笑、超级吃瓜反转或晒出惊艳好东西、不必打字但贴一个极贴切的 QQ 表情恰到好处时才选！普通发言绝不要乱贴，更不要对普通技术/生活碎碎念乱贴 357(裂开)。

若选 "react"，emoji_id 必须从以下数字 ID 中选一个：
271(吃瓜), 179(doge/狗头), 76(赞), 66(爱心), 319(比心), 357(裂开，仅明显翻车/惨案时偶尔用), 182(笑哭，仅真正爆笑时偶尔用)%s

只输出严格 JSON：{"action":"reply"|"react"|"ignore","emoji_id":"数字ID或空字符串"}`, botName, recentHint)
	} else {
		gatePrompt = fmt.Sprintf(`你是群友“%s”，正在潜水看群聊（本群近期已贴过表情，本轮不再贴表情）。判断要不要插一句嘴，核心原则是“默认潜水、有好梗才冒泡、懂闭嘴”：
- "ignore"：默认首选！普通灌水、行情播报、别人正在私聊或没特别好的梗，保持潜水。
- "reply"：当真的有极佳接梗/吐槽/反击点，或大家聊得很热且你顺口接一句 2~10 字短评很自然时选择。

只输出严格 JSON：{"action":"reply"|"ignore","emoji_id":""}`, botName)
	}

	resp, err := r.mgr.hub.Chat(ctx, "fast", infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: gatePrompt},
			{Role: "user", Content: strings.Join(lines, "\n")},
		},
		MaxTokens:          128,
		ResponseFormat:     map[string]any{"type": "json_object"},
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err != nil {
		return "ignore"
	}
	var res struct {
		Action  string `json:"action"`
		EmojiID string `json:"emoji_id"`
	}
	raw := extractJSONBlock(resp.Content)
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return "ignore"
	}
	switch strings.ToLower(strings.TrimSpace(res.Action)) {
	case "reply":
		return "reply"
	case "react":
		eid := normalizeQQEmojiID(res.EmojiID)
		if eid == "" {
			return "ignore"
		}
		return "react:" + eid
	default:
		return "ignore"
	}
}

func normalizeQQEmojiID(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	allDigits := true
	for _, r := range s {
		if r < '0' || r > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		return s
	}
	aliases := map[string]string{
		"赞": "76", "👍": "76", "like": "76",
		"爱心": "66", "❤": "66", "❤️": "66", "heart": "66",
		"笑哭": "182", "😂": "182", "🤣": "182",
		"狗头": "179", "doge": "179", "🐶": "179",
		"吃瓜": "271", "🍉": "271",
		"裂开": "357", "无语": "357", "💔": "357",
		"续火": "424", "🔥": "424",
		"戳一戳": "181",
		"比心": "319",
	}
	if id, ok := aliases[strings.ToLower(s)]; ok {
		return id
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
	name, err := r.mgr.store.GetMemberName(ctx, r.ch, memberID)
	if err == nil && name != "" {
		// Cache resolved display name without suppressing future UpsertMember refreshes (zero updatedAt).
		r.memberCache[memberID] = memberCacheItem{displayName: name}
		return name
	}
	return ""
}

func (r *Room) enrichInboundEvent(ctx context.Context, msg *model.Message) {
	if r.mgr.store == nil || msg == nil {
		return
	}
	needSender := msg.SenderName == "" || msg.SenderName == msg.SenderID
	if needSender {
		if name := r.lookupMemberName(ctx, msg.SenderID); name != "" {
			msg.SenderName = name
		}
	}
	for i := range msg.Parts {
		p := &msg.Parts[i]
		switch p.Kind {
		case model.PartPoke:
			if msg.PokedBot {
				p.Text = "[戳了你]"
			} else if tName := r.lookupMemberName(ctx, p.TargetID); tName != "" && tName != p.TargetID {
				p.Text = fmt.Sprintf("[戳了 %s]", tName)
			} else if p.TargetID != "" {
				p.Text = fmt.Sprintf("[戳了 %s]", p.TargetID)
			} else {
				p.Text = "[戳了别人]"
			}
		case model.PartMention:
			if tName := r.lookupMemberName(ctx, p.TargetID); tName != "" && tName != p.TargetID {
				p.Text = fmt.Sprintf("@%s(%s)", tName, p.TargetID)
			}
		case model.PartNotice:
			if p.RefMsgID != "" {
				if recalled, err := r.mgr.store.GetMessageByPlatformID(ctx, r.ch, p.RefMsgID); err == nil && recalled != nil {
					if txt := strings.TrimSpace(recalled.PlainText()); txt != "" {
						runes := []rune(txt)
						if len(runes) > 40 {
							txt = string(runes[:40]) + "..."
						}
						p.Text = fmt.Sprintf("[撤回了刚才的消息: %q]", txt)
					}
				}
			}
		}
	}
}

func extractJSONBlock(s string) string {
	s = strings.TrimSpace(s)
	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start >= 0 && end > start {
		return s[start : end+1]
	}
	return s
}

func (m *Manager) generateSegmentSummary(ctx context.Context, seg *store.SegmentRecord) string {
	if seg == nil || m.hub == nil || m.store == nil {
		return ""
	}
	frames, err := m.store.ListFrames(ctx, seg.ID)
	if err != nil || len(frames) == 0 {
		return ""
	}
	var lines []string
	for _, f := range frames {
		var p frame.StoredFramePayload
		if json.Unmarshal([]byte(f.PayloadJSON), &p) == nil && p.Text != "" {
			cleaned := stripRuntimeHintLines(p.Text)
			if cleaned != "" {
				lines = append(lines, f.Role+": "+cleaned)
			}
		}
	}
	if len(lines) == 0 {
		return ""
	}
	resp, err := m.hub.Chat(ctx, "fast", infer.ChatRequest{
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
	// Guard against models echoing raw transcript prefixes or control tokens back as summary.
	lower := strings.ToLower(summary)
	if summary == "" ||
		strings.Contains(lower, "[[skip]]") ||
		strings.Contains(lower, "[[sticker:") ||
		strings.HasPrefix(summary, "user: [") ||
		(strings.HasPrefix(summary, "[") && strings.Contains(summary, "]: ")) {
		return ""
	}
	return summary
}

func stripRuntimeHintLines(s string) string {
	if !strings.Contains(s, "[提示:") && !strings.Contains(s, "[系统注记:") && !strings.Contains(s, "[其他Bot]") {
		return strings.TrimSpace(s)
	}
	parts := strings.Split(s, "\n")
	kept := make([]string, 0, len(parts))
	for _, line := range parts {
		tr := strings.TrimSpace(line)
		if strings.HasPrefix(tr, "[提示:") || strings.HasPrefix(tr, "[系统注记:") || strings.Contains(tr, "] [其他Bot] ") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.TrimSpace(strings.Join(kept, "\n"))
}

func (r *Room) countRecentSoloTurns(userID string, now time.Time) int {
	if userID == "" || userID == "system" {
		return 0
	}
	const window = 3 * time.Minute
	cutoff := now.Add(-window)
	kept := r.recentBotTurns[:0]
	for _, st := range r.recentBotTurns {
		if !st.at.Before(cutoff) {
			kept = append(kept, st)
		}
	}
	r.recentBotTurns = kept
	// Count trailing consecutive non-advisory replies to the same user within the rolling 3m window.
	streak := 0
	for i := len(r.recentBotTurns) - 1; i >= 0; i-- {
		st := r.recentBotTurns[i]
		if st.advisory || st.userID != userID {
			break
		}
		streak++
	}
	return streak
}

func (r *Room) recordRecentBotTurn(userID string, advisory bool, now time.Time) {
	if userID == "" || userID == "system" {
		return
	}
	cutoff := now.Add(-3 * time.Minute)
	kept := r.recentBotTurns[:0]
	for _, st := range r.recentBotTurns {
		if !st.at.Before(cutoff) {
			kept = append(kept, st)
		}
	}
	kept = append(kept, botTurnStamp{userID: userID, at: now, advisory: advisory})
	if len(kept) > 16 {
		kept = kept[len(kept)-16:]
	}
	r.recentBotTurns = kept
}

func shouldSkipDuplicateReaction(emoji string, recent []string) bool {
	if emoji == "" || len(recent) == 0 {
		return false
	}
	if recent[len(recent)-1] == emoji {
		return true
	}
	// Extra guard against 182 (laugh-cry) spam: disallow repeating 182 anywhere in the last 3 reactions.
	if emoji == "182" {
		for _, prev := range recent {
			if prev == "182" {
				return true
			}
		}
	}
	return false
}

func qqEmojiDisplayName(id string) string {
	switch strings.TrimSpace(id) {
	case "76":
		return "赞"
	case "66":
		return "爱心"
	case "182":
		return "笑哭"
	case "179":
		return "doge"
	case "271":
		return "吃瓜"
	case "357":
		return "裂开"
	case "424":
		return "续火"
	case "181":
		return "戳一戳"
	case "269":
		return "思考"
	case "319":
		return "比心"
	default:
		return "表情#" + strings.TrimSpace(id)
	}
}

func (m *Manager) summarizeClosedSegment(seg *store.SegmentRecord) {
	// Backfill segment summary if inline summarization timed out or was skipped.
	if strings.TrimSpace(seg.SummaryText) == "" {
		sumCtx, sumCancel := context.WithTimeout(m.shutdownCtx, 45*time.Second)
		if summary := m.generateSegmentSummary(sumCtx, seg); summary != "" {
			_ = m.store.CloseSegment(sumCtx, seg.ID, summary)
		}
		sumCancel()
	}

	// Online L1 Episode & L2 Profile/Lore distillation on segment close (SPEC §6.2 & §8).
	// Prefer local "distill" role (longer timeout, zero cloud cost) when configured and healthy;
	// transparently fall back to "fast" when local distill is circuit-open or returns a transient error.
	if m.memory != nil && m.shutdownCtx.Err() == nil {
		role := "fast"
		distillTimeout := 60 * time.Second
		if cfg := m.cfgMgr.Get(); cfg != nil && cfg.Models.Distill.IsEnabled() {
			if m.hub != nil && m.hub.IsCircuitOpen("distill") {
				role = "fast"
			} else {
				role = "distill"
				if cfg.Models.Distill.TimeoutSec > 0 {
					distillTimeout = time.Duration(cfg.Models.Distill.TimeoutSec) * time.Second
				} else {
					distillTimeout = 180 * time.Second
				}
			}
		}
		endTS := seg.LastActiveAt
		if endTS.Before(seg.CreatedAt) {
			endTS = time.Now()
		}
		fetchCtx, fetchCancel := context.WithTimeout(m.shutdownCtx, 15*time.Second)
		segMsgs, merr := m.store.MessagesInRange(fetchCtx, seg.ChannelID, seg.CreatedAt.Add(-time.Minute), endTS.Add(time.Minute), 200)
		fetchCancel()
		if merr == nil && len(segMsgs) >= 3 {
			dCtx, dCancel := context.WithTimeout(m.shutdownCtx, distillTimeout)
			_, derr := m.memory.DistillWindow(dCtx, seg.ChannelID, segMsgs, role)
			dCancel()
			if derr != nil && role == "distill" && m.shutdownCtx.Err() == nil {
				fbCtx, fbCancel := context.WithTimeout(m.shutdownCtx, 60*time.Second)
				_, fbErr := m.memory.DistillWindow(fbCtx, seg.ChannelID, segMsgs, "fast")
				fbCancel()
				if fbErr == nil {
					m.log.Info("online segment distill fell back to fast", "channel", seg.ChannelID, "segment", seg.ID, "distill_err", derr)
					return
				}
				derr = fmt.Errorf("distill: %w; fast fallback: %v", derr, fbErr)
			}
			if derr != nil {
				m.log.Warn("online segment distill failed", "channel", seg.ChannelID, "segment", seg.ID, "role", role, "err", derr)
			}
		}
	}
}

// --- Natural Output Formatting Helpers (exported for unit testing) ---

// FormatBubbles splits prose newlines into <= maxBubbles short bubbles while keeping fenced code
// blocks and Markdown tables intact, and optionally strips isolated trailing periods.
func FormatBubbles(text string, pol config.PolicyConfig) []string {
	return FormatBubblesWithMode(text, pol, false)
}

// FormatBubblesWithMode formats reply bubbles with awareness of casual vs advisory mode:
// casual chat optionally softens bookish AI punctuation ("——", "；") and strips trailing "。" up to 60 runes.
func FormatBubblesWithMode(text string, pol config.PolicyConfig, advisory bool) []string {
	text = SanitizeReplyMarkdown(text)
	if text == "" {
		return nil
	}
	isCodeOrTable := strings.Contains(text, "```") || containsMarkdownTable(text)
	isStructured := IsStructuredReply(text)
	casualProse := !advisory && !isCodeOrTable && !isStructured

	periodLimit := 25
	if casualProse {
		periodLimit = 60
	}
	stripPeriod := func(s string) string {
		if !pol.StripTrailingPeriod {
			return s
		}
		r := []rune(s)
		if len(r) > 1 && len(r) <= periodLimit && r[len(r)-1] == '。' && r[len(r)-2] != '。' {
			return string(r[:len(r)-1])
		}
		return s
	}
	softenCasual := func(s string) string {
		if !pol.SoftenCasualPunctuation || !casualProse {
			return s
		}
		return softenCasualPunctuationLine(s)
	}

	if !pol.SplitNewlineBubbles || isCodeOrTable {
		return []string{stripPeriod(softenCasual(text))}
	}
	// Preserve structured guides / multi-point advice as cohesive blocks instead of shattering
	// lines 1..2 into tiny bubbles while dumping lines 3..N together.
	if isStructured {
		paras := strings.Split(text, "\n\n")
		var cleanParas []string
		for _, p := range paras {
			if t := strings.TrimSpace(p); t != "" {
				cleanParas = append(cleanParas, t)
			}
		}
		if len(cleanParas) == 2 && len([]rune(cleanParas[0])) >= 20 && len([]rune(cleanParas[1])) >= 12 {
			return []string{stripPeriod(cleanParas[0]), stripPeriod(cleanParas[1])}
		}
		return []string{stripPeriod(text)}
	}
	rawLines := strings.Split(text, "\n")
	var bubbles []string
	for _, line := range rawLines {
		t := strings.TrimSpace(line)
		if t == "" {
			continue
		}
		bubbles = append(bubbles, t)
	}
	maxB := pol.MaxReplyBubbles
	if maxB <= 0 {
		maxB = 4
	}
	if len(bubbles) > maxB {
		tailSlice := bubbles[maxB-1:]
		allShort := true
		for _, s := range tailSlice {
			if len([]rune(s)) > 14 {
				allShort = false
				break
			}
		}
		sep := "\n"
		if allShort {
			sep = " "
		}
		tail := strings.Join(tailSlice, sep)
		bubbles = append(bubbles[:maxB-1], tail)
	}
	for i := range bubbles {
		bubbles[i] = stripPeriod(softenCasual(bubbles[i]))
	}
	return bubbles
}

// softenCasualPunctuationLine replaces formal bookish punctuation ("——", "；") with natural chat
// pauses on casual non-code, non-URL chat lines.
func softenCasualPunctuationLine(s string) string {
	if !strings.Contains(s, "——") && !strings.Contains(s, "；") {
		return s
	}
	// Preserve lines containing URLs so query strings or copied titles remain intact.
	if strings.Contains(s, "http://") || strings.Contains(s, "https://") {
		return s
	}
	out := strings.ReplaceAll(s, "——", " ")
	out = strings.ReplaceAll(out, "；", "，")
	for strings.Contains(out, "  ") {
		out = strings.ReplaceAll(out, "  ", " ")
	}
	return strings.TrimSpace(out)
}

// SmartReplyDecoration implements SPEC 5.3 smart_reply_decoration:
// omit quote/@ when directly below target, quote-only when displaced, never attach fake quote on poke.
func SmartReplyDecoration(trig triggerState, msgsSinceTrigger int, pol config.PolicyConfig) (replyToMsgID, mentionUserID string) {
	if !pol.SmartReplyDecoration {
		return trig.msg.PlatformMsgID, ""
	}
	if trig.kind == "poke" || trig.kind == "poke_bystander" || trig.kind == "cron" || trig.kind == "dm" {
		return "", ""
	}
	if msgsSinceTrigger <= 0 {
		return "", "" // Directly below target: clean reply without redundant quote
	}
	return trig.msg.PlatformMsgID, ""
}

func bubbleDelay(bubble string, maxSec float64) time.Duration {
	if maxSec <= 0 {
		maxSec = 1.4
	}
	base := 0.35 + float64(len([]rune(bubble)))*0.035
	jitter := 0.7 + rand.Float64()*0.6 // +-30% human typing rhythm jitter
	sec := base * jitter
	if sec < 0.25 {
		sec = 0.25
	}
	if sec > maxSec {
		sec = maxSec
	}
	return time.Duration(sec * float64(time.Second))
}

func containsMarkdownTable(s string) bool {
	return strings.Contains(s, "|---") || strings.Contains(s, "| ---") || strings.Contains(s, "|:---")
}

func uniqueSenders(msgs []model.Message) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, m := range msgs {
		if m.FromBot || m.SenderID == "" || m.SenderID == "system" || m.SenderRole == "ignored_bot" {
			continue
		}
		if _, ok := seen[m.SenderID]; !ok {
			seen[m.SenderID] = struct{}{}
			out = append(out, m.SenderID)
		}
	}
	return out
}

func (r *Room) cacheStickerBlob(st model.Sticker, raw []byte, fallbackMime string) (sha, mime string) {
	sha, mime = st.SHA256, fallbackMime
	if r.mgr.store != nil && r.mgr.store.Blobs() != nil && len(raw) > 0 {
		if blob, err := r.mgr.store.Blobs().PutImage(raw); err == nil && blob.SHA256 != "" {
			return blob.SHA256, blob.MimeType
		}
	}
	return sha, mime
}

func formatStickerL0Text(st model.Sticker, intent string) string {
	desc := strings.TrimSpace(st.IntentText)
	if desc == "" {
		desc = strings.TrimSpace(intent)
	}
	if desc == "" {
		desc = strings.TrimSpace(st.ContentText)
	}
	if desc != "" {
		desc = clipSingleLineRunes(desc, 24)
		return fmt.Sprintf("[表情包: %s | sticker:%s]", desc, st.StickerID)
	}
	return "[sticker:" + st.StickerID + "]"
}

func summarizeNonTextParts(parts []model.Part) string {
	var items []string
	for _, p := range parts {
		switch p.Kind {
		case model.PartImage:
			if t := strings.TrimSpace(p.Text); t != "" {
				items = append(items, t)
			} else if p.MediaID != "" {
				items = append(items, fmt.Sprintf("[图片 media_id=%s]", p.MediaID))
			} else {
				items = append(items, "[图片]")
			}
		case model.PartForward:
			items = append(items, "[合并转发]")
		case model.PartAudio:
			items = append(items, "[语音]")
		case model.PartVideo:
			items = append(items, "[视频]")
		case model.PartFile:
			if p.Title != "" {
				items = append(items, "[文件: "+p.Title+"]")
			} else {
				items = append(items, "[文件]")
			}
		}
		if len(items) >= 2 {
			break
		}
	}
	return strings.Join(items, " ")
}

func clipSingleLineRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	fields := strings.Fields(s)
	collapsed := strings.Join(fields, " ")
	r := []rune(collapsed)
	if maxRunes > 0 && len(r) > maxRunes {
		return string(r[:maxRunes]) + "..."
	}
	return collapsed
}

var dismissalExactPhrases = map[string]struct{}{
	"退下": {}, "退下吧": {}, "你也退下": {}, "你也退下吧": {}, "你退下": {}, "你退下吧": {},
	"闭嘴": {}, "闭嘴吧": {}, "你闭嘴": {}, "别说了": {}, "别插嘴": {}, "别插话": {}, "别接话": {},
	"不用你管": {}, "没问你": {}, "没叫你": {}, "没让你说": {}, "一边去": {}, "一边玩去": {},
	"先闭嘴": {}, "你先别说话": {}, "别说话": {}, "滚": {}, "滚蛋": {}, "爬": {}, "算了别说了": {},
}

func isDismissalPhrase(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || len([]rune(trimmed)) > 16 {
		return false
	}
	clean := strings.TrimRight(trimmed, "。！!？?~～，, ")
	if _, ok := dismissalExactPhrases[clean]; ok {
		return true
	}
	rLen := len([]rune(clean))
	for _, pref := range []string{"你也退下", "你退下", "先退下", "别插嘴", "别插话", "没问你", "没叫你"} {
		if strings.HasPrefix(clean, pref) && rLen <= 10 {
			return true
		}
	}
	// Catch prefixed dismissals like "猪鼻闭嘴", "肥鱼闭嘴吧", "快滚" while keeping length bounded.
	if rLen <= 10 {
		for _, suf := range []string{"闭嘴", "闭嘴吧", "别插嘴", "别插话", "退下吧"} {
			if strings.HasSuffix(clean, suf) {
				return true
			}
		}
	}
	return false
}

// isBotComplaintPhrase detects user annoyance or moderation complaints directed at the bot
// (e.g. "这个大肥鱼好烦啊", "能不能禁言了", "都屏蔽了", "随机乱入", "给他踢了") so the bot backs off
// silently instead of triggering on its nickname or continuing an unsolicited thread.
func isBotComplaintPhrase(s string, hitNickname bool, recentlyEngaged bool) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || len([]rune(trimmed)) > 36 {
		return false
	}
	low := strings.ToLower(trimmed)
	if hitNickname {
		for _, kw := range []string{
			"好烦", "太烦", "真烦", "烦死", "闭嘴", "屏蔽", "禁言", "踢了", "踢掉", "踢出去",
			"不想理", "拉黑", "吵死", "刷屏", "乱入", "拱火", "别理", "滚", "爬", "关掉", "关了",
			"不要贴", "别贴", "老是贴", "贴表情", "很睿智", "好睿智", "想飞吗", "真想飞", "飞机票",
		} {
			if strings.Contains(low, kw) {
				return true
			}
		}
	}
	if recentlyEngaged {
		for _, kw := range []string{
			"好烦啊", "太烦了", "能不能禁言", "给他踢了", "把它踢了", "给它踢了", "都屏蔽了", "已屏蔽",
			"屏蔽了", "随机乱入", "草泥马", "cnm", "别插嘴", "别插话", "吵死了",
			"不要贴", "别贴表情", "老是给他发", "发表情消息", "很睿智", "好睿智",
			"想飞吗", "真想飞", "飞机票", "送你飞", "猪鼻吧",
		} {
			if strings.Contains(low, kw) {
				return true
			}
		}
	}
	return false
}

func (r *Room) recordUserReaction(userID string, now time.Time) {
	if userID == "" {
		return
	}
	if r.lastReactByUser == nil {
		r.lastReactByUser = make(map[string]time.Time)
	}
	r.lastReactByUser[userID] = now
	if len(r.lastReactByUser) > 64 {
		cutoff := now.Add(-2 * time.Hour)
		for k, ts := range r.lastReactByUser {
			if ts.Before(cutoff) {
				delete(r.lastReactByUser, k)
			}
		}
	}
}

func (r *Room) recordRecentBotPhrase(phrase string, now time.Time) {
	norm := strings.ToLower(strings.TrimSpace(phrase))
	if norm == "" {
		return
	}
	if r.recentBotPhrases == nil {
		r.recentBotPhrases = make(map[string]time.Time)
	}
	r.recentBotPhrases[norm] = now
	if len(r.recentBotPhrases) > 32 {
		cutoff := now.Add(-3 * time.Minute)
		for k, ts := range r.recentBotPhrases {
			if ts.Before(cutoff) {
				delete(r.recentBotPhrases, k)
			}
		}
	}
}

func (r *Room) isRecentBotPhrase(phrase string, now time.Time) bool {
	if len(r.recentBotPhrases) == 0 {
		return false
	}
	norm := strings.ToLower(strings.TrimSpace(phrase))
	ts, ok := r.recentBotPhrases[norm]
	if !ok {
		return false
	}
	if now.Sub(ts) > 2*time.Minute {
		delete(r.recentBotPhrases, norm)
		return false
	}
	return true
}

func (r *Room) maybeSupersedeInFlightTurn(senderID, newTrigKind string, now time.Time) {
	if !r.turnActive || r.turnCancel == nil || senderID == "" || r.turnTriggerSender != senderID {
		return
	}
	isNewExplicit := newTrigKind == "mention" || newTrigKind == "reply"
	if !isNewExplicit {
		return
	}
	supersedeImplicit := r.turnTriggerKind == "thread" || r.turnTriggerKind == "proactive"
	supersedeRapidExplicit := (r.turnTriggerKind == "mention" || r.turnTriggerKind == "reply") &&
		!r.turnEnqueuedAt.IsZero() && now.Sub(r.turnEnqueuedAt) <= 10*time.Second &&
		r.turnSuperseded < 1
	if !supersedeImplicit && !supersedeRapidExplicit {
		return
	}
	if r.turnPhase.CompareAndSwap(turnPhaseGenerating, turnPhaseCancelling) {
		if supersedeRapidExplicit {
			r.turnSuperseded++
		}
		r.turnCancel()
	}
}

func stripURLsForDedup(s string) string {
	fields := strings.Fields(strings.TrimSpace(s))
	if len(fields) == 0 {
		return ""
	}
	kept := make([]string, 0, len(fields))
	for _, f := range fields {
		low := strings.ToLower(f)
		if strings.HasPrefix(low, "http://") || strings.HasPrefix(low, "https://") {
			continue
		}
		kept = append(kept, f)
	}
	return strings.Join(kept, " ")
}

// cardCoversGenericSummary reports whether a QQ share card's existing title/summary already
// contains the generic webpage summary verbatim, avoiding redundant duplicate previews.
func cardCoversGenericSummary(cardText, resSummary string) bool {
	c := strings.Join(strings.Fields(strings.TrimSpace(cardText)), "")
	s := strings.Join(strings.Fields(strings.TrimSpace(resSummary)), "")
	cr, sr := []rune(c), []rune(s)
	if len(cr) < 24 || len(sr) < 16 {
		return false
	}
	probeLen := 24
	if len(sr) < probeLen {
		probeLen = len(sr)
	}
	probe := string(sr[:probeLen])
	return strings.Contains(c, probe) && len(sr) <= len(cr)+40
}

func isEmojiRune(r rune) bool {
	switch {
	case r >= 0x1F300 && r <= 0x1FAFF:
		return true
	case r >= 0x2600 && r <= 0x27BF:
		return true
	case r >= 0x1F000 && r <= 0x1F02F:
		return true
	default:
		return false
	}
}

// extractTrailingEmoji returns the final emoji grapheme at the end of s (ignoring trailing spaces),
// or "" if the reply does not end with an emoji.
func extractTrailingEmoji(s string) string {
	trimmed := strings.TrimRightFunc(s, unicode.IsSpace)
	if trimmed == "" {
		return ""
	}
	end := len(trimmed)
	cur := end
	// Strip trailing variation selector (FE0F) / skin tone modifier (1F3FB-1F3FF)
	r, sz := utf8.DecodeLastRuneInString(trimmed[:cur])
	for sz > 0 && (r == 0xFE0F || (r >= 0x1F3FB && r <= 0x1F3FF)) {
		cur -= sz
		r, sz = utf8.DecodeLastRuneInString(trimmed[:cur])
	}
	if sz == 0 || !isEmojiRune(r) {
		return ""
	}
	start := cur - sz
	return trimmed[start:end]
}

// stripRepeatedTailEmoji breaks autoregressive emoji suffix lock-in (e.g. 20+ consecutive replies
// ending with "😤"): if the previous 2+ committed replies in this segment all ended with the exact
// same emoji and this reply ends with it again, strip the repeated suffix when text remains.
func stripRepeatedTailEmoji(text string, recent []string) string {
	tail := extractTrailingEmoji(text)
	if tail == "" || len(recent) < 2 {
		return text
	}
	if recent[len(recent)-1] != tail || recent[len(recent)-2] != tail {
		return text
	}
	trimmed := strings.TrimRightFunc(text, unicode.IsSpace)
	stripped := strings.TrimRightFunc(strings.TrimSuffix(trimmed, tail), unicode.IsSpace)
	if stripped == "" {
		return text
	}
	return stripped
}

func (r *Room) mentionsIgnoredBot(msg *model.Message) bool {
	if msg == nil || r.mgr.policy == nil {
		return false
	}
	for _, p := range msg.Parts {
		if p.Kind == model.PartMention && p.TargetID != "" && r.mgr.policy.IsIgnoredBot(p.TargetID) {
			return true
		}
	}
	return false
}

func hasSubstantiveRecall(msg *model.Message) bool {
	if msg == nil {
		return false
	}
	for _, p := range msg.Parts {
		if p.Kind == model.PartNotice && strings.HasPrefix(p.Text, "[撤回了刚才的消息:") {
			// Ensure the recalled content itself is non-trivial (>= 4 runes beyond wrapper).
			return len([]rune(p.Text)) >= 16
		}
	}
	return false
}

func hasRichMediaPart(msg model.Message) bool {
	for _, p := range msg.Parts {
		switch p.Kind {
		case model.PartImage, model.PartAudio, model.PartCard, model.PartFile, model.PartForward, model.PartLink:
			return true
		}
	}
	return false
}

// dispatchLightPokeResponse handles repeated pokes playfully without invoking the primary LLM:
// sends either an async reaction sticker or a delayed reverse poke.
func (r *Room) dispatchLightPokeResponse(msg *model.Message, cfg *config.Config) {
	if r.mgr.tr == nil || msg == nil {
		return
	}
	expEpoch := r.epoch.Load()
	maxPerMin := cfg.Policy.MaxMsgsPerMin
	if r.mgr.stickers != nil && cfg.Sticker.Enabled && r.outboundRemaining(time.Now(), maxPerMin) >= 2 && rand.Float64() < 0.65 {
		intents := []string{"无语叹气 别戳了", "气鼓鼓 哈气", "摊手摆烂 懒得理你", "暗中观察 嫌弃"}
		intent := intents[rand.Intn(len(intents))]
		botName := r.botDisplayName(cfg)
		r.mgr.stickers.DispatchAsync(
			r.mgr.shutdownCtx,
			r.ch,
			expEpoch,
			intent,
			"[戳了你]",
			func() int64 { return r.epoch.Load() },
			func(sctx context.Context, st model.Sticker, imgBytes []byte) error {
				mime := sticker.MimeTypeFor(st)
				pid, err := r.mgr.tr.SendImage(sctx, r.ch, imgBytes, mime, transport.SendOptions{})
				if err != nil {
					if errors.Is(err, transport.ErrRiskMuted) {
						r.engageMuteWithErr(sctx, cfg, err)
					}
					return err
				}
				r.recordOutbound(time.Now())
				stkSHA, stkMime := r.cacheStickerBlob(st, imgBytes, mime)
				_ = r.mgr.store.AppendMessage(sctx, &model.Message{
					ChannelID:     r.ch,
					PlatformMsgID: pid,
					SenderID:      r.mgr.tr.SelfID(),
					SenderName:    botName,
					FromBot:       true,
					Parts: []model.Part{{
						Kind:     model.PartImage,
						SHA256:   stkSHA,
						MimeType: stkMime,
						Text:     formatStickerL0Text(st, intent),
					}},
					CreatedAt: time.Now(),
				})
				return nil
			},
		)
		return
	}
	if r.lastReversePoke.IsZero() || time.Since(r.lastReversePoke) >= 10*time.Second {
		r.lastReversePoke = time.Now()
		delay := time.Duration((0.8 + rand.Float64()*1.2) * float64(time.Second))
		r.mgr.wg.Add(1)
		go func(target string, d time.Duration, ep int64) {
			defer r.mgr.wg.Done()
			select {
			case <-time.After(d):
			case <-r.mgr.shutdownCtx.Done():
				return
			}
			if r.epoch.Load() != ep {
				return
			}
			pctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 2*time.Second)
			defer cancel()
			_ = r.mgr.tr.SendPoke(pctx, r.ch, target)
		}(msg.SenderID, delay, expEpoch)
	}
}
