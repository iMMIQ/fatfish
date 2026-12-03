package cron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	robfigcron "github.com/robfig/cron/v3"
	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/vec"
)

// Dispatcher delivers SystemTriggerEvent into a Room Actor mailbox.
// internal/cron NEVER calls internal/transport directly (SPEC Section 2 invariant).
type Dispatcher interface {
	DispatchSystem(ev model.SystemTriggerEvent)
}

// MemoryHooks lets the scheduler run lightweight hourly incremental distillation
// and refresh the live RAM episode vector index without introducing package cycles.
type MemoryHooks interface {
	DistillIncremental(ctx context.Context, ch model.ChannelID) (int, error)
	ReloadIndex(ctx context.Context) (int, error)
}

// episodeEmbedBackfiller is an optional extension implemented by memory.Service
// to heal episodes whose embedding call failed transiently during local GPU contention.
type episodeEmbedBackfiller interface {
	BackfillMissingEmbeddings(ctx context.Context, limit int) (int, error)
}

// detailedSegmentHooks is an optional extension implemented by room.Manager
// returning the specific channels whose idle segments were closed for clearer logs.
type detailedSegmentHooks interface {
	PrecloseIdleSegmentsDetailed(ctx context.Context, now time.Time) []model.ChannelID
}

// ChannelFilter restricts background memory maintenance to enabled channels.
type ChannelFilter interface {
	ChannelAllowed(ch model.ChannelID) bool
}

// ignoredBotChecker is an optional interface implemented by policy.Engine to exclude
// configured third-party bots from daily digest speaker rankings and transcript sampling.
type ignoredBotChecker interface {
	IsIgnoredBot(senderID string) bool
}

func (s *Scheduler) isIgnoredBot(senderID string) bool {
	if senderID == "" || s.chanFilter == nil {
		return false
	}
	if chk, ok := s.chanFilter.(ignoredBotChecker); ok {
		return chk.IsIgnoredBot(senderID)
	}
	return false
}

// TravelHooks lets the scheduler advance the global continuous world-travel state machine
// without introducing package cycles.
type TravelHooks interface {
	Tick(ctx context.Context, now time.Time) error
}

// SegmentHooks lets the scheduler proactively close & summarize idle segments in the background
// so the next user message after an idle gap pays 0ms summary wait.
type SegmentHooks interface {
	PrecloseIdleSegments(ctx context.Context, now time.Time) int
}

// Scheduler polls persistent SQLite schedules and posts SystemTriggerEvents into Rooms,
// and runs periodic maintenance (hourly incremental memory distill, daily digests, WAL/media quota cleanup).
type Scheduler struct {
	store          *store.Store
	hub            *infer.Hub
	dispatcher     Dispatcher
	memHooks       MemoryHooks
	travelHooks    TravelHooks
	segHooks       SegmentHooks
	chanFilter     ChannelFilter
	loc            *time.Location
	maxPerChannel  int
	minIntervalMin int
	embedDim       int
	log            *slog.Logger

	mu               sync.RWMutex
	roomMediaMiB     int
	totalMediaMiB    int
	priceFetcher     PriceFetcher
	lastDigestDayKey string
	nextSchedWake    time.Time
	nextSchedChecked time.Time

	distillBusy atomic.Bool
	digestBusy  atomic.Bool
	maintBusy   atomic.Bool
	alertBusy   atomic.Bool
	travelBusy  atomic.Bool
	segBusy     atomic.Bool
}

// SetMemoryHooks attaches optional in-process incremental memory distillation and channel filtering.
func (s *Scheduler) SetMemoryHooks(hooks MemoryHooks, filter ChannelFilter) {
	s.memHooks = hooks
	s.chanFilter = filter
}

// SetTravelHooks attaches the optional continuous world-travel background ticker.
func (s *Scheduler) SetTravelHooks(hooks TravelHooks) {
	s.mu.Lock()
	s.travelHooks = hooks
	s.mu.Unlock()
}

// SetSegmentHooks attaches optional background idle-segment pre-closing & summarization.
func (s *Scheduler) SetSegmentHooks(hooks SegmentHooks) {
	s.mu.Lock()
	s.segHooks = hooks
	s.mu.Unlock()
}

func (s *Scheduler) getSegmentHooks() SegmentHooks {
	s.mu.RLock()
	h := s.segHooks
	s.mu.RUnlock()
	return h
}

func (s *Scheduler) getTravelHooks() TravelHooks {
	s.mu.RLock()
	h := s.travelHooks
	s.mu.RUnlock()
	return h
}

func NewScheduler(st *store.Store, hub *infer.Hub, disp Dispatcher, loc *time.Location, maxPerChannel, minIntervalMin, embedDim int, logger *slog.Logger) *Scheduler {
	if loc == nil {
		loc = time.UTC
	}
	if maxPerChannel <= 0 {
		maxPerChannel = 10
	}
	if minIntervalMin <= 0 {
		minIntervalMin = 5
	}
	if embedDim <= 0 {
		embedDim = 2048
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		store:          st,
		hub:            hub,
		dispatcher:     disp,
		loc:            loc,
		maxPerChannel:  maxPerChannel,
		minIntervalMin: minIntervalMin,
		embedDim:       embedDim,
		roomMediaMiB:   256,
		totalMediaMiB:  1024,
		log:            logger,
	}
}

// SetMediaQuotas configures soft per-channel and hard global BlobStore LRU quotas (in MiB).
func (s *Scheduler) SetMediaQuotas(roomMiB, totalMiB int) {
	s.mu.Lock()
	if roomMiB > 0 {
		s.roomMediaMiB = roomMiB
	}
	if totalMiB > 0 {
		s.totalMediaMiB = totalMiB
	}
	s.mu.Unlock()
}

// UpdateConfig hot-reloads scheduler timezone and schedule quota/interval settings.
func (s *Scheduler) UpdateConfig(loc *time.Location, maxPerChannel, minIntervalMin int) {
	s.mu.Lock()
	if loc != nil {
		s.loc = loc
	}
	if maxPerChannel > 0 {
		s.maxPerChannel = maxPerChannel
	}
	if minIntervalMin > 0 {
		s.minIntervalMin = minIntervalMin
	}
	s.mu.Unlock()
}

func (s *Scheduler) location() *time.Location {
	s.mu.RLock()
	loc := s.loc
	s.mu.RUnlock()
	if loc == nil {
		return time.UTC
	}
	return loc
}

var cronParser = robfigcron.NewParser(robfigcron.Minute | robfigcron.Hour | robfigcron.Dom | robfigcron.Month | robfigcron.Dow)

// ValidateCron validates a standard 5-field cron expression and enforces the minimum interval policy (>=5m)
// across multiple upcoming occurrences (closing uneven-schedule bypasses such as "0,1 12 * * *").
func (s *Scheduler) ValidateCron(expr string) (robfigcron.Schedule, error) {
	sched, err := cronParser.Parse(strings.TrimSpace(expr))
	if err != nil {
		return nil, fmt.Errorf("cron: invalid 5-field expression %q: %w", expr, err)
	}
	s.mu.RLock()
	minGap := time.Duration(s.minIntervalMin) * time.Minute
	loc := s.loc
	s.mu.RUnlock()
	if loc == nil {
		loc = time.UTC
	}
	now := time.Now().In(loc)
	prev := sched.Next(now)
	horizon := now.Add(48 * time.Hour)
	for i := 0; i < 64; i++ {
		next := sched.Next(prev)
		if next.IsZero() {
			break
		}
		if gap := next.Sub(prev); gap < minGap {
			return nil, fmt.Errorf("cron: interval %v is shorter than minimum allowed %v", gap, minGap)
		}
		if next.After(horizon) {
			break
		}
		prev = next
	}
	return sched, nil
}

// CreateSchedule creates a validated one-shot or recurring schedule for a channel.
func (s *Scheduler) CreateSchedule(ctx context.Context, ch model.ChannelID, creatorID, kind, cronExpr, runAtRFC3339, prompt string) (*model.Schedule, error) {
	return s.CreateScheduleWithMarket(ctx, ch, creatorID, kind, cronExpr, runAtRFC3339, prompt, "")
}

// CreateScheduleWithMarket creates a validated schedule with optional market_days_only filter ("cn"|"hk"|"us").
func (s *Scheduler) CreateScheduleWithMarket(ctx context.Context, ch model.ChannelID, creatorID, kind, cronExpr, runAtRFC3339, prompt, marketDaysOnly string) (*model.Schedule, error) {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return nil, errors.New("cron: prompt is required")
	}
	mkt := strings.ToLower(strings.TrimSpace(marketDaysOnly))
	if mkt == "none" {
		mkt = ""
	}
	switch mkt {
	case "", "cn", "hk", "us":
	default:
		return nil, fmt.Errorf("cron: invalid market_days_only %q (use cn|hk|us)", marketDaysOnly)
	}
	var nextRun time.Time
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "once":
		if strings.TrimSpace(runAtRFC3339) == "" {
			return nil, errors.New("cron: run_at is required for once schedule")
		}
		t, err := parseFlexibleTime(runAtRFC3339, s.loc)
		if err != nil {
			return nil, fmt.Errorf("cron: invalid run_at %q: %w", runAtRFC3339, err)
		}
		if t.Before(time.Now().Add(-10 * time.Second)) {
			return nil, errors.New("cron: run_at must be in the future")
		}
		nextRun = t
		kind = "once"
		cronExpr = ""
	case "cron":
		sched, err := s.ValidateCron(cronExpr)
		if err != nil {
			return nil, err
		}
		nextRun = sched.Next(time.Now().In(s.loc))
		kind = "cron"
	default:
		return nil, fmt.Errorf("cron: invalid kind %q (use once|cron)", kind)
	}

	sc := &model.Schedule{
		ChannelID:      ch,
		CreatorID:      creatorID,
		Kind:           kind,
		CronExpr:       strings.TrimSpace(cronExpr),
		MarketDaysOnly: mkt,
		NextRunAt:      nextRun,
		Prompt:         prompt,
		Enabled:        true,
	}
	if err := s.store.CreateSchedule(ctx, sc, s.maxPerChannel); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.nextSchedChecked = time.Time{} // Force re-check on next tick
	s.mu.Unlock()
	return sc, nil
}

// Start runs the background scheduler loop (user schedules, hourly incremental distill,
// daily digest, WAL & media quota maintenance) until ctx is cancelled, waiting for any active
// background jobs to finish before returning.
func (s *Scheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	alertTicker := time.NewTicker(60 * time.Second)
	travelTicker := time.NewTicker(5 * time.Minute)
	travelBoot := time.NewTimer(15 * time.Second)
	distillTicker := time.NewTicker(1 * time.Hour)
	maintTicker := time.NewTicker(6 * time.Hour)
	defer ticker.Stop()
	defer alertTicker.Stop()
	defer travelTicker.Stop()
	defer travelBoot.Stop()
	defer distillTicker.Stop()
	defer maintTicker.Stop()

	var wg sync.WaitGroup
	defer wg.Wait()

	runTravel := func(ts time.Time) {
		th := s.getTravelHooks()
		if th == nil {
			return
		}
		if s.travelBusy.CompareAndSwap(false, true) {
			wg.Add(1)
			go func(t time.Time) {
				defer wg.Done()
				defer s.travelBusy.Store(false)
				if err := th.Tick(ctx, t); err != nil && ctx.Err() == nil {
					s.log.Warn("travel tick failed", "err", err)
				}
			}(ts)
		}
	}

	runSegPreclose := func(ts time.Time) {
		sh := s.getSegmentHooks()
		if sh == nil {
			return
		}
		if s.segBusy.CompareAndSwap(false, true) {
			wg.Add(1)
			go func(t time.Time) {
				defer wg.Done()
				defer s.segBusy.Store(false)
				if det, ok := sh.(detailedSegmentHooks); ok {
					if chs := det.PrecloseIdleSegmentsDetailed(ctx, t); len(chs) > 0 {
						names := make([]string, len(chs))
						for i, c := range chs {
							names[i] = string(c)
						}
						s.log.Info("preclosed idle segments in background", "count", len(chs), "channels", strings.Join(names, ","))
					}
					return
				}
				if n := sh.PrecloseIdleSegments(ctx, t); n > 0 {
					s.log.Info("preclosed idle segments in background", "count", n)
				}
			}(ts)
		}
	}

	const (
		distillRetryDelay = 12 * time.Minute
		maxDistillRetries = 3
	)
	distillRetrySig := make(chan struct{}, 1)
	var distillRetryTimer *time.Timer
	var distillRetryCh <-chan time.Time
	distillRetriesInHour := 0
	defer func() {
		if distillRetryTimer != nil {
			distillRetryTimer.Stop()
		}
	}()

	launchDistill := func() {
		if s.distillBusy.CompareAndSwap(false, true) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer s.distillBusy.Store(false)
				if aborted := s.runIncrementalDistill(ctx); aborted && ctx.Err() == nil {
					select {
					case distillRetrySig <- struct{}{}:
					default:
					}
				}
			}()
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-travelBoot.C:
			runTravel(now)
		case now := <-travelTicker.C:
			runTravel(now)
			runSegPreclose(now)
		case now := <-ticker.C:
			s.tick(ctx, now)
			if s.needsDailyDigestCheck(now) && s.digestBusy.CompareAndSwap(false, true) {
				wg.Add(1)
				go func(ts time.Time) {
					defer wg.Done()
					defer s.digestBusy.Store(false)
					s.maybeRunDailyDigests(ctx, ts)
				}(now)
			}
		case now := <-alertTicker.C:
			if s.alertBusy.CompareAndSwap(false, true) {
				wg.Add(1)
				go func(ts time.Time) {
					defer wg.Done()
					defer s.alertBusy.Store(false)
					s.CheckPriceAlerts(ctx, ts)
				}(now)
			}
		case <-distillTicker.C:
			distillRetriesInHour = 0
			if distillRetryTimer != nil {
				distillRetryTimer.Stop()
				distillRetryCh = nil
			}
			launchDistill()
		case <-distillRetrySig:
			if distillRetriesInHour < maxDistillRetries && distillRetryCh == nil {
				distillRetriesInHour++
				if distillRetryTimer == nil {
					distillRetryTimer = time.NewTimer(distillRetryDelay)
				} else {
					distillRetryTimer.Reset(distillRetryDelay)
				}
				distillRetryCh = distillRetryTimer.C
				s.log.Info("scheduled short retry for interrupted incremental distill", "attempt", distillRetriesInHour, "retry_in", distillRetryDelay.String())
			}
		case <-distillRetryCh:
			distillRetryCh = nil
			launchDistill()
		case now := <-maintTicker.C:
			if s.maintBusy.CompareAndSwap(false, true) {
				wg.Add(1)
				go func(ts time.Time) {
					defer wg.Done()
					defer s.maintBusy.Store(false)
					s.runMaintenance(ctx, ts)
				}(now)
			}
		}
	}
}

// RunIncrementalDistill refreshes RAM episode vectors (picking up any external CLI runs)
// and incrementally distills new messages sequentially across allowed channels to avoid
// unified-memory contention on local inference servers, aborting promptly on open circuit.
func (s *Scheduler) RunIncrementalDistill(ctx context.Context) {
	_ = s.runIncrementalDistill(ctx)
}

func (s *Scheduler) runIncrementalDistill(ctx context.Context) (abortedCapacity bool) {
	if s.memHooks == nil {
		return false
	}
	if n, err := s.memHooks.ReloadIndex(ctx); err == nil {
		s.log.Info("reloaded episode vector index", "count", n)
	}
	// Opportunistically backfill any episodes whose embedding failed transiently during GPU contention.
	if bf, ok := s.memHooks.(episodeEmbedBackfiller); ok && (s.hub == nil || !s.hub.IsCircuitOpen("embed")) {
		if filled, err := bf.BackfillMissingEmbeddings(ctx, 20); err == nil && filled > 0 {
			s.log.Info("backfilled missing episode embeddings", "count", filled)
		}
	}
	if s.hub != nil && s.hub.IsCircuitOpen("distill") {
		// If the breaker cooldown is almost over (<=45s), wait briefly instead of dropping an entire hour.
		if rem := s.hub.CircuitRemaining("distill"); rem > 0 && rem <= 45*time.Second {
			wait := rem + time.Second
			s.log.Info("waiting briefly for distill circuit cooldown before hourly run", "wait_ms", wait.Milliseconds())
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return false
			}
		}
		if s.hub.IsCircuitOpen("distill") {
			s.log.Warn("skipping hourly incremental distill: distill circuit breaker is open")
			return true
		}
	}
	chs, err := s.store.ListChannels(ctx)
	if err != nil {
		return false
	}
	var total int
	for _, c := range chs {
		if ctx.Err() != nil {
			break
		}
		chID := c.ChannelID
		if s.chanFilter != nil && !s.chanFilter.ChannelAllowed(chID) {
			continue
		}
		n, err := s.memHooks.DistillIncremental(ctx, chID)
		total += n
		if err != nil {
			if errors.Is(err, infer.ErrCircuitOpen) || errors.Is(err, infer.ErrCapacityUnavailable) {
				s.log.Warn("stopping hourly incremental distill: distill capacity/circuit unavailable", "channel", chID, "err", err)
				abortedCapacity = true
				break
			}
			s.log.Warn("incremental distill failed", "channel", chID, "err", err)
		}
	}
	if total > 0 {
		s.log.Info("hourly incremental distill finished", "new_episodes", total)
	}
	return abortedCapacity
}

// needsDailyDigestCheck returns false in O(1) without DB/goroutine overhead once yesterday's digest is done.
func (s *Scheduler) needsDailyDigestCheck(now time.Time) bool {
	local := now.In(s.location())
	if local.Hour() == 0 && local.Minute() < 15 {
		return false
	}
	dayKey := local.AddDate(0, 0, -1).Format("2006-01-02")
	s.mu.RLock()
	done := s.lastDigestDayKey == dayKey
	s.mu.RUnlock()
	return !done
}

// maybeRunDailyDigests generates yesterday's channel digests once per day after 00:15 local time,
// catching up later in the day if the service was offline across 00:15-00:59.
func (s *Scheduler) maybeRunDailyDigests(ctx context.Context, now time.Time) {
	local := now.In(s.location())
	if local.Hour() == 0 && local.Minute() < 15 {
		return
	}
	yesterday := local.AddDate(0, 0, -1)
	dayKey := yesterday.Format("2006-01-02")
	s.mu.RLock()
	alreadyDone := s.lastDigestDayKey == dayKey
	s.mu.RUnlock()
	if alreadyDone {
		return
	}
	metaKey := "daily_digest_done:" + dayKey
	if done, err := s.store.GetMeta(ctx, metaKey); err == nil && done == "1" {
		s.mu.Lock()
		s.lastDigestDayKey = dayKey
		s.mu.Unlock()
		return
	}

	chs, err := s.store.ListChannels(ctx)
	if err != nil {
		return
	}
	var generated atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(3)
	for _, c := range chs {
		chID := c.ChannelID
		if s.chanFilter != nil && !s.chanFilter.ChannelAllowed(chID) {
			continue
		}
		g.Go(func() error {
			if gctx.Err() != nil {
				return nil
			}
			if d, err := s.GenerateDailyDigest(gctx, chID, yesterday); err == nil && d != nil {
				generated.Add(1)
			}
			return nil
		})
	}
	_ = g.Wait()
	if ctx.Err() == nil {
		_ = s.store.SetMeta(ctx, metaKey, "1")
		s.mu.Lock()
		s.lastDigestDayKey = dayKey
		s.mu.Unlock()
	}
	if generated.Load() > 0 {
		s.log.Info("generated daily digests", "day", dayKey, "channels", generated.Load())
	}
}

func (s *Scheduler) tick(ctx context.Context, now time.Time) {
	// Skip unnecessary 10s SQLite polls when we already know no schedule is due soon.
	s.mu.RLock()
	checkedAt := s.nextSchedChecked
	nextWake := s.nextSchedWake
	s.mu.RUnlock()
	if !checkedAt.IsZero() && now.Sub(checkedAt) < 5*time.Minute && (nextWake.IsZero() || now.Before(nextWake)) {
		return
	}

	due, err := s.store.DueSchedules(ctx, now)
	if err != nil {
		s.log.Warn("cron poll failed", "err", err)
		return
	}
	loc := s.location()
	for _, sc := range due {
		if sc.Kind == "once" {
			_ = s.store.UpdateScheduleNextRun(ctx, sc.ID, sc.NextRunAt, false)
		} else {
			sched, err := cronParser.Parse(sc.CronExpr)
			if err != nil {
				_ = s.store.UpdateScheduleNextRun(ctx, sc.ID, sc.NextRunAt, false)
				continue
			}
			next := sched.Next(now.In(loc))
			_ = s.store.UpdateScheduleNextRun(ctx, sc.ID, next, true)
		}

		if s.chanFilter != nil && !s.chanFilter.ChannelAllowed(sc.ChannelID) {
			continue
		}
		if sc.MarketDaysOnly != "" && !IsTradingDay(sc.MarketDaysOnly, now) {
			continue
		}
		if s.dispatcher != nil {
			s.dispatcher.DispatchSystem(model.SystemTriggerEvent{
				ChannelID:  sc.ChannelID,
				ScheduleID: sc.ID,
				Kind:       "schedule",
				Prompt:     sc.Prompt,
				CreatorID:  sc.CreatorID,
				CreatedAt:  now,
			})
		}
	}
	if nextAt, err := s.store.NextEnabledScheduleAt(ctx); err == nil {
		s.mu.Lock()
		s.nextSchedWake = nextAt
		s.nextSchedChecked = now
		s.mu.Unlock()
	}
}

func (s *Scheduler) runMaintenance(ctx context.Context, now time.Time) {
	if pruned, err := s.store.PruneExpiredMedia(ctx, now); err == nil && pruned > 0 {
		s.log.Info("pruned expired media assets", "count", pruned)
	}
	s.mu.RLock()
	roomBytes := int64(s.roomMediaMiB) << 20
	totalBytes := int64(s.totalMediaMiB) << 20
	s.mu.RUnlock()
	if evicted, err := s.store.EnforceMediaQuotas(ctx, roomBytes, totalBytes); err == nil && evicted > 0 {
		s.log.Info("enforced blobstore media quotas", "evicted", evicted)
	}
	if prunedLore, err := s.store.PruneStaleLore(ctx, 120, 30); err == nil && prunedLore > 0 {
		s.log.Info("pruned stale lore entries", "count", prunedLore)
	}
	if prunedHist, err := s.store.PruneHistoricalData(ctx, now); err == nil && prunedHist > 0 {
		s.log.Info("pruned historical telemetry/frames", "rows", prunedHist)
	}
	if bf, ok := s.memHooks.(episodeEmbedBackfiller); ok && (s.hub == nil || !s.hub.IsCircuitOpen("embed")) {
		if filled, err := bf.BackfillMissingEmbeddings(ctx, 20); err == nil && filled > 0 {
			s.log.Info("backfilled missing episode embeddings", "count", filled)
		}
	}
	if err := s.store.Checkpoint(ctx, "TRUNCATE"); err != nil {
		s.log.Warn("wal checkpoint failed", "err", err)
	}
}

// GenerateDailyDigest builds a channel daily digest report for dayKey (YYYY-MM-DD in scheduler tz).
func (s *Scheduler) GenerateDailyDigest(ctx context.Context, ch model.ChannelID, day time.Time) (*model.DailyDigest, error) {
	dayLocal := day.In(s.loc)
	start := time.Date(dayLocal.Year(), dayLocal.Month(), dayLocal.Day(), 0, 0, 0, 0, s.loc)
	end := start.Add(24*time.Hour - time.Nanosecond)
	dayKey := start.Format("2006-01-02")

	msgs, err := s.store.MessagesInRange(ctx, ch, start, end, 20000)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, nil
	}

	// Compute lightweight channel stats, excluding configured ignored_bots so automated
	// broadcast bots never dominate top_speakers or crowd out human digest samples.
	counts := make(map[string]int)
	names := make(map[string]string)
	totalMsgs := 0
	var allLines []string
	for _, m := range msgs {
		if s.isIgnoredBot(m.SenderID) {
			continue
		}
		totalMsgs++
		if !m.FromBot {
			counts[m.SenderID]++
			names[m.SenderID] = m.SenderName
		}
		if txt := strings.TrimSpace(m.PlainText()); txt != "" {
			allLines = append(allLines, fmt.Sprintf("[%s] %s: %s", m.CreatedAt.In(s.loc).Format("15:04"), m.SenderName, txt))
		}
	}
	// Skip dormant / near-empty channels (<10 non-bot messages or <8 substantive text lines)
	// so nightly digests never waste LLM calls hallucinating reports from 1-2 stray messages.
	if totalMsgs < 10 || len(allLines) < 8 {
		return nil, nil
	}
	// Uniformly stride-sample up to 200 messages across the entire 24h day so busy groups
	// (>200 msgs/day) summarize morning, afternoon, and evening evenly rather than only early morning.
	const maxSampleLines = 200
	sampleLines := allLines
	if len(allLines) > maxSampleLines {
		sampleLines = make([]string, 0, maxSampleLines)
		lastIdx := len(allLines) - 1
		for i := 0; i < maxSampleLines; i++ {
			idx := i * lastIdx / (maxSampleLines - 1)
			sampleLines = append(sampleLines, allLines[idx])
		}
	}
	type rankItem struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Count int    `json:"count"`
	}
	var ranks []rankItem
	for id, c := range counts {
		ranks = append(ranks, rankItem{ID: id, Name: names[id], Count: c})
	}
	sort.Slice(ranks, func(i, j int) bool { return ranks[i].Count > ranks[j].Count })
	if len(ranks) > 5 {
		ranks = ranks[:5]
	}
	statsBytes, _ := json.Marshal(map[string]any{
		"total_messages": totalMsgs,
		"unique_senders": len(counts),
		"top_speakers":   ranks,
	})

	report := fmt.Sprintf("Daily Summary (%s): %d messages from %d participants.", dayKey, totalMsgs, len(counts))
	if s.hub != nil && len(sampleLines) > 0 {
		if resp, err := s.hub.Chat(ctx, "fast", infer.ChatRequest{
			Messages: []infer.ChatMessage{
				{Role: "system", Content: "请严格使用简体中文，以简洁要点总结今天本群的核心讨论话题、精彩瞬间与重要结论（不要使用英文）。"},
				{Role: "user", Content: strings.Join(sampleLines, "\n")},
			},
		}); err == nil && strings.TrimSpace(resp.Content) != "" {
			report = strings.TrimSpace(resp.Content)
		}
	}

	var embedBlob []byte
	if s.hub != nil {
		if embs, err := s.hub.Embed(ctx, []string{dayKey + " " + report}); err == nil && len(embs) == 1 && len(embs[0]) == s.embedDim {
			vec.NormalizeInPlace(embs[0])
			embedBlob = vec.EncodeFloat16(embs[0])
		}
	}

	digest := model.DailyDigest{
		ChannelID: ch,
		DayKey:    dayKey,
		Report:    report,
		StatsJSON: string(statsBytes),
		CreatedAt: time.Now(),
	}
	if err := s.store.SaveDailyDigest(ctx, digest, embedBlob); err != nil {
		return nil, err
	}
	return &digest, nil
}

func parseFlexibleTime(s string, loc *time.Location) (time.Time, error) {
	s = strings.TrimSpace(s)
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return time.Now().Add(d), nil
	}
	layouts := []string{
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
	}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized time format %q", s)
}
