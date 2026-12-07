package cron

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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

// Dispatcher delivers SystemTriggerEvent into a Room Actor mailbox (never calling transport directly).
type Dispatcher interface {
	DispatchSystem(ev model.SystemTriggerEvent)
}

// MemoryHooks runs hourly incremental distillation and refreshes the live RAM episode vector index.
type MemoryHooks interface {
	DistillIncremental(ctx context.Context, ch model.ChannelID) (int, error)
	ReloadIndex(ctx context.Context) (int, error)
}

// ChannelFilter restricts background memory maintenance to enabled channels.
type ChannelFilter interface{ ChannelAllowed(ch model.ChannelID) bool }

// TravelHooks advances the global continuous world-travel state machine.
type TravelHooks interface {
	Tick(ctx context.Context, now time.Time) error
}

// SegmentHooks proactively closes & summarizes idle segments in the background.
type SegmentHooks interface {
	PrecloseIdleSegments(ctx context.Context, now time.Time) int
}

type Scheduler struct {
	store                                   *store.Store
	hub                                     *infer.Hub
	dispatcher                              Dispatcher
	memHooks                                MemoryHooks
	travelHooks                             TravelHooks
	segHooks                                SegmentHooks
	chanFilter                              ChannelFilter
	loc                                     *time.Location
	maxPerChannel, minIntervalMin, embedDim int
	log                                     *slog.Logger

	mu                              sync.RWMutex
	roomMediaMiB, totalMediaMiB     int
	priceFetcher                    PriceFetcher
	lastDigestDayKey                string
	nextSchedWake, nextSchedChecked time.Time
	distillBusy, digestBusy         atomic.Bool
	maintBusy, alertBusy            atomic.Bool
	travelBusy, segBusy             atomic.Bool
}

var (
	cronParser          = robfigcron.NewParser(robfigcron.Minute | robfigcron.Hour | robfigcron.Dom | robfigcron.Month | robfigcron.Dow)
	flexibleTimeLayouts = []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02T15:04"}
)

func posOr(v, fallback int) int {
	if v > 0 {
		return v
	}
	return fallback
}

func rlockGet[T any](mu *sync.RWMutex, p *T) T {
	mu.RLock()
	defer mu.RUnlock()
	return *p
}

func (s *Scheduler) withLock(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

func (s *Scheduler) channelAllowed(ch model.ChannelID) bool {
	return s.chanFilter == nil || s.chanFilter.ChannelAllowed(ch)
}
func (s *Scheduler) circuitOpen(role string) bool { return s.hub != nil && s.hub.IsCircuitOpen(role) }
func (s *Scheduler) location() *time.Location     { return cmp.Or(rlockGet(&s.mu, &s.loc), time.UTC) }

// SetMemoryHooks attaches optional in-process incremental memory distillation and channel filtering.
func (s *Scheduler) SetMemoryHooks(hooks MemoryHooks, filter ChannelFilter) {
	s.memHooks, s.chanFilter = hooks, filter
}

// SetTravelHooks attaches the optional continuous world-travel background ticker.
func (s *Scheduler) SetTravelHooks(hooks TravelHooks) { s.withLock(func() { s.travelHooks = hooks }) }

// SetSegmentHooks attaches optional background idle-segment pre-closing & summarization.
func (s *Scheduler) SetSegmentHooks(hooks SegmentHooks) { s.withLock(func() { s.segHooks = hooks }) }

func NewScheduler(st *store.Store, hub *infer.Hub, disp Dispatcher, loc *time.Location, maxPerChannel, minIntervalMin, embedDim int, logger *slog.Logger) *Scheduler {
	return &Scheduler{
		store: st, hub: hub, dispatcher: disp, loc: cmp.Or(loc, time.UTC),
		maxPerChannel: posOr(maxPerChannel, 10), minIntervalMin: posOr(minIntervalMin, 5),
		embedDim: posOr(embedDim, 2048), roomMediaMiB: 256, totalMediaMiB: 1024,
		log: cmp.Or(logger, slog.Default()),
	}
}

// SetMediaQuotas configures soft per-channel and hard global BlobStore LRU quotas (in MiB).
func (s *Scheduler) SetMediaQuotas(roomMiB, totalMiB int) {
	s.withLock(func() {
		s.roomMediaMiB = posOr(roomMiB, s.roomMediaMiB)
		s.totalMediaMiB = posOr(totalMiB, s.totalMediaMiB)
	})
}

// UpdateConfig hot-reloads scheduler timezone and schedule quota/interval settings.
func (s *Scheduler) UpdateConfig(loc *time.Location, maxPerChannel, minIntervalMin int) {
	s.withLock(func() {
		s.loc = cmp.Or(loc, s.loc)
		s.maxPerChannel = posOr(maxPerChannel, s.maxPerChannel)
		s.minIntervalMin = posOr(minIntervalMin, s.minIntervalMin)
	})
}

// ValidateCron validates a 5-field cron expression and enforces minIntervalMin across upcoming runs.
func (s *Scheduler) ValidateCron(expr string) (robfigcron.Schedule, error) {
	sched, err := cronParser.Parse(strings.TrimSpace(expr))
	if err != nil {
		return nil, fmt.Errorf("cron: invalid 5-field expression %q: %w", expr, err)
	}
	s.mu.RLock()
	minGap, loc := time.Duration(s.minIntervalMin)*time.Minute, cmp.Or(s.loc, time.UTC)
	s.mu.RUnlock()

	now := time.Now().In(loc)
	prev, horizon := sched.Next(now), now.Add(48*time.Hour)
	for range 64 {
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
	if !slices.Contains([]string{"", "cn", "hk", "us"}, mkt) {
		return nil, fmt.Errorf("cron: invalid market_days_only %q (use cn|hk|us)", marketDaysOnly)
	}

	loc := s.location()
	var nextRun time.Time
	switch kind = strings.ToLower(strings.TrimSpace(kind)); kind {
	case "once":
		if strings.TrimSpace(runAtRFC3339) == "" {
			return nil, errors.New("cron: run_at is required for once schedule")
		}
		t, err := parseFlexibleTime(runAtRFC3339, loc)
		if err != nil {
			return nil, fmt.Errorf("cron: invalid run_at %q: %w", runAtRFC3339, err)
		}
		if t.Before(time.Now().Add(-10 * time.Second)) {
			return nil, errors.New("cron: run_at must be in the future")
		}
		nextRun, cronExpr = t, ""
	case "cron":
		sched, err := s.ValidateCron(cronExpr)
		if err != nil {
			return nil, err
		}
		nextRun = sched.Next(time.Now().In(loc))
	default:
		return nil, fmt.Errorf("cron: invalid kind %q (use once|cron)", kind)
	}

	sc := &model.Schedule{
		ChannelID: ch, CreatorID: creatorID, Kind: kind, CronExpr: strings.TrimSpace(cronExpr),
		MarketDaysOnly: mkt, NextRunAt: nextRun, Prompt: prompt, Enabled: true,
	}
	if err := s.store.CreateSchedule(ctx, sc, rlockGet(&s.mu, &s.maxPerChannel)); err != nil {
		return nil, err
	}
	s.withLock(func() { s.nextSchedChecked = time.Time{} }) // Force re-check on next tick
	return sc, nil
}

// Start runs the background scheduler loop until ctx is cancelled, waiting for active jobs before returning.
func (s *Scheduler) Start(ctx context.Context) {
	ticker, alertTicker, travelTicker := time.NewTicker(10*time.Second), time.NewTicker(time.Minute), time.NewTicker(5*time.Minute)
	distillTicker, maintTicker := time.NewTicker(time.Hour), time.NewTicker(6*time.Hour)
	travelBoot := time.NewTimer(15 * time.Second)
	distillRetryTimer := time.NewTimer(time.Hour)
	distillRetryTimer.Stop()
	defer func() {
		for _, tk := range []*time.Ticker{ticker, alertTicker, travelTicker, distillTicker, maintTicker} {
			tk.Stop()
		}
		travelBoot.Stop()
		distillRetryTimer.Stop()
	}()

	var wg sync.WaitGroup
	defer wg.Wait()
	spawn := func(busy *atomic.Bool, fn func()) {
		if busy.CompareAndSwap(false, true) {
			wg.Go(func() { defer busy.Store(false); fn() })
		}
	}

	runTravel := func(ts time.Time) {
		if th := rlockGet(&s.mu, &s.travelHooks); th != nil {
			spawn(&s.travelBusy, func() {
				if err := th.Tick(ctx, ts); err != nil && ctx.Err() == nil {
					s.log.Warn("travel tick failed", "err", err)
				}
			})
		}
	}
	runSegPreclose := func(ts time.Time) {
		if sh := rlockGet(&s.mu, &s.segHooks); sh != nil {
			spawn(&s.segBusy, func() {
				if det, ok := sh.(interface {
					PrecloseIdleSegmentsDetailed(context.Context, time.Time) []model.ChannelID
				}); ok {
					if chs := det.PrecloseIdleSegmentsDetailed(ctx, ts); len(chs) > 0 {
						names := make([]string, len(chs))
						for i, c := range chs {
							names[i] = string(c)
						}
						s.log.Info("preclosed idle segments in background", "count", len(chs), "channels", strings.Join(names, ","))
					}
				} else if n := sh.PrecloseIdleSegments(ctx, ts); n > 0 {
					s.log.Info("preclosed idle segments in background", "count", n)
				}
			})
		}
	}

	const (
		distillRetryDelay = 12 * time.Minute
		maxDistillRetries = 3
	)
	distillRetrySig := make(chan struct{}, 1)
	var distillRetryCh <-chan time.Time
	distillRetriesInHour := 0
	launchDistill := func() {
		spawn(&s.distillBusy, func() {
			if s.runIncrementalDistill(ctx) && ctx.Err() == nil {
				select {
				case distillRetrySig <- struct{}{}:
				default:
				}
			}
		})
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
			if _, _, pending := s.digestTargetDay(now); pending {
				spawn(&s.digestBusy, func() { s.maybeRunDailyDigests(ctx, now) })
			}
		case now := <-alertTicker.C:
			spawn(&s.alertBusy, func() { s.CheckPriceAlerts(ctx, now) })
		case <-distillTicker.C:
			distillRetriesInHour, distillRetryCh = 0, nil
			distillRetryTimer.Stop()
			launchDistill()
		case <-distillRetrySig:
			if distillRetriesInHour < maxDistillRetries && distillRetryCh == nil {
				distillRetriesInHour++
				distillRetryTimer.Reset(distillRetryDelay)
				distillRetryCh = distillRetryTimer.C
				s.log.Info("scheduled short retry for interrupted incremental distill", "attempt", distillRetriesInHour, "retry_in", distillRetryDelay.String())
			}
		case <-distillRetryCh:
			distillRetryCh = nil
			launchDistill()
		case now := <-maintTicker.C:
			spawn(&s.maintBusy, func() { s.runMaintenance(ctx, now) })
		}
	}
}

func (s *Scheduler) backfillEmbeddings(ctx context.Context) {
	if bf, ok := s.memHooks.(interface {
		BackfillMissingEmbeddings(context.Context, int) (int, error)
	}); ok && !s.circuitOpen("embed") {
		if filled, err := bf.BackfillMissingEmbeddings(ctx, 20); err == nil && filled > 0 {
			s.log.Info("backfilled missing episode embeddings", "count", filled)
		}
	}
}

func (s *Scheduler) allowedChannels(ctx context.Context) []model.ChannelID {
	chs, err := s.store.ListChannels(ctx)
	if err != nil {
		return nil
	}
	out := make([]model.ChannelID, 0, len(chs))
	for _, c := range chs {
		if s.channelAllowed(c.ChannelID) {
			out = append(out, c.ChannelID)
		}
	}
	return out
}

// RunIncrementalDistill refreshes RAM episode vectors and incrementally distills new messages sequentially.
func (s *Scheduler) RunIncrementalDistill(ctx context.Context) { _ = s.runIncrementalDistill(ctx) }

func (s *Scheduler) runIncrementalDistill(ctx context.Context) bool {
	if s.memHooks == nil {
		return false
	}
	if n, err := s.memHooks.ReloadIndex(ctx); err == nil {
		s.log.Info("reloaded episode vector index", "count", n)
	}
	s.backfillEmbeddings(ctx)
	if s.circuitOpen("distill") {
		if rem := s.hub.CircuitRemaining("distill"); rem > 0 && rem <= 45*time.Second {
			wait := rem + time.Second
			s.log.Info("waiting briefly for distill circuit cooldown before hourly run", "wait_ms", wait.Milliseconds())
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return false
			}
		}
		if s.circuitOpen("distill") {
			s.log.Warn("skipping hourly incremental distill: distill circuit breaker is open")
			return true
		}
	}
	var total int
	for _, chID := range s.allowedChannels(ctx) {
		if ctx.Err() != nil {
			break
		}
		n, err := s.memHooks.DistillIncremental(ctx, chID)
		total += n
		if err != nil {
			if errors.Is(err, infer.ErrCircuitOpen) || errors.Is(err, infer.ErrCapacityUnavailable) {
				s.log.Warn("stopping hourly incremental distill: distill capacity/circuit unavailable", "channel", chID, "err", err)
				return true
			}
			s.log.Warn("incremental distill failed", "channel", chID, "err", err)
		}
	}
	if total > 0 {
		s.log.Info("hourly incremental distill finished", "new_episodes", total)
	}
	return false
}

// digestTargetDay returns yesterday's date/key and true after 00:15 local time while not yet marked done in memory.
func (s *Scheduler) digestTargetDay(now time.Time) (time.Time, string, bool) {
	local := now.In(s.location())
	if local.Hour() == 0 && local.Minute() < 15 {
		return time.Time{}, "", false
	}
	yesterday := local.AddDate(0, 0, -1)
	dayKey := yesterday.Format("2006-01-02")
	return yesterday, dayKey, rlockGet(&s.mu, &s.lastDigestDayKey) != dayKey
}

// maybeRunDailyDigests generates yesterday's channel digests once per day after 00:15 local time.
func (s *Scheduler) maybeRunDailyDigests(ctx context.Context, now time.Time) {
	yesterday, dayKey, pending := s.digestTargetDay(now)
	if !pending {
		return
	}
	metaKey := "daily_digest_done:" + dayKey
	if done, err := s.store.GetMeta(ctx, metaKey); err == nil && done == "1" {
		s.withLock(func() { s.lastDigestDayKey = dayKey })
		return
	}
	var generated atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(3)
	for _, chID := range s.allowedChannels(ctx) {
		g.Go(func() error {
			if gctx.Err() == nil {
				if d, err := s.GenerateDailyDigest(gctx, chID, yesterday); err == nil && d != nil {
					generated.Add(1)
				}
			}
			return nil
		})
	}
	_ = g.Wait()
	if ctx.Err() == nil {
		_ = s.store.SetMeta(ctx, metaKey, "1")
		s.withLock(func() { s.lastDigestDayKey = dayKey })
	}
	if generated.Load() > 0 {
		s.log.Info("generated daily digests", "day", dayKey, "channels", generated.Load())
	}
}

func (s *Scheduler) tick(ctx context.Context, now time.Time) {
	s.mu.RLock()
	checkedAt, nextWake := s.nextSchedChecked, s.nextSchedWake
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
		} else if sched, err := cronParser.Parse(sc.CronExpr); err != nil {
			_ = s.store.UpdateScheduleNextRun(ctx, sc.ID, sc.NextRunAt, false)
			continue
		} else {
			_ = s.store.UpdateScheduleNextRun(ctx, sc.ID, sched.Next(now.In(loc)), true)
		}
		if !s.channelAllowed(sc.ChannelID) || (sc.MarketDaysOnly != "" && !IsTradingDay(sc.MarketDaysOnly, now)) {
			continue
		}
		if s.dispatcher != nil {
			s.dispatcher.DispatchSystem(model.SystemTriggerEvent{
				ChannelID: sc.ChannelID, ScheduleID: sc.ID, Kind: "schedule",
				Prompt: sc.Prompt, CreatorID: sc.CreatorID, CreatedAt: now,
			})
		}
	}
	if nextAt, err := s.store.NextEnabledScheduleAt(ctx); err == nil {
		s.withLock(func() { s.nextSchedWake, s.nextSchedChecked = nextAt, now })
	}
}

func (s *Scheduler) runMaintenance(ctx context.Context, now time.Time) {
	if n, err := s.store.PruneExpiredMedia(ctx, now); err == nil && n > 0 {
		s.log.Info("pruned expired media assets", "count", n)
	}
	s.mu.RLock()
	roomBytes, totalBytes := int64(s.roomMediaMiB)<<20, int64(s.totalMediaMiB)<<20
	s.mu.RUnlock()
	if n, err := s.store.EnforceMediaQuotas(ctx, roomBytes, totalBytes); err == nil && n > 0 {
		s.log.Info("enforced blobstore media quotas", "evicted", n)
	}
	if n, err := s.store.PruneStaleLore(ctx, 120, 30); err == nil && n > 0 {
		s.log.Info("pruned stale lore entries", "count", n)
	}
	if n, err := s.store.PruneHistoricalData(ctx, now); err == nil && n > 0 {
		s.log.Info("pruned historical telemetry/frames", "rows", n)
	}
	s.backfillEmbeddings(ctx)
	if err := s.store.Checkpoint(ctx, "TRUNCATE"); err != nil {
		s.log.Warn("wal checkpoint failed", "err", err)
	}
}

// GenerateDailyDigest builds a channel daily digest report for dayKey (YYYY-MM-DD in scheduler tz).
func (s *Scheduler) GenerateDailyDigest(ctx context.Context, ch model.ChannelID, day time.Time) (*model.DailyDigest, error) {
	loc := s.location()
	d := day.In(loc)
	start := time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, loc)
	dayKey := start.Format("2006-01-02")

	msgs, err := s.store.MessagesInRange(ctx, ch, start, start.Add(24*time.Hour-time.Nanosecond), 20000)
	if err != nil || len(msgs) == 0 {
		return nil, err
	}

	botChk, _ := s.chanFilter.(interface{ IsIgnoredBot(string) bool })
	counts, names := make(map[string]int), make(map[string]string)
	totalMsgs := 0
	var allLines []string
	for _, m := range msgs {
		if botChk != nil && m.SenderID != "" && botChk.IsIgnoredBot(m.SenderID) {
			continue
		}
		totalMsgs++
		if !m.FromBot {
			counts[m.SenderID]++
			names[m.SenderID] = m.SenderName
		}
		if txt := strings.TrimSpace(m.PlainText()); txt != "" {
			allLines = append(allLines, fmt.Sprintf("[%s] %s: %s", m.CreatedAt.In(loc).Format("15:04"), m.SenderName, txt))
		}
	}
	if totalMsgs < 10 || len(allLines) < 8 {
		return nil, nil
	}

	const maxSampleLines = 200
	sampleLines := allLines
	if len(allLines) > maxSampleLines {
		sampleLines = make([]string, maxSampleLines)
		lastIdx := len(allLines) - 1
		for i := range maxSampleLines {
			sampleLines[i] = allLines[i*lastIdx/(maxSampleLines-1)]
		}
	}
	type rankItem struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Count int    `json:"count"`
	}
	ranks := make([]rankItem, 0, len(counts))
	for id, c := range counts {
		ranks = append(ranks, rankItem{ID: id, Name: names[id], Count: c})
	}
	slices.SortFunc(ranks, func(a, b rankItem) int { return cmp.Compare(b.Count, a.Count) })
	ranks = ranks[:min(len(ranks), 5)]
	statsBytes, _ := json.Marshal(map[string]any{"total_messages": totalMsgs, "unique_senders": len(counts), "top_speakers": ranks})

	report := fmt.Sprintf("Daily Summary (%s): %d messages from %d participants.", dayKey, totalMsgs, len(counts))
	var embedBlob []byte
	if s.hub != nil {
		if resp, err := s.hub.Chat(ctx, "fast", infer.ChatRequest{
			Messages: []infer.ChatMessage{
				{Role: "system", Content: "请严格使用简体中文，以简洁要点总结今天本群的核心讨论话题、精彩瞬间与重要结论（不要使用英文）。"},
				{Role: "user", Content: strings.Join(sampleLines, "\n")},
			},
		}); err == nil && strings.TrimSpace(resp.Content) != "" {
			report = strings.TrimSpace(resp.Content)
		}
		if embs, err := s.hub.Embed(ctx, []string{dayKey + " " + report}); err == nil && len(embs) == 1 && len(embs[0]) == s.embedDim {
			vec.NormalizeInPlace(embs[0])
			embedBlob = vec.EncodeFloat16(embs[0])
		}
	}
	digest := model.DailyDigest{ChannelID: ch, DayKey: dayKey, Report: report, StatsJSON: string(statsBytes), CreatedAt: time.Now()}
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
	for _, layout := range flexibleTimeLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized time format %q", s)
}
