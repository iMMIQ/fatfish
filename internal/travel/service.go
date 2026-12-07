package travel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

// Dispatcher routes low-frequency travel milestone events into Room Actors (never touching transport directly).
type Dispatcher interface {
	DispatchSystem(ev model.SystemTriggerEvent)
}

// ChannelFilter checks whether a channel is enabled in policy.
type ChannelFilter interface{ ChannelAllowed(ch model.ChannelID) bool }

// Service manages the bot's global, continuous world-travel state machine, real weather sync,
// primary-model persona micro-diary generation, channel-scoped destination suggestions, and PNG visuals.
type Service struct {
	store   *store.Store
	hub     *infer.Hub
	log     *slog.Logger
	httpCli *netutil.ClientBox

	mu                                sync.RWMutex
	cfg                               config.TravelConfig
	groupLoc                          *time.Location
	personaHint, fontPath, weatherURL string // weatherURL overridable for unit tests
	dispatcher                        Dispatcher
	chanFilter                        ChannelFilter

	cachedState atomic.Pointer[model.TravelState] // lock-free clock state for zero-I/O Room PolicyEnv checks
}

// NewService constructs a world-travel Service.
func NewService(st *store.Store, hub *infer.Hub, cfg config.TravelConfig, groupLoc *time.Location, personaText, fontPath string, allowHosts []string, logger *slog.Logger) *Service {
	s := &Service{
		store: st, hub: hub, log: cmp.Or(logger, slog.Default()),
		httpCli:     netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 10 * time.Second, AllowHosts: allowHosts}),
		cfg:         cfg,
		groupLoc:    cmp.Or(groupLoc, time.UTC),
		personaHint: compactPersonaHint(personaText),
		fontPath:    fontPath,
	}
	if st != nil {
		if existing, err := st.GetTravelState(context.Background()); err == nil {
			s.setCachedState(existing)
		}
	}
	return s
}

// SetHooks attaches optional Room dispatcher & policy channel filter for proactive milestone triggers.
func (s *Service) SetHooks(disp Dispatcher, filter ChannelFilter) {
	s.mu.Lock()
	s.dispatcher, s.chanFilter = disp, filter
	s.mu.Unlock()
}

// UpdateConfig hot-reloads travel configuration, persona voice hint, and SSRF client safely.
func (s *Service) UpdateConfig(cfg config.TravelConfig, groupLoc *time.Location, personaText, fontPath string, allowHosts []string) {
	s.httpCli.UpdateAllowHosts(allowHosts)
	s.mu.Lock()
	s.cfg, s.personaHint = cfg, compactPersonaHint(personaText)
	s.groupLoc, s.fontPath = cmp.Or(groupLoc, s.groupLoc), cmp.Or(fontPath, s.fontPath)
	s.mu.Unlock()
}

// Enabled reports whether world travel is currently enabled.
func (s *Service) Enabled() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg.Enabled
}

func (s *Service) snapshotConfig() (config.TravelConfig, *time.Location, string, string, *http.Client, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg, s.groupLoc, s.personaHint, s.fontPath, s.httpCli.Get(), s.weatherURL
}

func (s *Service) setCachedState(st *model.TravelState) {
	if st != nil {
		cp := *st
		s.cachedState.Store(&cp)
	}
}

func (s *Service) saveState(ctx context.Context, st *model.TravelState) error {
	if err := s.store.SaveTravelState(ctx, st); err != nil {
		return err
	}
	s.setCachedState(st)
	return nil
}

func (s *Service) currentStateCity(ctx context.Context, now time.Time) (*model.TravelState, model.TravelCity, error) {
	st, err := s.EnsureState(ctx, now)
	if err != nil {
		return nil, model.TravelCity{}, err
	}
	city, ok := CityByID(st.CurrentCityID)
	if !ok {
		return nil, model.TravelCity{}, fmt.Errorf("travel: unknown current city %q", st.CurrentCityID)
	}
	return st, city, nil
}

// BotClock returns the bot's real-time local hour, sleeping status (01:00..07:30 local),
// and transit status without blocking on SQLite. Returns ok=false when travel is disabled or uninitialized.
func (s *Service) BotClock(now time.Time) (localHour int, sleeping bool, inTransit bool, ok bool) {
	if !s.Enabled() {
		return 0, false, false, false
	}
	if st := s.cachedState.Load(); st != nil {
		if city, found := CityByID(st.CurrentCityID); found {
			lt := now.In(loadCityLocation(city.Timezone))
			h, m := lt.Hour(), lt.Minute()
			return h, (h >= 1 && h < 7) || (h == 7 && m < 30), st.Status == "in_transit", true
		}
	}
	return 0, false, false, false
}

// EnsureState loads or initializes the global travel state machine at HomeCity.
func (s *Service) EnsureState(ctx context.Context, now time.Time) (*model.TravelState, error) {
	if st, err := s.store.GetTravelState(ctx); err != nil || st != nil {
		s.setCachedState(st)
		return st, err
	}
	cfg, _, _, _, _, _ := s.snapshotConfig()
	home, ok := FindCity(cfg.HomeCity)
	if !ok {
		home, _ = CityByID("hangzhou")
	}
	st := &model.TravelState{StartedAt: now, UpdatedAt: now}
	s.applyArrival(ctx, st, model.TravelCity{}, home, "", 0, cfg, now)
	if err := s.saveState(ctx, st); err != nil {
		return nil, err
	}
	return st, nil
}

func (s *Service) applyArrival(ctx context.Context, st *model.TravelState, from, to model.TravelCity, mode string, distKm float64, cfg config.TravelConfig, now time.Time) {
	minD := cmp.Or(max(cfg.StayMinDays, 0), 3)
	stayDays := minD + rand.IntN(max(cfg.StayMaxDays-minD, 0)+1)
	st.Status, st.CurrentCityID, st.NextCityID, st.TransportMode = "staying", to.ID, "", mode
	st.ArrivedAt, st.DepartAt, st.TransitETA = now, now.Add(time.Duration(stayDays)*24*time.Hour), time.Time{}
	st.WeatherSummary, st.WeatherCode, st.WeatherUpdatedAt = "", -1, time.Time{}
	if from.ID != to.ID {
		st.LegCount++
		st.TotalDistanceKm += distKm
	}
	_ = s.store.AddTravelVisit(ctx, &model.TravelVisit{
		CityID: to.ID, CityName: to.NameZH, Country: to.CountryZH,
		Lat: to.Lat, Lon: to.Lon, TransportMode: mode, DistanceKm: distKm, ArrivedAt: now,
	})
	_ = s.store.MarkTravelSuggestionsByCity(ctx, to.ID, "selected", "visited", now)
	_ = s.store.MarkTravelSuggestionsByCity(ctx, to.ID, "pending", "visited", now)
}

func (s *Service) applyDeparture(ctx context.Context, st *model.TravelState, from, to model.TravelCity, mode string, dur time.Duration, now time.Time) {
	if from.ID != "" && from.ID != to.ID {
		_ = s.store.UpdateLatestTravelVisitDeparture(ctx, from.ID, now)
	}
	st.Status, st.NextCityID, st.TransportMode = "in_transit", to.ID, mode
	st.DepartAt, st.TransitETA = now, now.Add(dur)
	_ = s.store.MarkTravelSuggestionsByCity(ctx, to.ID, "pending", "selected", time.Time{})
}

func (s *Service) recordJournal(ctx context.Context, st *model.TravelState, city model.TravelCity, kind string, now time.Time) (*model.TravelJournalEntry, error) {
	entry := s.generateJournalEntry(ctx, st, city, kind, now)
	if err := s.store.AddTravelJournal(ctx, entry); err != nil {
		return nil, err
	}
	st.LastJournalAt = now
	return entry, nil
}

// Tick advances the travel state machine, refreshes real Open-Meteo weather, generates
// persona-voiced micro-diary entries, and dispatches low-frequency milestone triggers.
func (s *Service) Tick(ctx context.Context, now time.Time) error {
	if !s.Enabled() {
		return nil
	}
	st, err := s.EnsureState(ctx, now)
	if err != nil {
		return err
	}
	cfg, _, _, _, _, _ := s.snapshotConfig()

	curCity, _ := CityByID(st.CurrentCityID)
	var journalKind, proactiveKind, extremeAlert string
	if st.Status == "in_transit" && !st.TransitETA.IsZero() && !now.Before(st.TransitETA) {
		nextCity, ok := CityByID(st.NextCityID)
		if !ok {
			nextCity = s.pickNextCity(ctx, curCity, cfg.RouteStyle)
		}
		_, _, distKm := EstimateTransit(curCity, nextCity)
		s.applyArrival(ctx, st, curCity, nextCity, st.TransportMode, distKm, cfg, now)
		curCity, journalKind, proactiveKind = nextCity, "arrival", "arrival"
		s.log.Info("travel arrived", "city", nextCity.NameZH, "country", nextCity.CountryZH, "leg", st.LegCount, "dist_km", distKm)
	} else if st.Status == "staying" && !st.DepartAt.IsZero() && !now.Before(st.DepartAt) {
		if nextCity := s.pickNextCity(ctx, curCity, cfg.RouteStyle); nextCity.ID != "" && nextCity.ID != curCity.ID {
			mode, dur, _ := EstimateTransit(curCity, nextCity)
			s.applyDeparture(ctx, st, curCity, nextCity, mode, dur, now)
			journalKind = "departure"
			s.log.Info("travel departed", "from", curCity.NameZH, "to", nextCity.NameZH, "mode", mode, "eta", st.TransitETA.Format(time.RFC3339))
		}
	}

	if st.Status == "staying" && elapsedAtLeast(st.WeatherUpdatedAt, now, hoursDur(cfg.WeatherIntervalHours)) {
		if w, werr := s.refreshWeatherLocked(ctx, st, curCity, now); werr == nil && w != nil && w.Extreme && proactiveKind == "" {
			proactiveKind, extremeAlert = "extreme_weather", w.ExtremeReason
		}
	}
	if journalKind == "" {
		h := now.In(loadCityLocation(curCity.Timezone)).Hour()
		if extremeAlert != "" && elapsedAtLeast(st.LastJournalAt, now, 2*time.Hour) {
			journalKind = "extreme_weather"
		} else if (h < 1 || h >= 7) && elapsedAtLeast(st.LastJournalAt, now, hoursDur(cfg.JournalIntervalHours)) {
			journalKind = "diary"
		}
	}
	if journalKind != "" {
		_, _ = s.recordJournal(ctx, st, curCity, journalKind, now)
	}
	if err := s.saveState(ctx, st); err != nil {
		return err
	}
	if proactiveKind != "" {
		s.maybeDispatchProactive(ctx, st, curCity, proactiveKind, extremeAlert, now)
	}
	return nil
}

// RefreshWeatherNow forces an immediate Open-Meteo refresh for the current city.
func (s *Service) RefreshWeatherNow(ctx context.Context) (*WeatherInfo, error) {
	now := time.Now()
	st, city, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, err
	}
	w, err := s.refreshWeatherLocked(ctx, st, city, now)
	if err != nil {
		return nil, err
	}
	if err := s.saveState(ctx, st); err != nil {
		return nil, err
	}
	return w, nil
}

func (s *Service) refreshWeatherLocked(ctx context.Context, st *model.TravelState, city model.TravelCity, now time.Time) (*WeatherInfo, error) {
	_, _, _, _, cli, baseURL := s.snapshotConfig()
	wCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	w, err := FetchWeather(wCtx, cli, baseURL, city.Lat, city.Lon)
	if err != nil {
		s.log.Warn("travel weather refresh failed", "city", city.NameZH, "err", err)
		return nil, err
	}
	st.WeatherSummary, st.WeatherCode, st.WeatherTempC, st.WeatherUpdatedAt = w.Summary, w.Code, w.TempC, now
	return w, nil
}

// TriggerDiaryNow immediately writes a new micro-diary entry using the configured model.
func (s *Service) TriggerDiaryNow(ctx context.Context) (*model.TravelJournalEntry, error) {
	now := time.Now()
	st, city, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, err
	}
	entry, err := s.recordJournal(ctx, st, city, "diary", now)
	if err != nil {
		return nil, err
	}
	_ = s.saveState(ctx, st)
	return entry, nil
}

// ForceTravel moves the bot to a target city immediately (instant=true) or starts transit right now (instant=false).
func (s *Service) ForceTravel(ctx context.Context, query string, instant bool) (*model.TravelState, model.TravelCity, error) {
	target, ok := FindCity(query)
	if !ok {
		return nil, model.TravelCity{}, fmt.Errorf("travel: city %q not found in global atlas", query)
	}
	now := time.Now()
	st, err := s.EnsureState(ctx, now)
	if err != nil {
		return nil, model.TravelCity{}, err
	}
	cur, _ := CityByID(st.CurrentCityID)
	mode, dur, distKm := EstimateTransit(cur, target)
	cfg, _, _, _, _, _ := s.snapshotConfig()
	if instant {
		if cur.ID != "" && cur.ID != target.ID {
			_ = s.store.UpdateLatestTravelVisitDeparture(ctx, cur.ID, now)
		}
		s.applyArrival(ctx, st, cur, target, mode, distKm, cfg, now)
		_, _ = s.refreshWeatherLocked(ctx, st, target, now)
		_, _ = s.recordJournal(ctx, st, target, "arrival", now)
	} else {
		s.applyDeparture(ctx, st, cur, target, mode, dur, now)
		_, _ = s.recordJournal(ctx, st, cur, "departure", now)
	}
	if err := s.saveState(ctx, st); err != nil {
		return nil, model.TravelCity{}, err
	}
	return st, target, nil
}

// SuggestNext records a channel-scoped member suggestion for the next destination.
func (s *Service) SuggestNext(ctx context.Context, ch model.ChannelID, memberID, memberName, query, note string) (*model.TravelSuggestion, model.TravelCity, error) {
	cfg, _, _, _, _, _ := s.snapshotConfig()
	if !cfg.AllowSuggestions {
		return nil, model.TravelCity{}, errors.New("travel: destination suggestions are currently disabled")
	}
	city, ok := FindCity(query)
	if !ok {
		return nil, model.TravelCity{}, fmt.Errorf("未在城市图谱中找到 %q（可尝试具体城市名如 东京/里斯本/雷克雅未克/纽约）", query)
	}
	if st, err := s.EnsureState(ctx, time.Now()); err == nil && st != nil && st.CurrentCityID == city.ID && st.Status == "staying" {
		return nil, city, fmt.Errorf("现在人就在 %s 呢，换个下一站吧", city.NameZH)
	}
	sg := &model.TravelSuggestion{
		ChannelID: ch, MemberID: memberID, MemberName: strings.TrimSpace(memberName),
		CityID: city.ID, CityName: city.NameZH, Note: util.ClipRunes(note, 60),
		Status: "pending", CreatedAt: time.Now(),
	}
	if err := s.store.AddTravelSuggestion(ctx, sg); err != nil {
		return nil, model.TravelCity{}, err
	}
	return sg, city, nil
}

type statusView struct {
	st                 *model.TravelState
	cur, next          model.TravelCity
	curLoc             *time.Location
	localNow, etaTime  time.Time
	destLabel, tzDelta string
	stayDay, daysRoad  int
}

func (s *Service) buildStatusView(ctx context.Context, now time.Time, groupLoc *time.Location) (*statusView, error) {
	st, cur, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, err
	}
	if groupLoc == nil {
		_, groupLoc, _, _, _, _ = s.snapshotConfig()
	}
	curLoc := loadCityLocation(cur.Timezone)
	v := &statusView{
		st: st, cur: cur, curLoc: curLoc, localNow: now.In(curLoc),
		etaTime:   st.TransitETA.In(curLoc),
		destLabel: st.NextCityID,
		tzDelta:   formatTimezoneDelta(now, groupLoc, curLoc),
		stayDay:   max(int(now.Sub(st.ArrivedAt).Hours()/24)+1, 1),
		daysRoad:  max(int(now.Sub(st.StartedAt).Hours()/24)+1, 1),
	}
	if st.Status == "in_transit" {
		if nc, ok := CityByID(st.NextCityID); ok {
			v.next, v.destLabel = nc, fmt.Sprintf("%s·%s", nc.CountryZH, nc.NameZH)
			v.etaTime = st.TransitETA.In(loadCityLocation(nc.Timezone))
		}
	}
	return v, nil
}

func (s *Service) channelRecommenderHint(ctx context.Context, ch model.ChannelID, cityID string) string {
	if ch == "" || cityID == "" {
		return ""
	}
	sgs, err := s.store.ListChannelSuggestionsForCity(ctx, ch, cityID)
	if err != nil || len(sgs) == 0 || sgs[0].MemberName == "" {
		return ""
	}
	hint := fmt.Sprintf("彩蛋: 本群群友 %s 之前推荐来这里", sgs[0].MemberName)
	if sgs[0].Note != "" {
		hint += fmt.Sprintf("（理由: %s）", sgs[0].Note)
	}
	return hint
}

func (s *Service) writeRecentJournal(ctx context.Context, b *strings.Builder, limit int, header string) {
	if entries, err := s.store.ListTravelJournal(ctx, limit); err == nil && len(entries) > 0 {
		b.WriteString(header)
		for _, e := range entries {
			fmt.Fprintf(b, "- [%s %s] %s\n", e.CityName, e.LocalTime, e.Content)
		}
	}
}

// SnapshotForChannel formats the compact [Current Journey] section frozen ONCE per segment into [msg 1].
// Channel-scoped suggestion attribution is ONLY included when a member in this exact channel suggested the stop.
func (s *Service) SnapshotForChannel(ctx context.Context, ch model.ChannelID, now time.Time, groupLoc *time.Location) string {
	if !s.Enabled() {
		return ""
	}
	v, err := s.buildStatusView(ctx, now, groupLoc)
	if err != nil {
		return ""
	}
	var lines []string
	hintCityID := v.cur.ID
	if v.st.Status == "in_transit" {
		hintCityID = v.next.ID
		lines = append(lines, fmt.Sprintf("状态: 正在从 %s·%s 乘坐%s前往 %s（预计目的地当地时间 %s 到达，剩余约 %s）",
			v.cur.CountryZH, v.cur.NameZH, transportModeZH(v.st.TransportMode), v.destLabel,
			v.etaTime.Format("15:04"), formatShortDuration(max(time.Until(v.st.TransitETA), 0))))
	} else {
		lines = append(lines, fmt.Sprintf("位置: %s·%s (%s，当地时间 %s %s，%s) | 停留第%d天",
			v.cur.CountryZH, v.cur.NameZH, v.cur.Currency, v.localNow.Format("15:04"), periodZH(v.localNow.Hour()), v.tzDelta, v.stayDay))
		if v.st.WeatherSummary != "" {
			lines = append(lines, "当地天气: "+v.st.WeatherSummary)
		}
	}
	if hint := s.channelRecommenderHint(ctx, ch, hintCityID); hint != "" {
		lines = append(lines, hint)
	}
	lines = append(lines, "（仅作背景音，平时勿主动提及；被问近况/位置时可顺口带一句或调 travel(action=\"status\") 看随手记）")
	return strings.Join(lines, "\n")
}

// DetailedStatus formats a comprehensive status report for the `travel(action="status")` tool.
func (s *Service) DetailedStatus(ctx context.Context, ch model.ChannelID, now time.Time) (string, error) {
	v, err := s.buildStatusView(ctx, now, nil)
	if err != nil {
		return "", err
	}
	citiesCnt, countriesCnt, _ := s.store.CountTravelStats(ctx)
	var b strings.Builder
	if v.st.Status == "in_transit" {
		dest := v.destLabel
		if v.next.AirportCode != "" {
			dest += " (" + v.next.AirportCode + ")"
		}
		fmt.Fprintf(&b, "当前状态: 移动中（%s）\n出发地: %s·%s (%s)\n目的地: %s\n预计到达(目的地时间): %s（剩余约 %s）\n",
			transportModeZH(v.st.TransportMode), v.cur.CountryZH, v.cur.NameZH, v.cur.AirportCode, dest,
			v.etaTime.Format("01-02 15:04"), formatShortDuration(time.Until(v.st.TransitETA)))
	} else {
		fmt.Fprintf(&b, "当前位置: %s·%s (%s / %s)\n当地时间: %s %s (%s)\n当前状态: 停留第 %d 天（预计 %s 前往下一站）\n当地天气: %s\n",
			v.cur.CountryZH, v.cur.NameZH, v.cur.Name, v.cur.AirportCode,
			v.localNow.Format("2006-01-02 15:04"), periodZH(v.localNow.Hour()), v.tzDelta,
			v.stayDay, v.st.DepartAt.In(v.curLoc).Format("01-02 15:04"), emptyOr(v.st.WeatherSummary, "暂未同步"))
	}
	fmt.Fprintf(&b, "旅途统计: 已旅行 %d 天 | 足迹 %d 城 / %d 国 | 累计里程 %.0f km\n",
		v.daysRoad, citiesCnt, countriesCnt, v.st.TotalDistanceKm)
	if hint := s.channelRecommenderHint(ctx, ch, v.cur.ID); hint != "" {
		b.WriteString(hint + "\n")
	}
	s.writeRecentJournal(ctx, &b, 5, "\n最近旅行随手记:\n")
	if pending, err := s.store.ListTravelSuggestions(ctx, "pending", 8); err == nil && len(pending) > 0 {
		seen, names := make(map[string]bool, len(pending)), make([]string, 0, len(pending))
		for _, sg := range pending {
			if seen[sg.CityID] {
				continue
			}
			seen[sg.CityID] = true
			name := sg.CityName
			if sg.ChannelID == ch && sg.MemberName != "" {
				name += "(" + sg.MemberName + "推荐)"
			}
			names = append(names, name)
		}
		fmt.Fprintf(&b, "\n心愿单候选站: %s\n", strings.Join(names, "、"))
	}
	return strings.TrimSpace(b.String()), nil
}

// HistorySummary formats visited cities and highlights for `travel(action="history")`.
func (s *Service) HistorySummary(ctx context.Context, limit int) (string, error) {
	if limit <= 0 || limit > 30 {
		limit = 15
	}
	visits, err := s.store.ListTravelVisits(ctx, limit, false)
	if err != nil {
		return "", err
	}
	if len(visits) == 0 {
		return "还没有记录到任何旅行足迹。", nil
	}
	citiesCnt, countriesCnt, _ := s.store.CountTravelStats(ctx)
	totalKm := 0.0
	if st, _ := s.store.GetTravelState(ctx); st != nil {
		totalKm = st.TotalDistanceKm
	}
	var b strings.Builder
	fmt.Fprintf(&b, "环球足迹总览: %d 个城市 / %d 个国家 / 累计 %.0f km\n最近站点:\n", citiesCnt, countriesCnt, totalKm)
	for i, v := range visits {
		leg := ""
		if v.DistanceKm > 0 {
			leg = fmt.Sprintf("（%s %.0fkm）", transportModeZH(v.TransportMode), v.DistanceKm)
		}
		fmt.Fprintf(&b, "%d. %s·%s — %s 抵达%s\n", i+1, v.Country, v.CityName, v.ArrivedAt.Format("2006-01-02"), leg)
	}
	return strings.TrimSpace(b.String()), nil
}

func (s *Service) pickNextCity(ctx context.Context, current model.TravelCity, routeStyle string) model.TravelCity {
	if sgs, err := s.store.ListTravelSuggestions(ctx, "pending", 20); err == nil && len(sgs) > 0 && rand.Float64() < 0.78 {
		for _, sg := range sgs {
			if c, ok := CityByID(sg.CityID); ok && c.ID != current.ID {
				return c
			}
		}
	}
	visited := map[string]bool{current.ID: true}
	if visits, err := s.store.ListTravelVisits(ctx, 40, false); err == nil {
		for _, v := range visits {
			visited[v.CityID] = true
		}
	}
	var unvisited, candidates []model.TravelCity
	for _, c := range builtinCities {
		if c.ID != current.ID {
			candidates = append(candidates, c)
			if !visited[c.ID] {
				unvisited = append(unvisited, c)
			}
		}
	}
	if len(unvisited) > 0 {
		candidates = unvisited
	}
	if len(candidates) == 0 {
		return current
	}
	if !strings.EqualFold(strings.TrimSpace(routeStyle), "wander") {
		var near, far []model.TravelCity
		for _, c := range candidates {
			if HaversineKm(current.Lat, current.Lon, c.Lat, c.Lon) <= 3500 {
				near = append(near, c)
			} else {
				far = append(far, c)
			}
		}
		if len(near) > 0 && (len(far) == 0 || rand.Float64() < 0.65) {
			candidates = near
		} else if len(far) > 0 {
			candidates = far
		}
	}
	return candidates[rand.IntN(len(candidates))]
}

const journalBasePrompt = `你是正在环球摸鱼中的角色，用第一人称写一条极短的私人随手记（18~55字，口语、接地气、略带吐槽或具体生活体感）。
要求：
1. 绝不要写旅游攻略、百科科普或鸡汤感叹（禁止“风景如画”“推荐打卡”“令人流连忘返”）。
2. 轮换不同生活切片：天气体感、路边见闻、交通插曲、宅着发呆、逛小店/书店、听路人闲聊、偶遇小动物或偶尔吃喝；严禁连续几条都套用“几点出门+买小吃+报多少钱”的固定模板。
3. 不加引号、不加日期前缀、不加标签、不提及任何具体人名或群聊，只输出这一句正文。
4. 大多数时候像普通人一样自然记录真实体感，不要每条都硬凑角色外貌或种族谐音梗（如反复提尾巴、鱼鳍、鱼嘴、鱼干等）。`

func (s *Service) generateJournalEntry(ctx context.Context, st *model.TravelState, city model.TravelCity, kind string, now time.Time) *model.TravelJournalEntry {
	cfg, groupLoc, personaHint, _, _, _ := s.snapshotConfig()
	curLoc := loadCityLocation(city.Timezone)
	localNow := now.In(curLoc)

	var content string
	if s.hub != nil {
		role, sysPrompt := cmp.Or(strings.TrimSpace(cfg.JournalModel), "primary"), journalBasePrompt
		switch {
		case strings.EqualFold(strings.TrimSpace(cfg.HomeCity), strings.TrimSpace(city.ID)):
			sysPrompt += "\n5. 你目前就在自己的常驻出发地本地休整/摸鱼，严禁写“倒时差”“住青旅”“酒店前台”“游客”等违和设定。"
		case groupLoc != nil && tzOffset(now, groupLoc) == tzOffset(now, curLoc):
			sysPrompt += "\n5. 当前城市与北京无时差，严禁写“倒时差”。"
		}
		if personaHint != "" {
			sysPrompt += "\n角色口吻参考：" + personaHint
		}
		var ub strings.Builder
		fmt.Fprintf(&ub, "当前城市：%s·%s（特点：%s）\n当地时间：%s %s\n天气：%s\n事件类型：%s\n",
			city.CountryZH, city.NameZH, city.Vibe,
			localNow.Format("2006-01-02 15:04"), periodZH(localNow.Hour()), emptyOr(st.WeatherSummary, "未知"), kind)
		if kind == "departure" {
			if nc, ok := CityByID(st.NextCityID); ok {
				fmt.Fprintf(&ub, "正在出发：乘坐%s前往 %s·%s\n", transportModeZH(st.TransportMode), nc.CountryZH, nc.NameZH)
			}
		}
		s.writeRecentJournal(ctx, &ub, 4, "最近几条随手记（请避免重复题材）：\n")
		ub.WriteString("请直接输出这一条新的随手记：")

		temp := 0.9
		callCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
		defer cancel()
		resp, err := s.hub.Chat(callCtx, role, infer.ChatRequest{
			Messages:    []infer.ChatMessage{{Role: "system", Content: sysPrompt}, {Role: "user", Content: ub.String()}},
			Temperature: &temp, MaxTokens: 140,
		})
		if err != nil {
			s.log.Warn("travel journal model call failed, using fallback", "role", role, "err", err)
		} else if resp != nil {
			content = cleanDiaryOutput(resp.Content)
		}
	}
	return &model.TravelJournalEntry{
		CityID: city.ID, CityName: city.NameZH, Country: city.CountryZH, Status: st.Status,
		Weather: st.WeatherSummary, LocalTime: localNow.Format("01-02 15:04"), Kind: kind,
		Content: cmp.Or(content, fallbackDiaryLine(st, city, kind, localNow)), CreatedAt: now,
	}
}

func (s *Service) maybeDispatchProactive(ctx context.Context, st *model.TravelState, city model.TravelCity, kind, extra string, now time.Time) {
	s.mu.RLock()
	cfg, groupLoc, disp, filter := s.cfg, s.groupLoc, s.dispatcher, s.chanFilter
	s.mu.RUnlock()

	if !cfg.ProactiveEnabled || disp == nil || len(cfg.ProactiveChannels) == 0 ||
		!elapsedAtLeast(st.LastProactiveAt, now, hoursDur(cfg.ProactiveMinGapHours)) ||
		inQuietHours(now.In(groupLoc).Hour(), cfg.ProactiveQuietStartHour, cfg.ProactiveQuietEndHour) {
		return
	}
	targets := s.resolveProactiveChannels(ctx, cfg.ProactiveChannels, filter, now)
	if len(targets) == 0 {
		return
	}
	var basePrompt string
	if kind == "extreme_weather" {
		basePrompt = fmt.Sprintf("你正在环球旅行，目前在 %s·%s，当地刚遇到 %s（天气：%s）。如果觉得值得在群里随口吐槽一句就发 1~2 条超短口语（绝不写攻略或汇报腔），没必要打扰就输出 [[skip]]。",
			city.CountryZH, city.NameZH, extra, st.WeatherSummary)
	} else {
		basePrompt = fmt.Sprintf("你刚乘坐%s落地 %s·%s（当地天气：%s）。按群友平时随口冒泡的语气发 1~2 条很短的话（比如吐槽航班/天气/刚出机场的体感，像真人发群消息，绝不要写“大家好我到了XX”之类的导游腔）；若觉得此刻不适合打扰群里可直接输出 [[skip]]。",
			transportModeZH(st.TransportMode), city.CountryZH, city.NameZH, emptyOr(st.WeatherSummary, "未知"))
	}
	for _, ch := range targets {
		prompt := basePrompt
		if sgs, err := s.store.ListChannelSuggestionsForCity(ctx, ch, city.ID); err == nil && len(sgs) > 0 && sgs[0].MemberName != "" {
			prompt += fmt.Sprintf("（顺带一提，之前本群的 %s 推荐你来这里，可以顺口 cue 一下或回旋镖吐槽一句。）", sgs[0].MemberName)
		}
		disp.DispatchSystem(model.SystemTriggerEvent{ChannelID: ch, Kind: "travel", CreatorID: "travel", CreatedAt: now, Prompt: prompt})
	}
	st.LastProactiveAt = now
	_ = s.saveState(ctx, st)
}

const travelWildcardActiveWindow = 14 * 24 * time.Hour

func (s *Service) resolveProactiveChannels(ctx context.Context, configured []string, filter ChannelFilter, now ...time.Time) []model.ChannelID {
	chs, err := s.store.ListChannels(ctx)
	if err != nil {
		return nil
	}
	refNow := time.Now()
	if len(now) > 0 && !now[0].IsZero() {
		refNow = now[0]
	}
	wantAll, allowSet := false, make(map[string]bool, len(configured))
	for _, raw := range configured {
		if v := strings.TrimSpace(raw); v == "*" {
			wantAll = true
		} else if v != "" {
			allowSet[v] = true
		}
	}
	mo, hasMO := filter.(interface{ IsMentionOnly(model.ChannelID) bool })
	var out []model.ChannelID
	for _, c := range chs {
		if !c.ChannelID.IsGroup() || (filter != nil && !filter.ChannelAllowed(c.ChannelID)) || (hasMO && mo.IsMentionOnly(c.ChannelID)) {
			continue
		}
		explicit := allowSet[string(c.ChannelID)] || allowSet[c.ChannelID.NativeID()] || allowSet["group:"+c.ChannelID.NativeID()]
		if (!wantAll && !explicit) || (!c.MuteUntil.IsZero() && c.MuteUntil.After(refNow)) {
			continue
		}
		if wantAll && !explicit {
			lastActive := c.UpdatedAt
			if lastHuman, ok, lerr := s.store.LatestHumanMessageTime(ctx, c.ChannelID); lerr == nil && ok {
				lastActive = lastHuman
			}
			if !lastActive.IsZero() && refNow.Sub(lastActive) > travelWildcardActiveWindow {
				continue
			}
		}
		out = append(out, c.ChannelID)
	}
	return out
}

func hoursDur(h float64) time.Duration             { return time.Duration(h * float64(time.Hour)) }
func tzOffset(t time.Time, loc *time.Location) int { _, off := t.In(loc).Zone(); return off }
func emptyOr(s, fallback string) string            { return cmp.Or(strings.TrimSpace(s), fallback) }
func elapsedAtLeast(since, now time.Time, d time.Duration) bool {
	return since.IsZero() || now.Sub(since) >= d
}
func inQuietHours(hour, start, end int) bool {
	return start != end && ((start > end && (hour >= start || hour < end)) || (start < end && hour >= start && hour < end))
}

func compactPersonaHint(persona string) string {
	var kept []string
	total := 0
	for l := range strings.SplitSeq(strings.TrimSpace(persona), "\n") {
		if l = strings.TrimSpace(l); l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		if total += len([]rune(l)); total > 260 {
			break
		}
		kept = append(kept, l)
	}
	return strings.Join(kept, " ")
}

func cleanDiaryOutput(raw string) string {
	for part := range strings.SplitSeq(strings.ReplaceAll(strings.TrimSpace(raw), "\r\n", "\n"), "\n") {
		if p := strings.TrimSpace(part); p != "" {
			return util.ClipRunes(strings.Trim(p, `"'“”「」[] `), 80)
		}
	}
	return ""
}

func fallbackDiaryLine(st *model.TravelState, city model.TravelCity, kind string, localNow time.Time) string {
	switch kind {
	case "arrival":
		if st.WeatherSummary != "" {
			return fmt.Sprintf("刚落地%s，外面%s，先找地方把行李扔下喘口气", city.NameZH, st.WeatherSummary)
		}
		return fmt.Sprintf("刚到%s，折腾一路有点晕，先找口热饭吃", city.NameZH)
	case "departure":
		if nc, ok := CityByID(st.NextCityID); ok {
			return fmt.Sprintf("收拾完行李出发去%s，在候车/登机口边发呆边等", nc.NameZH)
		}
		return "准备出发去下一站，又在赶路摸鱼中"
	case "extreme_weather":
		return fmt.Sprintf("%s这天气有点离谱（%s），直接窝室内摆烂了", city.NameZH, st.WeatherSummary)
	}
	if h := localNow.Hour(); h < 11 {
		return fmt.Sprintf("在%s刚起，街边买杯喝的慢悠悠晃荡", city.NameZH)
	} else if h >= 20 {
		return fmt.Sprintf("%s天黑了，溜达完准备回去躺平刷手机", city.NameZH)
	}
	return fmt.Sprintf("在%s随便逛了逛，%s，顺手摸会儿鱼", city.NameZH, emptyOr(city.Vibe, "街上挺热闹"))
}

func formatHoursMins(mins int) string {
	if h, m := mins/60, mins%60; m == 0 {
		return fmt.Sprintf("%d小时", h)
	}
	return fmt.Sprintf("%d小时%d分", mins/60, mins%60)
}

func formatTimezoneDelta(now time.Time, groupLoc, cityLoc *time.Location) string {
	diffMin := (tzOffset(now, cityLoc) - tzOffset(now, groupLoc)) / 60
	if diffMin == 0 {
		return "与群里无时差"
	}
	sign := "快"
	if diffMin < 0 {
		sign, diffMin = "慢", -diffMin
	}
	return "比群里" + sign + formatHoursMins(diffMin)
}

func formatShortDuration(d time.Duration) string {
	if d <= 0 {
		return "即将到达"
	}
	if mins := int(d.Minutes()); mins < 60 {
		return fmt.Sprintf("%d分钟", mins)
	}
	return formatHoursMins(int(d.Minutes()))
}

func periodZH(h int) string {
	for i, lt := range [...]int{5, 8, 11, 13, 17, 19, 23} {
		if h < lt {
			return [...]string{"凌晨", "清晨", "上午", "中午", "下午", "傍晚", "晚上"}[i]
		}
	}
	return "深夜"
}
