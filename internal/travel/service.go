package travel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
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

type (
	Dispatcher interface {
		DispatchSystem(ev model.SystemTriggerEvent)
	}
	ChannelFilter interface{ ChannelAllowed(ch model.ChannelID) bool }
	// BotPresenceInfo exposes lock-free local circadian clock, jet lag, and transit presence to Room PolicyEnv.
	BotPresenceInfo struct {
		LocalHour     int
		Sleeping      bool
		InTransit     bool
		InFlight      bool
		JetLagHours   int
		TransportMode string
		OK            bool
	}
	// Service manages the global world-travel state machine, weather sync, Stay Arc, micro-diary, suggestions, and PNG visuals.
	Service struct {
		store                                    *store.Store
		hub                                      *infer.Hub
		log                                      *slog.Logger
		httpCli                                  *netutil.ClientBox
		mu                                       sync.RWMutex
		cfg                                      config.TravelConfig
		groupLoc                                 *time.Location
		personaHint, fontPath, weatherURL, fxURL string // weatherURL & fxURL overridable for unit tests
		fxCache                                  *fxRateCache
		guideLookup                              CityGuideLookup
		dispatcher                               Dispatcher
		chanFilter                               ChannelFilter
		proactiveStagger                         time.Duration // optional override for tests; 0 uses default 15..35s stagger
		cachedState                              atomic.Pointer[model.TravelState] // lock-free clock state for Room PolicyEnv
	}
	statusView struct {
		st                   *model.TravelState
		cur, next            model.TravelCity
		stay                 *TravelStayProfile
		curLoc               *time.Location
		localNow, etaTime    time.Time
		destLabel, tzDelta   string
		stayDay, totalDays   int
		daysRoad, jetLagHrs  int
	}
)

// NewService constructs a world-travel Service.
func NewService(st *store.Store, hub *infer.Hub, cfg config.TravelConfig, groupLoc *time.Location, personaText, fontPath string, allowHosts []string, logger *slog.Logger) *Service {
	s := &Service{
		store: st, hub: hub, log: cmp.Or(logger, slog.Default()), cfg: cfg,
		httpCli:  netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 10 * time.Second, AllowHosts: allowHosts}),
		groupLoc: cmp.Or(groupLoc, time.UTC), personaHint: compactPersonaHint(personaText), fontPath: fontPath,
	}
	if st != nil {
		if existing, err := st.GetTravelState(context.Background()); err == nil {
			s.setCachedState(existing)
		}
	}
	return s
}
func (s *Service) SetHooks(disp Dispatcher, filter ChannelFilter) {
	s.mu.Lock()
	s.dispatcher, s.chanFilter = disp, filter
	s.mu.Unlock()
}
func (s *Service) SetGuideLookup(g CityGuideLookup) {
	s.mu.Lock()
	s.guideLookup = g
	s.mu.Unlock()
}
func (s *Service) UpdateConfig(cfg config.TravelConfig, groupLoc *time.Location, personaText, fontPath string, allowHosts []string) {
	s.httpCli.UpdateAllowHosts(allowHosts)
	s.mu.Lock()
	s.cfg, s.personaHint, s.groupLoc, s.fontPath = cfg, compactPersonaHint(personaText), cmp.Or(groupLoc, s.groupLoc), cmp.Or(fontPath, s.fontPath)
	s.mu.Unlock()
}
func (s *Service) Enabled() bool {
	if s == nil {
		return false
	}
	cfg, _, _, _, _, _ := s.snapshotConfig()
	return cfg.Enabled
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
	if city, ok := CityByID(st.CurrentCityID); ok {
		return st, city, nil
	}
	return nil, model.TravelCity{}, fmt.Errorf("travel: unknown current city %q", st.CurrentCityID)
}

// BotPresence returns local hour, jet-lag-aware sleep status, transit/flight status, and jet-lag hours lock-free.
func (s *Service) BotPresence(now time.Time) BotPresenceInfo {
	if st := s.cachedState.Load(); s.Enabled() && st != nil {
		if city, found := CityByID(st.CurrentCityID); found {
			loc := loadCityLocation(city.Timezone)
			lt := now.In(loc)
			minOfDay := lt.Hour()*60 + lt.Minute()
			sleepStart, sleepEnd := 60, 450 // default 01:00..07:30 local
			jl := jetLagDeltaHours(st, city, now)
			if absInt(jl) >= 5 && !st.ArrivedAt.IsZero() {
				decay := max(0.0, 1.0-now.Sub(st.ArrivedAt).Hours()/48.0)
				shift := int(math.Round(max(-120.0, min(120.0, float64(jl)*18.0*decay))))
				sleepStart = modMin(sleepStart + shift)
				sleepEnd = modMin(sleepEnd + shift)
			}
			sleeping := inMinuteRange(minOfDay, sleepStart, sleepEnd)
			inTransit := st.Status == "in_transit"
			return BotPresenceInfo{
				LocalHour:     lt.Hour(),
				Sleeping:      sleeping,
				InTransit:     inTransit,
				InFlight:      inTransit && (st.TransportMode == "" || st.TransportMode == "flight"),
				JetLagHours:   jl,
				TransportMode: st.TransportMode,
				OK:            true,
			}
		}
	}
	return BotPresenceInfo{}
}

// BotClock returns local hour, sleeping status, and transit status lock-free.
func (s *Service) BotClock(now time.Time) (localHour int, sleeping, inTransit, ok bool) {
	p := s.BotPresence(now)
	return p.LocalHour, p.Sleeping, p.InTransit, p.OK
}

// CurrentCityKeywords returns lock-free lowercase keywords for the current (or destination) city and country.
func (s *Service) CurrentCityKeywords() []string {
	st := s.cachedState.Load()
	if !s.Enabled() || st == nil {
		return nil
	}
	var out []string
	add := func(v string) {
		if t := strings.ToLower(strings.TrimSpace(v)); len([]rune(t)) >= 2 {
			out = append(out, t)
		}
	}
	if city, ok := CityByID(st.CurrentCityID); ok {
		add(city.NameZH)
		add(city.Name)
		add(city.CountryZH)
	}
	if st.Status == "in_transit" && st.NextCityID != "" {
		if nc, ok := CityByID(st.NextCityID); ok {
			add(nc.NameZH)
			add(nc.Name)
		}
	}
	return out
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
	st := &model.TravelState{StartedAt: now, UpdatedAt: now, WeatherCode: -1, PrevWeatherCode: -1}
	s.applyArrival(ctx, st, model.TravelCity{}, home, "", 0, cfg, now)
	return st, s.saveState(ctx, st)
}

func (s *Service) applyArrival(ctx context.Context, st *model.TravelState, from, to model.TravelCity, mode string, distKm float64, cfg config.TravelConfig, now time.Time) {
	minD := cmp.Or(max(cfg.StayMinDays, 0), 3)
	maxD := max(cfg.StayMaxDays, minD)
	stayDays := minD + rand.IntN(maxD-minD+1)
	isHomeReturn := from.ID != "" && from.ID != to.ID && strings.EqualFold(strings.TrimSpace(cfg.HomeCity), strings.TrimSpace(to.ID))
	if isHomeReturn {
		stayDays = min(max(2, minD-1), maxD)
	}
	if from.ID != "" && from.ID != to.ID {
		st.PrevTZOffsetSec = tzOffset(now, loadCityLocation(from.Timezone))
	} else if st.PrevTZOffsetSec == 0 {
		st.PrevTZOffsetSec = tzOffset(now, loadCityLocation(to.Timezone))
	}
	st.Status, st.CurrentCityID, st.NextCityID, st.TransportMode = "staying", to.ID, "", mode
	st.ArrivedAt, st.DepartAt, st.TransitETA = now, ScheduleDeparture(now, stayDays, to), time.Time{}
	st.WeatherSummary, st.WeatherCode, st.WeatherTempC, st.WeatherHumidity = "", -1, 0, 0
	st.WeatherTempMaxC, st.WeatherTempMinC, st.SunriseLocal, st.SunsetLocal = 0, 0, "", ""
	st.PrevWeatherCode, st.PrevWeatherTempC, st.RainStreak = -1, 0, 0
	st.WeatherUpdatedAt, st.NextJournalAt, st.StayJSON = time.Time{}, time.Time{}, ""
	st.PendingArrivalPost = from.ID != "" && from.ID != to.ID
	if from.ID != to.ID {
		st.LegCount++
		st.TotalDistanceKm += distKm
		if isHomeReturn {
			st.TripsSinceHome = 0
		} else if from.ID != "" {
			st.TripsSinceHome++
		}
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
		if hl := s.distillVisitHighlight(ctx, from, st.ArrivedAt); hl != "" {
			_ = s.store.UpdateLatestTravelVisitHighlight(ctx, from.ID, hl)
		}
		_ = s.store.UpdateLatestTravelVisitDeparture(ctx, from.ID, now)
		_ = s.store.MarkTravelErrandsVisited(ctx, from.ID, now)
	}
	st.Status, st.NextCityID, st.TransportMode, st.DepartAt, st.TransitETA = "in_transit", to.ID, mode, now, now.Add(dur)
	st.PendingArrivalPost = false
	st.NextJournalAt = time.Time{}
	_ = s.store.MarkTravelSuggestionsByCity(ctx, to.ID, "pending", "selected", time.Time{})
}

// Tick advances the travel state machine, refreshes weather, builds Stay Arc, writes micro-diaries, and dispatches milestones.
func (s *Service) Tick(ctx context.Context, now time.Time) error {
	if !s.Enabled() {
		return nil
	}
	st, curCity, err := s.currentStateCity(ctx, now)
	if err != nil {
		return err
	}
	cfg, _, _, _, _, _ := s.snapshotConfig()
	var journalKind, extremeAlert string
	var weatherShifted bool

	if st.Status == "in_transit" && !st.TransitETA.IsZero() && !now.Before(st.TransitETA) {
		nextCity, ok := CityByID(st.NextCityID)
		if !ok {
			nextCity = s.pickNextCity(ctx, st, curCity, cfg, now)
		}
		_, _, distKm := EstimateTransit(curCity, nextCity)
		s.applyArrival(ctx, st, curCity, nextCity, st.TransportMode, distKm, cfg, now)
		curCity, journalKind = nextCity, "arrival"
		s.log.Info("travel arrived", "city", nextCity.NameZH, "country", nextCity.CountryZH, "leg", st.LegCount, "dist_km", distKm)
	} else if st.Status == "staying" && !st.DepartAt.IsZero() && !now.Before(st.DepartAt) {
		if nextCity := s.pickNextCity(ctx, st, curCity, cfg, now); nextCity.ID != "" && nextCity.ID != curCity.ID {
			mode, dur, _ := EstimateTransit(curCity, nextCity)
			s.applyDeparture(ctx, st, curCity, nextCity, mode, dur, now)
			journalKind = "departure"
			s.log.Info("travel departed", "from", curCity.NameZH, "to", nextCity.NameZH, "mode", mode, "eta", st.TransitETA.Format(time.RFC3339))
		}
	}

	if st.Status == "staying" && elapsedAtLeast(st.WeatherUpdatedAt, now, hoursDur(cfg.WeatherIntervalHours)) {
		if w, shifted, werr := s.refreshWeatherLocked(ctx, st, curCity, now); werr == nil && w != nil {
			weatherShifted = shifted
			if w.Extreme && !st.PendingArrivalPost {
				extremeAlert = w.ExtremeReason
			}
		}
	}
	if st.Status == "staying" {
		s.ensureStayProfile(ctx, st, curCity, now)
	}

	if journalKind == "" {
		switch st.Status {
		case "in_transit":
			// Only write a mid-journey transit note on trips >= 4h while well underway.
			if totalDur := st.TransitETA.Sub(st.DepartAt); totalDur >= 4*time.Hour &&
				now.Sub(st.DepartAt) >= 2*time.Hour+30*time.Minute &&
				st.TransitETA.Sub(now) >= time.Hour &&
				elapsedAtLeast(st.LastJournalAt, now, max(4*time.Hour, hoursDur(cfg.JournalIntervalHours))) {
				journalKind = "transit"
			}
		default:
			localNow := now.In(loadCityLocation(curCity.Timezone))
			h := localNow.Hour()
			if extremeAlert != "" && elapsedAtLeast(st.LastJournalAt, now, 2*time.Hour) {
				journalKind = "extreme_weather"
			} else if h < 1 || h >= 8 {
				due := (!st.NextJournalAt.IsZero() && !now.Before(st.NextJournalAt)) ||
					(st.NextJournalAt.IsZero() && elapsedAtLeast(st.LastJournalAt, now, hoursDur(cfg.JournalIntervalHours)))
				preDepartEve := !st.DepartAt.IsZero() && st.DepartAt.Sub(now) > 2*time.Hour && st.DepartAt.Sub(now) <= 13*time.Hour && h >= 19
				earlyEvent := (weatherShifted || preDepartEve) && elapsedAtLeast(st.LastJournalAt, now, 2*time.Hour)
				if due || earlyEvent {
					journalKind = "diary"
				}
			}
		}
	}
	if journalKind != "" {
		_, _ = s.writeJournal(ctx, st, curCity, journalKind, now)
	}

	// Dispatch pending arrival (including arrivals delayed across quiet hours) or extreme weather alert.
	if st.Status == "staying" && st.PendingArrivalPost {
		if now.Sub(st.ArrivedAt) > 18*time.Hour {
			st.PendingArrivalPost = false
		} else if dispatched, quietBlocked := s.maybeDispatchProactive(ctx, st, curCity, "arrival", "", now); dispatched || !quietBlocked {
			st.PendingArrivalPost = false
		}
	} else if extremeAlert != "" {
		_, _ = s.maybeDispatchProactive(ctx, st, curCity, "extreme_weather", extremeAlert, now)
	}

	return s.saveState(ctx, st)
}

// RefreshWeatherNow forces an immediate Open-Meteo refresh for the current city.
func (s *Service) RefreshWeatherNow(ctx context.Context) (*WeatherInfo, error) {
	now := time.Now()
	st, city, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, err
	}
	w, _, err := s.refreshWeatherLocked(ctx, st, city, now)
	if err != nil {
		return nil, err
	}
	return w, s.saveState(ctx, st)
}

func (s *Service) refreshWeatherLocked(ctx context.Context, st *model.TravelState, city model.TravelCity, now time.Time) (*WeatherInfo, bool, error) {
	_, _, _, _, cli, baseURL := s.snapshotConfig()
	wCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	w, err := FetchWeather(wCtx, cli, baseURL, city.Lat, city.Lon)
	if err != nil {
		s.log.Warn("travel weather refresh failed", "city", city.NameZH, "err", err)
		return nil, false, err
	}
	if st.WeatherCode >= 0 {
		st.PrevWeatherCode, st.PrevWeatherTempC = st.WeatherCode, st.WeatherTempC
	}
	st.WeatherSummary, st.WeatherCode, st.WeatherTempC = w.Summary, w.Code, w.TempC
	st.WeatherHumidity, st.WeatherTempMaxC, st.WeatherTempMinC = w.Humidity, w.TempMaxC, w.TempMinC
	if w.Sunrise != "" {
		st.SunriseLocal = w.Sunrise
	}
	if w.Sunset != "" {
		st.SunsetLocal = w.Sunset
	}
	if IsRainyWeatherCode(w.Code) {
		st.RainStreak++
	} else {
		st.RainStreak = 0
	}
	st.WeatherUpdatedAt = now
	_, significant := WeatherDeltaHint(st)
	return w, significant, nil
}

// TriggerDiaryNow immediately writes a new micro-diary entry using the configured model.
func (s *Service) TriggerDiaryNow(ctx context.Context) (*model.TravelJournalEntry, error) {
	now := time.Now()
	st, city, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, err
	}
	kind := "diary"
	if st.Status == "in_transit" {
		kind = "transit"
	} else {
		s.ensureStayProfile(ctx, st, city, now)
	}
	entry, err := s.writeJournal(ctx, st, city, kind, now)
	if err != nil {
		return nil, err
	}
	_ = s.saveState(ctx, st)
	return entry, nil
}

// ForceTravel moves the bot to a target city immediately (instant=true) or starts transit now.
func (s *Service) ForceTravel(ctx context.Context, query string, instant bool) (*model.TravelState, model.TravelCity, error) {
	target, ok := FindCity(query)
	if !ok {
		return nil, model.TravelCity{}, fmt.Errorf("travel: city %q not found in global atlas", query)
	}
	now := time.Now()
	st, cur, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, model.TravelCity{}, err
	}
	mode, dur, distKm := EstimateTransit(cur, target)
	cfg, _, _, _, _, _ := s.snapshotConfig()
	kind, jCity := "departure", cur
	if instant {
		if cur.ID != "" && cur.ID != target.ID {
			if hl := s.distillVisitHighlight(ctx, cur, st.ArrivedAt); hl != "" {
				_ = s.store.UpdateLatestTravelVisitHighlight(ctx, cur.ID, hl)
			}
			_ = s.store.UpdateLatestTravelVisitDeparture(ctx, cur.ID, now)
			_ = s.store.MarkTravelErrandsVisited(ctx, cur.ID, now)
		}
		s.applyArrival(ctx, st, cur, target, mode, distKm, cfg, now)
		_, _, _ = s.refreshWeatherLocked(ctx, st, target, now)
		s.ensureStayProfile(ctx, st, target, now)
		st.PendingArrivalPost = false // manual admin jump should not unexpectedly blast all groups
		kind, jCity = "arrival", target
	} else {
		s.applyDeparture(ctx, st, cur, target, mode, dur, now)
	}
	_, _ = s.writeJournal(ctx, st, jCity, kind, now)
	return st, target, s.saveState(ctx, st)
}

// SuggestNext records a channel-scoped member suggestion for the next destination
// (or automatically records a current-city errand when suggesting the current city with a note).
func (s *Service) SuggestNext(ctx context.Context, ch model.ChannelID, memberID, memberName, query, note string) (*model.TravelSuggestion, model.TravelCity, error) {
	if cfg, _, _, _, _, _ := s.snapshotConfig(); !cfg.AllowSuggestions {
		return nil, model.TravelCity{}, errors.New("travel: destination suggestions are currently disabled")
	}
	city, ok := FindCity(query)
	if !ok {
		return nil, model.TravelCity{}, fmt.Errorf("未在城市图谱中找到 %q（可尝试具体城市名如 东京/里斯本/雷克雅未克/纽约）", query)
	}
	note = util.ClipRunes(strings.TrimSpace(note), 60)
	if st, err := s.EnsureState(ctx, time.Now()); err == nil && st != nil && st.CurrentCityID == city.ID && st.Status == "staying" {
		if note != "" {
			sg, err := s.recordErrand(ctx, ch, memberID, memberName, city, note)
			return sg, city, err
		}
		return nil, city, fmt.Errorf("现在人就在 %s 呢，换个下一站吧（或者告诉我顺路想让我在这里看/吃点啥）", city.NameZH)
	}
	sg := &model.TravelSuggestion{
		ChannelID: ch, MemberID: memberID, MemberName: strings.TrimSpace(memberName),
		CityID: city.ID, CityName: city.NameZH, Kind: "next_city", Note: note, Status: "pending", CreatedAt: time.Now(),
	}
	return sg, city, s.store.AddTravelSuggestion(ctx, sg)
}

// AddErrand records a strictly channel-scoped local errand/request for the current (or destination) city.
func (s *Service) AddErrand(ctx context.Context, ch model.ChannelID, memberID, memberName, note string) (*model.TravelSuggestion, model.TravelCity, error) {
	if cfg, _, _, _, _, _ := s.snapshotConfig(); !cfg.AllowSuggestions {
		return nil, model.TravelCity{}, errors.New("travel: destination suggestions are currently disabled")
	}
	note = util.ClipRunes(strings.TrimSpace(note), 60)
	if note == "" {
		return nil, model.TravelCity{}, errors.New("需要说明具体想让我顺路看或吃什么")
	}
	st, cur, err := s.currentStateCity(ctx, time.Now())
	if err != nil {
		return nil, model.TravelCity{}, err
	}
	target := cur
	if st.Status == "in_transit" {
		if nc, ok := CityByID(st.NextCityID); ok {
			target = nc
		}
	}
	sg, err := s.recordErrand(ctx, ch, memberID, memberName, target, note)
	return sg, target, err
}

func (s *Service) recordErrand(ctx context.Context, ch model.ChannelID, memberID, memberName string, city model.TravelCity, note string) (*model.TravelSuggestion, error) {
	sg := &model.TravelSuggestion{
		ChannelID: ch, MemberID: memberID, MemberName: strings.TrimSpace(memberName),
		CityID: city.ID, CityName: city.NameZH, Kind: "errand", Note: note, Status: "pending", CreatedAt: time.Now(),
	}
	return sg, s.store.AddTravelSuggestion(ctx, sg)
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
	stayDay := max(int(now.Sub(st.ArrivedAt).Hours()/24)+1, 1)
	totalDays := stayDay
	if !st.DepartAt.IsZero() && st.DepartAt.After(st.ArrivedAt) {
		totalDays = max(stayDay, int(math.Round(st.DepartAt.Sub(st.ArrivedAt).Hours()/24)))
	}
	v := &statusView{
		st: st, cur: cur, stay: parseStayProfile(st.StayJSON), curLoc: curLoc, localNow: now.In(curLoc),
		etaTime: st.TransitETA.In(curLoc), destLabel: st.NextCityID, tzDelta: formatTimezoneDelta(now, groupLoc, curLoc),
		stayDay: stayDay, totalDays: totalDays, daysRoad: max(int(now.Sub(st.StartedAt).Hours()/24)+1, 1),
		jetLagHrs: jetLagDeltaHours(st, cur, now),
	}
	if nc, ok := CityByID(st.NextCityID); st.Status == "in_transit" && ok {
		v.next, v.destLabel, v.etaTime = nc, nc.CountryZH+"·"+nc.NameZH, st.TransitETA.In(loadCityLocation(nc.Timezone))
	}
	return v, nil
}

func (s *Service) channelHint(ctx context.Context, ch model.ChannelID, cityID string, proactive bool) string {
	if ch == "" || cityID == "" {
		return ""
	}
	sgs, err := s.store.ListChannelSuggestionsForCity(ctx, ch, cityID)
	if err != nil || len(sgs) == 0 {
		return ""
	}
	var nextCitySg, errandSg *model.TravelSuggestion
	for i := range sgs {
		sg := &sgs[i]
		if sg.MemberName == "" {
			continue
		}
		if sg.Kind == "errand" && sg.Status == "pending" && errandSg == nil {
			errandSg = sg
		} else if sg.Kind != "errand" && nextCitySg == nil {
			nextCitySg = sg
		}
	}
	if proactive {
		if nextCitySg == nil {
			return ""
		}
		if nextCitySg.Note != "" {
			return fmt.Sprintf("（顺带一提，之前本群的 %s 推荐你来这里，理由是“%s”，可以顺口 cue 一下或回旋镖吐槽一句。）", nextCitySg.MemberName, nextCitySg.Note)
		}
		return fmt.Sprintf("（顺带一提，之前本群的 %s 推荐你来这里，可以顺口 cue 一下或回旋镖吐槽一句。）", nextCitySg.MemberName)
	}
	var b strings.Builder
	if errandSg != nil {
		fmt.Fprintf(&b, "本群小托付: %s 让你在本地顺路看看/试试「%s」\n", errandSg.MemberName, errandSg.Note)
	}
	if nextCitySg != nil {
		if nextCitySg.Note != "" {
			fmt.Fprintf(&b, "彩蛋: 本群群友 %s 之前推荐来这里（理由: %s）\n", nextCitySg.MemberName, nextCitySg.Note)
		} else {
			fmt.Fprintf(&b, "彩蛋: 本群群友 %s 之前推荐来这里\n", nextCitySg.MemberName)
		}
	}
	return b.String()
}

func (s *Service) writeRecentJournal(ctx context.Context, b *strings.Builder, limit int, header string) {
	if entries, err := s.store.ListTravelJournal(ctx, limit); err == nil && len(entries) > 0 {
		b.WriteString(header)
		for _, e := range entries {
			fmt.Fprintf(b, "- [%s %s] %s\n", e.CityName, e.LocalTime, e.Content)
		}
	}
}

// SnapshotForChannel formats the KV-cache-friendly, anchor-based [Current Journey] section frozen ONCE per segment into [msg 1].
func (s *Service) SnapshotForChannel(ctx context.Context, ch model.ChannelID, now time.Time, groupLoc *time.Location) string {
	if !s.Enabled() {
		return ""
	}
	v, err := s.buildStatusView(ctx, now, groupLoc)
	if err != nil {
		return ""
	}
	var b strings.Builder
	hintCityID := v.cur.ID
	if v.st.Status == "in_transit" {
		hintCityID = v.next.ID
		destDelta := v.tzDelta
		if v.next.Timezone != "" {
			destDelta = formatTimezoneDelta(now, groupLoc, loadCityLocation(v.next.Timezone))
		}
		code, _, _ := TransitCode(v.cur, v.next, v.st.TransportMode, v.st.LegCount+1)
		fmt.Fprintf(&b, "状态: 正在从 %s·%s 乘坐%s(%s)前往 %s（预计目的地时间 %s 到达，目的地%s）\n",
			v.cur.CountryZH, v.cur.NameZH, transportModeZH(v.st.TransportMode), code, v.destLabel,
			v.etaTime.Format("01-02 15:04"), destDelta)
	} else {
		fxPart := ""
		if v.stay != nil && v.stay.LocalFX != "" {
			fxPart = "，" + v.stay.LocalFX
		}
		fmt.Fprintf(&b, "位置: %s·%s (%s%s，%s，%s) | 停留第%d/%d天\n",
			v.cur.CountryZH, v.cur.NameZH, v.cur.Currency, fxPart, v.tzDelta,
			LocalSeasonZH(v.cur.Lat, v.localNow.Month()), v.stayDay, v.totalDays)
		var meta []string
		if v.stay != nil && v.stay.BaseArea != "" {
			meta = append(meta, "落脚: "+v.stay.BaseArea)
		}
		if v.st.WeatherSummary != "" {
			wLine := "天气: " + v.st.WeatherSummary
			if v.st.SunsetLocal != "" {
				wLine += " 日落" + v.st.SunsetLocal
			}
			meta = append(meta, wLine)
		}
		if len(meta) > 0 {
			b.WriteString(strings.Join(meta, " | ") + "\n")
		}
		if absInt(v.jetLagHrs) >= 5 {
			fmt.Fprintf(&b, "体征: 刚跨%d个时区，轻微倒时差中\n", absInt(v.jetLagHrs))
		}
	}
	if mood := deriveDailyMoodHint(v, now); mood != "" {
		fmt.Fprintf(&b, "今日氛围: %s\n", mood)
	}
	if entries, err := s.store.ListTravelJournal(ctx, 1); err == nil && len(entries) > 0 && entries[0].Content != "" {
		noteLine := entries[0].Content
		if v.stay != nil && v.stay.CarryStatus != "" && v.st.Status == "staying" {
			noteLine = v.stay.CarryStatus + "；" + noteLine
		}
		fmt.Fprintf(&b, "近况: %s\n", util.ClipRunes(noteLine, 72))
	}
	b.WriteString(s.channelHint(ctx, ch, hintCityID, false))
	b.WriteString("（作自然生活底色：平时不刻意汇报，但群友聊到天气/下雨/作息/吃喝/汇率/当地城市等自然擦边话题时，可顺嘴带半句当下体感；结合消息时间与时差自算当地时刻；被问近况可调 travel(action=\"status\")）")
	return b.String()
}

func deriveDailyMoodHint(v *statusView, now time.Time) string {
	if v == nil || v.st == nil {
		return ""
	}
	if v.st.Status == "in_transit" {
		if v.st.TransportMode == "train" || v.st.TransportMode == "ferry" {
			return "在途靠窗看风景听歌，节奏慢悠悠的"
		}
		return "航班在途信号时断时续，有点困懒得打长字"
	}
	switch {
	case v.st.RainStreak >= 2:
		return "连着下雨窝在室内，有点犯懒犯闷"
	case absInt(v.jetLagHrs) >= 5:
		return "刚跨大时区轻微倒时差，有点迷糊"
	case v.stayDay == 1:
		return "刚落地新城市，新鲜劲还在"
	case !v.st.DepartAt.IsZero() && v.st.DepartAt.Sub(now) > 0 && v.st.DepartAt.Sub(now) <= 16*time.Hour:
		return "快收拾行李去下一站了，有点临行懒散感"
	case v.localNow.Hour() >= 23 || v.localNow.Hour() < 7:
		return "当地深夜犯困中，说话更简短慵懒"
	case v.st.WeatherSummary != "" && v.st.WeatherTempC <= 3:
		return "外面冷得不想动弹，只想窝着摸鱼"
	case v.st.WeatherTempC >= 33:
		return "外面热得发晕，只想吹空调摆烂"
	default:
		return ""
	}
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
		code, seat, gate := TransitCode(v.cur, v.next, v.st.TransportMode, v.st.LegCount+1)
		fromPt, toPt := v.cur.CountryZH+"·"+v.cur.NameZH, v.destLabel
		if v.st.TransportMode == "train" {
			fromPt += " (" + RailStationLabel(v.cur) + ")"
			toPt += " (" + RailStationLabel(v.next) + ")"
		} else if v.cur.AirportCode != "" && v.next.AirportCode != "" {
			fromPt += " (" + v.cur.AirportCode + ")"
			toPt += " (" + v.next.AirportCode + ")"
		}
		fmt.Fprintf(&b, "当前状态: 移动中（%s %s · %s · %s）\n出发地: %s\n目的地: %s\n预计到达(目的地时间): %s（剩余约 %s）\n",
			transportModeZH(v.st.TransportMode), code, seat, gate, fromPt, toPt,
			v.etaTime.Format("01-02 15:04"), formatShortDuration(time.Until(v.st.TransitETA)))
	} else {
		fmt.Fprintf(&b, "当前位置: %s·%s (%s / %s)\n当地时间: %s %s %s (%s，%s)\n当前状态: 停留第 %d/%d 天（预计 %s 前往下一站）\n",
			v.cur.CountryZH, v.cur.NameZH, v.cur.Name, v.cur.AirportCode,
			v.localNow.Format("2006-01-02 15:04"), weekdayZH(v.localNow.Weekday()), periodZH(v.localNow.Hour()),
			v.tzDelta, LocalSeasonZH(v.cur.Lat, v.localNow.Month()),
			v.stayDay, v.totalDays, v.st.DepartAt.In(v.curLoc).Format("01-02 15:04"))
		wStr := emptyOr(v.st.WeatherSummary, "暂未同步")
		if dl := DaylightCue(v.localNow, v.st.SunriseLocal, v.st.SunsetLocal); dl != "" {
			wStr += " | " + dl
		}
		if delta, _ := WeatherDeltaHint(v.st); delta != "" {
			wStr += "（" + delta + "）"
		}
		fmt.Fprintf(&b, "当地天气: %s\n", wStr)
		if v.stay != nil {
			if v.stay.BaseArea != "" {
				fmt.Fprintf(&b, "落脚片区: %s\n", v.stay.BaseArea)
			}
			if v.stay.LocalFX != "" {
				fmt.Fprintf(&b, "参考汇率: %s\n", v.stay.LocalFX)
			}
			if plan := v.stay.dayPlanFor(v.stayDay); plan != "" {
				fmt.Fprintf(&b, "今日松散打算: %s\n", plan)
			}
			if v.stay.CarryStatus != "" {
				fmt.Fprintf(&b, "当前微状态: %s\n", v.stay.CarryStatus)
			}
		}
		if absInt(v.jetLagHrs) >= 5 {
			fmt.Fprintf(&b, "时差体感: 刚跨 %d 个时区，轻微倒时差中\n", absInt(v.jetLagHrs))
		}
	}
	fmt.Fprintf(&b, "旅途统计: 已旅行 %d 天 | 足迹 %d 城 / %d 国 | 累计里程 %.0f km\n", v.daysRoad, citiesCnt, countriesCnt, v.st.TotalDistanceKm)
	b.WriteString(s.channelHint(ctx, ch, v.cur.ID, false))
	s.writeRecentJournal(ctx, &b, 5, "\n最近旅行随手记:\n")
	if pending, err := s.store.ListTravelSuggestions(ctx, "pending", 8); err == nil && len(pending) > 0 {
		seen, names := make(map[string]bool, len(pending)), make([]string, 0, len(pending))
		for _, sg := range pending {
			if !seen[sg.CityID] {
				seen[sg.CityID] = true
				name := sg.CityName
				if sg.ChannelID == ch && sg.MemberName != "" {
					name += "(" + sg.MemberName + "推荐)"
				}
				names = append(names, name)
			}
		}
		fmt.Fprintf(&b, "\n心愿单候选站: %s\n", strings.Join(names, "、"))
	}
	return strings.TrimSpace(b.String()), nil
}

// HistorySummary formats visited cities and personal highlights for `travel(action="history")`.
func (s *Service) HistorySummary(ctx context.Context, limit int) (string, error) {
	if limit <= 0 || limit > 30 {
		limit = 15
	}
	visits, err := s.store.ListTravelVisits(ctx, limit, false)
	if err != nil || len(visits) == 0 {
		return "还没有记录到任何旅行足迹。", err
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
		hl := ""
		if strings.TrimSpace(v.Highlight) != "" {
			hl = "｜印象：" + v.Highlight
		}
		fmt.Fprintf(&b, "%d. %s·%s — %s 抵达%s%s\n", i+1, v.Country, v.CityName, v.ArrivedAt.Format("2006-01-02"), leg, hl)
	}
	return strings.TrimSpace(b.String()), nil
}

func partitionCities(xs []model.TravelCity, pred func(model.TravelCity) bool) (yes, no []model.TravelCity) {
	for _, c := range xs {
		if pred(c) {
			yes = append(yes, c)
		} else {
			no = append(no, c)
		}
	}
	return
}

func (s *Service) pickNextCity(ctx context.Context, st *model.TravelState, current model.TravelCity, cfg config.TravelConfig, now time.Time) model.TravelCity {
	if sgs, err := s.store.ListTravelSuggestions(ctx, "pending", 20); err == nil && len(sgs) > 0 && rand.Float64() < 0.78 {
		for _, sg := range sgs {
			if c, ok := CityByID(sg.CityID); ok && c.ID != current.ID {
				return c
			}
		}
	}
	// Periodically return home to rest after an extended multi-city stretch.
	if home, ok := FindCity(cfg.HomeCity); ok && home.ID != current.ID && st != nil {
		if (st.TripsSinceHome >= 8 && rand.Float64() < 0.70) || (st.TripsSinceHome >= 5 && rand.Float64() < 0.30) {
			return home
		}
	}
	visited := map[string]bool{current.ID: true}
	var recentRegionRun int
	if visits, err := s.store.ListTravelVisits(ctx, 40, false); err == nil {
		for i, v := range visits {
			visited[v.CityID] = true
			if i < 5 {
				if vc, ok := CityByID(v.CityID); ok && vc.Region == current.Region {
					recentRegionRun++
				} else if i > 0 {
					break
				}
			}
		}
	}
	other, _ := partitionCities(builtinCities, func(c model.TravelCity) bool { return c.ID != current.ID })
	if len(other) == 0 {
		return current
	}
	if unvisited, _ := partitionCities(other, func(c model.TravelCity) bool { return !visited[c.ID] }); len(unvisited) > 0 {
		other = unvisited
	}
	if strings.EqualFold(strings.TrimSpace(cfg.RouteStyle), "wander") {
		return other[rand.IntN(len(other))]
	}
	// Weighted realistic selection: regional continuity + rail/short-hop preference + seasonal suitability.
	month := now.Month()
	weights := make([]float64, len(other))
	totalW := 0.0
	for i, c := range other {
		dist := HaversineKm(current.Lat, current.Lon, c.Lat, c.Lon)
		var geoW float64
		switch {
		case c.Region == current.Region && dist <= 1200:
			geoW = 4.0
		case c.Region == current.Region && dist <= 3200:
			geoW = 2.4
		case dist <= 3800:
			geoW = 1.4
		case dist <= 6000:
			geoW = 0.75
		default:
			geoW = 0.30
		}
		if recentRegionRun >= 3 {
			if c.Region == current.Region {
				geoW *= 0.35
			} else {
				geoW *= 2.2
			}
		}
		w := geoW * SeasonWeight(c, month)
		weights[i] = w
		totalW += w
	}
	if totalW <= 0 {
		return other[rand.IntN(len(other))]
	}
	r := rand.Float64() * totalW
	for i, w := range weights {
		if r -= w; r <= 0 {
			return other[i]
		}
	}
	return other[len(other)-1]
}

const journalBasePrompt = `你是正在独自旅居摸鱼中的角色，用第一人称写一条极短的私人随手记（18~58字，口语、接地气、有具体生活体感）。
要求：
1. 绝不要写旅游攻略、百科科普或鸡汤感叹（禁止“风景如画”“推荐打卡”“令人流连忘返”）。
2. 优先从给定的真实细节切入（落脚片区、日出日落早晚、天气突变、星期几、汇率物价、临行打包、轻微倒时差或延续前文的随身小事）；也可偶尔写宅着发呆、小插曲、走错路、逛小店、听路人闲聊；严禁套用“几点出门+买小吃+报多少钱”的固定模板。
3. 不加引号、不加日期前缀、不加标签、不提及任何具体人名或群聊，只输出这一句正文。
4. 像真实普通人一样自然记录体感，绝不要硬凑外貌或种族谐音梗（如尾巴、鱼鳍、鱼干等）。
5. 严格使用纯简体中文口语，禁止夹杂英文普通单词（如 coffee、market、train 等，全部用自然中文表达）。
6. 可选：仅当这条随手记产生了可延续1~2天的随身小状态（如买了把透明伞/脚走酸/倒时差缓过来了/行李快超重），才在末尾另起一行附 [[state: 14字以内新状态]]；没有变化就只输出正文。`

const transitJournalPrompt = `你是正在旅途交通工具上的角色，用第一人称写一条极短的在途随手记（18~52字，纯简体中文口语，不加引号和前缀）。
要求：
1. 严格符合当前交通工具场景（航班机舱/登机口/高铁车厢/窗外景色/渡轮甲板/信号时断时续/小桌板发呆），绝不要写成“在出发城市街头逛街”。
2. 不提具体人名或群聊，不硬凑外貌或种族谐音梗，不夹杂英文普通词。`

func (s *Service) writeJournal(ctx context.Context, st *model.TravelState, city model.TravelCity, kind string, now time.Time) (*model.TravelJournalEntry, error) {
	cfg, groupLoc, personaHint, _, _, _ := s.snapshotConfig()
	curLoc := loadCityLocation(city.Timezone)
	localNow := now.In(curLoc)
	stay := parseStayProfile(st.StayJSON)
	inTransitEntry := kind == "transit" || (st.Status == "in_transit" && kind != "arrival")

	var content, newCarryState string
	if s.hub != nil {
		role := cmp.Or(strings.TrimSpace(cfg.JournalModel), "primary")
		sysPrompt := journalBasePrompt
		if inTransitEntry && kind != "departure" {
			sysPrompt = transitJournalPrompt
		} else {
			switch {
			case strings.EqualFold(strings.TrimSpace(cfg.HomeCity), strings.TrimSpace(city.ID)):
				sysPrompt += "\n7. 你目前就在自己的常驻出发地本地休整/摸鱼，严禁写“倒时差”“住青旅”“酒店前台”“游客”等违和设定。"
			case groupLoc != nil && tzOffset(now, groupLoc) == tzOffset(now, curLoc):
				sysPrompt += "\n7. 当前城市与常驻地无时差，严禁写“倒时差”。"
			}
		}
		if personaHint != "" {
			sysPrompt += "\n说话口吻参考：" + personaHint
		}

		var ub strings.Builder
		if inTransitEntry {
			nc, _ := CityByID(st.NextCityID)
			code, seat, _ := TransitCode(city, nc, st.TransportMode, st.LegCount+1)
			fmt.Fprintf(&ub, "当前状态：正在乘坐%s（%s，座位%s）从 %s·%s 前往 %s·%s\n",
				transportModeZH(st.TransportMode), code, seat, city.CountryZH, city.NameZH, nc.CountryZH, nc.NameZH)
			if kind == "departure" {
				fmt.Fprintf(&ub, "事件类型：刚刚出发/候车登机（出发地当地时间 %s %s %s）\n",
					localNow.Format("01-02 15:04"), weekdayZH(localNow.Weekday()), periodZH(localNow.Hour()))
			} else {
				elapsed := formatShortDuration(max(now.Sub(st.DepartAt), 0))
				rem := formatShortDuration(max(st.TransitETA.Sub(now), 0))
				fmt.Fprintf(&ub, "事件类型：在途途中（已行进约%s，距落地/到站还剩约%s）\n", elapsed, rem)
			}
		} else {
			stayDay := max(int(now.Sub(st.ArrivedAt).Hours()/24)+1, 1)
			totalDays := stayDay
			if !st.DepartAt.IsZero() && st.DepartAt.After(st.ArrivedAt) {
				totalDays = max(stayDay, int(math.Round(st.DepartAt.Sub(st.ArrivedAt).Hours()/24)))
			}
			fmt.Fprintf(&ub, "当前城市：%s·%s（季节：%s｜基底气质：%s）\n当地时间：%s %s %s\n",
				city.CountryZH, city.NameZH, LocalSeasonZH(city.Lat, localNow.Month()), city.Vibe,
				localNow.Format("2006-01-02 15:04"), weekdayZH(localNow.Weekday()), periodZH(localNow.Hour()))
			if dl := DaylightCue(localNow, st.SunriseLocal, st.SunsetLocal); dl != "" {
				ub.WriteString("日照实感：" + dl + "\n")
			}
			wLine := emptyOr(st.WeatherSummary, "未知")
			if delta, _ := WeatherDeltaHint(st); delta != "" {
				wLine += "（变化：" + delta + "）"
			}
			fmt.Fprintf(&ub, "天气：%s\n停留进度：第%d/%d天", wLine, stayDay, totalDays)
			if rem := st.DepartAt.Sub(now); rem > 0 && rem <= 16*time.Hour {
				fmt.Fprintf(&ub, "（约%s后动身去下一站，可自然带出收拾行李/告别感）", formatShortDuration(rem))
			}
			ub.WriteString("\n事件类型：" + kind + "\n")
			if stay != nil {
				if stay.BaseArea != "" {
					ub.WriteString("落脚住处：" + stay.BaseArea + "\n")
				}
				if stay.LocalFX != "" {
					ub.WriteString("本地汇率参考：" + stay.LocalFX + "\n")
				}
				if len(stay.Spots) > 0 {
					ub.WriteString("城内真实参考地名/风物：" + strings.Join(stay.Spots, "、") + "\n")
				}
				if plan := stay.dayPlanFor(stayDay); plan != "" {
					ub.WriteString("今天松散打算：" + plan + "\n")
				}
				if stay.CarryStatus != "" {
					ub.WriteString("当前随身微状态（可自然承接或了结）：" + stay.CarryStatus + "\n")
				}
			}
			if jl := jetLagDeltaHours(st, city, now); absInt(jl) >= 5 {
				fmt.Fprintf(&ub, "时差体感：刚跨%d个时区，轻微倒时差中\n", absInt(jl))
			}
		}
		s.writeRecentJournal(ctx, &ub, 6, "最近几条随手记（可自然承接前文小事，但勿套模板或原地复读）：\n")
		ub.WriteString("请直接输出这一条新的随手记：")
		temp := 0.78
		callCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
		defer cancel()
		if resp, err := s.hub.Chat(callCtx, role, infer.ChatRequest{
			Messages: []infer.ChatMessage{{Role: "system", Content: sysPrompt}, {Role: "user", Content: ub.String()}}, Temperature: &temp, MaxTokens: 512,
		}); err != nil {
			s.log.Warn("travel journal model call failed, using fallback", "role", role, "err", err)
		} else if resp != nil {
			content, newCarryState = extractDiaryAndState(resp.Content)
			if content == "" {
				s.log.Warn("travel journal model returned empty content, using fallback",
					"role", role, "model", resp.ModelUsed, "finish_reason", resp.FinishReason, "comp_tok", resp.Usage.CompletionTokens)
			}
		}
	}
	if newCarryState != "" && stay != nil && st.Status == "staying" {
		stay.CarryStatus = newCarryState
		st.StayJSON = encodeStayProfile(stay)
	}
	if content == "" {
		var prev string
		if recent, err := s.store.ListTravelJournal(ctx, 2); err == nil {
			for _, e := range recent {
				if e.Content != "" {
					prev += "\n" + e.Content
				}
			}
		}
		content = fallbackDiaryLineAvoid(st, city, kind, localNow, prev)
	}
	entry := &model.TravelJournalEntry{
		CityID: city.ID, CityName: city.NameZH, Country: city.CountryZH, Status: st.Status,
		Weather: st.WeatherSummary, LocalTime: localNow.Format("01-02 15:04"), Kind: kind,
		Content: content, CreatedAt: now,
	}
	if err := s.store.AddTravelJournal(ctx, entry); err != nil {
		return nil, err
	}
	st.LastJournalAt = now
	if st.Status == "staying" {
		st.NextJournalAt = scheduleNextJournal(now, city, cfg.JournalIntervalHours)
	}
	return entry, nil
}

func scheduleNextJournal(now time.Time, city model.TravelCity, baseHours float64) time.Time {
	if baseHours <= 0 {
		baseHours = 5.0
	}
	jitter := 0.85 + rand.Float64()*0.55 // 0.85x .. 1.40x for organic rhythm
	next := now.Add(time.Duration(baseHours * jitter * float64(time.Hour)))
	loc := loadCityLocation(city.Timezone)
	lt := next.In(loc)
	if h := lt.Hour(); h >= 1 && h < 8 {
		// Nudge overnight target to local morning 08:15..09:30 instead of firing right on the dot.
		next = time.Date(lt.Year(), lt.Month(), lt.Day(), 8, 15+rand.IntN(75), 0, 0, loc).In(now.Location())
	}
	return next
}

func (s *Service) maybeDispatchProactive(ctx context.Context, st *model.TravelState, city model.TravelCity, kind, extra string, now time.Time) (dispatched, quietBlocked bool) {
	s.mu.RLock()
	cfg, groupLoc, disp, filter := s.cfg, s.groupLoc, s.dispatcher, s.chanFilter
	s.mu.RUnlock()
	if !cfg.ProactiveEnabled || disp == nil || len(cfg.ProactiveChannels) == 0 ||
		!elapsedAtLeast(st.LastProactiveAt, now, hoursDur(cfg.ProactiveMinGapHours)) {
		return false, false
	}
	if inQuietHours(now.In(groupLoc).Hour(), cfg.ProactiveQuietStartHour, cfg.ProactiveQuietEndHour) {
		return false, true
	}
	targets := s.resolveProactiveChannels(ctx, cfg.ProactiveChannels, filter, now)
	if len(targets) == 0 {
		return false, false
	}
	delayedArrival := kind == "arrival" && !st.ArrivedAt.IsZero() && now.Sub(st.ArrivedAt) >= 3*time.Hour
	stay := parseStayProfile(st.StayJSON)
	areaHint := ""
	if stay != nil && stay.BaseArea != "" {
		areaHint = "，住处落脚在" + stay.BaseArea
	}
	var basePrompt string
	switch {
	case kind == "extreme_weather":
		basePrompt = fmt.Sprintf("你正在环球旅行，目前在 %s·%s，当地刚遇到 %s（天气：%s）。如果觉得值得在群里随口吐槽一句就发 1~2 条超短口语（绝不写攻略或汇报腔），没必要打扰就输出 [[skip]]。",
			city.CountryZH, city.NameZH, extra, st.WeatherSummary)
	case delayedArrival:
		basePrompt = fmt.Sprintf("你几小时前（昨晚/半夜）刚乘坐%s落地 %s·%s%s（当前当地天气：%s）。这会儿刚缓过劲/刚醒，按群友平时随口冒泡的语气发 1~2 条很短的话（像真人聊天，绝不要写“大家好我到了XX”之类的导游腔）；觉得此刻不适合打扰就直接输出 [[skip]]。",
			transportModeZH(st.TransportMode), city.CountryZH, city.NameZH, areaHint, emptyOr(st.WeatherSummary, "未知"))
	default:
		basePrompt = fmt.Sprintf("你刚乘坐%s落地 %s·%s%s（当地天气：%s）。按群友平时随口冒泡的语气发 1~2 条很短的话（比如吐槽航班/天气/刚出机场的体感，像真人发群消息，绝不要写“大家好我到了XX”之类的导游腔）；若觉得此刻不适合打扰群里可直接输出 [[skip]]。",
			transportModeZH(st.TransportMode), city.CountryZH, city.NameZH, areaHint, emptyOr(st.WeatherSummary, "未知"))
	}
	events := make([]model.SystemTriggerEvent, 0, len(targets))
	for _, ch := range targets {
		events = append(events, model.SystemTriggerEvent{
			ChannelID: ch, Kind: "travel", CreatorID: "travel", CreatedAt: now,
			Prompt: basePrompt + s.channelHint(ctx, ch, city.ID, true),
		})
	}
	if len(events) == 1 || s.proactiveStagger < 0 {
		for _, ev := range events {
			disp.DispatchSystem(ev)
		}
	} else {
		// Stagger multi-channel arrival broadcasts to avoid concurrent LLM 429 bursts.
		disp.DispatchSystem(events[0])
		baseDelay := s.proactiveStagger
		if baseDelay == 0 {
			baseDelay = 15 * time.Second
		}
		rest := events[1:]
		go func() {
			for _, ev := range rest {
				jitter := time.Duration(rand.IntN(int(max(baseDelay, time.Millisecond))))
				t := time.NewTimer(baseDelay + jitter)
				<-t.C
				disp.DispatchSystem(ev)
			}
		}()
	}
	st.LastProactiveAt = now
	return true, false
}

func (s *Service) resolveProactiveChannels(ctx context.Context, configured []string, filter ChannelFilter, now ...time.Time) []model.ChannelID {
	chs, err := s.store.ListChannels(ctx)
	if err != nil {
		return nil
	}
	refNow := time.Now()
	if len(now) > 0 && !now[0].IsZero() {
		refNow = now[0]
	}
	allow := make(map[string]bool, len(configured))
	for _, raw := range configured {
		if v := strings.TrimSpace(raw); v != "" {
			allow[v] = true
		}
	}
	mo, _ := filter.(interface{ IsMentionOnly(model.ChannelID) bool })
	var out []model.ChannelID
	for _, c := range chs {
		explicit := allow[string(c.ChannelID)] || allow[c.ChannelID.NativeID()] || allow["group:"+c.ChannelID.NativeID()]
		if !c.ChannelID.IsGroup() || (!allow["*"] && !explicit) || (!c.MuteUntil.IsZero() && c.MuteUntil.After(refNow)) ||
			(filter != nil && !filter.ChannelAllowed(c.ChannelID)) || (mo != nil && mo.IsMentionOnly(c.ChannelID)) {
			continue
		}
		if allow["*"] && !explicit {
			lastActive := c.UpdatedAt
			if lastHuman, ok, lerr := s.store.LatestHumanMessageTime(ctx, c.ChannelID); lerr == nil && ok {
				lastActive = lastHuman
			}
			if !lastActive.IsZero() && refNow.Sub(lastActive) > 48*time.Hour {
				continue
			}
		}
		out = append(out, c.ChannelID)
	}
	return out
}

func jetLagDeltaHours(st *model.TravelState, city model.TravelCity, now time.Time) int {
	if st == nil || st.Status != "staying" || st.LegCount <= 1 || st.ArrivedAt.IsZero() || now.Sub(st.ArrivedAt) >= 48*time.Hour {
		return 0
	}
	curOff := tzOffset(now, loadCityLocation(city.Timezone))
	return (curOff - st.PrevTZOffsetSec) / 3600
}

func absInt(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
func modMin(m int) int {
	m %= 1440
	if m < 0 {
		m += 1440
	}
	return m
}
func inMinuteRange(m, start, end int) bool {
	if start <= end {
		return m >= start && m < end
	}
	return m >= start || m < end
}
func hoursDur(h float64) time.Duration             { return time.Duration(h * float64(time.Hour)) }
func tzOffset(t time.Time, loc *time.Location) int { _, off := t.In(loc).Zone(); return off }
func emptyOr(s, fallback string) string            { return cmp.Or(strings.TrimSpace(s), fallback) }
func elapsedAtLeast(since, now time.Time, d time.Duration) bool {
	return since.IsZero() || now.Sub(since) >= d
}
func inQuietHours(h, s, e int) bool {
	return s != e && ((s > e && (h >= s || h < e)) || (s < e && h >= s && h < e))
}

// compactPersonaHint extracts voice/personality cues while skipping appearance-heavy lines to prevent forced puns.
func compactPersonaHint(persona string) string {
	var kept []string
	total := 0
	for l := range strings.SplitSeq(strings.TrimSpace(persona), "\n") {
		if l = strings.TrimSpace(l); l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		if util.ContainsAny(l, "配色", "长发", "尾巴", "闭眼", "蒙眼", "常被画成") {
			continue
		}
		if total += len([]rune(l)); total > 240 {
			break
		}
		kept = append(kept, l)
	}
	return strings.Join(kept, " ")
}

func cleanDiaryOutput(raw string) string {
	for part := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		if p := strings.TrimSpace(part); p != "" {
			return util.ClipRunes(strings.Trim(p, `"'“”「」[] `), 85)
		}
	}
	return ""
}
func fallbackDiaryLine(st *model.TravelState, city model.TravelCity, kind string, localNow time.Time) string {
	return fallbackDiaryLineAvoid(st, city, kind, localNow, "")
}
func fallbackDiaryLineAvoid(st *model.TravelState, city model.TravelCity, kind string, localNow time.Time, avoid string) string {
	pickPool := func(cands ...string) string {
		var fresh []string
		for _, c := range cands {
			if c != "" && (avoid == "" || !strings.Contains(avoid, c)) {
				fresh = append(fresh, c)
			}
		}
		if len(fresh) > 0 {
			return fresh[rand.IntN(len(fresh))]
		}
		return cands[rand.IntN(len(cands))]
	}
	switch kind {
	case "arrival":
		if st.WeatherSummary != "" {
			return pickPool(
				fmt.Sprintf("刚落地%s，外面%s，先找地方把行李扔下喘口气", city.NameZH, st.WeatherSummary),
				fmt.Sprintf("总算到%s了，%s，折腾一路先瘫一会儿再出门", city.NameZH, st.WeatherSummary),
			)
		}
		return pickPool(
			fmt.Sprintf("刚到%s，折腾一路有点晕，先找口热饭吃", city.NameZH),
			fmt.Sprintf("落地%s，行李先扔屋里，缓过劲再出去晃", city.NameZH),
		)
	case "departure":
		if nc, ok := CityByID(st.NextCityID); ok {
			return pickPool(
				fmt.Sprintf("收拾完行李出发去%s，在候车/登机口边发呆边等", nc.NameZH),
				fmt.Sprintf("准备动身去%s了，临走前又把包塞满了", nc.NameZH),
			)
		}
		return "准备出发去下一站，又在赶路摸鱼中"
	case "transit":
		if nc, ok := CityByID(st.NextCityID); ok {
			if st.TransportMode == "train" {
				return fmt.Sprintf("还在去%s的车上，靠窗听歌看风景顺便摸鱼", nc.NameZH)
			}
			return fmt.Sprintf("飞往%s的半路上，机舱里有点干，窝座位上迷糊打盹", nc.NameZH)
		}
		return "还在赶路中，窗外云层厚得像棉被"
	case "extreme_weather":
		return fmt.Sprintf("%s这天气有点离谱（%s），直接窝室内摆烂了", city.NameZH, st.WeatherSummary)
	}
	if h := localNow.Hour(); h < 11 {
		return pickPool(
			fmt.Sprintf("在%s刚起，街边买杯喝的慢悠悠晃荡", city.NameZH),
			fmt.Sprintf("%s大早上的还有点犯懒，磨蹭着出门找口早饭", city.NameZH),
			fmt.Sprintf("在%s睡到自然醒，推开窗看看天色决定今天瞎逛哪", city.NameZH),
		)
	} else if h >= 20 {
		return pickPool(
			fmt.Sprintf("%s天黑了，溜达完准备回去躺平刷手机", city.NameZH),
			fmt.Sprintf("在%s逛完一圈脚有点酸，晚风一吹回屋歇着了", city.NameZH),
			fmt.Sprintf("%s晚上巷子里静下来了，吃完夜宵打算早点瘫着", city.NameZH),
		)
	}
	return pickPool(
		fmt.Sprintf("在%s随便逛了逛，%s，顺手摸会儿鱼", city.NameZH, emptyOr(city.Vibe, "街上挺热闹")),
		fmt.Sprintf("%s下午懒洋洋的，找个小店坐着发了半天呆", city.NameZH),
		fmt.Sprintf("在%s沿着小巷瞎溜达，没按路线走反而撞见挺有意思的角落", city.NameZH),
		fmt.Sprintf("%s这会儿街上人来人往的，买杯喝的边走边看热闹", city.NameZH),
	)
}
func formatHoursMins(mins int) string {
	if m := mins % 60; m > 0 {
		return fmt.Sprintf("%d小时%d分", mins/60, m)
	}
	return fmt.Sprintf("%d小时", mins/60)
}
func formatTimezoneDelta(now time.Time, groupLoc, cityLoc *time.Location) string {
	switch diffMin := (tzOffset(now, cityLoc) - tzOffset(now, groupLoc)) / 60; {
	case diffMin == 0:
		return "与群里无时差"
	case diffMin < 0:
		return "比群里慢" + formatHoursMins(-diffMin)
	default:
		return "比群里快" + formatHoursMins(diffMin)
	}
}
func formatShortDuration(d time.Duration) string {
	if d <= 0 {
		return "即将到达"
	}
	if mins := int(d.Minutes()); mins < 60 {
		return fmt.Sprintf("%d分钟", mins)
	} else {
		return formatHoursMins(mins)
	}
}
func weekdayZH(w time.Weekday) string {
	return [...]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}[w]
}
func periodZH(h int) string {
	for i, lt := range [...]int{5, 8, 11, 13, 17, 19, 23} {
		if h < lt {
			return [...]string{"凌晨", "清晨", "上午", "中午", "下午", "傍晚", "晚上"}[i]
		}
	}
	return "深夜"
}
