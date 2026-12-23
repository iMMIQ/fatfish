package travel

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

type captureDispatcher struct {
	mu     sync.Mutex
	events []model.SystemTriggerEvent
}

func (d *captureDispatcher) DispatchSystem(ev model.SystemTriggerEvent) {
	d.mu.Lock()
	d.events = append(d.events, ev)
	d.mu.Unlock()
}

func (d *captureDispatcher) Events() []model.SystemTriggerEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]model.SystemTriggerEvent(nil), d.events...)
}

type allowAllFilter struct{}

func (allowAllFilter) ChannelAllowed(model.ChannelID) bool { return true }

func TestAtlasLookupAndTransit(t *testing.T) {
	if len(AllCities()) < 80 {
		t.Fatalf("expected rich global city atlas, got %d", len(AllCities()))
	}
	for _, q := range []string{"hangzhou", "东京", "LIS", "Reykjavik", "冰岛", "圣托里尼", "纽约"} {
		if _, ok := FindCity(q); !ok {
			t.Fatalf("FindCity(%q) failed", q)
		}
	}

	hz, _ := CityByID("hangzhou")
	sh, _ := CityByID("shanghai")
	mode, dur, dist := EstimateTransit(hz, sh)
	if mode != "train" || dist < 100 || dist > 300 || dur < time.Hour {
		t.Fatalf("unexpected hangzhou->shanghai transit: mode=%s dur=%v dist=%.0f", mode, dur, dist)
	}

	lis, _ := CityByID("lisbon")
	mode2, dur2, dist2 := EstimateTransit(hz, lis)
	if mode2 != "flight" || dist2 < 9000 || dur2 < 10*time.Hour {
		t.Fatalf("unexpected hangzhou->lisbon transit: mode=%s dur=%v dist=%.0f", mode2, dur2, dist2)
	}
}

func TestTravelStateMachineWeatherDiaryIsolationAndVisuals(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed two group channels for strict isolation verification.
	chA := model.MakeChannelID("onebot", "100001", model.ChannelGroup, "111")
	chB := model.MakeChannelID("onebot", "100001", model.ChannelGroup, "222")
	_, _ = st.EnsureChannel(ctx, chA)
	_, _ = st.EnsureChannel(ctx, chB)

	// Mock Open-Meteo server
	weatherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"current": map[string]any{
				"temperature_2m":       14.2,
				"apparent_temperature": 12.1,
				"weather_code":         61,
				"wind_speed_10m":       18.5,
			},
		})
	}))
	defer weatherSrv.Close()

	// Mock primary LLM server for diary generation
	var llmCalls int
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		llmCalls++
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{
					"content": "刚出车站被毛毛雨淋一脸，路边买了两个热蛋挞先回回血",
				},
				"finish_reason": "stop",
			}},
			"usage": map[string]any{"prompt_tokens": 120, "completion_tokens": 24, "total_tokens": 144},
		})
	}))
	defer llmSrv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{
			BaseURL:    llmSrv.URL,
			APIKey:     "test-key",
			Model:      "test-primary",
			TimeoutSec: 10,
		},
	})

	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	cfg := config.TravelConfig{
		Enabled:                 true,
		HomeCity:                "hangzhou",
		RouteStyle:              "realistic",
		StayMinDays:             3,
		StayMaxDays:             4,
		JournalIntervalHours:    4.0,
		WeatherIntervalHours:    2.0,
		JournalModel:            "primary",
		AllowSuggestions:        true,
		ProactiveEnabled:        true,
		ProactiveChannels:       []string{"*"},
		ProactiveQuietStartHour: 23,
		ProactiveQuietEndHour:   9,
		ProactiveMinGapHours:    12,
	}

	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	svc := NewService(st, hub, cfg, shLoc, "你是大肥鱼，嘴硬短句群友。", fontPath, []string{"127.0.0.1"}, nil)
	svc.weatherURL = weatherSrv.URL
	svc.proactiveStagger = -1
	disp := &captureDispatcher{}
	svc.SetHooks(disp, allowAllFilter{})

	// 1. Initial tick at 14:00 CST -> initializes at Hangzhou, fetches weather, writes primary-model diary
	t0 := time.Date(2026, 6, 10, 14, 0, 0, 0, shLoc)
	if err := svc.Tick(ctx, t0); err != nil {
		t.Fatalf("initial tick: %v", err)
	}
	state, err := st.GetTravelState(ctx)
	if err != nil || state == nil {
		t.Fatalf("expected travel state: %v", err)
	}
	if state.CurrentCityID != "hangzhou" || state.Status != "staying" {
		t.Fatalf("unexpected initial state: %+v", state)
	}
	if !strings.Contains(state.WeatherSummary, "小雨") {
		t.Fatalf("expected Open-Meteo weather summary, got %q", state.WeatherSummary)
	}
	if llmCalls != 1 {
		t.Fatalf("expected 1 primary model diary call, got %d", llmCalls)
	}

	// 2. Member in chA suggests Lisbon -> must remain strictly scoped to chA!
	sg, city, err := svc.SuggestNext(ctx, chA, "u_alice", "Alice", "里斯本", "吃蛋挞")
	if err != nil || city.ID != "lisbon" || sg.ID == 0 {
		t.Fatalf("SuggestNext failed: sg=%+v city=%+v err=%v", sg, city, err)
	}

	// 3. Force departure to Lisbon (in_transit) and verify BotClock + Snapshot
	stTransit, _, err := svc.ForceTravel(ctx, "lisbon", false)
	if err != nil || stTransit.Status != "in_transit" || stTransit.NextCityID != "lisbon" {
		t.Fatalf("ForceTravel transit failed: %+v err=%v", stTransit, err)
	}
	_, _, inTransit, ok := svc.BotClock(time.Now())
	if !ok || !inTransit {
		t.Fatalf("expected BotClock inTransit=true, ok=%v inTransit=%v", ok, inTransit)
	}

	// 4. Advance clock past TransitETA during awake hours (15:00 CST) -> arrives at Lisbon & dispatches proactive triggers
	arriveAt := stTransit.TransitETA.Add(5 * time.Minute)
	arriveAt = time.Date(arriveAt.Year(), arriveAt.Month(), arriveAt.Day(), 15, 0, 0, 0, shLoc)
	if arriveAt.Before(stTransit.TransitETA) {
		arriveAt = arriveAt.Add(24 * time.Hour)
	}
	if err := svc.Tick(ctx, arriveAt); err != nil {
		t.Fatalf("arrival tick: %v", err)
	}
	stateAfter, _ := st.GetTravelState(ctx)
	if stateAfter.Status != "staying" || stateAfter.CurrentCityID != "lisbon" || stateAfter.LegCount != 2 {
		t.Fatalf("expected arrived at lisbon leg 2, got %+v", stateAfter)
	}

	// Verify strict channel isolation in [msg 1] snapshots & proactive prompts!
	snapA := svc.SnapshotForChannel(ctx, chA, arriveAt, shLoc)
	snapB := svc.SnapshotForChannel(ctx, chB, arriveAt, shLoc)
	if !strings.Contains(snapA, "里斯本") || !strings.Contains(snapA, "Alice") {
		t.Fatalf("expected chA snapshot to include Lisbon and Alice attribution:\n%s", snapA)
	}
	if !strings.Contains(snapB, "里斯本") || strings.Contains(snapB, "Alice") {
		t.Fatalf("strict channel isolation violated! chB snapshot leaked Alice:\n%s", snapB)
	}

	events := disp.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 proactive arrival triggers (chA + chB), got %d", len(events))
	}
	for _, ev := range events {
		if ev.Kind != "travel" {
			t.Fatalf("expected kind=travel, got %q", ev.Kind)
		}
		if ev.ChannelID == chA && !strings.Contains(ev.Prompt, "Alice") {
			t.Fatalf("expected chA proactive prompt to credit Alice: %s", ev.Prompt)
		}
		if ev.ChannelID == chB && strings.Contains(ev.Prompt, "Alice") {
			t.Fatalf("chB proactive prompt leaked Alice: %s", ev.Prompt)
		}
	}

	// 5. Render pure-Go world footprint map & boarding pass PNGs and verify valid decoded images!
	mapBytes, err := svc.RenderMapPNG(ctx)
	if err != nil {
		t.Fatalf("RenderMapPNG failed: %v", err)
	}
	mapImg, err := png.Decode(bytes.NewReader(mapBytes))
	if err != nil || mapImg.Bounds().Dx() < 800 {
		t.Fatalf("invalid rendered map PNG: err=%v bounds=%v", err, mapImg.Bounds())
	}

	passBytes, err := svc.RenderBoardingPassPNG(ctx)
	if err != nil {
		t.Fatalf("RenderBoardingPassPNG failed: %v", err)
	}
	passImg, err := png.Decode(bytes.NewReader(passBytes))
	if err != nil || passImg.Bounds().Dx() < 800 {
		t.Fatalf("invalid rendered boarding pass PNG: err=%v bounds=%v", err, passImg.Bounds())
	}
}

type mentionOnlyTestFilter struct {
	mentionOnly model.ChannelID
}

func (f mentionOnlyTestFilter) ChannelAllowed(model.ChannelID) bool   { return true }
func (f mentionOnlyTestFilter) IsMentionOnly(ch model.ChannelID) bool { return ch == f.mentionOnly }

func TestResolveProactiveChannelsSkipsMentionOnly(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	chNormal := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "11111")
	chSilent := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "22222")
	_, _ = st.EnsureChannel(ctx, chNormal)
	_, _ = st.EnsureChannel(ctx, chSilent)

	svc := NewService(st, nil, config.TravelConfig{
		Enabled:           true,
		ProactiveEnabled:  true,
		ProactiveChannels: []string{"*"},
	}, time.UTC, "", "", nil, nil)

	targets := svc.resolveProactiveChannels(ctx, []string{"*"}, mentionOnlyTestFilter{mentionOnly: chSilent})
	if len(targets) != 1 || targets[0] != chNormal {
		t.Fatalf("expected only chNormal in proactive travel targets, got %v", targets)
	}
}

func TestResolveProactiveChannelsSkipsDormantAndMuted(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	now := time.Now()
	chActive := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "11111")
	chDormant := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "22222")
	chMuted := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "33333")
	_, _ = st.EnsureChannel(ctx, chActive)
	_, _ = st.EnsureChannel(ctx, chDormant)
	_, _ = st.EnsureChannel(ctx, chMuted)

	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: chActive, SenderID: "u1", SenderName: "Alice",
		Parts: []model.Part{{Kind: model.PartText, Text: "hi"}}, CreatedAt: now.Add(-2 * time.Hour),
	})
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: chDormant, SenderID: "u2", SenderName: "Bob",
		Parts: []model.Part{{Kind: model.PartText, Text: "old"}}, CreatedAt: now.Add(-30 * 24 * time.Hour),
	})
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: chMuted, SenderID: "u3", SenderName: "Cara",
		Parts: []model.Part{{Kind: model.PartText, Text: "recent"}}, CreatedAt: now.Add(-1 * time.Hour),
	})
	_ = st.SetChannelMuteUntil(ctx, chMuted, now.Add(30*time.Minute))

	svc := NewService(st, nil, config.TravelConfig{
		Enabled:           true,
		ProactiveEnabled:  true,
		ProactiveChannels: []string{"*"},
	}, time.UTC, "", "", nil, nil)

	targets := svc.resolveProactiveChannels(ctx, []string{"*"}, nil, now)
	if len(targets) != 1 || targets[0] != chActive {
		t.Fatalf("expected only chActive for wildcard proactive travel, got %v", targets)
	}
	// Wildcard proactive travel must also skip channels silent for >48h (e.g. 72h).
	ch3d := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "44444")
	_, _ = st.EnsureChannel(ctx, ch3d)
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: ch3d, SenderID: "u4", SenderName: "Dan",
		Parts: []model.Part{{Kind: model.PartText, Text: "3d ago"}}, CreatedAt: now.Add(-72 * time.Hour),
	})
	targets2 := svc.resolveProactiveChannels(ctx, []string{"*"}, nil, now)
	if len(targets2) != 1 || targets2[0] != chActive {
		t.Fatalf("expected >48h inactive channel skipped for wildcard proactive travel, got %v", targets2)
	}
}

type stubGuideLookup struct {
	snippets map[string][]string
}

func (g stubGuideLookup) LookupCityGuides(_ context.Context, city model.TravelCity) []string {
	return g.snippets[city.ID]
}

func TestScheduleDepartureSeasonAndTransitCodes(t *testing.T) {
	tokyo, _ := CityByID("tokyo")
	kyoto, _ := CityByID("kyoto")
	osaka, _ := CityByID("osaka")
	sydney, _ := CityByID("sydney")
	tromso, _ := CityByID("tromso")
	dubai, _ := CityByID("dubai")
	hz, _ := CityByID("hangzhou")
	sh, _ := CityByID("shanghai")
	lis, _ := CityByID("lisbon")

	// Late-night arrival (02:30 local) must still schedule departure in human hours (08:00..21:59).
	loc := loadCityLocation(tokyo.Timezone)
	arr := time.Date(2026, 12, 10, 2, 30, 0, 0, loc)
	for range 30 {
		dep := ScheduleDeparture(arr, 3, tokyo).In(loc)
		if dep.Hour() < 8 || dep.Hour() >= 22 {
			t.Fatalf("unexpected night departure hour %02d:%02d", dep.Hour(), dep.Minute())
		}
		if dep.Sub(arr) < 18*time.Hour {
			t.Fatalf("departure too soon after arrival: %v", dep.Sub(arr))
		}
	}

	// Hemisphere & polar seasonality checks
	if s := LocalSeasonZH(sydney.Lat, time.December); !strings.Contains(s, "南半球盛夏") {
		t.Fatalf("expected southern summer for Sydney in Dec, got %q", s)
	}
	if s := LocalSeasonZH(tromso.Lat, time.June); !strings.Contains(s, "看不到极光") {
		t.Fatalf("expected polar midnight sun note for Tromso in June, got %q", s)
	}
	if s := LocalSeasonZH(tromso.Lat, time.December); !strings.Contains(s, "极夜") {
		t.Fatalf("expected polar night note for Tromso in Dec, got %q", s)
	}
	if SeasonWeight(dubai, time.July) >= SeasonWeight(dubai, time.December) {
		t.Fatalf("expected Dubai to be weighted lower in July than December")
	}

	// Rail station labels & deterministic transit codes
	if RailStationLabel(kyoto) == RailStationLabel(osaka) {
		t.Fatalf("expected distinct rail station labels for Kyoto vs Osaka")
	}
	cnCode, cnSeat, _ := TransitCode(hz, sh, "train", 1)
	if !strings.HasPrefix(cnCode, "G") || !strings.Contains(cnSeat, "车") {
		t.Fatalf("expected Chinese HSR train code/seat, got code=%q seat=%q", cnCode, cnSeat)
	}
	flCode, flSeat, flGate := TransitCode(hz, lis, "flight", 2)
	if flCode == "" || flSeat == "" || flGate == "" {
		t.Fatalf("expected populated flight metadata, got %q %q %q", flCode, flSeat, flGate)
	}
}

func TestWeatherDaylightAndDeltaDetection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"current": map[string]any{
				"temperature_2m":       6.0,
				"apparent_temperature": 3.0,
				"relative_humidity_2m": 88,
				"precipitation":        1.2,
				"weather_code":         61,
				"wind_speed_10m":       22.0,
			},
			"daily": map[string]any{
				"sunrise":            []string{"2026-12-09T09:15"},
				"sunset":             []string{"2026-12-09T15:35"},
				"temperature_2m_max": []float64{8.5},
				"temperature_2m_min": []float64{-4.5},
			},
		})
	}))
	defer srv.Close()

	info, err := FetchWeather(context.Background(), srv.Client(), srv.URL, 64.1466, -21.9426)
	if err != nil {
		t.Fatalf("FetchWeather: %v", err)
	}
	if info.Sunrise != "09:15" || info.Sunset != "15:35" || info.Humidity != 88 || info.TempMaxC != 8.5 {
		t.Fatalf("unexpected parsed weather fields: %+v", info)
	}
	darkAt4PM := time.Date(2026, 12, 9, 16, 20, 0, 0, time.UTC)
	if cue := DaylightCue(darkAt4PM, info.Sunrise, info.Sunset); !strings.Contains(cue, "天就全黑了") {
		t.Fatalf("expected early darkness cue, got %q", cue)
	}
	st := &model.TravelState{
		WeatherCode: 61, WeatherTempC: 6.0,
		PrevWeatherCode: 0, PrevWeatherTempC: 13.0,
		WeatherTempMaxC: 8.5, WeatherTempMinC: -4.5, RainStreak: 3,
	}
	delta, sig := WeatherDeltaHint(st)
	if !sig || !strings.Contains(delta, "突然转雨") || !strings.Contains(delta, "骤降") {
		t.Fatalf("expected significant weather delta, got sig=%v delta=%q", sig, delta)
	}
}

func TestInTransitDiaryDoesNotHallucinateCityWalk(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	var mu sync.Mutex
	var prompts []string
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		if len(req.Messages) > 1 {
			prompts = append(prompts, req.Messages[1].Content)
		}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message":       map[string]any{"content": "飞了一半机舱里干得要命，窝小桌板边上继续打盹"},
				"finish_reason": "stop",
			}},
		})
	}))
	defer llmSrv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: llmSrv.URL, APIKey: "k", Model: "m", TimeoutSec: 5},
	})
	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	svc := NewService(st, hub, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou", JournalIntervalHours: 4, WeatherIntervalHours: 3, JournalModel: "primary",
	}, shLoc, "嘴硬短句群友", "", []string{"127.0.0.1"}, nil)
	svc.fxURL = "disabled"

	stTransit, _, err := svc.ForceTravel(ctx, "lisbon", false)
	if err != nil || stTransit.Status != "in_transit" {
		t.Fatalf("ForceTravel transit: %+v err=%v", stTransit, err)
	}
	// Advance 5h into ~14h flight -> must write a "transit" diary describing the flight, never walking in Hangzhou.
	midFlight := stTransit.DepartAt.Add(5 * time.Hour)
	if err := svc.Tick(ctx, midFlight); err != nil {
		t.Fatalf("mid-flight Tick: %v", err)
	}
	entries, _ := st.ListTravelJournal(ctx, 5)
	if len(entries) == 0 || entries[0].Kind != "transit" {
		t.Fatalf("expected latest diary kind=transit, got %+v", entries)
	}
	mu.Lock()
	lastPrompt := prompts[len(prompts)-1]
	mu.Unlock()
	if !strings.Contains(lastPrompt, "正在乘坐航班") || !strings.Contains(lastPrompt, "在途途中") {
		t.Fatalf("expected in-transit prompt context, got:\n%s", lastPrompt)
	}
}

func TestQuietHoursDelayedArrivalAnnouncement(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "55555")
	_, _ = st.EnsureChannel(ctx, ch)
	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	svc := NewService(st, nil, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou", StayMinDays: 3, StayMaxDays: 4,
		JournalIntervalHours: 5, WeatherIntervalHours: 3,
		ProactiveEnabled: true, ProactiveChannels: []string{"*"},
		ProactiveQuietStartHour: 23, ProactiveQuietEndHour: 9, ProactiveMinGapHours: 12,
	}, shLoc, "", "", []string{"127.0.0.1"}, nil)
	svc.fxURL = "disabled"
	disp := &captureDispatcher{}
	svc.SetHooks(disp, allowAllFilter{})

	// Put bot in transit arriving at 02:30 CST (inside quiet hours 23:00..09:00).
	quietArrive := time.Date(2026, 12, 10, 2, 30, 0, 0, shLoc)
	curState, _ := svc.EnsureState(ctx, quietArrive.Add(-15*time.Hour))
	curState.Status, curState.NextCityID, curState.TransportMode = "in_transit", "lisbon", "flight"
	curState.DepartAt, curState.TransitETA = quietArrive.Add(-13*time.Hour), quietArrive.Add(-5*time.Minute)
	_ = svc.saveState(ctx, curState)

	if err := svc.Tick(ctx, quietArrive); err != nil {
		t.Fatalf("quiet arrival tick: %v", err)
	}
	afterQuiet, _ := st.GetTravelState(ctx)
	if !afterQuiet.PendingArrivalPost || len(disp.Events()) != 0 {
		t.Fatalf("expected pending arrival deferred during quiet hours, pending=%v events=%d", afterQuiet.PendingArrivalPost, len(disp.Events()))
	}

	// Next morning at 10:30 CST -> delayed arrival fires and clears PendingArrivalPost.
	morning := time.Date(2026, 12, 10, 10, 30, 0, 0, shLoc)
	if err := svc.Tick(ctx, morning); err != nil {
		t.Fatalf("morning tick: %v", err)
	}
	afterMorning, _ := st.GetTravelState(ctx)
	events := disp.Events()
	if afterMorning.PendingArrivalPost || len(events) != 1 {
		t.Fatalf("expected delayed arrival dispatched once in morning, pending=%v events=%d", afterMorning.PendingArrivalPost, len(events))
	}
	if !strings.Contains(events[0].Prompt, "昨晚/半夜") {
		t.Fatalf("expected delayed arrival phrasing, got: %s", events[0].Prompt)
	}
}

func TestStayArcKBFXCarryStateErrandsJetLagAndVisuals(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	chA := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "101")
	chB := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "202")
	_, _ = st.EnsureChannel(ctx, chA)
	_, _ = st.EnsureChannel(ctx, chB)

	fxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rates": map[string]float64{"EUR": 0.128, "JPY": 21.5},
		})
	}))
	defer fxSrv.Close()

	weatherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"current": map[string]any{"temperature_2m": 15.0, "apparent_temperature": 14.0, "relative_humidity_2m": 68, "weather_code": 2, "wind_speed_10m": 14.0},
			"daily":   map[string]any{"sunrise": []string{"2026-12-09T07:45"}, "sunset": []string{"2026-12-09T17:15"}, "temperature_2m_max": []float64{17}, "temperature_2m_min": []float64{10}},
		})
	}))
	defer weatherSrv.Close()

	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sys := ""
		if len(req.Messages) > 0 {
			sys = req.Messages[0].Content
		}
		reply := "坡路爬得腿发软，拐角买了个热乎蛋挞回血\n[[state: 刚在便利店买了把透明伞]]"
		switch {
		case strings.Contains(sys, "微型生活档案"):
			reply = `{"base_area":"阿尔法玛老城坡上小公寓","spots":["阿尔法玛","贝伦蛋挞","28路电车"],"day_plans":["落地休整去楼下买点吃的","沿老城坡路慢慢逛","坐电车吹海风收尾"],"carry_status":"刚安顿好行李准备出门"}`
		case strings.Contains(sys, "浓缩成一句极短的第一人称回忆印象"):
			reply = "里斯本的坡快把人爬散架了，不过热蛋挞和海风确实值"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": reply}, "finish_reason": "stop"}},
		})
	}))
	defer llmSrv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: llmSrv.URL, APIKey: "k", Model: "m", TimeoutSec: 5},
	})
	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	svc := NewService(st, hub, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou", StayMinDays: 3, StayMaxDays: 4,
		JournalIntervalHours: 5, WeatherIntervalHours: 3, JournalModel: "primary", AllowSuggestions: true,
	}, shLoc, "蓝白配色、鲸鱼尾巴。\n嘴硬短句群友。", fontPath, []string{"127.0.0.1"}, nil)
	svc.weatherURL, svc.fxURL = weatherSrv.URL, fxSrv.URL
	svc.SetGuideLookup(stubGuideLookup{snippets: map[string][]string{
		"lisbon": {"里斯本>片区: 阿尔法玛老城和拜沙区适合步行探索"},
	}})
	if strings.Contains(svc.personaHint, "鲸鱼尾巴") {
		t.Fatalf("expected compactPersonaHint to skip appearance lines, got %q", svc.personaHint)
	}

	// Instant arrive in Lisbon -> builds Stay Arc with KB + FX + updates CarryStatus via [[state: ...]].
	stLis, _, err := svc.ForceTravel(ctx, "lisbon", true)
	if err != nil {
		t.Fatalf("ForceTravel lisbon: %v", err)
	}
	prof := parseStayProfile(stLis.StayJSON)
	if prof == nil || prof.BaseArea != "阿尔法玛老城坡上小公寓" || !strings.Contains(prof.LocalFX, "1EUR") {
		t.Fatalf("unexpected StayProfile: %+v", prof)
	}
	if prof.CarryStatus != "刚在便利店买了把透明伞" {
		t.Fatalf("expected [[state: ...]] tag to update CarryStatus, got %q", prof.CarryStatus)
	}
	entries, _ := st.ListTravelJournal(ctx, 2)
	if len(entries) == 0 || strings.Contains(entries[0].Content, "[[state") {
		t.Fatalf("expected [[state]] tag stripped from journal content, got %+v", entries)
	}

	// Jet lag detection after Hangzhou (UTC+8) -> Lisbon (UTC+0): delta = -8h.
	pres := svc.BotPresence(time.Now())
	if !pres.OK || pres.JetLagHours != -8 || pres.InFlight {
		t.Fatalf("expected JetLagHours=-8 and InFlight=false while staying in Lisbon, got %+v", pres)
	}

	// Channel-scoped errand via SuggestNext on current city with note -> isolated strictly to chA.
	errandSg, _, err := svc.SuggestNext(ctx, chA, "u1", "Bob", "里斯本", "去试试贝伦蛋挞")
	if err != nil || errandSg.Kind != "errand" {
		t.Fatalf("expected current-city suggestion with note to become errand, sg=%+v err=%v", errandSg, err)
	}
	snapA := svc.SnapshotForChannel(ctx, chA, time.Now(), shLoc)
	snapB := svc.SnapshotForChannel(ctx, chB, time.Now(), shLoc)
	if !strings.Contains(snapA, "阿尔法玛老城坡上小公寓") || !strings.Contains(snapA, "Bob") || !strings.Contains(snapA, "1EUR") {
		t.Fatalf("expected rich chA snapshot with base area, FX, and errand:\n%s", snapA)
	}
	if strings.Contains(snapB, "Bob") || strings.Contains(snapB, "贝伦蛋挞") {
		t.Fatalf("channel isolation breached! chB snapshot leaked chA errand:\n%s", snapB)
	}

	// Render staying postcard + zoomed/global map + passport PNGs.
	for name, fn := range map[string]func(context.Context) ([]byte, error){
		"postcard": svc.RenderBoardingPassPNG,
		"map":      svc.RenderMapPNG,
		"passport": svc.RenderPassportPNG,
	} {
		raw, rerr := fn(ctx)
		if rerr != nil {
			t.Fatalf("render %s: %v", name, rerr)
		}
		img, derr := png.Decode(bytes.NewReader(raw))
		if derr != nil || img.Bounds().Dx() < 800 {
			t.Fatalf("invalid %s PNG: err=%v bounds=%v", name, derr, img.Bounds())
		}
	}

	// Depart Lisbon by train to Porto -> distills Lisbon highlight & verifies InTransit=true, InFlight=false + Rail Ticket PNG.
	_, _ = svc.TriggerDiaryNow(ctx)
	stTrain, _, err := svc.ForceTravel(ctx, "porto", false)
	if err != nil || stTrain.TransportMode != "train" {
		t.Fatalf("expected Lisbon->Porto train transit, got %+v err=%v", stTrain, err)
	}
	presTrain := svc.BotPresence(time.Now())
	if !presTrain.InTransit || presTrain.InFlight {
		t.Fatalf("expected train transit to have InTransit=true, InFlight=false, got %+v", presTrain)
	}
	hist, _ := svc.HistorySummary(ctx, 5)
	if !strings.Contains(hist, "印象：") {
		t.Fatalf("expected distilled visit highlight in HistorySummary:\n%s", hist)
	}
	railPNG, err := svc.RenderBoardingPassPNG(ctx)
	if err != nil {
		t.Fatalf("render rail ticket: %v", err)
	}
	if _, err := png.Decode(bytes.NewReader(railPNG)); err != nil {
		t.Fatalf("decode rail ticket PNG: %v", err)
	}
}

func TestDailyMoodHintKeywordsAndDedupFallback(t *testing.T) {
	now := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)
	v := &statusView{
		st:       &model.TravelState{Status: "staying", RainStreak: 3, WeatherSummary: "中雨 10°C", WeatherTempC: 10},
		localNow: now,
		stayDay:  2,
	}
	if mood := deriveDailyMoodHint(v, now); !strings.Contains(mood, "下雨") {
		t.Fatalf("expected rain mood hint, got %q", mood)
	}
	city, _ := CityByID("tokyo")
	first := fallbackDiaryLineAvoid(v.st, city, "diary", now, "")
	second := fallbackDiaryLineAvoid(v.st, city, "diary", now, first)
	if second == "" || second == first {
		t.Fatalf("expected deduped fallback diary line distinct from %q, got %q", first, second)
	}
	svc := NewService(nil, nil, config.TravelConfig{Enabled: true}, time.UTC, "", "", nil, nil)
	svc.setCachedState(&model.TravelState{Status: "staying", CurrentCityID: "tokyo"})
	kws := svc.CurrentCityKeywords()
	if !strings.Contains(strings.Join(kws, ","), "东京") || !strings.Contains(strings.Join(kws, ","), "tokyo") {
		t.Fatalf("unexpected current city keywords: %v", kws)
	}
}

func TestRailFerryTopologyHubLayoverAndCalendarAurora(t *testing.T) {
	// 1. HubTier and CostTier metadata loaded from cities.tsv
	tokyo, _ := CityByID("tokyo")
	jeju, _ := CityByID("jeju")
	berlin, _ := CityByID("berlin")
	zurich, _ := CityByID("zurich")
	if tokyo.HubTier != 2 || jeju.HubTier != 0 || zurich.CostTier != 5 {
		t.Fatalf("unexpected hub/cost tiers: tokyo=%+v jeju=%+v zurich=%+v", tokyo, jeju, zurich)
	}

	// 2. Real-world rail/ferry topology checks (no fake ocean trains!)
	cases := [][3]string{
		{"stockholm", "helsinki", "ferry"},
		{"athens", "santorini", "ferry"},
		{"london", "paris", "train"},
		{"lisbon", "porto", "train"},
		{"edinburgh", "amsterdam", "flight"},
		{"athens", "dubrovnik", "flight"},
	}
	for _, tc := range cases {
		a, _ := CityByID(tc[0])
		b, _ := CityByID(tc[1])
		mode, _, _ := EstimateTransit(a, b)
		if mode != tc[2] {
			t.Fatalf("EstimateTransit(%s->%s) = %s, want %s", tc[0], tc[1], mode, tc[2])
		}
	}

	// 3. Long-haul secondary island -> Europe assigns a realistic connecting hub (no Jeju direct to Berlin!).
	mode, dur, dist, layover, _ := PlanTransit(jeju, berlin, false)
	if mode != "flight" || layover.ID == "" || layover.HubTier < 2 || dist < 8000 || dur < 12*time.Hour {
		t.Fatalf("expected jeju->berlin to connect via Tier-2 hub, got mode=%s dur=%v dist=%.0f layover=%+v", mode, dur, dist, layover)
	}

	// 4. Calendar cues: December Berlin Christmas market + Sunday German shop closure.
	sunDec := time.Date(2026, 12, 13, 14, 0, 0, 0, time.UTC) // Sunday
	if cue := LocalCalendarCue(berlin, sunDec); !strings.Contains(cue, "周日") || !strings.Contains(cue, "圣诞集市") {
		t.Fatalf("expected Berlin Dec Sunday calendar cues, got %q", cue)
	}

	// 5. Midnight fallback diary MUST NOT say morning "刚起" and never dump raw vibe tags.
	marrakech, _ := CityByID("marrakech")
	midnight := time.Date(2026, 12, 16, 0, 10, 0, 0, time.UTC)
	line := fallbackDiaryLineAvoid(&model.TravelState{Status: "staying"}, marrakech, "diary", midnight, "")
	if strings.Contains(line, "刚起") || strings.Contains(line, "大早上") {
		t.Fatalf("midnight fallback diary should not claim morning wake-up: %q", line)
	}

	// 6. NOAA Aurora Kp fetch & cue.
	auroraSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[["time_tag","Kp","a_running","station_count"],["2026-12-16 00:00:00.000","5.33","56","8"]]`))
	}))
	defer auroraSrv.Close()
	kp, err := FetchAuroraKp(context.Background(), auroraSrv.Client(), auroraSrv.URL)
	if err != nil || kp < 5.0 {
		t.Fatalf("expected Kp >= 5.0, got %.2f err=%v", kp, err)
	}
	tromso, _ := CityByID("tromso")
	if ac := AuroraCue(tromso, time.Date(2026, 12, 16, 22, 0, 0, 0, time.UTC), 0, kp); !strings.Contains(ac, "极光") {
		t.Fatalf("expected aurora sighting cue for clear Tromso night, got %q", ac)
	}
}

func TestPrebookTrailLuggageTTLCachePhotoAndErrandBoomerang(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	chA := model.MakeChannelID("onebot", "100001", model.ChannelGroup, "501")
	chB := model.MakeChannelID("onebot", "100001", model.ChannelGroup, "502")
	_, _ = st.EnsureChannel(ctx, chA)
	_, _ = st.EnsureChannel(ctx, chB)

	// Build a valid tiny PNG for mock Gemini image generation.
	imgObj := image.NewRGBA(image.Rect(0, 0, 32, 24))
	for y := range 24 {
		for x := range 32 {
			imgObj.Set(x, y, color.RGBA{R: 180, G: 110, B: 70, A: 255})
		}
	}
	var pngBuf bytes.Buffer
	_ = png.Encode(&pngBuf, imgObj)
	pngB64 := base64.StdEncoding.EncodeToString(pngBuf.Bytes())

	var imgCalls, diaryTurn int
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, ":generateContent") {
			imgCalls++
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"finishReason": "STOP",
					"content": map[string]any{
						"parts": []map[string]any{{
							"inlineData": map[string]any{"mimeType": "image/png", "data": pngB64},
						}},
					},
				}},
			})
			return
		}
		var body struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		allText := ""
		for _, m := range body.Messages {
			allText += m.Content + "\n"
		}
		if strings.Contains(allText, "输出紧凑 JSON") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message":       map[string]any{"content": `{"base_area":"克罗伊茨贝格老楼小公寓","spots":["东区画廊","哈克庭院","御林广场"],"day_plans":["先倒时差顺便逛楼下","去东区画廊溜达","逛圣诞集市喝热红酒"],"carry_status":""}`},
					"finish_reason": "stop",
				}},
			})
			return
		}
		diaryTurn++
		msg := "街角咖啡摊买了一杯热可可，风挺凉但喝完舒服多了"
		if diaryTurn == 1 {
			msg = "落地逛杂货店顺手淘了把轻便折叠伞，顺路躲了会儿阵雨\n[[state: 刚买了把折叠伞]]\n[[item: +柏林二手折叠伞]]"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message":       map[string]any{"content": msg},
				"finish_reason": "stop",
			}},
		})
	}))
	defer apiSrv.Close()

	weatherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"current": map[string]any{"temperature_2m": 15.0, "apparent_temperature": 14.0, "weather_code": 1, "wind_speed_10m": 10.0},
			"daily":   map[string]any{"sunrise": []string{"2026-12-16T07:30"}, "sunset": []string{"2026-12-16T17:30"}},
		})
	}))
	defer weatherSrv.Close()

	enabled := true
	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: apiSrv.URL, APIKey: "k", Model: "test-chat", TimeoutSec: 10},
		Image:   config.ModelEndpointConfig{Enabled: &enabled, BaseURL: apiSrv.URL, APIKey: "k", Model: "gemini-3.1-flash-image", TimeoutSec: 10},
	})

	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	cfg := config.TravelConfig{
		Enabled:                 true,
		HomeCity:                "hangzhou",
		RouteStyle:              "realistic",
		StayMinDays:             3,
		StayMaxDays:             4,
		JournalIntervalHours:    4,
		WeatherIntervalHours:    3,
		JournalModel:            "primary",
		AllowSuggestions:        true,
		ProactiveEnabled:        true,
		ProactiveChannels:       []string{"*"},
		ProactiveQuietStartHour: 23,
		ProactiveQuietEndHour:   9,
		ProactiveMinGapHours:    12,
	}
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	svc := NewService(st, hub, cfg, shLoc, "嘴硬短句群友", fontPath, []string{"127.0.0.1"}, nil)
	svc.weatherURL, svc.fxURL, svc.auroraURL = weatherSrv.URL, "disabled", "disabled"
	svc.SetDisableLiveBuzz(true)
	svc.proactiveStagger = -1
	disp := &captureDispatcher{}
	svc.SetHooks(disp, allowAllFilter{})

	// 1. Arrive in Berlin -> writes diary with [[state]] + [[item]] -> verify luggage & TTL.
	if _, _, err := svc.ForceTravel(ctx, "berlin", true); err != nil {
		t.Fatalf("force arrive berlin: %v", err)
	}
	curSt, _ := st.GetTravelState(ctx)
	if items := parseLuggage(curSt.LuggageJSON); len(items) != 1 || items[0] != "柏林二手折叠伞" {
		t.Fatalf("expected luggage item recorded, got %v", items)
	}
	if curSt.CarryStatusTTL != 3 {
		t.Fatalf("expected CarryStatusTTL=3, got %d", curSt.CarryStatusTTL)
	}
	// After 3 more diary entries without new state, stale CarryStatus auto-expires!
	for range 3 {
		_, _ = svc.TriggerDiaryNow(ctx)
	}
	curSt, _ = st.GetTravelState(ctx)
	if sp := parseStayProfile(curSt.StayJSON); sp != nil && sp.CarryStatus != "" {
		t.Fatalf("expected CarryStatus to auto-expire after TTL, still %q", sp.CarryStatus)
	}

	// 2. Pre-booking next city within 36h before departure & trail in SnapshotForChannel.
	now := time.Now()
	curSt.ArrivedAt = now.Add(-48 * time.Hour)
	curSt.DepartAt = now.Add(20 * time.Hour)
	curSt.PlannedNextCityID = ""
	_ = svc.saveState(ctx, curSt)
	if err := svc.Tick(ctx, now); err != nil {
		t.Fatalf("tick prebook: %v", err)
	}
	curSt, _ = st.GetTravelState(ctx)
	if curSt.PlannedNextCityID == "" || curSt.PlannedNextCityID == "berlin" {
		t.Fatalf("expected PlannedNextCityID pre-booked within 36h, got %q", curSt.PlannedNextCityID)
	}
	// Member suggestion >6h before departure rebooks PlannedNextCityID responsively!
	if _, _, err := svc.SuggestNext(ctx, chA, "u1", "Alice", "vienna", "去听音乐会"); err != nil {
		t.Fatalf("suggest vienna: %v", err)
	}
	curSt, _ = st.GetTravelState(ctx)
	if curSt.PlannedNextCityID != "vienna" {
		t.Fatalf("expected member suggestion to rebook PlannedNextCityID=vienna, got %q", curSt.PlannedNextCityID)
	}
	snapA := svc.SnapshotForChannel(ctx, chA, now, shLoc)
	if !strings.Contains(snapA, "刚走过:") || !strings.Contains(snapA, "已定下站: 维也纳") || !strings.Contains(snapA, "柏林二手折叠伞") {
		t.Fatalf("expected trail, planned next stop, and luggage in snapshot:\n%s", snapA)
	}

	// 3. Candid photo album: generates once, caches on 2nd call, embeds into postcard PNG!
	raw1, mime1, cap1, cached1, err := svc.TakeOrGetPhoto(ctx, "街头")
	if err != nil || len(raw1) == 0 || cached1 || imgCalls != 1 || mime1 == "" || cap1 == "" {
		t.Fatalf("first photo gen failed: len=%d mime=%q cap=%q cached=%v calls=%d err=%v", len(raw1), mime1, cap1, cached1, imgCalls, err)
	}
	raw2, _, _, cached2, err := svc.TakeOrGetPhoto(ctx, "街头")
	if err != nil || !cached2 || len(raw2) == 0 || imgCalls != 1 {
		t.Fatalf("expected second same-scene photo to hit cache without extra image call: cached=%v calls=%d err=%v", cached2, imgCalls, err)
	}
	postPNG, err := svc.RenderBoardingPassPNG(ctx)
	if err != nil {
		t.Fatalf("render postcard with embedded photo: %v", err)
	}
	if _, err := png.Decode(bytes.NewReader(postPNG)); err != nil {
		t.Fatalf("decode photo-embedded postcard PNG: %v", err)
	}

	// 4. Channel-scoped errand boomerang dispatches ONLY to chA (never chB) and marks errand completed!
	sg, _, err := svc.AddErrand(ctx, chA, "u2", "Bob", "帮看圣诞集市热红酒好不好喝")
	if err != nil {
		t.Fatalf("add errand: %v", err)
	}
	// Backdate the test errand strictly older than sg (even when dayCST wraps to tomorrow 15:00 CST)
	// so it is deterministically selected first for boomerang during daytime CST regardless of wall-clock hour.
	dayCST := time.Date(now.Year(), now.Month(), now.Day(), 15, 0, 0, 0, shLoc)
	if dayCST.Before(now) {
		dayCST = dayCST.Add(24 * time.Hour)
	}
	_ = st.AddTravelSuggestion(ctx, &model.TravelSuggestion{
		ChannelID: chA, MemberID: "u2", MemberName: "Bob", CityID: "berlin", CityName: "柏林",
		Kind: "errand", Note: "顺路试试烤肠", Status: "pending", CreatedAt: dayCST.Add(-36 * time.Hour),
	})
	_ = sg
	curSt.ArrivedAt = dayCST.Add(-30 * time.Hour)
	curSt.DepartAt = dayCST.Add(48 * time.Hour)
	curSt.LastJournalAt = dayCST
	curSt.WeatherUpdatedAt = dayCST
	_ = svc.saveState(ctx, curSt)
	if err := svc.Tick(ctx, dayCST); err != nil {
		t.Fatalf("tick errand boomerang: %v", err)
	}
	evs := disp.Events()
	foundA, leakedB := false, false
	for _, ev := range evs {
		if ev.ChannelID == chA && strings.Contains(ev.Prompt, "顺路试试烤肠") {
			foundA = true
		}
		if ev.ChannelID == chB && strings.Contains(ev.Prompt, "顺路试试烤肠") {
			leakedB = true
		}
	}
	if !foundA || leakedB {
		t.Fatalf("expected channel-scoped errand boomerang for chA only, foundA=%v leakedB=%v events=%+v", foundA, leakedB, evs)
	}
	// Explicit CompleteChannelErrands clears remaining pending errands in chA.
	nDone, _, err := svc.CompleteChannelErrands(ctx, chA)
	if err != nil || nDone < 1 {
		t.Fatalf("expected CompleteChannelErrands to mark remaining errand done, n=%d err=%v", nDone, err)
	}
}

func TestTravelConcurrentTicksRace(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	svc := NewService(st, nil, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou", RouteStyle: "realistic", StayMinDays: 3, StayMaxDays: 5,
		WeatherIntervalHours: 24, JournalIntervalHours: 24,
	}, shLoc, "简洁群友", "", []string{"127.0.0.1"}, nil)
	defer svc.Close()

	now := time.Now()
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				_ = svc.Tick(ctx, now)
			} else {
				_ = svc.SnapshotForChannel(ctx, model.ChannelID("onebot:1:group:100"), now, shLoc)
			}
		}(i)
	}
	wg.Wait()
}

func TestJetLagInternationalDateLineWrap(t *testing.T) {
	tokyoLoc := loadCityLocation("Asia/Tokyo")
	honoluluLoc := loadCityLocation("Pacific/Honolulu")
	aucklandLoc := loadCityLocation("Pacific/Auckland")
	sfLoc := loadCityLocation("America/Los_Angeles")

	cases := []struct {
		name    string
		fromLoc *time.Location
		toLoc   *time.Location
		now     time.Time
		want    int
	}{
		{
			name:    "Tokyo to Honolulu (+5h across Date Line)",
			fromLoc: tokyoLoc,
			toLoc:   honoluluLoc,
			now:     time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC),
			want:    5,
		},
		{
			name:    "Auckland NZDT to Honolulu (+1h across Date Line)",
			fromLoc: aucklandLoc,
			toLoc:   honoluluLoc,
			now:     time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC),
			want:    1,
		},
		{
			name:    "Tokyo to San Francisco PDT (+8h across Date Line)",
			fromLoc: tokyoLoc,
			toLoc:   sfLoc,
			now:     time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC),
			want:    8,
		},
		{
			name:    "Honolulu to Tokyo (-5h across Date Line)",
			fromLoc: honoluluLoc,
			toLoc:   tokyoLoc,
			now:     time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC),
			want:    -5,
		},
	}

	for _, tc := range cases {
		st := &model.TravelState{
			Status:          "staying",
			LegCount:        2,
			ArrivedAt:       tc.now.Add(-2 * time.Hour),
			PrevTZOffsetSec: tzOffset(tc.now, tc.fromLoc),
		}
		got := jetLagDeltaHoursWithLoc(st, tc.toLoc, tc.now)
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestServiceCloseNoRaceWithProactiveStagger(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	chA := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "901")
	chB := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "902")
	_, _ = st.EnsureChannel(ctx, chA)
	_, _ = st.EnsureChannel(ctx, chB)

	svc := NewService(st, nil, config.TravelConfig{
		Enabled:                 true,
		HomeCity:                "hangzhou",
		ProactiveEnabled:        true,
		ProactiveChannels:       []string{"901", "902"},
		ProactiveQuietStartHour: 23,
		ProactiveQuietEndHour:   9,
		ProactiveMinGapHours:    0,
	}, time.UTC, "", "", nil, nil)
	svc.proactiveStagger = 10 * time.Millisecond
	svc.SetHooks(&captureDispatcher{}, allowAllFilter{})

	city, _ := CityByID("lisbon")
	now := time.Date(2026, 7, 15, 14, 0, 0, 0, time.UTC)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localSt := &model.TravelState{Status: "staying", CurrentCityID: "lisbon", ArrivedAt: now}
			svc.maybeDispatchProactive(ctx, localSt, city, "arrival", "", now)
		}()
	}
	svc.Close()
	wg.Wait()
	// Calling Close again must be safe and idempotent.
	svc.Close()
}

func TestDetailedStatusInTransitUsesNowAndDestinationHint(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	chA := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "910")
	_, _ = st.EnsureChannel(ctx, chA)
	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	svc := NewService(st, nil, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou", AllowSuggestions: true,
	}, shLoc, "", "", nil, nil)
	defer svc.Close()

	baseNow := time.Date(2026, 6, 10, 12, 0, 0, 0, shLoc)
	ts, err := svc.EnsureState(ctx, baseNow)
	if err != nil {
		t.Fatalf("EnsureState: %v", err)
	}
	// Seed a channel suggestion for destination (lisbon) and a different one for origin (hangzhou).
	_ = st.AddTravelSuggestion(ctx, &model.TravelSuggestion{
		ChannelID: chA, MemberID: "u1", MemberName: "DestAlice", CityID: "lisbon", CityName: "里斯本",
		Kind: "next_city", Note: "看电车", Status: "selected", CreatedAt: baseNow,
	})
	_ = st.AddTravelSuggestion(ctx, &model.TravelSuggestion{
		ChannelID: chA, MemberID: "u2", MemberName: "OriginBob", CityID: "hangzhou", CityName: "杭州",
		Kind: "next_city", Note: "西湖", Status: "visited", CreatedAt: baseNow,
	})

	ts.Status = "in_transit"
	ts.NextCityID = "lisbon"
	ts.TransportMode = "flight"
	ts.DepartAt = baseNow
	ts.TransitETA = baseNow.Add(3 * time.Hour)
	if err := svc.saveState(ctx, ts); err != nil {
		t.Fatalf("saveState: %v", err)
	}

	// Pass synthetic now = 2h before ETA (far in the past relative to wall clock).
	queryNow := baseNow.Add(1 * time.Hour)
	out, err := svc.DetailedStatus(ctx, chA, queryNow)
	if err != nil {
		t.Fatalf("DetailedStatus: %v", err)
	}
	if !strings.Contains(out, "剩余约 2小时") {
		t.Fatalf("expected DetailedStatus to compute remaining duration from passed now (2小时), got:\n%s", out)
	}
	if !strings.Contains(out, "DestAlice") || strings.Contains(out, "OriginBob") {
		t.Fatalf("expected DetailedStatus in transit to show destination hint DestAlice (not OriginBob), got:\n%s", out)
	}
}

func TestFormatArrivalDayTagDateLineAndMultiDay(t *testing.T) {
	tokyoLoc := loadCityLocation("Asia/Tokyo")
	honoluluLoc := loadCityLocation("Pacific/Honolulu")
	nyLoc := loadCityLocation("America/New_York")

	// Same calendar day -> ""
	depSame := time.Date(2026, 7, 10, 21, 0, 0, 0, tokyoLoc)
	arrSame := depSame.Add(8 * time.Hour).In(honoluluLoc) // 2026-07-10 10:00 HST
	if got := formatArrivalDayTag(depSame, arrSame); got != "" {
		t.Fatalf("same-day arrival got %q, want empty", got)
	}

	// Westbound Date Line arrival on previous local calendar day -> " -1d"
	depWest := time.Date(2026, 7, 10, 10, 0, 0, 0, tokyoLoc)
	arrWest := depWest.Add(7 * time.Hour).In(honoluluLoc) // 2026-07-09 22:00 HST
	if got := formatArrivalDayTag(depWest, arrWest); got != " -1d" {
		t.Fatalf("westbound Date Line arrival got %q, want %q", got, " -1d")
	}

	// Eastbound multi-day arrival (+2 calendar days) -> " +2d"
	depEast := time.Date(2026, 7, 10, 23, 0, 0, 0, nyLoc)
	arrEast := depEast.Add(16 * time.Hour).In(tokyoLoc) // 2026-07-12 04:00 JST
	if got := formatArrivalDayTag(depEast, arrEast); got != " +2d" {
		t.Fatalf("multi-day arrival got %q, want %q", got, " +2d")
	}

	// Cross-year westbound (-1d)
	depNewYear := time.Date(2027, 1, 1, 10, 0, 0, 0, tokyoLoc)
	arrNewYear := depNewYear.Add(7 * time.Hour).In(honoluluLoc) // 2026-12-31 22:00 HST
	if got := formatArrivalDayTag(depNewYear, arrNewYear); got != " -1d" {
		t.Fatalf("cross-year westbound arrival got %q, want %q", got, " -1d")
	}
}

func TestForceTravelSameCityRejected(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	svc := NewService(st, nil, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou",
	}, time.UTC, "", "", nil, nil)
	defer svc.Close()

	if _, err := svc.EnsureState(ctx, time.Now()); err != nil {
		t.Fatalf("EnsureState: %v", err)
	}
	beforeVisits, _ := st.ListTravelVisits(ctx, 10, false)

	if _, _, err := svc.ForceTravel(ctx, "hangzhou", true); err == nil {
		t.Fatal("expected ForceTravel(hangzhou, instant=true) to fail when already in hangzhou")
	}
	if _, _, err := svc.ForceTravel(ctx, "hangzhou", false); err == nil {
		t.Fatal("expected ForceTravel(hangzhou, instant=false) to fail when already in hangzhou")
	}

	afterVisits, _ := st.ListTravelVisits(ctx, 10, false)
	if len(afterVisits) != len(beforeVisits) {
		t.Fatalf("same-city ForceTravel should not insert duplicate visits: before=%d after=%d", len(beforeVisits), len(afterVisits))
	}
	curSt, _ := st.GetTravelState(ctx)
	if curSt.Status != "staying" || curSt.CurrentCityID != "hangzhou" {
		t.Fatalf("same-city ForceTravel mutated state unexpectedly: %+v", curSt)
	}
}

type offlineAwareDispatcher struct {
	captureDispatcher
	connected bool
}

func (d *offlineAwareDispatcher) IsTransportConnected() bool { return d.connected }

func TestTravelProactiveDeferredWhenTransportDisconnected(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "991")
	_, _ = st.EnsureChannel(ctx, ch)

	svc := NewService(st, nil, config.TravelConfig{
		Enabled: true, HomeCity: "hangzhou",
		ProactiveEnabled: true, ProactiveChannels: []string{"991"},
		ProactiveQuietStartHour: 23, ProactiveQuietEndHour: 9,
	}, time.UTC, "", "", nil, nil)
	defer svc.Close()

	disp := &offlineAwareDispatcher{connected: false}
	svc.SetHooks(disp, allowAllFilter{})
	city, _ := CityByID("lisbon")
	now := time.Date(2026, 7, 15, 14, 0, 0, 0, time.UTC)

	dispatched, blocked := svc.maybeDispatchProactive(ctx, &model.TravelState{Status: "staying", CurrentCityID: "lisbon", ArrivedAt: now}, city, "arrival", "", now)
	if dispatched || !blocked {
		t.Fatalf("expected arrival deferred (dispatched=false, blocked=true) while disconnected, got dispatched=%v blocked=%v", dispatched, blocked)
	}
	if len(disp.Events()) != 0 {
		t.Fatalf("expected 0 dispatched events while offline, got %d", len(disp.Events()))
	}

	disp.connected = true
	dispatched, blocked = svc.maybeDispatchProactive(ctx, &model.TravelState{Status: "staying", CurrentCityID: "lisbon", ArrivedAt: now}, city, "arrival", "", now)
	if !dispatched || blocked {
		t.Fatalf("expected arrival dispatched once reconnected, got dispatched=%v blocked=%v", dispatched, blocked)
	}
	if len(disp.Events()) != 1 {
		t.Fatalf("expected 1 dispatched event after reconnect, got %d", len(disp.Events()))
	}
}
