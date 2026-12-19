package steam

import (
	"bytes"
	"context"
	"encoding/json"
	"image/png"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

type captureDispatcher struct {
	mu  sync.Mutex
	evs []model.SystemTriggerEvent
}

func (d *captureDispatcher) DispatchSystem(ev model.SystemTriggerEvent) {
	d.mu.Lock()
	d.evs = append(d.evs, ev)
	d.mu.Unlock()
}

func (d *captureDispatcher) snapshot() []model.SystemTriggerEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]model.SystemTriggerEvent, len(d.evs))
	copy(out, d.evs)
	return out
}

type allowAllFilter struct{}

func (allowAllFilter) ChannelAllowed(model.ChannelID) bool { return true }

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestParseAppIDAndEvaluate(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"https://store.steampowered.com/app/1245620/ELDEN_RING/?snr=1_5", 1245620, true},
		{"store.steampowered.com/app/2358720/", 2358720, true},
		{"1091500", 1091500, true},
		{"黑神话悟空", 0, false},
		{"", 0, false},
	}
	for _, tc := range cases {
		got, ok := ParseAppID(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("ParseAppID(%q) = (%d, %v), want (%d, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}

	now := time.Date(2026, 6, 25, 14, 0, 0, 0, time.UTC)

	// New historical low (strictly cheaper than previous external historical low)
	ev := Evaluate(model.SteamGame{
		AppID: 1245620, NameCN: "艾尔登法环",
		InitialFen: 29800, FinalFen: 14900, DiscountPct: 50,
		HistLowFen: 17880, HistLowCut: 40, HistLowSource: "augmented_steam",
		HistLowAt: now.Add(-60 * 24 * time.Hour),
	}, now)
	if ev.Status != StatusNewLow || ev.StatusLabel != "新史低" {
		t.Fatalf("expected new_low, got %+v", ev)
	}

	// Match historical low (within ±¥1 tolerance)
	ev = Evaluate(model.SteamGame{
		AppID: 1091500, NameCN: "赛博朋克 2077",
		InitialFen: 29800, FinalFen: 14900, DiscountPct: 50,
		HistLowFen: 14850, HistLowCut: 50, HistLowSource: "itad",
		HistLowAt: now.Add(-90 * 24 * time.Hour),
	}, now)
	if ev.Status != StatusMatchLow || ev.StatusLabel != "平史低" {
		t.Fatalf("expected match_low, got %+v", ev)
	}

	// Near low (within 10%)
	ev = Evaluate(model.SteamGame{
		AppID: 292030, NameCN: "巫师 3",
		InitialFen: 14900, FinalFen: 3200, DiscountPct: 79,
		HistLowFen: 2980, HistLowCut: 80, HistLowSource: "augmented_steam",
		HistLowAt: now.Add(-120 * 24 * time.Hour),
	}, now)
	if ev.Status != StatusNearLow {
		t.Fatalf("expected near_low, got %+v", ev)
	}

	// Local observed fallback when external historical low unavailable
	ev = Evaluate(model.SteamGame{
		AppID: 2358720, NameCN: "黑神话：悟空",
		InitialFen: 26800, FinalFen: 21440, DiscountPct: 20,
		ObservedLowFen: 21440, ObservedLowAt: now,
	}, now)
	if ev.Status != StatusMatchLow || ev.EffLowSrc != "本地观测低价" {
		t.Fatalf("expected observed low fallback, got %+v", ev)
	}
}

func TestLookupWatchlistTickAndSaleCycleDedup(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	var (
		mu          sync.Mutex
		curPriceFen int64 = 17880
		curCut            = 40
		augHits           = 0
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		price, cut := curPriceFen, curCut
		mu.Unlock()
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/storesearch"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{"id": 1245620, "name": "ELDEN RING", "price": map[string]any{"initial": 29800, "final": price}},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/api/appdetails"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"1245620": map[string]any{
					"success": true,
					"data": map[string]any{
						"type":              "game",
						"name":              "艾尔登法环",
						"is_free":           false,
						"short_description": "褪色者，踏上交界地成为艾尔登之王。",
						"header_image":      "https://shared.fastly.steamstatic.com/store_item_assets/steam/apps/1245620/header.jpg",
						"release_date":      map[string]any{"date": "2022年2月25日"},
						"price_overview": map[string]any{
							"currency":         "CNY",
							"initial":          29800,
							"final":            price,
							"discount_percent": cut,
						},
					},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/appreviews/1245620"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"query_summary": map[string]any{
					"review_score_desc": "Very Positive",
					"total_positive":    690000,
					"total_negative":    50000,
					"total_reviews":     740000,
				},
			})
		case r.URL.Path == "/prices/v2":
			mu.Lock()
			augHits++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"prices": map[string]any{
					"app/1245620": map[string]any{
						"lowest": map[string]any{
							"price":     map[string]any{"amountInt": 17880, "currency": "CNY"},
							"cut":       40,
							"timestamp": "2025-12-20T18:00:00Z",
						},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	loc := time.FixedZone("CST", 8*3600)
	enabled := true
	cfg := config.SteamConfig{
		Enabled:           &enabled,
		Country:           "CN",
		Lang:              "schinese",
		CheckIntervalMin:  5,
		MaxWatchesPerChan: 30,
		QuietStartHour:    23,
		QuietEndHour:      9,
		SaleDedupDays:     14,
	}
	svc := NewService(st, cfg, loc, "", []string{"127.0.0.1"}, "", nil)
	defer svc.Close()
	svc.client.setBases(srv.URL, srv.URL, srv.URL, srv.URL)
	disp := &captureDispatcher{}
	svc.SetHooks(disp, allowAllFilter{})

	// 1. Lookup resolves title -> live CN price + historical low + reviews
	ev, _, err := svc.Lookup(ctx, "ELDEN RING")
	if err != nil {
		t.Fatalf("Lookup failed: %v", err)
	}
	if ev.Game.AppID != 1245620 || ev.Status != StatusMatchLow || ev.Game.ReviewPct != 93 {
		t.Fatalf("unexpected lookup result: %+v", ev)
	}

	// 2. Watch added to channel A; channel B stays isolated
	chA := model.ChannelID("onebot:10001:group:1001")
	chB := model.ChannelID("onebot:10001:group:1002")
	watch, _, updated, err := svc.Watch(ctx, chA, "u1", "小明", "1245620", ModeMatchLow, 0, 0, "等史低入坑")
	if err != nil || updated || watch.ID <= 0 {
		t.Fatalf("Watch failed: w=%+v updated=%v err=%v", watch, updated, err)
	}
	if wB, _, err := svc.ListChannelWatches(ctx, chB); err != nil || len(wB) != 0 {
		t.Fatalf("channel isolation broken: chB got %+v err=%v", wB, err)
	}

	// 3. Quiet hours (02:00 local) must NOT fire alert
	night := time.Date(2026, 6, 25, 2, 0, 0, 0, loc)
	if err := svc.Tick(ctx, night); err != nil {
		t.Fatalf("night Tick failed: %v", err)
	}
	if got := disp.snapshot(); len(got) != 0 {
		t.Fatalf("expected 0 alerts during quiet hours, got %d", len(got))
	}

	// 4. Morning (10:00 local) fires alert once
	day1 := time.Date(2026, 6, 25, 10, 0, 0, 0, loc)
	if err := svc.Tick(ctx, day1); err != nil {
		t.Fatalf("day1 Tick failed: %v", err)
	}
	if got := disp.snapshot(); len(got) != 1 || got[0].ChannelID != chA || got[0].Kind != "steam_alert" {
		t.Fatalf("expected 1 steam_alert for chA, got %+v", got)
	}

	// 5. Next day inside the same sale at same price must be deduplicated (no spam)
	day2 := day1.Add(24 * time.Hour)
	if err := svc.Tick(ctx, day2); err != nil {
		t.Fatalf("day2 Tick failed: %v", err)
	}
	if got := disp.snapshot(); len(got) != 1 {
		t.Fatalf("expected dedup inside same sale cycle, got %d alerts", len(got))
	}

	// 6. Deeper price cut during the same sale (new low ¥149) MUST trigger a second alert
	mu.Lock()
	curPriceFen, curCut = 14900, 50
	mu.Unlock()
	day3 := day2.Add(2 * time.Hour)
	if err := svc.Tick(ctx, day3); err != nil {
		t.Fatalf("day3 Tick failed: %v", err)
	}
	if got := disp.snapshot(); len(got) != 2 || !strings.Contains(got[1].Prompt, "¥149") {
		t.Fatalf("expected 2nd alert on deeper price cut, got %+v", got)
	}

	// 7. Unwatch removes rule cleanly
	if n, err := svc.Unwatch(ctx, chA, 0, "艾尔登"); err != nil || n != 1 {
		t.Fatalf("Unwatch failed: n=%d err=%v", n, err)
	}
}

func TestPopularDealsAndDailyDigest(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	chA := model.ChannelID("onebot:10001:group:2001")
	if _, err := st.EnsureChannel(ctx, chA); err != nil {
		t.Fatalf("EnsureChannel: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/search/results"):
			html := `
			<a class="search_result_row" data-ds-appid="1091500">
				<span class="title">赛博朋克 2077</span>
				<span class="search_review_summary" data-tooltip-html="特别好评&lt;br&gt;此游戏的 720,000 篇用户评测中有 85% 为好评。"></span>
				<div class="discount_pct">-55%</div>
				<div class="discount_original_price">¥ 298.00</div>
				<div class="discount_final_price">¥ 134.10</div>
			</a>
			<a class="search_result_row" data-ds-appid="999999">
				<span class="title">冷门杂鱼</span>
				<span class="search_review_summary" data-tooltip-html="好评&lt;br&gt;此游戏的 120 篇用户评测中有 82% 为好评。"></span>
				<div class="discount_pct">-80%</div>
				<div class="discount_original_price">¥ 50.00</div>
				<div class="discount_final_price">¥ 10.00</div>
			</a>`
			_ = json.NewEncoder(w).Encode(map[string]any{"success": 1, "results_html": html})
		case r.URL.Path == "/prices/v2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"prices": map[string]any{
					"app/1091500": map[string]any{
						"lowest": map[string]any{
							"price":     map[string]any{"amountInt": 14900, "currency": "CNY"},
							"cut":       50,
							"timestamp": "2025-11-28T18:00:00Z",
						},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	loc := time.FixedZone("CST", 8*3600)
	enabled := true
	cfg := config.SteamConfig{
		Enabled:             &enabled,
		Country:             "CN",
		Lang:                "schinese",
		ProactiveEnabled:    true,
		ProactiveChannels:   []string{"2001"},
		DealsHour:           20,
		DealsMinute:         0,
		QuietStartHour:      23,
		QuietEndHour:        9,
		DealsMinReviews:     1000,
		DealsMinRatingPct:   80,
		DealsMinDiscountPct: 30,
		DealsMaxItems:       8,
		SaleDedupDays:       14,
	}
	svc := NewService(st, cfg, loc, "", []string{"127.0.0.1"}, "", nil)
	defer svc.Close()
	svc.client.setBases(srv.URL, srv.URL, srv.URL, srv.URL)
	disp := &captureDispatcher{}
	svc.SetHooks(disp, allowAllFilter{})

	// 20:05 local triggers daily deals digest once; low-review game 999999 is filtered out.
	now := time.Date(2026, 6, 25, 20, 5, 0, 0, loc)
	if err := svc.Tick(ctx, now); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}
	got := disp.snapshot()
	if len(got) != 1 || got[0].ChannelID != chA || got[0].Kind != "steam_deals" {
		t.Fatalf("expected 1 steam_deals dispatch, got %+v", got)
	}
	if !strings.Contains(got[0].Prompt, "赛博朋克 2077") || strings.Contains(got[0].Prompt, "冷门杂鱼") {
		t.Fatalf("unexpected deals prompt filtering: %s", got[0].Prompt)
	}

	// Next day at 20:05 with same price must be suppressed by steam_deal_dispatches dedup
	nextDay := now.Add(24 * time.Hour)
	if err := svc.Tick(ctx, nextDay); err != nil {
		t.Fatalf("nextDay Tick failed: %v", err)
	}
	if len(disp.snapshot()) != 1 {
		t.Fatalf("expected deals dedup on next day, got %d dispatches", len(disp.snapshot()))
	}
}

func TestITADAndGGDealsProviders(t *testing.T) {
	ctx := context.Background()
	var ggHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/lookup/id/shop/61/v1":
			_ = json.NewEncoder(w).Encode(map[string]string{"app/1245620": "uuid-elden"})
		case "/games/historylow/v1":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id": "uuid-elden",
					"low": map[string]any{
						"price":     map[string]any{"amountInt": 3999, "currency": "USD"},
						"cut":       40,
						"timestamp": "2025-12-20T00:00:00Z",
					},
				},
			})
		case "/v1/prices/by-steam-app-id/":
			ggHits++
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"2358720": map[string]any{
						"prices": map[string]any{"historicalRetail": "47.99", "currency": "USD"},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cli := NewClient([]string{"127.0.0.1"}, "")
	cli.setBases(srv.URL, srv.URL, srv.URL, srv.URL)

	res := cli.FetchHistoricalLows(ctx, []int64{1245620, 2358720}, "US", "fake-itad-key", "fake-gg-key", nil)
	if res[1245620].Source != "itad" || res[1245620].LowFen != 3999 || res[1245620].ITADID != "uuid-elden" || res[1245620].Currency != "USD" {
		t.Fatalf("unexpected ITAD result: %+v", res[1245620])
	}
	if res[2358720].Source != "ggdeals" || res[2358720].LowFen != 4799 || res[2358720].Currency != "USD" {
		t.Fatalf("unexpected GG.deals result: %+v", res[2358720])
	}
	if ggHits != 1 {
		t.Fatalf("expected 1 GG.deals hit for US, got %d", ggHits)
	}
}

func TestHistoricalLowCurrencyVerificationAndGGDealsSkip(t *testing.T) {
	ctx := context.Background()
	var ggCalls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/lookup/id/shop/61/v1":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"app/1001": "uuid-1001",
				"app/1002": "uuid-1002",
			})
		case "/games/historylow/v1":
			// 1001 returns wrong USD currency for CN (must be discarded and fall through to Augmented Steam);
			// 1002 returns valid CNY currency.
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": "uuid-1001", "low": map[string]any{"price": map[string]any{"amountInt": 2999, "currency": "USD"}, "cut": 50}},
				{"id": "uuid-1002", "low": map[string]any{"price": map[string]any{"amountInt": 9900, "currency": "CNY"}, "cut": 50}},
			})
		case "/v1/prices/by-steam-app-id/":
			ggCalls++
			// For US test, return wrong EUR currency for 2001 and valid USD for 2002.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"2001": map[string]any{"prices": map[string]any{"historicalRetail": "19.99", "currency": "EUR"}},
					"2002": map[string]any{"prices": map[string]any{"historicalRetail": "24.99", "currency": "USD"}},
				},
			})
		case "/prices/v2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"prices": map[string]any{
					"app/1001": map[string]any{"lowest": map[string]any{"price": map[string]any{"amountInt": 14900, "currency": "CNY"}, "cut": 50}},
					"app/1003": map[string]any{"lowest": map[string]any{"price": map[string]any{"amountInt": 1999, "currency": "USD"}, "cut": 50}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cli := NewClient([]string{"127.0.0.1"}, "")
	cli.setBases(srv.URL, srv.URL, srv.URL, srv.URL)

	// For CN: GG.deals must be skipped completely; ITAD USD result for 1001 discarded & filled by AS CNY;
	// AS USD result for 1003 discarded.
	resCN := cli.FetchHistoricalLows(ctx, []int64{1001, 1002, 1003}, "CN", "itad-key", "gg-key", nil)
	if ggCalls != 0 {
		t.Fatalf("expected GG.deals to be skipped for CN, got %d calls", ggCalls)
	}
	if resCN[1001].Source != "augmented_steam" || resCN[1001].LowFen != 14900 || resCN[1001].Currency != "CNY" {
		t.Fatalf("expected 1001 to discard ITAD USD and fall back to AS CNY, got %+v", resCN[1001])
	}
	if resCN[1002].Source != "itad" || resCN[1002].LowFen != 9900 || resCN[1002].Currency != "CNY" {
		t.Fatalf("expected 1002 ITAD CNY, got %+v", resCN[1002])
	}
	if _, exists := resCN[1003]; exists {
		t.Fatalf("expected 1003 AS USD result to be discarded for CN, got %+v", resCN[1003])
	}

	// For US: GG.deals discards EUR (2001) and keeps USD (2002).
	resUS := cli.FetchHistoricalLows(ctx, []int64{2001, 2002}, "US", "", "gg-key", nil)
	if ggCalls != 1 {
		t.Fatalf("expected 1 GG.deals call for US, got %d", ggCalls)
	}
	if _, exists := resUS[2001]; exists {
		t.Fatalf("expected GG.deals EUR result for 2001 to be discarded for US, got %+v", resUS[2001])
	}
	if resUS[2002].Source != "ggdeals" || resUS[2002].LowFen != 2499 || resUS[2002].Currency != "USD" {
		t.Fatalf("expected GG.deals USD result for 2002, got %+v", resUS[2002])
	}
}

func TestFetchSpecialsCandidatesReturnsErrorOnHTTPFailures(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	chA := model.ChannelID("onebot:10001:group:3001")
	_, _ = st.EnsureChannel(ctx, chA)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	defer srv.Close()

	cli := NewClient([]string{"127.0.0.1"}, "")
	cli.setBases(srv.URL, srv.URL, srv.URL, srv.URL)
	if _, err := cli.FetchSpecialsCandidates(ctx, "CN", "schinese", 20); err == nil {
		t.Fatal("expected FetchSpecialsCandidates to return error when both endpoints return HTTP 429")
	}

	loc := time.FixedZone("CST", 8*3600)
	enabled := true
	svc := NewService(st, config.SteamConfig{
		Enabled:           &enabled,
		Country:           "CN",
		Lang:              "schinese",
		ProactiveEnabled:  true,
		ProactiveChannels: []string{"3001"},
		DealsHour:         20,
		DealsMinute:       0,
	}, loc, "", []string{"127.0.0.1"}, "", nil)
	defer svc.Close()
	svc.client.setBases(srv.URL, srv.URL, srv.URL, srv.URL)
	svc.SetHooks(&captureDispatcher{}, allowAllFilter{})

	now := time.Date(2026, 6, 25, 20, 5, 0, 0, loc)
	if err := svc.maybeDispatchDailyDeals(ctx, now, now, svc.cfg); err == nil {
		t.Fatal("expected maybeDispatchDailyDeals to propagate HTTP 429 error")
	}
	if last, _ := st.GetMeta(ctx, "steam_deals_last_day"); last != "" {
		t.Fatalf("expected steam_deals_last_day not set on HTTP error, got %q", last)
	}
}

func TestEvaluateAndRenderNewLowPreservesPriorLowDelta(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 25, 14, 0, 0, 0, time.UTC)
	histAt := now.Add(-60 * 24 * time.Hour)

	// Simulate post-LookupByAppID state where ObservedLowFen was updated to FinalFen (14900)
	// while prior external HistLowFen is 17880.
	g := model.SteamGame{
		AppID:           1245620,
		NameCN:          "艾尔登法环",
		InitialFen:      29800,
		FinalFen:        14900,
		DiscountPct:     50,
		HistLowFen:      17880,
		HistLowCut:      40,
		HistLowSource:   "augmented_steam",
		HistLowAt:       histAt,
		ObservedLowFen:  14900,
		ObservedLowAt:   now,
		ReviewPct:       93,
		ReviewTotal:     740000,
		ReviewScoreDesc: "特别好评",
	}
	ev := Evaluate(g, now)
	if ev.Status != StatusNewLow || ev.StatusLabel != "新史低" {
		t.Fatalf("expected StatusNewLow, got %+v", ev)
	}
	if ev.EffLowFen != 17880 || ev.PrevHistLowFen != 17880 || ev.EffLowSrc != "ITAD/AS 史低" {
		t.Fatalf("expected EffLowFen anchored to prior external low 17880 with accurate source, got %+v", ev)
	}
	deltaMain, deltaSub, _ := gameCardDelta(ev)
	if deltaMain != "-¥29.8" || !strings.Contains(deltaSub, "低于前史低") {
		t.Fatalf("unexpected StatusNewLow card delta: main=%q sub=%q", deltaMain, deltaSub)
	}

	// Render the card PNG cleanly.
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	svc := NewService(nil, config.SteamConfig{}, time.UTC, fontPath, nil, "", nil)
	defer svc.Close()
	pngBytes, err := svc.RenderGameCardPNG(ctx, ev)
	if err != nil {
		t.Fatalf("RenderGameCardPNG failed: %v", err)
	}
	img, err := png.Decode(bytes.NewReader(pngBytes))
	if err != nil || img.Bounds().Dx() < 800 {
		t.Fatalf("invalid rendered game card PNG: err=%v bounds=%v", err, img.Bounds())
	}

	// Once sale ends (FinalFen=29800), lower local ObservedLowFen=14900 should be adopted with "本地观测低价" source.
	gAfter := g
	gAfter.FinalFen = 29800
	gAfter.DiscountPct = 0
	evAfter := Evaluate(gAfter, now.Add(10*24*time.Hour))
	if evAfter.EffLowFen != 14900 || evAfter.EffLowSrc != "本地观测低价" {
		t.Fatalf("expected observed low 14900 with observed source after sale ends, got %+v", evAfter)
	}
}
