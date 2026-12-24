package tool

import (
	"bytes"
	"context"
	"encoding/json"
	"image/png"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestWeatherMonthlyClimateAndCache(t *testing.T) {
	var hits atomic.Int32
	archSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"daily": map[string]any{
				"time":               []string{"2025-03-01", "2025-03-02", "2025-03-03"},
				"temperature_2m_max": []float64{12.0, 14.0, 10.0},
				"temperature_2m_min": []float64{3.0, 4.0, 2.0},
				"precipitation_sum":  []float64{0.0, 5.2, 12.4},
				"wind_speed_10m_max": []float64{14.0, 18.0, 22.0},
				"daylight_duration":  []float64{41400, 41760, 42120},
			},
		})
	}))
	defer archSrv.Close()

	wt := NewWeatherTool([]string{"127.0.0.1"})
	wt.archiveBaseURL = archSrv.URL

	res1, err := wt.Execute(context.Background(), ToolContext{}, WeatherArgs{City: "东京", Month: 3})
	if err != nil {
		t.Fatalf("monthly climate failed: %v", err)
	}
	if !strings.Contains(res1.TextForLLM, "3月历史同期气候") || !strings.Contains(res1.TextForLLM, "日均气温") || !strings.Contains(res1.TextForLLM, "穿衣/行程提示") {
		t.Fatalf("unexpected climate output:\n%s", res1.TextForLLM)
	}
	before := hits.Load()
	res2, err := wt.Execute(context.Background(), ToolContext{}, WeatherArgs{City: "东京", Month: 3})
	if err != nil || res2.TextForLLM != res1.TextForLLM || hits.Load() != before {
		t.Fatalf("expected climate cache hit: err=%v hits=%d->%d", err, before, hits.Load())
	}
}

func TestMapRouteGeocodeRouteOSRMAMapAndCluster(t *testing.T) {
	nomSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		coords := map[string][2]string{
			"京都 清水寺":  {"34.9949", "135.7850"},
			"京都 金阁寺":  {"35.0394", "135.7292"},
			"京都 岚山":   {"35.0094", "135.6668"},
			"京都 伏见稻荷": {"34.9671", "135.7727"},
		}
		if c, ok := coords[q]; ok {
			_ = json.NewEncoder(w).Encode([]map[string]any{{"display_name": q + ", Kyoto, Japan", "lat": c[0], "lon": c[1]}})
			return
		}
		_ = json.NewEncoder(w).Encode([]map[string]any{})
	}))
	defer nomSrv.Close()

	osrmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"routes": []map[string]any{{"distance": 6400.0, "duration": 1080.0}},
		})
	}))
	defer osrmSrv.Close()

	amapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/place/text") {
			kw := r.URL.Query().Get("keywords")
			loc := "120.1486,30.2427"
			if strings.Contains(kw, "灵隐") {
				loc = "120.1014,30.2408"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"pois": []map[string]any{{"name": kw, "location": loc, "cityname": "杭州市", "adname": "西湖区"}}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"route": map[string]any{
				"taxi_cost": "22",
				"transits": []map[string]any{{
					"distance": "6200", "duration": "1560",
					"segments": []map[string]any{{"bus": map[string]any{"buslines": []map[string]any{{"name": "7路公交"}}}}},
				}},
			},
		})
	}))
	defer amapSrv.Close()

	wt := NewWeatherTool([]string{"127.0.0.1"})
	wt.nominatimBaseURL = nomSrv.URL
	mr := NewMapRouteTool(wt, []string{"127.0.0.1"}, "", osrmSrv.URL)

	// 1. Overseas route via OSRM.
	rOut, err := mr.Execute(context.Background(), ToolContext{}, MapRouteArgs{
		Action: "route", City: "京都", Mode: "driving", Stops: []string{"清水寺", "金阁寺"},
	})
	if err != nil || !strings.Contains(rOut.TextForLLM, "OSRM驾车") || !strings.Contains(rOut.TextForLLM, "google.com/maps") {
		t.Fatalf("unexpected OSRM route result: %+v err=%v", rOut, err)
	}

	// 2. Multi-day cluster separates East Kyoto (清水寺/伏见稻荷) from West Kyoto (金阁寺/岚山).
	cOut, err := mr.Execute(context.Background(), ToolContext{}, MapRouteArgs{
		Action: "cluster", City: "京都", Days: 2, Stops: []string{"清水寺", "岚山", "伏见稻荷", "金阁寺"},
	})
	if err != nil || !strings.Contains(cOut.TextForLLM, "Day 1") || !strings.Contains(cOut.TextForLLM, "Day 2") {
		t.Fatalf("unexpected cluster output: %+v err=%v", cOut, err)
	}
	clusters := clusterStops([]resolvedStop{
		{Name: "清水寺", Lat: 34.9949, Lon: 135.7850},
		{Name: "岚山", Lat: 35.0094, Lon: 135.6668},
		{Name: "伏见稻荷", Lat: 34.9671, Lon: 135.7727},
		{Name: "金阁寺", Lat: 35.0394, Lon: 135.7292},
	}, 2)
	if len(clusters) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(clusters))
	}

	// 3. CN route via AMap transit when key is configured.
	mr.UpdateConfig([]string{"127.0.0.1"}, "", "test-key", osrmSrv.URL)
	mr.amapURL = amapSrv.URL
	aOut, err := mr.Execute(context.Background(), ToolContext{}, MapRouteArgs{
		Action: "route", City: "杭州", Mode: "transit", Stops: []string{"西湖断桥", "灵隐寺"},
	})
	if err != nil || !strings.Contains(aOut.TextForLLM, "7路公交") || !strings.Contains(aOut.TextForLLM, "uri.amap.com") {
		t.Fatalf("unexpected AMap route result: %+v err=%v", aOut, err)
	}
}

func TestTravelCardsComputeAndTripDraftLifecycle(t *testing.T) {
	font := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// 1. Render itinerary + route_map directly via Starlark compute tool.
	ct := NewComputeTool(font, 500000, 5)
	code := `
r1 = chart.itinerary(
    title="京都 2日精华",
    subtitle="秋叶季 · 节奏适中",
    days=[
        {"label": "Day 1 东山经典", "area": "东山", "weather": "晴 11~18°C", "budget": "¥600/人", "items": [
            {"time": "07:30", "name": "清水寺", "desc": "避开团客晨逛二年坂", "transit": "步行 15min", "cost": "¥20", "tag": "必去", "rain_alt": "京都国立博物馆"},
            {"time": "14:00", "name": "南禅寺", "book": True, "desc": "水路阁拍照"}
        ]}
    ],
    checklist=["提前确认红叶预约窗口", "备好数字 IC 卡"],
    footer="具体票价和营业时间以官方最新公告为准"
)
r2 = chart.route_map(
    title="京都动线图",
    stops=[
        {"day": 1, "order": 1, "name": "清水寺", "lat": 34.9949, "lon": 135.7850},
        {"day": 1, "order": 2, "name": "南禅寺", "lat": 35.0113, "lon": 135.7937},
        {"day": 2, "order": 1, "name": "金阁寺", "lat": 35.0394, "lon": 135.7292},
        {"day": 2, "order": 2, "name": "岚山竹林", "lat": 35.0094, "lon": 135.6668},
    ],
    hotel={"name": "四条河原町", "lat": 35.0037, "lon": 135.7688}
)
print(r1, "|", r2)
`
	cres, err := ct.Execute(context.Background(), ToolContext{}, ComputeArgs{Code: code})
	if err != nil {
		t.Fatalf("compute itinerary/route_map failed: %v", err)
	}
	if len(cres.DirectMedia) != 2 {
		t.Fatalf("expected 2 rendered PNGs, got %d (%s)", len(cres.DirectMedia), cres.TextForLLM)
	}
	for _, dm := range cres.DirectMedia {
		if _, err := png.DecodeConfig(bytes.NewReader(dm.Data)); err != nil {
			t.Fatalf("invalid PNG %s: %v", dm.Filename, err)
		}
	}

	// 2. Trip tool full lifecycle + channel isolation + prefs.
	tt := NewTripTool(st, ct.Renderer())
	tc1 := ToolContext{ChannelID: model.ChannelID("onebot:1:group:100"), SenderID: "u1"}
	tcOther := ToolContext{ChannelID: model.ChannelID("onebot:1:group:200"), SenderID: "u2"}

	if _, err := tt.Execute(context.Background(), tc1, TripArgs{
		Action: "save", Slug: "kyoto-autumn",
		TripJSON: `{"title":"京都赏枫","destination":"京都","start_date":"2026-11-20","end_date":"2026-11-21","hotel_base":"四条河原町","hotel_lat":35.0037,"hotel_lon":135.7688,"days":[{"label":"Day 1","items":[{"time":"07:30","name":"清水寺","lat":34.9949,"lon":135.7850},{"time":"10:30","name":"伏见稻荷","lat":34.9671,"lon":135.7727}]}]}`,
	}); err != nil {
		t.Fatalf("trip.save failed: %v", err)
	}
	if _, err := tt.Execute(context.Background(), tc1, TripArgs{
		Action: "patch", Slug: "kyoto-autumn", DayIndex: 2,
		DayJSON:      `{"label":"Day 2 西线","items":[{"time":"09:00","name":"岚山","lat":35.0094,"lon":135.6668}]}`,
		ChecklistAdd: "买 eSIM",
	}); err != nil {
		t.Fatalf("trip.patch failed: %v", err)
	}
	// Channel isolation check.
	otherList, err := tt.Execute(context.Background(), tcOther, TripArgs{Action: "list"})
	if err != nil || !strings.Contains(otherList.TextForLLM, "no trip drafts") {
		t.Fatalf("expected isolated empty trip list in other channel, got %q err=%v", otherList.TextForLLM, err)
	}
	// Render draft -> itinerary.png + route_map.png.
	rendRes, err := tt.Execute(context.Background(), tc1, TripArgs{Action: "render", Slug: "kyoto-autumn"})
	if err != nil || len(rendRes.DirectMedia) != 2 {
		t.Fatalf("expected 2 PNGs from trip.render, got %d err=%v", len(rendRes.DirectMedia), err)
	}
	// Export .ics (now emits exact TZID/DTSTART/DTEND + LOCATION + GEO when time is present).
	icsRes, err := tt.Execute(context.Background(), tc1, TripArgs{Action: "export", Slug: "kyoto-autumn", ExportFormat: "ics"})
	if err != nil || !strings.Contains(icsRes.TextForLLM, "BEGIN:VCALENDAR") || !strings.Contains(icsRes.TextForLLM, "DTSTART;TZID=Asia/Tokyo:20261121T090000") || !strings.Contains(icsRes.TextForLLM, "GEO:35.00940;135.66680") {
		t.Fatalf("unexpected ICS export:\n%s err=%v", icsRes.TextForLLM, err)
	}
	// Travel prefs.
	if _, err := tt.Execute(context.Background(), tc1, TripArgs{Action: "pref_set", HomeCity: "杭州", Loyalty: "Hyatt Globalist", Pace: "relaxed"}); err != nil {
		t.Fatalf("trip.pref_set failed: %v", err)
	}
	prefRes, err := tt.Execute(context.Background(), tc1, TripArgs{Action: "pref_get"})
	if err != nil || !strings.Contains(prefRes.TextForLLM, "杭州") || !strings.Contains(prefRes.TextForLLM, "Hyatt Globalist") {
		t.Fatalf("unexpected pref_get: %q err=%v", prefRes.TextForLLM, err)
	}
	// Delete.
	if _, err := tt.Execute(context.Background(), tc1, TripArgs{Action: "delete", Slug: "kyoto-autumn"}); err != nil {
		t.Fatalf("trip.delete failed: %v", err)
	}
}

func TestGeoCoordsBalancedClusterValidatorHolidaysAndPOINotes(t *testing.T) {
	// 1. WGS-84 <-> GCJ-02 round-trip precision inside China & no-op overseas.
	lat, lon := 30.2427, 120.1486 // West Lake, Hangzhou
	gLat, gLon := wgs84ToGCJ02(lat, lon)
	if haversineKm(lat, lon, gLat, gLon) < 0.25 {
		t.Fatalf("expected GCJ-02 shift >= 250m inside China, got %.3fkm", haversineKm(lat, lon, gLat, gLon))
	}
	rLat, rLon := gcj02ToWGS84(gLat, gLon)
	if haversineKm(lat, lon, rLat, rLon) > 0.005 {
		t.Fatalf("expected WGS-84 round-trip <5m error, got %.4fkm", haversineKm(lat, lon, rLat, rLon))
	}
	tLat, tLon := wgs84ToGCJ02(35.6762, 139.6503) // Tokyo
	if tLat != 35.6762 || tLon != 139.6503 {
		t.Fatalf("expected overseas coords unchanged, got %v,%v", tLat, tLon)
	}

	// 2. Capacity-balanced clustering avoids degenerate 6-vs-1 split.
	stops := []resolvedStop{
		{Name: "E1", Lat: 35.000, Lon: 135.780},
		{Name: "E2", Lat: 35.001, Lon: 135.781},
		{Name: "E3", Lat: 35.002, Lon: 135.782},
		{Name: "E4", Lat: 35.003, Lon: 135.783},
		{Name: "E5", Lat: 35.004, Lon: 135.784},
		{Name: "E6", Lat: 35.005, Lon: 135.785},
		{Name: "W1", Lat: 35.009, Lon: 135.666},
	}
	cls := clusterStops(stops, 2)
	if len(cls) != 2 || len(cls[0]) > 4 || len(cls[1]) > 4 {
		t.Fatalf("expected balanced 2-day split (<=4 per day), got [%d, %d]", len(cls[0]), len(cls[1]))
	}

	// 3. Deterministic trip validator catches Monday museum, DE Sunday shop, public holiday,
	// backtracking, missing booking checklist, missing rain_alt, pace overload, and budget mismatch.
	holSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"date": "2026-10-05", "localName": "Tag der Einheit (mock)", "name": "Mock Holiday"}})
	}))
	defer holSrv.Close()
	hc := NewHolidayClient([]string{"127.0.0.1"}, holSrv.URL)

	badTrip := &TripPayload{
		Title: "慕尼黑测试", Destination: "慕尼黑 德国", StartDate: "2026-10-04", // 2026-10-04 is Sunday, 10-05 Monday
		Pace: "relaxed", Budget: "¥2000",
		Days: []ItineraryDay{
			{Label: "Day 1", Budget: "¥2500", Items: []ItineraryItem{
				{Time: "10:00", Name: "DM 超市购物", Lat: 48.1351, Lon: 11.5820},
				{Time: "12:00", Name: "宁芬堡宫", Lat: 48.1582, Lon: 11.5033},
				{Time: "14:00", Name: "玛利亚广场", Lat: 48.1374, Lon: 11.5755},
				{Time: "16:00", Name: "安联球场", Lat: 48.2188, Lon: 11.6247},
			}},
			{Label: "Day 2", Budget: "¥2500", Items: []ItineraryItem{
				{Time: "10:00", Name: "老绘画陈列馆博物馆", Book: true, Lat: 48.1483, Lon: 11.5700},
			}},
		},
	}
	rep := ValidateTrip(context.Background(), badTrip, hc)
	codes := map[string]bool{}
	for _, is := range rep.Issues {
		codes[is.Code] = true
	}
	for _, want := range []string{"sunday_closure", "monday_closure", "public_holiday", "pace_overload", "book_missing_checklist", "missing_rain_alt", "budget_mismatch"} {
		if !codes[want] {
			t.Fatalf("expected validator code %q, got issues: %+v", want, rep.Issues)
		}
	}

	// 4. Community POI notes: member submission stays pending; admin approves; isolated per channel.
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	tt := NewTripToolWithDeps(st, nil, nil, hc)
	ch1 := model.ChannelID("onebot:1:group:101")
	ch2 := model.ChannelID("onebot:1:group:202")
	res, err := tt.Execute(context.Background(), ToolContext{ChannelID: ch1, SenderID: "m1", IsAdmin: false}, TripArgs{
		Action: "note_add", City: "京都", POIName: "某网红拉面", NoteKind: "avoid", NoteText: "排队1.5小时偏咸",
	})
	if err != nil || !strings.Contains(res.TextForLLM, "待审") {
		t.Fatalf("expected pending note submission, got %+v err=%v", res, err)
	}
	if sum := st.ApprovedPOINotesSummary(context.Background(), ch1, "京都"); sum != "" {
		t.Fatalf("pending note must not leak into approved summary: %q", sum)
	}
	approve := true
	if _, err := tt.Execute(context.Background(), ToolContext{ChannelID: ch1, SenderID: "adm", IsAdmin: true}, TripArgs{
		Action: "note_review", NoteID: 1, Approve: &approve,
	}); err != nil {
		t.Fatalf("admin note_review failed: %v", err)
	}
	if sum := st.ApprovedPOINotesSummary(context.Background(), ch1, "京都"); !strings.Contains(sum, "避雷:某网红拉面") {
		t.Fatalf("expected approved note in ch1 summary, got %q", sum)
	}
	if sum := st.ApprovedPOINotesSummary(context.Background(), ch2, "京都"); sum != "" {
		t.Fatalf("approved note leaked across channels: %q", sum)
	}

	// 5. Persistent SQLite POI geo cache survives a fresh WeatherTool instance.
	var geoHits atomic.Int32
	nomSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		geoHits.Add(1)
		_ = json.NewEncoder(w).Encode([]map[string]any{{"display_name": "Kiyomizu, Kyoto", "lat": "34.9949", "lon": "135.7850"}})
	}))
	defer nomSrv.Close()
	wt1 := NewWeatherTool([]string{"127.0.0.1"})
	wt1.nominatimBaseURL = nomSrv.URL
	wt1.SetStore(st)
	if _, err := wt1.ResolveGeo(context.Background(), "清水寺", "京都"); err != nil {
		t.Fatalf("wt1 resolve failed: %v", err)
	}
	wt2 := NewWeatherTool([]string{"127.0.0.1"})
	wt2.nominatimBaseURL = nomSrv.URL
	wt2.SetStore(st)
	if p, err := wt2.ResolveGeo(context.Background(), "清水寺", "京都"); err != nil || p.Lat != 34.9949 || geoHits.Load() != 1 {
		t.Fatalf("expected wt2 SQLite geo cache hit (hits=1), got p=%+v err=%v hits=%d", p, err, geoHits.Load())
	}

	// 6. Travel deep_research auto-detection.
	if !isTravelResearchTopic("帮我排东京5天行程", "", "") || isTravelResearchTopic("nginx 502排查", "", "") {
		t.Fatalf("unexpected travel research detection")
	}
}

func TestMapRouteOverseasNoAMapLeakAndFullOpeningHours(t *testing.T) {
	if isMainlandChinaQuery("巴黎", "卢浮宫") || isMainlandChinaQuery("东京", "银座") || isMainlandChinaQuery("香港", "维港") || isMainlandChinaQuery("台北", "西门町") {
		t.Fatal("overseas/HK/TW Chinese queries must NOT route to mainland AMap")
	}
	if !isMainlandChinaQuery("杭州", "西湖断桥") || !isMainlandChinaQuery("重庆", "解放碑") {
		t.Fatal("mainland China queries should route to AMap")
	}

	var amapHits atomic.Int32
	amapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		amapHits.Add(1)
		// Would falsely return Foshan Louvre Furniture Mall in China if called!
		_ = json.NewEncoder(w).Encode(map[string]any{"pois": []map[string]any{{"name": "卢浮宫家居博览中心", "location": "113.095,22.976", "cityname": "佛山市"}}})
	}))
	defer amapSrv.Close()

	nomSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"display_name": "Musée du Louvre, Paris, France", "lat": "48.8606", "lon": "2.3376"}})
	}))
	defer nomSrv.Close()

	wt := NewWeatherTool([]string{"127.0.0.1"})
	wt.nominatimBaseURL = nomSrv.URL
	mr := NewMapRouteTool(wt, []string{"127.0.0.1"}, "fake-amap-key", "")
	mr.amapURL = amapSrv.URL
	mr.overpassURL = "disabled"

	res, err := mr.Execute(context.Background(), ToolContext{}, MapRouteArgs{
		Action: "geocode", City: "巴黎", Stops: []string{"卢浮宫"},
	})
	if err != nil {
		t.Fatalf("overseas geocode failed: %v", err)
	}
	if amapHits.Load() != 0 {
		t.Fatalf("expected 0 AMap calls for Paris Chinese query, got %d", amapHits.Load())
	}
	if !strings.Contains(res.TextForLLM, "48.8606") || strings.Contains(res.TextForLLM, "uri.amap.com") {
		t.Fatalf("unexpected Paris geocode output:\n%s", res.TextForLLM)
	}

	// Opening hours summarizer must preserve Thu-Sun closing days instead of truncating after 3 days.
	hrs := compactOpeningHours([]string{
		"星期一: 09:00–18:00",
		"星期二: 09:00–18:00",
		"星期三: 09:00–18:00",
		"星期四: 09:00–18:00",
		"星期五: 09:00–18:00",
		"星期六: 09:00–18:00",
		"星期日: 休息",
	})
	if !strings.Contains(hrs, "星期日休息") || !strings.Contains(hrs, "09:00–18:00") {
		t.Fatalf("expected Sunday closure preserved in compactOpeningHours, got %q", hrs)
	}
}

func TestSearchHygieneSourceTieringFarmDemotionAndStaleness(t *testing.T) {
	rawSearch := `[
		{"title":"2021年东京保姆级必打卡全网最全绝绝子攻略免费规划师","link":"https://baijiahao.baidu.com/s?id=1","content":"闭眼冲不来后悔","media":"百家号","publish_date":"2021-05-01"},
		{"title":"JR East Official Fare Update","link":"https://www.jreast.co.jp/e/pass/","content":"Official JR pass prices","media":"JR East","publish_date":"2026-11-10"},
		{"title":"Tokyo ramen honest review","link":"https://www.reddit.com/r/JapanTravel/comments/abc","content":"Avoid tourist traps near Tsukiji","media":"Reddit","publish_date":"2026-10-02"},
		{"title":"东京四日游推荐套餐","link":"https://www.ctrip.com/guide/123","content":"携程热门景点门票套餐","media":"携程攻略","publish_date":"2026-09-01"}
	]`
	out := compactMCPSearchOutput("web_search_prime", "web_search_prime", rawSearch)
	if !strings.Contains(out, "[信源分级提示:") {
		t.Fatalf("expected source tier hint header:\n%s", out)
	}
	idxOfficial := strings.Index(out, "[T1-官方/权威]")
	idxReview := strings.Index(out, "[T2-社区/评分]")
	idxOTA := strings.Index(out, "[T3-商业攻略/OTA]")
	idxFarm := strings.Index(out, "[⚠️T4-营销/内容农场]")
	if !(idxOfficial >= 0 && idxReview > idxOfficial && idxOTA > idxReview && idxFarm > idxOTA) {
		t.Fatalf("expected T1 < T2 < T3 < T4 ordering:\n%s", out)
	}
	if !strings.Contains(out, "[⚠️旧闻:2021-05]") {
		t.Fatalf("expected staleness warning for 2021 post:\n%s", out)
	}
	if tag := formatSearchSourceTier("https://vertexaisearch.cloud.google.com/grounding-api-redirect/xyz", "japan-guide.com", ""); tag != "[T1-官方/权威]" {
		t.Fatalf("expected Gemini grounding Title domain japan-guide.com -> T1, got %q", tag)
	}
}

func TestValidateTripAntiHypeClosuresDriftSeasonalAndTimeBudget(t *testing.T) {
	// 1. Paris Tuesday Louvre + cross-country Foshan coordinate drift + tight mega-museum schedule.
	parisTrip := &TripPayload{
		Title: "巴黎误导测试", Destination: "巴黎", StartDate: "2026-10-06", // Tuesday
		Pace: "normal", HotelBase: "戴高乐外围", HotelLat: 49.0097, HotelLon: 2.5479,
		Days: []ItineraryDay{
			{Label: "Day 1", Items: []ItineraryItem{
				{Time: "10:00", Name: "卢浮宫", Lat: 22.9760, Lon: 113.0950}, // Foshan China drift!
				{Time: "11:30", Name: "奥赛博物馆", Lat: 48.8600, Lon: 2.3266},
			}},
			{Label: "Day 2", Items: []ItineraryItem{
				{Time: "09:00", Name: "巴黎圣母院", Lat: 48.8530, Lon: 2.3499},
			}},
			{Label: "Day 3", Items: []ItineraryItem{
				{Time: "09:00", Name: "埃菲尔铁塔", Lat: 48.8584, Lon: 2.2945},
			}},
			{Label: "Day 4", Items: []ItineraryItem{
				{Time: "10:00", Name: "返程机场", Lat: 49.0097, Lon: 2.5479},
			}},
		},
	}
	rep := ValidateTrip(context.Background(), parisTrip, nil)
	if rep.OK {
		t.Fatalf("expected OK=false on cross-country drift error, got %+v", rep.Issues)
	}
	codes := map[string]bool{}
	for _, is := range rep.Issues {
		codes[is.Code] = true
	}
	for _, want := range []string{"tuesday_closure", "coord_cross_country", "tight_schedule", "hotel_base_suboptimal"} {
		if !codes[want] {
			t.Fatalf("expected validator code %q, got %+v", want, rep.Issues)
		}
	}

	// 2. Seasonal winter Duku Highway closure -> error; Rome Sunday Vatican -> warn.
	dukuTrip := &TripPayload{
		Title: "冬季独库公路自驾", Destination: "新疆", StartDate: "2026-12-10",
		Days: []ItineraryDay{{Label: "Day 1", Items: []ItineraryItem{{Time: "09:00", Name: "独库公路北段"}}}},
	}
	dRep := ValidateTrip(context.Background(), dukuTrip, nil)
	if dRep.OK || !strings.Contains(FormatValidationReport(dRep), "seasonal_hazard") {
		t.Fatalf("expected winter Duku seasonal_hazard error, got %+v", dRep)
	}

	romeTrip := &TripPayload{
		Title: "罗马周末", Destination: "罗马", StartDate: "2026-10-04", // Sunday
		Days: []ItineraryDay{{Label: "Day 1", Items: []ItineraryItem{{Time: "09:00", Name: "梵蒂冈博物馆"}}}},
	}
	rRep := ValidateTrip(context.Background(), romeTrip, nil)
	if !strings.Contains(FormatValidationReport(rRep), "sunday_closure") {
		t.Fatalf("expected Vatican Sunday closure warning, got %+v", rRep)
	}

	// 3. Japan Monday-holiday shifted Tuesday closure + Wednesday dining hint.
	jpHolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"date": "2026-10-12", "localName": "スポーツの日", "name": "Sports Day"}})
	}))
	defer jpHolSrv.Close()
	jpHC := NewHolidayClient([]string{"127.0.0.1"}, jpHolSrv.URL)
	jpTrip := &TripPayload{
		Title: "东京赏秋", Destination: "东京", StartDate: "2026-10-13", // Tuesday after Monday Sports Day
		Days: []ItineraryDay{
			{Label: "Day 1", Items: []ItineraryItem{{Time: "10:00", Name: "东京国立博物馆"}}},
			{Label: "Day 2", Items: []ItineraryItem{{Time: "12:00", Name: "新宿某拉面店"}}},
		},
	}
	jpRep := ValidateTrip(context.Background(), jpTrip, jpHC)
	jpTxt := FormatValidationReport(jpRep)
	if !strings.Contains(jpTxt, "tuesday_closure") || !strings.Contains(jpTxt, "jp_dining_closure_hint") {
		t.Fatalf("expected JP Tuesday holiday shift + Wednesday dining hint, got:\n%s", jpTxt)
	}
}
