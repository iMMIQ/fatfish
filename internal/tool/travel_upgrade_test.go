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
			"京都 清水寺": {"34.9949", "135.7850"},
			"京都 金阁寺": {"35.0394", "135.7292"},
			"京都 岚山":  {"35.0094", "135.6668"},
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
	// Export .ics.
	icsRes, err := tt.Execute(context.Background(), tc1, TripArgs{Action: "export", Slug: "kyoto-autumn", ExportFormat: "ics"})
	if err != nil || !strings.Contains(icsRes.TextForLLM, "BEGIN:VCALENDAR") || !strings.Contains(icsRes.TextForLLM, "DTSTART;VALUE=DATE:20261121") {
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
