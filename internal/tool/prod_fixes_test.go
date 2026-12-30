package tool

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestTripPayloadFlexibleJSON(t *testing.T) {
	raw := `{
		"title": "春节潮汕5天4晚",
		"destination": "潮汕",
		"pax": 2,
		"budget": 5000,
		"hotel_lat": "23.3541",
		"days": [{
			"label": "Day 1",
			"budget": 1200,
			"items": [
				{"time": "09:00", "name": "小公园", "cost": 0, "book": "提前预约", "verified": true, "lat": "23.35", "lon": 116.68},
				{"time": "14:00", "name": "牛肉火锅", "cost": 120, "book": "不用", "verified": false}
			]
		}],
		"checklist": ["身份证", 123]
	}`
	var p TripPayload
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatalf("expected flexible unmarshal to succeed, got %v", err)
	}
	if p.Pax != "2" || p.Budget != "5000" || math.Abs(p.HotelLat-23.3541) > 1e-6 {
		t.Fatalf("unexpected payload header fields: %+v", p)
	}
	if len(p.Days) != 1 || p.Days[0].Budget != "1200" || len(p.Days[0].Items) != 2 {
		t.Fatalf("unexpected days: %+v", p.Days)
	}
	if !p.Days[0].Items[0].Book || p.Days[0].Items[0].Verified != "official" || p.Days[0].Items[0].Cost != "0" {
		t.Fatalf("unexpected item[0]: %+v", p.Days[0].Items[0])
	}
	if p.Days[0].Items[1].Book || p.Days[0].Items[1].Verified != "unverified" || p.Days[0].Items[1].Cost != "120" {
		t.Fatalf("unexpected item[1]: %+v", p.Days[0].Items[1])
	}
	if len(p.Checklist) != 2 || p.Checklist[1] != "123" {
		t.Fatalf("unexpected checklist: %+v", p.Checklist)
	}
}

func TestComputeMathErfAndPowHint(t *testing.T) {
	ct := NewComputeTool("", 100000, 3)
	res, err := ct.Execute(context.Background(), ToolContext{}, ComputeArgs{
		Code: `print(fmt(math.erf(0.5), 4), fmt(math.erfc(0.5), 4))`,
	})
	if err != nil {
		t.Fatalf("math.erf/erfc failed: %v", err)
	}
	if !strings.Contains(res.TextForLLM, "0.5205") || !strings.Contains(res.TextForLLM, "0.4795") {
		t.Fatalf("unexpected erf/erfc output: %s", res.TextForLLM)
	}

	_, err = ct.Execute(context.Background(), ToolContext{}, ComputeArgs{Code: `print(2**3)`})
	if err == nil || !strings.Contains(err.Error(), "math.pow") {
		t.Fatalf("expected helpful math.pow hint for ** syntax error, got %v", err)
	}
}

func TestWeatherKunshanAndAMapDistrict(t *testing.T) {
	wt := NewWeatherTool([]string{"127.0.0.1"})
	p, err := wt.ResolveGeo(context.Background(), "昆山", "")
	if err != nil {
		t.Fatalf("resolve 昆山: %v", err)
	}
	if !strings.Contains(p.Region, "江苏") || p.Lat < 30.5 || p.Lat > 32.0 {
		t.Fatalf("expected 昆山 in Jiangsu (~31.38), got %+v", p)
	}

	amapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/config/district") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"status":"1","districts":[{"name":"桐庐县","center":"119.6914,29.7929","level":"district"}]}`))
	}))
	defer amapSrv.Close()

	wt.SetAMapConfig("fake-amap-key", amapSrv.URL)
	p2, err := wt.ResolveGeo(context.Background(), "桐庐", "")
	if err != nil {
		t.Fatalf("resolve 桐庐 via AMap district: %v", err)
	}
	if p2.Name != "桐庐县" || p2.Lat < 29.0 || p2.Lat > 30.5 {
		t.Fatalf("unexpected AMap district result: %+v", p2)
	}
}

func TestMapRouteAMapCityLimitHubFallback(t *testing.T) {
	var hits atomic.Int32
	amapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		q := r.URL.Query()
		if q.Get("citylimit") == "true" {
			_, _ = w.Write([]byte(`{"status":"1","pois":[{"name":"潮汕机场快线","location":"116.6950,23.3620","cityname":"汕头市","adname":"金平区"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"1","pois":[{"name":"揭阳潮汕国际机场","location":"116.5030,23.5520","cityname":"揭阳市","adname":"榕城区"}]}`))
	}))
	defer amapSrv.Close()

	wt := NewWeatherTool([]string{"127.0.0.1"})
	mr := NewMapRouteTool(wt, []string{"127.0.0.1"}, "fake-amap-key", "")
	mr.amapURL = amapSrv.URL

	stop, ok := mr.resolveAMap(context.Background(), "揭阳潮汕国际机场", "汕头", "fake-amap-key", amapSrv.URL)
	if !ok {
		t.Fatalf("expected resolveAMap to succeed")
	}
	if stop.Name != "揭阳潮汕国际机场" {
		t.Fatalf("expected unconstrained airport retry to win over shuttle office, got %+v", stop)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 AMap queries (citylimit + hub retry), got %d", hits.Load())
	}
}

func TestMapRouteLookupPOIDetail(t *testing.T) {
	var hits atomic.Int32
	amapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Query().Get("citylimit") == "true" {
			_, _ = w.Write([]byte(`{"status":"1","pois":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"1","pois":[
			{"name":"示例面馆(分店)","type":"餐饮服务;中餐厅;面馆","address":"样例路1号","cityname":"上海市","adname":"静安区","tel":[],"biz_ext":{"rating":[],"cost":"35.00","open_time":[]},"photos":[]},
			{"name":"示例面馆(静安寺总店)","type":"餐饮服务;中餐厅;特色面馆","address":"样例路88号","cityname":"上海市","adname":"静安区","tel":"021-55550199","biz_ext":{"rating":"4.7","cost":"48.00","open_time":"10:30-21:30"},"photos":[{"url":"https://img.example.com/p1.jpg"},{"url":"https://img.example.com/p2.jpg"}]}
		]}`))
	}))
	defer amapSrv.Close()

	wt := NewWeatherTool([]string{"127.0.0.1"})
	mr := NewMapRouteTool(wt, []string{"127.0.0.1"}, "fake-amap-key", "")
	mr.amapURL = amapSrv.URL

	poi, err := mr.LookupPOIDetail(context.Background(), "示例面馆(静安寺总店)", "上海")
	if err != nil {
		t.Fatalf("LookupPOIDetail failed: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected citylimit retry (2 hits), got %d", hits.Load())
	}
	if poi.Name != "示例面馆(静安寺总店)" || poi.Rating != "4.7" || poi.Cost != "48.00" || poi.OpenTime != "10:30-21:30" || len(poi.Photos) != 2 {
		t.Fatalf("unexpected POI detail: %+v", poi)
	}
}

func TestDeepSeekForeignScriptNotPromotedToT1(t *testing.T) {
	items := []deepSeekSearchItem{
		{
			Title:     "汕头万豪酒店",
			SiteName:  "Компания «АльянсПлюс»",
			URL:       "https://example-agency.ru/hotel/shantou",
			Summary:   "Hotel listing",
			Authority: 4,
		},
		{
			Title:     "汕头万豪官网",
			SiteName:  "Marriott",
			URL:       "https://www.marriott.com/hotels/shantou",
			Summary:   "Official Marriott page",
			Authority: 4,
		},
	}
	out := formatDeepSeekSearchResults("汕头万豪酒店 春节价格", items, time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC))
	lines := strings.Split(out, "\n")
	for _, l := range lines {
		if strings.Contains(l, "АльянсПлюс") && strings.Contains(l, "[T1-权威]") {
			t.Fatalf("foreign Cyrillic .ru site should not be tagged [T1-权威]: %s", l)
		}
	}
	if !strings.Contains(out, "Marriott) [T1-权威]") {
		t.Fatalf("expected legitimate authoritative site to keep [T1-权威]:\n%s", out)
	}
}

func TestDeepResearchDSMLFallbackToPrimary(t *testing.T) {
	var fbHits, priHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Model == "bad-fallback" {
			fbHits.Add(1)
			// Unparseable truncated DSML leak
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"<｜｜DSML｜｜ calls><｜｜DSML｜｜ broken"}}]}`))
			return
		}
		priHits.Add(1)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"已核验研究简报：核心结论清晰。"}}]}`))
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary:         config.ModelEndpointConfig{BaseURL: srv.URL, APIKey: "k", Model: "good-primary", TimeoutSec: 5},
		PrimaryFallback: config.ModelEndpointConfig{BaseURL: srv.URL, APIKey: "k", Model: "bad-fallback", TimeoutSec: 5},
	})
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	reg := NewRegistry(5)
	_ = Register[WeatherArgs](reg, NewWeatherTool([]string{"127.0.0.1"}))
	dr := NewDeepResearchTool(hub, reg)
	dr.UpdateModelRole("primary_fallback")

	res, err := dr.Execute(context.Background(), ToolContext{ChannelID: model.MakeChannelID("onebot", "10001", model.ChannelGroup, "55555")}, DeepResearchArgs{
		Topic: "测试深度研究",
	})
	if err != nil {
		t.Fatalf("deep_research expected fallback to primary, got err=%v", err)
	}
	if fbHits.Load() != 1 || priHits.Load() != 1 {
		t.Fatalf("expected 1 fallback attempt + 1 primary recovery, got fb=%d pri=%d", fbHits.Load(), priHits.Load())
	}
	if strings.Contains(res.TextForLLM, "DSML") || !strings.Contains(res.TextForLLM, "已核验研究简报") {
		t.Fatalf("unexpected deep_research output: %s", res.TextForLLM)
	}
}

func TestTripAutoBookedChecklistOnSaveAndPatch(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	tt := NewTripTool(st, nil)
	tc := ToolContext{ChannelID: model.MakeChannelID("onebot", "10001", model.ChannelGroup, "77777"), SenderID: "u1"}
	ctx := context.Background()

	res, err := tt.Execute(ctx, tc, TripArgs{
		Action: "save",
		Slug:   "chaoshan-rail",
		TripJSON: `{
			"title": "潮汕高铁游",
			"destination": "潮汕",
			"days": [{
				"label": "Day 1",
				"items": [
					{"time": "08:00", "name": "杭州东→潮汕站高铁", "book": true},
					{"time": "16:00", "name": "小公园骑楼", "book": false}
				]
			}],
			"checklist": ["身份证"]
		}`,
	})
	if err != nil {
		t.Fatalf("trip.save failed: %v", err)
	}
	if strings.Contains(res.TextForLLM, "book_missing_checklist") {
		t.Fatalf("expected auto-populated checklist to clear book_missing_checklist, got: %s", res.TextForLLM)
	}
	if !strings.Contains(res.TextForLLM, "auto-added 1 booked item") {
		t.Fatalf("expected auto-added notice, got: %s", res.TextForLLM)
	}

	// Verify patch with a new book=true day item also auto-populates without duplicating existing items.
	res2, err := tt.Execute(ctx, tc, TripArgs{
		Action:   "patch",
		Slug:     "chaoshan-rail",
		DayIndex: 2,
		DayJSON:  `{"label": "Day 2", "items": [{"time": "09:00", "name": "广济桥门票", "book": true}]}`,
	})
	if err != nil {
		t.Fatalf("trip.patch failed: %v", err)
	}
	if strings.Contains(res2.TextForLLM, "book_missing_checklist") {
		t.Fatalf("expected patched checklist to clear book_missing_checklist, got: %s", res2.TextForLLM)
	}
	rec, err := st.GetTripDraft(ctx, tc.ChannelID, "chaoshan-rail")
	if err != nil {
		t.Fatalf("GetTripDraft: %v", err)
	}
	var p TripPayload
	if err := json.Unmarshal([]byte(rec.PayloadJSON), &p); err != nil {
		t.Fatalf("unmarshal saved trip: %v", err)
	}
	if len(p.Checklist) != 3 {
		t.Fatalf("expected 3 checklist items (身份证 + 2 auto-booked), got %v", p.Checklist)
	}
}
