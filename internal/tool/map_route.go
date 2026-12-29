package tool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/util"
)

// MapRouteArgs defines the flat, $ref-free schema for POI geocoding, leg-by-leg route planning, and day clustering.
type MapRouteArgs struct {
	Action string   `json:"action" jsonschema:"required,enum=geocode,enum=route,enum=cluster" jsonschema_description:"geocode(coords+hours)|route(leg durations)|cluster(balanced days)"`
	Stops  []string `json:"stops" jsonschema:"required" jsonschema_description:"1-20 POI names"`
	City   string   `json:"city,omitempty" jsonschema_description:"City bias"`
	Anchor string   `json:"anchor,omitempty" jsonschema_description:"Hotel/station base"`
	Mode   string   `json:"mode,omitempty" jsonschema:"enum=transit,enum=driving,enum=walking,enum=cycling" jsonschema_description:"default transit"`
	Days   int      `json:"days,omitempty" jsonschema_description:"Days for cluster (1-7)"`
}

// MapsUsageGuard enforces optional monthly free-tier caps and records AMap / Google Maps API calls.
type MapsUsageGuard interface {
	AllowMapsSKU(provider, sku string) bool
	RecordMapsSKU(provider, sku string, ok bool, latencyMs int64)
}

// MapRouteTool resolves WGS-84 POI coordinates (converting AMap GCJ-02 at boundaries),
// checks optional Google Places / Overpass opening hours & status, computes travel times,
// generates clickable map links, and clusters multi-stop itineraries into balanced daily loops.
type MapRouteTool struct {
	weather         *WeatherTool
	client          *netutil.ClientBox
	mu              sync.RWMutex
	amapKey         string
	googlePlacesKey string
	amapURL         string
	osrmURL         string
	overpassURL     string
	gPlacesURL      string
	gRoutesURL      string
	usageGuard      MapsUsageGuard
	basemapMu       sync.Mutex
	basemapCache    *simplelru.LRU[string, cachedBasemap]
	hoursMu         sync.Mutex
	hoursCache      *simplelru.LRU[string, cachedHours]
}

type cachedBasemap struct {
	bm        *RouteBasemap
	expiresAt time.Time
}

type cachedHours struct {
	hours     string
	expiresAt time.Time
}

func NewMapRouteTool(weather *WeatherTool, allowHosts []string, amapAPIKey, osrmBaseURL string) *MapRouteTool {
	bc, _ := simplelru.NewLRU[string, cachedBasemap](64, nil)
	hc, _ := simplelru.NewLRU[string, cachedHours](256, nil)
	return &MapRouteTool{
		weather:      weather,
		client:       netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 12 * time.Second, AllowHosts: allowHosts}),
		amapKey:      strings.TrimSpace(amapAPIKey),
		amapURL:      "https://restapi.amap.com/v3",
		osrmURL:      cmp.Or(strings.TrimRight(strings.TrimSpace(osrmBaseURL), "/"), "https://router.project-osrm.org"),
		overpassURL:  "https://overpass-api.de/api/interpreter",
		gPlacesURL:   "https://places.googleapis.com/v1/places:searchText",
		gRoutesURL:   "https://routes.googleapis.com/directions/v2:computeRoutes",
		basemapCache: bc,
		hoursCache:   hc,
	}
}

func (t *MapRouteTool) UpdateConfig(allowHosts []string, overseasProxyURL, amapAPIKey, osrmBaseURL string) {
	t.client.UpdateConfig(allowHosts, overseasProxyURL)
	t.mu.Lock()
	t.amapKey = strings.TrimSpace(amapAPIKey)
	t.osrmURL = cmp.Or(strings.TrimRight(strings.TrimSpace(osrmBaseURL), "/"), "https://router.project-osrm.org")
	t.mu.Unlock()
}

func (t *MapRouteTool) UpdateExtraConfig(googlePlacesKey, overpassBaseURL string) {
	t.mu.Lock()
	t.googlePlacesKey = strings.TrimSpace(googlePlacesKey)
	if u := strings.TrimRight(strings.TrimSpace(overpassBaseURL), "/"); u != "" {
		t.overpassURL = u
	}
	t.mu.Unlock()
}

func (t *MapRouteTool) SetUsageGuard(g MapsUsageGuard) {
	t.mu.Lock()
	t.usageGuard = g
	t.mu.Unlock()
}

func (t *MapRouteTool) allowMaps(provider, sku string) bool {
	t.mu.RLock()
	g := t.usageGuard
	t.mu.RUnlock()
	return g == nil || g.AllowMapsSKU(provider, sku)
}

func (t *MapRouteTool) recordMaps(provider, sku string, ok bool, start time.Time) {
	t.mu.RLock()
	g := t.usageGuard
	t.mu.RUnlock()
	if g != nil {
		g.RecordMapsSKU(provider, sku, ok, time.Since(start).Milliseconds())
	}
}

func (t *MapRouteTool) Name() string           { return "map_route" }
func (t *MapRouteTool) ReadOnly() bool         { return true }
func (t *MapRouteTool) Timeout() time.Duration { return 40 * time.Second }
func (t *MapRouteTool) Description() string {
	return "Geocode POIs (WGS-84 + hours/status when available), estimate/fetch real leg-by-leg travel times (AMap CN / Google Routes / OSRM / rail-aware fallback), cluster POIs into capacity-balanced daily loops, and emit map links."
}

type resolvedStop struct {
	Query        string
	Name         string
	Region       string
	Lat          float64 // strictly WGS-84 internally
	Lon          float64 // strictly WGS-84 internally
	InCN         bool
	Source       string
	OpeningHours string
	StatusNote   string
	RatingNote   string
}

func (t *MapRouteTool) Execute(ctx context.Context, _ ToolContext, args MapRouteArgs) (ToolResult, error) {
	action := normAction(args.Action)
	if action == "" {
		action = "route"
	}
	stops := make([]string, 0, min(len(args.Stops), 20))
	for _, s := range args.Stops {
		if s = strings.TrimSpace(s); s != "" {
			stops = append(stops, s)
			if len(stops) >= 20 {
				break
			}
		}
	}
	if len(stops) == 0 {
		return ToolResult{}, errors.New("map_route: stops must contain at least 1 place")
	}
	mode := normAction(args.Mode)
	if mode == "" {
		mode = "transit"
	}
	city := strings.TrimSpace(args.City)

	var anchorStop *resolvedStop
	if anc := strings.TrimSpace(args.Anchor); anc != "" {
		if st, err := t.resolveStop(ctx, anc, city); err == nil {
			anchorStop = &st
		}
	}

	resolved := make([]resolvedStop, 0, len(stops))
	var failed []string
	for _, q := range stops {
		st, err := t.resolveStop(ctx, q, city)
		if err != nil {
			failed = append(failed, q)
			continue
		}
		if action == "geocode" && st.OpeningHours == "" && !st.InCN {
			if oh := t.lookupOverpassOpeningHours(ctx, st.Lat, st.Lon); oh != "" {
				st.OpeningHours = oh
			}
		}
		resolved = append(resolved, st)
	}
	if len(resolved) == 0 {
		return ToolResult{}, fmt.Errorf("map_route: could not locate any of the requested places (%s)", strings.Join(failed, ", "))
	}

	var b strings.Builder
	switch action {
	case "geocode":
		b.WriteString("地点坐标与地图链接 (WGS-84):\n")
		for i, s := range resolved {
			fmt.Fprintf(&b, "%d. %s | lat=%.4f, lon=%.4f | %s", i+1, s.Name, s.Lat, s.Lon, cmp.Or(s.Region, s.Source))
			if s.StatusNote != "" {
				b.WriteString(" | " + s.StatusNote)
			}
			if s.RatingNote != "" {
				b.WriteString(" | " + s.RatingNote)
			}
			if s.OpeningHours != "" {
				b.WriteString(" | 营业:" + util.ClipRunes(s.OpeningHours, 120))
			}
			fmt.Fprintf(&b, " | 地图: %s\n", mapSearchLink(s))
		}
	case "route":
		if len(resolved) < 2 {
			fmt.Fprintf(&b, "仅解析到 1 个有效点: %s (%.4f, %.4f) | 地图: %s\n", resolved[0].Name, resolved[0].Lat, resolved[0].Lon, mapSearchLink(resolved[0]))
			break
		}
		fmt.Fprintf(&b, "顺路动线测算 (mode=%s, city=%s):\n", mode, cmp.Or(city, "auto"))
		var totalKm, totalMin float64
		if anchorStop != nil {
			leg0 := t.computeLeg(ctx, *anchorStop, resolved[0], mode, city)
			fmt.Fprintf(&b, "- [住处]%s -> %s: %.1f km / 约 %.0f 分钟 (%s)\n", anchorStop.Name, resolved[0].Name, leg0.distKm, math.Max(leg0.durMin, 1), leg0.note)
		}
		for i := range len(resolved) - 1 {
			a, c := resolved[i], resolved[i+1]
			leg := t.computeLeg(ctx, a, c, mode, city)
			totalKm += leg.distKm
			totalMin += leg.durMin
			fmt.Fprintf(&b, "- %s -> %s: %.1f km / 约 %.0f 分钟 (%s)\n", a.Name, c.Name, leg.distKm, math.Max(leg.durMin, 1), leg.note)
		}
		if anchorStop != nil {
			last := resolved[len(resolved)-1]
			legEnd := t.computeLeg(ctx, last, *anchorStop, mode, city)
			fmt.Fprintf(&b, "- %s -> [住处]%s: %.1f km / 约 %.0f 分钟 (%s)\n", last.Name, anchorStop.Name, legEnd.distKm, math.Max(legEnd.durMin, 1), legEnd.note)
		}
		chord := haversineKm(resolved[0].Lat, resolved[0].Lon, resolved[len(resolved)-1].Lat, resolved[len(resolved)-1].Lon)
		straightSum := 0.0
		for i := range len(resolved) - 1 {
			straightSum += haversineKm(resolved[i].Lat, resolved[i].Lon, resolved[i+1].Lat, resolved[i+1].Lon)
		}
		backtrackHint := ""
		if len(resolved) >= 3 && chord > 0.5 && straightSum/chord > 2.2 {
			backtrackHint = fmt.Sprintf(" | ⚠️折返度偏高(路径/起终直线=%.1fx)，建议用 cluster 重排", straightSum/chord)
		}
		fmt.Fprintf(&b, "总计(景点间): %.1f km / 约 %.0f 分钟 (不含游览与排队时间)%s\n\n", totalKm, math.Max(totalMin, 1), backtrackHint)
		b.WriteString("各站点坐标 (WGS-84，可直接传给 chart.route_map 或 trip):\n")
		for i, s := range resolved {
			fmt.Fprintf(&b, "%d. %s: lat=%.4f, lon=%.4f | %s\n", i+1, s.Name, s.Lat, s.Lon, mapSearchLink(s))
		}
	case "cluster":
		days := min(max(cmp.Or(args.Days, 1), 1), min(7, len(resolved)))
		clusters := clusterStops(resolved, days)
		fmt.Fprintf(&b, "按地理位置均衡聚类重排 (%d 天, %d 个站点，最小化折返):\n", len(clusters), len(resolved))
		for di, grp := range clusters {
			ordered := optimizeStopOrder(grp)
			var dayKm float64
			for i := range len(ordered) - 1 {
				dayKm += haversineKm(ordered[i].Lat, ordered[i].Lon, ordered[i+1].Lat, ordered[i+1].Lon)
			}
			ancInfo := ""
			if anchorStop != nil && len(ordered) > 0 {
				dStart := haversineKm(anchorStop.Lat, anchorStop.Lon, ordered[0].Lat, ordered[0].Lon)
				dEnd := haversineKm(ordered[len(ordered)-1].Lat, ordered[len(ordered)-1].Lon, anchorStop.Lat, anchorStop.Lon)
				ancInfo = fmt.Sprintf(", 距住处 首%.1fkm/末%.1fkm", dStart, dEnd)
			}
			fmt.Fprintf(&b, "\nDay %d (%d站, 直线合计 %.1f km%s):\n", di+1, len(ordered), dayKm, ancInfo)
			for si, s := range ordered {
				legHint := ""
				if si > 0 {
					d := haversineKm(ordered[si-1].Lat, ordered[si-1].Lon, s.Lat, s.Lon)
					legHint = fmt.Sprintf(" (距上站 %.1fkm)", d)
				}
				extra := ""
				if s.StatusNote != "" {
					extra = " [" + s.StatusNote + "]"
				}
				fmt.Fprintf(&b, "  %d. %s [%.4f, %.4f]%s%s | %s\n", si+1, s.Name, s.Lat, s.Lon, legHint, extra, mapSearchLink(s))
			}
		}
	default:
		return ToolResult{}, fmt.Errorf("map_route: unsupported action %q (use geocode|route|cluster)", action)
	}
	if len(failed) > 0 {
		fmt.Fprintf(&b, "\n未定位到的地点(可补充城市或英文名重试): %s\n", strings.Join(failed, ", "))
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData("map_route:"+action, strings.TrimSpace(b.String()))}, nil
}

func (t *MapRouteTool) resolveStop(ctx context.Context, query, city string) (resolvedStop, error) {
	t.mu.RLock()
	amapKey, amapURL := t.amapKey, t.amapURL
	gKey, gPlacesURL := t.googlePlacesKey, t.gPlacesURL
	t.mu.RUnlock()

	cnTarget := isMainlandChinaQuery(city, query)
	if amapKey != "" && cnTarget {
		if st, ok := t.resolveAMap(ctx, query, city, amapKey, amapURL); ok {
			return st, nil
		}
	}
	if gKey != "" && (!cnTarget || amapKey == "") {
		if st, ok := t.resolveGooglePlaces(ctx, query, city, gKey, gPlacesURL); ok {
			return st, nil
		}
	}
	if t.weather == nil {
		return resolvedStop{}, errors.New("map_route: geocoder unavailable")
	}
	p, err := t.weather.ResolveGeo(ctx, query, city)
	if err != nil {
		return resolvedStop{}, err
	}
	inCN := isInChinaBounds(p.Lat, p.Lon, p.Region)
	return resolvedStop{Query: query, Name: cmp.Or(query, p.Name), Region: p.Region, Lat: p.Lat, Lon: p.Lon, InCN: inCN, Source: "osm"}, nil
}

// isMainlandChinaQuery returns true only when city/query targets mainland China,
// preventing overseas Chinese-named queries (e.g. 京都/巴黎/东京/香港/台北) from hitting AMap domestic POIs.
func isMainlandChinaQuery(city, query string) bool {
	if cc := InferCountryCode(city); cc != "" {
		return cc == "CN"
	}
	if cc := InferCountryCode(query); cc != "" {
		return cc == "CN"
	}
	if city != "" {
		if p, ok := lookupBuiltinGeoExact(city); ok {
			return strings.HasPrefix(p.Region, "中国") && !strings.Contains(p.Region, "香港") && !strings.Contains(p.Region, "澳门") && !strings.Contains(p.Region, "台湾")
		}
	}
	if query != "" {
		if p, ok := lookupBuiltinGeoExact(query); ok {
			return strings.HasPrefix(p.Region, "中国") && !strings.Contains(p.Region, "香港") && !strings.Contains(p.Region, "澳门") && !strings.Contains(p.Region, "台湾")
		}
	}
	// Unknown city name: only route to AMap when Chinese text is present and no overseas country/region cue matches.
	return (looksChineseQuery(query) || looksChineseQuery(city)) && InferCountryCode(city+" "+query) == ""
}

func (t *MapRouteTool) resolveAMap(ctx context.Context, query, city, key, baseURL string) (resolvedStop, bool) {
	if city == "" {
		return t.fetchAMapPOI(ctx, query, "", false, key, baseURL)
	}
	stop, ok := t.fetchAMapPOI(ctx, query, city, true, key, baseURL)
	needRetry := !ok || amapHitLooksMismatched(query, stop.Name)
	if !needRetry {
		return stop, true
	}
	// Retry without citylimit (and without city bias for cross-city transit hubs like "揭阳潮汕国际机场" queried under city="汕头")
	// while still enforcing the 150km distance sanity check against city center.
	retryCity := city
	if isTransitHubQuery(query) {
		retryCity = ""
	}
	alt, altOK := t.fetchAMapPOI(ctx, query, retryCity, false, key, baseURL)
	if !altOK {
		return stop, ok
	}
	if center, hasCenter := lookupBuiltinGeoExact(city); hasCenter && haversineKm(center.Lat, center.Lon, alt.Lat, alt.Lon) > 150.0 {
		return stop, ok
	}
	if !ok || amapNameOverlapScore(query, alt.Name) > amapNameOverlapScore(query, stop.Name)+0.12 {
		return alt, true
	}
	return stop, ok
}

func isTransitHubQuery(q string) bool {
	return util.ContainsAny(strings.TrimSpace(q), "机场", "高铁站", "火车站", "动车站", "客运站", "口岸", "邮轮母港")
}

func amapNameOverlapScore(query, poiName string) float64 {
	clean := func(s string) []rune {
		s = strings.ToLower(strings.TrimSpace(s))
		out := make([]rune, 0, len(s))
		for _, r := range s {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || (r >= 0x4E00 && r <= 0x9FFF) {
				out = append(out, r)
			}
		}
		return out
	}
	qr, pr := clean(query), clean(poiName)
	if len(qr) == 0 || len(pr) == 0 {
		return 0
	}
	pset := make(map[rune]struct{}, len(pr))
	for _, r := range pr {
		pset[r] = struct{}{}
	}
	hits := 0
	for _, r := range qr {
		if _, ok := pset[r]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(qr))
}

func amapHitLooksMismatched(query, poiName string) bool {
	if strings.TrimSpace(poiName) == "" {
		return true
	}
	if strings.Contains(poiName, query) {
		return false
	}
	// Guard against airport/station queries matching shuttle ticket offices (e.g. "潮汕机场快线").
	if isTransitHubQuery(query) && util.ContainsAny(poiName, "快线", "大巴", "候机楼", "售票", "停车场", "地铁站", "公交") && !util.ContainsAny(query, "快线", "大巴", "候机楼", "停车场") {
		return true
	}
	return amapNameOverlapScore(query, poiName) < 0.55
}

func (t *MapRouteTool) fetchAMapPOI(ctx context.Context, query, city string, cityLimit bool, key, baseURL string) (resolvedStop, bool) {
	if !t.allowMaps("amap", "place_text") {
		return resolvedStop{}, false
	}
	start := time.Now()
	gctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u := baseURL + "/place/text?key=" + url.QueryEscape(key) + "&keywords=" + url.QueryEscape(query) + "&extensions=all&offset=1&page=1"
	if city != "" {
		u += "&city=" + url.QueryEscape(city)
		if cityLimit {
			u += "&citylimit=true"
		}
	}
	raw, _, code, err := netutil.FetchLimited(gctx, t.client.Get(), u, 256<<10, nil)
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		t.recordMaps("amap", "place_text", false, start)
		return resolvedStop{}, false
	}
	t.recordMaps("amap", "place_text", true, start)
	poi := gjson.GetBytes(raw, "pois.0")
	loc := poi.Get("location").String()
	lonS, latS, ok := strings.Cut(loc, ",")
	if !ok {
		return resolvedStop{}, false
	}
	gcjLon, e1 := strconv.ParseFloat(lonS, 64)
	gcjLat, e2 := strconv.ParseFloat(latS, 64)
	if e1 != nil || e2 != nil {
		return resolvedStop{}, false
	}
	// Convert AMap GCJ-02 -> canonical internal WGS-84.
	wLat, wLon := gcj02ToWGS84(gcjLat, gcjLon)
	// Guard against cross-province namesake matches when a known city center is supplied.
	if city != "" {
		if center, ok := lookupBuiltinGeoExact(city); ok && haversineKm(center.Lat, center.Lon, wLat, wLon) > 150.0 {
			return resolvedStop{}, false
		}
	}
	region := strings.TrimSpace(poi.Get("cityname").String() + " " + poi.Get("adname").String())
	ratingNote := ""
	if r := strings.TrimSpace(poi.Get("biz_ext.rating").String()); r != "" && r != "[]" {
		ratingNote = "评分:" + r
	}
	return resolvedStop{
		Query: query, Name: cmp.Or(poi.Get("name").String(), query), Region: region,
		Lat: wLat, Lon: wLon, InCN: true, Source: "amap", RatingNote: ratingNote,
		OpeningHours: strings.TrimSpace(poi.Get("biz_ext.open_time").String()),
	}, true
}

func amapStrField(r gjson.Result) string {
	if r.Type != gjson.String {
		return ""
	}
	return strings.TrimSpace(r.String())
}

// LookupPOIDetail queries AMap Place Text Search for rich POI metadata (rating, cost, hours, address, photos)
// while sharing the tool's API key, SSRF-safe client, and Billing monthly quota guard.
func (t *MapRouteTool) LookupPOIDetail(ctx context.Context, query, city string) (*parser.AMapPOIInfo, error) {
	q := strings.TrimSpace(query)
	if t == nil || q == "" {
		return nil, errors.New("amap poi: empty query")
	}
	t.mu.RLock()
	key, baseURL := t.amapKey, t.amapURL
	t.mu.RUnlock()
	if key == "" || baseURL == "" {
		return nil, errors.New("amap poi: api key not configured")
	}
	if !t.allowMaps("amap", "place_text") {
		return nil, errors.New("amap poi: monthly quota reached")
	}
	searchOnce := func(cityBias string, cityLimit bool) (gjson.Result, error) {
		start := time.Now()
		gctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		u := baseURL + "/place/text?key=" + url.QueryEscape(key) + "&keywords=" + url.QueryEscape(q) + "&extensions=all&offset=3&page=1"
		if cityBias != "" {
			u += "&city=" + url.QueryEscape(cityBias)
			if cityLimit {
				u += "&citylimit=true"
			}
		}
		raw, _, code, err := netutil.FetchLimited(gctx, t.client.Get(), u, 256<<10, nil)
		if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
			t.recordMaps("amap", "place_text", false, start)
			return gjson.Result{}, cmp.Or(err, fmt.Errorf("amap poi HTTP %d", code))
		}
		t.recordMaps("amap", "place_text", true, start)
		return gjson.GetBytes(raw, "pois"), nil
	}
	city = strings.TrimSpace(city)
	pois, err := searchOnce(city, city != "")
	if err != nil {
		return nil, err
	}
	arr := pois.Array()
	if len(arr) == 0 && city != "" && t.allowMaps("amap", "place_text") {
		if pois2, err2 := searchOnce(city, false); err2 == nil {
			arr = pois2.Array()
		}
	}
	if len(arr) == 0 {
		return nil, errors.New("amap poi: no match")
	}
	best := arr[0]
	bestScore := amapNameOverlapScore(q, amapStrField(best.Get("name")))
	for _, cand := range arr[1:] {
		if sc := amapNameOverlapScore(q, amapStrField(cand.Get("name"))); sc > bestScore {
			best, bestScore = cand, sc
		}
	}
	var photos []string
	for _, ph := range best.Get("photos").Array() {
		if u := amapStrField(ph.Get("url")); u != "" && len(photos) < 3 {
			photos = append(photos, u)
		}
	}
	return &parser.AMapPOIInfo{
		Name:     amapStrField(best.Get("name")),
		Type:     amapStrField(best.Get("type")),
		Address:  amapStrField(best.Get("address")),
		City:     amapStrField(best.Get("cityname")),
		District: amapStrField(best.Get("adname")),
		Rating:   amapStrField(best.Get("biz_ext.rating")),
		Cost:     amapStrField(best.Get("biz_ext.cost")),
		OpenTime: amapStrField(best.Get("biz_ext.open_time")),
		Tel:      amapStrField(best.Get("tel")),
		Photos:   photos,
	}, nil
}

func (t *MapRouteTool) resolveGooglePlaces(ctx context.Context, query, city, apiKey, endpoint string) (resolvedStop, bool) {
	cli := t.client.Get()
	if cli == nil || apiKey == "" || endpoint == "" || !t.allowMaps("google", "place_text") {
		return resolvedStop{}, false
	}
	start := time.Now()
	textQ := strings.TrimSpace(city + " " + query)
	body, _ := json.Marshal(map[string]any{"textQuery": textQ, "languageCode": "zh-CN", "maxResultCount": 1})
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(pctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return resolvedStop{}, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Goog-Api-Key", apiKey)
	req.Header.Set("X-Goog-FieldMask", "places.displayName,places.formattedAddress,places.location,places.businessStatus,places.rating,places.userRatingCount,places.regularOpeningHours.weekdayDescriptions")
	resp, err := cli.Do(req)
	if err != nil {
		t.recordMaps("google", "place_text", false, start)
		return resolvedStop{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		t.recordMaps("google", "place_text", false, start)
		return resolvedStop{}, false
	}
	t.recordMaps("google", "place_text", true, start)
	var rawBuf bytes.Buffer
	_, _ = rawBuf.ReadFrom(http.MaxBytesReader(nil, resp.Body, 256<<10))
	p := gjson.GetBytes(rawBuf.Bytes(), "places.0")
	if !p.Exists() {
		return resolvedStop{}, false
	}
	lat := p.Get("location.latitude").Float()
	lon := p.Get("location.longitude").Float()
	if lat == 0 && lon == 0 {
		return resolvedStop{}, false
	}
	statusNote := ""
	switch p.Get("businessStatus").String() {
	case "CLOSED_PERMANENTLY":
		statusNote = "⚠️已永久停业"
	case "CLOSED_TEMPORARILY":
		statusNote = "⚠️暂停营业"
	}
	ratingNote := ""
	if r := p.Get("rating").Float(); r > 0 {
		ratingNote = fmt.Sprintf("评分:%.1f(%d)", r, p.Get("userRatingCount").Int())
	}
	var rawHrs []string
	for _, h := range p.Get("regularOpeningHours.weekdayDescriptions").Array() {
		if s := strings.TrimSpace(h.String()); s != "" {
			rawHrs = append(rawHrs, s)
		}
	}
	return resolvedStop{
		Query: query, Name: cmp.Or(p.Get("displayName.text").String(), query),
		Region: p.Get("formattedAddress").String(), Lat: lat, Lon: lon,
		InCN: isInChinaBounds(lat, lon, p.Get("formattedAddress").String()), Source: "google_places",
		StatusNote: statusNote, RatingNote: ratingNote, OpeningHours: compactOpeningHours(rawHrs),
	}, true
}

// compactOpeningHours summarizes all 7 weekday opening-hour lines without dropping Thu-Sun closures.
func compactOpeningHours(days []string) string {
	if len(days) == 0 {
		return ""
	}
	var closedDays []string
	type spanGroup struct {
		hours string
		days  []string
	}
	var groups []spanGroup
	groupIdx := map[string]int{}
	for _, line := range days {
		day, hrs, ok := strings.Cut(line, ":")
		if !ok {
			day, hrs, ok = strings.Cut(line, "：")
		}
		if !ok {
			continue
		}
		day = strings.TrimSpace(day)
		hrs = strings.TrimSpace(hrs)
		low := strings.ToLower(hrs)
		if strings.Contains(hrs, "休息") || strings.Contains(hrs, "休馆") || strings.Contains(hrs, "闭馆") || strings.Contains(low, "closed") {
			closedDays = append(closedDays, day)
			continue
		}
		if idx, exists := groupIdx[hrs]; exists {
			groups[idx].days = append(groups[idx].days, day)
		} else {
			groupIdx[hrs] = len(groups)
			groups = append(groups, spanGroup{hours: hrs, days: []string{day}})
		}
	}
	var parts []string
	if len(closedDays) > 0 {
		parts = append(parts, "⚠️"+strings.Join(closedDays, "/")+"休息")
	}
	for _, g := range groups {
		if len(g.days) >= 5 && len(closedDays) > 0 {
			parts = append(parts, "其余 "+g.hours)
		} else if len(g.days) == 7 {
			parts = append(parts, "每天 "+g.hours)
		} else {
			parts = append(parts, strings.Join(g.days, "/")+" "+g.hours)
		}
	}
	if len(parts) == 0 {
		return util.ClipRunes(strings.Join(days, "; "), 120)
	}
	return util.ClipRunes(strings.Join(parts, "; "), 120)
}

func (t *MapRouteTool) lookupOverpassOpeningHours(ctx context.Context, lat, lon float64) string {
	t.mu.RLock()
	ep := t.overpassURL
	t.mu.RUnlock()
	if ep == "" || ep == "disabled" {
		return ""
	}
	key := fmt.Sprintf("%.4f,%.4f", lat, lon)
	if t.hoursCache != nil {
		t.hoursMu.Lock()
		ent, ok := t.hoursCache.Get(key)
		t.hoursMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ent.hours
		}
	}
	q := fmt.Sprintf(`[out:json][timeout:4];(node(around:120,%.5f,%.5f)["opening_hours"];way(around:120,%.5f,%.5f)["opening_hours"];);out tags 3;`, lat, lon, lat, lon)
	octx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	u := ep + "?data=" + url.QueryEscape(q)
	raw, _, code, err := netutil.FetchLimited(octx, t.client.Get(), u, 64<<10, map[string]string{"User-Agent": "fatfish-map-route/1.0"})
	oh := ""
	ttl := 7 * 24 * time.Hour
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		ttl = 30 * time.Minute
	} else {
		for _, el := range gjson.GetBytes(raw, "elements").Array() {
			if v := strings.TrimSpace(el.Get("tags.opening_hours").String()); v != "" {
				oh = v
				break
			}
		}
	}
	if t.hoursCache != nil {
		t.hoursMu.Lock()
		t.hoursCache.Add(key, cachedHours{hours: oh, expiresAt: time.Now().Add(ttl)})
		t.hoursMu.Unlock()
	}
	return oh
}

// FetchRouteBasemap retrieves lightweight OSM water/river/rail lines via Overpass for route_map.png.
// Returns nil quickly on large bboxes (>55km), disabled Overpass, or upstream errors so rendering never blocks.
func (t *MapRouteTool) FetchRouteBasemap(ctx context.Context, minLat, minLon, maxLat, maxLon float64) *RouteBasemap {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	ep := t.overpassURL
	t.mu.RUnlock()
	if ep == "" || ep == "disabled" {
		return nil
	}
	if haversineKm(minLat, minLon, maxLat, maxLon) > 55.0 {
		return nil
	}
	padLat := max(0.008, (maxLat-minLat)*0.18)
	padLon := max(0.008, (maxLon-minLon)*0.18)
	s, w, n, e := minLat-padLat, minLon-padLon, maxLat+padLat, maxLon+padLon
	cacheKey := fmt.Sprintf("%.2f,%.2f,%.2f,%.2f", s, w, n, e)
	if t.basemapCache != nil {
		t.basemapMu.Lock()
		ent, ok := t.basemapCache.Get(cacheKey)
		t.basemapMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ent.bm
		}
	}
	q := fmt.Sprintf(`[out:json][timeout:4];(way["waterway"~"river|canal"](%.4f,%.4f,%.4f,%.4f);way["natural"="water"]["water"~"river|lake|harbour"](%.4f,%.4f,%.4f,%.4f);way["railway"~"subway|rail"](%.4f,%.4f,%.4f,%.4f););out geom 80;`,
		s, w, n, e, s, w, n, e, s, w, n, e)
	bctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	raw, _, code, err := netutil.FetchLimited(bctx, t.client.Get(), ep+"?data="+url.QueryEscape(q), 512<<10, map[string]string{"User-Agent": "fatfish-map-route/1.0"})
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		if t.basemapCache != nil {
			t.basemapMu.Lock()
			t.basemapCache.Add(cacheKey, cachedBasemap{bm: nil, expiresAt: time.Now().Add(15 * time.Minute)})
			t.basemapMu.Unlock()
		}
		return nil
	}
	bm := &RouteBasemap{}
	for _, el := range gjson.GetBytes(raw, "elements").Array() {
		geom := el.Get("geometry").Array()
		if len(geom) < 2 {
			continue
		}
		step := 1
		if len(geom) > 36 {
			step = len(geom) / 24
		}
		pts := make([][2]float64, 0, 28)
		for i := 0; i < len(geom); i += step {
			pts = append(pts, [2]float64{geom[i].Get("lat").Float(), geom[i].Get("lon").Float()})
		}
		if last := geom[len(geom)-1]; len(geom)%step != 1 {
			pts = append(pts, [2]float64{last.Get("lat").Float(), last.Get("lon").Float()})
		}
		switch {
		case el.Get("tags.natural").String() == "water":
			if len(pts) >= 3 && len(bm.WaterPolys) < 25 {
				bm.WaterPolys = append(bm.WaterPolys, pts)
			}
		case el.Get("tags.waterway").Exists():
			if len(bm.Waterways) < 30 {
				bm.Waterways = append(bm.Waterways, pts)
			}
		case el.Get("tags.railway").Exists():
			if len(bm.RailLines) < 35 {
				bm.RailLines = append(bm.RailLines, pts)
			}
		}
	}
	if len(bm.WaterPolys) == 0 && len(bm.Waterways) == 0 && len(bm.RailLines) == 0 {
		bm = nil
	}
	if t.basemapCache != nil {
		t.basemapMu.Lock()
		t.basemapCache.Add(cacheKey, cachedBasemap{bm: bm, expiresAt: time.Now().Add(7 * 24 * time.Hour)})
		t.basemapMu.Unlock()
	}
	return bm
}

type routeLeg struct {
	distKm float64
	durMin float64
	note   string
}

func (t *MapRouteTool) computeLeg(ctx context.Context, a, b resolvedStop, mode, city string) routeLeg {
	t.mu.RLock()
	amapKey, amapURL, osrmURL := t.amapKey, t.amapURL, t.osrmURL
	gKey, gRoutesURL := t.googlePlacesKey, t.gRoutesURL
	t.mu.RUnlock()

	if amapKey != "" && a.InCN && b.InCN {
		if leg, ok := t.routeAMap(ctx, a, b, mode, city, amapKey, amapURL); ok {
			return leg
		}
	}
	if mode == "transit" && gKey != "" && !(a.InCN && b.InCN) {
		if leg, ok := t.routeGoogleTransit(ctx, a, b, gKey, gRoutesURL); ok {
			return leg
		}
	}
	if mode != "transit" && osrmURL != "" {
		if leg, ok := t.routeOSRM(ctx, a, b, mode, osrmURL); ok {
			return leg
		}
	}
	// Graceful haversine + corridor-aware estimate fallback.
	straight := haversineKm(a.Lat, a.Lon, b.Lat, b.Lon)
	detour := straight * 1.32
	var speedKmh, overheadMin float64
	label := "直线×1.32估算"
	switch mode {
	case "walking":
		speedKmh, overheadMin = 4.5, 0
	case "cycling":
		speedKmh, overheadMin = 13.0, 2
	case "driving":
		speedKmh, overheadMin = 28.0, 4
		if detour > 30 {
			speedKmh = 68.0
		}
	default: // distance-tiered transit heuristic distinguishing urban metro vs regional/HSR rail
		switch {
		case detour < 4:
			speedKmh, overheadMin, label = 16.0, 8, "市区公交/步行估算"
		case detour < 25:
			speedKmh, overheadMin, label = 28.0, 10, "市区地铁/电车估算"
		case detour < 110:
			speedKmh, overheadMin, label = 58.0, 18, "城际/机场快线估算"
		default:
			speedKmh, overheadMin, label = 155.0, 30, "高铁/新干线/特急估算"
		}
		if amapKey == "" && a.InCN && b.InCN {
			label += "(未配高德Key)"
		}
	}
	return routeLeg{distKm: detour, durMin: detour/speedKmh*60.0 + overheadMin, note: label}
}

func (t *MapRouteTool) routeGoogleTransit(ctx context.Context, a, b resolvedStop, apiKey, endpoint string) (routeLeg, bool) {
	cli := t.client.Get()
	if cli == nil || apiKey == "" || endpoint == "" || !t.allowMaps("google", "route") {
		return routeLeg{}, false
	}
	start := time.Now()
	payload := map[string]any{
		"origin":       map[string]any{"location": map[string]any{"latLng": map[string]float64{"latitude": a.Lat, "longitude": a.Lon}}},
		"destination":  map[string]any{"location": map[string]any{"latLng": map[string]float64{"latitude": b.Lat, "longitude": b.Lon}}},
		"travelMode":   "TRANSIT",
		"languageCode": "zh-CN",
	}
	body, _ := json.Marshal(payload)
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return routeLeg{}, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Goog-Api-Key", apiKey)
	req.Header.Set("X-Goog-FieldMask", "routes.distanceMeters,routes.duration,routes.legs.steps.transitDetails.transitLine.nameShort")
	resp, err := cli.Do(req)
	if err != nil {
		t.recordMaps("google", "route", false, start)
		return routeLeg{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		t.recordMaps("google", "route", false, start)
		return routeLeg{}, false
	}
	t.recordMaps("google", "route", true, start)
	var rawBuf bytes.Buffer
	_, _ = rawBuf.ReadFrom(http.MaxBytesReader(nil, resp.Body, 256<<10))
	rt := gjson.GetBytes(rawBuf.Bytes(), "routes.0")
	if !rt.Exists() {
		return routeLeg{}, false
	}
	distM := rt.Get("distanceMeters").Float()
	durStr := strings.TrimSuffix(rt.Get("duration").String(), "s")
	durS, _ := strconv.ParseFloat(durStr, 64)
	if durS <= 0 {
		return routeLeg{}, false
	}
	var lines []string
	for _, st := range rt.Get("legs.0.steps").Array() {
		if nm := strings.TrimSpace(st.Get("transitDetails.transitLine.nameShort").String()); nm != "" {
			lines = append(lines, nm)
		}
		if len(lines) >= 3 {
			break
		}
	}
	note := "Google公交/轨交"
	if len(lines) > 0 {
		note = "Google: " + strings.Join(lines, "→")
	}
	return routeLeg{distKm: distM / 1000.0, durMin: durS / 60.0, note: note}, true
}

func (t *MapRouteTool) routeAMap(ctx context.Context, a, b resolvedStop, mode, city, key, baseURL string) (routeLeg, bool) {
	if !t.allowMaps("amap", "route") {
		return routeLeg{}, false
	}
	start := time.Now()
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Convert canonical internal WGS-84 -> GCJ-02 exclusively at the AMap API boundary.
	aLat, aLon := wgs84ToGCJ02(a.Lat, a.Lon)
	bLat, bLon := wgs84ToGCJ02(b.Lat, b.Lon)
	orig := fmt.Sprintf("%.6f,%.6f", aLon, aLat)
	dest := fmt.Sprintf("%.6f,%.6f", bLon, bLat)
	var path string
	switch mode {
	case "walking":
		path = fmt.Sprintf("/direction/walking?key=%s&origin=%s&destination=%s", url.QueryEscape(key), orig, dest)
	case "cycling":
		path = fmt.Sprintf("/direction/bicycling?key=%s&origin=%s&destination=%s", url.QueryEscape(key), orig, dest)
	case "driving":
		path = fmt.Sprintf("/direction/driving?key=%s&origin=%s&destination=%s&strategy=0", url.QueryEscape(key), orig, dest)
	default:
		ct := cmp.Or(city, a.Region)
		path = fmt.Sprintf("/direction/transit/integrated?key=%s&origin=%s&destination=%s&city=%s", url.QueryEscape(key), orig, dest, url.QueryEscape(ct))
	}
	raw, _, code, err := netutil.FetchLimited(rctx, t.client.Get(), baseURL+path, 256<<10, nil)
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		t.recordMaps("amap", "route", false, start)
		return routeLeg{}, false
	}
	t.recordMaps("amap", "route", true, start)
	root := gjson.ParseBytes(raw)
	switch mode {
	case "transit":
		tr := root.Get("route.transits.0")
		if !tr.Exists() {
			return routeLeg{}, false
		}
		distM := tr.Get("distance").Float()
		durS := tr.Get("duration").Float()
		var segs []string
		for _, sg := range tr.Get("segments").Array() {
			for _, bl := range sg.Get("bus.buslines").Array() {
				if nm := bl.Get("name").String(); nm != "" {
					segs = append(segs, util.ClipRunes(nm, 16))
					break
				}
			}
			if len(segs) >= 3 {
				break
			}
		}
		note := "高德公交/地铁"
		if len(segs) > 0 {
			note = "高德: " + strings.Join(segs, "→")
		}
		if taxi := root.Get("route.taxi_cost").Float(); taxi > 0 {
			note += fmt.Sprintf(" | 打车约¥%.0f", taxi)
		}
		return routeLeg{distKm: distM / 1000.0, durMin: durS / 60.0, note: note}, true
	case "cycling":
		p := root.Get("data.paths.0")
		if !p.Exists() {
			return routeLeg{}, false
		}
		return routeLeg{distKm: p.Get("distance").Float() / 1000.0, durMin: p.Get("duration").Float() / 60.0, note: "高德骑行"}, true
	default:
		p := root.Get("route.paths.0")
		if !p.Exists() {
			return routeLeg{}, false
		}
		note := "高德" + pick(mode == "walking", "步行", "驾车")
		return routeLeg{distKm: p.Get("distance").Float() / 1000.0, durMin: p.Get("duration").Float() / 60.0, note: note}, true
	}
}

func (t *MapRouteTool) routeOSRM(ctx context.Context, a, b resolvedStop, mode, baseURL string) (routeLeg, bool) {
	prof := "driving"
	label := "OSRM驾车"
	switch mode {
	case "walking":
		prof, label = "foot", "OSRM步行"
	case "cycling":
		prof, label = "bike", "OSRM骑行"
	}
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/route/v1/%s/%.5f,%.5f;%.5f,%.5f?overview=false", baseURL, prof, a.Lon, a.Lat, b.Lon, b.Lat)
	raw, _, code, err := netutil.FetchLimited(rctx, t.client.Get(), u, 128<<10, map[string]string{"User-Agent": "fatfish-map-route/1.0"})
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		return routeLeg{}, false
	}
	rt := gjson.GetBytes(raw, "routes.0")
	if !rt.Exists() {
		return routeLeg{}, false
	}
	return routeLeg{distKm: rt.Get("distance").Float() / 1000.0, durMin: rt.Get("duration").Float() / 60.0, note: label}, true
}

func haversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 6371.0
	dLat := (lat2 - lat1) * math.Pi / 180.0
	dLon := (lon2 - lon1) * math.Pi / 180.0
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*math.Pi/180.0)*math.Cos(lat2*math.Pi/180.0)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return r * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(max(1-a, 0)))
}

func isInChinaBounds(lat, lon float64, region string) bool {
	if strings.Contains(region, "中国") || strings.Contains(region, "China") {
		return true
	}
	return lat >= 18.0 && lat <= 53.6 && lon >= 73.5 && lon <= 135.1
}

func looksChineseQuery(s string) bool {
	for _, r := range s {
		if r >= 0x4E00 && r <= 0x9FFF {
			return true
		}
	}
	return false
}

func mapSearchLink(s resolvedStop) string {
	if s.InCN {
		// Convert canonical WGS-84 -> GCJ-02 so uri.amap.com pin lands accurately inside China.
		gLat, gLon := wgs84ToGCJ02(s.Lat, s.Lon)
		return "https://uri.amap.com/marker?position=" + fmt.Sprintf("%.5f,%.5f", gLon, gLat) + "&name=" + url.QueryEscape(s.Name) + "&coordinate=gaode"
	}
	return "https://www.google.com/maps/search/?api=1&query=" + url.QueryEscape(fmt.Sprintf("%.5f,%.5f", s.Lat, s.Lon))
}

// clusterStops partitions stops into k geographically compact, capacity-balanced clusters
// (preventing degenerate 6-vs-1 splits) via farthest-first k-means plus bounded rebalance swaps.
func clusterStops(stops []resolvedStop, k int) [][]resolvedStop {
	n := len(stops)
	if k <= 1 || n <= 1 {
		return [][]resolvedStop{slices.Clone(stops)}
	}
	if k >= n {
		out := make([][]resolvedStop, n)
		for i, s := range stops {
			out[i] = []resolvedStop{s}
		}
		return out
	}
	type pt struct{ lat, lon float64 }
	seeds := []pt{{stops[0].Lat, stops[0].Lon}}
	for len(seeds) < k {
		bestIdx, bestDist := 0, -1.0
		for i, s := range stops {
			minD := math.MaxFloat64
			for _, sd := range seeds {
				if d := haversineKm(s.Lat, s.Lon, sd.lat, sd.lon); d < minD {
					minD = d
				}
			}
			if minD > bestDist {
				bestDist, bestIdx = minD, i
			}
		}
		seeds = append(seeds, pt{stops[bestIdx].Lat, stops[bestIdx].Lon})
	}
	assign := make([]int, n)
	recompute := func() {
		sumLat, sumLon, cnt := make([]float64, k), make([]float64, k), make([]int, k)
		for i, c := range assign {
			sumLat[c] += stops[i].Lat
			sumLon[c] += stops[i].Lon
			cnt[c]++
		}
		for c := range k {
			if cnt[c] > 0 {
				seeds[c] = pt{sumLat[c] / float64(cnt[c]), sumLon[c] / float64(cnt[c])}
			}
		}
	}
	for range 12 {
		changed := false
		for i, s := range stops {
			bestC, bestD := 0, math.MaxFloat64
			for ci, sd := range seeds {
				if d := haversineKm(s.Lat, s.Lon, sd.lat, sd.lon); d < bestD {
					bestD, bestC = d, ci
				}
			}
			if assign[i] != bestC {
				assign[i] = bestC
				changed = true
			}
		}
		if !changed {
			break
		}
		recompute()
	}
	// Capacity rebalance: keep every day within [floor(n/k), ceil(n/k)+1] (or strictly balanced <= ceil(n/k) when n >= 2k).
	counts := make([]int, k)
	for _, c := range assign {
		counts[c]++
	}
	maxCap := (n + k - 1) / k
	if n < k*2 {
		maxCap = max(maxCap, 2)
	}
	for range n * 2 {
		recompute()
		over, under := -1, -1
		for c := range k {
			if counts[c] > maxCap && (over < 0 || counts[c] > counts[over]) {
				over = c
			}
			if counts[c] < (n/k) && (under < 0 || counts[c] < counts[under]) {
				under = c
			}
		}
		if over < 0 && under < 0 {
			break
		}
		if over < 0 {
			for c := range k {
				if counts[c] > (n/k) && (over < 0 || counts[c] > counts[over]) {
					over = c
				}
			}
		}
		if under < 0 {
			for c := range k {
				if counts[c] < maxCap && (under < 0 || counts[c] < counts[under]) {
					under = c
				}
			}
		}
		if over < 0 || under < 0 || over == under {
			break
		}
		// Move the boundary point from `over` with smallest marginal distance penalty to `under`.
		bestIdx, bestCost := -1, math.MaxFloat64
		for i, c := range assign {
			if c != over {
				continue
			}
			cost := haversineKm(stops[i].Lat, stops[i].Lon, seeds[under].lat, seeds[under].lon) -
				haversineKm(stops[i].Lat, stops[i].Lon, seeds[over].lat, seeds[over].lon)
			if cost < bestCost {
				bestCost, bestIdx = cost, i
			}
		}
		if bestIdx < 0 {
			break
		}
		assign[bestIdx] = under
		counts[over]--
		counts[under]++
	}
	groups := make([][]resolvedStop, k)
	for i, c := range assign {
		groups[c] = append(groups[c], stops[i])
	}
	out := make([][]resolvedStop, 0, k)
	for _, g := range groups {
		if len(g) > 0 {
			out = append(out, g)
		}
	}
	return out
}

// optimizeStopOrder orders stops in a single day to minimize backtracking (nearest-neighbor + 2-opt open path).
func optimizeStopOrder(stops []resolvedStop) []resolvedStop {
	n := len(stops)
	if n <= 2 {
		return slices.Clone(stops)
	}
	start := 0
	for i := 1; i < n; i++ {
		if stops[i].Lon < stops[start].Lon || (stops[i].Lon == stops[start].Lon && stops[i].Lat < stops[start].Lat) {
			start = i
		}
	}
	used := make([]bool, n)
	order := make([]resolvedStop, 0, n)
	cur := start
	for len(order) < n {
		used[cur] = true
		order = append(order, stops[cur])
		next, bestD := -1, math.MaxFloat64
		for i := range n {
			if !used[i] {
				if d := haversineKm(stops[cur].Lat, stops[cur].Lon, stops[i].Lat, stops[i].Lon); d < bestD {
					bestD, next = d, i
				}
			}
		}
		if next < 0 {
			break
		}
		cur = next
	}
	pathDist := func(xs []resolvedStop) float64 {
		sum := 0.0
		for i := range len(xs) - 1 {
			sum += haversineKm(xs[i].Lat, xs[i].Lon, xs[i+1].Lat, xs[i+1].Lon)
		}
		return sum
	}
	for improved := true; improved; {
		improved = false
		base := pathDist(order)
		for i := 0; i < n-2; i++ {
			for j := i + 1; j < n-1; j++ {
				slices.Reverse(order[i+1 : j+1])
				if pathDist(order)+1e-6 < base {
					base = pathDist(order)
					improved = true
				} else {
					slices.Reverse(order[i+1 : j+1])
				}
			}
		}
	}
	return order
}
