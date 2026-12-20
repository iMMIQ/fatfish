package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

// MapRouteArgs defines the flat, $ref-free schema for POI geocoding, leg-by-leg route planning, and day clustering.
type MapRouteArgs struct {
	Action string   `json:"action" jsonschema:"required,enum=geocode,enum=route,enum=cluster" jsonschema_description:"geocode(get coords+links)|route(ordered legs duration/distance)|cluster(group POIs into contiguous days)"`
	Stops  []string `json:"stops" jsonschema:"required" jsonschema_description:"1-20 place/POI names in order (for route) or unordered (for cluster)"`
	City   string   `json:"city,omitempty" jsonschema_description:"City bias for disambiguation (e.g. 京都, 杭州)"`
	Mode   string   `json:"mode,omitempty" jsonschema:"enum=transit,enum=driving,enum=walking,enum=cycling" jsonschema_description:"default transit"`
	Days   int      `json:"days,omitempty" jsonschema_description:"Number of days for cluster (default 1, max 7)"`
}

// MapRouteTool resolves POI coordinates, computes real travel durations (AMap when keyed for CN, OSRM globally,
// haversine fallback), generates clickable map links, and clusters multi-stop itineraries to minimize backtracking.
type MapRouteTool struct {
	weather *WeatherTool
	client  *netutil.ClientBox
	mu      sync.RWMutex
	amapKey string
	amapURL string
	osrmURL string
}

func NewMapRouteTool(weather *WeatherTool, allowHosts []string, amapAPIKey, osrmBaseURL string) *MapRouteTool {
	return &MapRouteTool{
		weather: weather,
		client:  netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 12 * time.Second, AllowHosts: allowHosts}),
		amapKey: strings.TrimSpace(amapAPIKey),
		amapURL: "https://restapi.amap.com/v3",
		osrmURL: cmp.Or(strings.TrimRight(strings.TrimSpace(osrmBaseURL), "/"), "https://router.project-osrm.org"),
	}
}

func (t *MapRouteTool) UpdateConfig(allowHosts []string, overseasProxyURL, amapAPIKey, osrmBaseURL string) {
	t.client.UpdateConfig(allowHosts, overseasProxyURL)
	t.mu.Lock()
	t.amapKey = strings.TrimSpace(amapAPIKey)
	t.osrmURL = cmp.Or(strings.TrimRight(strings.TrimSpace(osrmBaseURL), "/"), "https://router.project-osrm.org")
	t.mu.Unlock()
}

func (t *MapRouteTool) Name() string           { return "map_route" }
func (t *MapRouteTool) ReadOnly() bool         { return true }
func (t *MapRouteTool) Timeout() time.Duration { return 30 * time.Second }
func (t *MapRouteTool) Description() string {
	return "Geocode POIs, estimate/fetch real leg-by-leg travel times (transit/driving/walking/cycling), cluster POIs into contiguous daily loops (minimizing backtracking), and emit AMap/Google Maps links."
}

type resolvedStop struct {
	Query  string
	Name   string
	Region string
	Lat    float64
	Lon    float64
	InCN   bool
	Source string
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

	resolved := make([]resolvedStop, 0, len(stops))
	var failed []string
	for _, q := range stops {
		st, err := t.resolveStop(ctx, q, city)
		if err != nil {
			failed = append(failed, q)
			continue
		}
		resolved = append(resolved, st)
	}
	if len(resolved) == 0 {
		return ToolResult{}, fmt.Errorf("map_route: could not locate any of the requested places (%s)", strings.Join(failed, ", "))
	}

	var b strings.Builder
	switch action {
	case "geocode":
		b.WriteString("地点坐标与地图链接:\n")
		for i, s := range resolved {
			fmt.Fprintf(&b, "%d. %s | lat=%.4f, lon=%.4f | %s | 地图: %s\n",
				i+1, s.Name, s.Lat, s.Lon, cmp.Or(s.Region, s.Source), mapSearchLink(s))
		}
	case "route":
		if len(resolved) < 2 {
			fmt.Fprintf(&b, "仅解析到 1 个有效点: %s (%.4f, %.4f) | 地图: %s\n", resolved[0].Name, resolved[0].Lat, resolved[0].Lon, mapSearchLink(resolved[0]))
			break
		}
		fmt.Fprintf(&b, "顺路动线测算 (mode=%s, city=%s):\n", mode, cmp.Or(city, "auto"))
		var totalKm, totalMin float64
		for i := range len(resolved) - 1 {
			a, c := resolved[i], resolved[i+1]
			leg := t.computeLeg(ctx, a, c, mode, city)
			totalKm += leg.distKm
			totalMin += leg.durMin
			fmt.Fprintf(&b, "- %s -> %s: %.1f km / 约 %.0f 分钟 (%s)\n", a.Name, c.Name, leg.distKm, math.Max(leg.durMin, 1), leg.note)
		}
		fmt.Fprintf(&b, "总计: %.1f km / 约 %.0f 分钟 (不含游览与排队时间)\n\n", totalKm, math.Max(totalMin, 1))
		b.WriteString("各站点坐标 (可直接传给 chart.route_map 或 trip):\n")
		for i, s := range resolved {
			fmt.Fprintf(&b, "%d. %s: lat=%.4f, lon=%.4f | %s\n", i+1, s.Name, s.Lat, s.Lon, mapSearchLink(s))
		}
	case "cluster":
		days := min(max(cmp.Or(args.Days, 1), 1), min(7, len(resolved)))
		clusters := clusterStops(resolved, days)
		fmt.Fprintf(&b, "按地理位置聚类重排 (%d 天, %d 个站点，最小化折返):\n", len(clusters), len(resolved))
		for di, grp := range clusters {
			ordered := optimizeStopOrder(grp)
			var dayKm float64
			for i := range len(ordered) - 1 {
				dayKm += haversineKm(ordered[i].Lat, ordered[i].Lon, ordered[i+1].Lat, ordered[i+1].Lon)
			}
			fmt.Fprintf(&b, "\nDay %d (直线合计 %.1f km):\n", di+1, dayKm)
			for si, s := range ordered {
				legHint := ""
				if si > 0 {
					d := haversineKm(ordered[si-1].Lat, ordered[si-1].Lon, s.Lat, s.Lon)
					legHint = fmt.Sprintf(" (距上站 %.1fkm)", d)
				}
				fmt.Fprintf(&b, "  %d. %s [%.4f, %.4f]%s | %s\n", si+1, s.Name, s.Lat, s.Lon, legHint, mapSearchLink(s))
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
	t.mu.RUnlock()

	if amapKey != "" && (looksChineseQuery(query) || looksChineseQuery(city)) {
		if st, ok := t.resolveAMap(ctx, query, city, amapKey, amapURL); ok {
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

func (t *MapRouteTool) resolveAMap(ctx context.Context, query, city, key, baseURL string) (resolvedStop, bool) {
	gctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u := baseURL + "/place/text?key=" + url.QueryEscape(key) + "&keywords=" + url.QueryEscape(query) + "&offset=1&page=1"
	if city != "" {
		u += "&city=" + url.QueryEscape(city) + "&citylimit=false"
	}
	raw, _, code, err := netutil.FetchLimited(gctx, t.client.Get(), u, 256<<10, nil)
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		return resolvedStop{}, false
	}
	poi := gjson.GetBytes(raw, "pois.0")
	loc := poi.Get("location").String()
	lonS, latS, ok := strings.Cut(loc, ",")
	if !ok {
		return resolvedStop{}, false
	}
	lon, e1 := strconv.ParseFloat(lonS, 64)
	lat, e2 := strconv.ParseFloat(latS, 64)
	if e1 != nil || e2 != nil {
		return resolvedStop{}, false
	}
	region := strings.TrimSpace(poi.Get("cityname").String() + " " + poi.Get("adname").String())
	return resolvedStop{Query: query, Name: cmp.Or(poi.Get("name").String(), query), Region: region, Lat: lat, Lon: lon, InCN: true, Source: "amap"}, true
}

type routeLeg struct {
	distKm float64
	durMin float64
	note   string
}

func (t *MapRouteTool) computeLeg(ctx context.Context, a, b resolvedStop, mode, city string) routeLeg {
	t.mu.RLock()
	amapKey, amapURL, osrmURL := t.amapKey, t.amapURL, t.osrmURL
	t.mu.RUnlock()

	if amapKey != "" && a.InCN && b.InCN {
		if leg, ok := t.routeAMap(ctx, a, b, mode, city, amapKey, amapURL); ok {
			return leg
		}
	}
	if mode != "transit" && osrmURL != "" {
		if leg, ok := t.routeOSRM(ctx, a, b, mode, osrmURL); ok {
			return leg
		}
	}
	// Graceful haversine + urban detour estimate fallback.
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
	default: // transit
		speedKmh, overheadMin = 20.0, 8
		if amapKey == "" && a.InCN {
			label = "估算(未配高德Key)"
		} else {
			label = "公共交通估算"
		}
	}
	if detour > 30 && (mode == "driving" || mode == "transit") {
		speedKmh = 60.0
	}
	return routeLeg{distKm: detour, durMin: detour/speedKmh*60.0 + overheadMin, note: label}
}

func (t *MapRouteTool) routeAMap(ctx context.Context, a, b resolvedStop, mode, city, key, baseURL string) (routeLeg, bool) {
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	orig := fmt.Sprintf("%.6f,%.6f", a.Lon, a.Lat)
	dest := fmt.Sprintf("%.6f,%.6f", b.Lon, b.Lat)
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
		return routeLeg{}, false
	}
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
		return "https://uri.amap.com/marker?position=" + fmt.Sprintf("%.5f,%.5f", s.Lon, s.Lat) + "&name=" + url.QueryEscape(s.Name)
	}
	return "https://www.google.com/maps/search/?api=1&query=" + url.QueryEscape(fmt.Sprintf("%.5f,%.5f", s.Lat, s.Lon))
}

// clusterStops partitions stops into k geographically compact clusters via deterministic farthest-first k-means.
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
	// Deterministic farthest-first seed initialization.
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
	groups := make([][]resolvedStop, k)
	for i, c := range assign {
		groups[c] = append(groups[c], stops[i])
	}
	// Drop empty groups if any.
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
	// Start from the westernmost/southernmost stop (tie-broken stably) for consistent route direction.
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
	// 2-opt refinement for open route path.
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
