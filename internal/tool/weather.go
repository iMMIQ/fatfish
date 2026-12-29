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

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/travel"
	"github.com/iMMIQ/fatfish/internal/util"
)

type cachedGeoPlace struct {
	place     geoPlace
	notFound  bool
	expiresAt time.Time
}

func loadCachedLocation(tz string) (*time.Location, error) {
	return util.LoadLocationCached(tz)
}

// WeatherArgs defines the flat, $ref-free schema for global destination weather, forecast, and historical monthly climate lookup.
type WeatherArgs struct {
	City  string `json:"city" jsonschema:"required" jsonschema_description:"City or spot"`
	Days  int    `json:"days,omitempty" jsonschema_description:"Forecast days (1-10, default 5)"`
	Month int    `json:"month,omitempty" jsonschema_description:"Month 1-12 for 3-year historical climate normals"`
}

// GeoPlace represents a resolved geographic coordinate and display metadata.
type GeoPlace struct {
	Name, Region, Timezone string
	Lat, Lon               float64
}

type cachedClimate struct {
	summary   string
	expiresAt time.Time
}

// WeatherTool queries real-time weather, 1-10 day forecasts, and historical monthly climate via Open-Meteo (SSRF-safe, read-only).
type WeatherTool struct {
	client                                                        *netutil.ClientBox
	store                                                         *store.Store
	geoBaseURL, nominatimBaseURL, forecastBaseURL, archiveBaseURL string
	amapMu                                                        sync.RWMutex
	amapKey                                                       string
	amapURL                                                       string
	usageGuard                                                    MapsUsageGuard
	geoMu                                                         sync.Mutex
	geoCache                                                      *simplelru.LRU[string, cachedGeoPlace]
	nomMu                                                         sync.Mutex
	nomLastAt                                                     time.Time
	climateMu                                                     sync.Mutex
	climateCache                                                  *simplelru.LRU[string, cachedClimate]
}

func NewWeatherTool(allowHosts []string) *WeatherTool {
	gc, _ := simplelru.NewLRU[string, cachedGeoPlace](512, nil)
	cc, _ := simplelru.NewLRU[string, cachedClimate](256, nil)
	return &WeatherTool{
		client:           netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 12 * time.Second, AllowHosts: allowHosts}),
		geoBaseURL:       "https://geocoding-api.open-meteo.com/v1/search",
		nominatimBaseURL: "https://nominatim.openstreetmap.org/search",
		forecastBaseURL:  "https://api.open-meteo.com/v1/forecast",
		archiveBaseURL:   "https://archive-api.open-meteo.com/v1/archive",
		amapURL:          "https://restapi.amap.com/v3",
		geoCache:         gc,
		climateCache:     cc,
	}
}

func (t *WeatherTool) SetStore(st *store.Store) {
	if t != nil {
		t.store = st
	}
}
func (t *WeatherTool) SetAMapConfig(amapKey, amapBaseURL string) {
	if t == nil {
		return
	}
	t.amapMu.Lock()
	t.amapKey = strings.TrimSpace(amapKey)
	if u := strings.TrimRight(strings.TrimSpace(amapBaseURL), "/"); u != "" {
		t.amapURL = u
	}
	t.amapMu.Unlock()
}
func (t *WeatherTool) SetUsageGuard(g MapsUsageGuard) {
	if t == nil {
		return
	}
	t.amapMu.Lock()
	t.usageGuard = g
	t.amapMu.Unlock()
}
func (t *WeatherTool) UpdateAllowHosts(allowHosts []string) { t.client.UpdateAllowHosts(allowHosts) }
func (t *WeatherTool) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	t.client.UpdateConfig(allowHosts, overseasProxyURL)
}
func (t *WeatherTool) Name() string   { return "weather" }
func (t *WeatherTool) ReadOnly() bool { return true }
func (t *WeatherTool) Description() string {
	return "Realtime weather, 1-10d forecast, or historical monthly climate (month=1..12)."
}

type geoPlace = GeoPlace

func (t *WeatherTool) getGeoCache(ctx context.Context, cacheKey string) (GeoPlace, bool, bool) {
	if cacheKey == "" {
		return GeoPlace{}, false, false
	}
	now := time.Now()
	if t.geoCache != nil {
		t.geoMu.Lock()
		ent, ok := t.geoCache.Get(cacheKey)
		t.geoMu.Unlock()
		if ok && now.Before(ent.expiresAt) {
			return ent.place, ent.notFound, true
		}
	}
	if t.store != nil {
		if rec, err := t.store.GetPOIGeoCache(ctx, cacheKey, now); err == nil && rec != nil {
			p := GeoPlace{Name: rec.Name, Region: rec.Region, Timezone: rec.Timezone, Lat: rec.Lat, Lon: rec.Lon}
			if t.geoCache != nil {
				t.geoMu.Lock()
				t.geoCache.Add(cacheKey, cachedGeoPlace{place: p, notFound: rec.NotFound != 0, expiresAt: time.UnixMilli(rec.ExpiresAt)})
				t.geoMu.Unlock()
			}
			return p, rec.NotFound != 0, true
		}
	}
	return GeoPlace{}, false, false
}

func (t *WeatherTool) setGeoCache(ctx context.Context, cacheKey string, p GeoPlace, notFound bool, src string, ttl time.Duration) {
	if cacheKey == "" {
		return
	}
	exp := time.Now().Add(ttl)
	if t.geoCache != nil {
		t.geoMu.Lock()
		t.geoCache.Add(cacheKey, cachedGeoPlace{place: p, notFound: notFound, expiresAt: exp})
		t.geoMu.Unlock()
	}
	if t.store != nil {
		nf := 0
		if notFound {
			nf = 1
		}
		_ = t.store.PutPOIGeoCache(ctx, store.POIGeoCacheRecord{
			CacheKey: cacheKey, Name: p.Name, Region: p.Region, Timezone: p.Timezone,
			Lat: p.Lat, Lon: p.Lon, Source: src, NotFound: nf, ExpiresAt: exp.UnixMilli(),
		})
	}
}

// ResolveGeo resolves a city or POI (optionally biased by cityBias) using the shared builtin table,
// Open-Meteo geocoding, rate-limited Nominatim, in-memory LRU, and persistent SQLite poi_geo_cache.
func (t *WeatherTool) ResolveGeo(ctx context.Context, query, cityBias string) (GeoPlace, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return GeoPlace{}, errors.New("geo: empty place query")
	}
	bias := strings.TrimSpace(cityBias)
	if bias == "" {
		return t.resolvePlace(ctx, q)
	}
	// Try city-qualified Nominatim first for specific POIs (e.g. "清水寺" with city="京都") so we don't
	// collapse to the city center coordinate when a builtin city entry matches only the prefix/suffix.
	cacheKey := strings.ToLower(bias + "|" + q)
	if p, nf, ok := t.getGeoCache(ctx, cacheKey); ok {
		if nf {
			return GeoPlace{}, fmt.Errorf("geo: could not locate %q in %q", q, bias)
		}
		return p, nil
	}
	if p, ok := lookupBuiltinGeoExact(q); ok {
		return p, nil
	}
	combined := bias + " " + q
	if p, ok := t.geocodeNominatim(ctx, combined); ok {
		out := GeoPlace{Name: q, Region: cmp.Or(p.Region, bias), Lat: p.Lat, Lon: p.Lon, Timezone: p.Timezone}
		t.setGeoCache(ctx, cacheKey, out, false, "nominatim", 14*24*time.Hour)
		return out, nil
	}
	if p, ok := t.geocodeOpenMeteo(ctx, q); ok {
		t.setGeoCache(ctx, cacheKey, p, false, "open-meteo", 14*24*time.Hour)
		return p, nil
	}
	return t.resolvePlace(ctx, combined)
}

// extraGeoSpec supplements travel.AllCities() with popular CN/Asia travel destinations.
// Each ';' record is "aliases[=display]|region|lat,lon[|tz]" (defaults: "中国·" prefix + "Asia/Shanghai").
const extraGeoSpec = `广州,guangzhou,canton|广东|23.1291,113.2644; 深圳,shenzhen|广东|22.5431,114.0579; 佛山,foshan|广东|23.0215,113.1214; 珠海,zhuhai|广东|22.2710,113.5767; 东莞,dongguan|广东|23.0207,113.7518;
惠州,huizhou,南昆山|广东|23.1118,114.4162; 从化,conghua|广东|23.5489,113.5866; 清远,qingyuan|广东|23.6820,113.0560; 韶关,shaoguan|广东|24.8104,113.5972; 新丰,xinfeng|广东|24.0593,114.2054;
潮汕,汕头,shantou,chaoshan=汕头(潮汕)|广东|23.3541,116.6819; 潮州,chaozhou|广东|23.6569,116.6226; 揭阳,jieyang|广东|23.5499,116.3728; 中山,zhongshan|广东|22.5176,113.3926;
南京,nanjing|江苏|32.0603,118.7969; 苏州,suzhou|江苏|31.2989,120.5853; 昆山,kunshan|江苏|31.3856,120.9807; 无锡,wuxi|江苏|31.4912,120.3119; 常州,changzhou|江苏|31.8107,119.9741; 徐州,xuzhou|江苏|34.2058,117.2841;
江阴,jiangyin|江苏|31.9199,120.2853; 常熟,changshu|江苏|31.6537,120.7525; 张家港,zhangjiagang|江苏|31.8754,120.5554; 太仓,taicang|江苏|31.4590,121.1297;
扬州,yangzhou|江苏|32.3942,119.4129; 南通,nantong|江苏|31.9802,120.8943; 宁波,ningbo|浙江|29.8683,121.5440; 嘉兴,jiaxing|浙江|30.7468,120.7555; 绍兴,shaoxing|浙江|30.0303,120.5802; 义乌,yiwu|浙江|29.3068,120.0750; 舟山,zhoushan|浙江|29.9855,122.2072; 湖州,安吉,huzhou,anji=湖州/安吉|浙江|30.8943,120.0868;
温州,wenzhou|浙江|27.9938,120.6994; 黄山,huangshan|安徽|29.7147,118.3375; 合肥,hefei|安徽|31.8206,117.2272; 福州,fuzhou|福建|26.0745,119.2965; 泉州,quanzhou|福建|24.8741,118.6757;
武汉,wuhan|湖北|30.5928,114.3055; 长沙,changsha|湖南|28.2282,112.9388; 张家界,zhangjiajie|湖南|29.1171,110.4792; 景德镇,jingdezhen|江西|29.2688,117.1784; 南昌,nanchang|江西|28.6820,115.8579;
青岛,qingdao|山东|36.0671,120.3826; 济南,jinan|山东|36.6512,117.1201; 威海,weihai|山东|37.5131,122.1204; 郑州,zhengzhou|河南|34.7466,113.6253; 洛阳,luoyang|河南|34.6197,112.4540;
太原,taiyuan|山西|37.8706,112.5489; 大同,datong|山西|40.0768,113.3001; 天津,tianjin|天津|39.3434,117.3616; 石家庄,shijiazhuang|河北|38.0428,114.5149; 呼和浩特,hohhot|内蒙古|40.8426,111.7492;
沈阳,shenyang|辽宁|41.8057,123.4315; 大连,dalian|辽宁|38.9140,121.6147; 辽阳,liaoyang|辽宁|41.2673,123.2370; 本溪,benxi|辽宁|41.2942,123.7665; 长春,changchun|吉林|43.8171,125.3235;
延吉,延边,yanji,yanbian=延吉(延边)|吉林|42.8913,129.5089; 珲春,hunchun|吉林|42.8626,130.3659; 黑河,heihe|黑龙江|50.2452,127.5285; 漠河,mohe|黑龙江|52.9720,122.5362; 三亚,sanya|海南|18.2528,109.5120;
海口,haikou|海南|20.0440,110.1999; 桂林,guilin|广西|25.2740,110.2991; 南宁,nanning|广西|22.8170,108.3665; 大理,dali|云南|25.6065,100.2676; 丽江,lijiang|云南|26.8550,100.2278;
西双版纳,景洪,xishuangbanna|云南|22.0089,100.7974; 香格里拉,shangri-la|云南|27.8252,99.7060; 贵阳,guiyang|贵州|26.6470,106.6302; 川西,康定,kangding=康定(川西)|四川|30.0507,101.9624; 九寨沟,jiuzhaigou|四川|33.2600,103.9186;
乐山,leshan|四川|29.5521,103.7656; 拉萨,lhasa|西藏|29.6500,91.1000; 乌鲁木齐,urumqi|新疆|43.8256,87.6168; 阿勒泰,喀纳斯,altay|新疆|47.8449,88.1413; 喀什,kashgar|新疆|39.4677,75.9898;
兰州,lanzhou|甘肃|36.0611,103.8343; 敦煌,dunhuang|甘肃|40.1421,94.6620; 西宁,xining|青海|36.6171,101.7782; 银川,yinchuan|宁夏|38.4872,106.2309; 澳门,macau,macao|中国·澳门|22.1987,113.5439|Asia/Macau;
名古屋,nagoya|日本|35.1815,136.9066|Asia/Tokyo; 仙台,sendai|日本|38.2682,140.8694|Asia/Tokyo; 广岛,hiroshima|日本|34.3853,132.4553|Asia/Tokyo; 神户,kobe|日本|34.6901,135.1955|Asia/Tokyo;
奈良,nara|日本|34.6851,135.8048|Asia/Tokyo; 甲府,kofu|日本|35.6621,138.5683|Asia/Tokyo; 盛冈,morioka|日本|39.7020,141.1545|Asia/Tokyo; 岘港,da nang,danang|越南|16.0544,108.2022|Asia/Ho_Chi_Minh;
芽庄,nha trang|越南|12.2388,109.1967|Asia/Ho_Chi_Minh; 海参崴,符拉迪沃斯托克,vladivostok=海参崴(符拉迪沃斯托克)|俄罗斯|43.1155,131.8855|Asia/Vladivostok`

var (
	extraGeoIndex  = make(map[string]geoPlace, 192)
	geoFeatureRank = map[string]int{"PPLC": 5, "PPLA": 4, "PPLA2": 3, "PPLA3": 2, "PPL": 1}
)

func init() {
	for rec := range strings.SplitSeq(extraGeoSpec, ";") {
		parts := strings.Split(strings.TrimSpace(rec), "|")
		if len(parts) < 3 {
			continue
		}
		aliasPart, display, _ := strings.Cut(parts[0], "=")
		aliases := strings.Split(aliasPart, ",")
		region, tz := "中国·"+parts[1], "Asia/Shanghai"
		if len(parts) >= 4 {
			region, tz = parts[1], parts[3]
		}
		latS, lonS, _ := strings.Cut(parts[2], ",")
		lat, _ := strconv.ParseFloat(latS, 64)
		lon, _ := strconv.ParseFloat(lonS, 64)
		p := geoPlace{Name: cmp.Or(display, aliases[0]), Region: region, Lat: lat, Lon: lon, Timezone: tz}
		for _, a := range aliases {
			extraGeoIndex[strings.ToLower(strings.TrimSpace(a))] = p
		}
	}
}

func lookupBuiltinGeoExact(q string) (geoPlace, bool) {
	if q = strings.TrimSpace(q); q == "" {
		return geoPlace{}, false
	}
	cands := []string{q, cmp.Or(strings.TrimRight(q, "市县区镇"), q)}
	for _, c := range cands {
		if city, ok := travel.FindCity(c); ok {
			return geoPlace{Name: city.NameZH, Region: city.CountryZH, Lat: city.Lat, Lon: city.Lon, Timezone: city.Timezone}, true
		}
	}
	for _, c := range cands {
		if p, ok := extraGeoIndex[strings.ToLower(c)]; ok {
			return p, true
		}
	}
	return geoPlace{}, false
}

// compoundSubQueries generates narrower suffix (district/county) and parent-city fallback candidates
// for Chinese compound queries like "广州从化", "广东韶关新丰", or "杭州·桐庐".
func compoundSubQueries(query string) (suffixes, prefixes []string) {
	cleaned := strings.TrimSpace(query)
	if parts := strings.FieldsFunc(cleaned, func(r rune) bool { return strings.ContainsRune("·/-,， ", r) }); len(parts) >= 2 {
		suffixes = slices.Clone(parts[1:])
		slices.Reverse(suffixes)
		return suffixes, parts[:1]
	}
	runes := []rune(strings.TrimRight(cleaned, "市县区镇"))
	if len(runes) < 4 || slices.ContainsFunc(runes, func(r rune) bool { return r < 0x4E00 || r > 0x9FFF }) {
		return nil, nil
	}
	if len(runes) >= 5 {
		return []string{string(runes[len(runes)-3:]), string(runes[len(runes)-2:])}, []string{string(runes[:2]), string(runes[:3])}
	}
	return []string{string(runes[len(runes)-2:])}, []string{string(runes[:2])}
}

func lookupBuiltinGeo(query string) (geoPlace, bool) {
	suffixes, _ := compoundSubQueries(query)
	for _, q := range append([]string{query}, suffixes...) {
		if p, ok := lookupBuiltinGeoExact(q); ok {
			return p, true
		}
	}
	return geoPlace{}, false
}

func (t *WeatherTool) fetchGJSON(ctx context.Context, rawURL, ua string) (gjson.Result, error) {
	var hdr map[string]string
	if ua != "" {
		hdr = map[string]string{"User-Agent": ua}
	}
	raw, _, code, err := netutil.FetchLimited(ctx, t.client.Get(), rawURL, 256<<10, hdr)
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		if err == nil && code >= 400 {
			err = fmt.Errorf("HTTP %d", code)
		}
		return gjson.Result{}, cmp.Or(err, errors.New("invalid json"))
	}
	return gjson.ParseBytes(raw), nil
}

func (t *WeatherTool) resolvePlace(ctx context.Context, query string) (geoPlace, error) {
	if p, ok := lookupBuiltinGeo(query); ok {
		return p, nil
	}
	cacheKey := strings.ToLower(strings.TrimSpace(query))
	if p, nf, ok := t.getGeoCache(ctx, cacheKey); ok {
		if nf {
			return geoPlace{}, fmt.Errorf("weather: could not locate %q (try standard city name or English/Pinyin)", query)
		}
		return p, nil
	}
	putCache := func(p geoPlace) (geoPlace, error) {
		t.setGeoCache(ctx, cacheKey, p, false, "geo", 14*24*time.Hour)
		return p, nil
	}
	if isMainlandChinaQuery("", query) {
		if p, ok := t.geocodeAMapDistrict(ctx, query); ok {
			return putCache(p)
		}
	}
	if p, ok := t.geocodeOpenMeteo(ctx, query); ok {
		return putCache(p)
	}
	if p, ok := t.geocodeNominatim(ctx, query); ok {
		return putCache(p)
	}
	suffixes, prefixes := compoundSubQueries(query)
	for _, sub := range suffixes {
		if p, ok := t.geocodeOpenMeteo(ctx, sub); ok {
			return putCache(p)
		}
	}
	for _, pref := range prefixes {
		if p, ok := lookupBuiltinGeoExact(pref); ok {
			return putCache(p)
		}
		if p, ok := t.geocodeOpenMeteo(ctx, pref); ok {
			return putCache(p)
		}
	}
	if cacheKey != "" && ctx.Err() == nil {
		t.setGeoCache(ctx, cacheKey, geoPlace{}, true, "miss", 10*time.Minute)
	}
	return geoPlace{}, fmt.Errorf("weather: could not locate %q (try standard city name or English/Pinyin)", query)
}

func (t *WeatherTool) geocodeAMapDistrict(ctx context.Context, query string) (geoPlace, bool) {
	t.amapMu.RLock()
	key, baseURL, guard := t.amapKey, t.amapURL, t.usageGuard
	t.amapMu.RUnlock()
	if key == "" || baseURL == "" {
		return geoPlace{}, false
	}
	if guard != nil && !guard.AllowMapsSKU("amap", "place_text") {
		return geoPlace{}, false
	}
	start := time.Now()
	gctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	u := baseURL + "/config/district?key=" + url.QueryEscape(key) + "&keywords=" + url.QueryEscape(query) + "&subdistrict=0&extensions=base"
	root, err := t.fetchGJSON(gctx, u, "")
	if err != nil {
		if guard != nil {
			guard.RecordMapsSKU("amap", "place_text", false, time.Since(start).Milliseconds())
		}
		return geoPlace{}, false
	}
	if guard != nil {
		guard.RecordMapsSKU("amap", "place_text", true, time.Since(start).Milliseconds())
	}
	d := root.Get("districts.0")
	if !d.Exists() {
		return geoPlace{}, false
	}
	level := strings.ToLower(strings.TrimSpace(d.Get("level").String()))
	if level != "country" && level != "province" && level != "city" && level != "district" {
		return geoPlace{}, false
	}
	lonS, latS, ok := strings.Cut(d.Get("center").String(), ",")
	if !ok {
		return geoPlace{}, false
	}
	gcjLon, e1 := strconv.ParseFloat(lonS, 64)
	gcjLat, e2 := strconv.ParseFloat(latS, 64)
	if e1 != nil || e2 != nil {
		return geoPlace{}, false
	}
	wLat, wLon := gcj02ToWGS84(gcjLat, gcjLon)
	name := cmp.Or(strings.TrimSpace(d.Get("name").String()), strings.TrimSpace(query))
	return geoPlace{Name: name, Region: "中国", Timezone: "Asia/Shanghai", Lat: wLat, Lon: wLon}, true
}

func (t *WeatherTool) geocodeOpenMeteo(ctx context.Context, query string) (geoPlace, bool) {
	gctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	root, err := t.fetchGJSON(gctx, t.geoBaseURL+"?name="+url.QueryEscape(query)+"&count=10&language=zh&format=json", "")
	results := root.Get("results").Array()
	if err != nil || len(results) == 0 {
		return geoPlace{}, false
	}
	// Rank capital / provincial / major cities ahead of tiny homonymous villages.
	best := slices.MaxFunc(results, func(a, b gjson.Result) int {
		if c := cmp.Compare(a.Get("population").Int(), b.Get("population").Int()); c != 0 {
			return c
		}
		return cmp.Compare(geoFeatureRank[a.Get("feature_code").String()], geoFeatureRank[b.Get("feature_code").String()])
	})
	name, region, admin1 := best.Get("name").String(), best.Get("country").String(), best.Get("admin1").String()
	if admin1 != "" && admin1 != name {
		region = strings.TrimPrefix(region+"·"+admin1, "·")
	}
	return geoPlace{
		Name: name, Region: region, Timezone: best.Get("timezone").String(),
		Lat: best.Get("latitude").Float(), Lon: best.Get("longitude").Float(),
	}, true
}

func (t *WeatherTool) waitNominatimSlot(ctx context.Context) error {
	// Skip artificial pacing when pointing at local httptest servers.
	if strings.Contains(t.nominatimBaseURL, "127.0.0.1") || strings.Contains(t.nominatimBaseURL, "localhost") {
		return nil
	}
	const minGap = 1100 * time.Millisecond
	t.nomMu.Lock()
	now := time.Now()
	wait := time.Duration(0)
	if !t.nomLastAt.IsZero() && now.Sub(t.nomLastAt) < minGap {
		wait = minGap - now.Sub(t.nomLastAt)
	}
	t.nomLastAt = now.Add(wait)
	t.nomMu.Unlock()
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *WeatherTool) geocodeNominatim(ctx context.Context, query string) (geoPlace, bool) {
	if err := t.waitNominatimSlot(ctx); err != nil {
		return geoPlace{}, false
	}
	gctx, cancel := context.WithTimeout(ctx, 4500*time.Millisecond)
	defer cancel()
	root, err := t.fetchGJSON(gctx, t.nominatimBaseURL+"?format=json&limit=3&accept-language=zh-CN,en&q="+url.QueryEscape(query),
		"fatfish-weather/1.0 (https://github.com/iMMIQ/fatfish)")
	item := root.Get("0")
	lat, err1 := strconv.ParseFloat(item.Get("lat").String(), 64)
	lon, err2 := strconv.ParseFloat(item.Get("lon").String(), 64)
	if err != nil || !item.Exists() || err1 != nil || err2 != nil {
		return geoPlace{}, false
	}
	region := ""
	if disp := strings.TrimSpace(item.Get("display_name").String()); strings.Contains(disp, ",") {
		region = strings.TrimSpace(disp[strings.LastIndexByte(disp, ',')+1:])
	}
	return geoPlace{Name: strings.TrimSpace(query), Region: region, Lat: lat, Lon: lon}, true
}

func (t *WeatherTool) Execute(ctx context.Context, _ ToolContext, args WeatherArgs) (ToolResult, error) {
	city := strings.TrimSpace(args.City)
	if city == "" {
		return ToolResult{}, errors.New("weather: city is required")
	}
	place, err := t.resolvePlace(ctx, city)
	if err != nil {
		return ToolResult{}, err
	}
	if args.Month >= 1 && args.Month <= 12 {
		summary, err := t.fetchMonthlyClimate(ctx, place, args.Month)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{TextForLLM: netutil.WrapExternalData("weather_climate:"+place.Name, summary)}, nil
	}
	days := min(cmp.Or(args.Days, 5), 10)
	if days < 1 {
		days = 5
	}
	u := fmt.Sprintf("%s?latitude=%.4f&longitude=%.4f&current=temperature_2m,apparent_temperature,relative_humidity_2m,weather_code,wind_speed_10m&daily=weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max,sunrise,sunset,uv_index_max&timezone=auto&forecast_days=%d",
		t.forecastBaseURL, place.Lat, place.Lon, days)
	root, err := t.fetchGJSON(ctx, u, "fatfish-weather/1.0")
	if err != nil {
		return ToolResult{}, fmt.Errorf("weather: fetch failed: %w", err)
	}
	cur, daily, tz := root.Get("current"), root.Get("daily"), cmp.Or(root.Get("timezone").String(), place.Timezone)
	var b strings.Builder
	locLabel := place.Name
	if place.Region != "" {
		locLabel += " (" + place.Region + ")"
	}
	fmt.Fprintf(&b, "目的地: %s | 坐标: %.2f, %.2f", locLabel, place.Lat, place.Lon)
	if tz != "" {
		if loc, lerr := loadCachedLocation(tz); lerr == nil {
			fmt.Fprintf(&b, " | 当地时间: %s (%s)", time.Now().In(loc).Format("2006-01-02 15:04"), tz)
		} else {
			fmt.Fprintf(&b, " | 时区: %s", tz)
		}
	}
	fmt.Fprintf(&b, "\n当前实况: %s %.0f°C (体感%.0f°C) | 湿度 %.0f%% | 风速 %.0fkm/h\n",
		travel.WeatherCodeZH(int(cur.Get("weather_code").Int())),
		math.Round(cur.Get("temperature_2m").Float()), math.Round(cur.Get("apparent_temperature").Float()),
		math.Round(cur.Get("relative_humidity_2m").Float()), math.Round(cur.Get("wind_speed_10m").Float()))
	if times := daily.Get("time").Array(); len(times) > 0 {
		weekdays := [...]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}
		b.WriteString("\n未来每日预报:\n")
		for i, d := range times {
			at := func(key string) gjson.Result { return daily.Get(key + "." + strconv.Itoa(i)) }
			dayStr, wd := d.String(), ""
			if dt, perr := time.Parse("2006-01-02", dayStr); perr == nil {
				wd = "(" + weekdays[dt.Weekday()] + ")"
			}
			cond := "多云"
			if c := at("weather_code"); c.Exists() {
				cond = travel.WeatherCodeZH(int(c.Int()))
			}
			fmt.Fprintf(&b, "- %s%s: %s %.0f~%.0f°C", dayStr, wd, cond, math.Round(at("temperature_2m_min").Float()), math.Round(at("temperature_2m_max").Float()))
			if p := at("precipitation_probability_max"); p.Exists() {
				fmt.Fprintf(&b, " | 降水概率 %.0f%%", math.Round(p.Float()))
			}
			if sr, ss := shortClockTime(at("sunrise").String()), shortClockTime(at("sunset").String()); sr != "" && ss != "" {
				fmt.Fprintf(&b, " | 日出 %s / 日落 %s", sr, ss)
			}
			if uv := at("uv_index_max").Float(); uv > 0 {
				fmt.Fprintf(&b, " | UV %.0f", math.Round(uv))
			}
			b.WriteByte('\n')
		}
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData("weather:"+place.Name, strings.TrimSpace(b.String()))}, nil
}

func shortClockTime(iso string) string {
	if _, after, ok := strings.Cut(iso, "T"); ok && len(after) >= 5 {
		return after[:5]
	}
	return ""
}

func (t *WeatherTool) fetchMonthlyClimate(ctx context.Context, place GeoPlace, month int) (string, error) {
	cacheKey := fmt.Sprintf("%.2f,%.2f:%02d", place.Lat, place.Lon, month)
	if t.climateCache != nil {
		t.climateMu.Lock()
		ent, ok := t.climateCache.Get(cacheKey)
		t.climateMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ent.summary, nil
		}
	}
	now := time.Now().UTC()
	var years []int
	for y := now.Year(); len(years) < 3 && y >= 2018; y-- {
		// Only pick completed calendar months in the archive.
		endOfMonth := time.Date(y, time.Month(month)+1, 0, 0, 0, 0, 0, time.UTC)
		if now.Sub(endOfMonth) > 10*24*time.Hour {
			years = append(years, y)
		}
	}
	if len(years) == 0 {
		years = []int{now.Year() - 1, now.Year() - 2, now.Year() - 3}
	}
	var (
		tMaxList, tMinList, windList, dayLenH []float64
		totalDays, rainDays, heavyRainDays    int
		totalPrecipMm                         float64
	)
	for _, y := range years {
		startDate := fmt.Sprintf("%04d-%02d-01", y, month)
		lastDay := time.Date(y, time.Month(month)+1, 0, 0, 0, 0, 0, time.UTC).Day()
		endDate := fmt.Sprintf("%04d-%02d-%02d", y, month, lastDay)
		u := fmt.Sprintf("%s?latitude=%.4f&longitude=%.4f&start_date=%s&end_date=%s&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max,daylight_duration&timezone=auto",
			t.archiveBaseURL, place.Lat, place.Lon, startDate, endDate)
		root, err := t.fetchGJSON(ctx, u, "fatfish-weather/1.0")
		if err != nil {
			continue
		}
		daily := root.Get("daily")
		times := daily.Get("time").Array()
		for i := range times {
			at := func(key string) gjson.Result { return daily.Get(key + "." + strconv.Itoa(i)) }
			if mx, mn := at("temperature_2m_max"), at("temperature_2m_min"); mx.Exists() && mn.Exists() {
				tMaxList = append(tMaxList, mx.Float())
				tMinList = append(tMinList, mn.Float())
			}
			p := at("precipitation_sum").Float()
			totalPrecipMm += p
			if p >= 1.0 {
				rainDays++
			}
			if p >= 10.0 {
				heavyRainDays++
			}
			if w := at("wind_speed_10m_max"); w.Exists() {
				windList = append(windList, w.Float())
			}
			if dl := at("daylight_duration"); dl.Exists() && dl.Float() > 0 {
				dayLenH = append(dayLenH, dl.Float()/3600.0)
			}
			totalDays++
		}
	}
	if totalDays == 0 || len(tMaxList) == 0 {
		return "", fmt.Errorf("weather: historical climate unavailable for %s month %d", place.Name, month)
	}
	avg := func(xs []float64) float64 {
		if len(xs) == 0 {
			return 0
		}
		sum := 0.0
		for _, v := range xs {
			sum += v
		}
		return sum / float64(len(xs))
	}
	slices.Sort(tMinList)
	slices.Sort(tMaxList)
	p10Min := tMinList[max(0, int(float64(len(tMinList)-1)*0.10))]
	p90Max := tMaxList[min(len(tMaxList)-1, int(float64(len(tMaxList)-1)*0.90))]
	avgMax, avgMin := avg(tMaxList), avg(tMinList)
	nYears := max(float64(len(years)), 1)
	rainPerMo := float64(rainDays) / nYears
	heavyPerMo := float64(heavyRainDays) / nYears
	precipPerMo := totalPrecipMm / nYears
	avgDay := avg(dayLenH)
	avgWind := avg(windList)

	locLabel := place.Name
	if place.Region != "" {
		locLabel += " (" + place.Region + ")"
	}
	tip := climatePackingTip(avgMin, avgMax, rainPerMo, avgWind)
	summary := fmt.Sprintf("目的地: %s | 坐标: %.2f, %.2f\n%d月历史同期气候（近%d年实测均值）:\n- 日均气温: %.1f°C ~ %.1f°C (常见波动 P10~P90: %.0f°C ~ %.0f°C)\n- 降雨频率: 月均约 %.1f 个雨天(>=1mm), 其中中大雨约 %.1f 天(>=10mm), 月均累计 %.0fmm\n- 平均日照时长: %.1f 小时/天 | 平均日最大风速: %.0f km/h\n- 穿衣/行程提示: %s\n(注：历史气候仅作选季参考，临行前 10 天请再查实时预报)",
		locLabel, place.Lat, place.Lon, month, len(years), avgMin, avgMax, math.Round(p10Min), math.Round(p90Max),
		rainPerMo, heavyPerMo, precipPerMo, avgDay, math.Round(avgWind), tip)
	if t.climateCache != nil {
		t.climateMu.Lock()
		t.climateCache.Add(cacheKey, cachedClimate{summary: summary, expiresAt: time.Now().Add(7 * 24 * time.Hour)})
		t.climateMu.Unlock()
	}
	return summary, nil
}

func climatePackingTip(avgMin, avgMax, rainDays, avgWind float64) string {
	var parts []string
	switch {
	case avgMax <= 5:
		parts = append(parts, "严寒，羽绒服+防风外层+保暖内搭/手套")
	case avgMax <= 14:
		parts = append(parts, "偏凉，薄羽绒/大衣+叠穿")
	case avgMax <= 22:
		parts = append(parts, "舒适，早晚加薄外套/卫衣")
	case avgMax <= 29:
		parts = append(parts, "温暖，夏装为主+防晒")
	default:
		parts = append(parts, "炎热，注意防暑降温、午间安排室内")
	}
	if avgMax-avgMin >= 10 {
		parts = append(parts, "昼夜温差大")
	}
	if rainDays >= 14 {
		parts = append(parts, "雨季/多雨，务必备雨具和室内备选")
	} else if rainDays >= 8 {
		parts = append(parts, "间歇有雨，建议随身带伞")
	}
	if avgWind >= 28 {
		parts = append(parts, "风大注意防风")
	}
	return strings.Join(parts, "；")
}
