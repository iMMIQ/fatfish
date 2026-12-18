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

// WeatherArgs defines the flat, $ref-free schema for global destination weather & forecast lookup.
type WeatherArgs struct {
	City string `json:"city" jsonschema:"required" jsonschema_description:"City or scenic spot (ZH or EN)"`
	Days int    `json:"days,omitempty" jsonschema_description:"Forecast days including today (default 5, max 10)"`
}

// WeatherTool queries real-time weather and 1-10 day forecasts via Open-Meteo (SSRF-safe, read-only).
type WeatherTool struct {
	client                                        *netutil.ClientBox
	geoBaseURL, nominatimBaseURL, forecastBaseURL string
	geoMu                                         sync.Mutex
	geoCache                                      *simplelru.LRU[string, cachedGeoPlace]
}

func NewWeatherTool(allowHosts []string) *WeatherTool {
	gc, _ := simplelru.NewLRU[string, cachedGeoPlace](256, nil)
	return &WeatherTool{
		client:           netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 12 * time.Second, AllowHosts: allowHosts}),
		geoBaseURL:       "https://geocoding-api.open-meteo.com/v1/search",
		nominatimBaseURL: "https://nominatim.openstreetmap.org/search",
		forecastBaseURL:  "https://api.open-meteo.com/v1/forecast",
		geoCache:         gc,
	}
}

func (t *WeatherTool) UpdateAllowHosts(allowHosts []string) { t.client.UpdateAllowHosts(allowHosts) }
func (t *WeatherTool) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	t.client.UpdateConfig(allowHosts, overseasProxyURL)
}
func (t *WeatherTool) Name() string   { return "weather" }
func (t *WeatherTool) ReadOnly() bool { return true }
func (t *WeatherTool) Description() string {
	return "Realtime weather, local time, and 1-10 day forecast (temp, rain, UV, sunrise/sunset) for any city."
}

type geoPlace struct {
	Name, Region, Timezone string
	Lat, Lon               float64
}

// extraGeoSpec supplements travel.AllCities() with popular CN/Asia travel destinations.
// Each ';' record is "aliases[=display]|region|lat,lon[|tz]" (defaults: "中国·" prefix + "Asia/Shanghai").
const extraGeoSpec = `广州,guangzhou,canton|广东|23.1291,113.2644; 深圳,shenzhen|广东|22.5431,114.0579; 佛山,foshan|广东|23.0215,113.1214; 珠海,zhuhai|广东|22.2710,113.5767; 东莞,dongguan|广东|23.0207,113.7518;
惠州,huizhou,南昆山|广东|23.1118,114.4162; 从化,conghua|广东|23.5489,113.5866; 清远,qingyuan|广东|23.6820,113.0560; 韶关,shaoguan|广东|24.8104,113.5972; 新丰,xinfeng|广东|24.0593,114.2054;
潮汕,汕头,shantou,chaoshan=汕头(潮汕)|广东|23.3541,116.6819; 潮州,chaozhou|广东|23.6569,116.6226; 南京,nanjing|江苏|32.0603,118.7969; 苏州,suzhou|江苏|31.2989,120.5853; 无锡,wuxi|江苏|31.4912,120.3119;
扬州,yangzhou|江苏|32.3942,119.4129; 南通,nantong|江苏|31.9802,120.8943; 宁波,ningbo|浙江|29.8683,121.5440; 舟山,zhoushan|浙江|29.9855,122.2072; 湖州,安吉,huzhou,anji=湖州/安吉|浙江|30.8943,120.0868;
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
	if t.geoCache != nil && cacheKey != "" {
		t.geoMu.Lock()
		ent, ok := t.geoCache.Get(cacheKey)
		t.geoMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			if ent.notFound {
				return geoPlace{}, fmt.Errorf("weather: could not locate %q (try standard city name or English/Pinyin)", query)
			}
			return ent.place, nil
		}
	}
	putCache := func(p geoPlace) (geoPlace, error) {
		if t.geoCache != nil && cacheKey != "" {
			t.geoMu.Lock()
			t.geoCache.Add(cacheKey, cachedGeoPlace{place: p, expiresAt: time.Now().Add(24 * time.Hour)})
			t.geoMu.Unlock()
		}
		return p, nil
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
	if t.geoCache != nil && cacheKey != "" && ctx.Err() == nil {
		t.geoMu.Lock()
		t.geoCache.Add(cacheKey, cachedGeoPlace{notFound: true, expiresAt: time.Now().Add(10 * time.Minute)})
		t.geoMu.Unlock()
	}
	return geoPlace{}, fmt.Errorf("weather: could not locate %q (try standard city name or English/Pinyin)", query)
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

func (t *WeatherTool) geocodeNominatim(ctx context.Context, query string) (geoPlace, bool) {
	gctx, cancel := context.WithTimeout(ctx, 4*time.Second)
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
	days := min(cmp.Or(args.Days, 5), 10)
	if days < 1 {
		days = 5
	}
	place, err := t.resolvePlace(ctx, city)
	if err != nil {
		return ToolResult{}, err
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
