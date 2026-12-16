package travel

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
)

// WeatherInfo holds real-time weather & daylight fetched from Open-Meteo (zero API key required).
type WeatherInfo struct {
	Summary, ExtremeReason                string
	Sunrise, Sunset                       string // local "HH:MM"
	TempC, ApparentC, WindKmh             float64
	TempMaxC, TempMinC, PrecipitationMM   float64
	Humidity                              int
	Code                                  int
	Extreme                               bool
}

var (
	travelWeatherHeaders = map[string]string{"User-Agent": "fatfish-travel/1.0"}
	wmoWeatherTable      = map[int]string{
		0: "晴", 1: "大部晴朗", 2: "多云", 3: "阴", 45: "起雾", 48: "起雾",
		51: "毛毛雨", 53: "毛毛雨", 55: "毛毛雨", 56: "冻毛毛雨", 57: "冻毛毛雨",
		61: "小雨", 63: "中雨", 65: "大雨", 66: "冻雨", 67: "冻雨",
		71: "小雪", 73: "中雪", 75: "大雪", 77: "雪粒",
		80: "阵雨", 81: "阵雨", 82: "暴雨", 85: "阵雪", 86: "阵雪",
		95: "雷暴", 96: "冰雹雷暴", 99: "冰雹雷暴",
	}
	wwoToWMO = map[int]int{
		113: 0, 116: 2, 119: 3, 122: 3, 143: 45, 248: 45, 260: 45,
		176: 61, 263: 61, 266: 61, 293: 61, 296: 61, 353: 61,
		299: 63, 302: 63, 356: 63, 305: 65, 308: 65, 359: 65,
		179: 71, 323: 71, 326: 71, 368: 71, 329: 73, 332: 73,
		335: 75, 338: 75, 371: 75, 200: 95, 386: 95, 389: 95, 392: 95, 395: 95,
	}
)

// WeatherCodeZH maps an Open-Meteo WMO weather code to a Chinese label.
func WeatherCodeZH(code int) string { return cmp.Or(wmoWeatherTable[code], "多云") }

// IsRainyWeatherCode reports whether a WMO weather code represents rain/drizzle/thunderstorm.
func IsRainyWeatherCode(code int) bool {
	return (code >= 51 && code <= 67) || (code >= 80 && code <= 82) || code >= 95
}

// IsSnowyWeatherCode reports whether a WMO weather code represents snowfall.
func IsSnowyWeatherCode(code int) bool {
	return (code >= 71 && code <= 77) || code == 85 || code == 86
}

// FetchWeather queries Open-Meteo for current conditions + daily daylight/temp range using the SSRF-safe HTTP client.
func FetchWeather(ctx context.Context, cli *http.Client, baseURL string, lat, lon float64) (*WeatherInfo, error) {
	if cli == nil {
		return nil, fmt.Errorf("travel: weather http client nil")
	}
	baseURL = cmp.Or(baseURL, "https://api.open-meteo.com/v1/forecast")
	u := fmt.Sprintf("%s?latitude=%.4f&longitude=%.4f&current=temperature_2m,apparent_temperature,relative_humidity_2m,precipitation,weather_code,wind_speed_10m&daily=sunrise,sunset,temperature_2m_max,temperature_2m_min&forecast_days=1&timezone=auto", baseURL, lat, lon)

	var lastErr error
	for attempt := range 2 {
		if lastErr = ctx.Err(); lastErr != nil {
			break
		}
		attCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		raw, _, code, err := netutil.FetchLimited(attCtx, cli, u, 64<<10, travelWeatherHeaders)
		cancel()
		if err == nil && code == http.StatusOK {
			if !gjson.ValidBytes(raw) {
				return nil, fmt.Errorf("travel: weather invalid json")
			}
			c := gjson.GetBytes(raw, "current")
			info := buildWeatherInfo(
				int(c.Get("weather_code").Int()),
				c.Get("temperature_2m").Float(),
				c.Get("apparent_temperature").Float(),
				c.Get("wind_speed_10m").Float(),
				int(c.Get("relative_humidity_2m").Int()),
				c.Get("precipitation").Float(),
			)
			d := gjson.GetBytes(raw, "daily")
			info.Sunrise = parseISOClockHHMM(d.Get("sunrise.0").String())
			info.Sunset = parseISOClockHHMM(d.Get("sunset.0").String())
			if mx := d.Get("temperature_2m_max.0"); mx.Exists() {
				info.TempMaxC = mx.Float()
			}
			if mn := d.Get("temperature_2m_min.0"); mn.Exists() {
				info.TempMinC = mn.Float()
			}
			return info, nil
		}
		if err != nil {
			lastErr = err
		} else if lastErr = fmt.Errorf("travel: weather http %d", code); code >= 400 && code < 500 {
			break
		}
		if attempt == 0 {
			select {
			case <-time.After(300 * time.Millisecond):
			case <-ctx.Done():
			}
		}
	}
	// Fallback to wttr.in JSON API when Open-Meteo times out or is unreachable (only on default endpoint).
	if strings.Contains(baseURL, "open-meteo.com") && ctx.Err() == nil {
		if info, err := fetchWeatherWttr(ctx, cli, lat, lon); err == nil && info != nil {
			return info, nil
		}
	}
	return nil, lastErr
}

func fetchWeatherWttr(ctx context.Context, cli *http.Client, lat, lon float64) (*WeatherInfo, error) {
	wCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	raw, _, code, err := netutil.FetchLimited(wCtx, cli, fmt.Sprintf("https://wttr.in/%.4f,%.4f?format=j1", lat, lon), 256<<10, travelWeatherHeaders)
	if err != nil || code != http.StatusOK {
		return nil, cmp.Or(err, fmt.Errorf("travel: wttr http %d", code))
	}
	cc := gjson.GetBytes(raw, "current_condition.0")
	tempC, err := strconv.ParseFloat(strings.TrimSpace(cc.Get("temp_C").String()), 64)
	if !cc.Exists() || err != nil {
		return nil, cmp.Or(err, fmt.Errorf("travel: wttr invalid payload"))
	}
	appC, err := strconv.ParseFloat(strings.TrimSpace(cc.Get("FeelsLikeC").String()), 64)
	if err != nil {
		appC = tempC
	}
	wmoCode := 2
	if c, ok := wwoToWMO[int(cc.Get("weatherCode").Int())]; ok {
		wmoCode = c
	}
	hum, _ := strconv.Atoi(strings.TrimSpace(cc.Get("humidity").String()))
	precip, _ := strconv.ParseFloat(strings.TrimSpace(cc.Get("precipMM").String()), 64)
	info := buildWeatherInfo(wmoCode, tempC, appC, cc.Get("windspeedKmph").Float(), hum, precip)
	w0 := gjson.GetBytes(raw, "weather.0")
	if mx, err := strconv.ParseFloat(strings.TrimSpace(w0.Get("maxtempC").String()), 64); err == nil {
		info.TempMaxC = mx
	}
	if mn, err := strconv.ParseFloat(strings.TrimSpace(w0.Get("mintempC").String()), 64); err == nil {
		info.TempMinC = mn
	}
	info.Sunrise = parse12HClockHHMM(w0.Get("astronomy.0.sunrise").String())
	info.Sunset = parse12HClockHHMM(w0.Get("astronomy.0.sunset").String())
	return info, nil
}

func buildWeatherInfo(code int, tempC, appC, windKmh float64, humidity int, precipMM float64) *WeatherInfo {
	summary := fmt.Sprintf("%s %.0f°C(体感%.0f°C)", WeatherCodeZH(code), math.Round(tempC), math.Round(appC))
	switch {
	case windKmh >= 55:
		summary += " 大风"
	case windKmh >= 32:
		summary += " 风较大"
	case windKmh >= 16:
		summary += " 微风"
	}
	if humidity >= 85 && tempC >= 24 {
		summary += fmt.Sprintf(" 闷热(湿%d%%)", humidity)
	} else if humidity > 0 && humidity <= 25 {
		summary += fmt.Sprintf(" 干燥(湿%d%%)", humidity)
	}
	var reason string
	switch {
	case code >= 95:
		reason = "雷暴天气"
	case code == 65 || code == 82:
		reason = "暴雨天气"
	case code == 75 || code == 86:
		reason = "暴雪天气"
	case tempC >= 38:
		reason = fmt.Sprintf("%.0f°C高温热浪", math.Round(tempC))
	case tempC <= -15:
		reason = fmt.Sprintf("%.0f°C极寒低温", math.Round(tempC))
	case windKmh >= 55:
		reason = fmt.Sprintf("%.0fkm/h妖风", math.Round(windKmh))
	}
	return &WeatherInfo{
		Summary: summary, TempC: tempC, ApparentC: appC, WindKmh: windKmh,
		Humidity: humidity, PrecipitationMM: precipMM, Code: code,
		Extreme: reason != "", ExtremeReason: reason,
	}
}

func parseISOClockHHMM(raw string) string {
	raw = strings.TrimSpace(raw)
	if _, after, ok := strings.Cut(raw, "T"); ok && len(after) >= 5 {
		return after[:5]
	}
	return ""
}

func parse12HClockHHMM(raw string) string {
	t, err := time.Parse("03:04 PM", strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	return t.Format("15:04")
}

func parseClockMinutes(hhmm string) (int, bool) {
	hhmm = strings.TrimSpace(hhmm)
	hS, mS, ok := strings.Cut(hhmm, ":")
	if !ok {
		return 0, false
	}
	h, err1 := strconv.Atoi(hS)
	m, err2 := strconv.Atoi(mS)
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}

// DaylightCue formats natural daylight perception from local time and real sunrise/sunset.
func DaylightCue(localNow time.Time, sunrise, sunset string) string {
	srMin, ok1 := parseClockMinutes(sunrise)
	ssMin, ok2 := parseClockMinutes(sunset)
	if !ok1 || !ok2 {
		return ""
	}
	nowMin := localNow.Hour()*60 + localNow.Minute()
	dayHours := float64(ssMin-srMin) / 60.0
	base := fmt.Sprintf("日出%s/日落%s", sunrise, sunset)
	switch {
	case nowMin >= ssMin-40 && nowMin <= ssMin+15:
		return "正值日落前后（" + base + "）"
	case nowMin > ssMin+15 && nowMin <= ssMin+90 && localNow.Hour() <= 17:
		return fmt.Sprintf("才%d点多天就全黑了（%s）", localNow.Hour(), base)
	case nowMin < ssMin-10 && localNow.Hour() >= 20:
		return fmt.Sprintf("晚上%d点天还亮着（%s）", localNow.Hour(), base)
	case dayHours > 0 && dayHours < 8.5:
		return fmt.Sprintf("冬日白昼很短仅约%.1f小时（%s）", dayHours, base)
	case dayHours > 16.0:
		return fmt.Sprintf("高纬白昼极长约%.1f小时（%s）", dayHours, base)
	default:
		return base
	}
}

// WeatherDeltaHint describes meaningful recent weather transitions (dry->rain, rain->clear, sharp temp drop, rain streak).
func WeatherDeltaHint(st *model.TravelState) (hint string, significant bool) {
	if st == nil || st.WeatherCode < 0 {
		return "", false
	}
	var notes []string
	if st.PrevWeatherCode >= 0 {
		prevWet := IsRainyWeatherCode(st.PrevWeatherCode) || IsSnowyWeatherCode(st.PrevWeatherCode)
		curWet := IsRainyWeatherCode(st.WeatherCode) || IsSnowyWeatherCode(st.WeatherCode)
		switch {
		case !prevWet && IsSnowyWeatherCode(st.WeatherCode):
			notes, significant = append(notes, "刚飘起雪来"), true
		case !prevWet && IsRainyWeatherCode(st.WeatherCode):
			notes, significant = append(notes, "刚才还干爽突然转雨"), true
		case prevWet && !curWet && st.WeatherCode <= 2:
			notes, significant = append(notes, "刚雨停放晴"), true
		}
		if dT := st.WeatherTempC - st.PrevWeatherTempC; dT <= -4.5 {
			notes = append(notes, fmt.Sprintf("较此前骤降%.0f°C", math.Round(-dT)))
			if dT <= -6.0 {
				significant = true
			}
		} else if dT >= 5.0 {
			notes = append(notes, fmt.Sprintf("气温回升了%.0f°C", math.Round(dT)))
		}
	}
	if st.RainStreak >= 3 && IsRainyWeatherCode(st.WeatherCode) {
		notes = append(notes, "已连续多时段阴雨绵绵")
	}
	if st.WeatherTempMaxC != 0 || st.WeatherTempMinC != 0 {
		if spread := st.WeatherTempMaxC - st.WeatherTempMinC; spread >= 12 {
			notes = append(notes, fmt.Sprintf("今天昼夜温差大(%.0f~%.0f°C)", math.Round(st.WeatherTempMinC), math.Round(st.WeatherTempMaxC)))
		}
	}
	return strings.Join(notes, "，"), significant
}

// FetchAuroraKp fetches the latest planetary geomagnetic Kp index from NOAA SWPC (free, no key).
func FetchAuroraKp(ctx context.Context, cli *http.Client, baseURL string) (float64, error) {
	if cli == nil || baseURL == "disabled" {
		return 0, fmt.Errorf("travel: aurora client disabled")
	}
	u := cmp.Or(strings.TrimSpace(baseURL), "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json")
	aCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, _, code, err := netutil.FetchLimited(aCtx, cli, u, 128<<10, travelWeatherHeaders)
	if err != nil || code != http.StatusOK || !gjson.ValidBytes(raw) {
		return 0, cmp.Or(err, fmt.Errorf("travel: aurora http %d", code))
	}
	arr := gjson.ParseBytes(raw).Array()
	for i := len(arr) - 1; i >= 1; i-- {
		row := arr[i].Array()
		if len(row) >= 2 {
			if kp, perr := strconv.ParseFloat(strings.TrimSpace(row[1].String()), 64); perr == nil && kp >= 0 {
				return kp, nil
			}
		}
	}
	return 0, fmt.Errorf("travel: aurora empty payload")
}

// AuroraCue returns a realistic aurora visibility cue for high-latitude cities on clear dark nights.
func AuroraCue(city model.TravelCity, localNow time.Time, weatherCode int, kp float64) string {
	if city.Lat < 60 || kp < 3.8 {
		return ""
	}
	m, h := localNow.Month(), localNow.Hour()
	// Aurora requires dark sky (roughly Sep..Mar at high latitudes, evening/night hours) and non-overcast sky.
	if m >= time.May && m <= time.August {
		return ""
	}
	if h >= 5 && h < 18 {
		return ""
	}
	if weatherCode > 2 && weatherCode >= 0 {
		if kp >= 5.0 {
			return fmt.Sprintf("今晚地磁爆发(Kp=%.1f)但云层太厚看不见极光，有点遗憾", kp)
		}
		return ""
	}
	if kp >= 5.0 {
		return fmt.Sprintf("今晚地磁强爆发(Kp=%.1f)且夜空通透，高纬极光肉眼可见", kp)
	}
	return fmt.Sprintf("今晚地磁活跃(Kp=%.1f)且天色晴朗，半夜有机会撞见极光", kp)
}
