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

	"github.com/iMMIQ/fatfish/internal/netutil"
)

// WeatherInfo holds real-time weather fetched from Open-Meteo (zero API key required).
type WeatherInfo struct {
	Summary, ExtremeReason    string
	TempC, ApparentC, WindKmh float64
	Code                      int
	Extreme                   bool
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

// FetchWeather queries Open-Meteo for current city conditions using the SSRF-safe HTTP client.
func FetchWeather(ctx context.Context, cli *http.Client, baseURL string, lat, lon float64) (*WeatherInfo, error) {
	if cli == nil {
		return nil, fmt.Errorf("travel: weather http client nil")
	}
	baseURL = cmp.Or(baseURL, "https://api.open-meteo.com/v1/forecast")
	u := fmt.Sprintf("%s?latitude=%.4f&longitude=%.4f&current=temperature_2m,apparent_temperature,weather_code,wind_speed_10m&timezone=auto", baseURL, lat, lon)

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
			return buildWeatherInfo(int(c.Get("weather_code").Int()), c.Get("temperature_2m").Float(), c.Get("apparent_temperature").Float(), c.Get("wind_speed_10m").Float()), nil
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
	return buildWeatherInfo(wmoCode, tempC, appC, cc.Get("windspeedKmph").Float()), nil
}

func buildWeatherInfo(code int, tempC, appC, windKmh float64) *WeatherInfo {
	summary := fmt.Sprintf("%s %.0f°C(体感%.0f°C)", WeatherCodeZH(code), math.Round(tempC), math.Round(appC))
	switch {
	case windKmh >= 55:
		summary += " 大风"
	case windKmh >= 32:
		summary += " 风较大"
	case windKmh >= 16:
		summary += " 微风"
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
		Summary: summary, TempC: tempC, ApparentC: appC, WindKmh: windKmh, Code: code, Extreme: reason != "", ExtremeReason: reason,
	}
}
