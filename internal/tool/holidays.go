package tool

import (
	"cmp"
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/netutil"
)

// HolidayInfo holds a public holiday returned by the zero-key Nager.Date API.
type HolidayInfo struct {
	Date      string // YYYY-MM-DD
	LocalName string
	Name      string
}

type cachedHolidays struct {
	byDate    map[string]HolidayInfo
	expiresAt time.Time
}

// HolidayClient caches annual national public holidays from Nager.Date (no API key required).
type HolidayClient struct {
	client  *netutil.ClientBox
	mu      sync.RWMutex
	baseURL string
	cache   *simplelru.LRU[string, cachedHolidays]
}

func NewHolidayClient(allowHosts []string, baseURL string) *HolidayClient {
	c, _ := simplelru.NewLRU[string, cachedHolidays](64, nil)
	return &HolidayClient{
		client:  netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 5 * time.Second, AllowHosts: allowHosts}),
		baseURL: cmp.Or(strings.TrimRight(strings.TrimSpace(baseURL), "/"), "https://date.nager.at/api/v3"),
		cache:   c,
	}
}

func (h *HolidayClient) UpdateConfig(allowHosts []string, overseasProxyURL, baseURL string) {
	if h == nil {
		return
	}
	h.client.UpdateConfig(allowHosts, overseasProxyURL)
	h.mu.Lock()
	h.baseURL = cmp.Or(strings.TrimRight(strings.TrimSpace(baseURL), "/"), "https://date.nager.at/api/v3")
	h.mu.Unlock()
}

// LookupDate checks whether date (YYYY-MM-DD) is a public holiday in countryCode (ISO 3166-1 alpha-2).
func (h *HolidayClient) LookupDate(ctx context.Context, countryCode, dateStr string) (HolidayInfo, bool) {
	if h == nil || countryCode == "" || len(dateStr) < 10 {
		return HolidayInfo{}, false
	}
	cc := strings.ToUpper(strings.TrimSpace(countryCode))
	year := dateStr[:4]
	key := cc + ":" + year
	h.mu.RLock()
	ent, ok := h.cache.Get(key)
	baseURL := h.baseURL
	h.mu.RUnlock()
	if ok && time.Now().Before(ent.expiresAt) {
		info, hit := ent.byDate[dateStr[:10]]
		return info, hit
	}
	if baseURL == "disabled" {
		return HolidayInfo{}, false
	}
	fCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/PublicHolidays/%s/%s", baseURL, year, cc)
	raw, _, code, err := netutil.FetchLimited(fCtx, h.client.Get(), u, 128<<10, map[string]string{"User-Agent": "fatfish-travel/1.0"})
	byDate := map[string]HolidayInfo{}
	ttl := 30 * 24 * time.Hour
	if err != nil || code >= 400 || !gjson.ValidBytes(raw) {
		ttl = 30 * time.Minute // short negative cache on network/unsupported country
	} else {
		for _, item := range gjson.ParseBytes(raw).Array() {
			d := item.Get("date").String()
			if len(d) >= 10 {
				byDate[d[:10]] = HolidayInfo{
					Date:      d[:10],
					LocalName: item.Get("localName").String(),
					Name:      item.Get("name").String(),
				}
			}
		}
	}
	h.mu.Lock()
	h.cache.Add(key, cachedHolidays{byDate: byDate, expiresAt: time.Now().Add(ttl)})
	h.mu.Unlock()
	info, hit := byDate[dateStr[:10]]
	return info, hit
}

var destCountryCodes = []struct {
	keys []string
	code string
}{
	{[]string{"日本", "东京", "大阪", "京都", "奈良", "神户", "北海道", "札幌", "冲绳", "那霸", "福冈", "名古屋", "箱根", "镰仓", "japan", "tokyo", "kyoto", "osaka"}, "JP"},
	{[]string{"韩国", "首尔", "釜山", "济州", "korea", "seoul", "busan", "jeju"}, "KR"},
	{[]string{"中国", "北京", "上海", "杭州", "成都", "重庆", "西安", "广州", "深圳", "厦门", "青岛", "哈尔滨", "大理", "丽江", "潮汕", "汕头", "泉州", "景德镇", "阿勒泰", "喀什", "三亚", "china"}, "CN"},
	{[]string{"香港", "hong kong"}, "HK"},
	{[]string{"台湾", "台北", "高雄", "台南", "taiwan", "taipei"}, "TW"},
	{[]string{"新加坡", "singapore"}, "SG"},
	{[]string{"泰国", "曼谷", "清迈", "普吉", "苏梅", "甲米", "thailand", "bangkok"}, "TH"},
	{[]string{"马来西亚", "吉隆坡", "槟城", "沙巴", "malaysia"}, "MY"},
	{[]string{"越南", "河内", "胡志明", "岘港", "芽庄", "vietnam"}, "VN"},
	{[]string{"印尼", "印度尼西亚", "巴厘岛", "日惹", "indonesia", "bali"}, "ID"},
	{[]string{"法国", "巴黎", "普罗旺斯", "尼斯", "里昂", "france", "paris"}, "FR"},
	{[]string{"英国", "伦敦", "爱丁堡", "牛津", "剑桥", "uk", "london"}, "GB"},
	{[]string{"德国", "柏林", "慕尼黑", "法兰克福", "汉堡", "germany", "munich", "berlin"}, "DE"},
	{[]string{"奥地利", "维也纳", "萨尔茨堡", "austria", "vienna"}, "AT"},
	{[]string{"瑞士", "苏黎世", "日内瓦", "因特拉肯", "少女峰", "采尔马特", "卢塞恩", "switzerland", "zurich"}, "CH"},
	{[]string{"意大利", "罗马", "佛罗伦萨", "威尼斯", "米兰", "那不勒斯", "西西里", "italy", "rome"}, "IT"},
	{[]string{"西班牙", "巴塞罗那", "马德里", "塞维利亚", "spain", "barcelona", "madrid"}, "ES"},
	{[]string{"葡萄牙", "里斯本", "波尔图", "portugal", "lisbon", "porto"}, "PT"},
	{[]string{"荷兰", "阿姆斯特丹", "netherlands", "amsterdam"}, "NL"},
	{[]string{"挪威", "奥斯陆", "特罗姆瑟", "罗弗敦", "卑尔根", "norway", "oslo"}, "NO"},
	{[]string{"冰岛", "雷克雅未克", "iceland", "reykjavik"}, "IS"},
	{[]string{"芬兰", "赫尔辛基", "罗瓦涅米", "finland"}, "FI"},
	{[]string{"瑞典", "斯德哥尔摩", "sweden"}, "SE"},
	{[]string{"丹麦", "哥本哈根", "denmark"}, "DK"},
	{[]string{"希腊", "雅典", "圣托里尼", "greece", "athens"}, "GR"},
	{[]string{"土耳其", "伊斯坦布尔", "卡帕多奇亚", "turkey", "istanbul"}, "TR"},
	{[]string{"澳大利亚", "澳洲", "悉尼", "墨尔本", "塔斯马尼亚", "australia", "sydney", "melbourne"}, "AU"},
	{[]string{"新西兰", "奥克兰", "皇后镇", "基督城", "new zealand", "queenstown"}, "NZ"},
	{[]string{"美国", "纽约", "洛杉矶", "旧金山", "拉斯维加斯", "夏威夷", "usa", "new york"}, "US"},
	{[]string{"加拿大", "温哥华", "多伦多", "班夫", "蒙特利尔", "canada"}, "CA"},
}

// InferCountryCode guesses the ISO 3166-1 alpha-2 country code from a free-text destination label.
func InferCountryCode(dest string) string {
	low := strings.ToLower(strings.TrimSpace(dest))
	if low == "" {
		return ""
	}
	for _, entry := range destCountryCodes {
		for _, k := range entry.keys {
			if strings.Contains(low, k) {
				return entry.code
			}
		}
	}
	return ""
}
