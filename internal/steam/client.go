package steam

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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	defaultStoreBase   = "https://store.steampowered.com"
	defaultAugBase     = "https://api.augmentedsteam.com"
	defaultITADBase    = "https://api.isthereanydeal.com"
	defaultGGDealsBase = "https://api.gg.deals"
	steamUA            = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	steamShopIDITAD    = 61
	maxRespBytes       = 4 << 20
)

var (
	steamAppURLRe = regexp.MustCompile(`(?i)store\.steampowered\.com/app/(\d+)`)
	pureDigitsRe  = regexp.MustCompile(`^\d{2,10}$`)
	reviewPctRe   = regexp.MustCompile(`(\d{1,3})%`)
	reviewCntRe   = regexp.MustCompile(`([\d,]+)\s*(?:篇|user|reviews)`)
	priceDigitsRe = regexp.MustCompile(`[\d,]+(?:\.\d{1,2})?`)
)

// SearchCandidate represents a single result from Steam store search.
type SearchCandidate struct {
	AppID      int64
	Name       string
	InitialFen int64
	FinalFen   int64
	TinyImage  string
}

// AppDetails holds live Steam Store metadata and regional pricing.
type AppDetails struct {
	AppID       int64
	Name        string
	AppType     string
	IsFree      bool
	ShortDesc   string
	HeaderURL   string
	ReleaseDate string
	Currency    string
	InitialFen  int64
	FinalFen    int64
	DiscountPct int
	HasPrice    bool
}

// PriceSnapshot holds lightweight batch price data from filters=price_overview.
type PriceSnapshot struct {
	AppID       int64
	Currency    string
	InitialFen  int64
	FinalFen    int64
	DiscountPct int
	HasPrice    bool
}

// ReviewSummary holds Steam user review statistics.
type ReviewSummary struct {
	ScoreDesc string
	Pct       int
	Total     int
}

// SpecialsCandidate represents one discounted title returned by Steam top-selling specials.
type SpecialsCandidate struct {
	AppID       int64
	Name        string
	HeaderURL   string
	InitialFen  int64
	FinalFen    int64
	DiscountPct int
	ReviewPct   int
	ReviewTotal int
}

// HistLowResult holds historical-low pricing retrieved from an upstream price-history provider.
type HistLowResult struct {
	AppID    int64
	ITADID   string
	Currency string
	LowFen   int64
	LowCut   int
	LowAt    time.Time
	Source   string // "itad" | "ggdeals" | "augmented_steam"
}

func expectedCurrencyForCountry(cc string) string {
	switch strings.ToUpper(strings.TrimSpace(cc)) {
	case "CN":
		return "CNY"
	case "US":
		return "USD"
	case "HK":
		return "HKD"
	case "TW":
		return "TWD"
	case "JP":
		return "JPY"
	case "KR":
		return "KRW"
	case "SG":
		return "SGD"
	case "AU":
		return "AUD"
	case "CA":
		return "CAD"
	case "GB", "UK":
		return "GBP"
	case "EU", "DE", "FR", "IT", "ES", "NL", "BE", "AT", "PT", "IE", "FI", "GR":
		return "EUR"
	case "CH":
		return "CHF"
	case "RU":
		return "RUB"
	case "BR":
		return "BRL"
	case "IN":
		return "INR"
	case "MX":
		return "MXN"
	case "NZ":
		return "NZD"
	case "NO":
		return "NOK"
	case "PL":
		return "PLN"
	case "SE":
		return "SEK"
	case "TH":
		return "THB"
	case "MY":
		return "MYR"
	case "ID":
		return "IDR"
	case "PH":
		return "PHP"
	case "VN":
		return "VND"
	default:
		return ""
	}
}

func currencyMatches(got, want string) bool {
	got = strings.ToUpper(strings.TrimSpace(got))
	want = strings.ToUpper(strings.TrimSpace(want))
	if got == "" || want == "" {
		return true
	}
	return got == want
}

func ggDealsSupportsCountry(cc string) bool {
	switch strings.ToUpper(strings.TrimSpace(cc)) {
	case "US", "EU", "GB", "UK", "AU", "BE", "BR", "CA", "CH", "DE", "DK", "ES", "FI", "FR", "IE", "IT", "NL", "NO", "PL", "SE":
		return true
	default:
		return false
	}
}

// Client talks to Steam Store API and pluggable historical-low providers using SSRF-safe pooled HTTP.
type Client struct {
	httpBox *netutil.ClientBox
	augLim  *netutil.RateLimiter

	mu           sync.RWMutex
	storeBase    string
	augBase      string
	itadBase     string
	ggDealsBase  string
	augBackoffTo time.Time
}

// NewClient creates a new SSRF-safe Steam & price-history HTTP client.
func NewClient(allowHosts []string, overseasProxyURL string) *Client {
	return &Client{
		httpBox: netutil.NewClientBox(netutil.SafeClientOptions{
			Timeout:          15 * time.Second,
			AllowHosts:       allowHosts,
			OverseasProxyURL: overseasProxyURL,
			UserAgent:        steamUA,
			RateLimitPerSec:  3,
			RateBurst:        6,
		}),
		augLim:      netutil.NewRateLimiter(0.5, 2),
		storeBase:   defaultStoreBase,
		augBase:     defaultAugBase,
		itadBase:    defaultITADBase,
		ggDealsBase: defaultGGDealsBase,
	}
}

// UpdateHTTPConfig hot-reloads SSRF allowlist and overseas proxy routing.
func (c *Client) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	if c == nil || c.httpBox == nil {
		return
	}
	c.httpBox.UpdateConfig(allowHosts, overseasProxyURL)
}

func (c *Client) setBases(storeBase, augBase, itadBase, ggBase string) {
	c.mu.Lock()
	if storeBase != "" {
		c.storeBase = strings.TrimRight(storeBase, "/")
	}
	if augBase != "" {
		c.augBase = strings.TrimRight(augBase, "/")
	}
	if itadBase != "" {
		c.itadBase = strings.TrimRight(itadBase, "/")
	}
	if ggBase != "" {
		c.ggDealsBase = strings.TrimRight(ggBase, "/")
	}
	c.mu.Unlock()
}

func (c *Client) bases() (storeBase, augBase, itadBase, ggBase string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.storeBase, c.augBase, c.itadBase, c.ggDealsBase
}

// ParseAppID extracts a Steam AppID from a store URL or numeric string.
func ParseAppID(raw string) (int64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	if m := steamAppURLRe.FindStringSubmatch(s); len(m) == 2 {
		id, err := strconv.ParseInt(m[1], 10, 64)
		return id, err == nil && id > 0
	}
	if pureDigitsRe.MatchString(s) {
		id, err := strconv.ParseInt(s, 10, 64)
		return id, err == nil && id > 0
	}
	return 0, false
}

func (c *Client) get(ctx context.Context, rawURL string, hdrs map[string]string) ([]byte, int, error) {
	b, _, code, err := netutil.FetchLimited(ctx, c.httpBox.Get(), rawURL, maxRespBytes, hdrs)
	return b, code, err
}

func (c *Client) postJSON(ctx context.Context, rawURL string, payload any, hdrs map[string]string) ([]byte, int, error) {
	if err := netutil.ValidateURL(rawURL); err != nil {
		return nil, 0, err
	}
	rawBody, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(rawBody))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", steamUA)
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	resp, err := c.httpBox.Get().Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, rerr := netutil.ReadLimited(resp.Body, maxRespBytes, resp.ContentLength)
	return data, resp.StatusCode, rerr
}

// SearchApps queries Steam Store search for matching titles in the target region/language.
func (c *Client) SearchApps(ctx context.Context, query, country, lang string) ([]SearchCandidate, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, errors.New("steam: empty search query")
	}
	storeBase, _, _, _ := c.bases()
	cc := strings.ToLower(cmp.Or(strings.TrimSpace(country), "cn"))
	l := cmp.Or(strings.TrimSpace(lang), "schinese")
	u := fmt.Sprintf("%s/api/storesearch/?term=%s&l=%s&cc=%s", storeBase, url.QueryEscape(q), url.QueryEscape(l), url.QueryEscape(cc))
	b, code, err := c.get(ctx, u, map[string]string{"Accept": "application/json", "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"})
	if err != nil || code >= 400 {
		return nil, cmp.Or(err, fmt.Errorf("steam storesearch HTTP %d", code))
	}
	items := gjson.GetBytes(b, "items").Array()
	out := make([]SearchCandidate, 0, len(items))
	for _, it := range items {
		id := it.Get("id").Int()
		if id <= 0 {
			continue
		}
		out = append(out, SearchCandidate{
			AppID:      id,
			Name:       strings.TrimSpace(it.Get("name").String()),
			InitialFen: it.Get("price.initial").Int(),
			FinalFen:   it.Get("price.final").Int(),
			TinyImage:  strings.TrimSpace(it.Get("tiny_image").String()),
		})
	}
	return out, nil
}

// FetchAppDetails retrieves full metadata and live regional price for one Steam AppID.
func (c *Client) FetchAppDetails(ctx context.Context, appID int64, country, lang string) (*AppDetails, error) {
	if appID <= 0 {
		return nil, errors.New("steam: invalid app_id")
	}
	storeBase, _, _, _ := c.bases()
	cc := strings.ToLower(cmp.Or(strings.TrimSpace(country), "cn"))
	l := cmp.Or(strings.TrimSpace(lang), "schinese")
	u := fmt.Sprintf("%s/api/appdetails?appids=%d&cc=%s&l=%s", storeBase, appID, url.QueryEscape(cc), url.QueryEscape(l))
	b, code, err := c.get(ctx, u, map[string]string{"Accept": "application/json", "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"})
	if err != nil || code >= 400 {
		return nil, cmp.Or(err, fmt.Errorf("steam appdetails HTTP %d", code))
	}
	root := gjson.GetBytes(b, strconv.FormatInt(appID, 10))
	if !root.Exists() || !root.Get("success").Bool() {
		return nil, fmt.Errorf("steam: app %d not found or unavailable", appID)
	}
	d := root.Get("data")
	out := &AppDetails{
		AppID:       appID,
		Name:        strings.TrimSpace(d.Get("name").String()),
		AppType:     cmp.Or(strings.ToLower(strings.TrimSpace(d.Get("type").String())), "game"),
		IsFree:      d.Get("is_free").Bool(),
		ShortDesc:   util.ClipRunes(strings.TrimSpace(d.Get("short_description").String()), 240),
		HeaderURL:   strings.TrimSpace(d.Get("header_image").String()),
		ReleaseDate: strings.TrimSpace(d.Get("release_date.date").String()),
		Currency:    cmp.Or(expectedCurrencyForCountry(cc), "CNY"),
	}
	if po := d.Get("price_overview"); po.Exists() && po.IsObject() {
		out.HasPrice = true
		out.Currency = cmp.Or(strings.ToUpper(strings.TrimSpace(po.Get("currency").String())), out.Currency)
		out.InitialFen = po.Get("initial").Int()
		out.FinalFen = po.Get("final").Int()
		out.DiscountPct = int(po.Get("discount_percent").Int())
	}
	return out, nil
}

// FetchBatchPrices queries lightweight live pricing for up to many AppIDs using filters=price_overview in chunks of 25.
func (c *Client) FetchBatchPrices(ctx context.Context, appIDs []int64, country string) (map[int64]PriceSnapshot, error) {
	out := make(map[int64]PriceSnapshot, len(appIDs))
	if len(appIDs) == 0 {
		return out, nil
	}
	storeBase, _, _, _ := c.bases()
	cc := strings.ToLower(cmp.Or(strings.TrimSpace(country), "cn"))
	const chunkSize = 25
	var firstErr error
	for start := 0; start < len(appIDs); start += chunkSize {
		end := min(start+chunkSize, len(appIDs))
		chunk := appIDs[start:end]
		parts := make([]string, len(chunk))
		for i, id := range chunk {
			parts[i] = strconv.FormatInt(id, 10)
		}
		u := fmt.Sprintf("%s/api/appdetails?appids=%s&cc=%s&filters=price_overview", storeBase, strings.Join(parts, ","), url.QueryEscape(cc))
		b, code, err := c.get(ctx, u, map[string]string{"Accept": "application/json"})
		if err != nil || code >= 400 {
			if firstErr == nil {
				firstErr = cmp.Or(err, fmt.Errorf("steam batch price HTTP %d", code))
			}
			continue
		}
		parsed := gjson.ParseBytes(b)
		for _, id := range chunk {
			entry := parsed.Get(strconv.FormatInt(id, 10))
			if !entry.Exists() || !entry.Get("success").Bool() {
				continue
			}
			po := entry.Get("data.price_overview")
			snap := PriceSnapshot{AppID: id}
			if po.Exists() && po.IsObject() {
				snap.HasPrice = true
				snap.Currency = cmp.Or(strings.ToUpper(strings.TrimSpace(po.Get("currency").String())), expectedCurrencyForCountry(cc), "CNY")
				snap.InitialFen = po.Get("initial").Int()
				snap.FinalFen = po.Get("final").Int()
				snap.DiscountPct = int(po.Get("discount_percent").Int())
			}
			out[id] = snap
		}
	}
	if len(out) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// FetchAppReviews retrieves Steam overall user review counts and positive ratio (keyless).
func (c *Client) FetchAppReviews(ctx context.Context, appID int64) (*ReviewSummary, error) {
	if appID <= 0 {
		return nil, errors.New("steam: invalid app_id")
	}
	storeBase, _, _, _ := c.bases()
	u := fmt.Sprintf("%s/appreviews/%d?json=1&language=all&purchase_type=all&num_per_page=0", storeBase, appID)
	b, code, err := c.get(ctx, u, map[string]string{"Accept": "application/json"})
	if err != nil || code >= 400 {
		return nil, cmp.Or(err, fmt.Errorf("steam appreviews HTTP %d", code))
	}
	qs := gjson.GetBytes(b, "query_summary")
	if !qs.Exists() {
		return nil, errors.New("steam: missing query_summary")
	}
	total := int(qs.Get("total_reviews").Int())
	pos := int(qs.Get("total_positive").Int())
	pct := 0
	if total > 0 {
		pct = int(math.Round(float64(pos) * 100.0 / float64(total)))
	}
	return &ReviewSummary{
		ScoreDesc: localizeReviewDesc(strings.TrimSpace(qs.Get("review_score_desc").String()), pct, total),
		Pct:       pct,
		Total:     total,
	}, nil
}

func localizeReviewDesc(raw string, pct, total int) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "overwhelmingly positive":
		return "好评如潮"
	case "very positive":
		return "特别好评"
	case "positive":
		return "好评"
	case "mostly positive":
		return "多半好评"
	case "mixed":
		return "褒贬不一"
	case "mostly negative":
		return "多半差评"
	case "negative":
		return "差评"
	case "very negative":
		return "特别差评"
	case "overwhelmingly negative":
		return "差评如潮"
	}
	if total == 0 {
		return "暂无评价"
	}
	if pct >= 95 && total >= 500 {
		return "好评如潮"
	}
	if pct >= 80 {
		return "特别好评"
	}
	if pct >= 70 {
		return "多半好评"
	}
	if pct >= 40 {
		return "褒贬不一"
	}
	return "差评较多"
}

// FetchSpecialsCandidates retrieves top-selling discounted games from Steam Store (keyless).
func (c *Client) FetchSpecialsCandidates(ctx context.Context, country, lang string, limit int) ([]SpecialsCandidate, error) {
	limit = min(max(limit, 10), 60)
	storeBase, _, _, _ := c.bases()
	cc := strings.ToLower(cmp.Or(strings.TrimSpace(country), "cn"))
	l := cmp.Or(strings.TrimSpace(lang), "schinese")
	u := fmt.Sprintf("%s/search/results/?query=&specials=1&filter=topsellers&category1=998&cc=%s&l=%s&json=1&start=0&count=%d",
		storeBase, url.QueryEscape(cc), url.QueryEscape(l), limit)
	b, code, err := c.get(ctx, u, map[string]string{"Accept": "application/json", "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"})
	var firstErr error
	if err != nil {
		firstErr = err
	} else if code >= 400 {
		firstErr = fmt.Errorf("steam specials search HTTP %d", code)
	}
	var out []SpecialsCandidate
	seen := make(map[int64]bool, limit)
	if err == nil && code < 400 {
		// Shape 1: results_html returned by Steam AJAX search
		if htmlStr := gjson.GetBytes(b, "results_html").String(); strings.TrimSpace(htmlStr) != "" {
			if doc, perr := goquery.NewDocumentFromReader(strings.NewReader(htmlStr)); perr == nil {
				doc.Find("a.search_result_row").Each(func(_ int, sel *goquery.Selection) {
					if len(out) >= limit {
						return
					}
					rawID, _ := sel.Attr("data-ds-appid")
					if idx := strings.IndexByte(rawID, ','); idx > 0 {
						rawID = rawID[:idx]
					}
					appID, aerr := strconv.ParseInt(strings.TrimSpace(rawID), 10, 64)
					if aerr != nil || appID <= 0 || seen[appID] {
						return
					}
					title := strings.TrimSpace(sel.Find("span.title").Text())
					if title == "" {
						return
					}
					cut := parseDiscountPct(sel.Find(".discount_pct").First().Text())
					origFen := parsePriceFen(sel.Find(".discount_original_price").First().Text())
					finalFen := parsePriceFen(sel.Find(".discount_final_price").First().Text())
					if finalFen <= 0 {
						if pf, ok := sel.Find(".search_price_discount_combined").Attr("data-price-final"); ok {
							finalFen, _ = strconv.ParseInt(strings.TrimSpace(pf), 10, 64)
						}
					}
					if cut <= 0 || finalFen <= 0 {
						return
					}
					var revPct, revTot int
					if tip, ok := sel.Find("span.search_review_summary").Attr("data-tooltip-html"); ok {
						revPct, revTot = parseReviewTooltip(tip)
					}
					img, _ := sel.Find("img").First().Attr("src")
					seen[appID] = true
					out = append(out, SpecialsCandidate{
						AppID:       appID,
						Name:        title,
						HeaderURL:   strings.TrimSpace(img),
						InitialFen:  origFen,
						FinalFen:    finalFen,
						DiscountPct: cut,
						ReviewPct:   revPct,
						ReviewTotal: revTot,
					})
				})
			}
		}
		// Shape 2: items JSON array (used by some Steam CDN edges / test mocks)
		if len(out) == 0 {
			for _, it := range gjson.GetBytes(b, "items").Array() {
				if len(out) >= limit {
					break
				}
				appID := it.Get("id").Int()
				if appID <= 0 {
					if m := steamAppURLRe.FindStringSubmatch(it.Get("logo").String()); len(m) == 2 {
						appID, _ = strconv.ParseInt(m[1], 10, 64)
					}
				}
				if appID <= 0 || seen[appID] {
					continue
				}
				cut := int(it.Get("discount_percent").Int())
				finalFen := it.Get("final_price").Int()
				origFen := it.Get("original_price").Int()
				if cut <= 0 && finalFen <= 0 {
					continue
				}
				seen[appID] = true
				out = append(out, SpecialsCandidate{
					AppID:       appID,
					Name:        strings.TrimSpace(it.Get("name").String()),
					HeaderURL:   strings.TrimSpace(it.Get("logo").String()),
					InitialFen:  origFen,
					FinalFen:    finalFen,
					DiscountPct: cut,
				})
			}
		}
	}
	// Fallback: featuredcategories specials + top_sellers
	if len(out) < 5 {
		fu := fmt.Sprintf("%s/api/featuredcategories?cc=%s&l=%s", storeBase, url.QueryEscape(cc), url.QueryEscape(l))
		fb, fcode, ferr := c.get(ctx, fu, map[string]string{"Accept": "application/json"})
		if ferr == nil && fcode < 400 {
			for _, section := range []string{"specials.items", "top_sellers.items"} {
				for _, it := range gjson.GetBytes(fb, section).Array() {
					if len(out) >= limit {
						break
					}
					appID := it.Get("id").Int()
					cut := int(it.Get("discount_percent").Int())
					finalFen := it.Get("final_price").Int()
					if appID <= 0 || seen[appID] || cut <= 0 || finalFen <= 0 {
						continue
					}
					seen[appID] = true
					out = append(out, SpecialsCandidate{
						AppID:       appID,
						Name:        strings.TrimSpace(it.Get("name").String()),
						HeaderURL:   cmp.Or(strings.TrimSpace(it.Get("header_image").String()), strings.TrimSpace(it.Get("large_capsule_image").String())),
						InitialFen:  it.Get("original_price").Int(),
						FinalFen:    finalFen,
						DiscountPct: cut,
					})
				}
			}
		} else {
			if ferr != nil && firstErr == nil {
				firstErr = ferr
			} else if fcode >= 400 && firstErr == nil {
				firstErr = fmt.Errorf("steam featuredcategories HTTP %d", fcode)
			}
		}
	}
	if len(out) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// FetchHistoricalLows resolves regional Steam historical lows across the configured provider chain:
// 1) ITAD API (if key set), 2) GG.deals API (if key set), 3) Augmented Steam API (keyless default).
func (c *Client) FetchHistoricalLows(ctx context.Context, appIDs []int64, country, itadKey, ggKey string, knownITAD map[int64]string) map[int64]HistLowResult {
	out := make(map[int64]HistLowResult, len(appIDs))
	if len(appIDs) == 0 {
		return out
	}
	cc := strings.ToUpper(cmp.Or(strings.TrimSpace(country), "CN"))
	missing := func() []int64 {
		var rem []int64
		for _, id := range appIDs {
			if id > 0 && out[id].LowFen <= 0 {
				rem = append(rem, id)
			}
		}
		return rem
	}

	// Provider 1: Official ITAD API (if key configured)
	if key := strings.TrimSpace(itadKey); key != "" {
		if res := c.fetchITADHistoryLow(ctx, missing(), cc, key, knownITAD); len(res) > 0 {
			for id, v := range res {
				out[id] = v
			}
		}
	}

	// Provider 2: Official GG.deals API (if key configured and region supported by GG.deals)
	if key := strings.TrimSpace(ggKey); key != "" && ggDealsSupportsCountry(cc) {
		if rem := missing(); len(rem) > 0 {
			if res := c.fetchGGDealsHistoryLow(ctx, rem, strings.ToLower(cc), key); len(res) > 0 {
				for id, v := range res {
					out[id] = v
				}
			}
		}
	}

	// Provider 3: Augmented Steam API v2 (keyless default, strictly rate-limited with 429 backoff)
	if rem := missing(); len(rem) > 0 {
		if res := c.fetchAugmentedSteamHistoryLow(ctx, rem, strings.ToLower(cc)); len(res) > 0 {
			for id, v := range res {
				out[id] = v
			}
		}
	}
	return out
}

func (c *Client) fetchITADHistoryLow(ctx context.Context, appIDs []int64, cc, apiKey string, knownITAD map[int64]string) map[int64]HistLowResult {
	out := make(map[int64]HistLowResult)
	if len(appIDs) == 0 {
		return out
	}
	_, _, itadBase, _ := c.bases()
	idMap := make(map[int64]string, len(appIDs))
	var needLookup []string
	for _, id := range appIDs {
		if knownITAD != nil && strings.TrimSpace(knownITAD[id]) != "" {
			idMap[id] = strings.TrimSpace(knownITAD[id])
		} else {
			needLookup = append(needLookup, fmt.Sprintf("app/%d", id))
		}
	}
	if len(needLookup) > 0 {
		luURL := fmt.Sprintf("%s/lookup/id/shop/%d/v1?key=%s", itadBase, steamShopIDITAD, url.QueryEscape(apiKey))
		if b, code, err := c.postJSON(ctx, luURL, needLookup, nil); err == nil && code < 400 {
			gjson.ParseBytes(b).ForEach(func(k, v gjson.Result) bool {
				if uid := strings.TrimSpace(v.String()); uid != "" {
					if numStr, ok := strings.CutPrefix(k.String(), "app/"); ok {
						if aid, perr := strconv.ParseInt(numStr, 10, 64); perr == nil && aid > 0 {
							idMap[aid] = uid
						}
					}
				}
				return true
			})
		}
	}
	revMap := make(map[string]int64, len(idMap))
	uuids := make([]string, 0, len(idMap))
	for aid, uid := range idMap {
		if uid != "" {
			revMap[uid] = aid
			uuids = append(uuids, uid)
		}
	}
	if len(uuids) == 0 {
		return out
	}
	slices.Sort(uuids)
	histURL := fmt.Sprintf("%s/games/historylow/v1?country=%s&key=%s", itadBase, url.QueryEscape(cc), url.QueryEscape(apiKey))
	b, code, err := c.postJSON(ctx, histURL, uuids, nil)
	if err != nil || code >= 400 {
		return out
	}
	expectedCurr := expectedCurrencyForCountry(cc)
	for _, item := range gjson.ParseBytes(b).Array() {
		uid := strings.TrimSpace(item.Get("id").String())
		aid := revMap[uid]
		if aid <= 0 {
			continue
		}
		low := item.Get("low")
		curr := strings.ToUpper(strings.TrimSpace(low.Get("price.currency").String()))
		if !currencyMatches(curr, expectedCurr) {
			continue
		}
		fen := extractMoneyFen(low.Get("price"))
		if fen <= 0 {
			continue
		}
		out[aid] = HistLowResult{
			AppID:    aid,
			ITADID:   uid,
			Currency: curr,
			LowFen:   fen,
			LowCut:   int(low.Get("cut").Int()),
			LowAt:    parseFlexibleTimestamp(low.Get("timestamp")),
			Source:   "itad",
		}
	}
	return out
}

func (c *Client) fetchGGDealsHistoryLow(ctx context.Context, appIDs []int64, cc, apiKey string) map[int64]HistLowResult {
	out := make(map[int64]HistLowResult)
	if len(appIDs) == 0 || !ggDealsSupportsCountry(cc) {
		return out
	}
	_, _, _, ggBase := c.bases()
	parts := make([]string, len(appIDs))
	for i, id := range appIDs {
		parts[i] = strconv.FormatInt(id, 10)
	}
	u := fmt.Sprintf("%s/v1/prices/by-steam-app-id/?ids=%s&key=%s&region=%s",
		ggBase, strings.Join(parts, ","), url.QueryEscape(apiKey), url.QueryEscape(cc))
	b, code, err := c.get(ctx, u, map[string]string{"Accept": "application/json"})
	if err != nil || code >= 400 {
		return out
	}
	data := gjson.GetBytes(b, "data")
	if !data.Exists() {
		return out
	}
	expectedCurr := expectedCurrencyForCountry(cc)
	for _, id := range appIDs {
		entry := data.Get(strconv.FormatInt(id, 10))
		if !entry.Exists() || !entry.IsObject() {
			continue
		}
		curr := strings.ToUpper(strings.TrimSpace(entry.Get("prices.currency").String()))
		if !currencyMatches(curr, expectedCurr) {
			continue
		}
		rawLow := strings.TrimSpace(entry.Get("prices.historicalRetail").String())
		if rawLow == "" {
			continue
		}
		val, perr := strconv.ParseFloat(rawLow, 64)
		if perr != nil || val <= 0 {
			continue
		}
		out[id] = HistLowResult{
			AppID:    id,
			Currency: curr,
			LowFen:   int64(math.Round(val * 100)),
			Source:   "ggdeals",
		}
	}
	return out
}

func (c *Client) fetchAugmentedSteamHistoryLow(ctx context.Context, appIDs []int64, cc string) map[int64]HistLowResult {
	out := make(map[int64]HistLowResult)
	if len(appIDs) == 0 {
		return out
	}
	c.mu.RLock()
	backoff := c.augBackoffTo
	augBase := c.augBase
	c.mu.RUnlock()
	if !backoff.IsZero() && time.Now().Before(backoff) {
		return out
	}
	const chunkSize = 40
	for start := 0; start < len(appIDs); start += chunkSize {
		end := min(start+chunkSize, len(appIDs))
		chunk := appIDs[start:end]
		if err := c.augLim.Wait(ctx); err != nil {
			return out
		}
		payload := map[string]any{
			"country": cc,
			"apps":    chunk,
			"subs":    []int64{},
			"bundles": []int64{},
			"voucher": false,
			"shops":   []int{steamShopIDITAD},
		}
		b, code, err := c.postJSON(ctx, augBase+"/prices/v2", payload, nil)
		if code == http.StatusTooManyRequests {
			c.mu.Lock()
			c.augBackoffTo = time.Now().Add(15 * time.Minute)
			c.mu.Unlock()
			return out
		}
		if err != nil || code >= 400 {
			continue
		}
		root := gjson.ParseBytes(b)
		pricesObj := root.Get("prices")
		if !pricesObj.Exists() {
			pricesObj = root.Get("data")
		}
		if !pricesObj.Exists() {
			pricesObj = root
		}
		expectedCurr := expectedCurrencyForCountry(cc)
		for _, id := range chunk {
			key := fmt.Sprintf("app/%d", id)
			node := pricesObj.Get(key)
			if !node.Exists() {
				node = pricesObj.Get(strconv.FormatInt(id, 10))
			}
			if !node.Exists() || !node.IsObject() {
				continue
			}
			low := node.Get("lowest")
			if !low.Exists() {
				low = node.Get("histLow")
			}
			if !low.Exists() {
				low = node.Get("historyLow.all")
			}
			if !low.Exists() {
				continue
			}
			curr := strings.ToUpper(strings.TrimSpace(cmp.Or(low.Get("price.currency").String(), low.Get("currency").String())))
			if !currencyMatches(curr, expectedCurr) {
				continue
			}
			fen := extractMoneyFen(low.Get("price"))
			if fen <= 0 {
				fen = extractMoneyFen(low)
			}
			if fen <= 0 {
				continue
			}
			out[id] = HistLowResult{
				AppID:    id,
				Currency: curr,
				LowFen:   fen,
				LowCut:   int(low.Get("cut").Int()),
				LowAt:    parseFlexibleTimestamp(low.Get("timestamp")),
				Source:   "augmented_steam",
			}
		}
	}
	return out
}

func extractMoneyFen(node gjson.Result) int64 {
	if !node.Exists() {
		return 0
	}
	if ai := node.Get("amountInt"); ai.Exists() && ai.Int() > 0 {
		return ai.Int()
	}
	if amt := node.Get("amount"); amt.Exists() && amt.Float() > 0 {
		return int64(math.Round(amt.Float() * 100))
	}
	if node.Type == gjson.Number && node.Float() > 0 {
		return int64(math.Round(node.Float() * 100))
	}
	return 0
}

func parseFlexibleTimestamp(node gjson.Result) time.Time {
	if !node.Exists() {
		return time.Time{}
	}
	if node.Type == gjson.Number {
		v := node.Int()
		if v > 1e12 {
			return time.UnixMilli(v)
		}
		if v > 0 {
			return time.Unix(v, 0)
		}
		return time.Time{}
	}
	s := strings.TrimSpace(node.String())
	if s == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05-07:00", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
		if n > 1e12 {
			return time.UnixMilli(n)
		}
		return time.Unix(n, 0)
	}
	return time.Time{}
}

func parseDiscountPct(s string) int {
	s = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(s), "-"), "%"))
	v, _ := strconv.Atoi(s)
	return max(v, 0)
}

func parsePriceFen(s string) int64 {
	m := priceDigitsRe.FindString(s)
	if m == "" {
		return 0
	}
	m = strings.ReplaceAll(m, ",", "")
	f, err := strconv.ParseFloat(m, 64)
	if err != nil || f <= 0 {
		return 0
	}
	return int64(math.Round(f * 100))
}

func parseReviewTooltip(tip string) (pct, total int) {
	if m := reviewPctRe.FindStringSubmatch(tip); len(m) == 2 {
		pct, _ = strconv.Atoi(m[1])
	}
	if m := reviewCntRe.FindStringSubmatch(tip); len(m) == 2 {
		s := strings.ReplaceAll(m[1], ",", "")
		total, _ = strconv.Atoi(s)
	}
	return pct, total
}
