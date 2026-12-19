package market

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/transform"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

type (
	fxCacheEntry struct {
		rates     map[string]float64
		updatedAt string
		fetchedAt time.Time
		expiresAt time.Time
	}
	quoteCacheEntry struct {
		snap      *Snapshot
		expiresAt time.Time
	}
	// Client fetches multi-asset realtime quotes, K-lines, FX, market pulse, finance telegraph news, and F10 fundamentals.
	Client struct {
		httpBox        *netutil.ClientBox
		fxBaseURL      string
		emFXBaseURL    string // optional override for tests; defaults to Eastmoney quote endpoint
		fxMu           sync.Mutex
		fxCache        map[string]fxCacheEntry
		fxSF           singleflight.Group
		cacheMu        sync.Mutex
		quoteCache     map[string]quoteCacheEntry
		pulseCached    string
		pulseExpiresAt time.Time
		newsCached     []NewsItem
		newsExpiresAt  time.Time
		pulseSF        singleflight.Group
		newsSF         singleflight.Group
		cryptoPrefIdx  atomic.Int32
		cryptoCooldown [4]atomic.Int64 // unix nanos until mirror retry allowed
	}
	// Snapshot carries realtime quote, valuation metadata, and optional K-line candles for one instrument.
	Snapshot struct {
		Symbol, Name, Code, Market                           string
		Price, PrevClose, Open, High, Low, Change, ChangePct float64
		Volume, Turnover, TurnoverRate, PE, PB               string
		TotalMktCap, FloatMktCap, High52W, Low52W            string
		FundingRate, Timestamp, Status, ExtraNote            string
		Candles                                              []Candle
	}
	// SymbolHit represents one search result from ticker lookup.
	SymbolHit struct{ Symbol, Name, Market string }
	// NewsItem represents a single realtime finance telegraph item.
	NewsItem struct {
		Timestamp string
		Title     string
		Content   string
		Important bool
	}
	klineCols struct {
		path                  string
		o, h, l, c, v         int
		tsInSec, reverseOrder bool
	}
)

// NewClient constructs a multi-market finance data client with SSRF-safe HTTP transport.
func NewClient(allowHosts []string) *Client {
	return &Client{
		httpBox:    netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 12 * time.Second, AllowHosts: allowHosts}),
		fxBaseURL:  "https://open.er-api.com/v6/latest",
		fxCache:    make(map[string]fxCacheEntry),
		quoteCache: make(map[string]quoteCacheEntry),
	}
}

func cloneSnapshot(sn *Snapshot) *Snapshot {
	if sn == nil {
		return nil
	}
	cp := *sn
	cp.Candles = slices.Clone(sn.Candles)
	return &cp
}

func (c *Client) getCachedQuote(sym string) (*Snapshot, bool) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	if ent, ok := c.quoteCache[sym]; ok && time.Now().Before(ent.expiresAt) && ent.snap != nil {
		return cloneSnapshot(ent.snap), true
	}
	return nil, false
}

func (c *Client) putCachedQuote(sym string, sn *Snapshot) {
	if sn == nil || sn.Price <= 0 || sym == "" {
		return
	}
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	if c.quoteCache == nil {
		c.quoteCache = make(map[string]quoteCacheEntry)
	}
	if len(c.quoteCache) >= 512 {
		clear(c.quoteCache)
	}
	// Store quote metadata without heavy K-line slice.
	cp := *sn
	cp.Candles = nil
	c.quoteCache[sym] = quoteCacheEntry{snap: &cp, expiresAt: time.Now().Add(8 * time.Second)}
}

func (c *Client) UpdateAllowHosts(allowHosts []string) { c.httpBox.UpdateAllowHosts(allowHosts) }
func (c *Client) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	c.httpBox.UpdateConfig(allowHosts, overseasProxyURL)
}
func (c *Client) SetFXBaseURL(u string) {
	c.fxMu.Lock()
	c.fxBaseURL = strings.TrimSpace(u)
	c.fxMu.Unlock()
}
func (c *Client) httpClient() *http.Client { return c.httpBox.Get() }

var (
	emHeaders            = map[string]string{"Referer": "https://quote.eastmoney.com/"}
	fundHeaders          = map[string]string{"Referer": "https://fundf10.eastmoney.com/"}
	periodIndex          = map[string]int{"week": 1, "month": 2}
	emFXFallback         = map[string]string{"120.USDCNY": "USDCNY", "133.USDCNH": "USDCNY", "119.USDJPY": "USDJPY", "119.EURUSD": "EURUSD"}
	eastmoneyIndexSecIDs = map[string]string{
		"hkHSI": "100.HSI", "hkHSTECH": "124.HSTECH", "hkHSCEI": "100.HSCEI",
		"us.INX": "100.SPX", "us.NDX": "100.NDX", "us.IXIC": "100.IXIC", "us.DJI": "100.DJIA",
	}
	sbMarkets         = map[string][2]string{"sh": {"sh", "A股"}, "sz": {"sz", "A股"}, "bj": {"bj", "A股"}, "hk": {"hk", "港股"}, "jj": {"fund:", "基金"}}
	emMarkets         = map[string][2]string{"1": {"sh", "A股"}, "116": {"hk", "港股"}, "105": {"us", "美股"}, "106": {"us", "美股"}, "107": {"us", "美股"}}
	fxCurrencyNamesZH = map[string]string{
		"CNY": "人民币", "USD": "美元", "JPY": "日元", "HKD": "港币", "EUR": "欧元", "GBP": "英镑", "THB": "泰铢",
		"KRW": "韩元", "SGD": "新加坡元", "TWD": "新台币", "AUD": "澳元", "CAD": "加元", "NZD": "新西兰元",
		"CHF": "瑞士法郎", "MYR": "马来西亚林吉特", "VND": "越南盾", "IDR": "印尼盾", "PHP": "菲律宾比索",
		"RUB": "俄罗斯卢布", "AED": "阿联酋迪拉姆", "MOP": "澳门元", "TRY": "土耳其里拉",
	}
	fallbackFXToCNY = map[string]float64{
		"CNY": 1.0, "CNH": 1.0, "USD": 6.80, "USDT": 6.80, "HKD": 0.87, "EUR": 7.40, "GBP": 8.70, "JPY": 0.045,
	}
	gateKlineCols       = klineCols{o: 5, h: 3, l: 4, c: 2, v: 6, tsInSec: true}
	symbolSplitReplacer = strings.NewReplacer("，", ",", "、", ",", ";", ",", "；", ",")
	cryptoMirrors       = []struct {
		timeout             time.Duration
		tickerFmt, klineFmt string
		intervals           [3]string
		maxLimit            int
		parseTicker         func([]byte, string) *Snapshot
		klineSpec           klineCols
		isOKX               bool
	}{
		{3500 * time.Millisecond, "https://data-api.binance.vision/api/v3/ticker/24hr?symbol=%sUSDT", "https://data-api.binance.vision/api/v3/klines?symbol=%sUSDT&interval=%s&limit=%d", [3]string{"1d", "1w", "1M"}, 0, ParseBinanceTicker, klineCols{o: 1, h: 2, l: 3, c: 4, v: 5}, false},
		{3500 * time.Millisecond, "https://api.gateio.ws/api/v4/spot/tickers?currency_pair=%s_USDT", "https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair=%s_USDT&interval=%s&limit=%d", [3]string{"1d", "7d", "30d"}, 0, ParseGateIOTicker, gateKlineCols, false},
		{4 * time.Second, "https://www.okx.com/api/v5/market/ticker?instId=%s-USDT", "https://www.okx.com/api/v5/market/candles?instId=%s-USDT&bar=%s&limit=%d", [3]string{"1D", "1W", "1M"}, 100, ParseOKXTicker, klineCols{path: "data", o: 1, h: 2, l: 3, c: 4, v: 5, reverseOrder: true}, true},
		{4 * time.Second, "https://api.binance.com/api/v3/ticker/24hr?symbol=%sUSDT", "https://api.binance.com/api/v3/klines?symbol=%sUSDT&interval=%s&limit=%d", [3]string{"1d", "1w", "1M"}, 0, ParseBinanceTicker, klineCols{o: 1, h: 2, l: 3, c: 4, v: 5}, false},
	}
	tickerAliases = func() map[string]string {
		m := make(map[string]string, 160)
		const table = "hkHSTECH=hstech 恒生科技 恒生科技指数 恒科;hkHSI=hsi 恒生指数 恒指;hkHSCEI=hscei 国企指数 恒生国企;" +
			"sh000001=上证 上证指数 大盘 sse sh000001;sz399001=深证 深证成指 深成指;sz399006=创业板 创业板指;" +
			"sh000688=科创50 科创板;sh000300=沪深300 csi300;sh000905=中证500 csi500;sh000852=中证1000 csi1000;bj899050=北证50 bj899050;" +
			"us.INX=spx gspc 标普 标普500 us.inx;us.NDX=ndx 纳指100 纳斯达克100 us.ndx;us.IXIC=ixic 纳指 纳斯达克 us.ixic;us.DJI=dji djia 道指 道琼斯 us.dji;em:100.N225=n225 日经 日经225;" +
			"crypto:BTC=btc 比特币 大饼;crypto:ETH=eth 以太坊 二饼;crypto:SOL=sol solana;crypto:DOGE=doge 狗狗币;crypto:XRP=xrp 瑞波币;" +
			"crypto:BNB=bnb;crypto:ADA=ada;crypto:AVAX=avax;crypto:TON=ton;crypto:SUI=sui;" +
			"em:101.GC00Y=黄金 现货黄金 伦敦金 comex黄金 gold xau xauusd;em:118.AU9999=国内金 沪金 au9999 黄金9999;" +
			"em:101.SI00Y=白银 现货白银 silver xag xagusd;em:102.CL00Y=原油 美油 wti cl crude;em:102.B00Y=布伦特 布伦特原油 brent;" +
			"em:120.USDCNY=美元人民币 在岸人民币 人民币汇率 汇率 usdcny usd/cny;em:133.USDCNH=离岸人民币 usdcnh usd/cnh cnh;" +
			"em:119.USDJPY=美元日元 usdjpy usd/jpy;em:119.EURUSD=欧元美元 eurusd eur/usd;em:100.UDI=美元指数 dxy udi;fx:JPYCNY=cnyjpy cny/jpy"
		for entry := range strings.SplitSeq(table, ";") {
			canon, keys, _ := strings.Cut(entry, "=")
			for _, k := range strings.Fields(keys) {
				m[k] = canon
			}
		}
		addFX := func(zh, code string) { c := "fx:" + code + "CNY"; m[zh], m[zh+"汇率"], m[zh+"人民币"] = c, c, c }
		for code, zh := range fxCurrencyNamesZH {
			if code != "CNY" && code != "USD" && code != "TRY" {
				addFX(zh, code)
				if code != "PHP" && code != "AED" {
					m[strings.ToLower(code)] = "fx:" + code + "CNY"
				}
			}
		}
		for _, pair := range strings.Fields("港元:HKD 新币:SGD 台币:TWD 澳币:AUD 加币:CAD 纽币:NZD 瑞郎:CHF 马币:MYR 林吉特:MYR 印尼卢比:IDR 卢布:RUB 迪拉姆:AED 澳门币:MOP") {
			zh, code, _ := strings.Cut(pair, ":")
			addFX(zh, code)
		}
		return m
	}()
)

func (c *Client) fetchOK(ctx context.Context, u string, maxBytes int64, headers map[string]string) ([]byte, error) {
	raw, _, code, err := netutil.FetchLimited(ctx, c.httpClient(), u, maxBytes, headers)
	if err == nil && (code < 200 || code >= 300) {
		return nil, fmt.Errorf("HTTP %d", code)
	}
	return raw, err
}

func (c *Client) fetchGJSON(ctx context.Context, u, path string, maxBytes int64, headers map[string]string) (gjson.Result, error) {
	raw, err := c.fetchOK(ctx, u, maxBytes, headers)
	if err != nil || path == "" {
		return gjson.ParseBytes(raw), err
	}
	return gjson.GetBytes(raw, path), nil
}

// --- Normalization, Classification & Search ---

// SplitSymbols splits a comma/semicolon-separated ticker list while deduplicating.
func SplitSymbols(s string) (out []string) {
	for p := range strings.SplitSeq(symbolSplitReplacer.Replace(s), ",") {
		if p = strings.TrimSpace(p); p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

func IsBJCode(c string) bool {
	return strings.HasPrefix(c, "4") || strings.HasPrefix(c, "8") || strings.HasPrefix(c, "92")
}

func IsCNSym(s string) bool {
	return len(s) == 8 && (s[:2] == "sh" || s[:2] == "sz" || s[:2] == "bj") && isAllDigits(s[2:])
}

// NormalizeTicker canonicalizes raw user or LLM ticker inputs across CN/HK/US/Crypto/Commodity/FX/Fund.
func NormalizeTicker(s string) string {
	if s = strings.TrimSpace(s); s == "" {
		return ""
	}
	if pfx, rest, ok := strings.Cut(s, ":"); ok {
		switch strings.ToLower(pfx) {
		case "crypto":
			return "crypto:" + strings.TrimSuffix(strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(rest)), "-USDT"), "USDT")
		case "em":
			return "em:" + rest
		case "fund":
			return "fund:" + strings.TrimSpace(rest)
		case "fx":
			return "fx:" + strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(rest), "/", ""))
		}
	}
	low, up := strings.ToLower(s), strings.ToUpper(s)
	if canon, ok := tickerAliases[low]; ok {
		return canon
	}
	if fx := strings.ReplaceAll(up, "/", ""); len(fx) == 6 && isASCIIPred(fx, isASCIIAlpha) && (strings.HasSuffix(fx, "CNY") || strings.HasPrefix(fx, "CNY")) {
		return "fx:" + fx
	}
	if base, ok := strings.CutSuffix(up, "USDT"); ok {
		if base = strings.TrimSuffix(base, "-"); isASCIIPred(base, isASCIIAlphaNum) {
			return "crypto:" + base
		}
	}
	switch {
	case strings.HasPrefix(low, "us") && len(s) > 2 && isASCIIPred(s[2:], isASCIIStockChar):
		return "us" + up[2:]
	case strings.HasPrefix(low, "hk") && len(s) > 2:
		return "hk" + up[2:]
	case IsCNSym(low):
		return low
	case len(s) == 6 && isAllDigits(s):
		return pick(s[0] == '6' || s[0] == '5' || strings.HasPrefix(s, "900"), "sh", pick(IsBJCode(s), "bj", "sz")) + s
	case len(s) == 5 && isAllDigits(s):
		return "hk" + s
	case strings.ContainsFunc(s, func(r rune) bool { return unicode.In(r, unicode.Han) }):
		return "search:" + s
	default:
		return "us" + up
	}
}

// InferMarket classifies a canonical symbol for quote display & price alerts ("cn"|"hk"|"us"|"crypto"|"fx"|"fund").
func InferMarket(sym string) string {
	if pfx, _, ok := strings.Cut(sym, ":"); ok {
		return pick(pfx == "em", pick(util.ContainsAny(sym, "USD", "EUR", "UDI", "em:101.", "em:102.", "em:118."), "fx", "us"), pfx)
	}
	return pick(strings.HasPrefix(sym, "sh") || strings.HasPrefix(sym, "sz") || strings.HasPrefix(sym, "bj"), "cn", pick(strings.HasPrefix(sym, "hk"), "hk", "us"))
}

// ResolveSymbol normalizes raw input and resolves Chinese names via Smartbox/Eastmoney search.
func (c *Client) ResolveSymbol(ctx context.Context, raw string) (string, error) {
	norm := NormalizeTicker(raw)
	if norm == "" {
		return "", errors.New("empty symbol")
	}
	if q, ok := strings.CutPrefix(norm, "search:"); ok {
		if hits, err := c.SearchSymbols(ctx, q, 3); err == nil && len(hits) > 0 {
			return hits[0].Symbol, nil
		}
		return "", fmt.Errorf("could not resolve symbol %q", q)
	}
	return norm, nil
}

// SearchSymbols searches CN/HK/US/Fund symbols by name or partial code.
func (c *Client) SearchSymbols(ctx context.Context, query string, limit int) ([]SymbolHit, error) {
	limit, esc := pick(limit > 0, limit, 6), url.QueryEscape(query)
	if raw, _ := c.fetchOK(ctx, "https://smartbox.gtimg.cn/s3/?v=2&t=all&c=1&q="+esc, 256<<10, nil); len(raw) > 0 {
		if hits := ParseTencentSmartbox(string(raw), limit); len(hits) > 0 {
			return hits, nil
		}
	}
	if raw, _ := c.fetchOK(ctx, "https://searchapi.eastmoney.com/api/suggest/get?input="+esc+"&type=14&token=D43BF722C8E33BDC906FB84D85E326E8&count="+strconv.Itoa(limit), 256<<10, nil); len(raw) > 0 {
		if hits := ParseEastmoneySuggest(raw, limit); len(hits) > 0 {
			return hits, nil
		}
	}
	return nil, fmt.Errorf("no search matches for %q", query)
}

func ParseTencentSmartbox(raw string, limit int) (out []SymbolHit) {
	inner := quotedSlice(raw)
	if inner == "" || inner == "N" {
		return nil
	}
	for row := range strings.SplitSeq(inner, "^") {
		if p := strings.Split(row, "~"); len(p) >= 5 {
			mkt, code, name := strings.ToLower(p[0]), p[1], decodeUnicodeEscapes(p[2])
			if mkt == "us" {
				base, _, _ := strings.Cut(code, ".")
				out = append(out, SymbolHit{"us" + strings.ToUpper(base), name, "美股"})
			} else if m, ok := sbMarkets[mkt]; ok {
				out = append(out, SymbolHit{m[0] + code, name, m[1]})
			}
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

func ParseEastmoneySuggest(raw []byte, limit int) (out []SymbolHit) {
	gjson.GetBytes(raw, "QuotationCodeTable.Data").ForEach(func(_, it gjson.Result) bool {
		code, name, mkt := it.Get("Code").String(), it.Get("Name").String(), it.Get("MktNum").String()
		if m, ok := emMarkets[mkt]; ok {
			out = append(out, SymbolHit{m[0] + pick(m[0] == "us", strings.ToUpper(code), code), name, m[1]})
		} else if mkt == "0" {
			out = append(out, SymbolHit{pick(IsBJCode(code), "bj", "sz") + code, name, "A股"})
		} else if qid := it.Get("QuoteID").String(); qid != "" {
			out = append(out, SymbolHit{"em:" + qid, name, it.Get("Classify").String()})
		}
		return len(out) < limit
	})
	return out
}

// --- Core Fetchers ---

// FetchBatch fetches live snapshots for a heterogeneous list of canonical symbols using Tencent batching + parallel fallback.
func (c *Client) FetchBatch(ctx context.Context, symbols []string) map[string]*Snapshot {
	out := make(map[string]*Snapshot, len(symbols))
	if len(symbols) == 0 {
		return out
	}
	var tencentSyms, otherSyms []string
	seen := make(map[string]bool, len(symbols))
	for _, raw := range symbols {
		s := strings.TrimSpace(raw)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		if cached, ok := c.getCachedQuote(s); ok {
			out[s] = cached
			continue
		}
		if strings.ContainsRune(s, ':') {
			otherSyms = append(otherSyms, s)
		} else {
			tencentSyms = append(tencentSyms, s)
		}
	}
	if len(tencentSyms) == 0 && len(otherSyms) == 0 {
		return out
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	put := func(sym string, sn *Snapshot) {
		if sn == nil || sn.Price <= 0 {
			return
		}
		c.putCachedQuote(sym, sn)
		mu.Lock()
		out[sym] = sn
		mu.Unlock()
	}
	if len(tencentSyms) > 0 {
		wg.Go(func() {
			batch, _ := c.FetchTencentBatch(ctx, tencentSyms)
			var missing []string
			for _, sym := range tencentSyms {
				if sn := batch[sym]; sn != nil && sn.Price > 0 {
					put(sym, sn)
				} else {
					missing = append(missing, sym)
				}
			}
			if len(missing) > 0 {
				var g errgroup.Group
				g.SetLimit(4)
				for _, sym := range missing {
					g.Go(func() error {
						if sn, err := c.fetchOneInternal(ctx, sym, "day", 0, false, false); err == nil && sn != nil {
							put(sym, sn)
						}
						return nil
					})
				}
				_ = g.Wait()
			}
		})
	}
	if len(otherSyms) > 0 {
		wg.Go(func() {
			var g errgroup.Group
			g.SetLimit(4)
			for _, sym := range otherSyms {
				g.Go(func() error {
					if sn, err := c.fetchOneInternal(ctx, sym, "day", 0, false, false); err == nil && sn != nil {
						put(sym, sn)
					}
					return nil
				})
			}
			_ = g.Wait()
		})
	}
	wg.Wait()
	return out
}

// FetchOne fetches live quote and optional K-line history for one symbol.
func (c *Client) FetchOne(ctx context.Context, raw, period string, days int, withKlines bool) (*Snapshot, error) {
	return c.fetchOneInternal(ctx, raw, period, days, withKlines, true)
}

func (c *Client) fetchOneInternal(ctx context.Context, raw, period string, days int, withKlines, withFunding bool) (*Snapshot, error) {
	sym, err := c.ResolveSymbol(ctx, raw)
	if err != nil {
		return nil, err
	}
	if !withKlines {
		if cached, ok := c.getCachedQuote(sym); ok && (!withFunding || !strings.HasPrefix(sym, "crypto:") || cached.FundingRate != "") {
			return cached, nil
		}
	}
	pair := func(q func() (*Snapshot, error), k func() []Candle) (*Snapshot, error) {
		var sn *Snapshot
		var qErr error
		if !withKlines {
			sn, qErr = q()
		} else {
			var cds []Candle
			util.RunParallel(func() { sn, qErr = q() }, func() { cds = k() })
			if qErr == nil && sn != nil {
				sn.Candles = cds
			}
		}
		if qErr == nil && sn != nil {
			c.putCachedQuote(sym, sn)
		}
		return sn, qErr
	}
	em := func(secid string) (*Snapshot, error) {
		return pair(func() (*Snapshot, error) {
			raw, err := c.fetchOK(ctx, "https://push2.eastmoney.com/api/qt/stock/get?fltt=2&invt=2&secid="+url.QueryEscape(secid)+"&fields=f43,f44,f45,f46,f47,f48,f57,f58,f60,f116,f117,f162,f167,f168,f169,f170", 512<<10, emHeaders)
			if err != nil {
				return nil, fmt.Errorf("eastmoney: %w", err)
			}
			return ParseEastmoneyQuote(raw, sym)
		}, func() []Candle { return c.fetchEastmoneyKlines(ctx, secid, period, days) })
	}
	fund := func(code string) (*Snapshot, error) {
		return pair(func() (*Snapshot, error) {
			raw, err := c.fetchOK(ctx, "https://fundgz.1234567.com.cn/js/"+url.PathEscape(code)+".js", 128<<10, nil)
			if err != nil {
				return nil, fmt.Errorf("fund %s: %w", code, err)
			}
			return ParseTiantianFund(string(raw), code)
		}, func() (cds []Candle) {
			res, _ := c.fetchGJSON(ctx, fmt.Sprintf("https://api.fund.eastmoney.com/f10/lsjz?fundCode=%s&pageIndex=1&pageSize=%d", url.QueryEscape(code), min(max(days, 20), 100)), "Data.LSJZList", 1<<20, fundHeaders)
			items := res.Array()
			for i := len(items) - 1; i >= 0; i-- {
				if v := gf(items[i], "DWJZ"); v > 0 {
					cds = append(cds, Candle{items[i].Get("FSRQ").String(), v, v, v, v, 0})
				}
			}
			return cds
		})
	}

	switch pfx, rest, _ := strings.Cut(sym, ":"); pfx {
	case "crypto":
		return pair(func() (*Snapshot, error) { return c.fetchCryptoQuote(ctx, rest, withFunding) }, func() []Candle { return c.fetchCryptoKlines(ctx, rest, period, days) })
	case "fx":
		return c.FetchFXQuote(ctx, rest)
	case "em":
		sn, qErr := em(rest)
		if p := emFXFallback[strings.ToUpper(strings.TrimSpace(rest))]; qErr != nil && p != "" {
			if fsn, ferr := c.FetchFXQuote(ctx, p); ferr == nil {
				return fsn, nil
			}
		}
		return sn, qErr
	case "fund":
		return fund(rest)
	default:
		secid := ToEastmoneySecID(sym)
		sn, qErr := pair(func() (*Snapshot, error) {
			batch, err := c.FetchTencentBatch(ctx, []string{sym})
			if err != nil || batch[sym] == nil {
				return nil, cmp.Or(err, fmt.Errorf("quote: no market data returned for %q", sym))
			}
			return batch[sym], nil
		}, func() []Candle { return c.FetchTencentKlines(ctx, sym, period, days) })
		if qErr != nil || sn == nil {
			if secid != "" {
				if sn2, e2 := em(secid); e2 == nil {
					return sn2, nil
				}
			}
			if code := strings.TrimSpace(raw); len(code) == 6 && isAllDigits(code) {
				if sn3, e3 := fund(code); e3 == nil {
					return sn3, nil
				}
			}
			return nil, qErr
		}
		if withKlines && KlineNeedsFallback(sn.Candles, days) {
			c.FillKlineFallbacks(ctx, sym, secid, sn, period, days)
		}
		return sn, nil
	}
}

func (c *Client) FinishTencentSnapshot(ctx context.Context, sym string, pre *Snapshot, period string, days int, withKlines bool) *Snapshot {
	sn := *pre
	if withKlines && days > 0 {
		sn.Candles = c.FetchTencentKlines(ctx, sym, period, days)
		if KlineNeedsFallback(sn.Candles, days) {
			c.FillKlineFallbacks(ctx, sym, ToEastmoneySecID(sym), &sn, period, days)
		}
	}
	return &sn
}

func (c *Client) FillKlineFallbacks(ctx context.Context, sym, secid string, sn *Snapshot, period string, days int) {
	if strings.HasPrefix(sym, "us") && strings.Contains(sn.Code, ".") && !strings.HasPrefix(sym, "us.") && "us"+sn.Code != sym {
		if alt := c.FetchTencentKlines(ctx, "us"+sn.Code, period, days); len(alt) > len(sn.Candles) {
			sn.Candles = alt
		}
	}
	if KlineNeedsFallback(sn.Candles, days) && secid != "" {
		if alt := c.fetchEastmoneyKlines(ctx, secid, period, days); len(alt) > len(sn.Candles) {
			sn.Candles = alt
		} else if strings.HasPrefix(secid, "105.") {
			if alt2 := c.fetchEastmoneyKlines(ctx, "106."+secid[4:], period, days); len(alt2) > len(sn.Candles) {
				sn.Candles = alt2
			}
		}
	}
}

// --- Tencent, Eastmoney, Fund & Crypto Parsers ---

func (c *Client) FetchTencentBatch(ctx context.Context, syms []string) (map[string]*Snapshot, error) {
	if len(syms) == 0 {
		return nil, nil
	}
	res := make(map[string]*Snapshot, len(syms))
	var firstErr error
	for chunk := range slices.Chunk(syms, 50) {
		raw, err := c.fetchOK(ctx, "https://qt.gtimg.cn/q="+url.QueryEscape(strings.Join(chunk, ",")), 1<<20, nil)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		dec, derr := io.ReadAll(transform.NewReader(bytes.NewReader(raw), simplifiedchinese.GBK.NewDecoder()))
		for line := range strings.SplitSeq(pick(derr == nil, string(dec), string(raw)), ";") {
			line = strings.TrimSpace(line)
			if eq := strings.IndexByte(line, '='); eq > 2 && strings.HasPrefix(line, "v_") {
				if sn := ParseTencentQuoteDetail(line, line[2:eq]); sn != nil {
					res[line[2:eq]] = sn
				}
			}
		}
	}
	if len(res) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return res, nil
}

func ParseTencentQuoteDetail(raw, sym string) *Snapshot {
	f := strings.Split(quotedSlice(raw), "~")
	if len(f) < 35 {
		return nil
	}
	field := func(i int) string { return pick(i < len(f), strings.TrimSpace(f[min(i, len(f)-1)]), "") }
	price, prev := ParseFloatSafe(f[3]), ParseFloatSafe(f[4])
	if price == 0 && prev == 0 {
		return nil
	}
	ts := field(30)
	if len(ts) == 14 && isAllDigits(ts) {
		ts = ts[0:4] + "-" + ts[4:6] + "-" + ts[6:8] + " " + ts[8:10] + ":" + ts[10:12]
	}
	sn := &Snapshot{
		Symbol: sym, Name: strings.TrimSpace(f[1]), Code: strings.TrimSpace(f[2]), Market: InferMarket(sym),
		Price: cmp.Or(price, prev), PrevClose: prev, Open: ParseFloatSafe(f[5]), Change: ParseFloatSafe(f[31]),
		ChangePct: ParseFloatSafe(f[32]), High: ParseFloatSafe(f[33]), Low: ParseFloatSafe(f[34]), Timestamp: ts, PE: CleanNonZero(field(39)),
	}
	vol, amt := ParseFloatSafe(field(6)), ParseFloatSafe(field(37))
	volStr := func(u string) string { return pick(vol > 0, FormatCompactVol(vol)+u, "") }
	if f[0] == "100" || f[0] == "200" {
		sn.High52W, sn.Low52W = CleanNonZero(field(48)), CleanNonZero(field(49))
	}
	switch f[0] {
	case "1", "51":
		sn.Market, sn.Volume = "cn", volStr("手")
		sn.Turnover = pick(amt >= 1e4, FormatCNScale(amt*1e4, "", "元"), pick(amt > 0, fmt.Sprintf("%.0f万元", amt), ""))
		sn.TurnoverRate, sn.PB = withAffix(field(38), "", "%"), CleanNonZero(field(46))
		sn.FloatMktCap, sn.TotalMktCap, sn.ExtraNote = FormatMktCapYi(field(44), "", ""), FormatMktCapYi(field(45), "", ""), withAffix(field(49), "量比=", "")
	case "100":
		sn.Market, sn.Volume, sn.Turnover = "hk", volStr("股"), FormatCNScale(amt, "", "港元")
		sn.FloatMktCap, sn.TotalMktCap = FormatMktCapYi(field(44), "", "HKD"), FormatMktCapYi(field(45), "", "HKD")
	case "200":
		isIdx := strings.HasPrefix(sym, "us.") || strings.HasPrefix(sn.Code, ".")
		sn.Market, sn.Volume, sn.Turnover = "us", volStr(pick(isIdx, "", "股")), pick(isIdx, "", FormatCNScale(amt, "$", ""))
		sn.TurnoverRate, sn.TotalMktCap = withAffix(field(38), "", "%"), FormatMktCapYi(field(45), "$", "")
	}
	sn.Status = MarketStatusLabel(sn.Market, time.Now())
	return sn
}

func ParseTencentQuote(raw string) (string, string) {
	sn := ParseTencentQuoteDetail(raw, "")
	if sn == nil {
		return "", ""
	}
	return fmt.Sprintf("%s (%s): Price=%s | Change=%+.2f%% | Open=%s | PrevClose=%s | High=%s | Low=%s",
		sn.Name, sn.Code, FormatNum(sn.Price), sn.ChangePct, FormatNum(sn.Open), FormatNum(sn.PrevClose), FormatNum(sn.High), FormatNum(sn.Low)), sn.Code
}

func (c *Client) FetchTencentKlines(ctx context.Context, klSym, period string, days int) []Candle {
	raw, err := c.fetchOK(ctx, fmt.Sprintf("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=%s,%s,,,%d,qfq", url.QueryEscape(klSym), period, days), 4<<20, nil)
	if err != nil {
		return nil
	}
	return ParseTencentKlineCandles(raw, klSym, period)
}

func ParseTencentKlineCandles(raw []byte, sym, period string) []Candle {
	data := gjson.GetBytes(raw, "data")
	stock := data.Map()[sym]
	if !stock.Exists() {
		data.ForEach(func(_, v gjson.Result) bool { stock = v; return false })
	}
	for _, k := range [4]string{"qfq" + period, period, "qfqday", "day"} {
		if bars := stock.Get(k).Array(); len(bars) > 0 {
			cds := make([]Candle, 0, len(bars))
			for _, bar := range bars {
				if c := bar.Array(); len(c) >= 6 {
					if o, cl := gfloat(c[1]), gfloat(c[2]); o > 0 || cl > 0 {
						cds = append(cds, Candle{c[0].String(), o, gfloat(c[3]), gfloat(c[4]), cl, gfloat(c[5])})
					}
				}
			}
			return cds
		}
	}
	return nil
}

func ParseTencentKline(raw []byte, sym string) []string {
	cds := ParseTencentKlineCandles(raw, sym, "day")
	lines := make([]string, len(cds))
	for i, cd := range cds {
		lines[i] = fmt.Sprintf("%s | O:%.3f C:%.3f H:%.3f L:%.3f V:%.0f", cd.Label, cd.Open, cd.Close, cd.High, cd.Low, cd.Volume)
	}
	return lines
}

func ToEastmoneySecID(sym string) string {
	if id, ok := eastmoneyIndexSecIDs[sym]; ok {
		return id
	}
	switch {
	case IsCNSym(sym):
		return pick(sym[:2] == "sh", "1.", "0.") + sym[2:]
	case strings.HasPrefix(sym, "hk") && len(sym) == 7 && isAllDigits(sym[2:]):
		return "116." + sym[2:]
	case strings.HasPrefix(sym, "us") && len(sym) > 2:
		return "105." + strings.ToUpper(sym[2:])
	default:
		return ""
	}
}

func ParseEastmoneyQuote(raw []byte, displaySym string) (*Snapshot, error) {
	d := gjson.GetBytes(raw, "data")
	prev, price := gf(d, "f60"), cmp.Or(gf(d, "f43"), gf(d, "f60"))
	if !d.IsObject() || price == 0 {
		return nil, fmt.Errorf("eastmoney: no quote for %s", displaySym)
	}
	mkt, now := InferMarket(displaySym), time.Now()
	fv := func(k, f string, div float64, neg bool) string {
		if v := gf(d, k); v > 0 || (neg && v != 0) {
			return fmt.Sprintf(f, v/div)
		}
		return ""
	}
	return &Snapshot{
		Symbol: displaySym, Name: d.Get("f58").String(), Code: d.Get("f57").String(), Market: mkt,
		Price: price, High: gf(d, "f44"), Low: gf(d, "f45"), Open: gf(d, "f46"), PrevClose: prev,
		Change: gf(d, "f169"), ChangePct: gf(d, "f170"), Volume: pick(gf(d, "f47") > 0, FormatCompactVol(gf(d, "f47")), ""),
		Turnover: FormatCNScale(gf(d, "f48"), "", ""), PE: fv("f162", "%.2f", 1, true), PB: fv("f167", "%.2f", 1, true),
		TurnoverRate: fv("f168", "%.2f%%", 1, false), TotalMktCap: FormatCNScale(gf(d, "f116"), "", ""),
		Timestamp: now.Format("2006-01-02 15:04"), Status: MarketStatusLabel(mkt, now),
	}, nil
}

func (c *Client) fetchEastmoneyKlines(ctx context.Context, secid, period string, days int) []Candle {
	u := fmt.Sprintf("https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=%s&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56&klt=%s&fqt=1&lmt=%d&end=20500101",
		url.QueryEscape(secid), [3]string{"101", "102", "103"}[periodIndex[period]], days)
	raw, err := c.fetchOK(ctx, u, 2<<20, emHeaders)
	if err != nil {
		return nil
	}
	return ParseEastmoneyKlines(raw)
}

func ParseEastmoneyKlines(raw []byte) (cds []Candle) {
	for _, r := range gjson.GetBytes(raw, "data.klines").Array() {
		if p := strings.Split(r.String(), ","); len(p) >= 6 {
			if o, cl := ParseFloatSafe(p[1]), ParseFloatSafe(p[2]); o > 0 || cl > 0 {
				cds = append(cds, Candle{p[0], o, ParseFloatSafe(p[3]), ParseFloatSafe(p[4]), cl, ParseFloatSafe(p[5])})
			}
		}
	}
	return cds
}

func ParseTiantianFund(raw, code string) (*Snapshot, error) {
	obj := util.ExtractJSONObject(raw)
	if !strings.HasPrefix(obj, "{") || !gjson.Valid(obj) {
		return nil, fmt.Errorf("fund %s: invalid response", code)
	}
	d := gjson.Parse(obj)
	nav, est := gf(d, "dwjz"), cmp.Or(gf(d, "gsz"), gf(d, "dwjz"))
	if est == 0 {
		return nil, fmt.Errorf("fund %s: no valuation data", code)
	}
	return &Snapshot{
		Symbol: "fund:" + code, Name: d.Get("name").String(), Code: d.Get("fundcode").String(), Market: "fund",
		Price: est, PrevClose: nav, Change: est - nav, ChangePct: gf(d, "gszzl"),
		Timestamp: d.Get("gztime").String(), Status: "场外基金实时估值",
		ExtraNote: fmt.Sprintf("最新净值=%s (%s)", d.Get("dwjz").String(), d.Get("jzrq").String()),
	}, nil
}

func newCryptoSnapshot(base, code string, last, prev, high, low, chg, pct, baseVol, quoteVol float64) *Snapshot {
	if last <= 0 {
		return nil
	}
	if prev == 0 && 1+pct/100 > 0 {
		prev = last / (1 + pct/100)
	}
	if chg == 0 && prev > 0 {
		chg = last - prev
	}
	if pct == 0 && prev > 0 {
		pct = chg / prev * 100
	}
	return &Snapshot{
		Symbol: "crypto:" + base, Name: base + "/USDT", Code: code, Market: "crypto",
		Price: last, PrevClose: prev, Open: prev, High: high, Low: low, Change: chg, ChangePct: pct,
		Volume: FormatCompactVol(baseVol) + " " + base, Turnover: FormatCNScale(quoteVol, "$", "(24h)"),
		Timestamp: time.Now().Format("2006-01-02 15:04"), Status: "24/7交易中",
	}
}

func ParseGateIOTicker(raw []byte, base string) *Snapshot {
	d := gjson.GetBytes(raw, "0")
	return newCryptoSnapshot(base, base+"_USDT", gf(d, "last"), 0, gf(d, "high_24h"), gf(d, "low_24h"), 0, gf(d, "change_percentage"), gf(d, "base_volume"), gf(d, "quote_volume"))
}
func ParseOKXTicker(raw []byte, base string) *Snapshot {
	if gjson.GetBytes(raw, "code").String() != "0" {
		return nil
	}
	d := gjson.GetBytes(raw, "data.0")
	return newCryptoSnapshot(base, base+"-USDT", gf(d, "last"), gf(d, "open24h"), gf(d, "high24h"), gf(d, "low24h"), 0, 0, gf(d, "vol24h"), gf(d, "volCcy24h"))
}
func ParseBinanceTicker(raw []byte, base string) *Snapshot {
	d := gjson.ParseBytes(raw)
	return newCryptoSnapshot(base, base+"USDT", gf(d, "lastPrice"), gf(d, "openPrice"), gf(d, "highPrice"), gf(d, "lowPrice"), gf(d, "priceChange"), gf(d, "priceChangePercent"), gf(d, "volume"), gf(d, "quoteVolume"))
}

func parseColumnarKlines(raw []byte, spec klineCols) ([]Candle, error) {
	if !gjson.ValidBytes(raw) {
		return nil, errors.New("invalid kline json")
	}
	arr := gjson.ParseBytes(raw)
	if spec.path != "" {
		arr = arr.Get(spec.path)
	}
	rows := arr.Array()
	cds := make([]Candle, 0, len(rows))
	for _, r := range rows {
		if cols := r.Array(); len(cols) >= 6 {
			vol := pick(spec.v < len(cols), gfloat(cols[min(spec.v, len(cols)-1)]), 0.0)
			ts := pick(spec.tsInSec, cols[0].Int(), cols[0].Int()/1000)
			cds = append(cds, Candle{time.Unix(ts, 0).Format("2006-01-02"), gfloat(cols[spec.o]), gfloat(cols[spec.h]), gfloat(cols[spec.l]), gfloat(cols[spec.c]), vol})
		}
	}
	if spec.reverseOrder {
		slices.Reverse(cds)
	}
	return cds, nil
}
func ParseGateIOKlines(raw []byte) ([]Candle, error) { return parseColumnarKlines(raw, gateKlineCols) }

func (c *Client) fetchMirror(ctx context.Context, timeout time.Duration, u string, maxBytes int64) ([]byte, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return c.fetchOK(ctx, u, maxBytes, nil)
}

func (c *Client) cryptoMirrorOrder() []int {
	n := len(cryptoMirrors)
	start := int(c.cryptoPrefIdx.Load()) % n
	nowNs := time.Now().UnixNano()
	var ready, cooled []int
	for step := range n {
		mi := (start + step) % n
		if mi < len(c.cryptoCooldown) && c.cryptoCooldown[mi].Load() > nowNs {
			cooled = append(cooled, mi)
		} else {
			ready = append(ready, mi)
		}
	}
	return append(ready, cooled...)
}

func (c *Client) fetchCryptoQuote(ctx context.Context, base string, withFunding bool) (*Snapshot, error) {
	base = strings.ToUpper(strings.TrimSpace(base))
	esc := url.QueryEscape(base)
	var lastErr error
	for _, mi := range c.cryptoMirrorOrder() {
		m := cryptoMirrors[mi]
		raw, err := c.fetchMirror(ctx, m.timeout, fmt.Sprintf(m.tickerFmt, esc), 256<<10)
		if err != nil {
			lastErr = err
			if mi < len(c.cryptoCooldown) {
				c.cryptoCooldown[mi].Store(time.Now().Add(60 * time.Second).UnixNano())
			}
			continue
		}
		if sn := m.parseTicker(raw, base); sn != nil {
			c.cryptoPrefIdx.Store(int32(mi))
			if mi < len(c.cryptoCooldown) {
				c.cryptoCooldown[mi].Store(0)
			}
			if m.isOKX && withFunding {
				frRaw, _ := c.fetchMirror(ctx, 3*time.Second, "https://www.okx.com/api/v5/public/funding-rate?instId="+esc+"-USDT-SWAP", 64<<10)
				if fr := gjson.GetBytes(frRaw, "data.0.fundingRate"); fr.Exists() {
					sn.FundingRate = fmt.Sprintf("%+.4f%%/8h", gfloat(fr)*100)
				}
			}
			return sn, nil
		}
	}
	return nil, cmp.Or(lastErr, fmt.Errorf("crypto quote %s: empty response", base))
}

func (c *Client) fetchCryptoKlines(ctx context.Context, base, period string, days int) []Candle {
	esc, pi := url.QueryEscape(base), periodIndex[period]
	for _, mi := range c.cryptoMirrorOrder() {
		m := cryptoMirrors[mi]
		raw, err := c.fetchMirror(ctx, m.timeout, fmt.Sprintf(m.klineFmt, esc, m.intervals[pi], pick(m.maxLimit > 0, min(days, m.maxLimit), days)), 1<<20)
		if err != nil {
			if mi < len(c.cryptoCooldown) {
				c.cryptoCooldown[mi].Store(time.Now().Add(60 * time.Second).UnixNano())
			}
			continue
		}
		if cds, err := parseColumnarKlines(raw, m.klineSpec); err == nil && len(cds) > 0 {
			c.cryptoPrefIdx.Store(int32(mi))
			if mi < len(c.cryptoCooldown) {
				c.cryptoCooldown[mi].Store(0)
			}
			return cds
		}
	}
	return nil
}

// --- Report Formatters ---

func FormatValuationMeta(sn *Snapshot, full bool) string {
	kvs := [][2]string{{"量=", sn.Volume}, {"额=", sn.Turnover}, {"换手=", sn.TurnoverRate}, {"PE=", sn.PE}, {"PB=", sn.PB}, {"总市值=", sn.TotalMktCap}, {"资金费率=", sn.FundingRate}, {"", sn.ExtraNote}}
	if !full {
		kvs = kvs[3:6]
	}
	var meta []string
	for _, kv := range kvs {
		if kv[1] != "" {
			meta = append(meta, kv[0]+kv[1])
		}
	}
	if sn.High52W != "" && sn.Low52W != "" {
		meta = append(meta, fmt.Sprintf("52周=%s~%s", sn.Low52W, sn.High52W))
	}
	return strings.Join(meta, " | ")
}

func FormatSnapshotReport(sn *Snapshot, period string, includeKlineTable bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s (%s) [%s %s]: 现价=%s | 涨跌=%+.2f (%+.2f%%) | 开=%s 昨收=%s 高=%s 低=%s",
		sn.Name, sn.Symbol, sn.Status, sn.Timestamp, FormatNum(sn.Price), sn.Change, sn.ChangePct,
		FormatNum(sn.Open), FormatNum(sn.PrevClose), FormatNum(sn.High), FormatNum(sn.Low))
	if meta := FormatValuationMeta(sn, true); meta != "" {
		b.WriteString("\n估值与盘口: " + meta)
	}
	if tech := ComputeTechSummary(sn.Candles); tech != "" {
		b.WriteString("\n量化摘要(" + PeriodLabelCN(period) + "): " + tech)
	}
	if includeKlineTable && len(sn.Candles) > 0 {
		start := max(len(sn.Candles)-15, 0)
		fmt.Fprintf(&b, "\n近期%sK线(共拉取%d根，展示最近%d根):\n", PeriodLabelCN(period), len(sn.Candles), len(sn.Candles)-start)
		for _, cd := range sn.Candles[start:] {
			fmt.Fprintf(&b, "%s | O:%s C:%s H:%s L:%s V:%s\n", cd.Label, FormatNum(cd.Open), FormatNum(cd.Close), FormatNum(cd.High), FormatNum(cd.Low), FormatCompactVol(cd.Volume))
		}
	}
	return strings.TrimSpace(b.String())
}

// --- Market Pulse, News, Fundamentals & Spot FX ---

// FetchMarketPulse returns a multi-market pulse snapshot (indices, CN breadth, top/bottom sectors, southbound flow).
func (c *Client) FetchMarketPulse(ctx context.Context) (string, error) {
	c.cacheMu.Lock()
	if c.pulseCached != "" && time.Now().Before(c.pulseExpiresAt) {
		out := c.pulseCached
		c.cacheMu.Unlock()
		return out, nil
	}
	c.cacheMu.Unlock()
	ch := c.pulseSF.DoChan("pulse", func() (any, error) {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		return c.fetchMarketPulseUncached(fctx)
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return "", r.Err
		}
		return r.Val.(string), nil
	}
}

func (c *Client) fetchMarketPulseUncached(ctx context.Context) (string, error) {
	var sec [4]string
	em := func(q, p string) gjson.Result {
		r, _ := c.fetchGJSON(ctx, "https://push2.eastmoney.com/api/qt/"+q, p, 256<<10, emHeaders)
		return r
	}
	setSec := func(i int, hdr string, lines []string) {
		if len(lines) > 0 {
			sec[i] = hdr + "\n" + strings.Join(lines, "\n")
		}
	}
	util.RunParallel(
		func() {
			syms := []string{"sh000001", "sz399001", "sz399006", "sh000688", "sh000300", "hkHSI", "hkHSTECH", "us.INX", "us.NDX", "us.DJI"}
			batch, _ := c.FetchTencentBatch(ctx, syms)
			var lines []string
			for _, s := range syms {
				if sn := batch[s]; sn != nil {
					lines = append(lines, fmt.Sprintf("- %s: %s (%+.2f%%)", sn.Name, FormatNum(sn.Price), sn.ChangePct))
				}
			}
			setSec(0, "【主要指数】", lines)
		},
		func() {
			var up, down, flat int
			var amt float64
			em("ulist.np/get?fltt=2&fields=f12,f14,f2,f3,f6,f104,f105,f106&secids=1.000001,0.399001", "data.diff").ForEach(func(_, it gjson.Result) bool {
				up, down, flat, amt = up+int(it.Get("f104").Int()), down+int(it.Get("f105").Int()), flat+int(it.Get("f106").Int()), amt+gf(it, "f6")
				return true
			})
			if up+down > 0 || amt > 0 {
				sec[1] = fmt.Sprintf("【A股盘面广度】上涨 %d 家 | 下跌 %d 家 | 平盘 %d 家 | 沪深两市成交额约 %.0f 亿元", up, down, flat, amt/1e8)
			}
		},
		func() {
			var leadLines [2]string
			util.RunParallel(
				func() {
					var out []string
					em("clist/get?pn=1&pz=5&po=1&np=1&fltt=2&invt=2&fid=f3&fs=m:90+t:2+f:!50&fields=f14,f3,f128", "data.diff").ForEach(func(_, d gjson.Result) bool {
						lead := strings.TrimSpace(d.Get("f128").String())
						out = append(out, fmt.Sprintf("%s(%+.2f%%%s)", d.Get("f14").String(), gf(d, "f3"), pick(lead != "" && lead != "-", ", 领涨:"+lead, "")))
						return true
					})
					if len(out) > 0 {
						leadLines[0] = "领涨行业: " + strings.Join(out, "、")
					}
				},
				func() {
					var out []string
					em("clist/get?pn=1&pz=5&po=0&np=1&fltt=2&invt=2&fid=f3&fs=m:90+t:2+f:!50&fields=f14,f3,f128", "data.diff").ForEach(func(_, d gjson.Result) bool {
						lead := strings.TrimSpace(d.Get("f128").String())
						out = append(out, fmt.Sprintf("%s(%+.2f%%%s)", d.Get("f14").String(), gf(d, "f3"), pick(lead != "" && lead != "-", ", 领涨:"+lead, "")))
						return true
					})
					if len(out) > 0 {
						leadLines[1] = "领跌行业: " + strings.Join(out, "、")
					}
				},
			)
			lines := slices.DeleteFunc(leadLines[:], func(s string) bool { return s == "" })
			setSec(2, "【A股行业板块】", lines)
		},
		func() {
			d := em("kamt/get?fields1=f1,f2,f3,f4&fields2=f51,f52,f54,f56,f62,f63,f65,f67", "data")
			if south := (gf(d, "sh2hk.dayNetAmtIn") + gf(d, "sz2hk.dayNetAmtIn")) / 1e4; south != 0 {
				sec[3] = fmt.Sprintf("【港股通南向资金】当日净流入约 %+.2f 亿元", south)
			}
		},
	)
	sections := slices.DeleteFunc(sec[:], func(s string) bool { return s == "" })
	if len(sections) == 0 {
		return "", errors.New("quote(mode=market): market pulse data temporarily unavailable")
	}
	out := fmt.Sprintf("市场全景快照 (%s)\n\n%s", time.Now().Format("2006-01-02 15:04"), strings.Join(sections, "\n\n"))
	c.cacheMu.Lock()
	c.pulseCached, c.pulseExpiresAt = out, time.Now().Add(30*time.Second)
	c.cacheMu.Unlock()
	return out, nil
}

// FetchFinanceNewsItems pulls recent Cailianpress (with Eastmoney fallback) realtime finance telegraph items.
func (c *Client) FetchFinanceNewsItems(ctx context.Context) ([]NewsItem, error) {
	c.cacheMu.Lock()
	if len(c.newsCached) > 0 && time.Now().Before(c.newsExpiresAt) {
		out := slices.Clone(c.newsCached)
		c.cacheMu.Unlock()
		return out, nil
	}
	c.cacheMu.Unlock()
	ch := c.newsSF.DoChan("news", func() (any, error) {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		var items []NewsItem
		pull := func(u, ref, path string, parse func(gjson.Result) NewsItem) {
			res, _ := c.fetchGJSON(fctx, u, path, 1<<20, map[string]string{"Referer": ref})
			res.ForEach(func(_, r gjson.Result) bool { items = append(items, parse(r)); return true })
		}
		pull("https://www.cls.cn/nodeapi/telegraphList?app=CailianpressWeb&os=web&sv=7.7.5&rn=20", "https://www.cls.cn/telegraph", "data.roll_data", func(r gjson.Result) NewsItem {
			lvl := r.Get("level").String()
			return NewsItem{time.Unix(r.Get("ctime").Int(), 0).Format("01-02 15:04"), strings.TrimSpace(r.Get("title").String()), strings.TrimSpace(r.Get("content").String()), lvl == "A" || lvl == "B"}
		})
		if len(items) == 0 {
			pull("https://np-listapi.eastmoney.com/comm/web/getFastNewsList?client=web&biz=web_724&fastColumn=102&sortEnd=&pageSize=20&req_trace=1", "https://kuaixun.eastmoney.com/", "data.fastNewsList", func(r gjson.Result) NewsItem {
				return NewsItem{r.Get("showTime").String(), strings.TrimSpace(r.Get("title").String()), strings.TrimSpace(r.Get("summary").String()), false}
			})
		}
		if len(items) == 0 {
			return nil, errors.New("quote(mode=news): realtime finance telegraph temporarily unavailable")
		}
		c.cacheMu.Lock()
		c.newsCached, c.newsExpiresAt = slices.Clone(items), time.Now().Add(30*time.Second)
		c.cacheMu.Unlock()
		return items, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		return slices.Clone(r.Val.([]NewsItem)), nil
	}
}

// FetchFinanceNews formats realtime finance telegraph lines filtered by optional keyword.
func (c *Client) FetchFinanceNews(ctx context.Context, keyword string) (string, error) {
	items, err := c.FetchFinanceNewsItems(ctx)
	if err != nil {
		return "", err
	}
	kwLow := strings.ToLower(strings.TrimSpace(keyword))
	var lines []string
	for _, it := range items {
		text := cmp.Or(it.Content, it.Title)
		if kwLow != "" && !strings.Contains(strings.ToLower(it.Title+" "+text), kwLow) {
			continue
		}
		if lines = append(lines, fmt.Sprintf("- [%s] %s%s", it.Timestamp, pick(it.Important, "[重点] ", ""), util.ClipRunes(text, 180))); len(lines) >= 12 {
			break
		}
	}
	if len(lines) == 0 {
		return fmt.Sprintf("最近 20 条实时财经电报中未命中关键词 %q。", keyword), nil
	}
	return pick(kwLow != "", fmt.Sprintf("实时财经快讯 (筛选: %s):", keyword), "实时财经快讯:") + "\n" + strings.Join(lines, "\n"), nil
}

// FetchFundamentals retrieves recent 4-period F10 earnings indicators for 1-3 CN/HK/US symbols.
func (c *Client) FetchFundamentals(ctx context.Context, rawSym string) (string, error) {
	rawList := SplitSymbols(rawSym)
	if len(rawList) == 0 {
		return "", errors.New("quote(mode=fundamentals): symbol is required")
	}
	if len(rawList) > 3 {
		rawList = rawList[:3]
	}
	resSyms := make([]string, len(rawList))
	resErrList := make([]error, len(rawList))
	var rwg sync.WaitGroup
	for i, r := range rawList {
		rwg.Go(func() { resSyms[i], resErrList[i] = c.ResolveSymbol(ctx, r) })
	}
	rwg.Wait()
	resolved := make([]string, 0, len(rawList))
	seen := make(map[string]struct{}, len(rawList))
	var resolveErrs []string
	for i, r := range rawList {
		if resErrList[i] != nil {
			resolveErrs = append(resolveErrs, fmt.Sprintf("%s: %v", r, resErrList[i]))
			continue
		}
		sym := resSyms[i]
		if _, dup := seen[sym]; dup {
			continue
		}
		seen[sym] = struct{}{}
		resolved = append(resolved, sym)
	}
	if len(resolved) == 0 {
		return "", fmt.Errorf("quote(mode=fundamentals): %s", strings.Join(resolveErrs, "; "))
	}
	if len(resolved) == 1 {
		out, err := c.fetchSingleFundamentals(ctx, resolved[0], nil)
		if err != nil {
			return "", err
		}
		if len(resolveErrs) > 0 {
			out += "\n\n(部分标的解析失败: " + strings.Join(resolveErrs, "; ") + ")"
		}
		return out, nil
	}
	// Pre-fetch all Tencent quotes in one batched HTTP call before parallel F10 fetches.
	preQuotes := c.FetchBatch(ctx, resolved)
	sections := make([]string, len(resolved))
	errs := make([]error, len(resolved))
	var wg sync.WaitGroup
	for i, sym := range resolved {
		wg.Go(func() { sections[i], errs[i] = c.fetchSingleFundamentals(ctx, sym, preQuotes[sym]) })
	}
	wg.Wait()
	var okParts []string
	for i, sym := range resolved {
		if errs[i] == nil && sections[i] != "" {
			okParts = append(okParts, sections[i])
		} else if errs[i] != nil {
			resolveErrs = append(resolveErrs, fmt.Sprintf("%s: %v", sym, errs[i]))
		}
	}
	if len(okParts) == 0 {
		return "", fmt.Errorf("quote(mode=fundamentals): %s", strings.Join(resolveErrs, "; "))
	}
	out := strings.Join(okParts, "\n\n---\n\n")
	if len(resolveErrs) > 0 {
		out += "\n\n(部分标的查询失败: " + strings.Join(resolveErrs, "; ") + ")"
	}
	return out, nil
}

func (c *Client) fetchSingleFundamentals(ctx context.Context, sym string, preSnap *Snapshot) (string, error) {
	var sp [5]string
	supportedF10 := true
	switch {
	case IsCNSym(sym):
		sp = [5]string{"RPT_LICO_FN_CPD", "REPORTDATE,TOTAL_OPERATE_INCOME,YSTZ,PARENT_NETPROFIT,SJLTZ,WEIGHTAVG_ROE,XSMLL", "REPORTDATE", sym[2:], "亿"}
	case strings.HasPrefix(sym, "hk") && len(sym) == 7 && isAllDigits(sym[2:]):
		sp = [5]string{"RPT_HKF10_FN_MAININDICATOR", "REPORT_DATE,OPERATE_INCOME,OPERATE_INCOME_YOY,HOLDER_PROFIT,HOLDER_PROFIT_YOY,ROE_AVG,GROSS_PROFIT_RATIO", "REPORT_DATE", sym[2:], "亿"}
	case strings.HasPrefix(sym, "us") && len(sym) > 2 && !strings.HasPrefix(sym, "us."):
		sp = [5]string{"RPT_USF10_FN_MAININDICATOR", "REPORT_DATE,OPERATE_INCOME,OPERATE_INCOME_YOY,PARENT_HOLDER_NETPROFIT,PARENT_HOLDER_NETPROFIT_YOY,ROE_AVG,GROSS_PROFIT_RATIO", "REPORT_DATE", strings.ToUpper(sym[2:]), "亿美元"}
	default:
		supportedF10 = false
	}
	var (
		sn   = preSnap
		qerr error
		res  gjson.Result
		err  error
	)
	if supportedF10 {
		u := fmt.Sprintf("https://datacenter.eastmoney.com/securities/api/data/v1/get?reportName=%s&columns=SECURITY_CODE,SECURITY_NAME_ABBR,%s,BASIC_EPS&filter=(SECURITY_CODE%%3D%%22%s%%22)&pageSize=4&sortColumns=%s&sortTypes=-1",
			sp[0], sp[1], url.QueryEscape(sp[3]), sp[2])
		if sn != nil {
			res, err = c.fetchGJSON(ctx, u, "result.data", 1<<20, map[string]string{"Referer": "https://emweb.securities.eastmoney.com/"})
		} else {
			util.RunParallel(
				func() { sn, qerr = c.FetchOne(ctx, sym, "day", 0, false) },
				func() {
					res, err = c.fetchGJSON(ctx, u, "result.data", 1<<20, map[string]string{"Referer": "https://emweb.securities.eastmoney.com/"})
				},
			)
		}
	} else if sn == nil {
		sn, qerr = c.FetchOne(ctx, sym, "day", 0, false)
	}
	var b strings.Builder
	if qerr == nil && sn != nil {
		fmt.Fprintf(&b, "%s (%s) 实时估值: 现价=%s (%+.2f%%)", sn.Name, sn.Symbol, FormatNum(sn.Price), sn.ChangePct)
		if meta := FormatValuationMeta(sn, false); meta != "" {
			b.WriteString(" | " + meta)
		}
		b.WriteString("\n\n")
	}
	fallback := func(note string, err error) (string, error) {
		if b.Len() > 0 {
			return strings.TrimSpace(b.String()) + "\n" + note, nil
		}
		return "", err
	}
	if !supportedF10 {
		return fallback("(该标的为指数/商品/加密资产，无公司财报F10数据)", fmt.Errorf("quote(mode=fundamentals): unsupported symbol %q for F10 fundamentals", sym))
	}
	if err != nil {
		return fallback("(财报明细暂不可用)", fmt.Errorf("fundamentals fetch failed: %w", err))
	}
	rows := res.Array()
	if len(rows) == 0 {
		return fallback("(未查到近期财报明细)", fmt.Errorf("no fundamentals returned for %s", sym))
	}
	b.WriteString("最近 4 期财报核心指标:\n")
	for _, row := range rows {
		dt := strings.TrimSpace(gFirst(row, "REPORTDATE", "REPORT_DATE").String())
		gf1 := func(ks ...string) float64 { return gfloat(gFirst(row, ks...)) }
		fmt.Fprintf(&b, "- %s | 营收=%.2f%s(同比%+.1f%%) | 归母净利=%.2f%s(同比%+.1f%%) | 毛利率=%.1f%% | ROE=%.1f%% | EPS=%.2f\n",
			dt[:min(len(dt), 10)], gf1("TOTAL_OPERATE_INCOME", "OPERATE_INCOME")/1e8, sp[4], gf1("YSTZ", "OPERATE_INCOME_YOY"),
			gf1("PARENT_NETPROFIT", "HOLDER_PROFIT", "PARENT_HOLDER_NETPROFIT")/1e8, sp[4],
			gf1("SJLTZ", "HOLDER_PROFIT_YOY", "PARENT_HOLDER_NETPROFIT_YOY"),
			gf1("XSMLL", "GROSS_PROFIT_RATIO"), gf1("WEIGHTAVG_ROE", "ROE_AVG"), gf(row, "BASIC_EPS"))
	}
	return strings.TrimSpace(b.String()), nil
}

const fxMaxStaleAge = 24 * time.Hour

func (c *Client) fetchFXTable(ctx context.Context, base string) (fxCacheEntry, error) {
	now := time.Now()
	c.fxMu.Lock()
	ent, ok := c.fxCache[base]
	fxBaseURL := c.fxBaseURL
	c.fxMu.Unlock()
	if ok && now.Before(ent.expiresAt) && len(ent.rates) > 0 {
		return ent, nil
	}
	// Use detached bounded context inside singleflight so one canceled caller never poisons waiters.
	// Return errors on upstream failure rather than silently serving expired cache so callers (e.g.
	// RateToCNYStrict) can try live secondary FX sources before falling back to bounded stale cache.
	ch := c.fxSF.DoChan(base, func() (any, error) {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		defer cancel()
		u := strings.TrimRight(cmp.Or(fxBaseURL, "https://open.er-api.com/v6/latest"), "/") + "/" + url.PathEscape(base)
		parsed, err := netutil.FetchJSON[struct {
			U string             `json:"time_last_update_utc"`
			R map[string]float64 `json:"rates"`
		}](fctx, c.httpClient(), u, 256<<10, map[string]string{"User-Agent": "fatfish-quote/1.0"})
		if err != nil || len(parsed.R) == 0 {
			return fxCacheEntry{}, fmt.Errorf("fx: fetch failed for %s: %v", base, err)
		}
		upd := strings.TrimSpace(parsed.U)
		fetched := time.Now()
		fresh := fxCacheEntry{
			rates:     parsed.R,
			updatedAt: upd[:min(len(upd), 25)],
			fetchedAt: fetched,
			expiresAt: fetched.Add(15 * time.Minute),
		}
		c.fxMu.Lock()
		if c.fxCache == nil {
			c.fxCache = make(map[string]fxCacheEntry)
		}
		c.fxCache[base] = fresh
		c.fxMu.Unlock()
		return fresh, nil
	})
	select {
	case <-ctx.Done():
		return fxCacheEntry{}, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return fxCacheEntry{}, r.Err
		}
		return r.Val.(fxCacheEntry), nil
	}
}

func (c *Client) fetchFXRateLive(ctx context.Context, base, quote string) (float64, string, error) {
	var firstErr error
	if usdEnt, err := c.fetchFXTable(ctx, "USD"); err == nil {
		rb, rq := usdEnt.rates[base], usdEnt.rates[quote]
		if base == "USD" {
			rb = 1.0
		}
		if quote == "USD" {
			rq = 1.0
		}
		if rb > 0 && rq > 0 {
			return rq / rb, usdEnt.updatedAt, nil
		}
	} else {
		firstErr = err
	}
	ent, err := c.fetchFXTable(ctx, base)
	if err != nil {
		return 0, "", cmp.Or(err, firstErr)
	}
	rate := ent.rates[quote]
	if rate <= 0 {
		return 0, "", fmt.Errorf("fx: currency %s not available against %s", quote, base)
	}
	return rate, ent.updatedAt, nil
}

func (c *Client) staleFXRate(base, quote string, maxAge time.Duration) (float64, string, bool) {
	now := time.Now()
	withinAge := func(ent fxCacheEntry) bool {
		if len(ent.rates) == 0 {
			return false
		}
		ref := ent.fetchedAt
		if ref.IsZero() {
			ref = ent.expiresAt
		}
		return !ref.IsZero() && now.Sub(ref) <= maxAge
	}
	c.fxMu.Lock()
	defer c.fxMu.Unlock()
	if usdEnt, ok := c.fxCache["USD"]; ok && withinAge(usdEnt) {
		rb, rq := usdEnt.rates[base], usdEnt.rates[quote]
		if base == "USD" {
			rb = 1.0
		}
		if quote == "USD" {
			rq = 1.0
		}
		if rb > 0 && rq > 0 {
			return rq / rb, usdEnt.updatedAt, true
		}
	}
	if ent, ok := c.fxCache[base]; ok && withinAge(ent) {
		if r := ent.rates[quote]; r > 0 {
			return r, ent.updatedAt, true
		}
	}
	return 0, "", false
}

// FetchFXQuote returns a reference FX pair snapshot (e.g. "USDCNY", "JPYCNY").
func (c *Client) FetchFXQuote(ctx context.Context, pair string) (*Snapshot, error) {
	clean := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(pair), "/", ""))
	if len(clean) != 6 || !isASCIIPred(clean, isASCIIAlpha) || clean[:3] == clean[3:] {
		return nil, fmt.Errorf("fx: invalid currency pair %q", pair)
	}
	base, quote, now := clean[:3], clean[3:], time.Now()
	rate, updatedAt, err := c.fetchFXRateLive(ctx, base, quote)
	if err != nil || rate <= 0 {
		if sRate, sUpd, ok := c.staleFXRate(base, quote, fxMaxStaleAge); ok && sRate > 0 {
			rate, updatedAt = sRate, sUpd
		} else {
			return nil, cmp.Or(err, fmt.Errorf("fx: currency %s not available against %s", quote, base))
		}
	}
	mult, prec := pick(rate < 0.01, 1000.0, pick(rate < 0.2, 100.0, 1.0)), pick(rate < 0.2, "%.2f", "%.4f")
	return &Snapshot{
		Symbol: "fx:" + clean, Name: cmp.Or(fxCurrencyNamesZH[base], base) + "兑" + cmp.Or(fxCurrencyNamesZH[quote], quote),
		Code: base + "/" + quote, Market: "fx", Price: rate, PrevClose: rate,
		Timestamp: cmp.Or(updatedAt, now.Format("2006-01-02 15:04")), Status: "参考汇率",
		ExtraNote: fmt.Sprintf("%.0f %s ≈ "+prec+" %s | 1 %s ≈ "+prec+" %s", mult, base, rate*mult, quote, quote, 1/rate, base),
	}, nil
}

// RateToCNYStrict returns how many CNY correspond to 1 unit of currency together with live=true
// when backed by a fresh live FX quote (open.er-api.com or domestic Eastmoney USDCNY/USDCNH fallback),
// and live=false when falling back to bounded stale cache or static estimates so callers can avoid
// corrupting persisted ledgers.
func (c *Client) RateToCNYStrict(ctx context.Context, currency string) (float64, bool) {
	cur := strings.ToUpper(strings.TrimSpace(currency))
	if cur == "" || cur == "CNY" || cur == "CNH" {
		return 1.0, true
	}
	if cur == "USDT" {
		cur = "USD"
	}
	if c != nil {
		fCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if rate, _, err := c.fetchFXRateLive(fCtx, cur, "CNY"); err == nil && rate > 0 {
			return rate, true
		}
		// Domestic Eastmoney fallback for USD/HKD when open.er-api.com is transiently unreachable.
		c.fxMu.Lock()
		customFX := c.fxBaseURL != "" && !strings.Contains(c.fxBaseURL, "open.er-api.com")
		emFXBaseURL := c.emFXBaseURL
		c.fxMu.Unlock()
		if (!customFX || emFXBaseURL != "") && (cur == "USD" || cur == "HKD") {
			baseEM := cmp.Or(emFXBaseURL, "https://push2.eastmoney.com/api/qt/stock/get")
			for _, secid := range []string{"120.USDCNY", "133.USDCNH"} {
				raw, err := c.fetchOK(fCtx, baseEM+"?fltt=2&invt=2&secid="+secid+"&fields=f43,f60", 64<<10, emHeaders)
				if err != nil {
					continue
				}
				d := gjson.GetBytes(raw, "data")
				usdCNY := cmp.Or(gf(d, "f43"), gf(d, "f60"))
				if usdCNY > 4.0 && usdCNY < 12.0 {
					fetched := time.Now()
					c.fxMu.Lock()
					if c.fxCache == nil {
						c.fxCache = make(map[string]fxCacheEntry)
					}
					if existing, exists := c.fxCache["USD"]; !exists || !fetched.Before(existing.expiresAt) {
						c.fxCache["USD"] = fxCacheEntry{
							rates:     map[string]float64{"CNY": usdCNY, "HKD": 7.80},
							updatedAt: fetched.UTC().Format("Mon, 02 Jan 2006 15:04:05"),
							fetchedAt: fetched,
							expiresAt: fetched.Add(5 * time.Minute),
						}
					}
					c.fxMu.Unlock()
					if cur == "HKD" {
						return usdCNY / 7.80, true
					}
					return usdCNY, true
				}
			}
		}
		// Bounded stale cache fallback ONLY after all live FX sources fail; mark live=false.
		if sRate, _, ok := c.staleFXRate(cur, "CNY", fxMaxStaleAge); ok && sRate > 0 {
			return sRate, false
		}
	}
	if fb, ok := fallbackFXToCNY[cur]; ok {
		return fb, false
	}
	return 1.0, false
}

// RateToCNY returns how many CNY correspond to 1 unit of currency (e.g. USD->~6.80, HKD->~0.87, CNY->1.0),
// falling back to reasonable static estimates only if live FX is temporarily unreachable.
func (c *Client) RateToCNY(ctx context.Context, currency string) float64 {
	rate, _ := c.RateToCNYStrict(ctx, currency)
	return rate
}

// --- Helpers ---

func KlineNeedsFallback(cds []Candle, wantDays int) bool {
	if len(cds) == 0 {
		return true
	}
	if wantDays >= 5 && len(cds) < min(wantDays, 5) {
		return true
	}
	if len(cds) >= 2 {
		t0, e0 := time.Parse("2006-01-02", cds[len(cds)-2].Label)
		t1, e1 := time.Parse("2006-01-02", cds[len(cds)-1].Label)
		if e0 == nil && e1 == nil && t1.Sub(t0) > 180*24*time.Hour {
			return true
		}
	}
	return false
}

func PeriodLabelCN(p string) string { return [3]string{"日", "周", "月"}[periodIndex[p]] }

func quotedSlice(raw string) string {
	if s, e := strings.IndexByte(raw, '"'), strings.LastIndexByte(raw, '"'); s >= 0 && e > s {
		return raw[s+1 : e]
	}
	return ""
}
func decodeUnicodeEscapes(s string) string {
	var out string
	if strings.Contains(s, `\u`) && json.Unmarshal([]byte(`"`+strings.ReplaceAll(s, `"`, `\"`)+`"`), &out) == nil {
		return out
	}
	return s
}
func gFirst(r gjson.Result, keys ...string) gjson.Result {
	for _, k := range keys {
		if v := r.Get(k); v.Exists() && v.Type != gjson.Null && strings.TrimSpace(v.String()) != "" {
			return v
		}
	}
	return gjson.Result{}
}
func withAffix(s, prefix, suffix string) string {
	if v := CleanNonZero(s); v != "" {
		return prefix + v + suffix
	}
	return ""
}
func gfloat(r gjson.Result) float64       { return finiteOrZero(r.Float()) }
func gf(r gjson.Result, p string) float64 { return finiteOrZero(r.Get(p).Float()) }
func isASCIIPred(s string, pred func(byte) bool) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r >= 128 || !pred(byte(r)) })
}
func isASCIIAlpha(b byte) bool     { return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') }
func isASCIIAlphaNum(b byte) bool  { return isASCIIAlpha(b) || (b >= '0' && b <= '9') }
func isASCIIStockChar(b byte) bool { return isASCIIAlphaNum(b) || b == '.' || b == '-' || b == '_' }
func isAllDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}
