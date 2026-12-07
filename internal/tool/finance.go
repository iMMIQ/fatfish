package tool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/tidwall/gjson"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/transform"

	"github.com/iMMIQ/fatfish/internal/cron"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

// --- 6. quote (Pure-Go Multi-Asset Market, Indicators, Chart, Market Pulse, News & Fundamentals) ---

type QuoteArgs struct {
	Mode      string `json:"mode,omitempty" jsonschema:"enum=quote,enum=market,enum=news,enum=fundamentals,enum=search,description=Operation mode: quote (default realtime+K-line+indicators), market (A/HK/US indices+breadth+sectors+capital flow), news (realtime CLS/Eastmoney finance telegraph), fundamentals (F10 financials+valuation), search (resolve Chinese/English name to ticker)"`
	Symbol    string `json:"symbol,omitempty" jsonschema:"description=Single or comma-separated tickers or names (up to 5), e.g. 'usNVDA', 'sh600519,sz000858', '中芯国际', '510300', 'hk00700', '恒生科技', '标普500', 'BTC', '黄金', 'USDCNY', '日元', 'HKDCNY', 'THBCNY', 'EURCNY', 'fund:110011'"`
	Days      int    `json:"days,omitempty" jsonschema:"description=Number of K-line bars to fetch (default 20, max 250; use >=60 for MA60 or 250 for 1Y/YTD)"`
	Period    string `json:"period,omitempty" jsonschema:"enum=day,enum=week,enum=month,description=K-line period (default day)"`
	ChartMode string `json:"chart_mode,omitempty" jsonschema:"enum=none,enum=kline,enum=compare,description=Optional direct PNG chart output without copying OHLCV: kline (candlestick+MA+volume) or compare (normalized % return comparison for 2-5 symbols)"`
	Query     string `json:"query,omitempty" jsonschema:"description=Optional search keyword for mode=search or keyword filter for mode=news"`
}

type fxCacheEntry struct {
	rates     map[string]float64
	updatedAt string
	expiresAt time.Time
}

type QuoteTool struct {
	httpBox   *netutil.ClientBox
	renderer  *ChartRenderer
	fxBaseURL string
	fxMu      sync.Mutex
	fxCache   map[string]fxCacheEntry
}

func NewQuoteTool(allowHosts []string, renderer *ChartRenderer) *QuoteTool {
	return &QuoteTool{
		httpBox:   netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 12 * time.Second, AllowHosts: allowHosts}),
		renderer:  renderer,
		fxBaseURL: "https://open.er-api.com/v6/latest",
		fxCache:   make(map[string]fxCacheEntry),
	}
}

func (t *QuoteTool) UpdateAllowHosts(allowHosts []string) { t.httpBox.UpdateAllowHosts(allowHosts) }
func (t *QuoteTool) httpClient() *http.Client             { return t.httpBox.Get() }
func (t *QuoteTool) Name() string                         { return "quote" }
func (t *QuoteTool) ReadOnly() bool                       { return true }
func (t *QuoteTool) Description() string {
	return "Pure-Go financial intelligence tool: realtime quotes + K-lines + auto technical indicators + direct PNG K-line/comparison charts for A-share/ETF/BSE, HK, US, indices, crypto (BTC/ETH/SOL), FX (USDCNY/JPYCNY/HKDCNY/EURCNY/THBCNY/KRWCNY/GBPCNY/SGDCNY/TWDCNY/AUDCNY/DXY), commodities (gold/oil), and CN mutual funds; also supports fuzzy name search, market pulse (breadth/sectors/southbound), realtime finance news telegraph, and company F10 fundamentals."
}

var (
	emHeaders            = map[string]string{"Referer": "https://quote.eastmoney.com/"}
	fundHeaders          = map[string]string{"Referer": "https://fundf10.eastmoney.com/"}
	periodIndex          = map[string]int{"week": 1, "month": 2}
	emFXFallback         = map[string]string{"120.USDCNY": "USDCNY", "133.USDCNH": "USDCNY", "119.USDJPY": "USDJPY", "119.EURUSD": "EURUSD"}
	eastmoneyIndexSecIDs = map[string]string{
		"hkHSI": "100.HSI", "hkHSTECH": "124.HSTECH", "hkHSCEI": "100.HSCEI",
		"us.INX": "100.SPX", "us.NDX": "100.NDX", "us.IXIC": "100.IXIC", "us.DJI": "100.DJIA",
	}
)

func (t *QuoteTool) fetchOK(ctx context.Context, u string, maxBytes int64, headers map[string]string) ([]byte, error) {
	raw, _, code, err := netutil.FetchLimited(ctx, t.httpClient(), u, maxBytes, headers)
	if err == nil && (code < 200 || code >= 300) {
		return nil, fmt.Errorf("HTTP %d", code)
	}
	return raw, err
}

type quoteSnapshot struct {
	Symbol, Name, Code, Market                string // Market: "cn" | "hk" | "us" | "crypto" | "fx" | "fund"
	Price, PrevClose, Open, High, Low, Change float64
	ChangePct                                 float64
	Volume, Turnover, TurnoverRate, PE, PB    string
	TotalMktCap, FloatMktCap, High52W, Low52W string
	FundingRate, Timestamp, Status, ExtraNote string
	Candles                                   []Candle
}

func (t *QuoteTool) Execute(ctx context.Context, _ ToolContext, args QuoteArgs) (ToolResult, error) {
	wrap := func(src, out string, err error) (ToolResult, error) {
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{TextForLLM: netutil.WrapExternalData(src, out)}, nil
	}
	qFirst := cmp.Or(strings.TrimSpace(args.Query), strings.TrimSpace(args.Symbol))
	switch cmp.Or(strings.ToLower(strings.TrimSpace(args.Mode)), "quote") {
	case "market":
		out, err := t.execMarketPulse(ctx)
		return wrap("quote:market", out, err)
	case "news":
		out, err := t.execFinanceNews(ctx, qFirst)
		return wrap("quote:news", out, err)
	case "search":
		if qFirst == "" {
			return ToolResult{}, errors.New("quote(mode=search): query or symbol is required")
		}
		hits, err := t.searchSymbols(ctx, qFirst, 8)
		if err != nil {
			return ToolResult{}, err
		}
		if len(hits) == 0 {
			return ToolResult{TextForLLM: fmt.Sprintf("No matching symbols found for %q.", qFirst)}, nil
		}
		lines := []string{fmt.Sprintf("Search results for %q:", qFirst)}
		for _, h := range hits {
			lines = append(lines, fmt.Sprintf("- %s | %s (%s)", h.Symbol, h.Name, h.Market))
		}
		return wrap("quote:search", strings.Join(lines, "\n"), nil)
	case "fundamentals":
		sym := cmp.Or(strings.TrimSpace(args.Symbol), strings.TrimSpace(args.Query))
		if sym == "" {
			return ToolResult{}, errors.New("quote(mode=fundamentals): symbol is required")
		}
		out, err := t.execFundamentals(ctx, sym)
		return wrap("quote:fundamentals:"+sym, out, err)
	default:
		return t.execQuotes(ctx, args)
	}
}

func (t *QuoteTool) execQuotes(ctx context.Context, args QuoteArgs) (ToolResult, error) {
	rawList := splitSymbols(cmp.Or(strings.TrimSpace(args.Symbol), strings.TrimSpace(args.Query)))
	if len(rawList) == 0 {
		return ToolResult{}, errors.New("quote: symbol is required")
	}
	rawList = rawList[:min(len(rawList), 5)]

	p := strings.ToLower(strings.TrimSpace(args.Period))
	period := pick(p == "week" || p == "month", p, "day")
	chartMode := cmp.Or(strings.ToLower(strings.TrimSpace(args.ChartMode)), "none")
	days := min(pick(args.Days > 0, args.Days, 20), 250)
	if chartMode == "kline" || chartMode == "compare" {
		days = max(days, 30)
	}

	snaps, errs := make([]*quoteSnapshot, len(rawList)), make([]error, len(rawList))
	var wg sync.WaitGroup
	for i, raw := range rawList {
		wg.Go(func() { snaps[i], errs[i] = t.fetchOne(ctx, raw, period, days, true) })
	}
	wg.Wait()

	var okSnaps []*quoteSnapshot
	var b strings.Builder
	for i, sn := range snaps {
		if errs[i] != nil || sn == nil {
			fmt.Fprintf(&b, "[%s] Error: %v\n\n", rawList[i], errs[i])
			continue
		}
		okSnaps = append(okSnaps, sn)
		b.WriteString(formatSnapshotReport(sn, period, len(rawList) == 1) + "\n")
	}
	if len(okSnaps) == 0 {
		return ToolResult{}, fmt.Errorf("quote: failed for all symbols (%v)", errs[0])
	}

	var media []model.DirectMedia
	var captions []string
	if t.renderer != nil && chartMode == "kline" {
		for _, sn := range okSnaps {
			if len(sn.Candles) < 2 || len(media) >= 4 {
				continue
			}
			title := fmt.Sprintf("%s (%s) %s K线", sn.Name, sn.Symbol, periodLabelCN(period))
			sub := strings.TrimSpace(fmt.Sprintf("现价 %s (%+.2f%%)  %s", formatNum(sn.Price), sn.ChangePct, sn.Timestamp))
			if png, err := t.renderer.RenderKlineWithSubtitle(title, sub, sn.Candles); err == nil {
				media = append(media, model.DirectMedia{Data: png, MimeType: "image/png", Filename: "kline_" + sanitizeFilename(sn.Symbol) + ".png", Caption: title})
				captions = append(captions, title)
			}
		}
	} else if t.renderer != nil && chartMode == "compare" {
		if labels, series := alignCompareSeries(okSnaps); len(series) >= 2 && len(labels) >= 2 {
			names := make([]string, len(series))
			for i, s := range series {
				names[i] = s.Name
			}
			title := fmt.Sprintf("相对收益对比（%s）", strings.Join(names, " vs "))
			if png, err := t.renderer.RenderCompare(title, labels, series); err == nil {
				media = append(media, model.DirectMedia{Data: png, MimeType: "image/png", Filename: "compare.png", Caption: title})
				captions = append(captions, title)
			}
		}
	}
	if chartMode != "none" {
		b.WriteString(pick(len(media) > 0,
			fmt.Sprintf("\n[图表已生成: 共 %d 张 (%s)，将在你回复后自动发送到群里]\n", len(media), strings.Join(captions, "；")),
			fmt.Sprintf("\n[图表未生成: chart_mode=%s 需要足够的有效 K 线数据（compare 模式至少需要 2 个标的）]\n", chartMode)))
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData("quote:"+strings.Join(rawList, ","), strings.TrimSpace(b.String())), DirectMedia: media}, nil
}

// --- cron.PriceFetcher implementation (Zero-LLM Alert Watcher) ---

// ResolveAlertSymbol resolves a user-supplied ticker or Chinese name into a canonical symbol + market.
func (t *QuoteTool) ResolveAlertSymbol(ctx context.Context, raw string) (symbol, displayName, market string, err error) {
	sn, err := t.fetchOne(ctx, raw, "day", 0, false)
	if err != nil {
		return "", "", "", err
	}
	return sn.Symbol, sn.Name, sn.Market, nil
}

// FetchLivePrices batch-fetches current prices for alert evaluation with minimal network calls.
func (t *QuoteTool) FetchLivePrices(ctx context.Context, symbols []string) map[string]cron.PriceQuote {
	out := make(map[string]cron.PriceQuote, len(symbols))
	if len(symbols) == 0 {
		return out
	}
	var tencentSyms, otherSyms []string
	for _, s := range symbols {
		if strings.ContainsRune(s, ':') {
			otherSyms = append(otherSyms, s)
		} else {
			tencentSyms = append(tencentSyms, s)
		}
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	put := func(sym string, sn *quoteSnapshot) {
		mu.Lock()
		out[sym] = cron.PriceQuote{Symbol: sym, Name: sn.Name, Price: sn.Price, ChangePct: sn.ChangePct, Market: sn.Market, Status: sn.Status}
		mu.Unlock()
	}
	if len(tencentSyms) > 0 {
		wg.Go(func() {
			if batch, err := t.fetchTencentBatch(ctx, tencentSyms); err == nil {
				for sym, sn := range batch {
					put(sym, sn)
				}
			}
		})
	}
	for _, sym := range otherSyms {
		wg.Go(func() {
			if sn, err := t.fetchOne(ctx, sym, "day", 0, false); err == nil && sn != nil && sn.Price > 0 {
				put(sym, sn)
			}
		})
	}
	wg.Wait()
	return out
}

// --- Normalization, Classification & Fuzzy Search ---

type symbolHit struct{ Symbol, Name, Market string }

var fxCurrencyNamesZH = map[string]string{
	"CNY": "人民币", "USD": "美元", "JPY": "日元", "HKD": "港币", "EUR": "欧元",
	"GBP": "英镑", "THB": "泰铢", "KRW": "韩元", "SGD": "新加坡元", "TWD": "新台币",
	"AUD": "澳元", "CAD": "加元", "NZD": "新西兰元", "CHF": "瑞士法郎", "MYR": "马来西亚林吉特",
	"VND": "越南盾", "IDR": "印尼盾", "PHP": "菲律宾比索", "RUB": "俄罗斯卢布",
	"AED": "阿联酋迪拉姆", "MOP": "澳门元", "TRY": "土耳其里拉",
}

var tickerAliases = func() map[string]string {
	m := make(map[string]string, 160)
	for _, g := range []struct{ canon, keys string }{
		{"hkHSTECH", "hstech 恒生科技 恒生科技指数 恒科"}, {"hkHSI", "hsi 恒生指数 恒指"}, {"hkHSCEI", "hscei 国企指数 恒生国企"},
		{"sh000001", "上证 上证指数 大盘 sse sh000001"}, {"sz399001", "深证 深证成指 深成指"}, {"sz399006", "创业板 创业板指"},
		{"sh000688", "科创50 科创板"}, {"sh000300", "沪深300 csi300"}, {"sh000905", "中证500 csi500"},
		{"sh000852", "中证1000 csi1000"}, {"bj899050", "北证50 bj899050"},
		{"us.INX", "spx gspc 标普 标普500 us.inx"}, {"us.NDX", "ndx 纳指100 纳斯达克100 us.ndx"},
		{"us.IXIC", "ixic 纳指 纳斯达克 us.ixic"}, {"us.DJI", "dji djia 道指 道琼斯 us.dji"}, {"em:100.N225", "n225 日经 日经225"},
		{"crypto:BTC", "btc 比特币 大饼"}, {"crypto:ETH", "eth 以太坊 二饼"}, {"crypto:SOL", "sol solana"},
		{"crypto:DOGE", "doge 狗狗币"}, {"crypto:XRP", "xrp 瑞波币"},
		{"crypto:BNB", "bnb"}, {"crypto:ADA", "ada"}, {"crypto:AVAX", "avax"}, {"crypto:TON", "ton"}, {"crypto:SUI", "sui"},
		{"em:101.GC00Y", "黄金 现货黄金 伦敦金 comex黄金 gold xau xauusd"}, {"em:118.AU9999", "国内金 沪金 au9999 黄金9999"},
		{"em:101.SI00Y", "白银 现货白银 silver xag xagusd"}, {"em:102.CL00Y", "原油 美油 wti cl crude"}, {"em:102.B00Y", "布伦特 布伦特原油 brent"},
		{"em:120.USDCNY", "美元人民币 在岸人民币 人民币汇率 汇率 usdcny usd/cny"}, {"em:133.USDCNH", "离岸人民币 usdcnh usd/cnh cnh"},
		{"em:119.USDJPY", "美元日元 usdjpy usd/jpy"}, {"em:119.EURUSD", "欧元美元 eurusd eur/usd"}, {"em:100.UDI", "美元指数 dxy udi"},
		{"fx:JPYCNY", "cnyjpy cny/jpy"},
	} {
		for _, k := range strings.Fields(g.keys) {
			m[k] = g.canon
		}
	}
	addFX := func(zh, code string) {
		c := "fx:" + code + "CNY"
		m[zh], m[zh+"汇率"], m[zh+"人民币"] = c, c, c
	}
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

func splitSymbols(s string) []string {
	var out []string
	for _, p := range strings.Split(strings.NewReplacer("，", ",", "、", ",", ";", ",", "；", ",").Replace(s), ",") {
		if p = strings.TrimSpace(p); p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

func isBJCode(c string) bool {
	return strings.HasPrefix(c, "4") || strings.HasPrefix(c, "8") || strings.HasPrefix(c, "92")
}

// normalizeTicker normalizes common tickers and aliases across CN/HK/US/Crypto/FX/Commodities/Funds.
// Returns canonical symbol or "" when empty. For unrecognized Chinese company names, returns "search:<raw>".
func normalizeTicker(s string) string {
	if s = strings.TrimSpace(s); s == "" {
		return ""
	}
	low := strings.ToLower(s)
	switch {
	case strings.HasPrefix(low, "crypto:"):
		return "crypto:" + strings.TrimSuffix(strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(s[7:])), "-USDT"), "USDT")
	case strings.HasPrefix(low, "em:"):
		return "em:" + s[3:]
	case strings.HasPrefix(low, "fund:"):
		return "fund:" + strings.TrimSpace(s[5:])
	case strings.HasPrefix(low, "fx:"):
		return "fx:" + strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(s[3:]), "/", ""))
	}
	if canon, ok := tickerAliases[low]; ok {
		return canon
	}
	if fx := strings.ToUpper(strings.ReplaceAll(s, "/", "")); len(fx) == 6 && isASCIIPred(fx, isASCIIAlpha) && (strings.HasSuffix(fx, "CNY") || strings.HasPrefix(fx, "CNY")) {
		return "fx:" + fx
	}
	up := strings.ToUpper(s)
	if base, ok := strings.CutSuffix(up, "USDT"); ok {
		if base = strings.TrimSuffix(base, "-"); isASCIIPred(base, isASCIIAlphaNum) {
			return "crypto:" + base
		}
	}
	switch {
	case strings.HasPrefix(low, "us") && len(s) > 2 && isASCIIPred(s[2:], isASCIIStockChar):
		return "us" + strings.ToUpper(s[2:])
	case strings.HasPrefix(low, "hk") && len(s) > 2:
		return "hk" + strings.ToUpper(s[2:])
	case (strings.HasPrefix(low, "sh") || strings.HasPrefix(low, "sz") || strings.HasPrefix(low, "bj")) && len(s) == 8 && isAllDigits(s[2:]):
		return low
	case len(s) == 6 && isAllDigits(s):
		if strings.HasPrefix(s, "6") || strings.HasPrefix(s, "5") || strings.HasPrefix(s, "900") {
			return "sh" + s
		}
		return pick(isBJCode(s), "bj", "sz") + s
	case len(s) == 5 && isAllDigits(s):
		return "hk" + s
	case strings.ContainsFunc(s, func(r rune) bool { return unicode.In(r, unicode.Han) }):
		return "search:" + s
	default:
		return "us" + up
	}
}

func inferMarket(sym string) string {
	if pfx, _, ok := strings.Cut(sym, ":"); ok {
		if pfx == "em" {
			return pick(util.ContainsAny(sym, "USD", "EUR", "UDI", "em:101.", "em:102.", "em:118."), "fx", "us")
		}
		return pfx
	}
	if strings.HasPrefix(sym, "sh") || strings.HasPrefix(sym, "sz") || strings.HasPrefix(sym, "bj") {
		return "cn"
	}
	return pick(strings.HasPrefix(sym, "hk"), "hk", "us")
}

func (t *QuoteTool) resolveSymbol(ctx context.Context, raw string) (string, error) {
	norm := normalizeTicker(raw)
	if norm == "" {
		return "", errors.New("empty symbol")
	}
	if q, ok := strings.CutPrefix(norm, "search:"); ok {
		hits, err := t.searchSymbols(ctx, q, 3)
		if err != nil || len(hits) == 0 {
			return "", fmt.Errorf("could not resolve symbol %q", q)
		}
		return hits[0].Symbol, nil
	}
	return norm, nil
}

// searchSymbols searches stocks/ETFs/indices via Tencent Smartbox with Eastmoney Suggest fallback.
func (t *QuoteTool) searchSymbols(ctx context.Context, query string, limit int) ([]symbolHit, error) {
	if limit <= 0 {
		limit = 6
	}
	if raw, err := t.fetchOK(ctx, "https://smartbox.gtimg.cn/s3/?v=2&t=all&c=1&q="+url.QueryEscape(query), 256<<10, nil); err == nil {
		if hits := parseTencentSmartbox(string(raw), limit); len(hits) > 0 {
			return hits, nil
		}
	}
	emURL := "https://searchapi.eastmoney.com/api/suggest/get?input=" + url.QueryEscape(query) +
		"&type=14&token=D43BF722C8E33BDC906FB84D85E326E8&count=" + strconv.Itoa(limit)
	if raw, err := t.fetchOK(ctx, emURL, 256<<10, nil); err == nil {
		if hits := parseEastmoneySuggest(raw, limit); len(hits) > 0 {
			return hits, nil
		}
	}
	return nil, fmt.Errorf("no search matches for %q", query)
}

func parseTencentSmartbox(raw string, limit int) []symbolHit {
	s, e := strings.IndexByte(raw, '"'), strings.LastIndexByte(raw, '"')
	if s < 0 || e <= s || raw[s+1:e] == "" || raw[s+1:e] == "N" {
		return nil
	}
	var out []symbolHit
	for _, row := range strings.Split(raw[s+1:e], "^") {
		p := strings.Split(row, "~")
		if len(p) < 5 {
			continue
		}
		mkt, code, name := strings.ToLower(p[0]), p[1], decodeUnicodeEscapes(p[2])
		switch mkt {
		case "sh", "sz", "bj":
			out = append(out, symbolHit{mkt + code, name, "A股"})
		case "hk":
			out = append(out, symbolHit{"hk" + code, name, "港股"})
		case "us":
			base, _, _ := strings.Cut(code, ".")
			out = append(out, symbolHit{"us" + strings.ToUpper(base), name, "美股"})
		case "jj":
			out = append(out, symbolHit{"fund:" + code, name, "基金"})
		}
		if len(out) >= limit {
			break
		}
	}
	return out
}

func parseEastmoneySuggest(raw []byte, limit int) []symbolHit {
	var out []symbolHit
	gjson.GetBytes(raw, "QuotationCodeTable.Data").ForEach(func(_, it gjson.Result) bool {
		code, name := it.Get("Code").String(), it.Get("Name").String()
		switch it.Get("MktNum").String() {
		case "1":
			out = append(out, symbolHit{"sh" + code, name, "A股"})
		case "0":
			out = append(out, symbolHit{pick(isBJCode(code), "bj", "sz") + code, name, "A股"})
		case "116":
			out = append(out, symbolHit{"hk" + code, name, "港股"})
		case "105", "106", "107":
			out = append(out, symbolHit{"us" + strings.ToUpper(code), name, "美股"})
		default:
			if qid := it.Get("QuoteID").String(); qid != "" {
				out = append(out, symbolHit{"em:" + qid, name, it.Get("Classify").String()})
			}
		}
		return len(out) < limit
	})
	return out
}

// --- Core Fetchers ---

func (t *QuoteTool) fetchOne(ctx context.Context, raw, period string, days int, withKlines bool) (*quoteSnapshot, error) {
	sym, err := t.resolveSymbol(ctx, raw)
	if err != nil {
		return nil, err
	}
	pair := func(q func() (*quoteSnapshot, error), k func() ([]Candle, error)) (*quoteSnapshot, error) {
		if !withKlines {
			return q()
		}
		var sn *quoteSnapshot
		var qErr error
		var cds []Candle
		util.RunParallel(func() { sn, qErr = q() }, func() { cds, _ = k() })
		if qErr != nil || sn == nil {
			return nil, qErr
		}
		sn.Candles = cds
		return sn, nil
	}
	em := func(secid string) (*quoteSnapshot, error) {
		return pair(func() (*quoteSnapshot, error) { return t.fetchEastmoneyQuote(ctx, secid, sym) },
			func() ([]Candle, error) { return t.fetchEastmoneyKlines(ctx, secid, period, days) })
	}
	fund := func(code string) (*quoteSnapshot, error) {
		return pair(func() (*quoteSnapshot, error) { return t.fetchFundQuote(ctx, code) },
			func() ([]Candle, error) { return t.fetchFundHistory(ctx, code, days) })
	}

	switch {
	case strings.HasPrefix(sym, "crypto:"):
		return pair(func() (*quoteSnapshot, error) { return t.fetchCryptoQuote(ctx, sym[7:]) },
			func() ([]Candle, error) { return t.fetchCryptoKlines(ctx, sym[7:], period, days) })
	case strings.HasPrefix(sym, "fx:"):
		return t.fetchFXQuote(ctx, sym[3:])
	case strings.HasPrefix(sym, "em:"):
		sn, qErr := em(sym[3:])
		if qErr != nil {
			if p := emFXFallback[strings.ToUpper(strings.TrimSpace(sym[3:]))]; p != "" {
				if fsn, ferr := t.fetchFXQuote(ctx, p); ferr == nil {
					return fsn, nil
				}
			}
		}
		return sn, qErr
	case strings.HasPrefix(sym, "fund:"):
		return fund(sym[5:])
	default:
		sn, qErr := pair(func() (*quoteSnapshot, error) {
			batch, err := t.fetchTencentBatch(ctx, []string{sym})
			if err != nil || batch[sym] == nil {
				return nil, cmp.Or(err, fmt.Errorf("quote: no market data returned for %q", sym))
			}
			return batch[sym], nil
		}, func() ([]Candle, error) { return t.fetchTencentKlines(ctx, sym, period, days), nil })
		if qErr != nil || sn == nil {
			if secid := toEastmoneySecID(sym); secid != "" {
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
		if withKlines && len(sn.Candles) == 0 {
			if strings.HasPrefix(sym, "us") && strings.Contains(sn.Code, ".") && !strings.HasPrefix(sym, "us.") && "us"+sn.Code != sym {
				sn.Candles = t.fetchTencentKlines(ctx, "us"+sn.Code, period, days)
			}
			if len(sn.Candles) == 0 {
				if secid := toEastmoneySecID(sym); secid != "" {
					sn.Candles, _ = t.fetchEastmoneyKlines(ctx, secid, period, days)
				}
			}
		}
		return sn, nil
	}
}

// --- Tencent Realtime & K-line ---

func (t *QuoteTool) fetchTencentBatch(ctx context.Context, syms []string) (map[string]*quoteSnapshot, error) {
	if len(syms) == 0 {
		return nil, nil
	}
	raw, _, _, err := netutil.FetchLimited(ctx, t.httpClient(), "https://qt.gtimg.cn/q="+url.QueryEscape(strings.Join(syms, ",")), 1<<20, nil)
	if err != nil {
		return nil, err
	}
	dec, derr := io.ReadAll(transform.NewReader(bytes.NewReader(raw), simplifiedchinese.GBK.NewDecoder()))
	res := make(map[string]*quoteSnapshot, len(syms))
	for _, line := range strings.Split(pick(derr == nil, string(dec), string(raw)), ";") {
		line = strings.TrimSpace(line)
		if eq := strings.IndexByte(line, '='); eq > 2 && strings.HasPrefix(line, "v_") {
			if sn := parseTencentQuoteDetail(line, line[2:eq]); sn != nil {
				res[line[2:eq]] = sn
			}
		}
	}
	return res, nil
}

// parseTencentQuoteDetail extracts rich valuation, volume, turnover, 52W range, timestamp, and status.
func parseTencentQuoteDetail(raw, sym string) *quoteSnapshot {
	s, e := strings.IndexByte(raw, '"'), strings.LastIndexByte(raw, '"')
	if s < 0 || e <= s {
		return nil
	}
	f := strings.Split(raw[s+1:e], "~")
	if len(f) < 35 {
		return nil
	}
	field := func(i int) string {
		if i < len(f) {
			return strings.TrimSpace(f[i])
		}
		return ""
	}
	price, prev := parseFloatSafe(f[3]), parseFloatSafe(f[4])
	if price == 0 && prev == 0 {
		return nil
	}
	ts := field(30)
	if len(ts) == 14 && isAllDigits(ts) {
		ts = ts[0:4] + "-" + ts[4:6] + "-" + ts[6:8] + " " + ts[8:10] + ":" + ts[10:12]
	}
	sn := &quoteSnapshot{
		Symbol: sym, Name: strings.TrimSpace(f[1]), Code: strings.TrimSpace(f[2]),
		Market: inferMarket(sym), Price: cmp.Or(price, prev), PrevClose: prev,
		Open: parseFloatSafe(f[5]), Change: parseFloatSafe(f[31]), ChangePct: parseFloatSafe(f[32]),
		High: parseFloatSafe(f[33]), Low: parseFloatSafe(f[34]), Timestamp: ts, PE: cleanNonZero(field(39)),
	}
	vol, amt := parseFloatSafe(field(6)), parseFloatSafe(field(37))
	volStr := func(unit string) string { return pick(vol > 0, formatCompactVol(vol)+unit, "") }
	if f[0] == "100" || f[0] == "200" {
		sn.High52W, sn.Low52W = cleanNonZero(field(48)), cleanNonZero(field(49))
	}
	switch f[0] {
	case "1", "51": // A-share (SH / SZ / BJ); f[37] is in 万元
		sn.Market, sn.Volume = "cn", volStr("手")
		if amt >= 1e4 {
			sn.Turnover = formatCNScale(amt*1e4, "", "元")
		} else if amt > 0 {
			sn.Turnover = fmt.Sprintf("%.0f万元", amt)
		}
		sn.TurnoverRate, sn.PB = withAffix(field(38), "", "%"), cleanNonZero(field(46))
		sn.FloatMktCap, sn.TotalMktCap, sn.ExtraNote = withAffix(field(44), "", "亿"), withAffix(field(45), "", "亿"), withAffix(field(49), "量比=", "")
	case "100": // HK
		sn.Market, sn.Volume, sn.Turnover = "hk", volStr("股"), formatCNScale(amt, "", "港元")
		sn.FloatMktCap, sn.TotalMktCap = withAffix(field(44), "", "亿HKD"), withAffix(field(45), "", "亿HKD")
	case "200": // US (f[37] for US indices is volume * index_points, not dollar turnover)
		sn.Market = "us"
		isIdx := strings.HasPrefix(sym, "us.") || strings.HasPrefix(sn.Code, ".")
		sn.Volume = volStr(pick(isIdx, "", "股"))
		if !isIdx {
			sn.Turnover = formatCNScale(amt, "$", "")
		}
		sn.TurnoverRate, sn.TotalMktCap = withAffix(field(38), "", "%"), withAffix(field(45), "$", "亿")
	}
	sn.Status = inferMarketStatusLabel(sn.Market, time.Now())
	return sn
}

// Keep parseTencentQuote for backwards compatibility with existing tests.
func parseTencentQuote(raw string) (string, string) {
	sn := parseTencentQuoteDetail(raw, "")
	if sn == nil {
		return "", ""
	}
	return fmt.Sprintf("%s (%s): Price=%s | Change=%+.2f%% | Open=%s | PrevClose=%s | High=%s | Low=%s",
		sn.Name, sn.Code, formatNum(sn.Price), sn.ChangePct, formatNum(sn.Open), formatNum(sn.PrevClose), formatNum(sn.High), formatNum(sn.Low)), sn.Code
}

func (t *QuoteTool) fetchTencentKlines(ctx context.Context, klSym, period string, days int) []Candle {
	u := fmt.Sprintf("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=%s,%s,,,%d,qfq", url.QueryEscape(klSym), period, days)
	if raw, _, _, err := netutil.FetchLimited(ctx, t.httpClient(), u, 4<<20, nil); err == nil {
		return parseTencentKlineCandles(raw, klSym, period)
	}
	return nil
}

func parseTencentKlineCandles(raw []byte, sym, period string) []Candle {
	data := gjson.GetBytes(raw, "data")
	if !data.IsObject() {
		return nil
	}
	stock := data.Map()[sym]
	if !stock.Exists() {
		data.ForEach(func(_, v gjson.Result) bool { stock = v; return false })
	}
	for _, k := range []string{"qfq" + period, period, "qfqday", "day"} {
		if bars := stock.Get(k).Array(); len(bars) > 0 {
			candles := make([]Candle, 0, len(bars))
			for _, bar := range bars {
				if c := bar.Array(); len(c) >= 6 {
					if o, cl := gfloat(c[1]), gfloat(c[2]); o > 0 || cl > 0 {
						candles = append(candles, Candle{Label: c[0].String(), Open: o, Close: cl, High: gfloat(c[3]), Low: gfloat(c[4]), Volume: gfloat(c[5])})
					}
				}
			}
			return candles
		}
	}
	return nil
}

// Keep parseTencentKline for backwards compatibility with existing tests.
func parseTencentKline(raw []byte, sym string) []string {
	candles := parseTencentKlineCandles(raw, sym, "day")
	lines := make([]string, len(candles))
	for i, cd := range candles {
		lines[i] = fmt.Sprintf("%s | O:%.3f C:%.3f H:%.3f L:%.3f V:%.0f", cd.Label, cd.Open, cd.Close, cd.High, cd.Low, cd.Volume)
	}
	return lines
}

// --- Eastmoney Push2 Quote & K-line (Fallback + Global Indices / FX / Commodities) ---

func toEastmoneySecID(sym string) string {
	if id, ok := eastmoneyIndexSecIDs[sym]; ok {
		return id
	}
	switch {
	case strings.HasPrefix(sym, "sh") && len(sym) == 8:
		return "1." + sym[2:]
	case (strings.HasPrefix(sym, "sz") || strings.HasPrefix(sym, "bj")) && len(sym) == 8:
		return "0." + sym[2:]
	case strings.HasPrefix(sym, "hk") && len(sym) == 7 && isAllDigits(sym[2:]):
		return "116." + sym[2:]
	case strings.HasPrefix(sym, "us") && len(sym) > 2:
		return "105." + strings.ToUpper(sym[2:])
	default:
		return ""
	}
}

func (t *QuoteTool) fetchEastmoneyQuote(ctx context.Context, secid, displaySym string) (*quoteSnapshot, error) {
	u := "https://push2.eastmoney.com/api/qt/stock/get?fltt=2&invt=2&secid=" + url.QueryEscape(secid) +
		"&fields=f43,f44,f45,f46,f47,f48,f57,f58,f60,f116,f117,f162,f167,f168,f169,f170"
	raw, err := t.fetchOK(ctx, u, 512<<10, emHeaders)
	if err != nil {
		return nil, fmt.Errorf("eastmoney: %w", err)
	}
	return parseEastmoneyQuote(raw, displaySym)
}

func parseEastmoneyQuote(raw []byte, displaySym string) (*quoteSnapshot, error) {
	d := gjson.GetBytes(raw, "data")
	if !d.IsObject() {
		return nil, fmt.Errorf("eastmoney: empty quote for %s", displaySym)
	}
	prev := gf(d, "f60")
	price := cmp.Or(gf(d, "f43"), prev)
	if price == 0 {
		return nil, fmt.Errorf("eastmoney: no price for %s", displaySym)
	}
	mkt, now := inferMarket(displaySym), time.Now()
	fmtVal := func(k, layout string, div float64, allowNeg bool) string {
		if v := gf(d, k); v > 0 || (allowNeg && v != 0) {
			return fmt.Sprintf(layout, v/div)
		}
		return ""
	}
	vol := gf(d, "f47")
	return &quoteSnapshot{
		Symbol: displaySym, Name: d.Get("f58").String(), Code: d.Get("f57").String(), Market: mkt,
		Price: price, High: gf(d, "f44"), Low: gf(d, "f45"), Open: gf(d, "f46"), PrevClose: prev,
		Change: gf(d, "f169"), ChangePct: gf(d, "f170"), Volume: pick(vol > 0, formatCompactVol(vol), ""),
		Turnover: formatCNScale(gf(d, "f48"), "", ""), PE: fmtVal("f162", "%.2f", 1, true), PB: fmtVal("f167", "%.2f", 1, true),
		TurnoverRate: fmtVal("f168", "%.2f%%", 1, false), TotalMktCap: fmtVal("f116", "%.1f亿", 1e8, false),
		Timestamp: now.Format("2006-01-02 15:04"), Status: inferMarketStatusLabel(mkt, now),
	}, nil
}

func (t *QuoteTool) fetchEastmoneyKlines(ctx context.Context, secid, period string, days int) ([]Candle, error) {
	u := fmt.Sprintf("https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=%s&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56&klt=%s&fqt=1&lmt=%d&end=20500101",
		url.QueryEscape(secid), [3]string{"101", "102", "103"}[periodIndex[period]], days)
	raw, _, _, err := netutil.FetchLimited(ctx, t.httpClient(), u, 2<<20, emHeaders)
	if err != nil {
		return nil, err
	}
	return parseEastmoneyKlines(raw), nil
}

func parseEastmoneyKlines(raw []byte) []Candle {
	rows := gjson.GetBytes(raw, "data.klines").Array()
	candles := make([]Candle, 0, len(rows))
	for _, r := range rows {
		if p := strings.Split(r.String(), ","); len(p) >= 6 {
			if o, c := parseFloatSafe(p[1]), parseFloatSafe(p[2]); o > 0 || c > 0 {
				candles = append(candles, Candle{Label: p[0], Open: o, Close: c, High: parseFloatSafe(p[3]), Low: parseFloatSafe(p[4]), Volume: parseFloatSafe(p[5])})
			}
		}
	}
	return candles
}

// --- Crypto Fetcher (Binance Vision -> Gate.io -> OKX -> Binance API) ---

func newCryptoSnapshot(base, code string, last, prev, high, low, chg, pct, baseVol, quoteVol float64) *quoteSnapshot {
	if last <= 0 {
		return nil
	}
	return &quoteSnapshot{
		Symbol: "crypto:" + base, Name: base + "/USDT", Code: code, Market: "crypto",
		Price: last, PrevClose: prev, Open: prev, High: high, Low: low, Change: chg, ChangePct: pct,
		Volume: formatCompactVol(baseVol) + " " + base, Turnover: formatCNScale(quoteVol, "$", "(24h)"),
		Timestamp: time.Now().Format("2006-01-02 15:04"), Status: "24/7交易中",
	}
}

func parseGateIOTicker(raw []byte, base string) *quoteSnapshot {
	d := gjson.GetBytes(raw, "0")
	last, pct := gf(d, "last"), gf(d, "change_percentage")
	var prev, chg float64
	if 1+pct/100 > 0 {
		prev, chg = last/(1+pct/100), last-last/(1+pct/100)
	}
	return newCryptoSnapshot(base, base+"_USDT", last, prev, gf(d, "high_24h"), gf(d, "low_24h"), chg, pct, gf(d, "base_volume"), gf(d, "quote_volume"))
}

func parseOKXTicker(raw []byte, base string) *quoteSnapshot {
	root := gjson.ParseBytes(raw)
	if root.Get("code").String() != "0" {
		return nil
	}
	d := root.Get("data.0")
	last, open, pct := gf(d, "last"), gf(d, "open24h"), 0.0
	if open > 0 {
		pct = (last - open) / open * 100
	}
	return newCryptoSnapshot(base, base+"-USDT", last, open, gf(d, "high24h"), gf(d, "low24h"), last-open, pct, gf(d, "vol24h"), gf(d, "volCcy24h"))
}

func parseBinanceTicker(raw []byte, base string) *quoteSnapshot {
	d := gjson.ParseBytes(raw)
	return newCryptoSnapshot(base, base+"USDT", gf(d, "lastPrice"), gf(d, "openPrice"), gf(d, "highPrice"), gf(d, "lowPrice"), gf(d, "priceChange"), gf(d, "priceChangePercent"), gf(d, "volume"), gf(d, "quoteVolume"))
}

type klineCols struct {
	path                  string
	o, h, l, c, v         int
	tsInSec, reverseOrder bool
}

var gateKlineCols = klineCols{o: 5, h: 3, l: 4, c: 2, v: 6, tsInSec: true}

func parseColumnarKlines(raw []byte, spec klineCols) ([]Candle, error) {
	if !gjson.ValidBytes(raw) {
		return nil, errors.New("invalid kline json")
	}
	arr := gjson.ParseBytes(raw)
	if spec.path != "" {
		arr = arr.Get(spec.path)
	}
	rows := arr.Array()
	candles := make([]Candle, 0, len(rows))
	for _, r := range rows {
		if c := r.Array(); len(c) >= 6 {
			vol := 0.0
			if spec.v < len(c) {
				vol = gfloat(c[spec.v])
			}
			ts := pick(spec.tsInSec, c[0].Int(), c[0].Int()/1000)
			candles = append(candles, Candle{Label: time.Unix(ts, 0).Format("2006-01-02"), Open: gfloat(c[spec.o]), High: gfloat(c[spec.h]), Low: gfloat(c[spec.l]), Close: gfloat(c[spec.c]), Volume: vol})
		}
	}
	if spec.reverseOrder {
		slices.Reverse(candles)
	}
	return candles, nil
}

func parseGateIOKlines(raw []byte) ([]Candle, error) { return parseColumnarKlines(raw, gateKlineCols) }

var cryptoMirrors = []struct {
	timeout             time.Duration
	tickerFmt, klineFmt string
	intervals           [3]string
	maxLimit            int
	parseTicker         func([]byte, string) *quoteSnapshot
	klineSpec           klineCols
	isOKX               bool
}{
	{0, "https://data-api.binance.vision/api/v3/ticker/24hr?symbol=%sUSDT", "https://data-api.binance.vision/api/v3/klines?symbol=%sUSDT&interval=%s&limit=%d", [3]string{"1d", "1w", "1M"}, 0, parseBinanceTicker, klineCols{o: 1, h: 2, l: 3, c: 4, v: 5}, false},
	{0, "https://api.gateio.ws/api/v4/spot/tickers?currency_pair=%s_USDT", "https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair=%s_USDT&interval=%s&limit=%d", [3]string{"1d", "7d", "30d"}, 0, parseGateIOTicker, gateKlineCols, false},
	{4 * time.Second, "https://www.okx.com/api/v5/market/ticker?instId=%s-USDT", "https://www.okx.com/api/v5/market/candles?instId=%s-USDT&bar=%s&limit=%d", [3]string{"1D", "1W", "1M"}, 100, parseOKXTicker, klineCols{path: "data", o: 1, h: 2, l: 3, c: 4, v: 5, reverseOrder: true}, true},
	{4 * time.Second, "https://api.binance.com/api/v3/ticker/24hr?symbol=%sUSDT", "https://api.binance.com/api/v3/klines?symbol=%sUSDT&interval=%s&limit=%d", [3]string{"1d", "1w", "1M"}, 0, parseBinanceTicker, klineCols{o: 1, h: 2, l: 3, c: 4, v: 5}, false},
}

func (t *QuoteTool) fetchMirror(ctx context.Context, timeout time.Duration, u string, maxBytes int64) ([]byte, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return t.fetchOK(ctx, u, maxBytes, nil)
}

func (t *QuoteTool) fetchCryptoQuote(ctx context.Context, base string) (*quoteSnapshot, error) {
	base = strings.ToUpper(strings.TrimSpace(base))
	esc := url.QueryEscape(base)
	var lastErr error
	for _, m := range cryptoMirrors {
		raw, err := t.fetchMirror(ctx, m.timeout, fmt.Sprintf(m.tickerFmt, esc), 256<<10)
		if err != nil {
			lastErr = err
			continue
		}
		if sn := m.parseTicker(raw, base); sn != nil {
			if m.isOKX {
				if frRaw, ferr := t.fetchMirror(ctx, 3*time.Second, "https://www.okx.com/api/v5/public/funding-rate?instId="+esc+"-USDT-SWAP", 64<<10); ferr == nil {
					if fr := gjson.GetBytes(frRaw, "data.0.fundingRate"); fr.Exists() {
						sn.FundingRate = fmt.Sprintf("%+.4f%%/8h", gfloat(fr)*100)
					}
				}
			}
			return sn, nil
		}
	}
	if lastErr != nil {
		return nil, fmt.Errorf("crypto quote %s failed: %w", base, lastErr)
	}
	return nil, fmt.Errorf("crypto quote %s: empty response", base)
}

func (t *QuoteTool) fetchCryptoKlines(ctx context.Context, base, period string, days int) ([]Candle, error) {
	esc, pi := url.QueryEscape(base), periodIndex[period]
	var lastErr error
	for _, m := range cryptoMirrors {
		lim := pick(m.maxLimit > 0, min(days, m.maxLimit), days)
		raw, err := t.fetchMirror(ctx, m.timeout, fmt.Sprintf(m.klineFmt, esc, m.intervals[pi], lim), 1<<20)
		if err != nil {
			lastErr = err
			continue
		}
		if candles, perr := parseColumnarKlines(raw, m.klineSpec); perr == nil && len(candles) > 0 {
			return candles, nil
		}
	}
	return nil, lastErr
}

// --- CN Mutual Fund (Tiantian Fund) ---

func (t *QuoteTool) fetchFundQuote(ctx context.Context, code string) (*quoteSnapshot, error) {
	raw, err := t.fetchOK(ctx, fmt.Sprintf("https://fundgz.1234567.com.cn/js/%s.js", url.PathEscape(code)), 128<<10, nil)
	if err != nil {
		return nil, fmt.Errorf("fund %s: %w", code, err)
	}
	return parseTiantianFund(string(raw), code)
}

func parseTiantianFund(raw, code string) (*quoteSnapshot, error) {
	obj := util.ExtractJSONObject(raw)
	if !strings.HasPrefix(obj, "{") || !gjson.Valid(obj) {
		return nil, fmt.Errorf("fund %s: invalid response", code)
	}
	d := gjson.Parse(obj)
	nav := gf(d, "dwjz")
	est := cmp.Or(gf(d, "gsz"), nav)
	if est == 0 {
		return nil, fmt.Errorf("fund %s: no valuation data", code)
	}
	return &quoteSnapshot{
		Symbol: "fund:" + code, Name: d.Get("name").String(), Code: d.Get("fundcode").String(),
		Market: "fund", Price: est, PrevClose: nav, Change: est - nav, ChangePct: gf(d, "gszzl"),
		Timestamp: d.Get("gztime").String(), Status: "场外基金实时估值",
		ExtraNote: fmt.Sprintf("最新净值=%s (%s)", d.Get("dwjz").String(), d.Get("jzrq").String()),
	}, nil
}

func (t *QuoteTool) fetchFundHistory(ctx context.Context, code string, days int) ([]Candle, error) {
	u := fmt.Sprintf("https://api.fund.eastmoney.com/f10/lsjz?fundCode=%s&pageIndex=1&pageSize=%d", url.QueryEscape(code), min(days, 100))
	raw, err := t.fetchOK(ctx, u, 1<<20, fundHeaders)
	if err != nil {
		return nil, err
	}
	items := gjson.GetBytes(raw, "Data.LSJZList").Array()
	candles := make([]Candle, 0, len(items))
	for i := len(items) - 1; i >= 0; i-- {
		if v := gf(items[i], "DWJZ"); v > 0 {
			candles = append(candles, Candle{Label: items[i].Get("FSRQ").String(), Open: v, High: v, Low: v, Close: v})
		}
	}
	return candles, nil
}

// --- Pure-Go Quantitative Technical Summary ---

func computeTechSummary(candles []Candle) string {
	n := len(candles)
	if n < 2 {
		return ""
	}
	closes, peak, maxDD := make([]float64, n), candles[0].Close, 0.0
	for i, cd := range candles {
		closes[i] = cd.Close
		if peak = max(peak, cd.Close); peak > 0 {
			maxDD = max(maxDD, (peak-cd.Close)/peak)
		}
	}
	last := closes[n-1]
	var parts []string
	for _, w := range []int{5, 20, 60} {
		if n > w && closes[n-1-w] > 0 {
			parts = append(parts, fmt.Sprintf("%d期:%+.2f%%", w, (last/closes[n-1-w]-1)*100))
		}
	}
	if n > 2 && closes[0] > 0 {
		parts = append(parts, fmt.Sprintf("区间(%d期):%+.2f%%", n, (last/closes[0]-1)*100))
	}
	for _, w := range []int{5, 20, 60} {
		if n >= w {
			parts = append(parts, fmt.Sprintf("MA%d=%s", w, formatNum(meanSlice(closes[n-w:]))))
		}
	}
	if n >= 20 {
		if ma20 := meanSlice(closes[n-20:]); ma20 > 0 {
			parts = append(parts, fmt.Sprintf("偏离MA20:%+.1f%%", (last/ma20-1)*100))
		}
	}
	if rsi := calcWilderRSI(closes, 14); !math.IsNaN(rsi) {
		parts = append(parts, fmt.Sprintf("RSI14=%.1f%s", rsi, pick(rsi >= 70, "(超买)", pick(rsi <= 30, "(超卖)", ""))))
	}
	parts = append(parts, fmt.Sprintf("区间最大回撤:%.1f%%", maxDD*100))
	if n >= 21 {
		var rets []float64
		for i := n - 20; i < n; i++ {
			if closes[i-1] > 0 && closes[i] > 0 {
				rets = append(rets, math.Log(closes[i]/closes[i-1]))
			}
		}
		if len(rets) >= 5 {
			parts = append(parts, fmt.Sprintf("20日年化波动:%.1f%%", sampleStdev(rets)*math.Sqrt(252)*100))
		}
	}
	if n >= 6 && candles[n-1].Volume > 0 {
		var sum float64
		for _, cd := range candles[n-6 : n-1] {
			sum += cd.Volume
		}
		if avg5 := sum / 5; avg5 > 0 {
			parts = append(parts, fmt.Sprintf("量比(5日):%.2fx", candles[n-1].Volume/avg5))
		}
	}
	return strings.Join(parts, " | ")
}

func formatSnapshotReport(sn *quoteSnapshot, period string, includeKlineTable bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s (%s) [%s %s]: 现价=%s | 涨跌=%+.2f (%+.2f%%) | 开=%s 昨收=%s 高=%s 低=%s",
		sn.Name, sn.Symbol, sn.Status, sn.Timestamp, formatNum(sn.Price), sn.Change, sn.ChangePct,
		formatNum(sn.Open), formatNum(sn.PrevClose), formatNum(sn.High), formatNum(sn.Low))
	var meta []string
	for _, kv := range [][2]string{
		{"量=", sn.Volume}, {"额=", sn.Turnover}, {"换手=", sn.TurnoverRate}, {"PE=", sn.PE}, {"PB=", sn.PB},
		{"总市值=", sn.TotalMktCap}, {"资金费率=", sn.FundingRate}, {"", sn.ExtraNote},
	} {
		if kv[1] != "" {
			meta = append(meta, kv[0]+kv[1])
		}
	}
	if sn.High52W != "" && sn.Low52W != "" {
		meta = append(meta, fmt.Sprintf("52周=%s~%s", sn.Low52W, sn.High52W))
	}
	if len(meta) > 0 {
		b.WriteString("\n估值与盘口: " + strings.Join(meta, " | "))
	}
	if tech := computeTechSummary(sn.Candles); tech != "" {
		b.WriteString("\n量化摘要(" + periodLabelCN(period) + "): " + tech)
	}
	if includeKlineTable && len(sn.Candles) > 0 {
		start := max(len(sn.Candles)-15, 0)
		fmt.Fprintf(&b, "\n近期%sK线(共拉取%d根，展示最近%d根):\n", periodLabelCN(period), len(sn.Candles), len(sn.Candles)-start)
		for _, cd := range sn.Candles[start:] {
			fmt.Fprintf(&b, "%s | O:%s C:%s H:%s L:%s V:%s\n",
				cd.Label, formatNum(cd.Open), formatNum(cd.Close), formatNum(cd.High), formatNum(cd.Low), formatCompactVol(cd.Volume))
		}
	}
	return strings.TrimSpace(b.String())
}

func alignCompareSeries(snaps []*quoteSnapshot) ([]string, []Series) {
	if len(snaps) < 2 {
		return nil, nil
	}
	dateCounts, snapMaps, minN := make(map[string]int), make([]map[string]float64, len(snaps)), len(snaps[0].Candles)
	for i, sn := range snaps {
		minN = min(minN, len(sn.Candles))
		m := make(map[string]float64, len(sn.Candles))
		for _, cd := range sn.Candles {
			if cd.Close > 0 && cd.Label != "" {
				if _, ok := m[cd.Label]; !ok {
					dateCounts[cd.Label]++
				}
				m[cd.Label] = cd.Close
			}
		}
		snapMaps[i] = m
	}
	var labels []string
	for d, c := range dateCounts {
		if c == len(snaps) {
			labels = append(labels, d)
		}
	}
	slices.Sort(labels)
	useCommon := len(labels) >= 2
	if !useCommon {
		if minN < 2 {
			return nil, nil
		}
		labels = make([]string, minN)
		for i, cd := range snaps[0].Candles[len(snaps[0].Candles)-minN:] {
			labels[i] = cd.Label
		}
	}
	series := make([]Series, len(snaps))
	for si, sn := range snaps {
		vals := make([]float64, len(labels))
		for i, d := range labels {
			if useCommon {
				vals[i] = snapMaps[si][d]
			} else {
				vals[i] = sn.Candles[len(sn.Candles)-minN+i].Close
			}
		}
		series[si] = Series{Name: sn.Name, Values: vals}
	}
	return labels, series
}

// --- Pure-Go Market Pulse (Indices + Breadth + Sectors + Southbound Flow) ---

func (t *QuoteTool) execMarketPulse(ctx context.Context) (string, error) {
	var sec [4]string
	util.RunParallel(
		func() {
			syms := []string{"sh000001", "sz399001", "sz399006", "sh000688", "sh000300", "hkHSI", "hkHSTECH", "us.INX", "us.NDX", "us.DJI"}
			if batch, err := t.fetchTencentBatch(ctx, syms); err == nil {
				var lines []string
				for _, s := range syms {
					if sn := batch[s]; sn != nil {
						lines = append(lines, fmt.Sprintf("- %s: %s (%+.2f%%)", sn.Name, formatNum(sn.Price), sn.ChangePct))
					}
				}
				if len(lines) > 0 {
					sec[0] = "【主要指数】\n" + strings.Join(lines, "\n")
				}
			}
		},
		func() {
			if raw, err := t.fetchOK(ctx, "https://push2.eastmoney.com/api/qt/ulist.np/get?fltt=2&fields=f12,f14,f2,f3,f6,f104,f105,f106&secids=1.000001,0.399001", 256<<10, emHeaders); err == nil {
				var up, down, flat int
				var amt float64
				gjson.GetBytes(raw, "data.diff").ForEach(func(_, it gjson.Result) bool {
					up, down, flat, amt = up+int(it.Get("f104").Int()), down+int(it.Get("f105").Int()), flat+int(it.Get("f106").Int()), amt+gf(it, "f6")
					return true
				})
				if up+down > 0 || amt > 0 {
					sec[1] = fmt.Sprintf("【A股盘面广度】上涨 %d 家 | 下跌 %d 家 | 平盘 %d 家 | 沪深两市成交额约 %.0f 亿元", up, down, flat, amt/1e8)
				}
			}
		},
		func() {
			var lines []string
			for _, dir := range [2]struct {
				po  int
				lbl string
			}{{1, "领涨行业: "}, {0, "领跌行业: "}} {
				u := fmt.Sprintf("https://push2.eastmoney.com/api/qt/clist/get?pn=1&pz=5&po=%d&np=1&fltt=2&invt=2&fid=f3&fs=m:90+t:2+f:!50&fields=f14,f3,f128", dir.po)
				if raw, err := t.fetchOK(ctx, u, 256<<10, emHeaders); err == nil {
					var out []string
					gjson.GetBytes(raw, "data.diff").ForEach(func(_, d gjson.Result) bool {
						s := fmt.Sprintf("%s(%+.2f%%", d.Get("f14").String(), gf(d, "f3"))
						if lead := strings.TrimSpace(d.Get("f128").String()); lead != "" && lead != "-" {
							s += ", 领涨:" + lead
						}
						out = append(out, s+")")
						return true
					})
					if len(out) > 0 {
						lines = append(lines, dir.lbl+strings.Join(out, "、"))
					}
				}
			}
			if len(lines) > 0 {
				sec[2] = "【A股行业板块】\n" + strings.Join(lines, "\n")
			}
		},
		func() {
			if raw, err := t.fetchOK(ctx, "https://push2.eastmoney.com/api/qt/kamt/get?fields1=f1,f2,f3,f4&fields2=f51,f52,f54,f56,f62,f63,f65,f67", 256<<10, emHeaders); err == nil {
				d := gjson.GetBytes(raw, "data")
				if south := (gf(d, "sh2hk.dayNetAmtIn") + gf(d, "sz2hk.dayNetAmtIn")) / 1e4; south != 0 {
					sec[3] = fmt.Sprintf("【港股通南向资金】当日净流入约 %+.2f 亿元", south)
				}
			}
		},
	)
	sections := slices.DeleteFunc(sec[:], func(s string) bool { return s == "" })
	if len(sections) == 0 {
		return "", errors.New("quote(mode=market): market pulse data temporarily unavailable")
	}
	return fmt.Sprintf("市场全景快照 (%s)\n\n%s", time.Now().Format("2006-01-02 15:04"), strings.Join(sections, "\n\n")), nil
}

// --- Pure-Go Finance Telegraph News (CLS primary + Eastmoney 7x24 fallback) ---

func (t *QuoteTool) execFinanceNews(ctx context.Context, keyword string) (string, error) {
	type newsItem struct {
		ts, title, content string
		important          bool
	}
	var items []newsItem
	pull := func(u, ref, path string, parse func(gjson.Result) newsItem) {
		if raw, err := t.fetchOK(ctx, u, 1<<20, map[string]string{"Referer": ref}); err == nil {
			gjson.GetBytes(raw, path).ForEach(func(_, r gjson.Result) bool { items = append(items, parse(r)); return true })
		}
	}
	pull("https://www.cls.cn/nodeapi/telegraphList?app=CailianpressWeb&os=web&sv=7.7.5&rn=20", "https://www.cls.cn/telegraph", "data.roll_data", func(r gjson.Result) newsItem {
		lvl := r.Get("level").String()
		return newsItem{time.Unix(r.Get("ctime").Int(), 0).Format("01-02 15:04"), strings.TrimSpace(r.Get("title").String()), strings.TrimSpace(r.Get("content").String()), lvl == "A" || lvl == "B"}
	})
	if len(items) == 0 {
		pull("https://np-listapi.eastmoney.com/comm/web/getFastNewsList?client=web&biz=web_724&fastColumn=102&sortEnd=&pageSize=20&req_trace=1", "https://kuaixun.eastmoney.com/", "data.fastNewsList", func(r gjson.Result) newsItem {
			return newsItem{r.Get("showTime").String(), strings.TrimSpace(r.Get("title").String()), strings.TrimSpace(r.Get("summary").String()), false}
		})
	}
	if len(items) == 0 {
		return "", errors.New("quote(mode=news): realtime finance telegraph temporarily unavailable")
	}
	kwLow := strings.ToLower(strings.TrimSpace(keyword))
	var lines []string
	for _, it := range items {
		text := cmp.Or(it.content, it.title)
		if kwLow != "" && !strings.Contains(strings.ToLower(it.title+" "+text), kwLow) {
			continue
		}
		if lines = append(lines, fmt.Sprintf("- [%s] %s%s", it.ts, pick(it.important, "[重点] ", ""), util.ClipRunes(text, 180))); len(lines) >= 12 {
			break
		}
	}
	if len(lines) == 0 {
		return fmt.Sprintf("最近 20 条实时财经电报中未命中关键词 %q。", keyword), nil
	}
	return pick(kwLow != "", fmt.Sprintf("实时财经快讯 (筛选: %s):", keyword), "实时财经快讯:") + "\n" + strings.Join(lines, "\n"), nil
}

// --- Pure-Go Company Fundamentals / F10 (Eastmoney Datacenter) ---

func (t *QuoteTool) execFundamentals(ctx context.Context, rawSym string) (string, error) {
	sym, err := t.resolveSymbol(ctx, rawSym)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	if sn, qerr := t.fetchOne(ctx, sym, "day", 0, false); qerr == nil && sn != nil {
		fmt.Fprintf(&b, "%s (%s) 实时估值: 现价=%s (%+.2f%%)", sn.Name, sn.Symbol, formatNum(sn.Price), sn.ChangePct)
		for _, kv := range [][2]string{{" | PE=", sn.PE}, {" | PB=", sn.PB}, {" | 总市值=", sn.TotalMktCap}} {
			if kv[1] != "" {
				b.WriteString(kv[0] + kv[1])
			}
		}
		if sn.High52W != "" && sn.Low52W != "" {
			fmt.Fprintf(&b, " | 52周=%s~%s", sn.Low52W, sn.High52W)
		}
		b.WriteString("\n\n")
	}
	fallback := func(note string, err error) (string, error) {
		if b.Len() > 0 {
			return strings.TrimSpace(b.String()) + "\n" + note, nil
		}
		return "", err
	}

	type f10Spec struct{ report, cols, sortCol, filter, unit string }
	var sp f10Spec
	switch {
	case (strings.HasPrefix(sym, "sh") || strings.HasPrefix(sym, "sz") || strings.HasPrefix(sym, "bj")) && len(sym) == 8:
		sp = f10Spec{"RPT_LICO_FN_CPD", "SECURITY_CODE,SECURITY_NAME_ABBR,REPORTDATE,TOTAL_OPERATE_INCOME,YSTZ,PARENT_NETPROFIT,SJLTZ,WEIGHTAVG_ROE,XSMLL,BASIC_EPS", "REPORTDATE", sym[2:], "亿"}
	case strings.HasPrefix(sym, "hk") && len(sym) == 7 && isAllDigits(sym[2:]):
		sp = f10Spec{"RPT_HKF10_FN_MAININDICATOR", "SECURITY_CODE,SECURITY_NAME_ABBR,REPORT_DATE,OPERATE_INCOME,OPERATE_INCOME_YOY,HOLDER_PROFIT,HOLDER_PROFIT_YOY,ROE_AVG,GROSS_PROFIT_RATIO,BASIC_EPS", "REPORT_DATE", sym[2:], "亿"}
	case strings.HasPrefix(sym, "us") && len(sym) > 2 && !strings.HasPrefix(sym, "us."):
		sp = f10Spec{"RPT_USF10_FN_MAININDICATOR", "SECURITY_CODE,SECURITY_NAME_ABBR,REPORT_DATE,OPERATE_INCOME,OPERATE_INCOME_YOY,PARENT_HOLDER_NETPROFIT,PARENT_HOLDER_NETPROFIT_YOY,ROE_AVG,GROSS_PROFIT_RATIO,BASIC_EPS", "REPORT_DATE", strings.ToUpper(sym[2:]), "亿美元"}
	default:
		return fallback("(该标的为指数/商品/加密资产，无公司财报F10数据)", fmt.Errorf("quote(mode=fundamentals): unsupported symbol %q for F10 fundamentals", sym))
	}

	u := fmt.Sprintf("https://datacenter.eastmoney.com/securities/api/data/v1/get?reportName=%s&columns=%s&filter=(SECURITY_CODE%%3D%%22%s%%22)&pageSize=4&sortColumns=%s&sortTypes=-1",
		sp.report, sp.cols, url.QueryEscape(sp.filter), sp.sortCol)
	raw, err := t.fetchOK(ctx, u, 1<<20, map[string]string{"Referer": "https://emweb.securities.eastmoney.com/"})
	if err != nil {
		return fallback("(财报明细暂不可用)", fmt.Errorf("fundamentals fetch failed: %w", err))
	}
	rows := gjson.GetBytes(raw, "result.data").Array()
	if len(rows) == 0 {
		return fallback("(未查到近期财报明细)", fmt.Errorf("no fundamentals returned for %s", sym))
	}
	b.WriteString("最近 4 期财报核心指标:\n")
	for _, row := range rows {
		dt := strings.TrimSpace(gFirst(row, "REPORTDATE", "REPORT_DATE").String())
		fmt.Fprintf(&b, "- %s | 营收=%.2f%s(同比%+.1f%%) | 归母净利=%.2f%s(同比%+.1f%%) | 毛利率=%.1f%% | ROE=%.1f%% | EPS=%.2f\n",
			dt[:min(len(dt), 10)], gfloat(gFirst(row, "TOTAL_OPERATE_INCOME", "OPERATE_INCOME"))/1e8, sp.unit, gfloat(gFirst(row, "YSTZ", "OPERATE_INCOME_YOY")),
			gfloat(gFirst(row, "PARENT_NETPROFIT", "HOLDER_PROFIT", "PARENT_HOLDER_NETPROFIT"))/1e8, sp.unit,
			gfloat(gFirst(row, "SJLTZ", "HOLDER_PROFIT_YOY", "PARENT_HOLDER_NETPROFIT_YOY")),
			gfloat(gFirst(row, "XSMLL", "GROSS_PROFIT_RATIO")), gfloat(gFirst(row, "WEIGHTAVG_ROE", "ROE_AVG")), gf(row, "BASIC_EPS"))
	}
	return strings.TrimSpace(b.String()), nil
}

// --- Global Spot FX (open.er-api.com zero-key rates with 15m cache) ---

func (t *QuoteTool) fetchFXQuote(ctx context.Context, pair string) (*quoteSnapshot, error) {
	clean := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(pair), "/", ""))
	if len(clean) != 6 || !isASCIIPred(clean, isASCIIAlpha) {
		return nil, fmt.Errorf("fx: invalid currency pair %q", pair)
	}
	base, quote := clean[:3], clean[3:]
	if base == quote {
		return nil, fmt.Errorf("fx: identical currencies in %q", pair)
	}
	rates, updatedAt, err := t.fetchFXRatesMap(ctx, base)
	if err != nil {
		return nil, err
	}
	rate := rates[quote]
	if rate <= 0 {
		return nil, fmt.Errorf("fx: currency %s not available against %s", quote, base)
	}
	mult, prec := pick(rate < 0.01, 1000.0, pick(rate < 0.2, 100.0, 1.0)), pick(rate < 0.2, "%.2f", "%.4f")
	note := fmt.Sprintf("%.0f %s ≈ "+prec+" %s | 1 %s ≈ "+prec+" %s", mult, base, rate*mult, quote, quote, 1/rate, base)
	return &quoteSnapshot{
		Symbol: "fx:" + clean, Name: fmt.Sprintf("%s兑%s", cmp.Or(fxCurrencyNamesZH[base], base), cmp.Or(fxCurrencyNamesZH[quote], quote)),
		Code: base + "/" + quote, Market: "fx", Price: rate, PrevClose: rate,
		Timestamp: cmp.Or(updatedAt, time.Now().Format("2006-01-02 15:04")), Status: "参考汇率", ExtraNote: note,
	}, nil
}

func (t *QuoteTool) fetchFXRatesMap(ctx context.Context, base string) (map[string]float64, string, error) {
	now := time.Now()
	t.fxMu.Lock()
	ent, ok := t.fxCache[base]
	t.fxMu.Unlock()
	if ok && now.Before(ent.expiresAt) && len(ent.rates) > 0 {
		return ent.rates, ent.updatedAt, nil
	}

	u := strings.TrimRight(cmp.Or(t.fxBaseURL, "https://open.er-api.com/v6/latest"), "/") + "/" + url.PathEscape(base)
	parsed, err := netutil.FetchJSON[struct {
		TimeLastUpdateUTC string             `json:"time_last_update_utc"`
		Rates             map[string]float64 `json:"rates"`
	}](ctx, t.httpClient(), u, 256<<10, map[string]string{"User-Agent": "fatfish-quote/1.0"})
	if err != nil {
		return nil, "", fmt.Errorf("fx: fetch failed: %w", err)
	}
	if len(parsed.Rates) == 0 {
		return nil, "", fmt.Errorf("fx: invalid rate payload for %s", base)
	}
	upd := strings.TrimSpace(parsed.TimeLastUpdateUTC)
	upd = upd[:min(len(upd), 25)]
	t.fxMu.Lock()
	if t.fxCache == nil {
		t.fxCache = make(map[string]fxCacheEntry)
	}
	t.fxCache[base] = fxCacheEntry{rates: parsed.Rates, updatedAt: upd, expiresAt: now.Add(15 * time.Minute)}
	t.fxMu.Unlock()
	return parsed.Rates, upd, nil
}

// --- Helpers ---

func pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}

func formatCNScale(v float64, prefix, suffix string) string {
	switch {
	case v >= 1e8:
		return fmt.Sprintf("%s%.2f亿%s", prefix, v/1e8, suffix)
	case v >= 1e4:
		return fmt.Sprintf("%s%.1f万%s", prefix, v/1e4, suffix)
	default:
		return ""
	}
}

func periodLabelCN(p string) string { return [3]string{"日", "周", "月"}[periodIndex[p]] }

func inferMarketStatusLabel(market string, now time.Time) string {
	switch market {
	case "crypto":
		return "24/7交易中"
	case "fund":
		return "实时估值"
	case "fx":
		return pick(cron.IsMarketOpen("fx", now), "国际连续交易", "周末休市")
	default:
		return pick(cron.IsMarketOpen(market, now), "盘中", "休市/盘后")
	}
}

func sanitizeFilename(s string) string {
	return cmp.Or(strings.Map(func(r rune) rune {
		return pick(r < 128 && (isASCIIAlphaNum(byte(r)) || r == '_' || r == '-'), r, '_')
	}, s), "chart")
}

func decodeUnicodeEscapes(s string) string {
	if !strings.Contains(s, `\u`) {
		return s
	}
	var out string
	if json.Unmarshal([]byte(`"`+strings.ReplaceAll(s, `"`, `\"`)+`"`), &out) == nil {
		return out
	}
	return s
}

func cleanNonZero(s string) string {
	if s = strings.TrimSpace(s); s == "" || s == "-" || s == "0" || s == "0.00" || s == "0.0" {
		return ""
	}
	return s
}

func withAffix(s, prefix, suffix string) string {
	if v := cleanNonZero(s); v != "" {
		return prefix + v + suffix
	}
	return ""
}

func finiteOrZero(v float64) float64      { return pick(math.IsNaN(v) || math.IsInf(v, 0), 0, v) }
func gfloat(r gjson.Result) float64       { return finiteOrZero(r.Float()) }
func gf(r gjson.Result, p string) float64 { return finiteOrZero(r.Get(p).Float()) }
func parseFloatSafe(s string) float64 {
	v, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return finiteOrZero(v)
}

func gFirst(r gjson.Result, keys ...string) gjson.Result {
	for _, k := range keys {
		if v := r.Get(k); v.Exists() && v.Type != gjson.Null && strings.TrimSpace(v.String()) != "" {
			return v
		}
	}
	return gjson.Result{}
}

func isASCIIPred(s string, pred func(byte) bool) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r >= 128 || !pred(byte(r)) })
}
func isASCIIAlpha(b byte) bool     { return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') }
func isASCIIAlphaNum(b byte) bool  { return isASCIIAlpha(b) || (b >= '0' && b <= '9') }
func isASCIIStockChar(b byte) bool { return isASCIIAlphaNum(b) || b == '.' || b == '-' || b == '_' }
