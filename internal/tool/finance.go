package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/iMMIQ/fatfish/internal/cron"
	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
)

type QuoteArgs struct {
	Mode      string `json:"mode,omitempty" jsonschema:"enum=quote,enum=market,enum=news,enum=fundamentals,enum=search" jsonschema_description:"default quote; fundamentals=F10"`
	Symbol    string `json:"symbol,omitempty" jsonschema_description:"1-5 comma-separated tickers/names (e.g. usNVDA, sh600519, hk00700, BTC, 黄金, USDCNY, JPYCNY, fund:110011)"`
	Days      int    `json:"days,omitempty" jsonschema_description:"K-line bars (default 20, max 250)"`
	Period    string `json:"period,omitempty" jsonschema:"enum=day,enum=week,enum=month" jsonschema_description:"default day"`
	ChartMode string `json:"chart_mode,omitempty" jsonschema:"enum=none,enum=kline,enum=compare" jsonschema_description:"PNG chart: kline or compare (2-5 symbols)"`
	Query     string `json:"query,omitempty" jsonschema_description:"Keyword for search/news"`
}

// QuoteTool wraps internal/market.Client with PNG chart rendering and LLM tool formatting.
type QuoteTool struct {
	client   *market.Client
	renderer *ChartRenderer
}

// Package-local type/function aliases preserved for intra-package unit tests.
type quoteSnapshot = market.Snapshot

var (
	normalizeTicker         = market.NormalizeTicker
	splitSymbols            = market.SplitSymbols
	parseTencentQuote       = market.ParseTencentQuote
	parseTencentQuoteDetail = market.ParseTencentQuoteDetail
	parseTencentKline       = market.ParseTencentKline
	parseTencentSmartbox    = market.ParseTencentSmartbox
	parseOKXTicker          = market.ParseOKXTicker
	parseBinanceTicker      = market.ParseBinanceTicker
	parseGateIOTicker       = market.ParseGateIOTicker
	parseGateIOKlines       = market.ParseGateIOKlines
	parseTiantianFund       = market.ParseTiantianFund
	parseEastmoneyQuote     = market.ParseEastmoneyQuote
	parseEastmoneyKlines    = market.ParseEastmoneyKlines
	computeTechSummary      = market.ComputeTechSummary
	formatMktCapYi          = market.FormatMktCapYi
	formatCNScale           = market.FormatCNScale
	klineNeedsFallback      = market.KlineNeedsFallback
)

func NewQuoteTool(allowHosts []string, renderer *ChartRenderer) *QuoteTool {
	return NewQuoteToolWithClient(market.NewClient(allowHosts), renderer)
}

func NewQuoteToolWithClient(cli *market.Client, renderer *ChartRenderer) *QuoteTool {
	if cli == nil {
		cli = market.NewClient(nil)
	}
	return &QuoteTool{client: cli, renderer: renderer}
}

func (t *QuoteTool) MarketClient() *market.Client          { return t.client }
func (t *QuoteTool) UpdateAllowHosts(h []string)           { t.client.UpdateAllowHosts(h) }
func (t *QuoteTool) UpdateHTTPConfig(h []string, p string) { t.client.UpdateHTTPConfig(h, p) }
func (t *QuoteTool) Name() string                          { return "quote" }
func (t *QuoteTool) ReadOnly() bool                        { return true }
func (t *QuoteTool) Description() string {
	return "Realtime quotes, K-lines, indicators, and PNG charts for A/HK/US stocks, ETFs, indices, crypto, FX, commodities, and CN funds; plus market pulse, finance telegraph news, F10 fundamentals, and ticker search."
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
		out, err := t.client.FetchMarketPulse(ctx)
		return wrap("quote:market", out, err)
	case "news":
		out, err := t.client.FetchFinanceNews(ctx, qFirst)
		return wrap("quote:news", out, err)
	case "search":
		if qFirst == "" {
			return ToolResult{}, errors.New("quote(mode=search): query or symbol is required")
		}
		hits, err := t.client.SearchSymbols(ctx, qFirst, 8)
		if err != nil || len(hits) == 0 {
			if err != nil {
				return ToolResult{}, err
			}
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

func (t *QuoteTool) execFundamentals(ctx context.Context, rawSym string) (string, error) {
	return t.client.FetchFundamentals(ctx, rawSym)
}

func (t *QuoteTool) execQuotes(ctx context.Context, args QuoteArgs) (ToolResult, error) {
	rawList := market.SplitSymbols(cmp.Or(strings.TrimSpace(args.Symbol), strings.TrimSpace(args.Query)))
	if len(rawList) == 0 {
		return ToolResult{}, errors.New("quote: symbol is required")
	}
	rawList = rawList[:min(len(rawList), 5)]
	p, chartMode := strings.ToLower(strings.TrimSpace(args.Period)), cmp.Or(strings.ToLower(strings.TrimSpace(args.ChartMode)), "none")
	period := pick(p == "week" || p == "month", p, "day")
	days := min(max(pick(args.Days > 0, args.Days, 20), pick(chartMode == "kline" || chartMode == "compare", 30, 0)), 250)

	snaps, errs := make([]*market.Snapshot, len(rawList)), make([]error, len(rawList))
	if len(rawList) > 1 {
		syms, resErrs := make([]string, len(rawList)), make([]error, len(rawList))
		var rwg sync.WaitGroup
		for i, raw := range rawList {
			rwg.Go(func() { syms[i], resErrs[i] = t.client.ResolveSymbol(ctx, raw) })
		}
		rwg.Wait()
		var tcSyms []string
		for i, s := range syms {
			if resErrs[i] == nil && s != "" && !strings.ContainsRune(s, ':') {
				tcSyms = append(tcSyms, s)
			}
		}
		var tcBatch map[string]*market.Snapshot
		if len(tcSyms) > 1 {
			tcBatch, _ = t.client.FetchTencentBatch(ctx, tcSyms)
		}
		var wg sync.WaitGroup
		for i, raw := range rawList {
			wg.Go(func() {
				if resErrs[i] != nil {
					errs[i] = resErrs[i]
					return
				}
				if pre := tcBatch[syms[i]]; pre != nil {
					snaps[i] = t.client.FinishTencentSnapshot(ctx, syms[i], pre, period, days, true)
					return
				}
				snaps[i], errs[i] = t.client.FetchOne(ctx, raw, period, days, true)
			})
		}
		wg.Wait()
	} else {
		snaps[0], errs[0] = t.client.FetchOne(ctx, rawList[0], period, days, true)
	}

	var okSnaps []*market.Snapshot
	var b strings.Builder
	for i, sn := range snaps {
		if errs[i] != nil || sn == nil {
			fmt.Fprintf(&b, "[%s] Error: %v\n\n", rawList[i], errs[i])
			continue
		}
		okSnaps = append(okSnaps, sn)
		b.WriteString(market.FormatSnapshotReport(sn, period, len(rawList) == 1) + "\n")
	}
	if len(okSnaps) == 0 {
		return ToolResult{}, fmt.Errorf("quote: failed for all symbols (%v)", errs[0])
	}

	var media []model.DirectMedia
	var captions []string
	addChart := func(png []byte, err error, file, title string) {
		if err == nil {
			media = append(media, model.DirectMedia{Data: png, MimeType: "image/png", Filename: file, Caption: title})
			captions = append(captions, title)
		}
	}
	if t.renderer != nil {
		rend := t.renderer.WithContext(ctx)
		switch chartMode {
		case "kline":
			var klineSnaps []*market.Snapshot
			for _, sn := range okSnaps {
				if len(sn.Candles) >= 2 && len(klineSnaps) < 4 {
					klineSnaps = append(klineSnaps, sn)
				}
			}
			type renderedItem struct {
				png         []byte
				err         error
				file, title string
			}
			rendered := make([]renderedItem, len(klineSnaps))
			var kwg sync.WaitGroup
			for i, sn := range klineSnaps {
				kwg.Go(func() {
					title := fmt.Sprintf("%s (%s) %s K线", sn.Name, sn.Symbol, market.PeriodLabelCN(period))
					png, err := rend.RenderKlineWithSubtitle(title, strings.TrimSpace(fmt.Sprintf("现价 %s (%+.2f%%)  %s", formatNum(sn.Price), sn.ChangePct, sn.Timestamp)), sn.Candles)
					rendered[i] = renderedItem{png: png, err: err, file: "kline_" + sanitizeFilename(sn.Symbol) + ".png", title: title}
				})
			}
			kwg.Wait()
			for _, r := range rendered {
				addChart(r.png, r.err, r.file, r.title)
			}
		case "compare":
			if labels, series := alignCompareSeries(okSnaps); len(series) >= 2 && len(labels) >= 2 {
				names := make([]string, len(series))
				for i, s := range series {
					names[i] = s.Name
				}
				title := fmt.Sprintf("相对收益对比（%s）", strings.Join(names, " vs "))
				png, err := rend.RenderCompare(title, labels, series)
				addChart(png, err, "compare.png", title)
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

// --- cron.PriceFetcher implementation ---

func (t *QuoteTool) ResolveAlertSymbol(ctx context.Context, raw string) (string, string, string, error) {
	sn, err := t.client.FetchOne(ctx, raw, "day", 0, false)
	if err != nil {
		return "", "", "", err
	}
	return sn.Symbol, sn.Name, sn.Market, nil
}

func (t *QuoteTool) FetchLivePrices(ctx context.Context, symbols []string) map[string]cron.PriceQuote {
	batch := t.client.FetchBatch(ctx, symbols)
	out := make(map[string]cron.PriceQuote, len(batch))
	for sym, sn := range batch {
		out[sym] = cron.PriceQuote{Symbol: sym, Name: sn.Name, Price: sn.Price, ChangePct: sn.ChangePct, Market: sn.Market, Status: sn.Status}
	}
	return out
}

func alignCompareSeries(snaps []*market.Snapshot) ([]string, []Series) {
	if len(snaps) < 2 {
		return nil, nil
	}
	counts, snapMaps, minN := map[string]int{}, make([]map[string]float64, len(snaps)), len(snaps[0].Candles)
	for i, sn := range snaps {
		minN, snapMaps[i] = min(minN, len(sn.Candles)), make(map[string]float64, len(sn.Candles))
		for _, cd := range sn.Candles {
			if cd.Close > 0 && cd.Label != "" {
				if _, ok := snapMaps[i][cd.Label]; !ok {
					counts[cd.Label]++
				}
				snapMaps[i][cd.Label] = cd.Close
			}
		}
	}
	var labels []string
	for d, c := range counts {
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
			vals[i] = pick(useCommon, snapMaps[si][d], sn.Candles[len(sn.Candles)-minN+i].Close)
		}
		series[si] = Series{sn.Name, vals}
	}
	return labels, series
}

func pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}

func sanitizeFilename(s string) string {
	return cmp.Or(strings.Map(func(r rune) rune {
		if r < 128 && ((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-') {
			return r
		}
		return '_'
	}, s), "chart")
}
