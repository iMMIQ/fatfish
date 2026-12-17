package trading

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/svgrender"
)

const tradingDisclaimer = "虚拟 Token 模拟实盘 · 全部由 AI 自主决策 · 仅供娱乐与研究，不构成任何投资建议"

var allocColors = []string{"#38BDF8", "#F59E0B", "#A78BFA", "#F472B6", "#34D399", "#FB7185", "#60A5FA"}

func (s *Service) getRenderCache(key string) ([]byte, bool) {
	s.renderCacheMu.Lock()
	defer s.renderCacheMu.Unlock()
	if s.renderCache == nil {
		return nil, false
	}
	b, ok := s.renderCache[key]
	return b, ok
}

func (s *Service) putRenderCache(key string, png []byte) {
	if len(png) == 0 {
		return
	}
	s.renderCacheMu.Lock()
	defer s.renderCacheMu.Unlock()
	if s.renderCache == nil {
		s.renderCache = make(map[string][]byte, 8)
	} else if len(s.renderCache) >= 8 {
		clear(s.renderCache)
	}
	s.renderCache[key] = png
}

func pnlColor(v float64) string {
	// CN brokerage color convention: red up, green down, slate flat.
	switch {
	case v > 1e-6:
		return "#F87171"
	case v < -1e-6:
		return "#34D399"
	default:
		return "#CBD5E1"
	}
}

// RenderPortfolioCardPNG renders a dark brokerage-terminal style Token portfolio overview card PNG.
func (s *Service) RenderPortfolioCardPNG(ctx context.Context) ([]byte, error) {
	now := time.Now()
	cfg, _, _, fontPath := s.snapshotMeta()
	acct, err := s.EnsureAccount(ctx, now)
	if err != nil {
		return nil, err
	}
	positions, _ := s.store.ListTradingPositions(ctx)
	val := ComputeValuation(acct, positions)
	journals, _ := s.store.ListTradingJournal(ctx, 1)
	diary := "正在盯盘寻找合适赔率，宁缺毋滥。"
	var jID int64
	if len(journals) > 0 && journals[0].Diary != "" {
		diary, jID = journals[0].Diary, journals[0].ID
	}
	cacheKey := fmt.Sprintf("card|%.0f|%.0f|%d|%d|%d|%d", val.NavTokens, acct.CashTokens, len(positions), acct.WinTrades+acct.LossTrades, jID, now.Unix()/60)
	if cached, ok := s.getRenderCache(cacheKey); ok {
		return cached, nil
	}

	const W = 960
	rows := min(len(positions), 7)
	tableH := max(rows, 1)*38 + 44
	H := 330 + tableH + 92
	b := svgrender.New(W, H, "#090F1E")

	// Outer terminal card
	b.Rect(20, 20, float64(W-40), float64(H-40), "#0F172A", "#1E293B", 1.3, 14)
	// Top banner
	b.Raw(fmt.Sprintf(`<path d="M20,34A14,14 0 0 1 34,20H%dA14,14 0 0 1 %d,34V78H20Z" fill="#13223F"/>`, W-34, W-20))
	b.Line(20, 78, float64(W-20), 78, "#38BDF8", 1.8, "")
	b.Text(44, 55, 19, "#F8FAFC", "", "700", "TOKEN 自主模拟实盘 · AUTONOMOUS PORTFOLIO")
	statusTag := strings.ToUpper(cmp.Or(cfg.Style, "adaptive")) + " · 全市场"
	statusCol := "#38BDF8"
	if !acct.CircuitUntil.IsZero() && now.Before(acct.CircuitUntil) {
		statusTag, statusCol = "回撤熔断防守中", "#F59E0B"
	} else if acct.Paused {
		statusTag, statusCol = "自动交易已暂停", "#94A3B8"
	} else if cfg.DryRun {
		statusTag, statusCol = "DRY-RUN 试跑", "#A78BFA"
	}
	b.Text(float64(W-44), 54, 12, statusCol, "end", "700", statusTag+"  |  "+now.In(market.ShanghaiLocation()).Format("01-02 15:04"))

	// 4 Hero KPI cards
	kpiY, kpiH, kpiW, gap := 96.0, 86.0, 210.0, 14.0
	drawKPI := func(idx int, label, big, sub, bigCol string) {
		x := 44.0 + float64(idx)*(kpiW+gap)
		b.Rect(x, kpiY, kpiW, kpiH, "#16213A", "#263554", 1.0, 10)
		b.Text(x+14, kpiY+22, 11, "#94A3B8", "", "600", label)
		b.Text(x+14, kpiY+52, 21, bigCol, "", "700", svgrender.FirstLine(big, kpiW-24, 21))
		b.Text(x+14, kpiY+73, 11, "#CBD5E1", "", "", svgrender.FirstLine(sub, kpiW-24, 11))
	}
	drawKPI(0, "总净值 (TOTAL NAV)", FormatTokens(val.NavTokens), "初始 "+FormatTokens(acct.InitialTokens), "#F8FAFC")
	drawKPI(1, "累计盈亏 (TOTAL PNL)", fmt.Sprintf("%+.2f%%", val.ReturnPct), FormatSignedTokens(val.ReturnTokens), pnlColor(val.ReturnTokens))
	drawKPI(2, "可用现金 (CASH)", FormatTokens(val.CashTokens), fmt.Sprintf("现金占比 %.1f%% · 持仓 %d 只", val.CashPct, len(positions)), "#38BDF8")
	closed := acct.WinTrades + acct.LossTrades
	winSub := fmt.Sprintf("最大回撤 %.2f%%", acct.MaxDrawdownPct)
	winBig := "暂无平仓"
	if closed > 0 {
		winBig = fmt.Sprintf("%.0f%% (%d/%d)", float64(acct.WinTrades)/float64(closed)*100, acct.WinTrades, closed)
	}
	drawKPI(3, "胜率与风控 (WIN / DD)", winBig, winSub, "#FBBF24")

	// Multi-segment asset allocation bar
	barX, barY, barW, barH := 44.0, 206.0, float64(W-88), 16.0
	b.Text(barX, barY-6, 11, "#94A3B8", "", "600", "资产分布 (ALLOCATION)")
	b.Rect(barX, barY, barW, barH, "#1E293B", "", 0, 5)
	curX := barX
	for i, p := range positions {
		if val.NavTokens <= 0 {
			break
		}
		frac := PositionValueTokens(p, acct.TokensPerCNY) / val.NavTokens
		sw := max(2.0, barW*frac)
		if curX+sw > barX+barW {
			sw = barX + barW - curX
		}
		b.Rect(curX, barY, sw, barH, allocColors[i%len(allocColors)], "", 0, 2)
		curX += sw
	}
	if curX < barX+barW {
		b.Rect(curX, barY, barX+barW-curX, barH, "#334155", "", 0, 2)
	}
	// Compact legend under bar
	lx := barX
	for i, p := range positions {
		if i >= 6 || val.NavTokens <= 0 {
			break
		}
		wPct := PositionValueTokens(p, acct.TokensPerCNY) / val.NavTokens * 100
		lbl := fmt.Sprintf("%s %.0f%%", svgrender.FirstLine(p.Name, 76, 11), wPct)
		b.Rect(lx, barY+24, 9, 9, allocColors[i%len(allocColors)], "", 0, 2)
		b.Text(lx+13, barY+32, 11, "#CBD5E1", "", "", lbl)
		lx += 24 + svgrender.TextWidth(lbl, 11)
		if lx > float64(W-160) {
			break
		}
	}
	b.Rect(float64(W-130), barY+24, 9, 9, "#334155", "", 0, 2)
	b.Text(float64(W-116), barY+32, 11, "#94A3B8", "", "", fmt.Sprintf("现金 %.0f%%", val.CashPct))

	// Holdings Table
	tblY := 268.0
	b.Rect(44, tblY, float64(W-88), float64(tableH), "#111C33", "#233250", 1.0, 10)
	b.Rect(44, tblY, float64(W-88), 34, "#192846", "", 0, 8)
	b.Text(60, tblY+22, 11, "#94A3B8", "", "700", "标的 / 代码")
	b.Text(278, tblY+22, 11, "#94A3B8", "", "700", "市场")
	b.Text(350, tblY+22, 11, "#94A3B8", "", "700", "成本 / 现价")
	b.Text(535, tblY+22, 11, "#94A3B8", "", "700", "持仓市值(Token)")
	b.Text(690, tblY+22, 11, "#94A3B8", "", "700", "仓位")
	b.Text(775, tblY+22, 11, "#94A3B8", "", "700", "浮盈")
	b.Text(902, tblY+22, 11, "#94A3B8", "end", "700", "止损线")

	if len(positions) == 0 {
		b.Text(float64(W)/2, tblY+62, 14, "#94A3B8", "middle", "", "当前空仓 · 100% Token 现金观望中，等待下一个高赔率机会")
	} else {
		for i := range rows {
			p := positions[i]
			ry := tblY + 34 + float64(i)*38
			if i > 0 {
				b.Line(54, ry, float64(W-54), ry, "#1E2D4A", 0.8, "")
			}
			mktVal := PositionValueTokens(p, acct.TokensPerCNY)
			_, pnlPct := PositionPnL(p, acct.TokensPerCNY)
			wPct := 0.0
			if val.NavTokens > 0 {
				wPct = mktVal / val.NavTokens * 100
			}
			b.Circle(56, ry+19, 3.5, allocColors[i%len(allocColors)], "", 0)
			b.Text(66, ry+16, 12, "#F8FAFC", "", "700", svgrender.FirstLine(p.Name, 196, 12))
			b.Text(66, ry+31, 10, "#94A3B8", "", "", p.Symbol)
			b.Text(278, ry+23, 11, "#CBD5E1", "", "600", MarketLabelZH(p.Market))
			b.Text(350, ry+23, 11, "#E2E8F0", "", "", fmt.Sprintf("%s → %s %s", market.FormatNum(p.AvgCostLocal), market.FormatNum(cmp.Or(p.LastPrice, p.AvgCostLocal)), p.Currency))
			b.Text(535, ry+23, 12, "#F8FAFC", "", "600", FormatCompactTokens(mktVal))
			b.Text(690, ry+23, 12, "#CBD5E1", "", "", fmt.Sprintf("%.1f%%", wPct))
			b.Text(775, ry+23, 12, pnlColor(pnlPct), "", "700", fmt.Sprintf("%+.2f%%", pnlPct))
			b.Text(902, ry+23, 11, "#94A3B8", "end", "", market.FormatNum(p.StopLossPrice))
		}
	}

	// Diary & disclaimer footer
	footY := tblY + float64(tableH) + 22
	b.Rect(44, footY, float64(W-88), 44, "#131F38", "#233250", 1.0, 8)
	b.Text(58, footY+18, 10, "#38BDF8", "", "700", "TRADER NOTE · 交易随手记")
	b.Text(58, footY+35, 12, "#E2E8F0", "", "", svgrender.FirstLine("“"+diary+"”", float64(W-116), 12))
	b.Text(float64(W)/2, float64(H-30), 10, "#64748B", "middle", "", tradingDisclaimer)

	pngBytes, rerr := b.PNG(ctx, fontPath)
	if rerr == nil {
		s.putRenderCache(cacheKey, pngBytes)
	}
	return pngBytes, rerr
}

// RenderEquityCurvePNG renders a dark-theme normalized return comparison chart (Bot Token NAV vs CSI300 / S&P500 / BTC).
func (s *Service) RenderEquityCurvePNG(ctx context.Context) ([]byte, error) {
	now := time.Now()
	_, _, _, fontPath := s.snapshotMeta()
	acct, err := s.EnsureAccount(ctx, now)
	if err != nil {
		return nil, err
	}
	navs, _ := s.store.ListTradingNavHistory(ctx, 120)
	positions, _ := s.store.ListTradingPositions(ctx)
	curVal := ComputeValuation(acct, positions)
	todayKey := now.In(market.ShanghaiLocation()).Format("2006-01-02")

	// Append current live point if today isn't yet recorded, and synthesize day-0 baseline if <2 points.
	pts := make([]model.TradingNavPoint, 0, len(navs)+2)
	pts = append(pts, navs...)
	if len(pts) == 0 {
		pts = append(pts,
			model.TradingNavPoint{DayKey: acct.StartedAt.In(market.ShanghaiLocation()).Format("2006-01-02"), NavTokens: acct.InitialTokens},
			model.TradingNavPoint{DayKey: todayKey, NavTokens: curVal.NavTokens, ReturnPct: curVal.ReturnPct},
		)
	} else if pts[len(pts)-1].DayKey != todayKey {
		pts = append(pts, model.TradingNavPoint{
			DayKey: todayKey, NavTokens: curVal.NavTokens, ReturnPct: curVal.ReturnPct,
			BenchCN: pts[len(pts)-1].BenchCN, BenchUS: pts[len(pts)-1].BenchUS, BenchBTC: pts[len(pts)-1].BenchBTC,
		})
	} else if len(pts) == 1 {
		pts = append([]model.TradingNavPoint{{
			DayKey: "起盘", NavTokens: acct.InitialTokens,
			BenchCN: pts[0].BenchCN, BenchUS: pts[0].BenchUS, BenchBTC: pts[0].BenchBTC,
		}}, pts...)
	}

	cacheKey := fmt.Sprintf("curve|%d|%.0f|%s|%d", len(pts), curVal.NavTokens, todayKey, now.Unix()/300)
	if cached, ok := s.getRenderCache(cacheKey); ok {
		return cached, nil
	}

	type lineSeries struct {
		name, col string
		sw        float64
		vals      []float64
	}
	norm := func(extract func(model.TradingNavPoint) float64) ([]float64, bool) {
		base := 0.0
		for _, p := range pts {
			if v := extract(p); v > 0 {
				base = v
				break
			}
		}
		if base <= 0 {
			return nil, false
		}
		out := make([]float64, len(pts))
		last := base
		for i, p := range pts {
			v := extract(p)
			if v > 0 {
				last = v
			}
			out[i] = (last/base - 1.0) * 100.0
		}
		return out, true
	}

	var series []lineSeries
	if botVals, ok := norm(func(p model.TradingNavPoint) float64 { return p.NavTokens }); ok {
		series = append(series, lineSeries{"我的 Token 账户", "#F59E0B", 3.0, botVals})
	}
	if cnVals, ok := norm(func(p model.TradingNavPoint) float64 { return p.BenchCN }); ok {
		series = append(series, lineSeries{"沪深300", "#38BDF8", 1.8, cnVals})
	}
	if usVals, ok := norm(func(p model.TradingNavPoint) float64 { return p.BenchUS }); ok {
		series = append(series, lineSeries{"标普500", "#A78BFA", 1.8, usVals})
	}
	if btcVals, ok := norm(func(p model.TradingNavPoint) float64 { return p.BenchBTC }); ok {
		series = append(series, lineSeries{"BTC", "#34D399", 1.6, btcVals})
	}

	minY, maxY := -2.0, 2.0
	for _, s := range series {
		for _, v := range s.vals {
			minY, maxY = min(minY, v), max(maxY, v)
		}
	}
	pad := max(1.0, (maxY-minY)*0.15)
	minY, maxY = minY-pad, maxY+pad

	const W, H = 960, 560
	const plotX, plotY, plotW, plotH = 76.0, 106.0, 774.0, 356.0
	b := svgrender.New(W, H, "#090F1E")
	b.Rect(20, 20, float64(W-40), float64(H-40), "#0F172A", "#1E293B", 1.3, 14)
	b.Text(44, 54, 19, "#F8FAFC", "", "700", "收益净值曲线对比 · EQUITY CURVE vs BENCHMARKS")
	b.Text(float64(W-44), 53, 13, pnlColor(curVal.ReturnTokens), "end", "700",
		fmt.Sprintf("当前 %s (%+.2f%%) · 最大回撤 %.2f%%", FormatTokens(curVal.NavTokens), curVal.ReturnPct, acct.MaxDrawdownPct))

	// Legend row
	lx := 44.0
	for _, sr := range series {
		lbl := fmt.Sprintf("%s (%+.1f%%)", sr.name, sr.vals[len(sr.vals)-1])
		b.Rect(lx, 74, 14, 5, sr.col, "", 0, 2)
		b.Text(lx+20, 81, 12, "#E2E8F0", "", "600", lbl)
		lx += 34 + svgrender.TextWidth(lbl, 12)
	}

	// Plot box + horizontal grid
	b.Rect(plotX, plotY, plotW, plotH, "#0B1326", "#233250", 1.0, 6)
	yPx := func(v float64) float64 { return plotY + plotH - (v-minY)/(maxY-minY)*plotH }
	xPx := func(i int) float64 {
		if len(pts) <= 1 {
			return plotX + plotW/2
		}
		return plotX + float64(i)*plotW/float64(len(pts)-1)
	}
	for i := range 6 {
		v := minY + (maxY-minY)*float64(i)/5.0
		py := yPx(v)
		b.Line(plotX, py, plotX+plotW, py, "#1E293B", 0.9, "")
		b.Text(plotX-10, py+4, 11, "#94A3B8", "end", "", fmt.Sprintf("%+.1f%%", v))
	}
	zeroY := yPx(0)
	b.Line(plotX, zeroY, plotX+plotW, zeroY, "#64748B", 1.2, "5,4")

	// Draw benchmark curves first, bot curve last (on top)
	for i := len(series) - 1; i >= 0; i-- {
		sr := series[i]
		var d strings.Builder
		for idx, v := range sr.vals {
			cmd := " L "
			if idx == 0 {
				cmd = "M "
			}
			fmt.Fprintf(&d, "%s%.1f %.1f", cmd, xPx(idx), yPx(v))
		}
		b.Path(d.String(), "", sr.col, sr.sw)
		lastV := sr.vals[len(sr.vals)-1]
		ly := yPx(lastV)
		b.Circle(xPx(len(sr.vals)-1), ly, 3.8, sr.col, "#0F172A", 1.2)
		b.Text(plotX+plotW+8, ly+4, 11, sr.col, "", "700", fmt.Sprintf("%+.1f%%", lastV))
	}

	// X axis date labels
	step := max(1, int(math.Ceil(float64(len(pts))/8.0)))
	for i := 0; i < len(pts); i += step {
		lbl := pts[i].DayKey
		if len(lbl) == 10 && lbl[4] == '-' {
			lbl = lbl[5:]
		}
		b.Text(xPx(i), plotY+plotH+20, 11, "#94A3B8", "middle", "", lbl)
	}

	b.Text(float64(W)/2, float64(H-30), 10, "#64748B", "middle", "", tradingDisclaimer)
	pngBytes, rerr := b.PNG(ctx, fontPath)
	if rerr == nil {
		s.putRenderCache(cacheKey, pngBytes)
	}
	return pngBytes, rerr
}

// RenderTradeReceiptPNG renders an execution slip PNG for a specific filled order ID (or the latest filled order if orderID<=0).
func (s *Service) RenderTradeReceiptPNG(ctx context.Context, orderID int64) ([]byte, error) {
	_, _, _, fontPath := s.snapshotMeta()
	var ord *model.TradingOrder
	if orderID > 0 {
		ord, _ = s.store.GetTradingOrder(ctx, orderID)
	}
	if ord == nil {
		if filled, err := s.store.ListTradingOrders(ctx, "filled", 1); err == nil && len(filled) > 0 {
			ord = &filled[0]
		}
	}
	if ord == nil {
		// Fall back cleanly to portfolio card when no trade has executed yet.
		return s.RenderPortfolioCardPNG(ctx)
	}
	cacheKey := fmt.Sprintf("receipt|%d|%s", ord.ID, ord.Status)
	if cached, ok := s.getRenderCache(cacheKey); ok {
		return cached, nil
	}

	const W, H = 900, 420
	isBuy := ord.Side == "buy"
	hdrBg, accent, sideBadge := "#064E3B", "#34D399", "BUY · 买入建仓"
	if !isBuy {
		hdrBg, accent, sideBadge = "#7F1D1D", "#F87171", "SELL · 平仓结算"
	}

	b := svgrender.New(W, H, "#090F1E")
	b.Rect(24, 24, float64(W-48), float64(H-48), "#111C33", "#26385E", 1.3, 16)
	b.Raw(fmt.Sprintf(`<path d="M24,40A16,16 0 0 1 40,24H%dA16,16 0 0 1 %d,40V84H24Z" fill="%s"/>`, W-40, W-24, hdrBg))
	b.Line(24, 84, float64(W-24), 84, accent, 2.0, "")

	b.Text(48, 61, 18, "#F8FAFC", "", "700", "TRADE EXECUTION SLIP · 模拟盘交割单")
	b.Text(float64(W-48), 60, 13, "#F8FAFC", "end", "700", fmt.Sprintf("ORDER #%04d  ·  %s", ord.ID, sideBadge))

	// Main asset hero
	b.Text(48, 136, 30, "#F8FAFC", "", "700", svgrender.FirstLine(ord.Name, 440, 30))
	b.Text(48, 162, 13, "#94A3B8", "", "600", fmt.Sprintf("%s  ·  %s  ·  触发来源: %s", ord.Symbol, MarketLabelZH(ord.Market), TriggerSourceZH(ord.TriggerSource)))

	// Right hero metric: Token notional or Realized PnL
	if !isBuy {
		b.Text(float64(W-48), 118, 11, "#94A3B8", "end", "600", "实现盈亏 (REALIZED PNL)")
		b.Text(float64(W-48), 152, 28, pnlColor(ord.RealizedPnL), "end", "700", FormatSignedTokens(ord.RealizedPnL))
		b.Text(float64(W-48), 174, 13, pnlColor(ord.RealizedPnLPct), "end", "700", fmt.Sprintf("收益率 %+.2f%%", ord.RealizedPnLPct))
	} else {
		b.Text(float64(W-48), 118, 11, "#94A3B8", "end", "600", "成交金额 (NOTIONAL)")
		b.Text(float64(W-48), 152, 28, accent, "end", "700", FormatTokens(ord.NotionalTokens))
		b.Text(float64(W-48), 174, 12, "#CBD5E1", "end", "", fmt.Sprintf("止损 %s  /  止盈 %s", market.FormatNum(ord.StopLossPrice), market.FormatNum(ord.TakeProfitPrice)))
	}

	b.Line(48, 194, float64(W-48), 194, "#233554", 1.0, "")
	// Execution metadata grid
	cols := [4]struct{ k, v string }{
		{"成交均价", fmt.Sprintf("%s %s", market.FormatNum(ord.FillPrice), ord.Currency)},
		{"成交数量", FormatQty(ord.Qty, ord.Market)},
		{"成交额 / 手续费", fmt.Sprintf("%s / %s", FormatCompactTokens(ord.NotionalTokens), FormatCompactTokens(ord.FeeTokens))},
		{"成交时间", ord.FilledAt.In(market.ShanghaiLocation()).Format("2006-01-02 15:04")},
	}
	for i, c := range cols {
		x := 48.0 + float64(i)*206.0
		b.Text(x, 218, 10, "#94A3B8", "", "600", c.k)
		b.Text(x, 240, 14, "#F8FAFC", "", "700", svgrender.FirstLine(c.v, 196, 14))
	}

	b.Line(48, 260, float64(W-48), 260, "#233554", 1.0, "")
	b.Text(48, 282, 10, accent, "", "700", "DECISION THESIS / REASON · 自主决策逻辑")
	reason := cmp.Or(strings.TrimSpace(ord.Reason), strings.TrimSpace(ord.Thesis), "按交易纪律执行。")
	if ord.Invalidation != "" {
		reason += "｜证伪条件：" + ord.Invalidation
	}
	lines, _ := svgrender.WrapText(reason, float64(W-96), 14, 3)
	b.TextLines(48, 306, 14, 22, "#E2E8F0", "", lines)

	b.Text(float64(W)/2, float64(H-36), 10, "#64748B", "middle", "", tradingDisclaimer)
	pngBytes, rerr := b.PNG(ctx, fontPath)
	if rerr == nil {
		s.putRenderCache(cacheKey, pngBytes)
	}
	return pngBytes, rerr
}
