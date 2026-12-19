package trading

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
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
	s.refreshPositionsReadOnly(ctx, positions)
	val := ComputeValuation(acct, positions)
	journals, _ := s.store.ListTradingJournal(ctx, 1)
	diary := "正在盯盘寻找合适赔率，宁缺毋滥。"
	var jID int64
	if len(journals) > 0 && journals[0].Diary != "" {
		diary, jID = journals[0].Diary, journals[0].ID
	}
	circuitActive := !acct.CircuitUntil.IsZero() && now.Before(acct.CircuitUntil)
	cacheKey := fmt.Sprintf("card|%.0f|%.0f|%d|%d|%d|%t|%t|%t|%d", val.NavTokens, acct.CashTokens, len(positions), acct.WinTrades+acct.LossTrades, jID, acct.Paused, circuitActive, cfg.DryRun, now.Unix()/60)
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
	s.refreshPositionsReadOnly(ctx, positions)
	curVal := ComputeValuation(acct, positions)
	todayKey := now.In(market.ShanghaiLocation()).Format("2006-01-02")

	// Append or update today's live point so the plotted endpoint always matches the header KPI,
	// and synthesize day-0 baseline if <2 points.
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
	} else {
		pts[len(pts)-1].NavTokens = curVal.NavTokens
		pts[len(pts)-1].ReturnPct = curVal.ReturnPct
		if len(pts) == 1 {
			pts = append([]model.TradingNavPoint{{
				DayKey: "起盘", NavTokens: acct.InitialTokens,
				BenchCN: pts[0].BenchCN, BenchUS: pts[0].BenchUS, BenchBTC: pts[0].BenchBTC,
			}}, pts...)
		}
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

// RenderQuantStrategiesPNG renders a dark terminal multi-strategy quant matrix & autonomous agent status card.
func (s *Service) RenderQuantStrategiesPNG(ctx context.Context) ([]byte, error) {
	ov, err := s.QuantOverview(ctx)
	if err != nil {
		return nil, err
	}
	return s.RenderQuantStrategiesFromOverview(ctx, ov)
}

// RenderQuantStrategiesFromOverview renders the matrix card from an already-fetched QuantOverviewResp.
func (s *Service) RenderQuantStrategiesFromOverview(ctx context.Context, ov *QuantOverviewResp) ([]byte, error) {
	if ov == nil {
		return nil, errors.New("quant overview unavailable")
	}
	_, _, _, fontPath := s.snapshotMeta()
	const W = 960
	rows := min(len(ov.Strategies), 8)
	tblH := max(rows, 1)*40 + 44
	H := 230 + tblH + 78
	b := svgrender.New(W, H, "#090F1E")
	b.Rect(20, 20, float64(W-40), float64(H-40), "#0F172A", "#1E293B", 1.3, 14)
	b.Raw(fmt.Sprintf(`<path d="M20,34A14,14 0 0 1 34,20H%dA14,14 0 0 1 %d,34V78H20Z" fill="#13223F"/>`, W-34, W-20))
	b.Line(20, 78, float64(W-20), 78, "#A78BFA", 1.8, "")
	b.Text(44, 55, 19, "#F8FAFC", "", "700", "多策略量化引擎矩阵 · AUTONOMOUS QUANT STRATEGY LAB")
	statusTxt := fmt.Sprintf("MODEL: %s  |  %s", cmp.Or(ov.Model, "agent"), pickStr(ov.JobRunning, "研发任务运行中", "隔离沙箱待命"))
	b.Text(float64(W-44), 54, 12, "#C4B5FD", "end", "700", statusTxt)

	// 4 summary KPI cards
	activeCnt, shadowCnt := 0, 0
	for _, st := range ov.Strategies {
		if st.Status == "active" {
			activeCnt++
		} else if st.Status == "shadow" {
			shadowCnt++
		}
	}
	kpiY, kpiH, kpiW, gap := 96.0, 76.0, 210.0, 14.0
	drawKPI := func(idx int, label, big, sub, col string) {
		x := 44.0 + float64(idx)*(kpiW+gap)
		b.Rect(x, kpiY, kpiW, kpiH, "#16213A", "#263554", 1.0, 10)
		b.Text(x+14, kpiY+21, 10, "#94A3B8", "", "600", label)
		b.Text(x+14, kpiY+47, 19, col, "", "700", svgrender.FirstLine(big, kpiW-24, 19))
		b.Text(x+14, kpiY+66, 10, "#CBD5E1", "", "", svgrender.FirstLine(sub, kpiW-24, 10))
	}
	drawKPI(0, "策略阵容 (ACTIVE / SHADOW)", fmt.Sprintf("%d 实盘 / %d 影子", activeCnt, shadowCnt), fmt.Sprintf("累计策略数 %d 条", len(ov.Strategies)), "#38BDF8")
	reg := cmp.Or(ov.LastHealthPlan.Regime.Regime, "scanning")
	drawKPI(1, "当前市场体制 (REGIME)", strings.ToUpper(reg), fmt.Sprintf("20日均涨跌 %+.1f%% · 波动 %.0f%%", ov.LastHealthPlan.Regime.MeanRet20Pct, ov.LastHealthPlan.Regime.MeanAnnVolPct), "#FBBF24")
	drawKPI(2, "组合风险叠加层 (OVERLAY)", fmt.Sprintf("波动 %.1f%%", ov.LastSignals.RiskOverlay.ProjectedVolPct), fmt.Sprintf("目标仓位 %.1f%% · 缩放 %.2fx", ov.LastSignals.RiskOverlay.GrossWeightPct, cmp.Or(ov.LastSignals.RiskOverlay.VolScale, 1.0)), "#34D399")
	jobSub := "暂无历史投研任务"
	jobBig := "DAILY AUTO"
	if len(ov.RecentJobs) > 0 {
		j := ov.RecentJobs[0]
		jobBig = strings.ToUpper(j.Status)
		jobSub = fmt.Sprintf("%s (%s)", cmp.Or(j.TargetSlug, j.Action), j.CreatedAt[:min(len(j.CreatedAt), 10)])
	}
	drawKPI(3, "最近 AGENT 投研", jobBig, jobSub, "#C4B5FD")

	// Strategy table
	tblY := 190.0
	b.Rect(44, tblY, float64(W-88), float64(tblH), "#111C33", "#233250", 1.0, 10)
	b.Rect(44, tblY, float64(W-88), 34, "#192846", "", 0, 8)
	b.Text(60, tblY+22, 11, "#94A3B8", "", "700", "策略名称 / ID")
	b.Text(315, tblY+22, 11, "#94A3B8", "", "700", "状态")
	b.Text(388, tblY+22, 11, "#94A3B8", "", "700", "资金权重")
	b.Text(482, tblY+22, 11, "#94A3B8", "", "700", "全区间夏普 / 年化")
	b.Text(642, tblY+22, 11, "#94A3B8", "", "700", "盲测 OOS 夏普")
	b.Text(760, tblY+22, 11, "#94A3B8", "", "700", "最大回撤")
	b.Text(902, tblY+22, 11, "#94A3B8", "end", "700", "实盘跟踪")

	if rows == 0 {
		b.Text(float64(W)/2, tblY+62, 13, "#94A3B8", "middle", "", "量化策略库初始化中，等待首次盲测验尸完成")
	} else {
		for i := range rows {
			st := ov.Strategies[i]
			ry := tblY + 34 + float64(i)*40
			if i > 0 {
				b.Line(54, ry, float64(W-54), ry, "#1E2D4A", 0.8, "")
			}
			stCol, stLbl := "#34D399", "实盘"
			if st.Status == "shadow" {
				stCol, stLbl = "#FBBF24", "影子"
			} else if st.Status == "retired" {
				stCol, stLbl = "#64748B", "退役"
			}
			b.Circle(56, ry+20, 3.5, allocColors[i%len(allocColors)], "", 0)
			b.Text(66, ry+17, 12, "#F8FAFC", "", "700", svgrender.FirstLine(st.Name, 236, 12))
			b.Text(66, ry+32, 10, "#94A3B8", "", "", st.ID+" · "+st.Family)
			b.Text(315, ry+24, 11, stCol, "", "700", stLbl)
			b.Text(388, ry+24, 12, "#E2E8F0", "", "700", fmt.Sprintf("%.1f%%", st.AllocWeight*100))
			b.Text(482, ry+24, 11, pnlColor(st.FullCagr), "", "600", fmt.Sprintf("%.2f / %+.1f%%", st.FullSharpe, st.FullCagr))
			b.Text(642, ry+24, 12, pnlColor(st.OOSSharpe), "", "700", fmt.Sprintf("%.2f", st.OOSSharpe))
			b.Text(760, ry+24, 11, "#CBD5E1", "", "", fmt.Sprintf("%.1f%%", st.FullMaxDD))
			b.Text(902, ry+24, 11, pnlColor(st.Live.LiveReturnPct), "end", "600", fmt.Sprintf("%dd (%+.1f%%)", st.Live.LiveDays, st.Live.LiveReturnPct))
		}
	}
	b.Text(float64(W)/2, float64(H-30), 10, "#64748B", "middle", "", "所有策略均运行于 --network=none 隔离只读容器 · 经零未来函数检验与盲测 Lockbox 门禁 · "+tradingDisclaimer)
	return b.PNG(ctx, fontPath)
}

// RenderBacktestTearSheetPNG renders an institutional backtest tear-sheet PNG with shaded blind Lockbox region.
func (s *Service) RenderBacktestTearSheetPNG(ctx context.Context, slug string) ([]byte, error) {
	_, info, err := s.QuantBacktestSummary(ctx, slug)
	if err != nil {
		return nil, err
	}
	return s.RenderBacktestTearSheetFromInfo(ctx, info)
}

// RenderBacktestTearSheetFromInfo renders the tear-sheet card from an already-fetched QuantStrategyInfo.
func (s *Service) RenderBacktestTearSheetFromInfo(ctx context.Context, info *QuantStrategyInfo) ([]byte, error) {
	if info == nil {
		return nil, errors.New("quant strategy report unavailable")
	}
	_, _, _, fontPath := s.snapshotMeta()
	pts := info.Verdict.Curve
	if len(pts) < 2 {
		return s.RenderQuantStrategiesPNG(ctx)
	}
	const W, H = 960, 580
	const plotX, plotY, plotW, plotH = 74.0, 198.0, 780.0, 300.0
	b := svgrender.New(W, H, "#090F1E")
	b.Rect(20, 20, float64(W-40), float64(H-40), "#0F172A", "#1E293B", 1.3, 14)

	fm := info.Verdict.FullMetrics
	om := info.Verdict.OOSMetrics
	s2 := info.Verdict.Stress2xMetrics

	b.Text(44, 52, 18, "#F8FAFC", "", "700", svgrender.FirstLine("策略回测战报 · "+info.Name+" ("+info.ID+")", 640, 18))
	badgeCol := "#34D399"
	badgeTxt := "LOCKBOX VERIFIED PASS"
	if !info.Verdict.Passed {
		badgeCol, badgeTxt = "#F59E0B", "SHADOW / PROBATION"
	}
	b.Text(float64(W-44), 51, 12, badgeCol, "end", "700", badgeTxt)
	b.Text(44, 72, 11, "#94A3B8", "", "", fmt.Sprintf("区间 %s ~ %s | 盲测切分日 %s | 零未来函数=%v | 2x成本年化 %+.1f%%",
		fm.StartDate, fm.EndDate, info.Verdict.TrainCutoffDate, info.Verdict.LookaheadOK, s2.CagrPct))

	// 4 Tear-Sheet KPI Cards
	kpiY, kpiH, kpiW, gap := 86.0, 74.0, 210.0, 14.0
	drawKPI := func(idx int, label, big, sub, col string) {
		x := 44.0 + float64(idx)*(kpiW+gap)
		b.Rect(x, kpiY, kpiW, kpiH, "#16213A", "#263554", 1.0, 10)
		b.Text(x+14, kpiY+20, 10, "#94A3B8", "", "600", label)
		b.Text(x+14, kpiY+46, 20, col, "", "700", svgrender.FirstLine(big, kpiW-24, 20))
		b.Text(x+14, kpiY+64, 10, "#CBD5E1", "", "", svgrender.FirstLine(sub, kpiW-24, 10))
	}
	drawKPI(0, "全区间年化 (CAGR)", fmt.Sprintf("%+.1f%%", fm.CagrPct), fmt.Sprintf("累计 %+.1f%% vs 基准 %+.1f%%", fm.TotalReturnPct, fm.BenchReturnPct), pnlColor(fm.CagrPct))
	drawKPI(1, "风险调整收益 (SHARPE)", fmt.Sprintf("%.2f", fm.Sharpe), fmt.Sprintf("Sortino %.2f · Calmar %.2f", fm.Sortino, fm.Calmar), "#38BDF8")
	drawKPI(2, "最大回撤 & 盈亏比", fmt.Sprintf("%.1f%%", fm.MaxDrawdownPct), fmt.Sprintf("胜率 %.0f%% · PF %.2f · %d笔", fm.WinRatePct, fm.ProfitFactor, fm.TotalTrades), "#FBBF24")
	drawKPI(3, "盲测 LOCKBOX (OOS)", fmt.Sprintf("Sh %.2f", om.Sharpe), fmt.Sprintf("收益 %+.1f%% vs 基准 %+.1f%%", om.TotalReturnPct, om.BenchReturnPct), pnlColor(om.TotalReturnPct-om.BenchReturnPct))

	// Legend
	b.Rect(44, 174, 14, 5, "#F59E0B", "", 0, 2)
	b.Text(64, 181, 11, "#E2E8F0", "", "600", fmt.Sprintf("策略净值 (%+.1f%%)", fm.TotalReturnPct))
	b.Rect(210, 174, 14, 5, "#38BDF8", "", 0, 2)
	b.Text(230, 181, 11, "#CBD5E1", "", "600", fmt.Sprintf("跨市场基准 (%+.1f%%)", fm.BenchReturnPct))
	b.Rect(380, 172, 14, 9, "#312E81", "#6366F1", 0.8, 2)
	b.Text(400, 181, 11, "#C4B5FD", "", "600", "紫色阴影 = Blind Lockbox 样本外盲测区")

	minY, maxY := -5.0, 5.0
	for _, p := range pts {
		minY = min(minY, min(p.NavPct, p.BenchPct))
		maxY = max(maxY, max(p.NavPct, p.BenchPct))
	}
	pad := max(2.0, (maxY-minY)*0.12)
	minY, maxY = minY-pad, maxY+pad

	b.Rect(plotX, plotY, plotW, plotH, "#0B1326", "#233250", 1.0, 6)
	xPx := func(i int) float64 { return plotX + float64(i)*plotW/float64(len(pts)-1) }
	yPx := func(v float64) float64 { return plotY + plotH - (v-minY)/(maxY-minY)*plotH }

	// Shaded Blind Lockbox OOS area
	if cutoff := info.Verdict.TrainCutoffDate; cutoff != "" {
		cutIdx := -1
		for i, p := range pts {
			if p.Date >= cutoff {
				cutIdx = i
				break
			}
		}
		if cutIdx > 0 && cutIdx < len(pts)-1 {
			cx := xPx(cutIdx)
			b.Rect(cx, plotY+1, plotX+plotW-cx-1, plotH-2, "#1E1B4B", "", 0, 0)
			b.Line(cx, plotY, cx, plotY+plotH, "#818CF8", 1.2, "4,3")
		}
	}

	for i := range 6 {
		v := minY + (maxY-minY)*float64(i)/5.0
		py := yPx(v)
		b.Line(plotX, py, plotX+plotW, py, "#1E293B", 0.8, "")
		b.Text(plotX-10, py+4, 10, "#94A3B8", "end", "", fmt.Sprintf("%+.0f%%", v))
	}
	b.Line(plotX, yPx(0), plotX+plotW, yPx(0), "#64748B", 1.1, "5,4")

	// Benchmark curve then Strategy curve on top
	drawLine := func(col string, sw float64, get func(QuantCurvePoint) float64) {
		var d strings.Builder
		for i, p := range pts {
			cmd := " L "
			if i == 0 {
				cmd = "M "
			}
			fmt.Fprintf(&d, "%s%.1f %.1f", cmd, xPx(i), yPx(get(p)))
		}
		b.Path(d.String(), "", col, sw)
		lv := get(pts[len(pts)-1])
		b.Circle(xPx(len(pts)-1), yPx(lv), 3.5, col, "#0F172A", 1.2)
		b.Text(plotX+plotW+8, yPx(lv)+4, 11, col, "", "700", fmt.Sprintf("%+.1f%%", lv))
	}
	drawLine("#38BDF8", 1.8, func(p QuantCurvePoint) float64 { return p.BenchPct })
	drawLine("#F59E0B", 2.8, func(p QuantCurvePoint) float64 { return p.NavPct })

	step := max(1, len(pts)/7)
	for i := 0; i < len(pts); i += step {
		lbl := pts[i].Date
		if len(lbl) >= 7 {
			lbl = lbl[:7]
		}
		b.Text(xPx(i), plotY+plotH+18, 10, "#94A3B8", "middle", "", lbl)
	}
	b.Text(float64(W)/2, float64(H-30), 10, "#64748B", "middle", "", tradingDisclaimer)
	return b.PNG(ctx, fontPath)
}

type pitchRankRow struct {
	pitch      model.TradingPitch
	curPrice   float64
	returnPct  float64
	hasLivePct bool
}

func selectLeaderboardHighlights(sortedRows []pitchRankRow) (best, worst pitchRankRow, hasWorst bool) {
	if len(sortedRows) == 0 {
		return pitchRankRow{}, pitchRankRow{}, false
	}
	var liveRows []pitchRankRow
	for _, r := range sortedRows {
		if r.hasLivePct {
			liveRows = append(liveRows, r)
		}
	}
	if len(liveRows) == 0 {
		return sortedRows[0], pitchRankRow{}, false
	}
	best = liveRows[0]
	if len(liveRows) >= 2 {
		worst = liveRows[len(liveRows)-1]
		hasWorst = true
	}
	return best, worst, hasWorst
}

// RenderPitchLeaderboardPNG renders a strictly channel-scoped "本群野生股神红黑榜" PNG
// ranking member stock pitches by live % return since pitch time.
func (s *Service) RenderPitchLeaderboardPNG(ctx context.Context, ch model.ChannelID) ([]byte, string, error) {
	if s == nil || s.store == nil {
		return nil, "", fmt.Errorf("trading service unavailable")
	}
	_, _, _, fontPath := s.snapshotMeta()
	pitches, err := s.store.ListChannelTradingPitches(ctx, ch, 25)
	if err != nil {
		return nil, "", err
	}
	if len(pitches) == 0 {
		return nil, "本群目前还没有群友荐股记录，平时聊到看好的标的随时可以推给我记账。", nil
	}
	syms := make([]string, 0, len(pitches))
	seen := make(map[string]bool, len(pitches))
	for _, p := range pitches {
		if p.Symbol != "" && !seen[p.Symbol] {
			seen[p.Symbol] = true
			syms = append(syms, p.Symbol)
		}
	}
	var quotes map[string]*market.Snapshot
	if s.mkt != nil && len(syms) > 0 {
		qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		quotes = s.mkt.FetchBatch(qCtx, syms)
		cancel()
	}
	rows := make([]pitchRankRow, 0, len(pitches))
	for _, p := range pitches {
		row := pitchRankRow{pitch: p}
		if q := quotes[p.Symbol]; q != nil && q.Price > 0 && p.PitchPrice > 0 {
			row.curPrice = q.Price
			row.returnPct = (q.Price/p.PitchPrice - 1) * 100.0
			row.hasLivePct = true
		}
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b pitchRankRow) int {
		if a.hasLivePct != b.hasLivePct {
			if a.hasLivePct {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(b.returnPct, a.returnPct), cmp.Compare(b.pitch.ID, a.pitch.ID))
	})
	best, worst, hasWorst := selectLeaderboardHighlights(rows)
	if len(rows) > 10 {
		rows = rows[:10]
	}

	const W = 940
	rowH := 48.0
	H := 230 + len(rows)*int(rowH) + 54
	b := svgrender.New(W, H, "#090F1E")
	b.Rect(20, 20, float64(W-40), float64(H-40), "#0F172A", "#1E293B", 1.3, 14)
	b.Raw(fmt.Sprintf(`<path d="M20,34A14,14 0 0 1 34,20H%dA14,14 0 0 1 %d,34V82H20Z" fill="#172038"/>`, W-34, W-20))
	b.Line(20, 82, float64(W-20), 82, "#F59E0B", 2.0, "")
	b.Text(44, 56, 20, "#F8FAFC", "", "700", "本群野生股神红黑榜 · PITCH LEADERBOARD")
	b.Text(float64(W-44), 56, 12, "#FBBF24", "end", "700", fmt.Sprintf("仅本群战绩 | %s", time.Now().In(market.ShanghaiLocation()).Format("01-02 15:04")))

	// Highlight top & bottom badges (computed from full live-quoted slice before top-10 table truncation)
	b.Rect(44, 98, 416, 66, "#1B2338", "#F59E0B", 1.1, 10)
	b.Text(58, 119, 11, "#FBBF24", "", "700", "红榜榜首 · 本群股神")
	bestLine := fmt.Sprintf("%s → %s (%+.2f%%)", best.pitch.MemberName, best.pitch.Name, best.returnPct)
	if !best.hasLivePct {
		bestLine = fmt.Sprintf("%s → %s (待刷新行情)", best.pitch.MemberName, best.pitch.Name)
	}
	b.Text(58, 146, 15, "#F8FAFC", "", "700", svgrender.FirstLine(bestLine, 390, 15))

	b.Rect(480, 98, 416, 66, "#13262A", "#34D399", 1.1, 10)
	b.Text(494, 119, 11, "#34D399", "", "700", "黑榜焦点 · 荣誉反指")
	worstLine := "暂无反指选手"
	if hasWorst {
		worstLine = fmt.Sprintf("%s → %s (%+.2f%%)", worst.pitch.MemberName, worst.pitch.Name, worst.returnPct)
	}
	b.Text(494, 146, 15, "#F8FAFC", "", "700", svgrender.FirstLine(worstLine, 390, 15))

	// Table header
	y := 196.0
	b.Rect(44, y-22, float64(W-88), 30, "#16213A", "#243352", 0.9, 6)
	b.Text(60, y-3, 11, "#94A3B8", "", "700", "#")
	b.Text(96, y-3, 11, "#94A3B8", "", "700", "荐股群友")
	b.Text(250, y-3, 11, "#94A3B8", "", "700", "标的")
	b.Text(460, y-3, 11, "#94A3B8", "", "700", "推荐价 → 现价")
	b.Text(670, y-3, 11, "#94A3B8", "", "700", "涨跌幅")
	b.Text(790, y-3, 11, "#94A3B8", "", "700", "状态")

	var sb strings.Builder
	sb.WriteString("本群野生股神红黑榜：\n")
	for i, r := range rows {
		ry := y + 14 + float64(i)*rowH
		bg := "#111B30"
		if i%2 == 1 {
			bg = "#142038"
		}
		b.Rect(44, ry, float64(W-88), rowH-6, bg, "#1E2D4A", 0.7, 6)
		rankCol := "#CBD5E1"
		if i == 0 {
			rankCol = "#FBBF24"
		} else if i == len(rows)-1 && len(rows) >= 2 && r.returnPct < 0 {
			rankCol = "#34D399"
		}
		b.Text(60, ry+26, 13, rankCol, "", "700", fmt.Sprintf("%d", i+1))
		b.Text(96, ry+26, 13, "#F8FAFC", "", "600", svgrender.FirstLine(r.pitch.MemberName, 140, 13))
		b.Text(250, ry+26, 13, "#E2E8F0", "", "600", svgrender.FirstLine(r.pitch.Name+" ("+r.pitch.Symbol+")", 198, 13))
		priceTxt := fmt.Sprintf("%.4g → --", r.pitch.PitchPrice)
		pctTxt := "--"
		pctCol := "#94A3B8"
		if r.hasLivePct {
			priceTxt = fmt.Sprintf("%.4g → %.4g", r.pitch.PitchPrice, r.curPrice)
			pctTxt = fmt.Sprintf("%+.2f%%", r.returnPct)
			pctCol = pnlColor(r.returnPct)
		}
		b.Text(460, ry+26, 12, "#CBD5E1", "", "", svgrender.FirstLine(priceTxt, 195, 12))
		b.Text(670, ry+26, 14, pctCol, "", "700", pctTxt)
		b.Text(790, ry+26, 11, "#94A3B8", "", "", pitchStatusZH(r.pitch.Status))
		fmt.Fprintf(&sb, "%d. %s 推 %s(%s): %s [%s]\n", i+1, r.pitch.MemberName, r.pitch.Name, r.pitch.Symbol, pctTxt, pitchStatusZH(r.pitch.Status))
	}
	b.Text(float64(W)/2, float64(H-30), 10, "#64748B", "middle", "", tradingDisclaimer)
	png, err := b.PNG(ctx, fontPath)
	return png, strings.TrimSpace(sb.String()), err
}
