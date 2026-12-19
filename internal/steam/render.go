package steam

import (
	"cmp"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/svgrender"
	"github.com/iMMIQ/fatfish/internal/util"
)

func statusTheme(status string) (bg, fg string) {
	switch status {
	case StatusNewLow:
		return "#DC2626", "#FFFFFF" // Crimson red badge for NEW historical low
	case StatusMatchLow:
		return "#4C6B22", "#BEEE11" // Iconic Steam discount green for MATCH historical low
	case StatusNearLow:
		return "#B45309", "#FEF3C7" // Warm amber for near low
	case StatusOnSale:
		return "#1D4ED8", "#DBEAFE" // Blue for regular discount
	case StatusFree:
		return "#0F766E", "#CCFBF1"
	default:
		return "#334155", "#CBD5E1"
	}
}

// RenderGameCardPNG renders a single game's price & historical-low detail card in dark Steam aesthetic.
func (s *Service) RenderGameCardPNG(ctx context.Context, ev EvaluatedGame) ([]byte, error) {
	_, _, fontPath := s.snapshotCfg()
	g := ev.Game
	cacheKey := fmt.Sprintf("game|%d|%d|%d|%d|%s|%d|%d|%d",
		g.AppID, g.FinalFen, g.InitialFen, g.DiscountPct, ev.Status, ev.EffLowFen, ev.PrevHistLowFen, g.ReviewTotal)
	if cached, ok := s.renderCache.Get(cacheKey); ok {
		return cached, nil
	}

	const W = 900
	H := 380
	if g.ShortDesc != "" {
		H = 420
	}
	b := svgrender.New(W, H, "#1B2838")

	// Outer dark Steam card frame
	b.Rect(18, 18, float64(W-36), float64(H-36), "#16202D", "#2A475E", 1.5, 10)

	// Header strip
	b.Rect(18, 18, float64(W-36), 66, "#171A21", "", 0, 10)
	b.Text(40, 58, 16, "#66C0F4", "", "700", "STEAM 国区价格 · 史低监测")
	b.Text(float64(W-40), 58, 13, "#8F98A0", "end", "", fmt.Sprintf("AppID %d", g.AppID))

	// Game title + status pill
	titleY := 124.0
	b.Text(40, titleY, 26, "#FFFFFF", "", "700", svgrender.FirstLine(cmp.Or(g.NameCN, fmt.Sprintf("Steam App %d", g.AppID)), float64(W-220), 26))
	stBg, stFg := statusTheme(ev.Status)
	b.Rect(float64(W-162), titleY-24, 122, 32, stBg, "", 0, 6)
	b.Text(float64(W-101), titleY-3, 14, stFg, "middle", "700", ev.StatusLabel)

	// Subtitle metadata (reviews + release date)
	revText := "暂无 Steam 评价数据"
	if g.ReviewTotal > 0 {
		revText = fmt.Sprintf("好评率 %d%% · %s（%s 篇评测）",
			g.ReviewPct, cmp.Or(g.ReviewScoreDesc, localizeReviewDesc("", g.ReviewPct, g.ReviewTotal)), formatCommaInt(g.ReviewTotal))
	}
	metaLine := revText
	if g.ReleaseDate != "" {
		metaLine += "   |   发售：" + g.ReleaseDate
	}
	b.Text(40, 156, 13, "#8F98A0", "", "", svgrender.FirstLine(metaLine, float64(W-80), 13))

	// Price comparison panel (3 KPI boxes)
	boxY, boxH := 178.0, 118.0
	// Box 1: Live CN Price + Steam green discount badge
	b.Rect(40, boxY, 330, boxH, "#1E2D3E", "#2A475E", 1.0, 8)
	b.Text(58, boxY+28, 12, "#8F98A0", "", "600", "国区当前售价")
	if g.IsFree {
		b.Text(58, boxY+78, 30, "#A4D007", "", "700", "免费游玩")
	} else if g.FinalFen > 0 {
		priceX := 58.0
		if g.DiscountPct > 0 {
			b.Rect(58, boxY+44, 88, 42, "#4C6B22", "", 0, 5)
			b.Text(102, boxY+72, 22, "#BEEE11", "middle", "700", fmt.Sprintf("-%d%%", g.DiscountPct))
			priceX = 160.0
		}
		b.Text(priceX, boxY+76, 30, "#FFFFFF", "", "700", FormatYuan(g.FinalFen))
		if g.DiscountPct > 0 && g.InitialFen > g.FinalFen {
			b.Text(priceX, boxY+102, 13, "#738895", "", "", "原价 "+FormatYuan(g.InitialFen))
		} else {
			b.Text(priceX, boxY+102, 12, "#738895", "", "", "当前无促销折扣")
		}
	} else {
		b.Text(58, boxY+76, 22, "#94A3B8", "", "700", "暂无国区售价")
	}

	// Box 2: Historical Low
	b.Rect(386, boxY, 260, boxH, "#1E2D3E", "#2A475E", 1.0, 8)
	lowTitle := "历史最低价"
	if ev.Status == StatusNewLow && g.FinalFen > 0 && ev.EffLowFen > g.FinalFen {
		lowTitle = "前历史最低价"
	}
	b.Text(404, boxY+28, 12, "#8F98A0", "", "600", lowTitle)
	if ev.EffLowFen > 0 {
		b.Text(404, boxY+76, 30, "#66C0F4", "", "700", FormatYuan(ev.EffLowFen))
		lowSub := ev.EffLowSrc
		if !ev.EffLowAt.IsZero() {
			lowSub += " · " + ev.EffLowAt.Format("2006-01-02")
		}
		b.Text(404, boxY+102, 12, "#8F98A0", "", "", svgrender.FirstLine(lowSub, 226, 12))
	} else {
		b.Text(404, boxY+74, 20, "#64748B", "", "700", "暂无记录")
		b.Text(404, boxY+102, 12, "#64748B", "", "", "已开始本地追踪")
	}

	// Box 3: Delta vs Historical Low
	b.Rect(662, boxY, 198, boxH, "#1E2D3E", "#2A475E", 1.0, 8)
	b.Text(680, boxY+28, 12, "#8F98A0", "", "600", "与史低价差")
	deltaMain, deltaSub, deltaCol := gameCardDelta(ev)
	b.Text(680, boxY+76, 26, deltaCol, "", "700", deltaMain)
	b.Text(680, boxY+102, 12, "#8F98A0", "", "", svgrender.FirstLine(deltaSub, 164, 12))

	// Short description (if present)
	footY := 346.0
	if g.ShortDesc != "" {
		b.Line(40, 314, float64(W-40), 314, "#2A475E", 1.0, "")
		b.Text(40, 342, 13, "#C7D5E0", "", "", svgrender.FirstLine(g.ShortDesc, float64(W-80), 13))
		footY = 386.0
	}

	b.Text(40, footY, 11, "#64748B", "", "", fmt.Sprintf("https://store.steampowered.com/app/%d/  ·  数据更新 %s", g.AppID, time.Now().Format("01-02 15:04")))

	png, err := b.PNG(ctx, fontPath)
	if err == nil && len(png) > 0 {
		s.renderCache.Put(cacheKey, png)
	}
	return png, err
}

// RenderDealsBoardPNG renders a multi-row Steam historical-low deals board PNG.
func (s *Service) RenderDealsBoardPNG(ctx context.Context, title, subtitle string, deals []EvaluatedGame) ([]byte, error) {
	_, _, fontPath := s.snapshotCfg()
	if len(deals) == 0 {
		return nil, fmt.Errorf("steam: empty deals list")
	}
	if len(deals) > 12 {
		deals = deals[:12]
	}
	var keyB strings.Builder
	keyB.WriteString("deals|" + title)
	for _, d := range deals {
		fmt.Fprintf(&keyB, "|%d:%d:%s", d.Game.AppID, d.Game.FinalFen, d.Status)
	}
	if cached, ok := s.renderCache.Get(keyB.String()); ok {
		return cached, nil
	}

	const (
		W    = 960
		rowH = 66
	)
	H := 156 + len(deals)*rowH + 46
	b := svgrender.New(W, H, "#1B2838")

	b.Rect(16, 16, float64(W-32), float64(H-32), "#16202D", "#2A475E", 1.5, 10)
	b.Rect(16, 16, float64(W-32), 78, "#171A21", "", 0, 10)
	b.Text(40, 56, 24, "#FFFFFF", "", "700", cmp.Or(title, "STEAM 国区热门史低速报"))
	b.Text(40, 80, 12, "#66C0F4", "", "", cmp.Or(subtitle, "按热销度 · 口碑 · 折扣综合筛选"))
	b.Text(float64(W-40), 58, 12, "#8F98A0", "end", "", time.Now().Format("2006-01-02 15:04"))

	// Table column headers
	hdrY := 120.0
	b.Text(42, hdrY, 12, "#8F98A0", "", "600", "游戏名称 / 好评率")
	b.Text(535, hdrY, 12, "#8F98A0", "middle", "600", "状态")
	b.Text(645, hdrY, 12, "#8F98A0", "middle", "600", "折扣")
	b.Text(765, hdrY, 12, "#8F98A0", "end", "600", "现价 / 原价")
	b.Text(912, hdrY, 12, "#8F98A0", "end", "600", "历史最低")
	b.Line(34, hdrY+10, float64(W-34), hdrY+10, "#2A475E", 1.0, "")

	for i, d := range deals {
		g := d.Game
		ry := 142.0 + float64(i*rowH)
		rowBg := "#1B2838"
		if i%2 == 1 {
			rowBg = "#1F2F42"
		}
		b.Rect(34, ry, float64(W-68), float64(rowH-8), rowBg, "#24394E", 0.8, 6)

		// Title & reviews
		b.Text(48, ry+24, 15, "#FFFFFF", "", "700", svgrender.FirstLine(g.NameCN, 420, 15))
		sub := fmt.Sprintf("AppID %d", g.AppID)
		if g.ReviewTotal > 0 {
			sub = fmt.Sprintf("%s %d%% (%s 篇) · AppID %d",
				cmp.Or(g.ReviewScoreDesc, localizeReviewDesc("", g.ReviewPct, g.ReviewTotal)),
				g.ReviewPct, formatCommaInt(g.ReviewTotal), g.AppID)
		}
		b.Text(48, ry+46, 11, "#8F98A0", "", "", svgrender.FirstLine(sub, 420, 11))

		// Status badge
		stBg, stFg := statusTheme(d.Status)
		b.Rect(496, ry+15, 78, 26, stBg, "", 0, 5)
		b.Text(535, ry+33, 12, stFg, "middle", "700", d.StatusLabel)

		// Discount badge
		if g.DiscountPct > 0 {
			b.Rect(610, ry+15, 70, 26, "#4C6B22", "", 0, 5)
			b.Text(645, ry+33, 13, "#BEEE11", "middle", "700", fmt.Sprintf("-%d%%", g.DiscountPct))
		} else {
			b.Text(645, ry+33, 12, "#64748B", "middle", "", "原价")
		}

		// Live price / original price
		b.Text(765, ry+26, 17, "#FFFFFF", "end", "700", FormatYuan(g.FinalFen))
		if g.InitialFen > g.FinalFen {
			b.Text(765, ry+46, 11, "#738895", "end", "", "原 "+FormatYuan(g.InitialFen))
		}

		// Historical low
		if d.EffLowFen > 0 {
			b.Text(912, ry+26, 15, "#66C0F4", "end", "700", FormatYuan(d.EffLowFen))
			dateStr := d.EffLowSrc
			if !d.EffLowAt.IsZero() {
				dateStr = d.EffLowAt.Format("2006-01-02")
			}
			b.Text(912, ry+46, 10, "#8F98A0", "end", "", util.ClipRunes(dateStr, 14))
		} else {
			b.Text(912, ry+34, 12, "#64748B", "end", "", "暂无记录")
		}
	}

	b.Text(float64(W)/2, float64(H-28), 11, "#64748B", "middle", "", "数据来源：Steam 国区商店 + ITAD/Augmented Steam 历史低价库 · 可直接点名某款游戏订阅蹲守")
	png, err := b.PNG(ctx, fontPath)
	if err == nil && len(png) > 0 {
		s.renderCache.Put(keyB.String(), png)
	}
	return png, err
}

// RenderWatchlistPNG renders a channel-scoped Steam watchlist status summary card.
func (s *Service) RenderWatchlistPNG(ctx context.Context, watches []model.SteamWatch, evals map[int64]EvaluatedGame) ([]byte, error) {
	_, _, fontPath := s.snapshotCfg()
	if len(watches) == 0 {
		return nil, fmt.Errorf("steam: empty watchlist")
	}
	if len(watches) > 15 {
		watches = watches[:15]
	}

	const (
		W    = 960
		rowH = 62
	)
	H := 148 + len(watches)*rowH + 42
	b := svgrender.New(W, H, "#1B2838")

	b.Rect(16, 16, float64(W-32), float64(H-32), "#16202D", "#2A475E", 1.5, 10)
	b.Rect(16, 16, float64(W-32), 72, "#171A21", "", 0, 10)
	b.Text(40, 54, 22, "#FFFFFF", "", "700", fmt.Sprintf("本群 STEAM 史低蹲守清单（共 %d 款）", len(watches)))
	b.Text(float64(W-40), 54, 12, "#8F98A0", "end", "", time.Now().Format("2006-01-02 15:04"))

	hdrY := 112.0
	b.Text(42, hdrY, 12, "#8F98A0", "", "600", "#ID / 游戏 / 蹲守条件")
	b.Text(590, hdrY, 12, "#8F98A0", "middle", "600", "状态")
	b.Text(745, hdrY, 12, "#8F98A0", "end", "600", "国区现价")
	b.Text(912, hdrY, 12, "#8F98A0", "end", "600", "历史最低")
	b.Line(34, hdrY+10, float64(W-34), hdrY+10, "#2A475E", 1.0, "")

	for i, w := range watches {
		ry := 132.0 + float64(i*rowH)
		rowBg := "#1B2838"
		if i%2 == 1 {
			rowBg = "#1F2F42"
		}
		b.Rect(34, ry, float64(W-68), float64(rowH-8), rowBg, "#24394E", 0.8, 6)

		ev, hasEval := evals[w.AppID]
		name := cmp.Or(w.GameName, fmt.Sprintf("AppID %d", w.AppID))
		if hasEval && ev.Game.NameCN != "" {
			name = ev.Game.NameCN
		}
		b.Text(48, ry+23, 15, "#FFFFFF", "", "700", svgrender.FirstLine(fmt.Sprintf("#%d  %s", w.ID, name), 475, 15))
		cond := watchConditionLabel(w)
		if w.CreatorName != "" {
			cond += " · " + w.CreatorName
		}
		b.Text(48, ry+43, 11, "#8F98A0", "", "", svgrender.FirstLine(cond, 475, 11))

		if hasEval && ev.Game.FinalFen > 0 {
			stBg, stFg := statusTheme(ev.Status)
			b.Rect(550, ry+14, 80, 26, stBg, "", 0, 5)
			b.Text(590, ry+32, 12, stFg, "middle", "700", ev.StatusLabel)

			priceText := FormatYuan(ev.Game.FinalFen)
			if ev.Game.DiscountPct > 0 {
				priceText += fmt.Sprintf(" (-%d%%)", ev.Game.DiscountPct)
			}
			b.Text(745, ry+32, 14, "#FFFFFF", "end", "700", priceText)

			if ev.EffLowFen > 0 {
				b.Text(912, ry+32, 14, "#66C0F4", "end", "700", FormatYuan(ev.EffLowFen))
			} else {
				b.Text(912, ry+32, 12, "#64748B", "end", "", "待采集")
			}
		} else {
			b.Text(590, ry+32, 12, "#64748B", "middle", "", "待同步")
			b.Text(745, ry+32, 12, "#64748B", "end", "", "—")
			b.Text(912, ry+32, 12, "#64748B", "end", "", "—")
		}
	}

	b.Text(float64(W)/2, float64(H-24), 11, "#64748B", "middle", "", "后台纯 Go 静默轮询 · 命中条件自动提醒（同一促销周期不重复刷屏）")
	return b.PNG(ctx, fontPath)
}

func gameCardDelta(ev EvaluatedGame) (main, sub, col string) {
	main, sub, col = "—", "等待更多价格样本", "#94A3B8"
	g := ev.Game
	compareLow := ev.EffLowFen
	if ev.Status == StatusNewLow && ev.PrevHistLowFen > 0 && g.FinalFen < ev.PrevHistLowFen {
		compareLow = ev.PrevHistLowFen
	}
	if !g.IsFree && g.FinalFen > 0 && compareLow > 0 {
		diff := g.FinalFen - compareLow
		switch {
		case diff < 0:
			return "-" + FormatYuan(-diff), "低于前史低，值得冲", "#F87171"
		case diff <= matchLowTolFen:
			if ev.Status == StatusNewLow {
				return "¥0", "刚刷新历史最低价", "#F87171"
			}
			return "¥0", "已追平历史最低价", "#BEEE11"
		default:
			pctMore := float64(diff) * 100.0 / float64(compareLow)
			return "+" + FormatYuan(diff), fmt.Sprintf("比史低贵 %.0f%%", pctMore), "#FBBF24"
		}
	}
	return main, sub, col
}

func watchConditionLabel(w model.SteamWatch) string {
	switch w.Mode {
	case ModeNewLow:
		return "仅新史低提醒"
	case ModeTargetPrice:
		return fmt.Sprintf("跌破 %s 提醒", FormatYuan(w.TargetPriceFen))
	case ModeDiscountPct:
		return fmt.Sprintf("折扣 ≥ -%d%% 提醒", w.MinDiscountPct)
	default:
		return "平史低/新史低提醒"
	}
}

func formatCommaInt(n int) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var out []byte
	rem := len(s) % 3
	if rem > 0 {
		out = append(out, s[:rem]...)
	}
	for i := rem; i < len(s); i += 3 {
		if len(out) > 0 {
			out = append(out, ',')
		}
		out = append(out, s[i:i+3]...)
	}
	return string(out)
}
