package gazette

import (
	"cmp"
	"context"
	"fmt"

	"github.com/iMMIQ/fatfish/internal/svgrender"
	"github.com/iMMIQ/fatfish/internal/util"
)

// RenderPNG renders WeeklyReport as a collectible warm-newsprint Sunday tabloid PNG via svgrender.
func (s *Service) RenderPNG(ctx context.Context, rep *WeeklyReport) ([]byte, error) {
	if rep == nil {
		return nil, fmt.Errorf("gazette: nil report")
	}
	s.mu.RLock()
	fontPath := s.fontPath
	s.mu.RUnlock()
	cacheKey := fmt.Sprintf("%s|%s|%d|%d|%s|%s|%d|%s|%s",
		rep.ChannelID, rep.PeriodLabel, rep.TotalMsgs, rep.ActiveMembers,
		rep.Headline, rep.Subhead, len(rep.Flags), rep.BotTravelBill, rep.BotTradingBill)
	if cached, ok := s.renderCache.Get(cacheKey); ok {
		return cached, nil
	}

	const W = 940
	hlCount := max(len(rep.Highlights), 1)
	flagRows := min(len(rep.Flags), 3)
	billLines := 0
	if rep.BotTravelBill != "" {
		billLines++
	}
	if rep.BotTradingBill != "" {
		billLines++
	}
	H := 430 + hlCount*34 + max(flagRows, 1)*32 + max(billLines, 1)*28 + 80
	b := svgrender.New(W, H, "#F3EDE0")

	// Newsprint sheet border
	b.Rect(22, 22, float64(W-44), float64(H-44), "#FAF6EE", "#292524", 2.0, 6)
	b.Rect(28, 28, float64(W-56), float64(H-56), "none", "#A8A29E", 0.8, 4)

	// Masthead
	b.Rect(42, 42, float64(W-84), 68, "#1C1917", "", 0, 4)
	b.Text(62, 84, 28, "#FAF6EE", "", "700", "大肥鱼 · 本群抽象周刊")
	b.Rect(float64(W-215), 54, 155, 22, "#B91C1C", "", 0, 3)
	b.Text(float64(W-137), 69, 11, "#FAF6EE", "middle", "700", "ISSUE "+rep.IssueLabel)
	b.Text(float64(W-60), 96, 11, "#D6D3D1", "end", "", rep.PeriodLabel+" · 本群专供")

	// Front-page headline block
	b.Line(42, 122, float64(W-42), 122, "#1C1917", 2.0, "")
	b.Text(52, 158, 23, "#1C1917", "", "700", svgrender.FirstLine(cmp.Or(rep.Headline, "本周群聊风平浪静，大家都在认真摸鱼"), float64(W-104), 23))
	b.Text(52, 182, 12, "#57534E", "", "", svgrender.FirstLine(rep.Subhead, float64(W-104), 12))
	b.Line(42, 196, float64(W-42), 196, "#78716C", 1.0, "4,3")

	// 4 Award cards
	cardY, cardH, cardW, gap := 212.0, 96.0, 204.0, 13.0
	drawAward := func(idx int, stamp, accent, title, detail string) {
		x := 42.0 + float64(idx)*(cardW+gap)
		b.Rect(x, cardY, cardW, cardH, "#F5EFE3", "#D6CFC2", 1.0, 6)
		b.Rect(x+10, cardY+10, 96, 20, accent, "", 0, 3)
		b.Text(x+58, cardY+24, 10, "#FAF6EE", "middle", "700", stamp)
		b.Text(x+12, cardY+54, 16, "#1C1917", "", "700", svgrender.FirstLine(title, cardW-24, 16))
		b.Text(x+12, cardY+78, 11, "#57534E", "", "", svgrender.FirstLine(detail, cardW-24, 11))
	}

	talkTop, talkSub := "虚位以待", fmt.Sprintf("全群 %d 条 / %d 人", rep.TotalMsgs, rep.ActiveMembers)
	if len(rep.TopTalkers) > 0 {
		talkTop = rep.TopTalkers[0].Name
		talkSub = fmt.Sprintf("狂发 %d 条 · 占比 %.0f%%", rep.TopTalkers[0].Count, float64(rep.TopTalkers[0].Count)*100/float64(max(rep.TotalMsgs, 1)))
	}
	drawAward(0, "水群劳模", "#B91C1C", talkTop, talkSub)

	owlTop, owlSub := "全员养生", "02:00-05:00 无人修仙"
	if rep.NightOwl.Count > 0 {
		owlTop = rep.NightOwl.Name
		owlSub = fmt.Sprintf("凌晨 2-5 点出没 %d 条", rep.NightOwl.Count)
	}
	drawAward(1, "凌晨修仙王", "#1D4ED8", owlTop, owlSub)

	echoTop, echoSub := "暂无复读圣经", "本周大家各聊各的"
	if rep.TopEchoPhrase.Users >= 2 {
		echoTop = "「" + util.ClipRunes(rep.TopEchoPhrase.Phrase, 10) + "」"
		echoSub = fmt.Sprintf("%d 人接龙 · 出现 %d 次", rep.TopEchoPhrase.Users, rep.TopEchoPhrase.Count)
	}
	drawAward(2, "最强复读机", "#0F766E", echoTop, echoSub)

	recTop, recSub := "稳如老狗", "本周零手滑撤回"
	if rep.RecallKing.Count > 0 {
		recTop = rep.RecallKing.Name
		recSub = fmt.Sprintf("神秘撤回 %d 次", rep.RecallKing.Count)
	}
	drawAward(3, "手滑撤回王", "#B45309", recTop, recSub)

	// Section 1: Weekly Highlights / Digest Quotes
	curY := cardY + cardH + 26
	b.Text(46, curY, 14, "#B91C1C", "", "700", "■ 本周名场面 & 群聊精选")
	b.Line(42, curY+8, float64(W-42), curY+8, "#292524", 1.2, "")
	curY += 28
	if len(rep.Highlights) == 0 {
		b.Text(52, curY, 12, "#78716C", "", "", "本周群聊摘要尚在沉淀中，继续高强度水群即可自动收录名场面。")
		curY += 30
	} else {
		for _, hl := range rep.Highlights {
			b.Text(52, curY, 13, "#292524", "", "", "• "+svgrender.FirstLine(hl, float64(W-108), 13))
			curY += 30
		}
	}

	// Section 2: Flag Court
	curY += 10
	b.Text(46, curY, 14, "#0F766E", "", "700", "■ 立 Flag 小本本 & 破功现场")
	b.Line(42, curY+8, float64(W-42), curY+8, "#292524", 1.2, "")
	curY += 28
	if len(rep.Flags) == 0 {
		b.Text(52, curY, 12, "#78716C", "", "", "本周暂无人立下高危 Flag（欢迎随时发誓早睡、戒奶茶或跌破销户）。")
		curY += 30
	} else {
		for i, f := range rep.Flags {
			if i >= 3 {
				break
			}
			badge := "[观测中]"
			col := "#44403C"
			if f.Status == "busted" {
				badge, col = "[当场破功]", "#B91C1C"
			} else if f.Status == "checked" {
				badge, col = "[已回访]", "#0F766E"
			}
			line := fmt.Sprintf("%s %s：「%s」", badge, f.MemberName, util.ClipRunes(f.Quote, 40))
			b.Text(52, curY, 13, col, "", "600", svgrender.FirstLine(line, float64(W-108), 13))
			curY += 30
		}
	}

	// Footer: Bot's own travel & trading bill
	curY += 12
	billH := float64(max(billLines, 1)*26 + 44)
	b.Rect(42, curY, float64(W-84), billH, "#ECE5D5", "#A8A29E", 1.0, 6)
	b.Text(56, curY+22, 12, "#1C1917", "", "700", "大肥鱼本周私人摸鱼账单")
	by := curY + 44
	if rep.BotTravelBill != "" {
		b.Text(56, by, 12, "#44403C", "", "", svgrender.FirstLine("✈ "+rep.BotTravelBill, float64(W-116), 12))
		by += 24
	}
	if rep.BotTradingBill != "" {
		b.Text(56, by, 12, "#44403C", "", "", svgrender.FirstLine("📈 "+rep.BotTradingBill, float64(W-116), 12))
	}
	if rep.BotTravelBill == "" && rep.BotTradingBill == "" {
		b.Text(56, by, 12, "#78716C", "", "", "本周专心在水群里当活人观察员。")
	}

	b.Text(float64(W)/2, float64(H-34), 10, "#78716C", "middle", "", "大肥鱼本群抽象周刊 · 纯本地统计 · 仅供群友娱乐吃瓜")
	pngBytes, err := b.PNG(ctx, fontPath)
	if err == nil && len(pngBytes) > 0 {
		s.renderCache.Put(cacheKey, pngBytes)
	}
	return pngBytes, err
}
