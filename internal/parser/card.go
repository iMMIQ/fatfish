package parser

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"net/http"
	"slices"
	"strings"

	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/svgrender"
)

type platformTheme struct{ badge, accent string }

var platformThemes = map[string]platformTheme{
	"bilibili": {"B站", "#FB7299"}, "douyin": {"抖音", "#161823"},
	"xiaohongshu": {"小红书", "#FF2442"}, "weibo": {"微博", "#FF8200"},
	"kuaishou": {"快手", "#FF4906"}, "netease": {"网易云音乐", "#C20C0C"},
	"twitter": {"X", "#0F1419"}, "github": {"GitHub", "#24292F"},
	"arxiv": {"arXiv", "#B31B1B"}, "huggingface": {"HuggingFace", "#D97706"},
	"weixin": {"公众号", "#07C160"},
}

func prepareCover(raw []byte, contentW int) ([]byte, string, int) {
	if len(raw) == 0 {
		return nil, "", 0
	}
	mime := http.DetectContentType(raw)
	if mime != "image/png" && mime != "image/jpeg" {
		img, _, err := image.Decode(bytes.NewReader(raw))
		if err != nil {
			return nil, "", 0
		}
		var buf bytes.Buffer
		if png.Encode(&buf, img) != nil {
			return nil, "", 0
		}
		raw, mime = buf.Bytes(), "image/png"
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfg.Width < 32 || cfg.Height < 32 {
		return nil, "", 0
	}
	ratio := float64(cfg.Height) / float64(cfg.Width)
	maxH := 360
	if ratio > 1.05 {
		maxH = 440
	}
	return raw, mime, max(200, min(maxH, int(float64(contentW)*ratio)))
}

// RenderLinkCard renders a compact, CJK-wrapped PNG preview card for a parsed link result,
// optionally embedding a rounded cover thumbnail via svgrender.
func RenderLinkCard(res *Result, coverBytes []byte, fontPath string) ([]byte, error) {
	if res == nil {
		return nil, errors.New("parser.card: nil result")
	}
	if strings.TrimSpace(fontPath) == "" {
		return nil, errors.New("parser.card: font path is empty")
	}
	const cardW, outerPad, innerPad = 820, 22, 26
	const contentW = cardW - outerPad*2 - innerPad*2
	theme, ok := platformThemes[strings.ToLower(strings.TrimSpace(res.Platform))]
	if !ok {
		theme = platformTheme{"网页", "#2563EB"}
	}
	coverRaw, coverMime, coverH := prepareCover(coverBytes, contentW)

	titleLines, _ := svgrender.WrapText(cmp.Or(strings.TrimSpace(res.Title), strings.TrimSpace(res.Author)), contentW, 22, 3)
	author, pub := res.Author, res.PublishedAt
	if author != "" && res.Platform == "bilibili" {
		author = "UP: " + author
	}
	if res.Platform == "github" {
		pub = ""
	}
	meta := strings.Join(slices.DeleteFunc([]string{author, res.Stats, pub}, func(s string) bool { return s == "" }), "  ·  ")
	metaLines, _ := svgrender.WrapText(meta, contentW, 14, 2)

	body := strings.TrimSpace(res.Summary)
	if ai := strings.TrimSpace(res.AISummary); ai != "" {
		body = "AI 要点: " + ai
	}
	bodyLines, _ := svgrender.WrapText(body, contentW, 16, 6)

	quote, qMax := "", 2
	switch {
	case res.Repost != nil && strings.TrimSpace(res.Repost.Summary) != "":
		head := "转发原内容"
		if res.Repost.Author != "" {
			head = "转发 @" + res.Repost.Author
		}
		quote, qMax = head+": "+res.Repost.Summary, 3
	case strings.TrimSpace(res.PinnedComment) != "":
		quote = "UP置顶: " + strings.TrimSpace(res.PinnedComment)
	case strings.TrimSpace(res.ArgueMsg) != "":
		quote = "官方提示: " + strings.TrimSpace(res.ArgueMsg)
	}
	quoteLines, _ := svgrender.WrapText(quote, contentW-28, 14, qMax)

	var foot []string
	if len(res.Images) > 1 {
		foot = append(foot, fmt.Sprintf("图集 %d 张", len(res.Images)))
	}
	if res.Video != nil || (res.Platform == "bilibili" && res.VideoBvid != "") {
		vid := "附带视频"
		if res.DurationSec > 0 {
			vid = "视频 " + formatDuration(res.DurationSec)
		}
		foot = append(foot, vid)
	}
	footerText := strings.Join(foot, " · ")
	urlMaxW := float64(contentW)
	if footerText != "" {
		urlMaxW = max(160.0, urlMaxW-svgrender.TextWidth(footerText, 13)-24)
	}
	urlFooter := strings.TrimSpace(cmp.Or(res.CanonicalURL, res.OriginalURL))
	if ul, _ := svgrender.WrapText(urlFooter, urlMaxW, 12, 1); len(ul) > 0 {
		urlFooter = ul[0]
	}

	curH := outerPad*2 + innerPad*2 + 38
	for _, s := range [][3]int{{len(titleLines), 10, 31}, {len(metaLines), 8, 22}, {coverH, 14, 1}, {len(bodyLines), 14, 25}, {len(quoteLines), 30, 21}} {
		if s[0] > 0 {
			curH += s[1] + s[0]*s[2]
		}
	}
	if footerText != "" || urlFooter != "" {
		curH += 38
	}
	curH = min(1300, curH)
	maxY := curH - outerPad - 12

	b := svgrender.New(cardW, curH, "#F1F5F9")
	b.Rect(outerPad, outerPad, cardW-outerPad*2, float64(curH-outerPad*2), "#FFFFFF", "#E2E8F0", 1.2, 8)
	b.Path(fmt.Sprintf("M %d,%d A 8,8 0 0 1 %d,%d H %d A 8,8 0 0 1 %d,%d Z",
		outerPad, outerPad+8, outerPad+8, outerPad, cardW-outerPad-8, cardW-outerPad, outerPad+8), theme.accent, "", 0)

	x, y := float64(outerPad+innerPad), float64(outerPad+8+innerPad)
	badgeW := max(56.0, svgrender.TextWidth(theme.badge, 13)+24)
	b.Rect(x, y, badgeW, 26, theme.accent, "", 0, 13)
	b.Text(x+badgeW/2, y+17.5, 13, "#FFFFFF", "middle", "700", theme.badge)
	y += 30

	drawLines := func(lines []string, gap, sz, lh int, col, weight string) {
		if len(lines) == 0 {
			return
		}
		y += float64(gap)
		for _, ln := range lines {
			if int(y)+lh > maxY {
				break
			}
			b.Text(x, y+float64(sz), sz, col, "", weight, ln)
			y += float64(lh)
		}
	}
	drawLines(titleLines, 10, 22, 31, "#0F172A", "700")
	drawLines(metaLines, 8, 14, 22, "#64748B", "")
	if coverH > 0 && int(y)+14+coverH < maxY {
		y += 14
		b.Image(x, y, contentW, float64(coverH), coverMime, coverRaw, 10)
		b.Rect(x, y, contentW, float64(coverH), "", "#E2E8F0", 1, 10)
		y += float64(coverH)
	}
	drawLines(bodyLines, 14, 16, 25, "#334155", "")
	if len(quoteLines) > 0 {
		if qH := float64(len(quoteLines)*21 + 16); int(y+12+qH) < maxY {
			y += 12
			b.Rect(x, y, contentW, qH, "#F8FAFC", "#E2E8F0", 0.8, 8)
			b.Rect(x, y, 4, qH, theme.accent, "", 0, 2)
			for i, ln := range quoteLines {
				b.Text(x+14, y+23+float64(i*21), 14, "#475569", "", "", ln)
			}
			y += qH
		}
	}
	if (footerText != "" || urlFooter != "") && int(y)+34 < curH-outerPad {
		y += 16
		if footerText != "" {
			b.Text(x, y+14, 13, theme.accent, "", "600", footerText)
		}
		if urlFooter != "" {
			b.Text(x+contentW, y+14, 12, "#94A3B8", "end", "", urlFooter)
		}
	}
	return b.PNG(context.Background(), fontPath)
}
