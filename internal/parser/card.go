package parser

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"strings"

	xdraw "golang.org/x/image/draw"
	"golang.org/x/image/font"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/fixed"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/fontcache"
)

type platformTheme struct {
	Badge  string
	Accent color.RGBA
}

func themeForPlatform(p string) platformTheme {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case "bilibili":
		return platformTheme{Badge: "B站", Accent: color.RGBA{251, 114, 153, 255}}
	case "douyin":
		return platformTheme{Badge: "抖音", Accent: color.RGBA{22, 24, 35, 255}}
	case "xiaohongshu":
		return platformTheme{Badge: "小红书", Accent: color.RGBA{255, 36, 66, 255}}
	case "weibo":
		return platformTheme{Badge: "微博", Accent: color.RGBA{255, 130, 0, 255}}
	case "kuaishou":
		return platformTheme{Badge: "快手", Accent: color.RGBA{255, 73, 6, 255}}
	case "netease":
		return platformTheme{Badge: "网易云音乐", Accent: color.RGBA{194, 12, 12, 255}}
	case "twitter":
		return platformTheme{Badge: "X", Accent: color.RGBA{15, 20, 25, 255}}
	case "github":
		return platformTheme{Badge: "GitHub", Accent: color.RGBA{36, 41, 47, 255}}
	case "arxiv":
		return platformTheme{Badge: "arXiv", Accent: color.RGBA{179, 27, 27, 255}}
	case "huggingface":
		return platformTheme{Badge: "HuggingFace", Accent: color.RGBA{217, 119, 6, 255}}
	case "weixin":
		return platformTheme{Badge: "公众号", Accent: color.RGBA{7, 193, 96, 255}}
	default:
		return platformTheme{Badge: "网页", Accent: color.RGBA{37, 99, 235, 255}}
	}
}

// RenderLinkCard renders a compact, CJK-wrapped PNG preview card for a parsed link result,
// optionally embedding a decoded cover thumbnail. Shares the singleton TrueType font via fontcache.
func RenderLinkCard(res *Result, coverBytes []byte, fontPath string) ([]byte, error) {
	if res == nil {
		return nil, errors.New("parser.card: nil result")
	}
	if strings.TrimSpace(fontPath) == "" {
		return nil, errors.New("parser.card: font path is empty")
	}
	otf, err := fontcache.Load(fontPath)
	if err != nil {
		return nil, err
	}
	newFace := func(sz float64) (font.Face, error) {
		return opentype.NewFace(otf, &opentype.FaceOptions{
			Size:    sz,
			DPI:     72,
			Hinting: font.HintingFull,
		})
	}
	badgeFace, err := newFace(14)
	if err != nil {
		return nil, err
	}
	defer badgeFace.Close()
	titleFace, err := newFace(22)
	if err != nil {
		return nil, err
	}
	defer titleFace.Close()
	metaFace, err := newFace(14)
	if err != nil {
		return nil, err
	}
	defer metaFace.Close()
	bodyFace, err := newFace(16)
	if err != nil {
		return nil, err
	}
	defer bodyFace.Close()
	noteFace, err := newFace(13)
	if err != nil {
		return nil, err
	}
	defer noteFace.Close()

	const (
		cardW    = 820
		outerPad = 22
		innerPad = 26
	)
	contentW := cardW - outerPad*2 - innerPad*2
	theme := themeForPlatform(res.Platform)

	// Decode optional cover image.
	var coverImg image.Image
	coverH := 0
	if len(coverBytes) > 0 {
		if dec, _, derr := image.Decode(bytes.NewReader(coverBytes)); derr == nil && dec != nil {
			b := dec.Bounds()
			if b.Dx() >= 32 && b.Dy() >= 32 {
				coverImg = dec
				// Aspect-preserved height capped at [200, 360] for landscape and up to 440 for portrait covers.
				ratio := float64(b.Dy()) / float64(b.Dx())
				maxCoverH := 360
				if ratio > 1.05 {
					maxCoverH = 440
				}
				h := int(float64(contentW) * ratio)
				if h < 200 {
					h = 200
				}
				if h > maxCoverH {
					h = maxCoverH
				}
				coverH = h
			}
		}
	}

	titleText := strings.TrimSpace(res.Title)
	if titleText == "" {
		titleText = strings.TrimSpace(res.Author)
	}
	titleLines := wrapCardText(titleFace, titleText, contentW, 3)

	var metaParts []string
	if res.Author != "" {
		if res.Platform == "bilibili" {
			metaParts = append(metaParts, "UP: "+res.Author)
		} else {
			metaParts = append(metaParts, res.Author)
		}
	}
	if res.Stats != "" {
		metaParts = append(metaParts, res.Stats)
	}
	if res.PublishedAt != "" && res.Platform != "github" {
		metaParts = append(metaParts, res.PublishedAt)
	}
	metaLines := wrapCardText(metaFace, strings.Join(metaParts, "  ·  "), contentW, 2)

	bodyText := strings.TrimSpace(res.AISummary)
	bodyPrefix := ""
	if bodyText != "" {
		bodyPrefix = "AI 要点: "
	} else {
		bodyText = strings.TrimSpace(res.Summary)
	}
	bodyLines := wrapCardText(bodyFace, bodyPrefix+bodyText, contentW, 6)

	var quoteLines []string
	if res.Repost != nil && strings.TrimSpace(res.Repost.Summary) != "" {
		qHead := "转发原内容"
		if res.Repost.Author != "" {
			qHead = "转发 @" + res.Repost.Author
		}
		quoteLines = wrapCardText(metaFace, qHead+": "+res.Repost.Summary, contentW-28, 3)
	} else if strings.TrimSpace(res.PinnedComment) != "" {
		quoteLines = wrapCardText(metaFace, "UP置顶: "+strings.TrimSpace(res.PinnedComment), contentW-28, 2)
	} else if strings.TrimSpace(res.ArgueMsg) != "" {
		quoteLines = wrapCardText(metaFace, "官方提示: "+strings.TrimSpace(res.ArgueMsg), contentW-28, 2)
	}

	var footParts []string
	if len(res.Images) > 1 {
		footParts = append(footParts, fmt.Sprintf("图集 %d 张", len(res.Images)))
	}
	if res.Video != nil || (res.Platform == "bilibili" && res.VideoBvid != "") {
		if res.DurationSec > 0 {
			footParts = append(footParts, "视频 "+formatDuration(res.DurationSec))
		} else {
			footParts = append(footParts, "附带视频")
		}
	}
	footerText := strings.Join(footParts, " · ")

	// Compute dynamic canvas height.
	curH := outerPad + 8 + innerPad // top accent bar + padding
	curH += 30                      // badge header row
	if len(titleLines) > 0 {
		curH += 10 + len(titleLines)*30
	}
	if len(metaLines) > 0 {
		curH += 8 + len(metaLines)*22
	}
	if coverImg != nil && coverH > 0 {
		curH += 14 + coverH
	}
	if len(bodyLines) > 0 {
		curH += 14 + len(bodyLines)*24
	}
	if len(quoteLines) > 0 {
		curH += 12 + len(quoteLines)*21 + 18
	}
	if footerText != "" {
		curH += 14 + 22
	}
	curH += innerPad + outerPad
	if curH > 1300 {
		curH = 1300
	}

	bgCol := color.RGBA{241, 245, 249, 255}
	cardBg := color.RGBA{255, 255, 255, 255}
	borderCol := color.RGBA{226, 232, 240, 255}
	quoteBg := color.RGBA{248, 250, 252, 255}
	textDark := color.RGBA{15, 23, 42, 255}
	textBody := color.RGBA{51, 65, 85, 255}
	textMuted := color.RGBA{100, 116, 139, 255}
	white := color.RGBA{255, 255, 255, 255}

	dst := image.NewRGBA(image.Rect(0, 0, cardW, curH))
	xdraw.Draw(dst, dst.Bounds(), &image.Uniform{bgCol}, image.Point{}, xdraw.Src)

	// White card box with border and top platform accent bar.
	cardRect := image.Rect(outerPad, outerPad, cardW-outerPad, curH-outerPad)
	cardFillRect(dst, cardRect.Min.X, cardRect.Min.Y, cardRect.Max.X, cardRect.Max.Y, cardBg)
	cardStrokeRect(dst, cardRect.Min.X, cardRect.Min.Y, cardRect.Max.X, cardRect.Max.Y, borderCol)
	cardFillRect(dst, cardRect.Min.X, cardRect.Min.Y, cardRect.Max.X, cardRect.Min.Y+6, theme.Accent)

	x := outerPad + innerPad
	y := outerPad + 6 + innerPad

	// Platform pill badge.
	badgeW := measureFaceWidth(badgeFace, theme.Badge) + 22
	if badgeW < 54 {
		badgeW = 54
	}
	cardFillRect(dst, x, y, x+badgeW, y+26, theme.Accent)
	cardDrawText(dst, badgeFace, theme.Badge, x+11, y+18, white)
	y += 30

	// Title lines.
	if len(titleLines) > 0 {
		y += 10
		for _, ln := range titleLines {
			cardDrawText(dst, titleFace, ln, x, y+22, textDark)
			y += 30
		}
	}

	// Metadata lines.
	if len(metaLines) > 0 {
		y += 8
		for _, ln := range metaLines {
			cardDrawText(dst, metaFace, ln, x, y+15, textMuted)
			y += 22
		}
	}

	// Cover image (aspect center-crop scaled cleanly with BiLinear).
	if coverImg != nil && coverH > 0 && y+14+coverH < curH-outerPad-20 {
		y += 14
		dstRect := image.Rect(x, y, x+contentW, y+coverH)
		srcRect := centerCropRect(coverImg.Bounds(), contentW, coverH)
		xdraw.BiLinear.Scale(dst, dstRect, coverImg, srcRect, xdraw.Over, nil)
		cardStrokeRect(dst, dstRect.Min.X, dstRect.Min.Y, dstRect.Max.X, dstRect.Max.Y, borderCol)
		y += coverH
	}

	// Body summary lines.
	if len(bodyLines) > 0 {
		y += 14
		for _, ln := range bodyLines {
			if y+24 > curH-outerPad-16 {
				break
			}
			cardDrawText(dst, bodyFace, ln, x, y+17, textBody)
			y += 24
		}
	}

	// Quote / Repost / Pinned comment box.
	if len(quoteLines) > 0 {
		qBoxH := len(quoteLines)*21 + 16
		if y+12+qBoxH < curH-outerPad-12 {
			y += 12
			cardFillRect(dst, x, y, x+contentW, y+qBoxH, quoteBg)
			cardFillRect(dst, x, y, x+4, y+qBoxH, theme.Accent)
			qy := y + 8
			for _, ln := range quoteLines {
				cardDrawText(dst, metaFace, ln, x+14, qy+15, textMuted)
				qy += 21
			}
			y += qBoxH
		}
	}

	// Footer media summary.
	if footerText != "" && y+14+20 < curH-outerPad {
		y += 14
		cardDrawText(dst, noteFace, footerText, x, y+14, theme.Accent)
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, dst); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func centerCropRect(src image.Rectangle, dstW, dstH int) image.Rectangle {
	sw, sh := src.Dx(), src.Dy()
	if sw <= 0 || sh <= 0 || dstW <= 0 || dstH <= 0 {
		return src
	}
	srcAspect := float64(sw) / float64(sh)
	dstAspect := float64(dstW) / float64(dstH)
	if srcAspect > dstAspect {
		newW := int(float64(sh) * dstAspect)
		off := (sw - newW) / 2
		return image.Rect(src.Min.X+off, src.Min.Y, src.Min.X+off+newW, src.Max.Y)
	}
	newH := int(float64(sw) / dstAspect)
	off := (sh - newH) / 2
	return image.Rect(src.Min.X, src.Min.Y+off, src.Max.X, src.Min.Y+off+newH)
}

func wrapCardText(face font.Face, text string, maxWidthPx, maxLines int) []string {
	text = strings.TrimSpace(text)
	if text == "" || maxLines <= 0 {
		return nil
	}
	var lines []string
	for _, para := range strings.Split(text, "\n") {
		para = strings.TrimSpace(para)
		if para == "" {
			continue
		}
		var cur []rune
		for _, r := range []rune(para) {
			cand := string(append(cur, r))
			if measureFaceWidth(face, cand) > maxWidthPx && len(cur) > 0 {
				lines = append(lines, string(cur))
				if len(lines) >= maxLines {
					last := []rune(lines[maxLines-1])
					if len(last) > 2 {
						lines[maxLines-1] = string(last[:len(last)-1]) + "…"
					}
					return lines
				}
				cur = []rune{r}
			} else {
				cur = append(cur, r)
			}
		}
		if len(cur) > 0 {
			lines = append(lines, string(cur))
			if len(lines) >= maxLines {
				return lines[:maxLines]
			}
		}
	}
	return lines
}

func measureFaceWidth(face font.Face, s string) int {
	return font.MeasureString(face, s).Ceil()
}

func cardDrawText(img *image.RGBA, face font.Face, s string, x, y int, col color.Color) {
	d := &font.Drawer{
		Dst:  img,
		Src:  image.NewUniform(col),
		Face: face,
		Dot:  fixed.P(x, y),
	}
	d.DrawString(s)
}

func cardFillRect(img *image.RGBA, x0, y0, x1, y1 int, col color.RGBA) {
	b := img.Bounds()
	if x0 < b.Min.X {
		x0 = b.Min.X
	}
	if y0 < b.Min.Y {
		y0 = b.Min.Y
	}
	if x1 > b.Max.X {
		x1 = b.Max.X
	}
	if y1 > b.Max.Y {
		y1 = b.Max.Y
	}
	for y := y0; y < y1; y++ {
		for x := x0; x < x1; x++ {
			img.SetRGBA(x, y, col)
		}
	}
}

func cardStrokeRect(img *image.RGBA, x0, y0, x1, y1 int, col color.RGBA) {
	cardFillRect(img, x0, y0, x1, y0+1, col)
	cardFillRect(img, x0, y1-1, x1, y1, col)
	cardFillRect(img, x0, y0, x0+1, y1, col)
	cardFillRect(img, x1-1, y0, x1, y1, col)
}
