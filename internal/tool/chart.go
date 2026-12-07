package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"

	"github.com/iMMIQ/fatfish/internal/svgrender"
)

// ChartRenderer renders publication-grade PNG charts, tables, cards, and structural diagrams
// via SVG + Graphviz DOT with CJK font support and zero CGO.
type ChartRenderer struct{ fontPath string }

func NewChartRenderer(fontPath string) *ChartRenderer { return &ChartRenderer{fontPath: fontPath} }

// VerifyFont validates that the configured .ttf font exists and is non-empty.
func (c *ChartRenderer) VerifyFont() error {
	if strings.TrimSpace(c.fontPath) == "" {
		return errors.New("chart: empty font path")
	}
	info, err := os.Stat(c.fontPath)
	if err != nil {
		return fmt.Errorf("chart: font %s: %w", c.fontPath, err)
	}
	if info.IsDir() || info.Size() == 0 {
		return fmt.Errorf("chart: invalid font file %s", c.fontPath)
	}
	return nil
}

func (c *ChartRenderer) newSVG(w, h int, bg string) *svgrender.Builder {
	b := svgrender.New(w, h, bg)
	b.Raw(`<g font-family="Noto Sans SC">`)
	return b
}

func (c *ChartRenderer) renderSVG(b *svgrender.Builder) ([]byte, error) {
	if err := c.VerifyFont(); err != nil {
		return nil, err
	}
	b.Raw(`</g>`)
	return b.PNG(context.Background(), c.fontPath)
}

var (
	emojiRepl = strings.NewReplacer(
		"✅", "✓", "☑", "✓", "✔", "✓", "❌", "×", "❎", "×", "✖", "×",
		"⚠", "[!]", "⭐", "★", "🌟", "★", "➡", "→", "⬅", "←", "⬆", "↑", "⬇", "↓",
	)
	chartColors = []string{"#2563EB", "#DC2626", "#059669", "#D97706", "#7C3AED", "#0E7490"}
)

// sanitizeText maps common indicator emojis to NotoSansSC symbols and drops tofu-causing emojis/joiners.
func (c *ChartRenderer) sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range emojiRepl.Replace(s) {
		switch {
		case r == '\uFE0E' || r == '\uFE0F' || r == '\u200D' || r == '\u200B' || r == '\r' ||
			(r >= 0x1F000 && r <= 0x1FAFF) || (r >= 0x2300 && r <= 0x23FF):
		case r == ' ' || r == '\t':
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
		default:
			b.WriteRune(r)
			lastSpace = false
		}
	}
	return strings.TrimSpace(b.String())
}

type Series struct {
	Name   string
	Values []float64
}

type Candle struct {
	Label                          string
	Open, High, Low, Close, Volume float64
}

func allFinite(vals ...float64) bool {
	for _, v := range vals {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

type xyFrame struct {
	b              *svgrender.Builder
	x0, y0, pw, ph float64
	minY, maxY     float64
	maxN           int
}

func (f *xyFrame) yPx(v float64) float64 { return f.y0 + f.ph - (v-f.minY)/(f.maxY-f.minY)*f.ph }

func (f *xyFrame) xPx(i int, centered bool) float64 {
	if centered {
		return f.x0 + (float64(i)+0.5)*f.pw/float64(f.maxN)
	}
	return pick(f.maxN <= 1, f.x0+f.pw/2, f.x0+float64(i)*f.pw/float64(max(1, f.maxN-1)))
}

func (f *xyFrame) drawGrid(fmtY func(float64) string) {
	f.b.Rect(f.x0, f.y0, f.pw, f.ph, "#F8FAFC", "", 0, 0)
	for i := range 6 {
		val := f.minY + (f.maxY-f.minY)*float64(i)/5.0
		py := f.yPx(val)
		f.b.Line(f.x0, py, f.x0+f.pw, py, "#E5E7EB", 1, "")
		f.b.Text(f.x0-10, py+4, 12, "#6B7280", "end", "", fmtY(val))
	}
	f.b.Line(f.x0, f.y0, f.x0, f.y0+f.ph, "#9CA3AF", 1.2, "")
	f.b.Line(f.x0, f.y0+f.ph, f.x0+f.pw, f.y0+f.ph, "#9CA3AF", 1.2, "")
}

func (f *xyFrame) drawXLabels(c *ChartRenderer, labels []string, y float64, centered, compactDate bool, maxTicks int) {
	step := pick(f.maxN > maxTicks+2, int(math.Ceil(float64(f.maxN)/float64(maxTicks))), 1)
	for i := 0; i < f.maxN; i += step {
		lbl := fmt.Sprintf("%d", i+1)
		if i < len(labels) {
			lbl = cmp.Or(c.sanitizeText(labels[i]), lbl)
		}
		if compactDate && len(lbl) == 10 && lbl[4] == '-' && lbl[7] == '-' {
			lbl = lbl[5:]
		}
		f.b.Text(f.xPx(i, centered), y, 12, "#6B7280", "middle", "", lbl)
	}
}

func polyPath(pts [][2]float64) string {
	var d strings.Builder
	for i, p := range pts {
		fmt.Fprintf(&d, "%s%.1f %.1f", pick(i == 0, "M ", " L "), p[0], p[1])
	}
	return d.String()
}

// RenderLineOrBar renders a multi-series line, bar, or scatter chart as PNG bytes.
func (c *ChartRenderer) RenderLineOrBar(kind, title string, labels []string, series []Series) ([]byte, error) {
	return c.renderXY(kind, title, labels, series, false)
}

// RenderCompare renders a normalized % return comparison chart reusing the shared XY frame.
func (c *ChartRenderer) RenderCompare(title string, labels []string, series []Series) ([]byte, error) {
	if len(series) == 0 || len(series[0].Values) == 0 {
		return nil, errors.New("chart: empty comparison series")
	}
	norm := make([]Series, 0, len(series))
	for _, s := range series {
		if !allFinite(s.Values...) {
			return nil, errors.New("chart: non-finite (NaN/Inf) value is not supported")
		}
		base := 0.0
		for _, v := range s.Values {
			if v != 0 {
				base = v
				break
			}
		}
		if base == 0 {
			continue
		}
		pcts := make([]float64, len(s.Values))
		for i, v := range s.Values {
			pcts[i] = (v/base - 1.0) * 100.0
		}
		norm = append(norm, Series{Name: s.Name, Values: pcts})
	}
	if len(norm) == 0 {
		return nil, errors.New("chart: no valid non-zero series to compare")
	}
	return c.renderXY("line", title, labels, norm, true)
}

func (c *ChartRenderer) renderXY(kind, title string, labels []string, series []Series, compare bool) ([]byte, error) {
	if len(series) == 0 || len(series[0].Values) == 0 {
		return nil, errors.New("chart: empty data series")
	}
	minY, maxY, maxN := pick(compare, 0.0, math.Inf(1)), pick(compare, 0.0, math.Inf(-1)), 0
	for _, s := range series {
		if !allFinite(s.Values...) {
			return nil, errors.New("chart: non-finite (NaN/Inf) value is not supported")
		}
		maxN = max(maxN, len(s.Values))
		for _, v := range s.Values {
			minY, maxY = min(minY, v), max(maxY, v)
		}
	}
	if maxN == 0 {
		return nil, errors.New("chart: empty series values")
	}
	if kind == "bar" {
		minY, maxY = min(minY, 0), max(maxY, 0)
	}
	if maxY == minY {
		minY, maxY = minY-1, maxY+1
	}
	margin := (maxY - minY) * pick(compare, 0.10, 0.08)
	minY, maxY = pick(kind == "bar", minY, minY-margin), maxY+margin

	W, H := pick(compare, 960, 900), pick(compare, 560, 540)
	padL, padR, padT, padB := 78, pick(compare, 92, 36), pick(compare, 78, 72), pick(compare, 68, 76)
	b := c.newSVG(W, H, "#FFFFFF")
	b.Text(float64(padL), 36, 20, "#111827", "", "700", c.sanitizeText(title))

	lx := float64(padL)
	for i, s := range series {
		col := chartColors[i%len(chartColors)]
		nm := cmp.Or(c.sanitizeText(s.Name), fmt.Sprintf("Series %d", i+1))
		if compare {
			nm = fmt.Sprintf("%s (%+.1f%%)", nm, s.Values[len(s.Values)-1])
		}
		b.Rect(lx, 48, 14, 9, col, "", 0, 2)
		b.Text(lx+20, 58, 12, "#374151", "", "", nm)
		lx += 34 + svgrender.TextWidth(nm, 12)
	}

	f := &xyFrame{b: b, x0: float64(padL), y0: float64(padT), pw: float64(W - padL - padR), ph: float64(H - padT - padB), minY: minY, maxY: maxY, maxN: maxN}
	f.drawGrid(pick(compare, func(v float64) string { return fmt.Sprintf("%+.1f%%", v) }, formatNum))
	if compare {
		b.Line(f.x0, f.yPx(0), f.x0+f.pw, f.yPx(0), "#9CA3AF", 1.2, "6,4")
	}

	if kind == "bar" {
		groupW, zeroY := f.pw/float64(maxN), f.yPx(0)
		barW := max(4.0, (groupW*0.76)/float64(len(series)))
		for si, s := range series {
			col := chartColors[si%len(chartColors)]
			for i, v := range s.Values {
				x, py := f.x0+float64(i)*groupW+groupW*0.12+float64(si)*barW, f.yPx(v)
				b.Rect(x, min(py, zeroY), max(2.0, barW-2), max(1.5, math.Abs(py-zeroY)), col, "", 0, 2)
			}
		}
	} else {
		for si, s := range series {
			col, pts := chartColors[si%len(chartColors)], make([][2]float64, len(s.Values))
			for i, v := range s.Values {
				pts[i] = [2]float64{f.xPx(i, false), f.yPx(v)}
			}
			if kind != "scatter" && len(pts) > 1 {
				b.Path(polyPath(pts), "", col, 2.5)
			}
			if compare {
				lp := pts[len(pts)-1]
				b.Circle(lp[0], lp[1], 3.8, col, "#FFFFFF", 1.2)
				b.Text(f.x0+f.pw+8, lp[1]+4, 12, col, "", "700", fmt.Sprintf("%+.1f%%", s.Values[len(s.Values)-1]))
			} else {
				r := pick(kind != "scatter" && maxN > 40, 2.4, 4.0)
				for _, p := range pts {
					b.Circle(p[0], p[1], r, col, "#FFFFFF", 1.2)
				}
			}
		}
	}
	f.drawXLabels(c, labels, float64(H-padB+22), kind == "bar", compare, 10)
	return c.renderSVG(b)
}

// RenderPie renders a pie chart with right-side percentage legend.
func (c *ChartRenderer) RenderPie(title string, labels []string, values []float64) ([]byte, error) {
	if len(values) == 0 {
		return nil, errors.New("chart: empty pie data")
	}
	if !allFinite(values...) {
		return nil, errors.New("chart: non-finite (NaN/Inf) pie value is not supported")
	}
	total, active := 0.0, 0
	for _, v := range values {
		if v > 0 {
			total, active = total+v, active+1
		}
	}
	if total <= 0 {
		return nil, errors.New("chart: pie values must sum to > 0")
	}
	b := c.newSVG(840, 500, "#FFFFFF")
	b.Text(40, 42, 20, "#111827", "", "700", c.sanitizeText(title))
	const cx, cy, r = 250.0, 275.0, 165.0
	ang, ly, stepY := -math.Pi/2, 110.0, min(28.0, 360.0/float64(max(1, active)))
	for i, v := range values {
		if v <= 0 {
			continue
		}
		col, sweep := chartColors[i%len(chartColors)], v/total*2*math.Pi
		if active == 1 || sweep >= 2*math.Pi-1e-6 {
			b.Circle(cx, cy, r, col, "#FFFFFF", 1.8)
		} else {
			a1 := ang + sweep
			d := fmt.Sprintf("M %.1f %.1f L %.1f %.1f A %.1f %.1f 0 %d 1 %.1f %.1f Z",
				cx, cy, cx+r*math.Cos(ang), cy+r*math.Sin(ang), r, r, pick(sweep > math.Pi, 1, 0), cx+r*math.Cos(a1), cy+r*math.Sin(a1))
			b.Path(d, col, "#FFFFFF", 1.8)
			ang = a1
		}
		name := fmt.Sprintf("Item %d", i+1)
		if i < len(labels) {
			name = cmp.Or(c.sanitizeText(labels[i]), name)
		}
		b.Rect(470, ly-11, 14, 14, col, "", 0, 3)
		b.Text(492, ly, 13, "#1F2937", "", "", fmt.Sprintf("%s: %.1f%% (%s)", name, v/total*100, formatNum(v)))
		ly += stepY
	}
	return c.renderSVG(b)
}

// RenderKlineWithSubtitle renders a CN-convention K-line chart with MA5/10/20 overlays and optional volume pane.
func (c *ChartRenderer) RenderKlineWithSubtitle(title, subtitle string, candles []Candle) ([]byte, error) {
	if len(candles) == 0 {
		return nil, errors.New("chart: empty kline candles")
	}
	hasVol, maxVol := false, 0.0
	closes, xLabels := make([]float64, len(candles)), make([]string, len(candles))
	minY, maxY, highIdx, lowIdx := math.Inf(1), math.Inf(-1), 0, 0
	for i, cd := range candles {
		if !allFinite(cd.Open, cd.High, cd.Low, cd.Close, cd.Volume) {
			return nil, errors.New("chart: non-finite (NaN/Inf) candle value is not supported")
		}
		closes[i], xLabels[i] = cd.Close, cd.Label
		if cd.Low < minY {
			minY, lowIdx = cd.Low, i
		}
		if cd.High > maxY {
			maxY, highIdx = cd.High, i
		}
		hasVol, maxVol = hasVol || cd.Volume > 0, max(maxVol, cd.Volume)
	}
	rawMaxY, rawMinY := maxY, minY
	maWins, maCols := []int{5, 10, 20}, []string{"#F59E0B", "#2563EB", "#9333EA"}
	maSeries := [][]float64{rollingMA(closes, 5), rollingMA(closes, 10), rollingMA(closes, 20)}
	for _, ms := range maSeries {
		for _, v := range ms {
			if !math.IsNaN(v) {
				minY, maxY = min(minY, v), max(maxY, v)
			}
		}
	}
	if maxY == minY {
		maxY = minY + 1
	}
	pad := (maxY - minY) * 0.10
	minY, maxY = minY-pad, maxY+pad

	const W, padL, padR, padT, padB = 960, 82, 74, 82, 54
	H := pick(hasVol, 660, 560)
	b := c.newSVG(W, H, "#FFFFFF")
	b.Text(float64(padL), 34, 19, "#111827", "", "700", c.sanitizeText(title))
	if sub := c.sanitizeText(subtitle); sub != "" {
		b.Text(float64(padL), 54, 12, "#4B5563", "", "", sub)
	}
	lx := float64(padL)
	for mi, w := range maWins {
		if len(candles) >= w {
			last := maSeries[mi][len(candles)-1]
			lbl := pick(math.IsNaN(last), fmt.Sprintf("MA%d", w), fmt.Sprintf("MA%d:%s", w, formatNum(last)))
			b.Rect(lx, 64, 12, 4, maCols[mi], "", 0, 1)
			b.Text(lx+16, 70, 11, maCols[mi], "", "700", lbl)
			lx += 30 + svgrender.TextWidth(lbl, 11)
		}
	}

	plotW, totalH := float64(W-padL-padR), H-padT-padB
	priceH := pick(hasVol, int(float64(totalH)*0.72), totalH)
	volTop, volH := padT+priceH+20, H-padB-(padT+priceH+20)
	pf := &xyFrame{b: b, x0: float64(padL), y0: float64(padT), pw: plotW, ph: float64(priceH), minY: minY, maxY: maxY, maxN: len(candles)}
	pf.drawGrid(formatNum)
	if hasVol {
		maxVol = max(maxVol, 1)
		b.Rect(pf.x0, float64(volTop), plotW, float64(volH), "#F8FAFC", "", 0, 0)
		b.Line(pf.x0, float64(volTop), pf.x0, float64(volTop+volH), "#9CA3AF", 1.2, "")
		b.Line(pf.x0, float64(volTop+volH), pf.x0+plotW, float64(volTop+volH), "#9CA3AF", 1.2, "")
		b.Text(pf.x0-8, float64(volTop+12), 11, "#6B7280", "end", "", "VOL")
		b.Text(pf.x0-8, float64(volTop+26), 11, "#6B7280", "end", "", formatCompactVol(maxVol))
	}

	const upCol, downCol = "#DC2626", "#059669"
	bodyHalf := max(1.2, min(10.0, plotW/float64(len(candles))*0.33))
	for i, cd := range candles {
		cx, col := pf.xPx(i, true), pick(cd.Close < cd.Open, downCol, upCol)
		b.Line(cx, pf.yPx(cd.High), cx, pf.yPx(cd.Low), col, 1.3, "")
		yO, yC := pf.yPx(cd.Open), pf.yPx(cd.Close)
		b.Rect(cx-bodyHalf, min(yO, yC), bodyHalf*2, max(1.5, math.Abs(yC-yO)), col, "", 0, 0.5)
		if hasVol && cd.Volume > 0 {
			vh := max(1.5, cd.Volume/maxVol*float64(volH-4))
			b.Rect(cx-bodyHalf, float64(volTop+volH)-vh, bodyHalf*2, vh, col, "", 0, 0)
		}
	}
	for mi, ms := range maSeries {
		var pts [][2]float64
		for i, v := range ms {
			if !math.IsNaN(v) {
				pts = append(pts, [2]float64{pf.xPx(i, true), pf.yPx(v)})
			}
		}
		if len(pts) > 1 {
			b.Path(polyPath(pts), "", maCols[mi], 1.6)
		}
	}
	if len(candles) >= 3 {
		clampX := func(x, w float64) float64 { return max(pf.x0+w/2+2, min(pf.x0+plotW-w/2-2, x)) }
		hiLbl, loLbl := "H:"+formatNum(rawMaxY), "L:"+formatNum(rawMinY)
		b.Text(clampX(pf.xPx(highIdx, true), svgrender.TextWidth(hiLbl, 11)), max(pf.y0+12, pf.yPx(rawMaxY)-6), 11, upCol, "middle", "700", hiLbl)
		b.Text(clampX(pf.xPx(lowIdx, true), svgrender.TextWidth(loLbl, 11)), min(pf.y0+pf.ph-4, pf.yPx(rawMinY)+14), 11, downCol, "middle", "700", loLbl)
	}
	last := candles[len(candles)-1]
	lastY, guideCol := pf.yPx(last.Close), pick(last.Close < last.Open, downCol, upCol)
	b.Line(pf.x0, lastY, pf.x0+plotW, lastY, guideCol, 1.2, "5,4")
	badge := formatNum(last.Close)
	b.Rect(pf.x0+plotW+2, lastY-9, svgrender.TextWidth(badge, 11)+10, 18, guideCol, "", 0, 3)
	b.Text(pf.x0+plotW+7, lastY+4, 11, "#FFFFFF", "", "700", badge)
	pf.drawXLabels(c, xLabels, pick(hasVol, float64(volTop+volH+20), pf.y0+pf.ph+20), true, true, 8)
	return c.renderSVG(b)
}

func rollingMA(vals []float64, window int) []float64 {
	out, sum := make([]float64, len(vals)), 0.0
	for i, v := range vals {
		sum += v
		if i >= window {
			sum -= vals[i-window]
		}
		out[i] = pick(i+1 >= window, sum/float64(window), math.NaN())
	}
	return out
}

func formatCompactVol(v float64) string {
	switch av := math.Abs(v); {
	case av >= 1e8:
		return fmt.Sprintf("%.1f亿", v/1e8)
	case av >= 1e4:
		return fmt.Sprintf("%.1f万", v/1e4)
	default:
		return fmt.Sprintf("%.0f", v)
	}
}

func formatNum(v float64) string {
	switch av := math.Abs(v); {
	case av >= 1e9:
		return fmt.Sprintf("%.2fB", v/1e9)
	case av >= 1e6:
		return fmt.Sprintf("%.2fM", v/1e6)
	case av >= 1e4:
		return fmt.Sprintf("%.0f", v)
	case av >= 1e3:
		return fmt.Sprintf("%.1f", v)
	case av == 0:
		return "0"
	case av < 0.01:
		return fmt.Sprintf("%.5f", v)
	case av < 1:
		return fmt.Sprintf("%.4f", v)
	case av < 10:
		return fmt.Sprintf("%.3f", v)
	case av == math.Trunc(av):
		return fmt.Sprintf("%.0f", v)
	default:
		return fmt.Sprintf("%.2f", v)
	}
}
