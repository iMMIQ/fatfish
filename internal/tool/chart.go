package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/svgrender"
)

var verifiedChartFonts sync.Map

// ChartRenderer renders PNG charts, tables, cards, and structural diagrams via SVG + Graphviz DOT.
type ChartRenderer struct {
	fontPath string
	ctx      context.Context
}

func NewChartRenderer(fontPath string) *ChartRenderer { return &ChartRenderer{fontPath: fontPath} }

// WithContext returns a shallow renderer view bound to ctx so svgrender subprocesses respect cancellation.
func (c *ChartRenderer) WithContext(ctx context.Context) *ChartRenderer {
	if c == nil || ctx == nil {
		return c
	}
	cp := *c
	cp.ctx = ctx
	return &cp
}

func (c *ChartRenderer) ctxOrBg() context.Context {
	if c != nil && c.ctx != nil {
		return c.ctx
	}
	return context.Background()
}

// VerifyFont validates that the configured .ttf font exists and is non-empty (cached after first success).
func (c *ChartRenderer) VerifyFont() error {
	if strings.TrimSpace(c.fontPath) == "" {
		return errors.New("chart: empty font path")
	}
	if _, ok := verifiedChartFonts.Load(c.fontPath); ok {
		return nil
	}
	if info, err := os.Stat(c.fontPath); err != nil {
		return fmt.Errorf("chart: font %s: %w", c.fontPath, err)
	} else if info.IsDir() || info.Size() == 0 {
		return fmt.Errorf("chart: invalid font file %s", c.fontPath)
	}
	verifiedChartFonts.Store(c.fontPath, struct{}{})
	return nil
}

func (c *ChartRenderer) renderSVG(b *svgrender.Builder) ([]byte, error) {
	if err := c.VerifyFont(); err != nil {
		return nil, err
	}
	return b.PNG(c.ctxOrBg(), c.fontPath)
}
func (c *ChartRenderer) headerSVG(w, h int, bg, title, subtitle string) (*svgrender.Builder, int) {
	b := svgrender.New(w, h, bg)
	hdrH := b.Header("#0F172A", svgrender.FirstLine(title, float64(w-48), 22), svgrender.FirstLine(subtitle, float64(w-48), 13))
	b.Rect(0, float64(hdrH-4), float64(w), 4, "#2563EB", "", 0, 0)
	return b, hdrH
}
func (c *ChartRenderer) wrapTracked(s string, maxW float64, fs, maxL int, trunc *bool) []string {
	lines, t := svgrender.WrapText(c.sanitizeText(s), maxW, fs, maxL)
	*trunc = *trunc || t
	return lines
}
func capSlice[T any](s []T, n int, trunc *bool) []T {
	if len(s) > n {
		*trunc = true
		return s[:n]
	}
	return s
}
func clampHeight(h, minH, maxH int, trunc *bool) int {
	if h > maxH {
		*trunc = true
		return maxH
	}
	return max(minH, h)
}
func drawAccentCard(b *svgrender.Builder, x, y, w, h, barW float64, col string) {
	b.Rect(x, y, w, h, "#FFFFFF", "#E2E8F0", 1.2, 8)
	b.Rect(x, y+6, barW, h-12, col, "", 0, 2)
}

var (
	emojiRepl = strings.NewReplacer(
		"✅", "✓", "☑", "✓", "✔", "✓", "❌", "×", "❎", "×", "✖", "×",
		"⚠", "[!]", "⭐", "★", "🌟", "★", "➡", "→", "⬅", "←", "⬆", "↑", "⬇", "↓",
	)
	chartColors = []string{"#2563EB", "#DC2626", "#059669", "#D97706", "#7C3AED", "#0E7490"}
)

func (c *ChartRenderer) sanitizeText(s string) string {
	clean := strings.Map(func(r rune) rune {
		if r == '\t' {
			return ' '
		}
		if (r < 0x20 && r != '\n') || r == 0x7F ||
			r == '\uFE0E' || r == '\uFE0F' || r == '\u200D' || r == '\u200B' ||
			(r >= 0x1F000 && r <= 0x1FAFF) || (r >= 0x2300 && r <= 0x23FF) {
			return -1
		}
		return r
	}, emojiRepl.Replace(s))
	for strings.Contains(clean, "  ") {
		clean = strings.ReplaceAll(clean, "  ", " ")
	}
	return strings.TrimSpace(clean)
}

type (
	Series struct {
		Name   string
		Values []float64
	}
	Candle  = market.Candle
	xyFrame struct {
		b                          *svgrender.Builder
		x0, y0, pw, ph, minY, maxY float64
		maxN                       int
	}
)

func allFinite(vals ...float64) bool {
	return !slices.ContainsFunc(vals, func(v float64) bool { return math.IsNaN(v) || math.IsInf(v, 0) })
}
func padBounds(minY, maxY, ratio float64, floorZero bool) (float64, float64) {
	if floorZero {
		minY, maxY = min(minY, 0), max(maxY, 0)
	}
	if maxY == minY {
		minY, maxY = minY-1, maxY+1
	}
	pad := (maxY - minY) * ratio
	return pick(floorZero, minY, minY-pad), maxY + pad
}

func (f *xyFrame) yPx(v float64) float64 { return f.y0 + f.ph - (v-f.minY)/(f.maxY-f.minY)*f.ph }
func (f *xyFrame) xPx(i int, centered bool) float64 {
	if centered {
		return f.x0 + (float64(i)+0.5)*f.pw/float64(f.maxN)
	}
	return pick(f.maxN <= 1, f.x0+f.pw/2, f.x0+float64(i)*f.pw/float64(max(1, f.maxN-1)))
}
func (f *xyFrame) drawBox(y0, ph float64) {
	f.b.Rect(f.x0, y0, f.pw, ph, "#F8FAFC", "", 0, 0)
	f.b.Path(fmt.Sprintf("M%.1f %.1fV%.1fH%.1f", f.x0, y0, y0+ph, f.x0+f.pw), "", "#9CA3AF", 1.2)
}
func (f *xyFrame) drawGrid(fmtY func(float64) string) {
	f.drawBox(f.y0, f.ph)
	for i := range 6 {
		val := f.minY + (f.maxY-f.minY)*float64(i)/5.0
		py := f.yPx(val)
		f.b.Line(f.x0, py, f.x0+f.pw, py, "#E5E7EB", 1, "")
		f.b.Text(f.x0-10, py+4, 12, "#6B7280", "end", "", fmtY(val))
	}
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
func (f *xyFrame) polyline(vals []float64, centered bool, stroke string, sw float64) [][2]float64 {
	pts := make([][2]float64, 0, len(vals))
	var d strings.Builder
	for i, v := range vals {
		if !math.IsNaN(v) {
			x, y := f.xPx(i, centered), f.yPx(v)
			fmt.Fprintf(&d, "%s%.1f %.1f", pick(len(pts) == 0, "M ", " L "), x, y)
			pts = append(pts, [2]float64{x, y})
		}
	}
	if sw > 0 && len(pts) > 1 {
		f.b.Path(d.String(), "", stroke, sw)
	}
	return pts
}

// RenderLineOrBar renders a multi-series line, bar, or scatter chart as PNG bytes.
func (c *ChartRenderer) RenderLineOrBar(kind, title string, labels []string, series []Series) ([]byte, error) {
	return c.renderXY(kind, title, labels, series)
}

// RenderCompare renders a normalized % return comparison chart reusing the shared XY frame.
func (c *ChartRenderer) RenderCompare(title string, labels []string, series []Series) ([]byte, error) {
	return c.renderXY("compare", title, labels, series)
}

func (c *ChartRenderer) renderXY(kind, title string, labels []string, series []Series) ([]byte, error) {
	compare := kind == "compare"
	if len(series) == 0 || len(series[0].Values) == 0 {
		return nil, errors.New("chart: empty data series")
	}
	minY, maxY, maxN := pick(compare, 0.0, math.Inf(1)), pick(compare, 0.0, math.Inf(-1)), 0
	var active []Series
	for _, s := range series {
		if !allFinite(s.Values...) {
			return nil, errors.New("chart: non-finite (NaN/Inf) value is not supported")
		}
		vals := s.Values
		if compare {
			idx := slices.IndexFunc(vals, func(v float64) bool { return v != 0 })
			if idx < 0 {
				continue
			}
			base, pcts := vals[idx], make([]float64, len(vals))
			for i, v := range vals {
				pcts[i] = (v/base - 1) * 100
			}
			vals = pcts
		}
		if len(vals) > 0 {
			maxN, minY, maxY = max(maxN, len(vals)), min(minY, slices.Min(vals)), max(maxY, slices.Max(vals))
			active = append(active, Series{s.Name, vals})
		}
	}
	if len(active) == 0 || maxN == 0 {
		return nil, errors.New("chart: empty series values")
	}
	minY, maxY = padBounds(minY, maxY, pick(compare, 0.10, 0.08), kind == "bar")

	W, H := pick(compare, 960, 900), pick(compare, 560, 540)
	padL, padR, padT, padB := 78, pick(compare, 92, 36), pick(compare, 78, 72), pick(compare, 68, 76)
	b := svgrender.New(W, H, "#FFFFFF")
	b.Text(float64(padL), 36, 20, "#111827", "", "700", c.sanitizeText(title))
	for i, lx := 0, float64(padL); i < len(active); i++ {
		s, col := active[i], chartColors[i%len(chartColors)]
		nm := cmp.Or(c.sanitizeText(s.Name), fmt.Sprintf("Series %d", i+1))
		if compare {
			nm = fmt.Sprintf("%s (%+.1f%%)", nm, s.Values[len(s.Values)-1])
		}
		b.Rect(lx, 48, 14, 9, col, "", 0, 2)
		b.Text(lx+20, 58, 12, "#374151", "", "", nm)
		lx += 34 + svgrender.TextWidth(nm, 12)
	}

	f := &xyFrame{b, float64(padL), float64(padT), float64(W - padL - padR), float64(H - padT - padB), minY, maxY, maxN}
	f.drawGrid(pick(compare, func(v float64) string { return fmt.Sprintf("%+.1f%%", v) }, formatNum))
	if compare {
		b.Line(f.x0, f.yPx(0), f.x0+f.pw, f.yPx(0), "#9CA3AF", 1.2, "6,4")
	}
	if kind == "bar" {
		groupW, zeroY := f.pw/float64(maxN), f.yPx(0)
		barW := max(4.0, (groupW*0.76)/float64(len(active)))
		for si, s := range active {
			for i, v := range s.Values {
				py := f.yPx(v)
				b.Rect(f.x0+float64(i)*groupW+groupW*0.12+float64(si)*barW, min(py, zeroY), max(2.0, barW-2), max(1.5, math.Abs(py-zeroY)), chartColors[si%len(chartColors)], "", 0, 2)
			}
		}
	} else {
		for si, s := range active {
			col := chartColors[si%len(chartColors)]
			pts := f.polyline(s.Values, false, col, pick(kind != "scatter", 2.5, 0))
			if compare && len(pts) > 0 {
				lp := pts[len(pts)-1]
				b.Circle(lp[0], lp[1], 3.8, col, "#FFFFFF", 1.2)
				b.Text(f.x0+f.pw+8, lp[1]+4, 12, col, "", "700", fmt.Sprintf("%+.1f%%", s.Values[len(s.Values)-1]))
			} else if kind == "scatter" {
				step := max(1, (len(pts)+999)/1000)
				for i := 0; i < len(pts); i += step {
					b.Circle(pts[i][0], pts[i][1], 4.0, col, "#FFFFFF", 1.2)
				}
			} else if len(pts) <= 80 {
				r := pick(maxN > 40, 2.4, 4.0)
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
	if len(values) == 0 || !allFinite(values...) {
		return nil, errors.New(pick(len(values) == 0, "chart: empty pie data", "chart: non-finite (NaN/Inf) pie value is not supported"))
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
	b := svgrender.New(840, 500, "#FFFFFF")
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
			b.Path(fmt.Sprintf("M %.1f %.1f L %.1f %.1f A %.1f %.1f 0 %d 1 %.1f %.1f Z",
				cx, cy, cx+r*math.Cos(ang), cy+r*math.Sin(ang), r, r, pick(sweep > math.Pi, 1, 0), cx+r*math.Cos(a1), cy+r*math.Sin(a1)), col, "#FFFFFF", 1.8)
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
	xLabels := make([]string, len(candles))
	minY, maxY, maxVol, highIdx, lowIdx := math.Inf(1), math.Inf(-1), 0.0, 0, 0
	for i, cd := range candles {
		if !allFinite(cd.Open, cd.High, cd.Low, cd.Close, cd.Volume) {
			return nil, errors.New("chart: non-finite (NaN/Inf) candle value is not supported")
		}
		xLabels[i], maxVol = cd.Label, max(maxVol, cd.Volume)
		if cd.Low < minY {
			minY, lowIdx = cd.Low, i
		}
		if cd.High > maxY {
			maxY, highIdx = cd.High, i
		}
	}
	hasVol, rawMaxY, rawMinY := maxVol > 0, maxY, minY
	maWins, maCols := [3]int{5, 10, 20}, [3]string{"#F59E0B", "#2563EB", "#9333EA"}
	var maSeries [3][]float64
	for mi, w := range maWins {
		ms, sum := make([]float64, len(candles)), 0.0
		for i, cd := range candles {
			sum += cd.Close
			if i >= w {
				sum -= candles[i-w].Close
			}
			ms[i] = pick(i+1 >= w, sum/float64(w), math.NaN())
			if !math.IsNaN(ms[i]) {
				minY, maxY = min(minY, ms[i]), max(maxY, ms[i])
			}
		}
		maSeries[mi] = ms
	}
	minY, maxY = padBounds(minY, maxY, 0.10, false)

	const W, padL, padR, padT, padB, upCol, downCol = 960, 82, 74, 82, 54, "#DC2626", "#059669"
	H := pick(hasVol, 660, 560)
	b := svgrender.New(W, H, "#FFFFFF")
	b.Text(float64(padL), 34, 19, "#111827", "", "700", c.sanitizeText(title))
	if sub := c.sanitizeText(subtitle); sub != "" {
		b.Text(float64(padL), 54, 12, "#4B5563", "", "", sub)
	}
	for mi, lx := 0, float64(padL); mi < 3; mi++ {
		if w := maWins[mi]; len(candles) >= w {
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
	pf := &xyFrame{b, float64(padL), float64(padT), plotW, float64(priceH), minY, maxY, len(candles)}
	pf.drawGrid(formatNum)
	if hasVol {
		maxVol = max(maxVol, 1)
		pf.drawBox(float64(volTop), float64(volH))
		b.Text(pf.x0-8, float64(volTop+12), 11, "#6B7280", "end", "", "VOL")
		b.Text(pf.x0-8, float64(volTop+26), 11, "#6B7280", "end", "", formatCompactVol(maxVol))
	}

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
		pf.polyline(ms, true, maCols[mi], 1.6)
	}
	if len(candles) >= 3 {
		clampX := func(x, w float64) float64 { return max(pf.x0+w/2+2, min(pf.x0+plotW-w/2-2, x)) }
		hiLbl, loLbl := "H:"+formatNum(rawMaxY), "L:"+formatNum(rawMinY)
		b.Text(clampX(pf.xPx(highIdx, true), svgrender.TextWidth(hiLbl, 11)), max(pf.y0+12, pf.yPx(rawMaxY)-6), 11, upCol, "middle", "700", hiLbl)
		b.Text(clampX(pf.xPx(lowIdx, true), svgrender.TextWidth(loLbl, 11)), min(pf.y0+pf.ph-4, pf.yPx(rawMinY)+14), 11, downCol, "middle", "700", loLbl)
	}
	last := candles[len(candles)-1]
	lastY, guideCol, badge := pf.yPx(last.Close), pick(last.Close < last.Open, downCol, upCol), formatNum(last.Close)
	b.Line(pf.x0, lastY, pf.x0+plotW, lastY, guideCol, 1.2, "5,4")
	b.Rect(pf.x0+plotW+2, lastY-9, svgrender.TextWidth(badge, 11)+10, 18, guideCol, "", 0, 3)
	b.Text(pf.x0+plotW+7, lastY+4, 11, "#FFFFFF", "", "700", badge)
	pf.drawXLabels(c, xLabels, pick(hasVol, float64(volTop+volH+20), pf.y0+pf.ph+20), true, true, 8)
	return c.renderSVG(b)
}

func formatCompactVol(v float64) string {
	if av := math.Abs(v); av >= 1e8 {
		return fmt.Sprintf("%.1f亿", v/1e8)
	} else if av >= 1e4 {
		return fmt.Sprintf("%.1f万", v/1e4)
	}
	return fmt.Sprintf("%.0f", v)
}

func formatNum(v float64) string {
	av := math.Abs(v)
	for _, r := range [4]struct {
		lim, div float64
		f        string
	}{{1e9, 1e9, "%.2fB"}, {1e6, 1e6, "%.2fM"}, {1e4, 1, "%.0f"}, {1e3, 1, "%.1f"}} {
		if av >= r.lim {
			return fmt.Sprintf(r.f, v/r.div)
		}
	}
	if v == 0 {
		return "0"
	}
	return fmt.Sprintf(pick(av >= 10, pick(av == math.Trunc(av), "%.0f", "%.2f"), pick(av < 0.01, "%.5f", pick(av < 1, "%.4f", "%.3f"))), v)
}
