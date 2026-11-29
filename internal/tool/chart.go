package tool

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"math"
	"strings"
	"sync"

	"golang.org/x/image/font"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/font/sfnt"
	"golang.org/x/image/math/fixed"

	"github.com/iMMIQ/fatfish/internal/fontcache"
)

// ChartRenderer renders publication-grade PNG charts (line, bar, pie, scatter, kline)
// with TrueType (.ttf) CJK font support and zero CGO.
type ChartRenderer struct {
	fontPath string
	mu       sync.Mutex
	parsed   *opentype.Font
}

func NewChartRenderer(fontPath string) *ChartRenderer {
	return &ChartRenderer{fontPath: fontPath}
}

func (c *ChartRenderer) loadFont() (*opentype.Font, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.parsed != nil {
		return c.parsed, nil
	}
	f, err := fontcache.Load(c.fontPath)
	if err != nil {
		return nil, fmt.Errorf("chart: %w", err)
	}
	c.parsed = f
	return f, nil
}

// VerifyFont validates that the configured .ttf font exists and parses cleanly.
func (c *ChartRenderer) VerifyFont() error {
	_, err := c.loadFont()
	return err
}

func (c *ChartRenderer) newFace(size float64) (font.Face, error) {
	f, err := c.loadFont()
	if err != nil {
		return nil, err
	}
	return opentype.NewFace(f, &opentype.FaceOptions{
		Size:    size,
		DPI:     72,
		Hinting: font.HintingFull,
	})
}

var emojiTextReplacements = map[rune]string{
	'✅': "✓",
	'☑': "✓",
	'✔': "✓",
	'❌': "×",
	'❎': "×",
	'✖': "×",
	'⚠': "[!]",
	'⭐': "★",
	'🌟': "★",
	'➡': "→",
	'⬅': "←",
	'⬆': "↑",
	'⬇': "↓",
}

// sanitizeText maps common indicator emojis to NotoSansSC-supported symbols and strips
// variation selectors, ZWJ sequences, and any rune whose glyph is missing from the loaded
// font (preventing ugly tofu boxes ☒ in rendered charts and cards).
func (c *ChartRenderer) sanitizeText(s string) string {
	if s == "" {
		return ""
	}
	f, err := c.loadFont()
	if err != nil {
		return s
	}
	var buf sfnt.Buffer
	hasGlyph := func(r rune) bool {
		idx, gerr := f.GlyphIndex(&buf, r)
		return gerr == nil && idx != 0
	}

	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		// Drop invisible joiners / variation selectors / emoji skin tone modifiers.
		if r == '\uFE0E' || r == '\uFE0F' || r == '\u200D' || r == '\u200B' || (r >= 0x1F3FB && r <= 0x1F3FF) {
			continue
		}
		if r == '\n' {
			b.WriteRune('\n')
			lastSpace = false
			continue
		}
		if r == '\r' {
			continue
		}
		if r == '\t' {
			r = ' '
		}
		if r == ' ' {
			if !lastSpace {
				b.WriteRune(' ')
				lastSpace = true
			}
			continue
		}
		if repl, ok := emojiTextReplacements[r]; ok {
			// Verify every rune in replacement is supported; otherwise fallback safely.
			allOK := true
			for _, rr := range repl {
				if !hasGlyph(rr) {
					allOK = false
					break
				}
			}
			if allOK {
				b.WriteString(repl)
				lastSpace = false
				continue
			}
		}
		if hasGlyph(r) {
			b.WriteRune(r)
			lastSpace = false
		}
		// Else: missing glyph (e.g. unsupported emoji like 🍮), drop cleanly without tofu.
	}
	return strings.TrimSpace(b.String())
}

var chartPalette = []color.RGBA{
	{R: 37, G: 99, B: 235, A: 255},  // blue
	{R: 220, G: 38, B: 38, A: 255},  // red
	{R: 5, G: 150, B: 105, A: 255},  // emerald
	{R: 217, G: 119, B: 6, A: 255},  // amber
	{R: 124, G: 58, B: 237, A: 255}, // violet
	{R: 14, G: 116, B: 144, A: 255}, // cyan
}

type Series struct {
	Name   string
	Values []float64
}

type Candle struct {
	Label  string
	Open   float64
	High   float64
	Low    float64
	Close  float64
	Volume float64
}

// RenderLineOrBar renders a multi-series line or bar chart with Chinese labels as PNG bytes.
func (c *ChartRenderer) RenderLineOrBar(kind, title string, labels []string, series []Series) ([]byte, error) {
	if len(series) == 0 || len(series[0].Values) == 0 {
		return nil, errors.New("chart: empty data series")
	}
	const W, H = 900, 540
	const padL, padR, padT, padB = 78, 36, 72, 76

	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{color.RGBA{255, 255, 255, 255}}, image.Point{}, draw.Src)

	titleFace, err := c.newFace(20)
	if err != nil {
		return nil, err
	}
	defer titleFace.Close()
	axisFace, err := c.newFace(12)
	if err != nil {
		return nil, err
	}
	defer axisFace.Close()

	// Title
	title = c.sanitizeText(title)
	drawTextSemiBold(img, titleFace, title, padL, 38, color.RGBA{17, 24, 39, 255})

	// Legend
	lx := padL
	for si, s := range series {
		col := chartPalette[si%len(chartPalette)]
		fillRect(img, lx, 48, lx+14, 58, col)
		name := c.sanitizeText(s.Name)
		if name == "" {
			name = fmt.Sprintf("Series %d", si+1)
		}
		drawText(img, axisFace, name, lx+20, 58, color.RGBA{55, 65, 81, 255})
		lx += 28 + textWidth(axisFace, name) + 14
	}

	// Determine min/max Y
	minY, maxY := math.Inf(1), math.Inf(-1)
	maxN := 0
	for _, s := range series {
		if len(s.Values) > maxN {
			maxN = len(s.Values)
		}
		for _, v := range s.Values {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, errors.New("chart: non-finite (NaN/Inf) value is not supported")
			}
			if v < minY {
				minY = v
			}
			if v > maxY {
				maxY = v
			}
		}
	}
	if maxN == 0 {
		return nil, errors.New("chart: empty series values")
	}
	if kind == "bar" && minY > 0 {
		minY = 0
	}
	if maxY == minY {
		maxY = minY + 1
	}
	margin := (maxY - minY) * 0.08
	if kind != "bar" {
		minY -= margin
	}
	maxY += margin

	plotW := W - padL - padR
	plotH := H - padT - padB
	yToPx := func(v float64) int {
		ratio := (v - minY) / (maxY - minY)
		return padT + plotH - int(math.Round(ratio*float64(plotH)))
	}

	// Horizontal gridlines & Y ticks
	gridCol := color.RGBA{229, 231, 235, 255}
	axisCol := color.RGBA{107, 114, 128, 255}
	for i := 0; i <= 5; i++ {
		val := minY + (maxY-minY)*float64(i)/5.0
		py := yToPx(val)
		drawLine(img, padL, py, W-padR, py, gridCol)
		lbl := formatNum(val)
		drawText(img, axisFace, lbl, padL-textWidth(axisFace, lbl)-8, py+4, axisCol)
	}
	// Axes borders
	drawLine(img, padL, padT, padL, H-padB, axisCol)
	drawLine(img, padL, H-padB, W-padR, H-padB, axisCol)

	// Plot data
	if kind == "bar" {
		groupW := float64(plotW) / float64(maxN)
		barW := math.Max(4, (groupW*0.76)/float64(len(series)))
		zeroY := yToPx(0)
		for si, s := range series {
			col := chartPalette[si%len(chartPalette)]
			for i, v := range s.Values {
				x0 := padL + int(float64(i)*groupW+groupW*0.12+float64(si)*barW)
				x1 := x0 + int(barW) - 2
				if x1 <= x0 {
					x1 = x0 + 1
				}
				py := yToPx(v)
				y0, y1 := py, zeroY
				if y0 > y1 {
					y0, y1 = y1, y0
				}
				fillRect(img, x0, y0, x1, y1, col)
			}
		}
	} else {
		// Line or scatter
		for si, s := range series {
			col := chartPalette[si%len(chartPalette)]
			var prevX, prevY int
			for i, v := range s.Values {
				var px int
				if maxN <= 1 {
					px = padL + plotW/2
				} else {
					px = padL + int(math.Round(float64(i)*float64(plotW)/float64(maxN-1)))
				}
				py := yToPx(v)
				if kind != "scatter" && i > 0 {
					drawThickLineAA(img, float64(prevX), float64(prevY), float64(px), float64(py), 2.4, col)
				}
				fillCircleAA(img, float64(px), float64(py), 4.0, col)
				prevX, prevY = px, py
			}
		}
	}

	// X labels (skip evenly if crowded)
	step := 1
	if maxN > 12 {
		step = int(math.Ceil(float64(maxN) / 10.0))
	}
	for i := 0; i < maxN; i += step {
		lbl := fmt.Sprintf("%d", i+1)
		if i < len(labels) {
			if cleanLbl := c.sanitizeText(labels[i]); cleanLbl != "" {
				lbl = cleanLbl
			}
		}
		var px int
		if kind == "bar" {
			px = padL + int((float64(i)+0.5)*float64(plotW)/float64(maxN))
		} else if maxN <= 1 {
			px = padL + plotW/2
		} else {
			px = padL + int(math.Round(float64(i)*float64(plotW)/float64(maxN-1)))
		}
		tw := textWidth(axisFace, lbl)
		drawText(img, axisFace, lbl, px-tw/2, H-padB+22, axisCol)
	}

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// RenderPie renders a pie chart with Chinese title and right-side percentage legend.
func (c *ChartRenderer) RenderPie(title string, labels []string, values []float64) ([]byte, error) {
	if len(values) == 0 {
		return nil, errors.New("chart: empty pie data")
	}
	var total float64
	for _, v := range values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, errors.New("chart: non-finite (NaN/Inf) pie value is not supported")
		}
		if v > 0 {
			total += v
		}
	}
	if total <= 0 {
		return nil, errors.New("chart: pie values must sum to > 0")
	}
	const W, H = 840, 500
	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{color.RGBA{255, 255, 255, 255}}, image.Point{}, draw.Src)

	titleFace, err := c.newFace(20)
	if err != nil {
		return nil, err
	}
	defer titleFace.Close()
	lblFace, err := c.newFace(13)
	if err != nil {
		return nil, err
	}
	defer lblFace.Close()

	title = c.sanitizeText(title)
	drawTextSemiBold(img, titleFace, title, 40, 42, color.RGBA{17, 24, 39, 255})

	cx, cy, r := 250, 275, 165
	// Precompute cumulative angles (start at -pi/2 = 12 o'clock for nicer visual balance).
	angles := make([]float64, len(values)+1)
	acc := 0.0
	activeSlices := 0
	for i, v := range values {
		if v > 0 {
			acc += v / total * 2 * math.Pi
			activeSlices++
		}
		angles[i+1] = acc
	}
	// 3x3 subpixel supersampling for crisp anti-aliased circle edge and wedge boundaries.
	const ss = 3
	const invSS = 1.0 / float64(ss)
	const invSS2 = 1.0 / float64(ss*ss)
	r2 := float64(r * r)
	bgWhite := color.RGBA{255, 255, 255, 255}
	for y := cy - r - 1; y <= cy+r+1; y++ {
		for x := cx - r - 1; x <= cx+r+1; x++ {
			var sumR, sumG, sumB float64
			for sy := 0; sy < ss; sy++ {
				dy := (float64(y) + (float64(sy)+0.5)*invSS - 0.5) - float64(cy)
				for sx := 0; sx < ss; sx++ {
					dx := (float64(x) + (float64(sx)+0.5)*invSS - 0.5) - float64(cx)
					col := bgWhite
					if dx*dx+dy*dy <= r2 {
						ang := math.Atan2(dy, dx) + math.Pi/2
						if ang < 0 {
							ang += 2 * math.Pi
						}
						if ang >= 2*math.Pi {
							ang -= 2 * math.Pi
						}
						for i := 0; i < len(values); i++ {
							if values[i] > 0 && ang >= angles[i] && ang <= angles[i+1] {
								col = chartPalette[i%len(chartPalette)]
								break
							}
						}
					}
					sumR += float64(col.R)
					sumG += float64(col.G)
					sumB += float64(col.B)
				}
			}
			img.SetRGBA(x, y, color.RGBA{
				R: uint8(math.Round(sumR * invSS2)),
				G: uint8(math.Round(sumG * invSS2)),
				B: uint8(math.Round(sumB * invSS2)),
				A: 255,
			})
		}
	}
	// Clean thin white dividers between slices when >= 2 slices.
	if activeSlices >= 2 {
		for i := 0; i < len(values); i++ {
			if values[i] <= 0 {
				continue
			}
			a := angles[i] - math.Pi/2
			drawThickLineAA(img, float64(cx), float64(cy), float64(cx)+float64(r+1)*math.Cos(a), float64(cy)+float64(r+1)*math.Sin(a), 1.6, bgWhite)
		}
	}

	// Legend on right side
	lx, ly := 470, 110
	for i, v := range values {
		if v <= 0 {
			continue
		}
		col := chartPalette[i%len(chartPalette)]
		fillRect(img, lx, ly-11, lx+14, ly+3, col)
		name := fmt.Sprintf("Item %d", i+1)
		if i < len(labels) {
			if cleanName := c.sanitizeText(labels[i]); cleanName != "" {
				name = cleanName
			}
		}
		txt := fmt.Sprintf("%s: %.1f%% (%s)", name, v/total*100, formatNum(v))
		drawText(img, lblFace, txt, lx+22, ly, color.RGBA{31, 41, 55, 255})
		ly += 28
	}

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// RenderKline renders a candlestick K-line chart (red up, green down in CN convention)
// with MA5/MA10/MA20 overlays, optional volume subplot, latest price dashed guide, and high/low markers.
func (c *ChartRenderer) RenderKline(title string, candles []Candle) ([]byte, error) {
	return c.RenderKlineWithSubtitle(title, "", candles)
}

// RenderKlineWithSubtitle renders an enhanced K-line chart with an optional subtitle line.
func (c *ChartRenderer) RenderKlineWithSubtitle(title, subtitle string, candles []Candle) ([]byte, error) {
	if len(candles) == 0 {
		return nil, errors.New("chart: empty kline candles")
	}

	hasVol := false
	for _, cd := range candles {
		for _, v := range []float64{cd.Open, cd.High, cd.Low, cd.Close, cd.Volume} {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, errors.New("chart: non-finite (NaN/Inf) candle value is not supported")
			}
		}
		if cd.Volume > 0 {
			hasVol = true
		}
	}

	const W = 960
	H := 560
	if hasVol {
		H = 660
	}
	const padL, padR, padT, padB = 82, 74, 82, 54

	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{color.RGBA{255, 255, 255, 255}}, image.Point{}, draw.Src)

	titleFace, err := c.newFace(19)
	if err != nil {
		return nil, err
	}
	defer titleFace.Close()
	axisFace, err := c.newFace(12)
	if err != nil {
		return nil, err
	}
	defer axisFace.Close()
	smallFace, err := c.newFace(11)
	if err != nil {
		return nil, err
	}
	defer smallFace.Close()

	// Title & subtitle
	title = c.sanitizeText(title)
	subtitle = c.sanitizeText(subtitle)
	drawTextSemiBold(img, titleFace, title, padL, 34, color.RGBA{17, 24, 39, 255})
	if subtitle != "" {
		drawText(img, axisFace, subtitle, padL, 54, color.RGBA{75, 85, 99, 255})
	}

	// Precompute MA5, MA10, MA20
	closes := make([]float64, len(candles))
	for i, cd := range candles {
		closes[i] = cd.Close
	}
	ma5 := rollingMA(closes, 5)
	ma10 := rollingMA(closes, 10)
	ma20 := rollingMA(closes, 20)
	maColors := []color.RGBA{
		{R: 245, G: 158, B: 11, A: 255}, // MA5 amber
		{R: 37, G: 99, B: 235, A: 255},  // MA10 blue
		{R: 147, G: 51, B: 234, A: 255}, // MA20 purple
	}
	maNames := []string{"MA5", "MA10", "MA20"}
	maSeries := [][]float64{ma5, ma10, ma20}

	// Legend for MA lines
	lx := padL
	legendY := 72
	for mi, name := range maNames {
		if len(candles) < []int{5, 10, 20}[mi] {
			continue
		}
		lastVal := maSeries[mi][len(candles)-1]
		lbl := name
		if !math.IsNaN(lastVal) {
			lbl = fmt.Sprintf("%s:%s", name, formatNum(lastVal))
		}
		fillRect(img, lx, legendY-8, lx+12, legendY-4, maColors[mi])
		drawText(img, smallFace, lbl, lx+16, legendY-2, maColors[mi])
		lx += 24 + textWidth(smallFace, lbl) + 10
	}

	// Y range covering candles + MAs
	minY, maxY := math.Inf(1), math.Inf(-1)
	highIdx, lowIdx := 0, 0
	for i, cd := range candles {
		if cd.Low < minY {
			minY = cd.Low
			lowIdx = i
		}
		if cd.High > maxY {
			maxY = cd.High
			highIdx = i
		}
	}
	rawMaxY, rawMinY := maxY, minY
	for _, ms := range maSeries {
		for _, v := range ms {
			if !math.IsNaN(v) {
				if v < minY {
					minY = v
				}
				if v > maxY {
					maxY = v
				}
			}
		}
	}
	if maxY == minY {
		maxY = minY + 1
	}
	pad := (maxY - minY) * 0.10
	minY -= pad
	maxY += pad

	plotW := W - padL - padR
	var priceH, volTop, volH int
	if hasVol {
		totalH := H - padT - padB
		priceH = int(float64(totalH) * 0.72)
		volTop = padT + priceH + 20
		volH = H - padB - volTop
	} else {
		priceH = H - padT - padB
	}
	priceBottom := padT + priceH

	yToPx := func(v float64) int {
		return padT + priceH - int(math.Round((v-minY)/(maxY-minY)*float64(priceH)))
	}

	gridCol := color.RGBA{229, 231, 235, 255}
	axisCol := color.RGBA{107, 114, 128, 255}
	for i := 0; i <= 5; i++ {
		val := minY + (maxY-minY)*float64(i)/5.0
		py := yToPx(val)
		drawLine(img, padL, py, W-padR, py, gridCol)
		lbl := formatNum(val)
		drawText(img, axisFace, lbl, padL-textWidth(axisFace, lbl)-8, py+4, axisCol)
	}
	drawLine(img, padL, padT, padL, priceBottom, axisCol)
	drawLine(img, padL, priceBottom, W-padR, priceBottom, axisCol)

	upCol := color.RGBA{220, 38, 38, 255}
	downCol := color.RGBA{5, 150, 105, 255}
	stepW := float64(plotW) / float64(len(candles))
	bodyHalf := int(math.Max(1, math.Min(10, stepW*0.33)))

	maxVol := 0.0
	if hasVol {
		for _, cd := range candles {
			if cd.Volume > maxVol {
				maxVol = cd.Volume
			}
		}
		if maxVol <= 0 {
			maxVol = 1
		}
		drawLine(img, padL, volTop, padL, volTop+volH, axisCol)
		drawLine(img, padL, volTop+volH, W-padR, volTop+volH, axisCol)
		drawText(img, smallFace, "VOL", padL-textWidth(smallFace, "VOL")-8, volTop+12, axisCol)
		volMaxLbl := formatCompactVol(maxVol)
		drawText(img, smallFace, volMaxLbl, padL-textWidth(smallFace, volMaxLbl)-8, volTop+26, axisCol)
	}

	lblStep := 1
	if len(candles) > 10 {
		lblStep = int(math.Ceil(float64(len(candles)) / 8.0))
	}
	xLabelY := priceBottom + 20
	if hasVol {
		xLabelY = volTop + volH + 20
	}

	for i, cd := range candles {
		cx := padL + int((float64(i)+0.5)*stepW)
		col := upCol
		if cd.Close < cd.Open {
			col = downCol
		}
		drawLine(img, cx, yToPx(cd.High), cx, yToPx(cd.Low), col)
		yO, yC := yToPx(cd.Open), yToPx(cd.Close)
		if yO > yC {
			yO, yC = yC, yO
		}
		if yC == yO {
			yC = yO + 1
		}
		fillRect(img, cx-bodyHalf, yO, cx+bodyHalf, yC, col)

		if hasVol && cd.Volume > 0 {
			vh := int(math.Round(cd.Volume / maxVol * float64(volH-4)))
			if vh < 1 {
				vh = 1
			}
			vCol := color.RGBA{R: col.R, G: col.G, B: col.B, A: 255}
			fillRect(img, cx-bodyHalf, volTop+volH-vh, cx+bodyHalf, volTop+volH-1, vCol)
		}

		if i%lblStep == 0 && cd.Label != "" {
			lbl := c.sanitizeText(cd.Label)
			if len(lbl) == 10 && lbl[4] == '-' && lbl[7] == '-' {
				lbl = lbl[5:] // compact MM-DD
			}
			tw := textWidth(axisFace, lbl)
			drawText(img, axisFace, lbl, cx-tw/2, xLabelY, axisCol)
		}
	}

	// Overlay MA5 / MA10 / MA20 lines
	for mi, ms := range maSeries {
		col := maColors[mi]
		prevValid := false
		var prevX, prevY int
		for i, v := range ms {
			if math.IsNaN(v) {
				prevValid = false
				continue
			}
			cx := padL + int((float64(i)+0.5)*stepW)
			cy := yToPx(v)
			if prevValid {
				drawThickLineAA(img, float64(prevX), float64(prevY), float64(cx), float64(cy), 1.6, col)
			}
			prevX, prevY = cx, cy
			prevValid = true
		}
	}

	// Annotate period highest & lowest price
	if len(candles) >= 3 {
		hiX := padL + int((float64(highIdx)+0.5)*stepW)
		hiY := yToPx(rawMaxY)
		hiLbl := "H:" + formatNum(rawMaxY)
		hiTxtX := hiX - textWidth(smallFace, hiLbl)/2
		if hiTxtX < padL+2 {
			hiTxtX = padL + 2
		}
		if hiTxtX+textWidth(smallFace, hiLbl) > W-padR-2 {
			hiTxtX = W - padR - textWidth(smallFace, hiLbl) - 2
		}
		drawText(img, smallFace, hiLbl, hiTxtX, maxIntChart(padT+12, hiY-6), upCol)

		loX := padL + int((float64(lowIdx)+0.5)*stepW)
		loY := yToPx(rawMinY)
		loLbl := "L:" + formatNum(rawMinY)
		loTxtX := loX - textWidth(smallFace, loLbl)/2
		if loTxtX < padL+2 {
			loTxtX = padL + 2
		}
		if loTxtX+textWidth(smallFace, loLbl) > W-padR-2 {
			loTxtX = W - padR - textWidth(smallFace, loLbl) - 2
		}
		drawText(img, smallFace, loLbl, loTxtX, minIntChart(priceBottom-4, loY+14), downCol)
	}

	// Latest close dashed guide line + right-side price pill
	lastClose := candles[len(candles)-1].Close
	lastY := yToPx(lastClose)
	guideCol := upCol
	if candles[len(candles)-1].Close < candles[len(candles)-1].Open {
		guideCol = downCol
	}
	drawDashedLine(img, padL, lastY, W-padR, lastY, 5, 4, guideCol)
	badgeLbl := formatNum(lastClose)
	bw := textWidth(smallFace, badgeLbl) + 8
	fillRect(img, W-padR+2, lastY-8, W-padR+2+bw, lastY+8, guideCol)
	drawText(img, smallFace, badgeLbl, W-padR+6, lastY+4, color.RGBA{255, 255, 255, 255})

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// RenderCompare renders a normalized percentage return comparison chart (base = 0%)
// with a dashed 0% baseline and right-side final return annotations.
func (c *ChartRenderer) RenderCompare(title string, labels []string, series []Series) ([]byte, error) {
	if len(series) == 0 || len(series[0].Values) == 0 {
		return nil, errors.New("chart: empty comparison series")
	}
	// Normalize each series to % change from its first non-zero value.
	norm := make([]Series, 0, len(series))
	for _, s := range series {
		if len(s.Values) == 0 {
			continue
		}
		base := 0.0
		for _, v := range s.Values {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, errors.New("chart: non-finite (NaN/Inf) value is not supported")
			}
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

	const W, H = 960, 560
	const padL, padR, padT, padB = 78, 92, 78, 68

	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{color.RGBA{255, 255, 255, 255}}, image.Point{}, draw.Src)

	titleFace, err := c.newFace(19)
	if err != nil {
		return nil, err
	}
	defer titleFace.Close()
	axisFace, err := c.newFace(12)
	if err != nil {
		return nil, err
	}
	defer axisFace.Close()

	title = c.sanitizeText(title)
	drawTextSemiBold(img, titleFace, title, padL, 36, color.RGBA{17, 24, 39, 255})

	// Legend with final return %
	lx := padL
	for si, s := range norm {
		col := chartPalette[si%len(chartPalette)]
		fillRect(img, lx, 50, lx+14, 58, col)
		last := s.Values[len(s.Values)-1]
		name := c.sanitizeText(s.Name)
		if name == "" {
			name = fmt.Sprintf("Series %d", si+1)
		}
		lbl := fmt.Sprintf("%s (%+.1f%%)", name, last)
		drawText(img, axisFace, lbl, lx+20, 59, color.RGBA{31, 41, 55, 255})
		lx += 28 + textWidth(axisFace, lbl) + 12
	}

	minY, maxY := 0.0, 0.0
	maxN := 0
	for _, s := range norm {
		if len(s.Values) > maxN {
			maxN = len(s.Values)
		}
		for _, v := range s.Values {
			if v < minY {
				minY = v
			}
			if v > maxY {
				maxY = v
			}
		}
	}
	if maxY == minY {
		maxY += 1
		minY -= 1
	}
	margin := (maxY - minY) * 0.10
	minY -= margin
	maxY += margin

	plotW := W - padL - padR
	plotH := H - padT - padB
	yToPx := func(v float64) int {
		return padT + plotH - int(math.Round((v-minY)/(maxY-minY)*float64(plotH)))
	}

	gridCol := color.RGBA{229, 231, 235, 255}
	axisCol := color.RGBA{107, 114, 128, 255}
	for i := 0; i <= 5; i++ {
		val := minY + (maxY-minY)*float64(i)/5.0
		py := yToPx(val)
		drawLine(img, padL, py, W-padR, py, gridCol)
		lbl := fmt.Sprintf("%+.1f%%", val)
		drawText(img, axisFace, lbl, padL-textWidth(axisFace, lbl)-8, py+4, axisCol)
	}
	// Dashed 0% baseline
	zeroY := yToPx(0)
	drawDashedLine(img, padL, zeroY, W-padR, zeroY, 6, 4, color.RGBA{156, 163, 175, 255})
	drawLine(img, padL, padT, padL, H-padB, axisCol)
	drawLine(img, padL, H-padB, W-padR, H-padB, axisCol)

	for si, s := range norm {
		col := chartPalette[si%len(chartPalette)]
		var prevX, prevY int
		for i, v := range s.Values {
			var px int
			if maxN <= 1 {
				px = padL + plotW/2
			} else {
				px = padL + int(math.Round(float64(i)*float64(plotW)/float64(maxN-1)))
			}
			py := yToPx(v)
			if i > 0 {
				drawThickLineAA(img, float64(prevX), float64(prevY), float64(px), float64(py), 2.4, col)
			}
			prevX, prevY = px, py
		}
		lastVal := s.Values[len(s.Values)-1]
		fillCircleAA(img, float64(prevX), float64(prevY), 3.5, col)
		drawText(img, axisFace, fmt.Sprintf("%+.1f%%", lastVal), W-padR+8, prevY+4, col)
	}

	step := 1
	if maxN > 10 {
		step = int(math.Ceil(float64(maxN) / 8.0))
	}
	for i := 0; i < maxN; i += step {
		lbl := fmt.Sprintf("%d", i+1)
		if i < len(labels) {
			if cleanLbl := c.sanitizeText(labels[i]); cleanLbl != "" {
				lbl = cleanLbl
				if len(lbl) == 10 && lbl[4] == '-' && lbl[7] == '-' {
					lbl = lbl[5:]
				}
			}
		}
		var px int
		if maxN <= 1 {
			px = padL + plotW/2
		} else {
			px = padL + int(math.Round(float64(i)*float64(plotW)/float64(maxN-1)))
		}
		tw := textWidth(axisFace, lbl)
		drawText(img, axisFace, lbl, px-tw/2, H-padB+22, axisCol)
	}

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func rollingMA(vals []float64, window int) []float64 {
	out := make([]float64, len(vals))
	sum := 0.0
	for i, v := range vals {
		sum += v
		if i >= window {
			sum -= vals[i-window]
		}
		if i+1 >= window {
			out[i] = sum / float64(window)
		} else {
			out[i] = math.NaN()
		}
	}
	return out
}

func drawDashedLine(img *image.RGBA, x0, y0, x1, y1, dashLen, gapLen int, col color.RGBA) {
	if y0 == y1 {
		if x0 > x1 {
			x0, x1 = x1, x0
		}
		cycle := dashLen + gapLen
		for x := x0; x <= x1; x++ {
			if (x-x0)%cycle < dashLen {
				img.SetRGBA(x, y0, col)
			}
		}
		return
	}
	drawLine(img, x0, y0, x1, y1, col)
}

func formatCompactVol(v float64) string {
	av := math.Abs(v)
	switch {
	case av >= 1e8:
		return fmt.Sprintf("%.1f亿", v/1e8)
	case av >= 1e4:
		return fmt.Sprintf("%.1f万", v/1e4)
	default:
		return fmt.Sprintf("%.0f", v)
	}
}

func maxIntChart(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minIntChart(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func drawText(img *image.RGBA, face font.Face, s string, x, y int, col color.RGBA) {
	d := &font.Drawer{
		Dst:  img,
		Src:  image.NewUniform(col),
		Face: face,
		Dot:  fixed.P(x, y),
	}
	d.DrawString(s)
}

// drawTextSemiBold simulates a crisp medium/semibold weight for titles and section headings
// using subpixel horizontal reinforcement without requiring a separate Bold TTF asset.
func drawTextSemiBold(img *image.RGBA, face font.Face, s string, x, y int, col color.RGBA) {
	drawText(img, face, s, x, y, col)
	soft := color.NRGBA{R: col.R, G: col.G, B: col.B, A: 110}
	d := &font.Drawer{
		Dst:  img,
		Src:  image.NewUniform(soft),
		Face: face,
		Dot:  fixed.Point26_6{X: fixed.I(x) + 38, Y: fixed.I(y)}, // ~0.6px shift
	}
	d.DrawString(s)
}

func blendPixel(img *image.RGBA, x, y int, col color.RGBA, alpha float64) {
	if alpha <= 0 {
		return
	}
	if !image.Pt(x, y).In(img.Bounds()) {
		return
	}
	if alpha >= 1 {
		img.SetRGBA(x, y, col)
		return
	}
	dst := img.RGBAAt(x, y)
	inv := 1.0 - alpha
	img.SetRGBA(x, y, color.RGBA{
		R: uint8(math.Round(float64(col.R)*alpha + float64(dst.R)*inv)),
		G: uint8(math.Round(float64(col.G)*alpha + float64(dst.G)*inv)),
		B: uint8(math.Round(float64(col.B)*alpha + float64(dst.B)*inv)),
		A: 255,
	})
}

func fillCircleAA(img *image.RGBA, cx, cy, r float64, col color.RGBA) {
	minX := int(math.Floor(cx - r - 1))
	maxX := int(math.Ceil(cx + r + 1))
	minY := int(math.Floor(cy - r - 1))
	maxY := int(math.Ceil(cy + r + 1))
	for y := minY; y <= maxY; y++ {
		dy := float64(y) - cy
		for x := minX; x <= maxX; x++ {
			dx := float64(x) - cx
			dist := math.Hypot(dx, dy)
			alpha := r + 0.5 - dist
			if alpha > 0 {
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, col, alpha)
			}
		}
	}
}

// drawThickLineAA renders an anti-aliased line segment of thickness `width` pixels
// using exact point-to-segment distance coverage over a tight bounding box.
func drawThickLineAA(img *image.RGBA, x0, y0, x1, y1, width float64, col color.RGBA) {
	halfW := width * 0.5
	pad := math.Ceil(halfW + 1.5)
	minX := int(math.Floor(math.Min(x0, x1) - pad))
	maxX := int(math.Ceil(math.Max(x0, x1) + pad))
	minY := int(math.Floor(math.Min(y0, y1) - pad))
	maxY := int(math.Ceil(math.Max(y0, y1) + pad))

	b := img.Bounds()
	if minX < b.Min.X {
		minX = b.Min.X
	}
	if maxX >= b.Max.X {
		maxX = b.Max.X - 1
	}
	if minY < b.Min.Y {
		minY = b.Min.Y
	}
	if maxY >= b.Max.Y {
		maxY = b.Max.Y - 1
	}

	dx := x1 - x0
	dy := y1 - y0
	lenSq := dx*dx + dy*dy
	if lenSq == 0 {
		fillCircleAA(img, x0, y0, halfW, col)
		return
	}
	invLenSq := 1.0 / lenSq
	for y := minY; y <= maxY; y++ {
		py := float64(y)
		for x := minX; x <= maxX; x++ {
			px := float64(x)
			t := ((px-x0)*dx + (py-y0)*dy) * invLenSq
			if t < 0 {
				t = 0
			} else if t > 1 {
				t = 1
			}
			projX := x0 + t*dx
			projY := y0 + t*dy
			dist := math.Hypot(px-projX, py-projY)
			alpha := halfW + 0.5 - dist
			if alpha > 0 {
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, col, alpha)
			}
		}
	}
}

func textWidth(face font.Face, s string) int {
	return font.MeasureString(face, s).Ceil()
}

func fillRect(img *image.RGBA, x0, y0, x1, y1 int, col color.RGBA) {
	if x0 > x1 {
		x0, x1 = x1, x0
	}
	if y0 > y1 {
		y0, y1 = y1, y0
	}
	draw.Draw(img, image.Rect(x0, y0, x1+1, y1+1), &image.Uniform{col}, image.Point{}, draw.Src)
}

func fillCircle(img *image.RGBA, cx, cy, r int, col color.RGBA) {
	for dy := -r; dy <= r; dy++ {
		for dx := -r; dx <= r; dx++ {
			if dx*dx+dy*dy <= r*r {
				img.SetRGBA(cx+dx, cy+dy, col)
			}
		}
	}
}

func drawLine(img *image.RGBA, x0, y0, x1, y1 int, col color.RGBA) {
	b := img.Bounds()
	maxSteps := (b.Dx()+b.Dy())*2 + 32
	dx := absInt(x1 - x0)
	dy := -absInt(y1 - y0)
	sx := -1
	if x0 < x1 {
		sx = 1
	}
	sy := -1
	if y0 < y1 {
		sy = 1
	}
	err := dx + dy
	for steps := 0; steps < maxSteps; steps++ {
		img.SetRGBA(x0, y0, col)
		if x0 == x1 && y0 == y1 {
			break
		}
		e2 := 2 * err
		if e2 >= dy {
			err += dy
			x0 += sx
		}
		if e2 <= dx {
			err += dx
			y0 += sy
		}
	}
}

func drawThickLine(img *image.RGBA, x0, y0, x1, y1, radius int, col color.RGBA) {
	for ox := -radius / 2; ox <= radius/2; ox++ {
		for oy := -radius / 2; oy <= radius/2; oy++ {
			drawLine(img, x0+ox, y0+oy, x1+ox, y1+oy, col)
		}
	}
}

func absInt(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func formatNum(v float64) string {
	av := math.Abs(v)
	switch {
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
