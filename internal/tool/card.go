package tool

import (
	"errors"
	"fmt"
	"strings"

	"github.com/iMMIQ/fatfish/internal/svgrender"
)

// CardSection defines one headed block inside a rendered guide/itinerary card.
type CardSection struct {
	Heading string
	Items   []string
}

// RenderStats summarizes what was actually rendered into a table/card PNG.
type RenderStats struct {
	Sections, Items, Rows, Cols int
	Truncated                   bool
}

// RenderTableWithStats renders a comparison table PNG via SVG and returns rendering statistics.
func (c *ChartRenderer) RenderTableWithStats(title, subtitle string, headers []string, rows [][]string, highlightCol int) ([]byte, RenderStats, error) {
	var stats RenderStats
	if len(headers) == 0 || len(rows) == 0 {
		return nil, stats, errors.New(pick(len(headers) == 0, "chart.table: headers must be non-empty", "chart.table: rows must be non-empty"))
	}
	headers, rows = capSlice(headers, 7, &stats.Truncated), capSlice(rows, 25, &stats.Truncated)
	title, subtitle = c.sanitizeText(title), c.sanitizeText(subtitle)

	const outerPad, cellPadX, cellPadY, lineH = 28, 14, 10, 21
	nCols := len(headers)
	stats.Cols = nCols
	tableW := pick(nCols >= 5, 980, 880)
	W, colW := tableW+outerPad*2, make([]int, nCols)
	colW[0] = pick(nCols == 1, tableW, pick(nCols == 2, tableW/3, max(130, min(200, int(float64(tableW)*0.22)))))
	for i, rem := 1, tableW-colW[0]; i < nCols; i++ {
		colW[i] = rem/(nCols-1) + pick(i == nCols-1, rem%(nCols-1), 0)
	}

	wrapRow := func(cells []string, fs, maxL, minH int) ([][]string, int) {
		out, maxLns := make([][]string, nCols), 1
		for ci := range nCols {
			if ci < len(cells) {
				out[ci] = c.wrapTracked(cells[ci], float64(colW[ci]-cellPadX*2), fs, maxL, &stats.Truncated)
			}
			maxLns = max(maxLns, len(out[ci]))
		}
		return out, max(minH, maxLns*lineH+cellPadY*2)
	}
	wHead, headH := wrapRow(headers, 14, 2, 42)
	wRows, rowH, totalRowsH := make([][][]string, len(rows)), make([]int, len(rows)), 0
	for ri, r := range rows {
		wRows[ri], rowH[ri] = wrapRow(r, 13, 6, 38)
		totalRowsH += rowH[ri]
	}

	H := clampHeight(svgrender.HeaderHeight(subtitle)+24+headH+totalRowsH+outerPad, 0, 3000, &stats.Truncated)
	b, hdrH := c.headerSVG(W, H, "#F8FAFC", title, subtitle)
	tableTop := hdrH + 20
	curY := tableTop
	for ci, curX := 0, outerPad; ci < nCols; curX, ci = curX+colW[ci], ci+1 {
		b.Rect(float64(curX), float64(curY), float64(colW[ci]), float64(headH), pick(ci == highlightCol, "#1D4ED8", "#1E293B"), "", 0, 0)
		b.TextLines(float64(curX+cellPadX), float64(curY+cellPadY+15), 14, lineH, "#FFFFFF", "700", wHead[ci])
	}
	curY += headH

	bodyTop := curY
	for ri, rh := range rowH {
		if curY+rh > H-outerPad+4 {
			stats.Truncated = true
			break
		}
		stats.Rows++
		for ci, curX := 0, outerPad; ci < nCols; curX, ci = curX+colW[ci], ci+1 {
			bg := pick(ci == highlightCol, pick(ri%2 == 1, "#DBEAFE", "#EFF6FF"), pick(ri%2 == 1, "#F8FAFC", "#FFFFFF"))
			b.Rect(float64(curX), float64(curY), float64(colW[ci]), float64(rh), bg, "", 0, 0)
			b.TextLines(float64(curX+cellPadX), float64(curY+cellPadY+15), 13, lineH, pick(ci == 0, "#1E293B", "#0F172A"), pick(ci == 0, "700", ""), wRows[ri][ci])
		}
		b.Line(float64(outerPad), float64(curY+rh), float64(outerPad+tableW), float64(curY+rh), "#E2E8F0", 1, "")
		curY += rh
	}
	for ci, x := 1, outerPad+colW[0]; ci < nCols; x, ci = x+colW[ci], ci+1 {
		b.Line(float64(x), float64(bodyTop), float64(x), float64(curY), "#E2E8F0", 1, "")
	}
	b.Rect(float64(outerPad), float64(tableTop), float64(tableW), float64(curY-tableTop), "", "#CBD5E1", 1.2, 0)
	pngBytes, err := c.renderSVG(b)
	return pngBytes, stats, err
}

// RenderCard renders a structured multi-section guide / itinerary / checklist PNG card.
func (c *ChartRenderer) RenderCard(title, subtitle string, sections []CardSection, footer string) ([]byte, error) {
	b, _, err := c.RenderCardWithStats(title, subtitle, sections, footer)
	return b, err
}

// RenderCardWithStats renders a multi-section guide card PNG via SVG and returns rendering statistics.
func (c *ChartRenderer) RenderCardWithStats(title, subtitle string, sections []CardSection, footer string) ([]byte, RenderStats, error) {
	var stats RenderStats
	if len(sections) == 0 {
		return nil, stats, errors.New("chart.card: sections must be non-empty")
	}
	sections = capSlice(sections, 12, &stats.Truncated)
	title, subtitle = c.sanitizeText(title), c.sanitizeText(subtitle)
	const W, outerPad, innerPad, lineH = 900, 28, 22, 23
	contentW := float64(W - outerPad*2 - innerPad*2)

	type laidSec struct {
		heading string
		items   [][]string
		h       int
	}
	laid, totalSecH := make([]laidSec, 0, len(sections)), 0
	for _, s := range sections {
		ls := laidSec{heading: c.sanitizeText(s.Heading)}
		h := 28 + pick(ls.heading != "", 30, 0)
		for _, it := range s.Items {
			if it = c.sanitizeText(it); it != "" {
				w := c.wrapTracked("• "+it, contentW-12, 14, 8, &stats.Truncated)
				ls.items, h = append(ls.items, w), h+len(w)*lineH+6
			}
		}
		ls.h = h
		laid, totalSecH = append(laid, ls), totalSecH+h+12
	}

	footerLines := c.wrapTracked(footer, contentW-16, 13, 8, &stats.Truncated)
	footerH := pick(len(footerLines) > 0, len(footerLines)*20+24, 0)
	H := clampHeight(svgrender.HeaderHeight(subtitle)+20+totalSecH+footerH+outerPad, 0, 3600, &stats.Truncated)
	b, hdrH := c.headerSVG(W, H, "#F1F5F9", title, subtitle)

	curY := hdrH + 20
	for si, ls := range laid {
		if curY+ls.h > H-outerPad {
			stats.Truncated = true
			break
		}
		stats.Sections, stats.Items = stats.Sections+1, stats.Items+len(ls.items)
		drawAccentCard(b, float64(outerPad), float64(curY), float64(W-outerPad*2), float64(ls.h), 5, chartColors[si%len(chartColors)])
		y := curY + 28
		if ls.heading != "" {
			tag := pick(hasLeadingOrdinalOrTag(ls.heading), ls.heading, fmt.Sprintf("%d. %s", si+1, ls.heading))
			b.Text(float64(outerPad+innerPad), float64(y), 16, "#0F172A", "", "700", svgrender.FirstLine(tag, contentW, 16))
			y += 28
		}
		for _, w := range ls.items {
			b.Text(float64(outerPad+innerPad+4), float64(y), 14, "#334155", "", "", w[0])
			b.TextLines(float64(outerPad+innerPad+16), float64(y+lineH), 14, lineH, "#334155", "", w[1:])
			y += len(w)*lineH + 6
		}
		curY += ls.h + 12
	}
	if len(footerLines) > 0 {
		if curY+footerH <= H-outerPad+8 {
			b.Rect(float64(outerPad), float64(curY), float64(W-outerPad*2), float64(footerH), "#FEF9C3", "#FACC15", 1.2, 8)
			b.TextLines(float64(outerPad+innerPad), float64(curY+24), 13, 20, "#854D0E", "", footerLines)
		} else {
			stats.Truncated = true
		}
	}
	pngBytes, err := c.renderSVG(b)
	return pngBytes, stats, err
}

func hasLeadingOrdinalOrTag(heading string) bool {
	h := strings.TrimSpace(heading)
	low := strings.ToLower(h)
	return h != "" && (strings.HasPrefix(low, "day") || strings.HasPrefix(h, "【") || strings.HasPrefix(h, "[") ||
		strings.HasPrefix(h, "第") || (len(low) >= 2 && low[0] == 'd' && low[1] >= '0' && low[1] <= '9') || (h[0] >= '0' && h[0] <= '9'))
}
