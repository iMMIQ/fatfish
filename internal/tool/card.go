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

// RenderStats summarizes what was actually rendered into a table/card PNG so the
// calling LLM gets accurate feedback (and knows immediately if content was truncated).
type RenderStats struct {
	Sections, Items, Rows, Cols int
	Truncated                   bool
}

func firstLine(s string, maxPx float64, fs int) string {
	if ls, _ := svgrender.WrapText(s, maxPx, fs, 1); len(ls) > 0 {
		return ls[0]
	}
	return ""
}

// RenderTableWithStats renders a comparison table PNG via SVG and returns rendering statistics.
func (c *ChartRenderer) RenderTableWithStats(title, subtitle string, headers []string, rows [][]string, highlightCol int) ([]byte, RenderStats, error) {
	var stats RenderStats
	if len(headers) == 0 {
		return nil, stats, errors.New("chart.table: headers must be non-empty")
	}
	if len(rows) == 0 {
		return nil, stats, errors.New("chart.table: rows must be non-empty")
	}
	if len(headers) > 7 {
		headers, stats.Truncated = headers[:7], true
	}
	if len(rows) > 25 {
		rows, stats.Truncated = rows[:25], true
	}

	title, subtitle = c.sanitizeText(title), c.sanitizeText(subtitle)
	const outerPad, cellPadX, cellPadY, lineH = 28, 14, 10, 21
	nCols := len(headers)
	stats.Cols = nCols
	tableW := pick(nCols >= 5, 980, 880)
	W := tableW + outerPad*2

	colW := make([]int, nCols)
	switch nCols {
	case 1:
		colW[0] = tableW
	case 2:
		colW[0], colW[1] = tableW/3, tableW-tableW/3
	default:
		colW[0] = max(130, min(200, int(float64(tableW)*0.22)))
		rem := tableW - colW[0]
		for i := 1; i < nCols; i++ {
			colW[i] = rem / (nCols - 1)
		}
		colW[nCols-1] += rem % (nCols - 1)
	}

	wHead, maxHead := make([][]string, nCols), 1
	for ci, h := range headers {
		lines, trunc := svgrender.WrapText(c.sanitizeText(h), float64(colW[ci]-cellPadX*2), 14, 2)
		stats.Truncated = stats.Truncated || trunc
		wHead[ci], maxHead = lines, max(maxHead, len(lines))
	}
	headH := max(42, maxHead*lineH+cellPadY*2)

	wRows, rowH, totalRowsH := make([][][]string, len(rows)), make([]int, len(rows)), 0
	for ri, r := range rows {
		wRows[ri] = make([][]string, nCols)
		maxL := 1
		for ci := range nCols {
			cell := ""
			if ci < len(r) {
				cell = c.sanitizeText(r[ci])
			}
			lines, trunc := svgrender.WrapText(cell, float64(colW[ci]-cellPadX*2), 13, 6)
			stats.Truncated = stats.Truncated || trunc
			if len(lines) == 0 {
				lines = []string{""}
			}
			wRows[ri][ci], maxL = lines, max(maxL, len(lines))
		}
		rowH[ri] = max(38, maxL*lineH+cellPadY*2)
		totalRowsH += rowH[ri]
	}

	hdrH := pick(subtitle != "", 84, 64)
	H := hdrH + 24 + headH + totalRowsH + outerPad
	if H > 3000 {
		H, stats.Truncated = 3000, true
	}

	b := c.newSVG(W, H, "#F8FAFC")
	hdrH = b.Header("#0F172A", firstLine(title, float64(W-48), 22), firstLine(subtitle, float64(W-48), 13))
	b.Rect(0, float64(hdrH-4), float64(W), 4, "#2563EB", "", 0, 0)

	tableTop := hdrH + 20
	curY, curX := tableTop, outerPad
	for ci := range nCols {
		b.Rect(float64(curX), float64(curY), float64(colW[ci]), float64(headH), pick(ci == highlightCol, "#1D4ED8", "#1E293B"), "", 0, 0)
		for li, ln := range wHead[ci] {
			b.Text(float64(curX+cellPadX), float64(curY+cellPadY+15+li*lineH), 14, "#FFFFFF", "", "700", ln)
		}
		curX += colW[ci]
	}
	curY += headH

	for ri, rh := range rowH {
		if curY+rh > H-outerPad+4 {
			stats.Truncated = true
			break
		}
		stats.Rows++
		curX = outerPad
		for ci := range nCols {
			bg := pick(ci == highlightCol, pick(ri%2 == 1, "#DBEAFE", "#EFF6FF"), pick(ri%2 == 1, "#F8FAFC", "#FFFFFF"))
			b.Rect(float64(curX), float64(curY), float64(colW[ci]), float64(rh), bg, "", 0, 0)
			for li, ln := range wRows[ri][ci] {
				b.Text(float64(curX+cellPadX), float64(curY+cellPadY+15+li*lineH), 13, pick(ci == 0, "#1E293B", "#0F172A"), "", pick(ci == 0, "700", ""), ln)
			}
			if ci > 0 {
				b.Line(float64(curX), float64(curY), float64(curX), float64(curY+rh), "#E2E8F0", 1, "")
			}
			curX += colW[ci]
		}
		b.Line(float64(outerPad), float64(curY+rh), float64(outerPad+tableW), float64(curY+rh), "#E2E8F0", 1, "")
		curY += rh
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
	if len(sections) > 12 {
		sections, stats.Truncated = sections[:12], true
	}

	title, subtitle, footer = c.sanitizeText(title), c.sanitizeText(subtitle), c.sanitizeText(footer)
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
			if it = c.sanitizeText(it); it == "" {
				continue
			}
			wrapped, trunc := svgrender.WrapText("• "+it, contentW-12, 14, 8)
			stats.Truncated = stats.Truncated || trunc
			ls.items = append(ls.items, wrapped)
			h += len(wrapped)*lineH + 6
		}
		ls.h = h
		laid, totalSecH = append(laid, ls), totalSecH+h+12
	}

	footerLines, fTrunc := svgrender.WrapText(footer, contentW-16, 13, 8)
	stats.Truncated = stats.Truncated || fTrunc
	footerH := pick(len(footerLines) > 0, len(footerLines)*20+24, 0)

	hdrH := pick(subtitle != "", 84, 64)
	H := hdrH + 20 + totalSecH + footerH + outerPad
	if H > 3600 {
		H, stats.Truncated = 3600, true
	}

	b := c.newSVG(W, H, "#F1F5F9")
	hdrH = b.Header("#0F172A", firstLine(title, float64(W-48), 22), firstLine(subtitle, float64(W-48), 13))
	b.Rect(0, float64(hdrH-4), float64(W), 4, "#2563EB", "", 0, 0)

	curY := hdrH + 20
	for si, ls := range laid {
		if curY+ls.h > H-outerPad {
			stats.Truncated = true
			break
		}
		stats.Sections++
		stats.Items += len(ls.items)
		b.Rect(float64(outerPad), float64(curY), float64(W-outerPad*2), float64(ls.h), "#FFFFFF", "#E2E8F0", 1.2, 8)
		b.Rect(float64(outerPad), float64(curY+6), 5, float64(ls.h-12), chartColors[si%len(chartColors)], "", 0, 2)
		y := curY + 28
		if ls.heading != "" {
			tag := pick(hasLeadingOrdinalOrTag(ls.heading), ls.heading, fmt.Sprintf("%d. %s", si+1, ls.heading))
			b.Text(float64(outerPad+innerPad), float64(y), 16, "#0F172A", "", "700", firstLine(tag, contentW, 16))
			y += 28
		}
		for _, wrapped := range ls.items {
			for li, ln := range wrapped {
				b.Text(float64(outerPad+innerPad+4+pick(li > 0, 12, 0)), float64(y), 14, "#334155", "", "", ln)
				y += lineH
			}
			y += 6
		}
		curY += ls.h + 12
	}

	if len(footerLines) > 0 {
		if curY+footerH <= H-outerPad+8 {
			b.Rect(float64(outerPad), float64(curY), float64(W-outerPad*2), float64(footerH), "#FEF9C3", "#FACC15", 1.2, 8)
			for i, fl := range footerLines {
				b.Text(float64(outerPad+innerPad), float64(curY+24+i*20), 13, "#854D0E", "", "", fl)
			}
		} else {
			stats.Truncated = true
		}
	}
	pngBytes, err := c.renderSVG(b)
	return pngBytes, stats, err
}

func hasLeadingOrdinalOrTag(heading string) bool {
	h := strings.TrimSpace(heading)
	if h == "" {
		return false
	}
	low := strings.ToLower(h)
	return strings.HasPrefix(low, "day") || strings.HasPrefix(h, "【") || strings.HasPrefix(h, "[") || strings.HasPrefix(h, "第") ||
		(len(low) >= 2 && low[0] == 'd' && low[1] >= '0' && low[1] <= '9') || (h[0] >= '0' && h[0] <= '9')
}
