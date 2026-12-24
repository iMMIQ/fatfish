package tool

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/iMMIQ/fatfish/internal/svgrender"
)

// ItineraryItem defines one scheduled stop or activity inside a day card.
type ItineraryItem struct {
	Time     string  `json:"time,omitempty"`
	Name     string  `json:"name"`
	Desc     string  `json:"desc,omitempty"`
	Transit  string  `json:"transit,omitempty"`
	Cost     string  `json:"cost,omitempty"`
	Area     string  `json:"area,omitempty"`
	Tag      string  `json:"tag,omitempty"`
	Book     bool    `json:"book,omitempty"`
	RainAlt  string  `json:"rain_alt,omitempty"`
	Verified string  `json:"verified,omitempty"` // "official" | "map" | "community" | "unverified"
	Lat      float64 `json:"lat,omitempty"`
	Lon      float64 `json:"lon,omitempty"`
}

// ItineraryDay defines one day block inside a rich travel itinerary PNG card.
type ItineraryDay struct {
	Label   string          `json:"label"`
	Area    string          `json:"area,omitempty"`
	Weather string          `json:"weather,omitempty"`
	Budget  string          `json:"budget,omitempty"`
	Items   []ItineraryItem `json:"items"`
}

// RouteMapStop defines one geolocated POI pin rendered on a schematic route map.
type RouteMapStop struct {
	Day   int     `json:"day,omitempty"`
	Order int     `json:"order,omitempty"`
	Name  string  `json:"name"`
	Lat   float64 `json:"lat"`
	Lon   float64 `json:"lon"`
	Area  string  `json:"area,omitempty"`
	Type  string  `json:"type,omitempty"`
}

// RouteMapHotel defines an optional base hotel pin rendered distinctly on a route map.
type RouteMapHotel struct {
	Name string  `json:"name"`
	Lat  float64 `json:"lat"`
	Lon  float64 `json:"lon"`
}

// RouteBasemap carries optional lightweight OSM vector features (lat, lon pairs) drawn beneath POI pins.
type RouteBasemap struct {
	WaterPolys [][][2]float64
	Waterways  [][][2]float64
	RailLines  [][][2]float64
}

// RenderItineraryWithStats renders a high-density, multi-day travel itinerary card via Pure SVG.
func (c *ChartRenderer) RenderItineraryWithStats(title, subtitle string, days []ItineraryDay, checklist []string, footer string) ([]byte, RenderStats, error) {
	var stats RenderStats
	if len(days) == 0 {
		return nil, stats, errors.New("chart.itinerary: days must be non-empty")
	}
	days = capSlice(days, 10, &stats.Truncated)
	title, subtitle = c.sanitizeText(title), c.sanitizeText(subtitle)

	const W, outerPad, innerPad, timeColW, lineH = 940, 26, 18, 92, 20
	cardW := W - outerPad*2
	contentW := float64(cardW - innerPad*2 - timeColW - 22)

	type laidItem struct {
		it        ItineraryItem
		nameLines []string
		descLines []string
		rainLines []string
		h         int
		transitH  int
	}
	type laidDay struct {
		day   ItineraryDay
		items []laidItem
		h     int
	}
	laidDays := make([]laidDay, 0, len(days))
	totalH := 0
	for di, d := range days {
		if len(d.Items) == 0 {
			continue
		}
		items := capSlice(d.Items, 12, &stats.Truncated)
		ld := laidDay{day: ItineraryDay{
			Label:   cmp.Or(c.sanitizeText(d.Label), fmt.Sprintf("Day %d", di+1)),
			Area:    c.sanitizeText(d.Area),
			Weather: c.sanitizeText(d.Weather),
			Budget:  c.sanitizeText(d.Budget),
		}}
		dh := 52 + 16 // day header band + bottom padding
		for _, raw := range items {
			nm := cmp.Or(c.sanitizeText(raw.Name), "(未命名)")
			li := laidItem{
				it: ItineraryItem{
					Time:     c.sanitizeText(raw.Time),
					Name:     nm,
					Desc:     c.sanitizeText(raw.Desc),
					Transit:  c.sanitizeText(raw.Transit),
					Cost:     c.sanitizeText(raw.Cost),
					Area:     c.sanitizeText(raw.Area),
					Tag:      c.sanitizeText(raw.Tag),
					Book:     raw.Book,
					RainAlt:  c.sanitizeText(raw.RainAlt),
					Verified: strings.ToLower(strings.TrimSpace(raw.Verified)),
				},
			}
			// Reserve badge space on title line if Book/Tag/Cost/Unverified pills are present.
			badgeReserve := 0.0
			if li.it.Book {
				badgeReserve += 62
			}
			if li.it.Verified == "unverified" {
				badgeReserve += 62
			}
			if li.it.Tag != "" {
				badgeReserve += svgrender.TextWidth(li.it.Tag, 11) + 22
			}
			if li.it.Cost != "" {
				badgeReserve += svgrender.TextWidth(li.it.Cost, 11) + 22
			}
			titleW := max(180.0, contentW-badgeReserve)
			li.nameLines = c.wrapTracked(nm, titleW, 14, 2, &stats.Truncated)
			if li.it.Desc != "" {
				li.descLines = c.wrapTracked(li.it.Desc, contentW, 12, 3, &stats.Truncated)
			}
			if li.it.RainAlt != "" {
				li.rainLines = c.wrapTracked("雨天备选: "+li.it.RainAlt, contentW-18, 12, 2, &stats.Truncated)
			}
			ih := 10 + len(li.nameLines)*20
			if len(li.descLines) > 0 {
				ih += 4 + len(li.descLines)*18
			}
			if len(li.rainLines) > 0 {
				ih += 8 + len(li.rainLines)*17 + 10
			}
			li.h = max(44, ih+6)
			if li.it.Transit != "" {
				li.transitH = 26
			}
			dh += li.h + li.transitH
			ld.items = append(ld.items, li)
		}
		ld.h = dh
		laidDays = append(laidDays, ld)
		totalH += dh + 14
	}
	if len(laidDays) == 0 {
		return nil, stats, errors.New("chart.itinerary: no valid items to render")
	}

	cleanChecks := make([]string, 0, min(len(checklist), 8))
	for _, ck := range checklist {
		if ck = c.sanitizeText(ck); ck != "" {
			cleanChecks = append(cleanChecks, ck)
			if len(cleanChecks) >= 8 {
				stats.Truncated = stats.Truncated || len(checklist) > 8
				break
			}
		}
	}
	checkH := 0
	var checkWrapped [][]string
	if len(cleanChecks) > 0 {
		checkH = 38
		for _, ck := range cleanChecks {
			w := c.wrapTracked("☐ "+ck, float64(cardW-innerPad*2-10), 12, 2, &stats.Truncated)
			checkWrapped = append(checkWrapped, w)
			checkH += len(w)*19 + 4
		}
		checkH += 10
	}
	footerLines := c.wrapTracked(footer, float64(cardW-innerPad*2), 12, 6, &stats.Truncated)
	footerH := pick(len(footerLines) > 0, len(footerLines)*18+22, 0)

	H := clampHeight(svgrender.HeaderHeight(subtitle)+20+totalH+checkH+pick(checkH > 0, 12, 0)+footerH+outerPad, 300, 4200, &stats.Truncated)
	b, hdrH := c.headerSVG(W, H, "#F1F5F9", title, subtitle)
	curY := hdrH + 18

	for di, ld := range laidDays {
		if curY+ld.h > H-outerPad {
			stats.Truncated = true
			break
		}
		col := chartColors[di%len(chartColors)]
		// Card frame + colored day header band.
		b.Rect(float64(outerPad), float64(curY), float64(cardW), float64(ld.h), "#FFFFFF", "#CBD5E1", 1.1, 10)
		b.Rect(float64(outerPad), float64(curY), float64(cardW), 44, col, "", 0, 10)
		b.Rect(float64(outerPad), float64(curY+30), float64(cardW), 14, col, "", 0, 0)
		b.Text(float64(outerPad+innerPad), float64(curY+28), 16, "#FFFFFF", "", "700", svgrender.FirstLine(ld.day.Label, 340, 16))

		// Right-aligned metadata pills inside day header (Area / Weather / Budget).
		pillX := float64(outerPad + cardW - innerPad)
		for _, meta := range []struct {
			txt, bg, fg string
		}{
			{ld.day.Budget, "rgba(255,255,255,0.22)", "#FFFFFF"},
			{ld.day.Weather, "rgba(255,255,255,0.22)", "#FFFFFF"},
			{ld.day.Area, "rgba(15,23,42,0.26)", "#F8FAFC"},
		} {
			if meta.txt == "" {
				continue
			}
			clipped := svgrender.FirstLine(meta.txt, 170, 12)
			pw := svgrender.TextWidth(clipped, 12) + 18
			pillX -= pw
			if pillX > float64(outerPad+240) {
				b.Rect(pillX, float64(curY+10), pw, 24, meta.bg, "", 0, 12)
				b.Text(pillX+9, float64(curY+26), 12, meta.fg, "", "700", clipped)
				pillX -= 8
			}
		}

		// Timeline spine.
		spineX := float64(outerPad + innerPad + timeColW + 6)
		itemY := curY + 54
		firstDotY, lastDotY := itemY+18, itemY+18
		if len(ld.items) > 1 {
			yScan := itemY
			for ii, li := range ld.items {
				if ii == len(ld.items)-1 {
					lastDotY = yScan + 18
				}
				yScan += li.h + li.transitH
			}
			b.Line(spineX, float64(firstDotY), spineX, float64(lastDotY), "#CBD5E1", 2.0, "")
		}

		for _, li := range ld.items {
			stats.Items++
			dotY := float64(itemY + 18)
			if li.it.Time != "" {
				tm := svgrender.FirstLine(li.it.Time, float64(timeColW-10), 12)
				b.Text(float64(outerPad+innerPad), dotY+4, 12, "#475569", "", "700", tm)
			}
			b.Circle(spineX, dotY, 6.5, "#FFFFFF", col, 2.2)

			tx := spineX + 20
			b.TextLines(tx, float64(itemY+22), 14, 20, "#0F172A", "700", li.nameLines)

			// Trailing badges on top right of stop row.
			bx := float64(outerPad + cardW - innerPad)
			drawBadge := func(txt, bg, border, fg string) {
				if txt == "" {
					return
				}
				cl := svgrender.FirstLine(txt, 140, 11)
				pw := svgrender.TextWidth(cl, 11) + 14
				bx -= pw
				b.Rect(bx, float64(itemY+7), pw, 20, bg, border, 0.9, 10)
				b.Text(bx+7, float64(itemY+21), 11, fg, "", "700", cl)
				bx -= 6
			}
			if li.it.Cost != "" {
				drawBadge(li.it.Cost, "#F1F5F9", "#CBD5E1", "#334155")
			}
			if li.it.Tag != "" {
				drawBadge(li.it.Tag, "#EFF6FF", "#BFDBFE", "#1D4ED8")
			}
			if li.it.Book {
				drawBadge("需预约", "#FEF3C7", "#F59E0B", "#92400E")
			}
			if li.it.Verified == "unverified" {
				drawBadge("待核验", "#FFF7ED", "#FDBA74", "#C2410C")
			}

			subY := float64(itemY + 22 + len(li.nameLines)*20 - 1)
			if len(li.descLines) > 0 {
				b.TextLines(tx, subY, 12, 18, "#475569", "", li.descLines)
				subY += float64(len(li.descLines)*18 + 6)
			}
			if len(li.rainLines) > 0 {
				rh := float64(len(li.rainLines)*17 + 10)
				b.Rect(tx, subY-12, contentW, rh, "#F0F9FF", "#7DD3FC", 0.9, 6)
				b.TextLines(tx+10, subY+3, 12, 17, "#0369A1", "", li.rainLines)
			}

			itemY += li.h
			if li.it.Transit != "" {
				tr := svgrender.FirstLine("→ "+li.it.Transit, contentW-20, 11)
				pw := svgrender.TextWidth(tr, 11) + 16
				b.Rect(tx, float64(itemY+1), pw, 20, "#F8FAFC", "#CBD5E1", 0.9, 10)
				b.Text(tx+8, float64(itemY+15), 11, "#64748B", "", "", tr)
				itemY += li.transitH
			}
		}
		stats.Sections++
		curY += ld.h + 14
	}

	if len(checkWrapped) > 0 && curY+checkH <= H-outerPad+4 {
		b.Rect(float64(outerPad), float64(curY), float64(cardW), float64(checkH), "#FFFFFF", "#CBD5E1", 1.1, 8)
		b.Text(float64(outerPad+innerPad), float64(curY+25), 14, "#0F172A", "", "700", "行前与预约清单")
		cy := float64(curY + 46)
		for _, w := range checkWrapped {
			b.TextLines(float64(outerPad+innerPad), cy, 12, 19, "#334155", "", w)
			cy += float64(len(w)*19 + 4)
		}
		curY += checkH + 12
	}
	if len(footerLines) > 0 && curY+footerH <= H-outerPad+6 {
		b.Rect(float64(outerPad), float64(curY), float64(cardW), float64(footerH), "#FEF9C3", "#FACC15", 1.1, 8)
		b.TextLines(float64(outerPad+innerPad), float64(curY+22), 12, 18, "#854D0E", "", footerLines)
	}
	pngBytes, err := c.renderSVG(b)
	return pngBytes, stats, err
}

// RenderRouteMapWithStats renders a Mercator-projected schematic multi-day POI route map via Pure SVG.
func (c *ChartRenderer) RenderRouteMapWithStats(title, subtitle string, stops []RouteMapStop, hotel *RouteMapHotel, footer string) ([]byte, RenderStats, error) {
	return c.RenderRouteMapWithBasemap(title, subtitle, stops, hotel, nil, footer)
}

// RenderRouteMapWithBasemap renders a Mercator-projected route map with optional water/river/rail vector basemap layers.
func (c *ChartRenderer) RenderRouteMapWithBasemap(title, subtitle string, stops []RouteMapStop, hotel *RouteMapHotel, bm *RouteBasemap, footer string) ([]byte, RenderStats, error) {
	var stats RenderStats
	valid := make([]RouteMapStop, 0, min(len(stops), 36))
	for _, s := range stops {
		if math.IsNaN(s.Lat) || math.IsNaN(s.Lon) || (s.Lat == 0 && s.Lon == 0) || s.Lat < -85 || s.Lat > 85 || s.Lon < -180 || s.Lon > 180 {
			continue
		}
		s.Name = cmp.Or(c.sanitizeText(s.Name), "点位")
		s.Area = c.sanitizeText(s.Area)
		if s.Day <= 0 {
			s.Day = 1
		}
		valid = append(valid, s)
		if len(valid) >= 36 {
			stats.Truncated = stats.Truncated || len(stops) > 36
			break
		}
	}
	if len(valid) == 0 {
		return nil, stats, errors.New("chart.route_map: at least 1 stop with valid lat/lon is required")
	}
	title, subtitle = c.sanitizeText(title), c.sanitizeText(subtitle)

	hasHotel := hotel != nil && !math.IsNaN(hotel.Lat) && !math.IsNaN(hotel.Lon) && (hotel.Lat != 0 || hotel.Lon != 0) && hotel.Lat >= -85 && hotel.Lat <= 85 && hotel.Lon >= -180 && hotel.Lon <= 180

	mercY := func(lat float64) float64 {
		rad := lat * math.Pi / 180.0
		return math.Log(math.Tan(math.Pi/4.0 + rad/2.0))
	}
	mercX := func(lon float64) float64 { return lon * math.Pi / 180.0 }

	minX, maxX := mercX(valid[0].Lon), mercX(valid[0].Lon)
	minY, maxY := mercY(valid[0].Lat), mercY(valid[0].Lat)
	meanLat := valid[0].Lat
	for _, s := range valid[1:] {
		x, y := mercX(s.Lon), mercY(s.Lat)
		minX, maxX = min(minX, x), max(maxX, x)
		minY, maxY = min(minY, y), max(maxY, y)
		meanLat += s.Lat
	}
	meanLat /= float64(len(valid))
	if hasHotel {
		hx, hy := mercX(hotel.Lon), mercY(hotel.Lat)
		minX, maxX = min(minX, hx), max(maxX, hx)
		minY, maxY = min(minY, hy), max(maxY, hy)
	}
	// Prevent degenerate bounding box for single-point or ultra-close POIs (~1.8km min span).
	minSpan := 0.00028
	if maxX-minX < minSpan {
		cx := (minX + maxX) / 2
		minX, maxX = cx-minSpan/2, cx+minSpan/2
	}
	if maxY-minY < minSpan {
		cy := (minY + maxY) / 2
		minY, maxY = cy-minSpan/2, cy+minSpan/2
	}

	const W, outerPad, mapW, mapH = 940, 26, 888, 560
	innerPad := 64.0
	spanX, spanY := maxX-minX, maxY-minY
	scale := min((float64(mapW)-innerPad*2)/spanX, (float64(mapH)-innerPad*2)/spanY)
	cxWorld, cyWorld := (minX+maxX)/2, (minY+maxY)/2

	// Group stops by day stably.
	daySet := map[int][]RouteMapStop{}
	var dayKeys []int
	for _, s := range valid {
		if len(daySet[s.Day]) == 0 {
			dayKeys = append(dayKeys, s.Day)
		}
		daySet[s.Day] = append(daySet[s.Day], s)
	}
	slices.Sort(dayKeys)
	for _, dk := range dayKeys {
		grp := daySet[dk]
		hasOrd := slices.ContainsFunc(grp, func(s RouteMapStop) bool { return s.Order > 0 })
		if hasOrd {
			slices.SortStableFunc(grp, func(a, b RouteMapStop) int { return cmp.Compare(a.Order, b.Order) })
			daySet[dk] = grp
		}
	}

	legendRows := (len(dayKeys) + 2) / 3
	legendH := max(46, legendRows*26+20)
	footerLines := c.wrapTracked(footer, float64(mapW-28), 12, 3, &stats.Truncated)
	footerH := pick(len(footerLines) > 0, len(footerLines)*18+18, 0)
	H := svgrender.HeaderHeight(subtitle) + 18 + mapH + 12 + legendH + pick(footerH > 0, footerH+10, 0) + outerPad
	b, hdrH := c.headerSVG(W, H, "#F8FAFC", title, subtitle)

	mapTop := float64(hdrH + 18)
	mapLeft := float64(outerPad)
	project := func(lat, lon float64) (float64, float64) {
		px := mapLeft + float64(mapW)/2 + (mercX(lon)-cxWorld)*scale
		py := mapTop + float64(mapH)/2 - (mercY(lat)-cyWorld)*scale
		return px, py
	}

	// Map canvas + soft grid background + clipped optional vector basemap (water/rivers/rail).
	b.Rect(mapLeft, mapTop, float64(mapW), float64(mapH), "#F8FAFC", "#CBD5E1", 1.2, 10)
	b.Raw(fmt.Sprintf(`<defs><clipPath id="mapClip"><rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="10"/></clipPath></defs><g clip-path="url(#mapClip)">`, mapLeft, mapTop, float64(mapW), float64(mapH)))
	for i := 1; i < 6; i++ {
		gx := mapLeft + float64(mapW)*float64(i)/6.0
		b.Line(gx, mapTop, gx, mapTop+float64(mapH), "#E2E8F0", 1, "4,4")
	}
	for i := 1; i < 5; i++ {
		gy := mapTop + float64(mapH)*float64(i)/5.0
		b.Line(mapLeft, gy, mapLeft+float64(mapW), gy, "#E2E8F0", 1, "4,4")
	}
	if bm != nil {
		var sb strings.Builder
		for _, poly := range bm.WaterPolys {
			if len(poly) < 3 {
				continue
			}
			sb.Reset()
			for i, pt := range poly {
				px, py := project(pt[0], pt[1])
				if i == 0 {
					fmt.Fprintf(&sb, "M%.1f,%.1f", px, py)
				} else {
					fmt.Fprintf(&sb, " L%.1f,%.1f", px, py)
				}
			}
			sb.WriteString(" Z")
			b.Raw(fmt.Sprintf(`<path d="%s" fill="#DBEAFE" fill-opacity="0.55" stroke="#93C5FD" stroke-width="0.9"/>`, sb.String()))
		}
		for _, way := range bm.Waterways {
			if len(way) < 2 {
				continue
			}
			sb.Reset()
			for i, pt := range way {
				px, py := project(pt[0], pt[1])
				if i == 0 {
					fmt.Fprintf(&sb, "M%.1f,%.1f", px, py)
				} else {
					fmt.Fprintf(&sb, " L%.1f,%.1f", px, py)
				}
			}
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#93C5FD" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" stroke-opacity="0.72"/>`, sb.String()))
		}
		for _, rl := range bm.RailLines {
			if len(rl) < 2 {
				continue
			}
			sb.Reset()
			for i, pt := range rl {
				px, py := project(pt[0], pt[1])
				if i == 0 {
					fmt.Fprintf(&sb, "M%.1f,%.1f", px, py)
				} else {
					fmt.Fprintf(&sb, " L%.1f,%.1f", px, py)
				}
			}
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#94A3B8" stroke-width="1.3" stroke-dasharray="4,3" stroke-opacity="0.60"/>`, sb.String()))
		}
	}
	b.Raw(`</g>`)
	// North arrow (top-right inside map).
	nx, ny := mapLeft+float64(mapW)-34, mapTop+36
	b.Circle(nx, ny, 16, "#FFFFFF", "#CBD5E1", 1)
	b.Raw(fmt.Sprintf(`<polygon points="%.1f,%.1f %.1f,%.1f %.1f,%.1f" fill="#1E293B"/>`, nx, ny-11, nx-4.5, ny+2, nx+4.5, ny+2))
	b.Text(nx-4, ny+12, 9, "#334155", "", "700", "N")

	// Day cluster halos & route polylines with directional midpoint chevrons.
	dayDistKm := make(map[int]float64, len(dayKeys))
	type pinPos struct {
		x, y float64
		col  string
		num  int
		name string
	}
	var allPins []pinPos
	for di, dk := range dayKeys {
		grp := daySet[dk]
		col := chartColors[di%len(chartColors)]
		pts := make([]struct{ x, y float64 }, len(grp))
		var sumX, sumY float64
		for i, s := range grp {
			px, py := project(s.Lat, s.Lon)
			pts[i] = struct{ x, y float64 }{px, py}
			sumX += px
			sumY += py
			allPins = append(allPins, pinPos{x: px, y: py, col: col, num: i + 1, name: s.Name})
		}
		if len(pts) >= 2 {
			mx, my := sumX/float64(len(pts)), sumY/float64(len(pts))
			var rx, ry float64
			for _, p := range pts {
				rx = max(rx, math.Abs(p.x-mx))
				ry = max(ry, math.Abs(p.y-my))
			}
			b.Raw(fmt.Sprintf(`<ellipse cx="%.1f" cy="%.1f" rx="%.1f" ry="%.1f" fill="%s" fill-opacity="0.06" stroke="%s" stroke-opacity="0.22" stroke-dasharray="6,4" stroke-width="1.2"/>`,
				mx, my, rx+28, ry+26, col, col))
			for i := range len(pts) - 1 {
				dayDistKm[dk] += haversineKm(grp[i].Lat, grp[i].Lon, grp[i+1].Lat, grp[i+1].Lon)
				x1, y1, x2, y2 := pts[i].x, pts[i].y, pts[i+1].x, pts[i+1].y
				b.Line(x1, y1, x2, y2, col, 2.8, "")
				// Mid-segment chevron arrow.
				if segLen := math.Hypot(x2-x1, y2-y1); segLen >= 42 {
					ang := math.Atan2(y2-y1, x2-x1)
					mx2, my2 := (x1+x2)/2, (y1+y2)/2
					const sz = 7.0
					lx, ly := mx2-sz*math.Cos(ang-0.55), my2-sz*math.Sin(ang-0.55)
					rx2, ry2 := mx2-sz*math.Cos(ang+0.55), my2-sz*math.Sin(ang+0.55)
					b.Raw(fmt.Sprintf(`<polyline points="%.1f,%.1f %.1f,%.1f %.1f,%.1f" fill="none" stroke="%s" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/>`, lx, ly, mx2, my2, rx2, ry2, col))
				}
			}
		}
	}

	// Optional Hotel base pin + dashed hotel-to-first-stop anchors.
	var hotelX, hotelY float64
	if hasHotel {
		hotelX, hotelY = project(hotel.Lat, hotel.Lon)
		for _, dk := range dayKeys {
			if grp := daySet[dk]; len(grp) > 0 {
				fx, fy := project(grp[0].Lat, grp[0].Lon)
				b.Line(hotelX, hotelY, fx, fy, "#D97706", 1.2, "3,4")
			}
		}
		b.Raw(fmt.Sprintf(`<rect x="%.1f" y="%.1f" width="24" height="24" rx="5" transform="rotate(45 %.1f %.1f)" fill="#F59E0B" stroke="#FFFFFF" stroke-width="2"/>`, hotelX-12, hotelY-12, hotelX, hotelY))
		b.Text(hotelX-6, hotelY+4, 11, "#FFFFFF", "", "700", "住")
	}

	// Numbered POI pins.
	for _, p := range allPins {
		b.Circle(p.x, p.y, 12.5, p.col, "#FFFFFF", 2.2)
		lbl := fmt.Sprintf("%d", p.num)
		b.Text(p.x-svgrender.TextWidth(lbl, 11)/2, p.y+4, 11, "#FFFFFF", "", "700", lbl)
	}

	// Collision-avoidance CJK label placement (8 candidate offsets around each pin).
	type rect struct{ x0, y0, x1, y1 float64 }
	overlaps := func(a, c rect) bool {
		return !(a.x1 <= c.x0 || c.x1 <= a.x0 || a.y1 <= c.y0 || c.y1 <= a.y0)
	}
	var placed []rect
	for _, p := range allPins {
		placed = append(placed, rect{p.x - 14, p.y - 14, p.x + 14, p.y + 14})
	}
	if hasHotel {
		placed = append(placed, rect{hotelX - 18, hotelY - 18, hotelX + 18, hotelY + 18})
	}
	placeLabel := func(px, py float64, txt, bg, border, fg string) {
		cl := svgrender.FirstLine(txt, 145, 11)
		lw, lh := svgrender.TextWidth(cl, 11)+12, 20.0
		offsets := [][2]float64{
			{15, -lh / 2}, {-15 - lw, -lh / 2},
			{-lw / 2, -16 - lh}, {-lw / 2, 16},
			{13, -15 - lh}, {13, 15},
			{-13 - lw, -15 - lh}, {-13 - lw, 15},
		}
		best := rect{px + 15, py - lh/2, px + 15 + lw, py + lh/2}
		minPenalty := math.MaxFloat64
		for _, off := range offsets {
			cand := rect{px + off[0], py + off[1], px + off[0] + lw, py + off[1] + lh}
			pen := 0.0
			if cand.x0 < mapLeft+6 || cand.x1 > mapLeft+float64(mapW)-6 || cand.y0 < mapTop+6 || cand.y1 > mapTop+float64(mapH)-6 {
				pen += 100
			}
			for _, ex := range placed {
				if overlaps(cand, ex) {
					pen += 50
				}
			}
			if pen < minPenalty {
				minPenalty = pen
				best = cand
				if pen == 0 {
					break
				}
			}
		}
		placed = append(placed, best)
		b.Rect(best.x0, best.y0, lw, lh, bg, border, 0.9, 5)
		b.Text(best.x0+6, best.y0+14, 11, fg, "", "700", cl)
	}
	if hasHotel {
		placeLabel(hotelX, hotelY, "住: "+cmp.Or(c.sanitizeText(hotel.Name), "住宿"), "#FEF3C7", "#F59E0B", "#92400E")
	}
	for _, p := range allPins {
		placeLabel(p.x, p.y, p.name, "rgba(255,255,255,0.92)", "#CBD5E1", "#0F172A")
	}

	// Scale bar (bottom-left inside map).
	metersPerPx := (6371000.0 * math.Cos(meanLat*math.Pi/180.0)) / scale
	targetM := metersPerPx * 110.0
	niceSteps := []float64{100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000}
	stepM := niceSteps[0]
	for _, ns := range niceSteps {
		if ns <= targetM*1.35 {
			stepM = ns
		}
	}
	barPx := max(36.0, min(170.0, stepM/metersPerPx))
	sbX, sbY := mapLeft+18, mapTop+float64(mapH)-20
	b.Rect(sbX-6, sbY-22, barPx+16, 28, "rgba(255,255,255,0.88)", "#CBD5E1", 0.9, 5)
	b.Line(sbX, sbY-3, sbX+barPx, sbY-3, "#0F172A", 2.4, "")
	b.Line(sbX, sbY-8, sbX, sbY, "#0F172A", 2, "")
	b.Line(sbX+barPx, sbY-8, sbX+barPx, sbY, "#0F172A", 2, "")
	stepLbl := fmt.Sprintf("%.0f m", stepM)
	if stepM >= 1000 {
		stepLbl = fmt.Sprintf("%.0f km", stepM/1000.0)
	}
	b.Text(sbX+4, sbY-9, 10, "#334155", "", "700", stepLbl)

	// Legend strip below map.
	legTop := mapTop + float64(mapH) + 12
	b.Rect(mapLeft, legTop, float64(mapW), float64(legendH), "#FFFFFF", "#CBD5E1", 1.0, 8)
	colW := float64(mapW-32) / 3.0
	for i, dk := range dayKeys {
		col := chartColors[i%len(chartColors)]
		lx := mapLeft + 18 + float64(i%3)*colW
		ly := legTop + 26 + float64(i/3)*24
		b.Circle(lx+5, ly-4, 5.5, col, "", 0)
		txt := fmt.Sprintf("Day %d · %d站", dk, len(daySet[dk]))
		if dayDistKm[dk] > 0 {
			txt += fmt.Sprintf(" · 直线 %.1f km", dayDistKm[dk])
		}
		b.Text(lx+16, ly, 12, "#0F172A", "", "700", svgrender.FirstLine(txt, colW-24, 12))
	}
	if len(footerLines) > 0 {
		fy := legTop + float64(legendH) + 10
		b.Rect(mapLeft, fy, float64(mapW), float64(footerH), "#FEF9C3", "#FACC15", 1.0, 8)
		b.TextLines(mapLeft+14, fy+20, 12, 18, "#854D0E", "", footerLines)
	}
	stats.Sections, stats.Items = len(dayKeys), len(allPins)
	pngBytes, err := c.renderSVG(b)
	return pngBytes, stats, err
}
