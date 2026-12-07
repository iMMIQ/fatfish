package travel

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/svgrender"
)

// Simplified equirectangular continent/island polygons (lon, lat) for zero-asset world map rendering.
var worldPolygons = [][][2]float64{
	{{-168, 66}, {-162, 70}, {-140, 70}, {-125, 70}, {-110, 68}, {-94, 62}, {-82, 62}, {-78, 52}, {-64, 60}, {-55, 52}, {-60, 46}, {-70, 42}, {-76, 35}, {-81, 25}, {-83, 30}, {-90, 29}, {-97, 26}, {-97, 19}, {-87, 21}, {-84, 10}, {-79, 8}, {-85, 11}, {-92, 15}, {-105, 20}, {-110, 25}, {-117, 32}, {-124, 41}, {-124, 49}, {-135, 57}, {-150, 60}, {-162, 55}},
	{{-52, 60}, {-42, 60}, {-32, 68}, {-18, 76}, {-24, 82}, {-48, 82}, {-62, 76}, {-54, 68}}, {{-79, 9}, {-72, 12}, {-62, 10}, {-50, 1}, {-35, -6}, {-38, -14}, {-41, -23}, {-52, -33}, {-58, -38}, {-65, -43}, {-68, -55}, {-74, -52}, {-73, -40}, {-71, -30}, {-70, -18}, {-81, -5}, {-79, 2}},
	{{-9, 37}, {-9, 43}, {-2, 43}, {-5, 48}, {2, 51}, {8, 54}, {10, 57}, {5, 60}, {10, 64}, {20, 70}, {31, 70}, {42, 66}, {50, 66}, {58, 55}, {44, 46}, {38, 45}, {30, 46}, {26, 41}, {23, 37}, {19, 41}, {13, 45}, {16, 40}, {12, 42}, {8, 44}, {3, 43}, {-5, 36}},
	{{-6, 50}, {1, 51}, {-1, 55}, {-4, 58}, {-6, 56}, {-5, 52}}, {{-10, 52}, {-6, 52}, {-6, 55}, {-9, 55}}, {{-24, 64}, {-14, 64}, {-15, 66}, {-23, 66}}, {{44, -25}, {47, -25}, {50, -13}, {47, -14}, {44, -20}},
	{{-17, 15}, {-13, 28}, {-6, 36}, {10, 37}, {12, 33}, {25, 32}, {33, 31}, {39, 21}, {43, 12}, {51, 12}, {42, 0}, {40, -11}, {35, -24}, {28, -33}, {18, -34}, {14, -22}, {12, -6}, {9, 4}, {2, 6}, {-8, 5}, {-16, 11}},
	{{27, 41}, {36, 37}, {35, 31}, {44, 13}, {59, 22}, {51, 26}, {56, 26}, {66, 25}, {73, 20}, {77, 8}, {81, 16}, {88, 22}, {93, 20}, {98, 16}, {100, 7}, {104, 1}, {104, 10}, {109, 12}, {106, 20}, {114, 22}, {121, 25}, {122, 31}, {120, 36}, {126, 38}, {129, 35}, {131, 42}, {140, 52}, {142, 60}, {160, 60}, {175, 66}, {160, 70}, {135, 72}, {105, 76}, {80, 73}, {62, 69}, {50, 66}, {58, 55}, {48, 46}, {41, 41}},
	{{130, 31}, {132, 33}, {136, 34}, {140, 36}, {141, 41}, {145, 44}, {141, 45}, {139, 39}, {135, 36}, {130, 34}}, {{120, 22}, {122, 25}, {121, 25}, {120, 23}}, {{120, 14}, {122, 18}, {124, 13}, {126, 7}, {122, 7}},
	{{95, 5}, {104, -1}, {106, -6}, {101, -4}}, {{106, -6}, {115, -8}, {114, -9}, {106, -7}}, {{109, 1}, {117, 6}, {119, 1}, {116, -3}, {111, -3}},
	{{114, -22}, {122, -18}, {130, -12}, {136, -12}, {142, -11}, {146, -18}, {153, -27}, {150, -37}, {141, -38}, {135, -35}, {129, -32}, {115, -34}, {113, -26}}, {{167, -46}, {174, -41}, {178, -37}, {173, -35}, {172, -41}, {166, -45}},
}

const boardingPassShell = `<rect x="24" y="24" width="852" height="372" rx="16" fill="#162138" stroke="#334155" stroke-width="1.2"/>` +
	`<path d="M24,40A16,16 0 0 1 40,24H860A16,16 0 0 1 876,40V86H24Z" fill="%[1]s"/>` +
	`<line x1="24" y1="86" x2="876" y2="86" stroke="%[2]s" stroke-width="2"/>` +
	`<line x1="624" y1="98" x2="624" y2="384" stroke="#334155" stroke-width="1.5" stroke-dasharray="6,5"/>` +
	`<circle cx="624" cy="24" r="11" fill="#0B132B" stroke="#334155" stroke-width="1.2"/><rect x="612" y="12" width="24" height="12" fill="#0B132B"/>` +
	`<circle cx="624" cy="396" r="11" fill="#0B132B" stroke="#334155" stroke-width="1.2"/><rect x="612" y="397" width="24" height="12" fill="#0B132B"/>` +
	`<line x1="188" y1="148" x2="452" y2="148" stroke="%[2]s" stroke-width="2.2" stroke-dasharray="5,4"/>` +
	`<circle cx="188" cy="148" r="4" fill="#F8FAFC"/><circle cx="452" cy="148" r="4.5" fill="%[2]s"/>` +
	`<rect x="272" y="135" width="96" height="26" rx="13" fill="#1E293B" stroke="%[2]s" stroke-width="1.2"/>` +
	`<line x1="48" y1="218" x2="600" y2="218" stroke="#334155" stroke-width="1"/>` +
	`<rect x="650" y="108" width="118" height="26" rx="13" fill="%[3]s"/>` +
	`<g font-family="Noto Sans SC" font-size="11" font-weight="600" fill="#94A3B8">` +
	`<text x="48" y="244">RECENT NOTE · 随手记</text><text x="650" y="164">LOCAL TIME</text>` +
	`<text x="650" y="250">WEATHER</text><text x="650" y="338">TOTAL DISTANCE</text></g>`

// OverviewData bundles current travel state, city, visits, journal, and suggestions for Console & rendering.
type OverviewData struct {
	Enabled                                      bool
	State                                        *model.TravelState
	CurrentCity                                  model.TravelCity
	NextCity                                     *model.TravelCity
	LocalTimeStr, TimezoneDelta, SnapshotPreview string
	CitiesVisited, CountriesCount, DaysOnRoad    int
	Visits                                       []model.TravelVisit
	Journal                                      []model.TravelJournalEntry
	Suggestions                                  []model.TravelSuggestion
}

// Overview collects full read-only diagnostics for the Admin Console /travel page.
func (s *Service) Overview(ctx context.Context) (*OverviewData, error) {
	now, st, cur, nc, _, groupLoc, _, err := s.renderView(ctx)
	if err != nil {
		return nil, err
	}
	curLoc := loadCityLocation(cur.Timezone)
	localNow := now.In(curLoc)
	d := &OverviewData{
		Enabled: s.Enabled(), State: st, CurrentCity: cur,
		LocalTimeStr:    localNow.Format("2006-01-02 15:04") + " " + periodZH(localNow.Hour()),
		TimezoneDelta:   formatTimezoneDelta(now, groupLoc, curLoc),
		DaysOnRoad:      max(1, int(now.Sub(st.StartedAt).Hours()/24)+1),
		SnapshotPreview: s.SnapshotForChannel(ctx, "", now, groupLoc),
	}
	if nc.ID != "" {
		d.NextCity = &nc
	}
	d.CitiesVisited, d.CountriesCount, _ = s.store.CountTravelStats(ctx)
	d.Visits, _ = s.store.ListTravelVisits(ctx, 40, false)
	d.Journal, _ = s.store.ListTravelJournal(ctx, 20)
	d.Suggestions, _ = s.store.ListTravelSuggestions(ctx, "", 20)
	return d, nil
}

func (s *Service) renderView(ctx context.Context) (time.Time, *model.TravelState, model.TravelCity, model.TravelCity, bool, *time.Location, string, error) {
	now := time.Now()
	st, err := s.EnsureState(ctx, now)
	if err != nil {
		return now, nil, model.TravelCity{}, model.TravelCity{}, false, nil, "", err
	}
	_, groupLoc, _, fontPath, _, _ := s.snapshotConfig()
	cur, _ := CityByID(st.CurrentCityID)
	nc, ok := CityByID(st.NextCityID)
	if !ok || st.NextCityID == "" {
		nc = model.TravelCity{}
	}
	return now, st, cur, nc, nc.ID != "" && st.Status == "in_transit", groupLoc, fontPath, nil
}

// RenderMapPNG renders a dark-theme world footprint map PNG with great-circle arcs, visited markers, and stats.
func (s *Service) RenderMapPNG(ctx context.Context) ([]byte, error) {
	now, st, cur, nc, inTransit, _, fontPath, err := s.renderView(ctx)
	if err != nil {
		return nil, err
	}
	visits, _ := s.store.ListTravelVisits(ctx, 200, true)
	citiesCnt, countriesCnt, _ := s.store.CountTravelStats(ctx)

	const mapX, mapY, mapW, mapH = 24.0, 58.0, 912.0, 422.0
	proj := func(lat, lon float64) (float64, float64) {
		return mapX + (lon+180)/360*mapW, mapY + (82-max(-62.0, min(82.0, lat)))/144*mapH
	}
	b := svgrender.New(960, 540, "#0B132B")
	b.Rect(mapX, mapY, mapW, mapH, "#0F1A36", "#26385E", 1.2, 8)
	var grid, land strings.Builder
	for lon := -150.0; lon <= 150; lon += 30 {
		x, _ := proj(0, lon)
		fmt.Fprintf(&grid, "M%.1f,%.1fV%.1f ", x, mapY, mapY+mapH)
	}
	for lat := -45.0; lat <= 60; lat += 25 {
		_, y := proj(lat, 0)
		fmt.Fprintf(&grid, "M%.1f,%.1fH%.1f ", mapX, y, mapX+mapW)
	}
	b.Path(grid.String(), "", "#1B2A4A", 0.8)
	_, eqY := proj(0, 0)
	b.Line(mapX, eqY, mapX+mapW, eqY, "#2A406E", 1.0, "4,4")
	for _, poly := range worldPolygons {
		for i, p := range poly {
			x, y := proj(p[1], p[0])
			appendPt(&land, i == 0, x, y)
		}
		land.WriteByte('Z')
	}
	b.Path(strings.TrimLeft(land.String(), " "), "#1D2D4C", "#3B527A", 0.9)
	for i := 1; i < len(visits); i++ {
		b.Path(arcPath(visits[i-1].Lat, visits[i-1].Lon, visits[i].Lat, visits[i].Lon, proj), "", "#38BDF8", 1.8)
	}

	var placed [][4]float64
	tryLabel := func(text string, x, y float64, col, weight string) {
		tw := svgrender.TextWidth(text, 11)
		if x+tw+6 > mapX+mapW-4 {
			x -= tw + 16
		}
		lx := max(mapX+4, x)
		bx := [4]float64{lx, y - 12, lx + tw + 4, y + 3}
		if !slices.ContainsFunc(placed, func(p [4]float64) bool { return bx[0] < p[2] && bx[2] > p[0] && bx[1] < p[3] && bx[3] > p[1] }) {
			placed = append(placed, bx)
			b.Text(lx, y, 11, col, "", weight, text)
		}
	}
	pulse := func(x, y float64, fill, stroke string) {
		b.Raw(fmt.Sprintf(`<circle cx="%.1f" cy="%.1f" r="14" fill="%s" fill-opacity="0.18"/><circle cx="%.1f" cy="%.1f" r="9" fill="%s" fill-opacity="0.33"/>`, x, y, fill, x, y, fill))
		b.Circle(x, y, 5, fill, stroke, 1.4)
	}

	headerRight := fmt.Sprintf("当前: %s·%s  当地时间 %s", cur.CountryZH, cur.NameZH, now.In(loadCityLocation(cur.Timezone)).Format("15:04"))
	cx, cy := proj(cur.Lat, cur.Lon)
	if inTransit {
		headerRight = fmt.Sprintf("移动中: %s → %s (%s)", cur.NameZH, nc.NameZH, transportModeZH(st.TransportMode))
		b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#F59E0B" stroke-width="2.2" stroke-dasharray="6,4" stroke-linecap="round"/>`, arcPath(cur.Lat, cur.Lon, nc.Lat, nc.Lon, proj)))
		prog := 0.5
		if dur := st.TransitETA.Sub(st.DepartAt).Seconds(); dur > 0 {
			prog = max(0.05, min(0.95, now.Sub(st.DepartAt).Seconds()/dur))
		}
		lx, ly := proj(slerpLatLon(cur.Lat, cur.Lon, nc.Lat, nc.Lon, prog))
		nx, ny := proj(nc.Lat, nc.Lon)
		b.Circle(nx, ny, 4.5, "#F59E0B", "#0F1A36", 1)
		tryLabel(nc.NameZH, nx+8, ny+4, "#FBBF24", "700")
		pulse(lx, ly, "#F59E0B", "#FEF3C7")
		b.Circle(cx, cy, 4, "#38BDF8", "", 0)
	} else {
		pulse(cx, cy, "#22C55E", "#FFFFFF")
		tryLabel(cur.NameZH, cx+10, cy+4, "#4ADE80", "700")
	}
	for i := len(visits) - 1; i >= 0; i-- {
		if v := visits[i]; v.CityID != cur.ID || inTransit {
			vx, vy := proj(v.Lat, v.Lon)
			b.Circle(vx, vy, 3.8, "#38BDF8", "#0F1A36", 1)
			b.Circle(vx, vy, 1.5, "#E0F2FE", "", 0)
			tryLabel(v.CityName, vx+7, vy+4, "#E2E8F0", "")
		}
	}

	b.Text(mapX, 37, 19, "#38BDF8", "", "700", "环球旅行足迹图 · WORLD JOURNEY")
	b.Text(mapX+mapW, 37, 13, "#E2E8F0", "end", "", headerRight)
	b.Text(mapX, 514, 13, "#E2E8F0", "", "", fmt.Sprintf("已旅行 %d 天  |  足迹 %d 城 / %d 国  |  累计里程 %.0f km",
		max(1, int(now.Sub(st.StartedAt).Hours()/24)+1), citiesCnt, countriesCnt, st.TotalDistanceKm))
	if st.WeatherSummary != "" && st.Status == "staying" {
		b.Text(mapX+mapW, 514, 13, "#94A3B8", "end", "", "当地天气: "+st.WeatherSummary)
	}
	return b.PNG(ctx, fontPath)
}

// RenderBoardingPassPNG renders a modern dark/amber boarding pass or travel postcard PNG for the current leg.
func (s *Service) RenderBoardingPassPNG(ctx context.Context) ([]byte, error) {
	now, st, cur, nc, inTransit, _, fontPath, err := s.renderView(ctx)
	if err != nil {
		return nil, err
	}
	visits, _ := s.store.ListTravelVisits(ctx, 2, false)
	journal, _ := s.store.ListTravelJournal(ctx, 1)

	from, to, mode := cur, cur, strings.ToUpper(emptyOr(st.TransportMode, "FLIGHT"))
	header, status, modeLbl, headerBg, accent, badge := "TRAVEL POSTCARD · 在途明信片", "STAYING", "EXPLORING", "#0E7490", "#38BDF8", "#22C55E"
	if inTransit {
		to, header, status, modeLbl, headerBg, accent, badge = nc, "BOARDING PASS · 环球登机牌", "IN TRANSIT", mode, "#B45309", "#F59E0B", "#F59E0B"
	} else if len(visits) >= 2 {
		if prev, ok := CityByID(visits[1].CityID); ok {
			from, header, accent, modeLbl = prev, "ARRIVAL PASS · 抵达纪念票", "#F59E0B", mode
		}
	}

	b := svgrender.New(900, 420, "#0B132B")
	b.Raw(fmt.Sprintf(boardingPassShell, headerBg, accent, badge))
	_, _, legDist := EstimateTransit(from, to)
	distStr, quote := "HOME BASE", "正在世界各地慢悠悠摸鱼打卡中。"
	if from.ID != to.ID {
		distStr = fmt.Sprintf("%.0f km", legDist)
	}
	if len(journal) > 0 && journal[0].Content != "" {
		quote = "“" + journal[0].Content + "”"
	}
	localNow := now.In(loadCityLocation(cur.Timezone))
	b.Text(48, 62, 18, "#F8FAFC", "", "700", header)
	b.Text(852, 61, 13, "#FEF3C7", "end", "600", fmt.Sprintf("LEG #%02d  ·  %s", st.LegCount, modeLbl))
	b.Text(48, 164, 44, "#F8FAFC", "", "700", from.AirportCode)
	b.Text(48, 192, 14, "#94A3B8", "", "", from.CountryZH+"·"+from.NameZH)
	b.Text(592, 164, 44, accent, "end", "700", to.AirportCode)
	b.Text(592, 192, 14, "#94A3B8", "end", "", to.CountryZH+"·"+to.NameZH)
	b.Text(320, 152, 11, accent, "middle", "700", modeLbl)
	b.Text(320, 182, 12, "#94A3B8", "middle", "", distStr)
	qLines, _ := svgrender.WrapText(quote, 528, 15, 4)
	b.TextLines(48, 274, 15, 26, "#F1F5F9", "", qLines)
	b.Text(709, 125, 12, "#0B132B", "middle", "700", status)
	b.Text(650, 196, 26, "#F8FAFC", "", "700", localNow.Format("15:04"))
	b.Text(650, 218, 12, "#94A3B8", "", "", localNow.Format("2006-01-02")+" "+periodZH(localNow.Hour()))
	wLines, _ := svgrender.WrapText(emptyOr(st.WeatherSummary, "未同步"), 200, 14, 2)
	b.TextLines(650, 274, 14, 22, "#F8FAFC", "", wLines)
	b.Text(650, 366, 18, accent, "", "700", fmt.Sprintf("%.0f km", st.TotalDistanceKm))
	return b.PNG(ctx, fontPath)
}

func appendPt(sb *strings.Builder, move bool, x, y float64) {
	c := 'L'
	if move {
		c = 'M'
	}
	fmt.Fprintf(sb, " %c%.1f,%.1f", c, x, y)
}

func arcPath(lat1, lon1, lat2, lon2 float64, proj func(float64, float64) (float64, float64)) string {
	var sb strings.Builder
	for i, prevLon := 0, lon1; i <= 40; i++ {
		la, lo := slerpLatLon(lat1, lon1, lat2, lon2, float64(i)/40)
		x, y := proj(la, lo)
		appendPt(&sb, i == 0 || math.Abs(lo-prevLon) >= 160, x, y)
		prevLon = lo
	}
	return strings.TrimLeft(sb.String(), " ")
}

func slerpLatLon(lat1, lon1, lat2, lon2, t float64) (float64, float64) {
	const d = math.Pi / 180
	r1, l1, r2, l2 := lat1*d, lon1*d, lat2*d, lon2*d
	x1, y1, z1 := math.Cos(r1)*math.Cos(l1), math.Cos(r1)*math.Sin(l1), math.Sin(r1)
	x2, y2, z2 := math.Cos(r2)*math.Cos(l2), math.Cos(r2)*math.Sin(l2), math.Sin(r2)
	omega := math.Acos(max(-1.0, min(1.0, x1*x2+y1*y2+z1*z2)))
	if sinO := math.Sin(omega); sinO >= 1e-6 {
		a, b := math.Sin((1-t)*omega)/sinO, math.Sin(t*omega)/sinO
		x, y, z := a*x1+b*x2, a*y1+b*y2, a*z1+b*z2
		return math.Atan2(z, math.Hypot(x, y)) / d, math.Atan2(y, x) / d
	}
	return lat1 + (lat2-lat1)*t, lon1 + (lon2-lon1)*t
}
