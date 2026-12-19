package travel

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"hash/fnv"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"math"
	"slices"
	"strings"
	"time"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/svgrender"
)

const (
	miniInsetX, miniInsetY, miniInsetW, miniInsetH = 36.0, 376.0, 196.0, 90.0 // mapX+12, mapY+mapH-102
)

var miniInsetLandPath string

func init() {
	gProj := func(lat, lon float64) (float64, float64) {
		return miniInsetX + (lon+180)/360*miniInsetW, miniInsetY + (82-max(-62.0, min(82.0, lat)))/144*miniInsetH
	}
	var mLand strings.Builder
	mLand.Grow(8192)
	for _, poly := range worldPolygons {
		for i, p := range poly {
			x, y := gProj(p[1], p[0])
			appendPt(&mLand, i == 0, x, y)
		}
		mLand.WriteByte('Z')
	}
	miniInsetLandPath = strings.TrimLeft(mLand.String(), " ")
}

func (s *Service) getRenderCache(key string) ([]byte, bool) {
	s.renderCacheMu.Lock()
	defer s.renderCacheMu.Unlock()
	if s.renderCache == nil {
		return nil, false
	}
	b, ok := s.renderCache[key]
	return b, ok
}

func (s *Service) putRenderCache(key string, png []byte) {
	if len(png) == 0 {
		return
	}
	s.renderCacheMu.Lock()
	defer s.renderCacheMu.Unlock()
	if s.renderCache == nil {
		s.renderCache = make(map[string][]byte, 8)
	} else if len(s.renderCache) >= 8 {
		clear(s.renderCache)
	}
	s.renderCache[key] = png
}

func downscalePostcardPhoto(raw []byte, mime string) ([]byte, string) {
	if len(raw) == 0 {
		return raw, mime
	}
	const maxW, maxH = 384, 280
	if cfg, _, err := image.DecodeConfig(bytes.NewReader(raw)); err == nil && cfg.Width > 0 && cfg.Height > 0 {
		if cfg.Width <= maxW && cfg.Height <= maxH && len(raw) <= 64<<10 {
			return raw, mime
		}
		if int64(cfg.Width)*int64(cfg.Height) > 36_000_000 {
			return nil, ""
		}
	}
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return raw, mime
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= 0 || h <= 0 {
		return raw, mime
	}
	scale := min(float64(maxW)/float64(w), float64(maxH)/float64(h))
	nw, nh := w, h
	if scale < 1.0 {
		nw, nh = max(1, int(math.Round(float64(w)*scale))), max(1, int(math.Round(float64(h)*scale)))
	}
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, b, draw.Src, nil)
	var out bytes.Buffer
	out.Grow(32 << 10)
	if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: 85}); err != nil {
		return raw, mime
	}
	return out.Bytes(), "image/jpeg"
}

// OverviewData bundles current travel state, Stay Arc, city, visits, journal, and suggestions for Console & rendering.
type OverviewData struct {
	Enabled                                      bool
	State                                        *model.TravelState
	StayProfile                                  *TravelStayProfile
	CurrentCity                                  model.TravelCity
	NextCity                                     *model.TravelCity
	PlannedNextCity                              *model.TravelCity
	LayoverCity                                  *model.TravelCity
	Luggage                                      []string
	HasCachedPhoto                               bool
	CachedPhotoCaption                           string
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
		Enabled:         s.Enabled(),
		State:           st,
		StayProfile:     parseStayProfile(st.StayJSON),
		CurrentCity:     cur,
		Luggage:         parseLuggage(st.LuggageJSON),
		LocalTimeStr:    localNow.Format("2006-01-02 15:04") + " " + weekdayZH(localNow.Weekday()) + " " + periodZH(localNow.Hour()),
		TimezoneDelta:   formatTimezoneDelta(now, groupLoc, curLoc),
		DaysOnRoad:      max(1, int(now.Sub(st.StartedAt).Hours()/24)+1),
		SnapshotPreview: s.SnapshotForChannel(ctx, "", now, groupLoc),
	}
	if nc.ID != "" {
		d.NextCity = &nc
	}
	if st.PlannedNextCityID != "" {
		if pc, ok := CityByID(st.PlannedNextCityID); ok {
			d.PlannedNextCity = &pc
		}
	}
	if st.TransitLayoverCityID != "" {
		if lc, ok := CityByID(st.TransitLayoverCityID); ok {
			d.LayoverCity = &lc
		}
	}
	if ph := s.CachedStayPhotoMeta(ctx, st); ph != nil {
		d.HasCachedPhoto = true
		d.CachedPhotoCaption = ph.Caption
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

// RenderMapPNG renders a dark-theme world/regional footprint map PNG with live solar day/night terminator,
// mode-differentiated routes (flight/train/ferry), smart regional auto-focus + global mini-inset, and journey stats.
func (s *Service) RenderMapPNG(ctx context.Context) ([]byte, error) {
	now, st, cur, nc, inTransit, _, fontPath, err := s.renderView(ctx)
	if err != nil {
		return nil, err
	}
	visits, _ := s.store.ListTravelVisits(ctx, 200, true)
	citiesCnt, countriesCnt, _ := s.store.CountTravelStats(ctx)
	cacheKey := fmt.Sprintf("map|%s|%s|%s|%d|%.0f|%d|%d|%s|%d",
		st.Status, st.CurrentCityID, st.NextCityID, st.LegCount, st.TotalDistanceKm,
		len(visits), citiesCnt, st.WeatherSummary, now.Unix()/300)
	if cached, ok := s.getRenderCache(cacheKey); ok {
		return cached, nil
	}

	const mapX, mapY, mapW, mapH = 24.0, 58.0, 912.0, 420.0
	minLon, maxLon, minLat, maxLat, zoomed := computeMapViewport(visits, cur, nc, inTransit, mapW/mapH)
	proj := func(lat, lon float64) (float64, float64) {
		return mapX + (lon-minLon)/(maxLon-minLon)*mapW, mapY + (maxLat-max(minLat-5, min(maxLat+5, lat)))/(maxLat-minLat)*mapH
	}

	b := svgrender.New(960, 548, "#0B132B")
	b.Raw(fmt.Sprintf(`<defs><clipPath id="mapclip"><rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="8"/></clipPath></defs>`, mapX, mapY, mapW, mapH))
	b.Rect(mapX, mapY, mapW, mapH, "#0F1A36", "#26385E", 1.2, 8)
	b.Raw(`<g clip-path="url(#mapclip)">`)

	// Graticule grid
	var grid, land strings.Builder
	lonStep := 30.0
	if zoomed {
		lonStep = 15.0
	}
	for lon := math.Ceil(minLon/lonStep) * lonStep; lon <= maxLon; lon += lonStep {
		x, _ := proj(0, lon)
		fmt.Fprintf(&grid, "M%.1f,%.1fV%.1f ", x, mapY, mapY+mapH)
	}
	latStep := 25.0
	if zoomed {
		latStep = 15.0
	}
	for lat := math.Ceil(minLat/latStep) * latStep; lat <= maxLat; lat += latStep {
		_, y := proj(lat, 0)
		fmt.Fprintf(&grid, "M%.1f,%.1fH%.1f ", mapX, y, mapX+mapW)
	}
	b.Path(grid.String(), "", "#1B2A4A", 0.8)
	if minLat < 0 && maxLat > 0 {
		_, eqY := proj(0, 0)
		b.Line(mapX, eqY, mapX+mapW, eqY, "#2A406E", 1.0, "4,4")
	}

	// Coastline polygons
	for _, poly := range worldPolygons {
		for i, p := range poly {
			x, y := proj(p[1], p[0])
			appendPt(&land, i == 0, x, y)
		}
		land.WriteByte('Z')
	}
	b.Path(strings.TrimLeft(land.String(), " "), "#1D2D4C", "#3B527A", 0.9)

	// Live real-time solar day/night shadow and twilight terminator
	nightPoly, twilightCurve := solarDayNightPaths(now, minLon, maxLon, minLat, maxLat, proj)
	b.Raw(fmt.Sprintf(`<path d="%s" fill="#020617" fill-opacity="0.42"/>`, nightPoly))
	b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#F59E0B" stroke-opacity="0.34" stroke-width="1.4"/>`, twilightCurve))

	// Completed journey legs differentiated by transport mode
	for i := 1; i < len(visits); i++ {
		d := arcPath(visits[i-1].Lat, visits[i-1].Lon, visits[i].Lat, visits[i].Lon, proj)
		switch visits[i].TransportMode {
		case "train":
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#34D399" stroke-width="2.1" stroke-dasharray="5,3" stroke-linecap="round"/>`, d))
		case "ferry":
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#A78BFA" stroke-width="2.0" stroke-dasharray="2,4" stroke-linecap="round"/>`, d))
		default:
			b.Path(d, "", "#38BDF8", 1.9)
		}
	}

	var placed [][4]float64
	if zoomed {
		// Reserve bottom-left global inset box so city labels never overlap it.
		placed = append(placed, [4]float64{mapX + 6, mapY + mapH - 110, mapX + 216, mapY + mapH - 4})
	}
	tryLabel := func(text string, x, y float64, col, weight string) {
		tw := svgrender.TextWidth(text, 11)
		if x+tw+6 > mapX+mapW-4 {
			x -= tw + 16
		}
		lx := max(mapX+4, x)
		ly := max(mapY+14, min(mapY+mapH-8, y))
		bx := [4]float64{lx, ly - 12, lx + tw + 4, ly + 3}
		if !slices.ContainsFunc(placed, func(p [4]float64) bool { return bx[0] < p[2] && bx[2] > p[0] && bx[1] < p[3] && bx[3] > p[1] }) {
			placed = append(placed, bx)
			b.Text(lx, ly, 11, col, "", weight, text)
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
		prog := 0.5
		if dur := st.TransitETA.Sub(st.DepartAt).Seconds(); dur > 0 {
			prog = max(0.05, min(0.95, now.Sub(st.DepartAt).Seconds()/dur))
		}
		var lx, ly float64
		if layover, ok := CityByID(st.TransitLayoverCityID); ok && st.TransitLayoverCityID != "" {
			headerRight = fmt.Sprintf("转机中: %s → %s → %s", cur.NameZH, layover.NameZH, nc.NameZH)
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#F59E0B" stroke-width="2.3" stroke-dasharray="6,4" stroke-linecap="round"/>`, arcPath(cur.Lat, cur.Lon, layover.Lat, layover.Lon, proj)))
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#F59E0B" stroke-width="2.3" stroke-dasharray="6,4" stroke-linecap="round"/>`, arcPath(layover.Lat, layover.Lon, nc.Lat, nc.Lon, proj)))
			hx, hy := proj(layover.Lat, layover.Lon)
			b.Circle(hx, hy, 4.0, "#FBBF24", "#0F1A36", 1.2)
			tryLabel("经"+layover.NameZH, hx+8, hy+4, "#FDE68A", "600")
			if prog < 0.45 {
				lx, ly = proj(slerpLatLon(cur.Lat, cur.Lon, layover.Lat, layover.Lon, prog/0.45))
			} else if prog > 0.55 {
				lx, ly = proj(slerpLatLon(layover.Lat, layover.Lon, nc.Lat, nc.Lon, (prog-0.55)/0.45))
			} else {
				lx, ly = hx, hy
			}
		} else {
			b.Raw(fmt.Sprintf(`<path d="%s" fill="none" stroke="#F59E0B" stroke-width="2.3" stroke-dasharray="6,4" stroke-linecap="round"/>`, arcPath(cur.Lat, cur.Lon, nc.Lat, nc.Lon, proj)))
			lx, ly = proj(slerpLatLon(cur.Lat, cur.Lon, nc.Lat, nc.Lon, prog))
		}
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

	// Render mini global locator inset when main map is regionally focused.
	if zoomed {
		ix, iy, iw, ih := miniInsetX, miniInsetY, miniInsetW, miniInsetH
		gProj := func(lat, lon float64) (float64, float64) {
			return ix + (lon+180)/360*iw, iy + (82-max(-62.0, min(82.0, lat)))/144*ih
		}
		b.Rect(ix, iy, iw, ih, "#0B132B", "#334155", 1.0, 6)
		b.Path(miniInsetLandPath, "#1E3256", "", 0)
		bx1, by1 := gProj(maxLat, minLon)
		bx2, by2 := gProj(minLat, maxLon)
		b.Rect(bx1, by1, max(4, bx2-bx1), max(4, by2-by1), "", "#F59E0B", 1.1, 2)
		gx, gy := gProj(cur.Lat, cur.Lon)
		b.Circle(gx, gy, 2.5, "#4ADE80", "", 0)
	}
	b.Raw(`</g>`)

	title := "环球旅行足迹图 · WORLD JOURNEY"
	if zoomed {
		title = "旅行足迹聚焦图 · REGIONAL VIEW"
	}
	b.Text(mapX, 37, 19, "#38BDF8", "", "700", title)
	b.Text(mapX+mapW, 37, 13, "#E2E8F0", "end", "", headerRight)

	// Footer stats & transport/day-night legend
	b.Text(mapX, 504, 13, "#E2E8F0", "", "", fmt.Sprintf("已旅行 %d 天  |  足迹 %d 城 / %d 国  |  累计里程 %.0f km",
		max(1, int(now.Sub(st.StartedAt).Hours()/24)+1), citiesCnt, countriesCnt, st.TotalDistanceKm))
	if st.WeatherSummary != "" && st.Status == "staying" {
		b.Text(mapX+mapW, 504, 13, "#94A3B8", "end", "", "当地天气: "+st.WeatherSummary)
	}
	// Legend strip
	b.Line(mapX, 528, mapX+22, 528, "#38BDF8", 2.0, "")
	b.Text(mapX+28, 532, 11, "#94A3B8", "", "", "航班")
	b.Line(mapX+68, 528, mapX+90, 528, "#34D399", 2.0, "5,3")
	b.Text(mapX+96, 532, 11, "#94A3B8", "", "", "铁路")
	b.Line(mapX+136, 528, mapX+158, 528, "#A78BFA", 2.0, "2,4")
	b.Text(mapX+164, 532, 11, "#94A3B8", "", "", "渡轮")
	b.Line(mapX+204, 528, mapX+226, 528, "#F59E0B", 1.6, "")
	b.Text(mapX+232, 532, 11, "#94A3B8", "", "", "实时太阳晨昏线（暗部为黑夜）")
	pngBytes, rerr := b.PNG(ctx, fontPath)
	if rerr == nil {
		s.putRenderCache(cacheKey, pngBytes)
	}
	return pngBytes, rerr
}

func computeMapViewport(visits []model.TravelVisit, cur, nc model.TravelCity, inTransit bool, aspect float64) (minLon, maxLon, minLat, maxLat float64, zoomed bool) {
	pts := make([][2]float64, 0, len(visits)+2)
	for _, v := range visits {
		pts = append(pts, [2]float64{v.Lat, v.Lon})
	}
	if cur.ID != "" {
		pts = append(pts, [2]float64{cur.Lat, cur.Lon})
	}
	if inTransit && nc.ID != "" {
		pts = append(pts, [2]float64{nc.Lat, nc.Lon})
	}
	if len(pts) == 0 {
		return -180, 180, -62, 82, false
	}
	minLat, maxLat, minLon, maxLon = pts[0][0], pts[0][0], pts[0][1], pts[0][1]
	for _, p := range pts[1:] {
		minLat, maxLat = min(minLat, p[0]), max(maxLat, p[0])
		minLon, maxLon = min(minLon, p[1]), max(maxLon, p[1])
	}
	lonSpan, latSpan := maxLon-minLon, maxLat-minLat
	if lonSpan >= 115 || latSpan >= 56 {
		return -180, 180, -62, 82, false
	}
	padLon := max(22.0, lonSpan*0.35)
	padLat := max(13.0, latSpan*0.38)
	minLon, maxLon = minLon-padLon, maxLon+padLon
	minLat, maxLat = minLat-padLat, maxLat+padLat
	// Enforce map container aspect ratio so continents look natural.
	curLonSpan, curLatSpan := maxLon-minLon, maxLat-minLat
	if curLonSpan/curLatSpan < aspect {
		need := curLatSpan*aspect - curLonSpan
		minLon -= need / 2
		maxLon += need / 2
	} else {
		need := curLonSpan/aspect - curLatSpan
		minLat -= need / 2
		maxLat += need / 2
	}
	if minLon < -180 {
		maxLon += -180 - minLon
		minLon = -180
	}
	if maxLon > 180 {
		minLon -= maxLon - 180
		maxLon = 180
	}
	minLon, maxLon = max(-180.0, minLon), min(180.0, maxLon)
	minLat, maxLat = max(-62.0, minLat), min(82.0, maxLat)
	if maxLon-minLon >= 220 {
		return -180, 180, -62, 82, false
	}
	return minLon, maxLon, minLat, maxLat, true
}

// RenderBoardingPassPNG renders a mode-appropriate artifact:
//   - in_transit flight -> authentic airline boarding pass with flight no, seat, gate & barcode
//   - in_transit train/ferry -> rail/ferry ticket using real station/port names (no airport codes)
//   - staying -> warm paper vintage travel postcard with postage stamp, postmark & micro-diary
func (s *Service) RenderBoardingPassPNG(ctx context.Context) ([]byte, error) {
	now, st, cur, nc, inTransit, _, fontPath, err := s.renderView(ctx)
	if err != nil {
		return nil, err
	}
	journal, _ := s.store.ListTravelJournal(ctx, 1)
	note := "正在世界各地慢悠悠摸鱼中。"
	var journalID int64
	if len(journal) > 0 && journal[0].Content != "" {
		note, journalID = journal[0].Content, journal[0].ID
	}
	photoSHA := ""
	if !inTransit {
		if ph := s.CachedStayPhotoMeta(ctx, st); ph != nil {
			photoSHA = ph.SHA256
		}
	}
	cacheKey := fmt.Sprintf("bp|%s|%s|%s|%s|%d|%.0f|%d|%s|%s|%d",
		st.Status, st.CurrentCityID, st.NextCityID, st.TransportMode, st.LegCount, st.TotalDistanceKm,
		journalID, st.WeatherSummary, photoSHA, now.Unix()/60)
	if cached, ok := s.getRenderCache(cacheKey); ok {
		return cached, nil
	}
	var pngBytes []byte
	if !inTransit {
		pngBytes, err = s.renderPostcardPNG(ctx, now, st, cur, note, fontPath)
	} else {
		pngBytes, err = s.renderTransitTicketPNG(ctx, now, st, cur, nc, note, fontPath)
	}
	if err == nil {
		s.putRenderCache(cacheKey, pngBytes)
	}
	return pngBytes, err
}

func (s *Service) renderTransitTicketPNG(ctx context.Context, now time.Time, st *model.TravelState, from, to model.TravelCity, note, fontPath string) ([]byte, error) {
	mode := emptyOr(st.TransportMode, "flight")
	code, seat, gate := TransitCode(from, to, mode, st.LegCount+1)
	_, _, legDist := EstimateTransit(from, to)
	fromLoc, toLoc := loadCityLocation(from.Timezone), loadCityLocation(to.Timezone)
	depLocal, arrLocal := st.DepartAt.In(fromLoc), st.TransitETA.In(toLoc)
	arrDayTag := formatArrivalDayTag(depLocal, arrLocal)

	headerBg, accent, title, modeBadge := "#B45309", "#F59E0B", "BOARDING PASS · 环球登机牌", "FLIGHT"
	fromBig, toBig := from.AirportCode, to.AirportCode
	fromSub, toSub := from.CountryZH+"·"+from.NameZH, to.CountryZH+"·"+to.NameZH
	if mode == "train" {
		headerBg, accent, title, modeBadge = "#065F46", "#34D399", "RAIL TICKET · 铁路车票", "RAIL"
		fromBig, toBig = RailStationLabel(from), RailStationLabel(to)
		fromSub, toSub = from.CountryZH+"·"+from.NameZH, to.CountryZH+"·"+to.NameZH
	} else if mode == "ferry" {
		headerBg, accent, title, modeBadge = "#0E7490", "#38BDF8", "FERRY PASS · 跨海船票", "FERRY"
		fromBig, toBig = from.NameZH+"港", to.NameZH+"港"
	}

	b := svgrender.New(900, 420, "#0B132B")
	b.Rect(24, 24, 852, 372, "#142038", "#334155", 1.2, 16)
	b.Raw(fmt.Sprintf(`<path d="M24,40A16,16 0 0 1 40,24H860A16,16 0 0 1 876,40V86H24Z" fill="%s"/>`, headerBg))
	b.Line(24, 86, 876, 86, accent, 2.0, "")
	// Perforated stub divider & notches
	b.Line(630, 98, 630, 384, "#334155", 1.5, "6,5")
	b.Raw(`<circle cx="630" cy="24" r="11" fill="#0B132B" stroke="#334155" stroke-width="1.2"/><rect x="618" y="12" width="24" height="12" fill="#0B132B"/>`)
	b.Raw(`<circle cx="630" cy="396" r="11" fill="#0B132B" stroke="#334155" stroke-width="1.2"/><rect x="618" y="397" width="24" height="12" fill="#0B132B"/>`)

	b.Text(48, 62, 18, "#F8FAFC", "", "700", title)
	b.Text(852, 61, 13, "#FEF3C7", "end", "700", fmt.Sprintf("%s  ·  LEG #%02d", code, st.LegCount+1))

	// Origin -> Destination hero block
	heroSize := 42
	if mode != "flight" {
		heroSize = 26
	}
	b.Text(48, 152, heroSize, "#F8FAFC", "", "700", svgrender.FirstLine(fromBig, 210, heroSize))
	b.Text(48, 180, 13, "#94A3B8", "", "", fromSub)
	b.Text(48, 200, 12, "#CBD5E1", "", "600", "出发 "+depLocal.Format("01-02 15:04"))

	b.Text(604, 152, heroSize, accent, "end", "700", svgrender.FirstLine(toBig, 210, heroSize))
	b.Text(604, 180, 13, "#94A3B8", "end", "", toSub)
	b.Text(604, 200, 12, "#CBD5E1", "end", "600", "预计 "+arrLocal.Format("01-02 15:04")+arrDayTag)

	// Center route line + badge
	b.Line(238, 142, 414, 142, accent, 2.2, "5,4")
	b.Circle(238, 142, 4, "#F8FAFC", "", 0)
	b.Circle(414, 142, 4.5, accent, "", 0)
	centerBadge := modeBadge
	if layover, ok := CityByID(st.TransitLayoverCityID); ok && st.TransitLayoverCityID != "" {
		centerBadge = "VIA " + cmp.Or(layover.AirportCode, layover.NameZH)
	}
	b.Rect(278, 129, 96, 26, "#1E293B", accent, 1.2, 13)
	b.Text(326, 146, 11, accent, "middle", "700", centerBadge)
	distLabel := fmt.Sprintf("%.0f km", legDist)
	if st.TransitDelayMin > 0 {
		distLabel += fmt.Sprintf(" · 晚点+%dm", st.TransitDelayMin)
	}
	b.Text(326, 174, 12, "#94A3B8", "middle", "", distLabel)

	// Metadata row
	b.Line(48, 224, 604, 224, "#293A59", 1.0, "")
	b.Text(48, 246, 10, "#94A3B8", "", "600", "CARRIER / NO.")
	b.Text(48, 268, 15, "#F8FAFC", "", "700", code)
	b.Text(210, 246, 10, "#94A3B8", "", "600", "SEAT / COACH")
	b.Text(210, 268, 15, "#F8FAFC", "", "700", seat)
	b.Text(390, 246, 10, "#94A3B8", "", "600", "GATE / PLATFORM")
	b.Text(390, 268, 15, accent, "", "700", gate)

	// In-transit micro note
	b.Line(48, 286, 604, 286, "#293A59", 1.0, "")
	b.Text(48, 306, 10, "#94A3B8", "", "600", "IN-TRANSIT NOTE · 在途随手记")
	qLines, _ := svgrender.WrapText("“"+note+"”", 550, 14, 3)
	b.TextLines(48, 330, 14, 22, "#E2E8F0", "", qLines)

	// Right stub: status, ETA, barcode
	b.Rect(654, 108, 120, 26, accent, "", 0, 13)
	b.Text(714, 125, 11, "#0B132B", "middle", "700", "IN TRANSIT")
	b.Text(654, 162, 10, "#94A3B8", "", "600", "REMAINING")
	b.Text(654, 190, 22, "#F8FAFC", "", "700", formatShortDuration(max(st.TransitETA.Sub(now), 0)))
	b.Text(654, 224, 10, "#94A3B8", "", "600", "TOTAL DISTANCE")
	b.Text(654, 248, 16, accent, "", "700", fmt.Sprintf("%.0f km", st.TotalDistanceKm))
	drawBarcode(b, 654, 278, 194, 84, code+from.ID+to.ID)
	b.Text(751, 378, 10, "#94A3B8", "middle", "", fmt.Sprintf("%s-%s-%02d", from.AirportCode, to.AirportCode, st.LegCount+1))
	return b.PNG(ctx, fontPath)
}

func (s *Service) renderPostcardPNG(ctx context.Context, now time.Time, st *model.TravelState, cur model.TravelCity, note, fontPath string) ([]byte, error) {
	curLoc := loadCityLocation(cur.Timezone)
	localNow := now.In(curLoc)
	stay := parseStayProfile(st.StayJSON)
	stayDay := max(int(now.Sub(st.ArrivedAt).Hours()/24)+1, 1)
	citiesCnt, countriesCnt, _ := s.store.CountTravelStats(ctx)

	// Warm vintage paper postcard (900x440)
	b := svgrender.New(900, 440, "#EAE2D3")
	b.Rect(20, 20, 860, 400, "#FAF6EE", "#C9BFA9", 1.5, 12)
	// Subtle airmail red/blue top & bottom edge ticks
	for x := 36.0; x < 850; x += 36 {
		col := "#C2410C"
		if int(x/36)%2 == 0 {
			col = "#1D4ED8"
		}
		b.Raw(fmt.Sprintf(`<polygon points="%.0f,20 %.0f,20 %.0f,27 %.0f,27" fill="%s" fill-opacity="0.72"/>`, x, x+18, x+12, x-6, col))
		b.Raw(fmt.Sprintf(`<polygon points="%.0f,413 %.0f,413 %.0f,420 %.0f,420" fill="%s" fill-opacity="0.72"/>`, x, x+18, x+12, x-6, col))
	}
	// Center postcard divider
	b.Line(556, 56, 556, 384, "#D6CBB8", 1.3, "")

	// Left side: editorial travel note (with optional cached candid snapshot thumbnail)
	b.Text(52, 66, 11, "#9A3412", "", "700", fmt.Sprintf("POSTCARD  ·  在途明信片  ·  DAY %d", stayDay))
	b.Text(52, 112, 34, "#1C1917", "", "700", cur.CountryZH+" · "+cur.NameZH)
	sub := cur.Name + " (" + cur.AirportCode + ") · " + LocalSeasonZH(cur.Lat, localNow.Month())
	b.Text(52, 138, 12, "#78716C", "", "", svgrender.FirstLine(sub, 480, 12))
	if stay != nil && stay.BaseArea != "" {
		b.Rect(52, 152, min(470, svgrender.TextWidth("落脚: "+stay.BaseArea, 12)+24), 24, "#F0E9DC", "#D6CBB8", 1.0, 12)
		b.Text(64, 168, 12, "#44403C", "", "600", svgrender.FirstLine("落脚: "+stay.BaseArea, 446, 12))
	}

	b.Line(52, 194, 524, 194, "#E7DFD1", 1.0, "")
	var thumbRaw []byte
	var thumbMime string
	if photoRaw, photoMime, _ := s.CachedStayPhotoBytesForState(ctx, st); len(photoRaw) > 0 {
		thumbRaw, thumbMime = downscalePostcardPhoto(photoRaw, photoMime)
	}
	if len(thumbRaw) > 0 {
		// Scenic Polaroid-style photo inset + compact editorial note alongside it.
		b.Rect(52, 206, 204, 152, "#FFFFFF", "#D6CBB8", 1.2, 6)
		b.Image(58, 212, 192, 140, thumbMime, thumbRaw, 4)
		qLines, _ := svgrender.WrapText("“"+note+"”", 256, 15, 5)
		b.TextLines(272, 226, 15, 25, "#1E293B", "", qLines)
	} else {
		qLines, _ := svgrender.WrapText("“"+note+"”", 472, 17, 5)
		b.TextLines(52, 232, 17, 29, "#1E293B", "", qLines)
	}
	if stay != nil && stay.CarryStatus != "" {
		b.Text(52, 384, 12, "#78716C", "", "", svgrender.FirstLine("随身记事: "+stay.CarryStatus, 476, 12))
	}

	// Right side: postage stamp + circular postmark + real local conditions
	stampCol := stampColorFor(cur.Region)
	b.Rect(746, 48, 102, 118, "#FFFDF9", stampCol, 1.8, 4)
	b.Rect(753, 55, 88, 104, stampCol, "", 0, 2)
	b.Text(797, 80, 10, "#FEF3C7", "middle", "700", "AIR MAIL")
	b.Text(797, 116, 26, "#FFFFFF", "middle", "700", cur.AirportCode)
	b.Text(797, 144, 11, "#E2E8F0", "middle", "", cur.Currency)

	// Circular postmark & wavy cancellation lines overlapping left edge of stamp
	b.Raw(`<g opacity="0.65">`)
	b.Circle(700, 108, 36, "", "#57534E", 1.4)
	b.Circle(700, 108, 30, "", "#57534E", 0.9)
	b.Text(700, 102, 9, "#44403C", "middle", "700", strings.ToUpper(svgrender.FirstLine(cur.Name, 54, 9)))
	b.Text(700, 116, 9, "#44403C", "middle", "700", localNow.Format("06.01.02"))
	for i := range 3 {
		y := 96.0 + float64(i*10)
		b.Raw(fmt.Sprintf(`<path d="M736,%.1f Q744,%.1f 752,%.1f T768,%.1f" fill="none" stroke="#57534E" stroke-width="1.2"/>`, y, y-4, y, y))
	}
	b.Raw(`</g>`)

	// Address-style ruled metadata lines
	b.Text(584, 200, 10, "#78716C", "", "700", "LOCAL TIME · 当地时间")
	b.Text(584, 228, 22, "#1C1917", "", "700", localNow.Format("15:04")+"  "+weekdayZH(localNow.Weekday())+" "+periodZH(localNow.Hour()))
	b.Line(584, 240, 848, 240, "#D6CBB8", 1.0, "")

	b.Text(584, 264, 10, "#78716C", "", "700", "WEATHER & DAYLIGHT")
	wText := emptyOr(st.WeatherSummary, "暂未同步")
	if st.SunriseLocal != "" && st.SunsetLocal != "" {
		wText += fmt.Sprintf("  日落 %s", st.SunsetLocal)
	}
	wLines, _ := svgrender.WrapText(wText, 264, 13, 2)
	b.TextLines(584, 286, 13, 20, "#292524", "600", wLines)
	b.Line(584, 316, 848, 316, "#D6CBB8", 1.0, "")

	if stay != nil && stay.LocalFX != "" {
		b.Text(584, 338, 12, "#57534E", "", "", "汇率参考: "+stay.LocalFX)
	}
	b.Text(584, 378, 12, "#78716C", "", "600", fmt.Sprintf("足迹 %d 城 / %d 国 · 累计 %.0f km", citiesCnt, countriesCnt, st.TotalDistanceKm))
	return b.PNG(ctx, fontPath)
}

// RenderPassportPNG renders an authentic cream passport spread filled with rotated, styled city entry ink stamps.
func (s *Service) RenderPassportPNG(ctx context.Context) ([]byte, error) {
	_, st, _, _, _, _, fontPath, err := s.renderView(ctx)
	if err != nil {
		return nil, err
	}
	visits, _ := s.store.ListTravelVisits(ctx, 100, false)
	citiesCnt, countriesCnt, _ := s.store.CountTravelStats(ctx)
	var topVisitID int64
	if len(visits) > 0 {
		topVisitID = visits[0].ID
	}
	cacheKey := fmt.Sprintf("passport|%d|%d|%d|%.0f|%d", len(visits), topVisitID, citiesCnt, st.TotalDistanceKm, countriesCnt)
	if cached, ok := s.getRenderCache(cacheKey); ok {
		return cached, nil
	}

	// Deduplicate keeping the most recent visit per city (up to 12 stamps on the spread).
	seen := make(map[string]bool, 12)
	stamps := make([]model.TravelVisit, 0, 12)
	var latestHighlight string
	for _, v := range visits {
		if latestHighlight == "" && strings.TrimSpace(v.Highlight) != "" {
			latestHighlight = v.CityName + "：" + v.Highlight
		}
		if !seen[v.CityID] {
			seen[v.CityID] = true
			stamps = append(stamps, v)
			if len(stamps) >= 12 {
				break
			}
		}
	}

	b := svgrender.New(920, 560, "#262322")
	// Passport open double-page paper background
	b.Rect(20, 20, 880, 520, "#F6EFE1", "#B8A98E", 1.5, 10)
	// Subtle watermark grid & center binding fold
	var wm strings.Builder
	for x := 40.0; x < 880; x += 28 {
		fmt.Fprintf(&wm, "M%.0f,24V536 ", x)
	}
	for y := 40.0; y < 536; y += 28 {
		fmt.Fprintf(&wm, "M24,%.0fH896 ", y)
	}
	b.Path(wm.String(), "", "#ECE2CE", 0.7)
	b.Raw(`<rect x="452" y="20" width="16" height="520" fill="#000000" fill-opacity="0.06"/>`)
	b.Line(460, 20, 460, 540, "#C4B49A", 1.2, "4,4")

	// Header
	b.Text(44, 56, 15, "#5C4B37", "", "700", "PASSPORT  ·  环球旅行签证与入境章")
	b.Text(876, 56, 12, "#786852", "end", "600", fmt.Sprintf("已盖 %d 城 / %d 国  ·  %.0f km", citiesCnt, countriesCnt, st.TotalDistanceKm))
	b.Line(44, 68, 440, 68, "#D4C6AE", 1.0, "")
	b.Line(480, 68, 876, 68, "#D4C6AE", 1.0, "")

	// 4 columns (2 on left page, 2 on right page) x 3 rows
	colX := [4]float64{142, 344, 576, 778}
	rowY := [3]float64{148, 282, 416}
	colors := [4]string{"#B91C1C", "#1D4ED8", "#15803D", "#6D28D9"}
	for idx, v := range stamps {
		cx, cy := colX[idx%4], rowY[idx/4]
		h := fnv.New32a()
		_, _ = fmt.Fprintf(h, "%s|%d", v.CityID, v.ArrivedAt.Unix())
		sum := h.Sum32()
		angle := float64(int(sum%19) - 9) // -9..+9 degrees
		col := colors[int(sum>>4)%len(colors)]
		shape := int(sum>>8) % 4
		code := strings.ToUpper(v.CityID)
		if c, ok := CityByID(v.CityID); ok && c.AirportCode != "" {
			code = c.AirportCode
		}
		modeTag := "AIR"
		switch v.TransportMode {
		case "train":
			modeTag = "RAIL"
		case "ferry":
			modeTag = "SEA"
		case "":
			modeTag = "HOME"
		}
		b.Raw(fmt.Sprintf(`<g transform="translate(%.1f,%.1f) rotate(%.1f)" opacity="0.86">`, cx, cy, angle))
		switch shape {
		case 0: // Schengen rounded rectangle
			b.Rect(-78, -46, 156, 92, "", col, 2.4, 10)
			b.Rect(-73, -41, 146, 82, "", col, 1.0, 7)
		case 1: // Oval port stamp
			b.Raw(fmt.Sprintf(`<ellipse cx="0" cy="0" rx="80" ry="48" fill="none" stroke="%s" stroke-width="2.4"/><ellipse cx="0" cy="0" rx="74" ry="42" fill="none" stroke="%s" stroke-width="1.0"/>`, col, col))
		case 2: // Octagon customs stamp
			b.Raw(fmt.Sprintf(`<polygon points="-60,-46 60,-46 80,-26 80,26 60,46 -60,46 -80,26 -80,-26" fill="none" stroke="%s" stroke-width="2.4"/><polygon points="-56,-41 56,-41 74,-23 74,23 56,41 -56,41 -74,23 -74,-23" fill="none" stroke="%s" stroke-width="1.0"/>`, col, col))
		default: // Double circle classic stamp
			b.Circle(0, 0, 52, "", col, 2.4)
			b.Circle(0, 0, 46, "", col, 1.0)
		}
		b.Text(0, -21, 10, col, "middle", "700", fmt.Sprintf("%s · %s", code, modeTag))
		b.Text(0, 6, 17, col, "middle", "700", svgrender.FirstLine(v.CityName, 116, 17))
		b.Text(0, 24, 10, col, "middle", "600", v.ArrivedAt.Format("2006.01.02"))
		b.Text(0, 36, 8, col, "middle", "700", "ENTRY · "+svgrender.FirstLine(v.Country, 66, 8))
		b.Raw(`</g>`)
	}
	if len(stamps) == 0 {
		b.Text(460, 280, 16, "#8C7B65", "middle", "", "护照页还是空的，准备盖下第一枚入境章。")
	}

	// Footer memory line
	b.Line(44, 496, 876, 496, "#D4C6AE", 1.0, "")
	if latestHighlight != "" {
		b.Text(44, 520, 12, "#5C4B37", "", "", svgrender.FirstLine("旅途印象 · "+latestHighlight, 820, 12))
	} else {
		b.Text(44, 520, 12, "#786852", "", "", "WORLD TRAVEL PASSPORT  ·  每一次落地都会留下一枚真实印记")
	}
	pngBytes, rerr := b.PNG(ctx, fontPath)
	if rerr == nil {
		s.putRenderCache(cacheKey, pngBytes)
	}
	return pngBytes, rerr
}

func drawBarcode(b *svgrender.Builder, x, y, w, h float64, seed string) {
	h32 := fnv.New32a()
	_, _ = h32.Write([]byte(seed))
	v := h32.Sum32()
	curX := x
	for curX < x+w-2 {
		v = v*1664525 + 1013904223
		bw := 1.5 + float64((v>>24)%3)*1.2
		gap := 1.5 + float64((v>>16)%3)*1.0
		if curX+bw > x+w {
			break
		}
		b.Rect(curX, y, bw, h, "#CBD5E1", "", 0, 0)
		curX += bw + gap
	}
}

func formatArrivalDayTag(depLocal, arrLocal time.Time) string {
	depDate := time.Date(depLocal.Year(), depLocal.Month(), depLocal.Day(), 0, 0, 0, 0, time.UTC)
	arrDate := time.Date(arrLocal.Year(), arrLocal.Month(), arrLocal.Day(), 0, 0, 0, 0, time.UTC)
	dayDiff := int(arrDate.Sub(depDate) / (24 * time.Hour))
	if dayDiff == 0 {
		return ""
	}
	return fmt.Sprintf(" %+dd", dayDiff)
}

func stampColorFor(region string) string {
	switch region {
	case "europe":
		return "#1D4ED8"
	case "east_asia", "se_asia":
		return "#B91C1C"
	case "north_america", "south_america":
		return "#0F766E"
	case "polar":
		return "#0369A1"
	default:
		return "#9A3412"
	}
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
