package travel

import (
	"cmp"
	_ "embed"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

//go:embed cities.tsv
var builtinCitiesTSV string

var (
	builtinCities      []model.TravelCity
	cityByID           = make(map[string]model.TravelCity, 120)
	exactCityIndex     = make(map[string]model.TravelCity, 480)
	cityLowerNames     []string
	cityLowerCountries []string
	countryDefaultCity = map[string]string{
		"korea": "seoul", "大马": "kuala_lumpur", "印度尼西亚": "bali", "挪威": "tromso", "芬兰": "rovaniemi",
		"瑞士": "interlaken", "switzerland": "interlaken", "西班牙": "barcelona", "spain": "barcelona",
		"czech": "prague", "希腊": "santorini", "us": "new_york", "澳洲": "sydney", "秘鲁": "cusco",
		"夏威夷": "honolulu", "hawaii": "honolulu", "檀香山": "honolulu", "阿拉斯加": "anchorage", "alaska": "anchorage",
		"南极": "ushuaia", "世界尽头": "ushuaia", "新西兰": "queenstown", "new zealand": "queenstown",
	}
	islandCityIDs = map[string]bool{
		"taipei": true, "naha": true, "jeju": true, "bali": true, "phuket": true, "male": true, "colombo": true, "manila": true,
		"reykjavik": true, "dublin": true, "santorini": true, "honolulu": true, "zanzibar": true, "auckland": true, "queenstown": true, "nadi": true,
	}
	winterPeakCityIDs = map[string]bool{
		"harbin": true, "sapporo": true, "tromso": true, "rovaniemi": true, "reykjavik": true,
	}
	hotSummerCityIDs = map[string]bool{
		"dubai": true, "doha": true, "cairo": true, "amman": true, "las_vegas": true, "jaipur": true,
	}
	dryWinterTropicalIDs = map[string]bool{
		"bangkok": true, "chiang_mai": true, "phuket": true, "siem_reap": true, "manila": true, "male": true, "colombo": true, "hanoi": true, "ho_chi_minh": true,
	}
	// Explicit mainland rail networks so oceans/straits/disconnected corridors never generate fake train legs.
	cityRailNets = map[string][]string{
		"hangzhou": {"cn"}, "shanghai": {"cn"}, "beijing": {"cn"}, "chengdu": {"cn"}, "chongqing": {"cn"},
		"xian": {"cn"}, "harbin": {"cn"}, "kunming": {"cn"}, "xiamen": {"cn"}, "hong_kong": {"cn"},
		"tokyo": {"jp"}, "kyoto": {"jp"}, "osaka": {"jp"}, "fukuoka": {"jp"},
		"seoul": {"kr"}, "busan": {"kr"},
		"london": {"uk", "eurostar"}, "edinburgh": {"uk"},
		"paris": {"eu", "eurostar"}, "amsterdam": {"eu", "eurostar"},
		"nice": {"eu"}, "lisbon": {"iberia"}, "porto": {"iberia"}, "madrid": {"iberia", "eu"}, "barcelona": {"eu"},
		"rome": {"eu"}, "florence": {"eu"}, "venice": {"eu"}, "milan": {"eu"},
		"zurich": {"eu"}, "interlaken": {"eu"}, "vienna": {"eu"}, "prague": {"eu"}, "budapest": {"eu"},
		"berlin": {"eu"}, "munich": {"eu"}, "krakow": {"eu"},
		"copenhagen": {"eu", "nordic"}, "stockholm": {"nordic"}, "oslo": {"nordic"},
		"helsinki": {"fi"}, "rovaniemi": {"fi"},
		"new_york": {"us_ne"}, "montreal": {"ca_e"}, "toronto": {"ca_e"},
	}
	// Classic real-world ferry corridors (symmetric unordered pairs).
	classicFerryPairs = map[string]bool{
		"helsinki|stockholm": true, "stockholm|tallinn": true, "helsinki|tallinn": true,
		"athens|santorini": true, "busan|fukuoka": true, "copenhagen|oslo": true,
	}
	// Macro-regional adjacency graph for smooth continental/around-the-world circulation.
	regionAdjacency = map[string][]string{
		"east_asia":     {"se_asia", "oceania", "middle_east", "north_america"},
		"se_asia":       {"east_asia", "south_asia", "oceania", "middle_east"},
		"south_asia":    {"se_asia", "middle_east", "east_asia"},
		"middle_east":   {"europe", "africa", "south_asia", "east_asia"},
		"europe":        {"middle_east", "africa", "polar", "north_america"},
		"polar":         {"europe", "north_america", "south_america"},
		"africa":        {"europe", "middle_east", "south_america"},
		"north_america": {"europe", "south_america", "oceania", "east_asia", "polar"},
		"south_america": {"north_america", "polar", "europe", "africa"},
		"oceania":       {"se_asia", "east_asia", "north_america"},
	}
	railStationNames = map[string]string{
		"hangzhou": "杭州东", "shanghai": "上海虹桥", "beijing": "北京南", "chengdu": "成都东", "chongqing": "重庆北",
		"xian": "西安北", "harbin": "哈尔滨西", "kunming": "昆明南", "xiamen": "厦门北", "hong_kong": "香港西九龙",
		"tokyo": "东京站", "kyoto": "京都站", "osaka": "新大阪", "sapporo": "札幌站", "fukuoka": "博多站",
		"seoul": "首尔站", "busan": "釜山站", "london": "London St Pancras", "edinburgh": "Edinburgh Waverley",
		"paris": "Paris Gare du Nord", "nice": "Nice-Ville", "lisbon": "Lisboa Oriente", "porto": "Porto Campanhã",
		"madrid": "Madrid Atocha", "barcelona": "Barcelona Sants", "rome": "Roma Termini", "florence": "Firenze SMN",
		"venice": "Venezia S. Lucia", "milan": "Milano Centrale", "zurich": "Zürich HB", "interlaken": "Interlaken Ost",
		"vienna": "Wien Hbf", "prague": "Praha hl.n.", "budapest": "Budapest Keleti", "berlin": "Berlin Hbf",
		"munich": "München Hbf", "amsterdam": "Amsterdam Centraal", "copenhagen": "København H", "stockholm": "Stockholm C",
		"oslo": "Oslo S", "helsinki": "Helsinki Central",
	}
	countryAirlines = map[string][]string{
		"China": {"MU", "CA", "CZ"}, "Japan": {"NH", "JL"}, "South Korea": {"KE", "OZ"}, "Singapore": {"SQ"},
		"Thailand": {"TG"}, "Malaysia": {"MH"}, "Vietnam": {"VN"}, "Indonesia": {"GA"}, "UAE": {"EK"},
		"Qatar": {"QR"}, "Turkey": {"TK"}, "UK": {"BA"}, "France": {"AF"}, "Portugal": {"TP"}, "Spain": {"IB"},
		"Italy": {"AZ"}, "Switzerland": {"LX"}, "Austria": {"OS"}, "Germany": {"LH"}, "Netherlands": {"KL"},
		"Sweden": {"SK"}, "Norway": {"SK"}, "Denmark": {"SK"}, "Finland": {"AY"}, "Iceland": {"FI"},
		"Greece": {"A3"}, "USA": {"UA", "DL"}, "Canada": {"AC"}, "Australia": {"QF"}, "New Zealand": {"NZ"},
		"Brazil": {"LA"}, "Argentina": {"AR"}, "Chile": {"LA"}, "South Africa": {"SA"}, "Morocco": {"AT"},
	}
	transportModeNames = map[string]string{"train": "高铁/火车", "ferry": "渡轮"}
	cityLocationCache  sync.Map
)

func init() {
	for line := range strings.SplitSeq(strings.TrimSpace(builtinCitiesTSV), "\n") {
		f := strings.Split(line, "\t")
		if len(f) < 13 {
			continue
		}
		lat, _ := strconv.ParseFloat(f[6], 64)
		lon, _ := strconv.ParseFloat(f[7], 64)
		hubTier, costTier := 1, 3
		if len(f) >= 14 {
			if v, err := strconv.Atoi(strings.TrimSpace(f[13])); err == nil {
				hubTier = v
			}
		}
		if len(f) >= 15 {
			if v, err := strconv.Atoi(strings.TrimSpace(f[14])); err == nil && v >= 1 && v <= 5 {
				costTier = v
			}
		}
		c := model.TravelCity{
			ID: f[0], Name: f[1], NameZH: f[2], Country: f[3], CountryZH: f[4],
			Region: f[5], Lat: lat, Lon: lon, Timezone: f[8], Currency: f[9],
			AirportCode: f[10], Tags: strings.Split(f[11], ","), Vibe: f[12],
			HubTier: hubTier, CostTier: costTier,
		}
		builtinCities = append(builtinCities, c)
		cityByID[c.ID] = c
		nameLower := strings.ToLower(c.Name)
		countryLower := strings.ToLower(c.Country)
		cityLowerNames = append(cityLowerNames, nameLower)
		cityLowerCountries = append(cityLowerCountries, countryLower)
		for _, k := range []string{c.ID, strings.ToLower(c.AirportCode), nameLower, c.NameZH} {
			if k != "" {
				if _, exists := exactCityIndex[k]; !exists {
					exactCityIndex[k] = c
				}
			}
		}
		for _, k := range []string{c.CountryZH, countryLower} {
			if _, exists := countryDefaultCity[k]; !exists {
				countryDefaultCity[k] = c.ID
			}
		}
	}
}

// AllCities returns a copy of the built-in global city atlas.
func AllCities() []model.TravelCity { return slices.Clone(builtinCities) }

// CityByID looks up a city by exact canonical ID.
func CityByID(id string) (model.TravelCity, bool) {
	c, ok := cityByID[strings.ToLower(strings.TrimSpace(id))]
	return c, ok
}

// FindCity resolves a city from ID, IATA airport code, Chinese/English city name, or country alias.
func FindCity(raw string) (model.TravelCity, bool) {
	q := strings.TrimSpace(raw)
	if q == "" {
		return model.TravelCity{}, false
	}
	ql := strings.ToLower(q)
	if c, ok := exactCityIndex[ql]; ok {
		return c, true
	}
	if ql != q {
		if c, ok := exactCityIndex[q]; ok {
			return c, true
		}
	}
	if cid := cmp.Or(countryDefaultCity[q], countryDefaultCity[ql]); cid != "" {
		return CityByID(cid)
	}
	for i, c := range builtinCities {
		nl := cityLowerNames[i]
		if strings.Contains(q, c.NameZH) || strings.Contains(c.NameZH, q) ||
			strings.Contains(ql, nl) || strings.Contains(nl, ql) {
			return c, true
		}
	}
	for i, c := range builtinCities {
		if strings.Contains(q, c.CountryZH) || strings.Contains(ql, cityLowerCountries[i]) {
			return c, true
		}
	}
	return model.TravelCity{}, false
}

// HaversineKm returns the great-circle distance in kilometers between two coordinates.
func HaversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const earthR, degToRad = 6371.0, math.Pi / 180.0
	dLat, dLon := (lat2-lat1)*degToRad, (lon2-lon1)*degToRad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*degToRad)*math.Cos(lat2*degToRad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return earthR * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
}

func sharesRailNetwork(aID, bID string) bool {
	na, nb := cityRailNets[aID], cityRailNets[bID]
	for _, x := range na {
		if slices.Contains(nb, x) {
			return true
		}
	}
	return false
}

func isClassicFerryPair(aID, bID string) bool {
	if aID > bID {
		aID, bID = bID, aID
	}
	return classicFerryPairs[aID+"|"+bID]
}

// EstimateTransit calculates a realistic transport mode ("train" | "ferry" | "flight"),
// travel duration, and great-circle distance between two cities using real rail/ferry topology.
func EstimateTransit(from, to model.TravelCity) (mode string, dur time.Duration, distKm float64) {
	distKm = HaversineKm(from.Lat, from.Lon, to.Lat, to.Lon)
	if distKm < 1 {
		return "train", 45 * time.Minute, 0
	}
	var hours float64
	switch {
	case isClassicFerryPair(from.ID, to.ID):
		mode = "ferry"
		if distKm <= 260 {
			hours = max(distKm/48.0+0.9, 2.5) // fast ferry / hydrofoil / Aegean ferry
		} else {
			hours = min(max(distKm/32.0+1.2, 9.5), 16.5) // Baltic/Nordic overnight cruise ferry
		}
	case sharesRailNetwork(from.ID, to.ID) && distKm <= 950:
		mode = "train"
		speed := 185.0
		if from.Country == "China" || from.Country == "Japan" || from.Country == "South Korea" {
			speed = 230.0
		}
		hours = max(distKm/speed+0.75, 1.2)
	case distKm <= 280 && (islandCityIDs[from.ID] || islandCityIDs[to.ID]) && from.Country == to.Country:
		mode, hours = "ferry", distKm/50.0+0.8
	default:
		mode, hours = "flight", distKm/810.0+1.8
		if distKm > 8500 {
			hours += 1.5
		}
		hours = min(max(hours, 1.8), 17.5)
	}
	return mode, time.Duration(math.Round(hours*60)) * time.Minute, math.Round(distKm)
}

// SelectLayoverHub chooses a realistic intermediate Tier-2 international airport hub when a long-haul
// flight connects secondary/non-hub cities or ultra-long thin routes without plausible direct service.
func SelectLayoverHub(from, to model.TravelCity, mode string, distKm float64) (model.TravelCity, bool) {
	if mode != "flight" || distKm < 3800 {
		return model.TravelCity{}, false
	}
	needsLayover := from.HubTier == 0 || to.HubTier == 0 || (distKm >= 9200 && (from.HubTier < 2 || to.HubTier < 2))
	if !needsLayover {
		return model.TravelCity{}, false
	}
	var best model.TravelCity
	bestScore := math.MaxFloat64
	for _, c := range builtinCities {
		if c.HubTier < 2 || c.ID == from.ID || c.ID == to.ID {
			continue
		}
		d1 := HaversineKm(from.Lat, from.Lon, c.Lat, c.Lon)
		d2 := HaversineKm(c.Lat, c.Lon, to.Lat, to.Lon)
		if d1 < 220 || d2 < 220 {
			continue
		}
		detour := (d1 + d2) / max(distKm, 1)
		if detour > 1.36 {
			continue
		}
		// Prefer hubs either near origin (feeder hop -> long-haul, e.g. Jeju->Seoul->Berlin) or mid-route super-hubs.
		score := detour
		if c.Region == from.Region && d1 <= 1600 {
			score -= 0.08
		}
		if c.ID == "doha" || c.ID == "dubai" || c.ID == "istanbul" || c.ID == "singapore" || c.ID == "hong_kong" || c.ID == "seoul" || c.ID == "tokyo" {
			score -= 0.04
		}
		if score < bestScore {
			bestScore, best = score, c
		}
	}
	return best, best.ID != ""
}

// PlanTransit calculates mode, total duration (including layover & occasional realistic minor delay),
// distance, optional connecting hub city, and delay minutes.
func PlanTransit(from, to model.TravelCity, allowRandomDelay bool) (mode string, dur time.Duration, distKm float64, layover model.TravelCity, delayMin int) {
	mode, dur, distKm = EstimateTransit(from, to)
	if hub, ok := SelectLayoverHub(from, to, mode, distKm); ok {
		layover = hub
		_, d1, k1 := EstimateTransit(from, hub)
		_, d2, k2 := EstimateTransit(hub, to)
		// Total connecting journey: leg1 + ~2h transfer + leg2, capped reasonably.
		dur = min(d1+d2+2*time.Hour, 22*time.Hour)
		distKm = math.Round(k1 + k2)
	}
	if allowRandomDelay && mode != "ferry" {
		prob := 0.12
		if mode == "train" && (from.Country == "Germany" || to.Country == "Germany") {
			prob = 0.28 // DB realistic bonus
		}
		if rand.Float64() < prob {
			delayMin = 15 + rand.IntN(36) // 15..50 min
			dur += time.Duration(delayMin) * time.Minute
		}
	}
	return mode, dur, distKm, layover, delayMin
}

// AdjacentRegions returns macro-regions geographically adjacent to region for coherent around-the-world flow.
func AdjacentRegions(region string) []string { return regionAdjacency[region] }

// CostTierHintZH returns a compact grounded local price perception cue.
func CostTierHintZH(tier int) string {
	switch tier {
	case 1:
		return "物价便宜随便吃逛不心疼"
	case 2:
		return "物价亲民性价比不错"
	case 4:
		return "消费偏高点单会暗自换算人民币"
	case 5:
		return "物价贵到肉疼常去超市或便利店省钱"
	default:
		return ""
	}
}

// LocalCalendarCue returns real-world seasonal festivals, local weekly shop rhythms, and date-grounded cues.
func LocalCalendarCue(city model.TravelCity, localNow time.Time) string {
	var cues []string
	m, d, wd := localNow.Month(), localNow.Day(), localNow.Weekday()

	// Weekly local rhythm
	switch {
	case wd == time.Sunday && (city.Country == "Germany" || city.Country == "Austria" || city.Country == "Switzerland"):
		cues = append(cues, "今天周日，德奥瑞这边超市和大部分商铺全天关门，街上很安静")
	case wd == time.Friday && (city.Country == "Morocco" || city.Country == "Egypt" || city.Country == "Jordan" || city.Country == "UAE" || city.Country == "Qatar") && localNow.Hour() >= 11 && localNow.Hour() <= 15:
		cues = append(cues, "周五午间主麻日，老城不少小店暂时歇业")
	case (wd == time.Saturday || wd == time.Sunday) && (city.Country == "Japan" || city.Country == "South Korea" || city.Country == "China"):
		cues = append(cues, "赶上周末，热门街区和咖啡馆排队人偏多")
	case wd >= time.Monday && wd <= time.Friday && (localNow.Hour() == 8 || localNow.Hour() == 18):
		cues = append(cues, "正好撞上本地打工人通勤早晚高峰")
	}

	// Seasonal festivals & real-world calendar phenomena
	switch {
	case m == time.December && d <= 26 && city.Region == "europe" && city.Country != "Greece" && city.Country != "Croatia":
		cues = append(cues, "正值12月圣诞季，广场上有圣诞集市、彩灯和热红酒摊")
	case m == time.December && d >= 24 && d <= 26 && (city.Region == "europe" || city.Region == "north_america" || city.Region == "oceania"):
		cues = append(cues, "圣诞假期不少店提前打烊关门")
	case (m == time.December && d >= 30) || (m == time.January && d <= 2):
		cues = append(cues, "跨年/新年假期氛围浓，部分餐厅和景点调休")
	case (m == time.January || m == time.February) && (city.ID == "harbin" || city.ID == "sapporo"):
		cues = append(cues, "正值冰雪季，满街冰雕雪灯游客扎堆")
	case (m == time.March && d >= 22) || (m == time.April && d <= 15):
		if city.Country == "Japan" || city.Country == "South Korea" {
			cues = append(cues, "正值樱花季，公园河边全是赏花野餐的人")
		}
	case m == time.April && d >= 12 && d <= 16 && city.Country == "Thailand":
		cues = append(cues, "撞上泰国泼水节宋干节，出门随时被水枪滋一身")
	case m == time.June && d >= 18 && d <= 25 && (city.Country == "Sweden" || city.Country == "Finland" || city.Country == "Norway" || city.Country == "Iceland"):
		cues = append(cues, "北欧仲夏节前后，天几乎不黑街上全在过节")
	case (m == time.September && d >= 18) || (m == time.October && d <= 5):
		if city.ID == "munich" {
			cues = append(cues, "撞上慕尼黑十月啤酒节，地铁里全是穿传统背带裤的")
		}
	case (m == time.October && d >= 20) || (m == time.November && d <= 25):
		if city.Country == "Japan" || city.Country == "South Korea" || city.ID == "beijing" || city.ID == "hangzhou" {
			cues = append(cues, "秋叶/红叶正盛，街边银杏和枫树很好看")
		}
	}
	return strings.Join(cues, "；")
}

// LocalSeasonZH returns a clear hemisphere- and latitude-aware seasonal description for prompt grounding.
func LocalSeasonZH(lat float64, m time.Month) string {
	if lat >= 64 {
		switch m {
		case time.November, time.December, time.January:
			return "北极圈深冬/极夜期（白昼极短，晴夜有机会见极光）"
		case time.February, time.March:
			return "北极圈冬季（冰雪未化，夜晚仍有极光季）"
		case time.June, time.July:
			return "北极圈极昼期（午夜天也不全黑，看不到极光）"
		case time.May, time.August:
			return "高纬夏末/初夏（白昼极长）"
		default:
			return "高纬春秋过渡季"
		}
	}
	if math.Abs(lat) < 23.5 {
		return "热带/低纬（无明显四季，以干湿季为主）"
	}
	seasonIdx := 0 // 0=spring, 1=summer, 2=autumn, 3=winter
	switch m {
	case time.March, time.April, time.May:
		seasonIdx = 0
	case time.June, time.July, time.August:
		seasonIdx = 1
	case time.September, time.October, time.November:
		seasonIdx = 2
	default:
		seasonIdx = 3
	}
	if lat < 0 {
		seasonIdx = (seasonIdx + 2) % 4
		return "南半球" + [...]string{"春季", "盛夏", "秋季", "冬季"}[seasonIdx]
	}
	return "北半球" + [...]string{"春季", "夏季", "秋季", "冬季"}[seasonIdx]
}

// SeasonWeight returns a soft seasonal suitability multiplier for realistic routing.
func SeasonWeight(city model.TravelCity, m time.Month) float64 {
	isNorthWinter := m == time.November || m == time.December || m == time.January || m == time.February || m == time.March
	isNorthSummer := m == time.June || m == time.July || m == time.August
	switch {
	case hotSummerCityIDs[city.ID]:
		if isNorthSummer {
			return 0.25
		}
		if isNorthWinter {
			return 1.6
		}
	case winterPeakCityIDs[city.ID]:
		if isNorthWinter {
			return 1.5
		}
		if isNorthSummer {
			return 0.55
		}
	case dryWinterTropicalIDs[city.ID]:
		if isNorthWinter {
			return 1.35
		}
		if m == time.July || m == time.August || m == time.September {
			return 0.7
		}
	case city.Lat <= -23.5: // Southern hemisphere escapes (AU/NZ/AR/CL/ZA)
		if isNorthWinter {
			return 1.45
		}
		if isNorthSummer {
			return 0.75
		}
	}
	return 1.0
}

// ScheduleDeparture picks a human-plausible departure time in the current city's local timezone
// (08:30..21:15 local, avoiding middle-of-the-night departures) after staying stayDays days.
func ScheduleDeparture(arrivedAt time.Time, stayDays int, city model.TravelCity) time.Time {
	loc := loadCityLocation(city.Timezone)
	localArr := arrivedAt.In(loc)
	targetDay := localArr.AddDate(0, 0, max(stayDays, 1))
	var hour, min int
	switch r := rand.Float64(); {
	case r < 0.45:
		hour, min = 8+rand.IntN(4), 10+rand.IntN(45) // 08:10..11:55
	case r < 0.90:
		hour, min = 13+rand.IntN(5), rand.IntN(55) // 13:00..17:55
	default:
		hour, min = 18+rand.IntN(3), rand.IntN(50) // 18:00..20:50
	}
	dep := time.Date(targetDay.Year(), targetDay.Month(), targetDay.Day(), hour, min, 0, 0, loc)
	if dep.Sub(arrivedAt) < 18*time.Hour {
		dep = dep.AddDate(0, 0, 1)
	}
	return dep.In(arrivedAt.Location())
}

// RailStationLabel returns a realistic local station name for train tickets.
func RailStationLabel(city model.TravelCity) string {
	if s := railStationNames[city.ID]; s != "" {
		return s
	}
	return city.NameZH + "站"
}

// TransitCode generates a deterministic, realistic flight/train/ferry identifier and seat/gate labels.
func TransitCode(from, to model.TravelCity, mode string, legCount int) (code, seat, gate string) {
	h := fnv.New32a()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%d", from.ID, to.ID, mode, legCount)
	sum := h.Sum32()
	switch mode {
	case "train":
		num := 100 + int(sum%890)
		switch {
		case from.Country == "China" && to.Country == "China":
			code = fmt.Sprintf("G%d", 1000+int(sum%7900))
			seat = fmt.Sprintf("%02d车 %02d%c", 2+int(sum%7), 1+int((sum>>4)%16), "ACDF"[sum%4])
			gate = fmt.Sprintf("检票口 %dA", 1+int(sum%16))
		case from.Country == "Japan" && to.Country == "Japan":
			code = fmt.Sprintf("JR-%d", num)
			seat = fmt.Sprintf("%d号车 %d%c", 4+int(sum%10), 1+int((sum>>4)%16), "AE"[sum%2])
			gate = fmt.Sprintf("月台 %d", 11+int(sum%9))
		case from.Country == "UK" || to.Country == "UK":
			code = fmt.Sprintf("ES%d", 9000+int(sum%90))
			seat = fmt.Sprintf("Coach %d · %d", 3+int(sum%12), 11+int((sum>>4)%60))
			gate = fmt.Sprintf("Platform %d", 5+int(sum%6))
		default:
			prefix := "EC"
			if from.Country == "France" || to.Country == "France" {
				prefix = "TGV"
			} else if from.Country == "Germany" || to.Country == "Germany" {
				prefix = "ICE"
			}
			code = fmt.Sprintf("%s %d", prefix, num)
			seat = fmt.Sprintf("Car %d · %d", 2+int(sum%8), 11+int((sum>>4)%70))
			gate = fmt.Sprintf("Track %d", 1+int(sum%14))
		}
	case "ferry":
		code = fmt.Sprintf("SEA-%d", 100+int(sum%800))
		seat = fmt.Sprintf("Deck %d", 2+int(sum%3))
		gate = fmt.Sprintf("Pier %d", 1+int(sum%8))
	default:
		carriers := countryAirlines[from.Country]
		if len(carriers) == 0 {
			carriers = countryAirlines[to.Country]
		}
		if len(carriers) == 0 {
			carriers = []string{"FF"}
		}
		carrier := carriers[int(sum)%len(carriers)]
		code = fmt.Sprintf("%s %d", carrier, 100+int((sum>>3)%890))
		seat = fmt.Sprintf("%d%c", 12+int((sum>>6)%24), "AF"[sum%2])
		gate = fmt.Sprintf("%c%02d", 'A'+rune(sum%4), 1+int((sum>>5)%28))
	}
	return code, seat, gate
}

func transportModeZH(mode string) string { return cmp.Or(transportModeNames[mode], "航班") }

func loadCityLocation(tz string) *time.Location {
	if tz == "" || tz == "UTC" {
		return time.UTC
	}
	if v, ok := cityLocationCache.Load(tz); ok {
		return v.(*time.Location)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return time.UTC
	}
	cityLocationCache.Store(tz, loc)
	return loc
}
