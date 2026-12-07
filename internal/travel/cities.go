package travel

import (
	"cmp"
	_ "embed"
	"math"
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
		c := model.TravelCity{
			ID: f[0], Name: f[1], NameZH: f[2], Country: f[3], CountryZH: f[4],
			Region: f[5], Lat: lat, Lon: lon, Timezone: f[8], Currency: f[9],
			AirportCode: f[10], Tags: strings.Split(f[11], ","), Vibe: f[12],
		}
		builtinCities = append(builtinCities, c)
		cityByID[c.ID] = c
		for _, k := range []string{c.CountryZH, strings.ToLower(c.Country)} {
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
	for _, c := range builtinCities {
		if c.ID == ql || strings.EqualFold(c.AirportCode, ql) || strings.EqualFold(c.Name, ql) || c.NameZH == q {
			return c, true
		}
	}
	if cid := cmp.Or(countryDefaultCity[q], countryDefaultCity[ql]); cid != "" {
		return CityByID(cid)
	}
	for _, c := range builtinCities {
		if nl := strings.ToLower(c.Name); strings.Contains(q, c.NameZH) || strings.Contains(c.NameZH, q) ||
			strings.Contains(ql, nl) || strings.Contains(nl, ql) {
			return c, true
		}
	}
	for _, c := range builtinCities {
		if strings.Contains(q, c.CountryZH) || strings.Contains(ql, strings.ToLower(c.Country)) {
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

// EstimateTransit calculates a realistic transport mode ("train" | "ferry" | "flight"),
// travel duration, and great-circle distance between two cities.
func EstimateTransit(from, to model.TravelCity) (mode string, dur time.Duration, distKm float64) {
	distKm = HaversineKm(from.Lat, from.Lon, to.Lat, to.Lon)
	if distKm < 1 {
		return "train", 45 * time.Minute, 0
	}
	sameMainlandRail := from.Region == to.Region &&
		!islandCityIDs[from.ID] && !islandCityIDs[to.ID] &&
		(from.Region == "east_asia" || from.Region == "europe") &&
		(from.Country == to.Country || from.Region == "europe")

	var hours float64
	switch {
	case sameMainlandRail && distKm <= 950:
		mode, hours = "train", max(distKm/190.0+0.75, 1.2)
	case distKm <= 280 && (islandCityIDs[from.ID] || islandCityIDs[to.ID]) && from.Country == to.Country:
		mode, hours = "ferry", distKm/55.0+0.8
	default:
		mode, hours = "flight", distKm/810.0+1.8
		if distKm > 8500 {
			hours += 1.5
		}
		hours = min(max(hours, 1.8), 17.5)
	}
	return mode, time.Duration(math.Round(hours*60)) * time.Minute, math.Round(distKm)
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
