package tool

import "math"

// Pure-Go WGS-84 <-> GCJ-02 coordinate transforms (China datum boundary).
// Internal coordinates across fatfish (map_route, trip_drafts, route_map) stay strictly WGS-84;
// GCJ-02 conversion happens exclusively at AMap API request/response and uri.amap.com boundaries.

const (
	gcjA  = 6378245.0
	gcjEE = 0.00669342162296594323
)

func isOutOfChinaGCJ(lat, lon float64) bool {
	return lon < 72.004 || lon > 137.8347 || lat < 0.8293 || lat > 55.8271
}

func gcjTransformLat(x, y float64) float64 {
	ret := -100.0 + 2.0*x + 3.0*y + 0.2*y*y + 0.1*x*y + 0.2*math.Sqrt(math.Abs(x))
	ret += (20.0*math.Sin(6.0*x*math.Pi) + 20.0*math.Sin(2.0*x*math.Pi)) * 2.0 / 3.0
	ret += (20.0*math.Sin(y*math.Pi) + 40.0*math.Sin(y/3.0*math.Pi)) * 2.0 / 3.0
	ret += (160.0*math.Sin(y/12.0*math.Pi) + 320.0*math.Sin(y*math.Pi/30.0)) * 2.0 / 3.0
	return ret
}

func gcjTransformLon(x, y float64) float64 {
	ret := 300.0 + x + 2.0*y + 0.1*x*x + 0.1*x*y + 0.1*math.Sqrt(math.Abs(x))
	ret += (20.0*math.Sin(6.0*x*math.Pi) + 20.0*math.Sin(2.0*x*math.Pi)) * 2.0 / 3.0
	ret += (20.0*math.Sin(x*math.Pi) + 40.0*math.Sin(x/3.0*math.Pi)) * 2.0 / 3.0
	ret += (150.0*math.Sin(x/12.0*math.Pi) + 300.0*math.Sin(x/30.0*math.Pi)) * 2.0 / 3.0
	return ret
}

func gcjDelta(lat, lon float64) (dLat, dLon float64) {
	dLat = gcjTransformLat(lon-105.0, lat-35.0)
	dLon = gcjTransformLon(lon-105.0, lat-35.0)
	radLat := lat / 180.0 * math.Pi
	magic := math.Sin(radLat)
	magic = 1 - gcjEE*magic*magic
	sqrtMagic := math.Sqrt(magic)
	dLat = (dLat * 180.0) / ((gcjA * (1 - gcjEE)) / (magic * sqrtMagic) * math.Pi)
	dLon = (dLon * 180.0) / (gcjA / sqrtMagic * math.Cos(radLat) * math.Pi)
	return dLat, dLon
}

// wgs84ToGCJ02 converts WGS-84 coordinates inside mainland China to GCJ-02 (leaves overseas unchanged).
func wgs84ToGCJ02(lat, lon float64) (float64, float64) {
	if isOutOfChinaGCJ(lat, lon) {
		return lat, lon
	}
	dLat, dLon := gcjDelta(lat, lon)
	return lat + dLat, lon + dLon
}

// gcj02ToWGS84 iteratively inverts GCJ-02 back to WGS-84 (<0.1m precision inside China).
func gcj02ToWGS84(lat, lon float64) (float64, float64) {
	if isOutOfChinaGCJ(lat, lon) {
		return lat, lon
	}
	wLat, wLon := lat, lon
	for range 3 {
		gLat, gLon := wgs84ToGCJ02(wLat, wLon)
		wLat += lat - gLat
		wLon += lon - gLon
	}
	return wLat, wLon
}
