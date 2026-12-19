package market

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

type marketSpec struct {
	loc      *time.Location
	holidays string   // space-separated YYYY-MM-DD known holidays (2025-2027)
	sessions [][2]int // inclusive [startMin, endMin] in loc; nil means continuous when trading
	fxRule   bool     // international FX/commodities: closed Saturday and Sunday before 22:00 UTC
}

var (
	shanghaiLoc = mustLoadLoc("Asia/Shanghai", 8*3600)
	newYorkLoc  = mustLoadLoc("America/New_York", -5*3600)
	cnSpec      = marketSpec{
		shanghaiLoc,
		"2025-01-01 2025-01-28 2025-01-29 2025-01-30 2025-01-31 2025-02-03 2025-02-04 2025-04-04 2025-05-01 2025-05-02 2025-05-05 2025-06-02 2025-10-01 2025-10-02 2025-10-03 2025-10-06 2025-10-07 2025-10-08 2026-01-01 2026-01-02 2026-02-16 2026-02-17 2026-02-18 2026-02-19 2026-02-20 2026-02-23 2026-04-06 2026-05-01 2026-05-04 2026-05-05 2026-06-19 2026-09-25 2026-10-01 2026-10-02 2026-10-05 2026-10-06 2026-10-07 2027-01-01 2027-02-05 2027-02-08 2027-02-09 2027-02-10 2027-02-11 2027-04-05 2027-05-03 2027-06-09 2027-10-01 2027-10-04 2027-10-05 2027-10-06 2027-10-07",
		[][2]int{{9*60 + 15, 11*60 + 35}, {12*60 + 55, 15*60 + 5}},
		false,
	}
	marketSpecs = map[string]marketSpec{
		"cn":        cnSpec,
		"fund":      cnSpec,
		"hk":        {shanghaiLoc, "2025-01-01 2025-01-29 2025-01-30 2025-01-31 2025-04-04 2025-04-18 2025-04-21 2025-05-01 2025-05-05 2025-07-01 2025-10-01 2025-10-07 2025-10-29 2025-12-25 2025-12-26 2026-01-01 2026-02-17 2026-02-18 2026-02-19 2026-04-03 2026-04-06 2026-04-07 2026-05-01 2026-05-25 2026-06-19 2026-07-01 2026-09-26 2026-10-01 2026-10-19 2026-12-25 2027-01-01 2027-02-08 2027-02-09 2027-03-26 2027-03-29 2027-04-05 2027-05-01 2027-07-01 2027-10-01 2027-12-27", [][2]int{{9*60 + 20, 12*60 + 5}, {12*60 + 55, 16*60 + 10}}, false},
		"us":        {newYorkLoc, "2025-01-01 2025-01-20 2025-02-17 2025-04-18 2025-05-26 2025-06-19 2025-07-04 2025-09-01 2025-11-27 2025-12-25 2026-01-01 2026-01-19 2026-02-16 2026-04-03 2026-05-25 2026-06-19 2026-07-03 2026-09-07 2026-11-26 2026-12-25 2027-01-01 2027-01-18 2027-02-15 2027-03-26 2027-05-31 2027-06-18 2027-07-05 2027-09-06 2027-11-25 2027-12-24", [][2]int{{9*60 + 30, 16*60 + 10}}, false},
		"fx":        {fxRule: true},
		"commodity": {fxRule: true},
		"crypto":    {},
	}
	pureIndexSymbols = map[string]bool{
		"sh000001": true, "sz399001": true, "sz399006": true, "sh000688": true,
		"sh000300": true, "sh000905": true, "sh000852": true, "bj899050": true,
		"hkHSI": true, "hkHSTECH": true, "hkHSCEI": true,
		"us.INX": true, "us.NDX": true, "us.IXIC": true, "us.DJI": true,
	}
)

func mustLoadLoc(name string, offset int) *time.Location {
	if loc, err := time.LoadLocation(name); err == nil {
		return loc
	}
	return time.FixedZone(name, offset)
}

// ShanghaiLocation returns Asia/Shanghai timezone.
func ShanghaiLocation() *time.Location { return shanghaiLoc }

// NewYorkLocation returns America/New_York timezone.
func NewYorkLocation() *time.Location { return newYorkLoc }

// MarketLocation returns the primary exchange timezone for market.
func MarketLocation(market string) *time.Location {
	if spec, ok := marketSpecs[strings.ToLower(strings.TrimSpace(market))]; ok && spec.loc != nil {
		return spec.loc
	}
	return time.UTC
}

func (m marketSpec) isTradingDay(now time.Time) bool {
	if m.fxRule {
		u := now.UTC()
		return u.Weekday() != time.Saturday &&
			!(u.Weekday() == time.Friday && u.Hour() >= 22) &&
			!(u.Weekday() == time.Sunday && u.Hour() < 22)
	}
	if m.loc == nil {
		return true
	}
	t := now.In(m.loc)
	return t.Weekday() != time.Saturday && t.Weekday() != time.Sunday && !strings.Contains(m.holidays, t.Format("2006-01-02"))
}

// IsTradingDay checks whether the local market date is a weekday and not a known holiday.
func IsTradingDay(market string, now time.Time) bool {
	spec, ok := marketSpecs[strings.ToLower(strings.TrimSpace(market))]
	return !ok || spec.isTradingDay(now)
}

// IsMarketOpen checks whether the target market is currently in trading hours (with small auction/pre-market buffer).
func IsMarketOpen(market string, now time.Time) bool {
	spec, ok := marketSpecs[strings.ToLower(strings.TrimSpace(market))]
	if !ok || !spec.isTradingDay(now) {
		return !ok
	}
	t := now.In(cmp.Or(spec.loc, time.UTC))
	mins := t.Hour()*60 + t.Minute()
	return len(spec.sessions) == 0 || slices.ContainsFunc(spec.sessions, func(s [2]int) bool { return mins >= s[0] && mins <= s[1] })
}

// TradingDayKey returns the local market date YYYY-MM-DD (used for T+1 settlement and daily trade limits).
func TradingDayKey(market string, now time.Time) string {
	return now.In(MarketLocation(market)).Format("2006-01-02")
}

// MarketStatusLabel returns a concise Chinese market status label.
func MarketStatusLabel(market string, now time.Time) string {
	switch strings.ToLower(strings.TrimSpace(market)) {
	case "crypto":
		return "24/7交易中"
	case "fund":
		return "实时估值"
	case "fx", "commodity":
		if IsMarketOpen(market, now) {
			return "国际连续交易"
		}
		return "周末休市"
	default:
		if IsMarketOpen(market, now) {
			return "盘中"
		}
		return "休市/盘后"
	}
}

// TradeMarket classifies a canonical symbol into one of the tradable market categories:
// "cn" | "hk" | "us" | "crypto" | "commodity" | "fund" | "fx".
func TradeMarket(sym string) string {
	s := strings.TrimSpace(sym)
	switch {
	case strings.HasPrefix(s, "crypto:"):
		return "crypto"
	case strings.HasPrefix(s, "fund:"):
		return "fund"
	case strings.HasPrefix(s, "fx:"):
		return "fx"
	case strings.HasPrefix(s, "em:101."), strings.HasPrefix(s, "em:102."), strings.HasPrefix(s, "em:118."):
		return "commodity"
	case strings.HasPrefix(s, "em:"):
		return "fx"
	case IsCNSym(s):
		return "cn"
	case strings.HasPrefix(s, "hk"):
		return "hk"
	default:
		return "us"
	}
}

// CurrencyForSymbol returns the native quote currency ("CNY" | "HKD" | "USD") for a canonical symbol.
func CurrencyForSymbol(sym string) string {
	switch TradeMarket(sym) {
	case "cn", "fund":
		return "CNY"
	case "hk":
		return "HKD"
	case "commodity":
		if strings.HasPrefix(sym, "em:118.") {
			return "CNY"
		}
		return "USD"
	case "fx":
		if strings.HasSuffix(strings.ToUpper(sym), "CNY") || strings.HasSuffix(strings.ToUpper(sym), "CNH") {
			return "CNY"
		}
		return "USD"
	default:
		return "USD"
	}
}

// IsPureIndex reports whether sym is a non-tradable headline market index (ETF should be traded instead).
func IsPureIndex(sym string) bool {
	s := strings.TrimSpace(sym)
	if pureIndexSymbols[s] {
		return true
	}
	return strings.HasPrefix(s, "us.") || strings.HasPrefix(s, "em:100.")
}

// IsCNETF reports whether an A-share canonical symbol is an exchange-traded fund (stamp-duty exempt).
func IsCNETF(sym string) bool {
	if !IsCNSym(sym) {
		return false
	}
	code := sym[2:]
	return (sym[:2] == "sh" && (strings.HasPrefix(code, "51") || strings.HasPrefix(code, "56") || strings.HasPrefix(code, "58"))) ||
		(sym[:2] == "sz" && (strings.HasPrefix(code, "15") || strings.HasPrefix(code, "16")))
}

// IsSTName reports whether a CN stock display name marks a Special Treatment / delisting-risk stock.
func IsSTName(name string) bool {
	s := strings.TrimSpace(name)
	if s == "" {
		return false
	}
	s = strings.ReplaceAll(s, "＊", "*")
	if strings.Contains(s, "退市") || strings.HasSuffix(s, "退") {
		return true
	}
	up := strings.ToUpper(s)
	for _, pfx := range []string{"S*ST", "S *ST", "*ST", "* ST", "SST", "S ST", "ST"} {
		rest, ok := strings.CutPrefix(up, pfx)
		if !ok {
			continue
		}
		if strings.ContainsRune(pfx, '*') {
			return true
		}
		// For "ST" / "SST" / "S ST" without '*', require a non-ASCII-letter boundary after the prefix
		// so English words like "Starbucks", "State Street", or "STMicro" are never matched.
		if rest == "" {
			return false
		}
		first := rest[0]
		if first >= 'A' && first <= 'Z' {
			return false
		}
		return true
	}
	return false
}

// CNPriceLimitPct returns the daily limit threshold (percentage points) for A-share equities/ETFs, or 0 for non-CN.
func CNPriceLimitPct(sym string) float64 {
	if !IsCNSym(sym) {
		return 0
	}
	switch {
	case strings.HasPrefix(sym, "bj"):
		return 29.5
	case strings.HasPrefix(sym, "sh688"), strings.HasPrefix(sym, "sz300"), strings.HasPrefix(sym, "sz301"),
		strings.HasPrefix(sym, "sh588"), sym == "sz159915", sym == "sz159949", sym == "sz159977":
		return 19.6
	default:
		return 9.8
	}
}
