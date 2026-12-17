package market

import (
	"math"
	"testing"
	"time"
)

func TestMarketClassificationAndRules(t *testing.T) {
	cases := []struct {
		sym      string
		mkt      string
		cur      string
		pureIdx  bool
		cnETF    bool
		limitPct float64
	}{
		{"sh600519", "cn", "CNY", false, false, 9.8},
		{"sh510300", "cn", "CNY", false, true, 9.8},
		{"sz159915", "cn", "CNY", false, true, 19.6},
		{"sh688981", "cn", "CNY", false, false, 19.6},
		{"bj832566", "cn", "CNY", false, false, 29.5},
		{"sh000001", "cn", "CNY", true, false, 9.8},
		{"hk00700", "hk", "HKD", false, false, 0},
		{"hkHSI", "hk", "HKD", true, false, 0},
		{"usNVDA", "us", "USD", false, false, 0},
		{"us.INX", "us", "USD", true, false, 0},
		{"crypto:BTC", "crypto", "USD", false, false, 0},
		{"em:101.GC00Y", "commodity", "USD", false, false, 0},
		{"em:118.AU9999", "commodity", "CNY", false, false, 0},
		{"fund:110011", "fund", "CNY", false, false, 0},
		{"fx:USDCNY", "fx", "CNY", false, false, 0},
	}
	for _, tc := range cases {
		if got := TradeMarket(tc.sym); got != tc.mkt {
			t.Errorf("TradeMarket(%q) = %q, want %q", tc.sym, got, tc.mkt)
		}
		if got := CurrencyForSymbol(tc.sym); got != tc.cur {
			t.Errorf("CurrencyForSymbol(%q) = %q, want %q", tc.sym, got, tc.cur)
		}
		if got := IsPureIndex(tc.sym); got != tc.pureIdx {
			t.Errorf("IsPureIndex(%q) = %v, want %v", tc.sym, got, tc.pureIdx)
		}
		if got := IsCNETF(tc.sym); got != tc.cnETF {
			t.Errorf("IsCNETF(%q) = %v, want %v", tc.sym, got, tc.cnETF)
		}
		if got := CNPriceLimitPct(tc.sym); math.Abs(got-tc.limitPct) > 1e-6 {
			t.Errorf("CNPriceLimitPct(%q) = %v, want %v", tc.sym, got, tc.limitPct)
		}
	}
	if !IsSTName("*ST海航") || !IsSTName("ST康美") || !IsSTName("某某退市") || IsSTName("贵州茅台") {
		t.Fatalf("IsSTName classification mismatch")
	}

	// Calendar checks: Saturday closed for CN/US/commodity, open for crypto.
	sat := time.Date(2026, 12, 19, 10, 0, 0, 0, ShanghaiLocation())
	if IsMarketOpen("cn", sat) || IsMarketOpen("us", sat) || IsMarketOpen("commodity", sat) {
		t.Fatalf("expected CN/US/commodity closed on Saturday")
	}
	if !IsMarketOpen("crypto", sat) {
		t.Fatalf("expected crypto open 24/7 on Saturday")
	}
	thuMorning := time.Date(2026, 12, 17, 10, 15, 0, 0, ShanghaiLocation())
	if !IsMarketOpen("cn", thuMorning) || !IsMarketOpen("hk", thuMorning) {
		t.Fatalf("expected CN & HK open on Thursday 10:15 CST")
	}
}

func TestComputeTechMetrics(t *testing.T) {
	cds := make([]Candle, 30)
	p := 100.0
	for i := range cds {
		d := 1.0
		if i%5 == 0 {
			d = -1.5
		}
		cds[i] = Candle{Label: "2026-11-01", Open: p, High: p + 2, Low: p - 2, Close: p + d, Volume: float64(1000 + i*50)}
		p += d
	}
	m := ComputeTechMetrics(cds)
	if m.Bars != 30 || m.MA5 <= 0 || m.MA20 <= 0 || math.IsNaN(m.RSI14) || m.AnnVol20Pct <= 0 || m.ATR14Pct <= 0 || m.VolRatio5 <= 0 {
		t.Fatalf("unexpected tech metrics: %+v", m)
	}
}
