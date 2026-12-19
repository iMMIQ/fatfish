package market

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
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
		{"sz159901", "cn", "CNY", false, true, 9.8},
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
	// FX closes Friday >= 22:00 UTC and stays closed Saturday.
	friLateUTC := time.Date(2026, 12, 18, 22, 30, 0, 0, time.UTC)
	if IsMarketOpen("fx", friLateUTC) {
		t.Fatalf("expected FX closed Friday 22:30 UTC")
	}
	friOpenUTC := time.Date(2026, 12, 18, 18, 0, 0, 0, time.UTC)
	if !IsMarketOpen("fx", friOpenUTC) {
		t.Fatalf("expected FX open Friday 18:00 UTC")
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
	summary := ComputeTechSummary(cds)
	if !strings.Contains(summary, "MA20=") || !strings.Contains(summary, "RSI14=") || !strings.Contains(summary, "量比(5日):") {
		t.Fatalf("unexpected ComputeTechSummary: %q", summary)
	}
}

func TestFXCacheAndStaleWhileRevalidate(t *testing.T) {
	var hits atomic.Int32
	var failMode atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if failMode.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"time_last_update_utc":"Fri, 18 Dec 2026 00:00:00","rates":{"CNY":7.25,"JPY":150.0,"HKD":7.78}}`))
	}))
	defer srv.Close()

	cli := NewClient([]string{"127.0.0.1"})
	cli.SetFXBaseURL(srv.URL)

	sn1, err := cli.FetchFXQuote(context.Background(), "USDCNY")
	if err != nil || sn1 == nil || math.Abs(sn1.Price-7.25) > 1e-6 {
		t.Fatalf("FetchFXQuote 1 failed: sn=%+v err=%v", sn1, err)
	}
	// Second call within TTL must hit cache without another HTTP request.
	sn2, err := cli.FetchFXQuote(context.Background(), "JPYCNY")
	if err != nil || sn2 == nil || hits.Load() != 1 {
		t.Fatalf("expected cached FX table reuse (hits=%d), got sn=%+v err=%v", hits.Load(), sn2, err)
	}
	// Expire cache and simulate upstream outage: must serve stale cached rate.
	cli.fxMu.Lock()
	ent := cli.fxCache["USD"]
	ent.expiresAt = time.Now().Add(-time.Minute)
	cli.fxCache["USD"] = ent
	cli.fxMu.Unlock()
	failMode.Store(true)

	sn3, err := cli.FetchFXQuote(context.Background(), "USDCNY")
	if err != nil || sn3 == nil || math.Abs(sn3.Price-7.25) > 1e-6 {
		t.Fatalf("expected stale-while-revalidate FX fallback, got sn=%+v err=%v", sn3, err)
	}
	if r, live := cli.RateToCNYStrict(context.Background(), "USD"); !live || math.Abs(r-7.25) > 1e-6 {
		t.Fatalf("expected stale cached rate to remain live=true, got rate=%v live=%v", r, live)
	}
	// Fresh client with failing upstream must report live=false so callers never corrupt persisted FX.
	coldCli := NewClient([]string{"127.0.0.1"})
	coldCli.SetFXBaseURL(srv.URL)
	if r, live := coldCli.RateToCNYStrict(context.Background(), "USD"); live || r <= 0 {
		t.Fatalf("expected cold outage fallback to return live=false, got rate=%v live=%v", r, live)
	}
	// US pre-market (09:15 ET) must be treated as closed; regular hours (09:35 ET) open.
	usPre := time.Date(2026, 12, 17, 9, 15, 0, 0, NewYorkLocation())
	usReg := time.Date(2026, 12, 17, 9, 35, 0, 0, NewYorkLocation())
	if IsMarketOpen("us", usPre) {
		t.Fatalf("expected US pre-market 09:15 ET to be closed")
	}
	if !IsMarketOpen("us", usReg) {
		t.Fatalf("expected US regular hours 09:35 ET to be open")
	}
}

func FuzzNormalizeTicker(f *testing.F) {
	for _, seed := range []string{"", "600519", "00700", "NVDA", "usAAPL", "crypto:BTC-USDT", "fx:USD/CNY", "比特币", "黄金", "em:101.GC00Y", "fund:110011"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		_ = NormalizeTicker(raw)
	})
}
