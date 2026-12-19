package trading

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image/png"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

type mockMarket struct {
	mu     sync.RWMutex
	quotes map[string]*market.Snapshot
	fx     map[string]float64
	pulse  string
	news   string
	f10    map[string]string
}

func newMockMarket() *mockMarket {
	return &mockMarket{
		quotes: make(map[string]*market.Snapshot),
		fx:     map[string]float64{"CNY": 1.0, "USD": 7.20, "USDT": 7.20, "HKD": 0.92},
		pulse:  "主要指数: 沪深300 +0.8%, 标普500 +0.5%",
		news:   "- [10:00] [重点] 科技板块资金净流入扩大",
		f10:    make(map[string]string),
	}
}

func (m *mockMarket) setQuote(sym, name string, price, chgPct float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cds := make([]market.Candle, 25)
	for i := range cds {
		c := price * (0.94 + 0.06*float64(i)/24.0)
		cds[i] = market.Candle{Label: fmt.Sprintf("2026-11-%02d", i+1), Open: c * 0.99, High: c * 1.02, Low: c * 0.98, Close: c, Volume: 100000}
	}
	m.quotes[sym] = &market.Snapshot{
		Symbol: sym, Name: name, Market: market.InferMarket(sym),
		Price: price, PrevClose: price / (1 + chgPct/100), ChangePct: chgPct,
		Candles: cds,
	}
}

func (m *mockMarket) ResolveSymbol(_ context.Context, raw string) (string, error) {
	norm := market.NormalizeTicker(raw)
	if strings.HasPrefix(norm, "search:") {
		q := strings.TrimPrefix(norm, "search:")
		m.mu.RLock()
		defer m.mu.RUnlock()
		for sym, sn := range m.quotes {
			if strings.Contains(sn.Name, q) {
				return sym, nil
			}
		}
		return "", fmt.Errorf("unknown %q", raw)
	}
	return norm, nil
}
func (m *mockMarket) FetchOne(ctx context.Context, raw, _ string, _ int, _ bool) (*market.Snapshot, error) {
	sym, err := m.ResolveSymbol(ctx, raw)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if sn, ok := m.quotes[sym]; ok {
		cp := *sn
		return &cp, nil
	}
	return nil, fmt.Errorf("no quote for %s", sym)
}
func (m *mockMarket) FetchBatch(_ context.Context, symbols []string) map[string]*market.Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]*market.Snapshot, len(symbols))
	for _, s := range symbols {
		if sn, ok := m.quotes[s]; ok {
			cp := *sn
			out[s] = &cp
		}
	}
	return out
}
func (m *mockMarket) FetchMarketPulse(context.Context) (string, error) { return m.pulse, nil }
func (m *mockMarket) FetchFinanceNews(context.Context, string) (string, error) {
	return m.news, nil
}
func (m *mockMarket) FetchFundamentals(_ context.Context, rawSym string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if s, ok := m.f10[rawSym]; ok {
		return s, nil
	}
	return rawSym + " 最近4期营收同比+22%，ROE=24.5%，毛利率65%", nil
}
func (m *mockMarket) SearchSymbols(_ context.Context, query string, _ int) ([]market.SymbolHit, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var hits []market.SymbolHit
	for sym, sn := range m.quotes {
		if strings.Contains(strings.ToLower(sn.Name+sym), strings.ToLower(query)) {
			hits = append(hits, market.SymbolHit{Symbol: sym, Name: sn.Name, Market: sn.Market})
		}
	}
	return hits, nil
}
func (m *mockMarket) RateToCNY(_ context.Context, currency string) float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if r, ok := m.fx[strings.ToUpper(currency)]; ok {
		return r
	}
	return 1.0
}

type recDispatcher struct {
	mu     sync.Mutex
	events []model.SystemTriggerEvent
}

func (d *recDispatcher) DispatchSystem(ev model.SystemTriggerEvent) {
	d.mu.Lock()
	d.events = append(d.events, ev)
	d.mu.Unlock()
}

func (d *recDispatcher) snapshot() []model.SystemTriggerEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.events)
}

func defaultTestTradingConfig() config.TradingConfig {
	return config.TradingConfig{
		Enabled:                 true,
		DryRun:                  false,
		InitialTokens:           100_000_000,
		TokensPerCNY:            100,
		Style:                   "adaptive",
		DecisionModel:           "primary",
		AllowedMarkets:          []string{"cn", "hk", "us", "crypto", "commodity", "fund"},
		MaxPositions:            6,
		MaxSinglePosPct:         0.25,
		MaxOrderPct:             0.20,
		MinCashPct:              0.15,
		MaxCryptoPct:            0.25,
		MaxDailyTrades:          3,
		MinHoldHours:            24,
		DefaultStopLossPct:      0.08,
		DefaultTakeProfitPct:    0.18,
		TrailingStopActivatePct: 0.12,
		TrailingStopDrawdownPct: 0.06,
		MaxDrawdownCircuitPct:   0.10,
		WeeklyLossCircuitPct:    0.06,
		DecisionCooldownHours:   4.0,
		AllowPitches:            true,
		ProactiveEnabled:        true,
		ProactiveChannels:       []string{"10001"},
		ProactiveQuietStartHour: 23,
		ProactiveQuietEndHour:   9,
		ProactiveMinGapHours:    1,
	}
}

func newTestService(t *testing.T, hub *infer.Hub, mkt *mockMarket, cfg config.TradingConfig) (*Service, *store.Store) {
	t.Helper()
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	svc := NewService(st, hub, mkt, cfg, market.ShanghaiLocation(), "口吻轻松口语", fontPath, nil)
	svc.proactiveStagger = -1
	t.Cleanup(svc.Close)
	return svc, st
}

func TestTokenLedgerMultiMarketAndTPlusOne(t *testing.T) {
	ctx := context.Background()
	mkt := newMockMarket()
	mkt.setQuote("sh600519", "贵州茅台", 1500.0, 1.2)
	mkt.setQuote("sh510300", "沪深300ETF", 4.0, 0.5)
	mkt.setQuote("usNVDA", "英伟达", 140.0, 2.0)
	mkt.setQuote("crypto:BTC", "BTC/USDT", 95000.0, 1.5)
	mkt.setQuote("em:101.GC00Y", "现货黄金", 2650.0, 0.3)

	cfg := defaultTestTradingConfig()
	cfg.MaxDailyTrades = 10
	svc, st := newTestService(t, nil, mkt, cfg)

	// Thursday 10:15 Shanghai (CN open), and Thursday 10:15 NY (US open)
	cnOpen := time.Date(2026, 12, 17, 10, 15, 0, 0, market.ShanghaiLocation())
	usOpen := time.Date(2026, 12, 17, 10, 15, 0, 0, market.NewYorkLocation())

	acct, err := svc.EnsureAccount(ctx, cnOpen)
	if err != nil || acct.InitialTokens != 100_000_000 || acct.CashTokens != 100_000_000 {
		t.Fatalf("unexpected initial Token account: %+v err=%v", acct, err)
	}

	// 1. Buy 1 lot (100 shares) of Moutai = 150,000 CNY = 15,000,000 Token (within 20% order cap!)
	positions, _ := st.ListTradingPositions(ctx)
	resCN, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "sh600519", Snapshot: mkt.quotes["sh600519"], FXToCNY: 1.0,
		TargetTokens: 16_000_000, OrderType: "market", Thesis: "消费龙头回踩均线", TriggerSource: "llm",
	}, cnOpen)
	if err != nil {
		t.Fatalf("CN buy failed: %v", err)
	}
	if resCN.Order.Qty != 100 || resCN.Position.SellableQty != 0 || resCN.Position.BoughtTodayQty != 100 {
		t.Fatalf("expected 100 shares T+1 locked, got qty=%v sellable=%v boughtToday=%v", resCN.Order.Qty, resCN.Position.SellableQty, resCN.Position.BoughtTodayQty)
	}

	// Attempt same-day sell -> MUST be blocked by T+1 risk check.
	if _, err := svc.executeSellLocked(ctx, acct, cfg, sellRequest{
		Symbol: "sh600519", Snapshot: mkt.quotes["sh600519"], FXToCNY: 1.0, SellRatio: 1.0, TriggerSource: "llm",
	}, cnOpen.Add(30*time.Minute)); err == nil || !strings.Contains(err.Error(), "T+1") {
		t.Fatalf("expected T+1 block on same-day CN sell, got err=%v", err)
	}

	// Next trading day (Friday 10:15 Shanghai): T+1 unlocks and sell succeeds with realized profit!
	mkt.setQuote("sh600519", "贵州茅台", 1620.0, 2.0)
	nextDay := time.Date(2026, 12, 18, 10, 30, 0, 0, market.ShanghaiLocation())
	sellRes, err := svc.executeSellLocked(ctx, acct, cfg, sellRequest{
		Symbol: "sh600519", Snapshot: mkt.quotes["sh600519"], FXToCNY: 1.0, SellRatio: 1.0, TriggerSource: "llm", Reason: "波段止盈",
	}, nextDay)
	if err != nil {
		t.Fatalf("next-day CN sell failed: %v", err)
	}
	if sellRes.Order.RealizedPnL <= 0 || acct.WinTrades != 1 || sellRes.Position != nil {
		t.Fatalf("expected profitable close, got pnl=%v wins=%d pos=%v", sellRes.Order.RealizedPnL, acct.WinTrades, sellRes.Position)
	}

	// 2. Buy US stock (USD -> CNY -> Token conversion) + Crypto (24/7 fractional) + Commodity (Gold)
	positions, _ = st.ListTradingPositions(ctx)
	resUS, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "usNVDA", Snapshot: mkt.quotes["usNVDA"], FXToCNY: 7.20,
		TargetTokens: 15_000_000, OrderType: "market", Thesis: "AI算力趋势强劲", TriggerSource: "llm",
	}, usOpen)
	if err != nil || resUS.Order.Qty <= 0 || resUS.Position.Currency != "USD" {
		t.Fatalf("US buy failed: res=%+v err=%v", resUS, err)
	}
	positions, _ = st.ListTradingPositions(ctx)
	resBTC, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "crypto:BTC", Snapshot: mkt.quotes["crypto:BTC"], FXToCNY: 7.20,
		TargetTokens: 10_000_000, OrderType: "market", Thesis: "比特币突破区间", TriggerSource: "llm",
	}, usOpen)
	if err != nil || resBTC.Order.Qty <= 0 || resBTC.Position.Market != "crypto" {
		t.Fatalf("crypto buy failed: res=%+v err=%v", resBTC, err)
	}
	positions, _ = st.ListTradingPositions(ctx)
	resGold, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "em:101.GC00Y", Snapshot: mkt.quotes["em:101.GC00Y"], FXToCNY: 7.20,
		TargetTokens: 8_000_000, OrderType: "market", Thesis: "黄金对冲宏观波动", TriggerSource: "llm",
	}, usOpen)
	if err != nil || resGold.Position.Market != "commodity" {
		t.Fatalf("commodity buy failed: res=%+v err=%v", resGold, err)
	}

	// Lock-free holding keywords must contain held names & codes.
	svc.rebuildHoldingKeywords(ctx)
	kws := svc.HoldingKeywords()
	for _, want := range []string{"英伟达", "nvda", "btc", "现货黄金"} {
		if !slices.Contains(kws, want) {
			t.Fatalf("expected holding keyword %q in %v", want, kws)
		}
	}
}

func TestHardRiskGuardrailsAndCircuitBreaker(t *testing.T) {
	ctx := context.Background()
	mkt := newMockMarket()
	mkt.setQuote("sh000001", "上证指数", 3300, 0.5)
	mkt.setQuote("sh600111", "*ST风险股", 5.0, 1.0)
	mkt.setQuote("sz002594", "比亚迪", 280.0, 10.0) // limit-up locked
	mkt.setQuote("crypto:BTC", "BTC/USDT", 95000, 1.0)
	mkt.setQuote("usNVDA", "英伟达", 140.0, 0.5)

	cfg := defaultTestTradingConfig()
	svc, st := newTestService(t, nil, mkt, cfg)
	cnOpen := time.Date(2026, 12, 17, 10, 15, 0, 0, market.ShanghaiLocation())
	acct, _ := svc.EnsureAccount(ctx, cnOpen)
	positions, _ := st.ListTradingPositions(ctx)

	// Pure index rejected
	if _, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "sh000001", Snapshot: mkt.quotes["sh000001"], FXToCNY: 1, TargetTokens: 5_000_000, TriggerSource: "llm",
	}, cnOpen); err == nil || !strings.Contains(err.Error(), "pure index") {
		t.Fatalf("expected pure index rejection, got %v", err)
	}
	// ST stock rejected
	if _, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "sh600111", Snapshot: mkt.quotes["sh600111"], FXToCNY: 1, TargetTokens: 5_000_000, TriggerSource: "llm",
	}, cnOpen); err == nil || !strings.Contains(err.Error(), "ST") {
		t.Fatalf("expected ST rejection, got %v", err)
	}
	// CN limit-up rejected
	if _, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "sz002594", Snapshot: mkt.quotes["sz002594"], FXToCNY: 1, TargetTokens: 5_000_000, TriggerSource: "llm",
	}, cnOpen); err == nil || !strings.Contains(err.Error(), "limit-up") {
		t.Fatalf("expected limit-up rejection, got %v", err)
	}
	// Closed US market rejects market buy during Shanghai morning
	if _, err := svc.executeBuyLocked(ctx, acct, positions, cfg, buyRequest{
		Symbol: "usNVDA", Snapshot: mkt.quotes["usNVDA"], FXToCNY: 7.2, TargetTokens: 5_000_000, OrderType: "market", TriggerSource: "llm",
	}, cnOpen); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected closed US market rejection, got %v", err)
	}
	// Drawdown >= 10% triggers 48h circuit breaker blocking new buys
	acct.CashTokens = 88_000_000 // 12% drawdown from 100M peak
	if !svc.evaluateCircuitBreakerLocked(ctx, acct, nil, cfg, cnOpen) {
		t.Fatalf("expected circuit breaker to engage at 12%% drawdown")
	}
	if _, err := svc.executeBuyLocked(ctx, acct, nil, cfg, buyRequest{
		Symbol: "crypto:BTC", Snapshot: mkt.quotes["crypto:BTC"], FXToCNY: 7.2, TargetTokens: 5_000_000, TriggerSource: "llm",
	}, cnOpen); err == nil || !strings.Contains(err.Error(), "circuit breaker") {
		t.Fatalf("expected circuit breaker to block new buy, got %v", err)
	}
}

func TestSentinelLimitMatchStopLossAndTrailingStop(t *testing.T) {
	ctx := context.Background()
	mkt := newMockMarket()
	mkt.setQuote("crypto:BTC", "BTC/USDT", 100000.0, 0.0)
	mkt.setQuote("crypto:ETH", "ETH/USDT", 3000.0, 0.0)

	cfg := defaultTestTradingConfig()
	svc, st := newTestService(t, nil, mkt, cfg)
	now := time.Date(2026, 12, 17, 14, 0, 0, 0, market.ShanghaiLocation())
	acct, _ := svc.EnsureAccount(ctx, now)

	// Place a limit buy for ETH at 2900 (above-market currently 3000 -> pending)
	if _, err := svc.executeBuyLocked(ctx, acct, nil, cfg, buyRequest{
		Symbol: "crypto:ETH", Snapshot: mkt.quotes["crypto:ETH"], FXToCNY: 7.2,
		TargetTokens: 10_000_000, OrderType: "limit", LimitPrice: 2900.0, TriggerSource: "llm", Thesis: "回调低吸",
	}, now); err != nil {
		t.Fatalf("limit buy failed: %v", err)
	}
	// Open BTC at 100,000 with 8% stop-loss (92,000) and trailing stop (activate +12% -> 112k, pullback 6%)
	if _, err := svc.executeBuyLocked(ctx, acct, nil, cfg, buyRequest{
		Symbol: "crypto:BTC", Snapshot: mkt.quotes["crypto:BTC"], FXToCNY: 7.2,
		TargetTokens: 12_000_000, OrderType: "market", StopLossPct: 0.08, TakeProfitPct: 0.35, TrailingStopPct: 0.06, TriggerSource: "llm",
	}, now); err != nil {
		t.Fatalf("BTC buy failed: %v", err)
	}

	// Step 1: ETH drops to 2850 (matches limit buy!), BTC rallies to 115,000 (activates trailing stop!)
	mkt.setQuote("crypto:ETH", "ETH/USDT", 2850.0, -5.0)
	mkt.setQuote("crypto:BTC", "BTC/USDT", 115000.0, 15.0)
	pos, _ := st.ListTradingPositions(ctx)
	pend, _ := st.ListTradingOrders(ctx, "pending", 10)
	evs, _, _, _ := svc.runSentinelLocked(ctx, acct, pos, pend, cfg, now.Add(10*time.Minute))
	if len(evs) != 1 || evs[0].Order.Symbol != "crypto:ETH" || evs[0].Order.Side != "buy" {
		t.Fatalf("expected ETH limit order to fill, got %+v", evs)
	}
	btcPos, _ := st.GetTradingPosition(ctx, "crypto:BTC")
	if btcPos == nil || !btcPos.TrailingActive || math.Abs(btcPos.HighWaterPrice-115000) > 1 {
		t.Fatalf("expected BTC trailing stop active at 115000 high, got %+v", btcPos)
	}

	// Step 2: BTC pulls back 7% from 115,000 to 106,950 -> triggers trailing stop automatically!
	// ETH crashes -13% from 2850 fill to 2470 -> triggers hard stop-loss (-12% default for crypto) automatically!
	mkt.setQuote("crypto:BTC", "BTC/USDT", 106950.0, -7.0)
	mkt.setQuote("crypto:ETH", "ETH/USDT", 2470.0, -13.0)
	pos, _ = st.ListTradingPositions(ctx)
	evs2, _, _, _ := svc.runSentinelLocked(ctx, acct, pos, nil, cfg, now.Add(20*time.Minute))
	if len(evs2) != 2 {
		t.Fatalf("expected 2 automatic protective exits (trailing_stop + stop_loss), got %d", len(evs2))
	}
	sources := []string{evs2[0].Order.TriggerSource, evs2[1].Order.TriggerSource}
	if !slices.Contains(sources, "trailing_stop") || !slices.Contains(sources, "stop_loss") {
		t.Fatalf("unexpected trigger sources: %v", sources)
	}
}

func TestAutonomousDecisionLoopIsolationWhitelistAndPNGs(t *testing.T) {
	ctx := context.Background()
	callNum := 0
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callNum++
		w.Header().Set("Content-Type", "application/json")
		if callNum == 1 {
			// Round 1: autonomous LLM requests F10 fundamentals before committing to a buy!
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": "mock-trader",
				"choices": []map[string]any{{
					"finish_reason": "tool_calls",
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"id":   "call_1",
							"type": "function",
							"function": map[string]any{
								"name":      "research_fundamentals",
								"arguments": `{"symbol":"usNVDA"}`,
							},
						}},
					},
				}},
			})
			return
		}
		// Round 2: returns structured autonomous decision JSON (buy BTC + reject pitch #2)
		decisionJSON := `{"market_view":"加密与科技多头共振","mood":"刚开第一枪有点期待","diary":"扫了一圈盘面先拿1500万Token轻仓试探BTC，稳扎稳打。","actions":[{"op":"buy","symbol":"crypto:BTC","target_weight_pct":15,"stop_loss_pct":10,"take_profit_pct":25,"thesis":"放量突破前期整理平台","invalidation":"跌破均线失守","confidence":0.82},{"op":"reject_pitch","symbol":"usTSLA","note":"短期波动偏大先观望"}]}`
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "mock-trader",
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{
					"role":    "assistant",
					"content": decisionJSON,
				},
			}},
		})
	}))
	defer llmSrv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: llmSrv.URL, APIKey: "k", Model: "mock-trader", TimeoutSec: 10},
	})
	mkt := newMockMarket()
	mkt.setQuote("crypto:BTC", "BTC/USDT", 95000.0, 3.2)
	mkt.setQuote("usNVDA", "英伟达", 140.0, 2.5)
	mkt.setQuote("usTSLA", "特斯拉", 350.0, -1.2)
	mkt.setQuote("sh000300", "沪深300", 3950.0, 0.8)
	mkt.setQuote("us.INX", "标普500", 6050.0, 0.4)

	cfg := defaultTestTradingConfig()
	cfg.ProactiveChannels = []string{"10001"} // ONLY group 10001 whitelisted!
	svc, st := newTestService(t, hub, mkt, cfg)
	disp := &recDispatcher{}
	svc.SetHooks(disp, nil)

	chWhite := model.ChannelID("onebot:999:group:10001")
	chQuiet := model.ChannelID("onebot:999:group:20002")
	_, _ = st.EnsureChannel(ctx, chWhite)
	_, _ = st.EnsureChannel(ctx, chQuiet)

	// Record channel-scoped pitches in two different groups
	if _, err := svc.RecordPitch(ctx, chWhite, "u1", "阿强", "crypto:BTC", "大饼要起飞"); err != nil {
		t.Fatalf("RecordPitch BTC: %v", err)
	}
	if _, err := svc.RecordPitch(ctx, chQuiet, "u2", "小红", "usTSLA", "特斯拉冲冲冲"); err != nil {
		t.Fatalf("RecordPitch TSLA: %v", err)
	}

	// Verify strict channel isolation in [Portfolio] snapshot!
	snapWhite := svc.SnapshotForChannel(ctx, chWhite, time.Now())
	snapQuiet := svc.SnapshotForChannel(ctx, chQuiet, time.Now())
	if !strings.Contains(snapWhite, "阿强") || strings.Contains(snapWhite, "小红") {
		t.Fatalf("channel isolation broken in chWhite snapshot:\n%s", snapWhite)
	}
	if !strings.Contains(snapQuiet, "小红") || strings.Contains(snapQuiet, "阿强") {
		t.Fatalf("channel isolation broken in chQuiet snapshot:\n%s", snapQuiet)
	}

	// Dry-run first: must NOT mutate cash or open positions!
	callNum = 0
	dryRes, err := svc.TriggerDecisionNow(ctx, true)
	if err != nil || !dryRes.DryRun || dryRes.ResearchStep != 1 || len(dryRes.Executed) != 1 {
		t.Fatalf("dry-run decision failed: res=%+v err=%v", dryRes, err)
	}
	acctAfterDry, _ := st.GetTradingAccount(ctx)
	if acctAfterDry.CashTokens != 100_000_000 {
		t.Fatalf("dry-run mutated cash: %v", acctAfterDry.CashTokens)
	}

	// Real autonomous decision execution!
	callNum = 0
	realRes, err := svc.TriggerDecisionNow(ctx, false)
	if err != nil || realRes.DryRun || realRes.ResearchStep != 1 || len(realRes.Executed) < 2 {
		t.Fatalf("real decision failed: res=%+v err=%v", realRes, err)
	}
	btcPos, _ := st.GetTradingPosition(ctx, "crypto:BTC")
	if btcPos == nil || btcPos.Qty <= 0 || btcPos.PitchID == 0 {
		t.Fatalf("expected BTC position linked to pitch, got %+v", btcPos)
	}

	// Verify proactive trade alert fires ONLY to whitelisted group 10001 (never 20002)!
	acctNow, _ := st.GetTradingAccount(ctx)
	daytime := time.Date(2026, 12, 17, 15, 0, 0, 0, market.ShanghaiLocation())
	svc.maybeDispatchProactiveTrade(ctx, acctNow, realRes.Significant, daytime)
	evs := disp.snapshot()
	if len(evs) != 1 || evs[0].ChannelID != chWhite || evs[0].Kind != "trading" {
		t.Fatalf("expected exactly 1 proactive event to whitelisted chWhite, got %+v", evs)
	}

	// Record 2 days of NAV history and verify all 3 SVG->PNG visual cards decode cleanly!
	_ = st.UpsertTradingNav(ctx, model.TradingNavPoint{DayKey: "2026-12-16", NavTokens: 100_000_000, CashTokens: 100_000_000, BenchCN: 3900, BenchUS: 6000, BenchBTC: 92000})
	_ = st.UpsertTradingNav(ctx, model.TradingNavPoint{DayKey: "2026-12-17", NavTokens: 103_200_000, CashTokens: 85_000_000, EquityTokens: 18_200_000, ReturnPct: 3.2, BenchCN: 3950, BenchUS: 6050, BenchBTC: 95000})

	for name, render := range map[string]func() ([]byte, error){
		"card":    func() ([]byte, error) { return svc.RenderPortfolioCardPNG(ctx) },
		"curve":   func() ([]byte, error) { return svc.RenderEquityCurvePNG(ctx) },
		"receipt": func() ([]byte, error) { return svc.RenderTradeReceiptPNG(ctx, 0) },
	} {
		raw, rerr := render()
		if rerr != nil {
			t.Fatalf("render %s PNG failed: %v", name, rerr)
		}
		img, derr := png.Decode(bytes.NewReader(raw))
		if derr != nil || img.Bounds().Dx() < 800 || img.Bounds().Dy() < 350 {
			t.Fatalf("invalid %s PNG: bounds=%v err=%v", name, img.Bounds(), derr)
		}
	}
}

func TestQuantClientIntegrationAndPNGs(t *testing.T) {
	ctx := context.Background()
	qsrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-test-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/signals":
			_ = json.NewEncoder(w).Encode(QuantSignalsResp{
				AsOfDate:    "2026-12-17",
				RiskOverlay: QuantRiskOverlay{ProjectedVolPct: 14.2, VolScale: 1.0, GrossWeightPct: 68.0},
				CombinedTargets: map[string]QuantTargetSpec{
					"usQQQ":    {Weight: 0.22, SLPct: 0.07, Strategies: []string{"dual_momentum", "turtle_atr"}, Market: "us", LastClose: 638.9},
					"sh511010": {Weight: 0.20, SLPct: 0.05, Strategies: []string{"all_weather_rp"}, Market: "cn", LastClose: 142.1},
				},
			})
		case "/v1/overview":
			_ = json.NewEncoder(w).Encode(QuantOverviewResp{
				Model: "gemini-4-neon-high",
				Strategies: []QuantStrategyInfo{
					{ID: "dual_momentum", Name: "跨市场双动量", Family: "dual_momentum", Status: "active", AllocWeight: 0.55, FullSharpe: 1.12, FullCagr: 14.5, FullMaxDD: 10.2, OOSSharpe: 0.85},
					{ID: "all_weather_rp", Name: "全天候风险平价", Family: "risk_parity", Status: "shadow", AllocWeight: 0.45, FullSharpe: 0.91, FullCagr: 8.4, FullMaxDD: 6.1, OOSSharpe: 0.72},
				},
				RecentJobs: []QuantJobInfo{{JobID: "job-1", Trigger: "autonomous", Action: "EXPLORE_NEW_ALPHA", Model: "gemini-4-neon-high", Status: "verified_pass", TargetSlug: "dual_momentum", CreatedAt: "2026-12-17T08:45:00Z"}},
			})
		case "/v1/strategies/dual_momentum/report":
			_ = json.NewEncoder(w).Encode(QuantStrategyInfo{
				ID: "dual_momentum", Name: "跨市场双动量", Family: "dual_momentum", Status: "active",
				Verdict: QuantVerdict{
					TrainCutoffDate: "2025-12-17", Passed: true, LookaheadOK: true,
					FullMetrics:     QuantMetrics{StartDate: "2022-04-01", EndDate: "2026-12-17", TotalReturnPct: 62.5, CagrPct: 14.5, Sharpe: 1.12, Sortino: 1.45, Calmar: 1.42, MaxDrawdownPct: 10.2, TotalTrades: 48, WinRatePct: 58.3, ProfitFactor: 1.92, BenchReturnPct: 24.0},
					OOSMetrics:      QuantMetrics{TotalReturnPct: 12.1, CagrPct: 12.1, Sharpe: 0.85, MaxDrawdownPct: 6.4, BenchReturnPct: -5.2},
					Stress2xMetrics: QuantMetrics{CagrPct: 11.2, Sharpe: 0.94},
					Curve: []QuantCurvePoint{
						{Date: "2022-04-01", NavPct: 0, BenchPct: 0},
						{Date: "2024-06-01", NavPct: 28.4, BenchPct: 18.0},
						{Date: "2025-12-17", NavPct: 45.0, BenchPct: 30.5},
						{Date: "2026-12-17", NavPct: 62.5, BenchPct: 24.0},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer qsrv.Close()

	cfg := defaultTestTradingConfig()
	cfg.QuantEngineURL = qsrv.URL
	cfg.QuantEngineToken = "secret-test-tok"
	svc, _ := newTestService(t, nil, newMockMarket(), cfg)

	if !svc.QuantConfigured() {
		t.Fatal("expected QuantConfigured=true")
	}
	sig, err := svc.quantClient().FetchSignals(ctx, 100_000_000, 1.0, 0.0, 0.16)
	if err != nil || len(sig.CombinedTargets) != 2 {
		t.Fatalf("FetchSignals failed: sig=%+v err=%v", sig, err)
	}
	sec := formatQuantBriefSection(sig, nil, 100_000_000, 100, 0.80)
	if !strings.Contains(sec, "usQQQ") || !strings.Contains(sec, "dual_momentum+turtle_atr") {
		t.Fatalf("unexpected quant brief section:\n%s", sec)
	}
	sumTxt, err := svc.QuantStrategiesSummary(ctx)
	if err != nil || !strings.Contains(sumTxt, "跨市场双动量") {
		t.Fatalf("QuantStrategiesSummary failed: %v\n%s", err, sumTxt)
	}
	for name, render := range map[string]func() ([]byte, error){
		"strategies": func() ([]byte, error) { return svc.RenderQuantStrategiesPNG(ctx) },
		"backtest":   func() ([]byte, error) { return svc.RenderBacktestTearSheetPNG(ctx, "dual_momentum") },
	} {
		raw, rerr := render()
		if rerr != nil {
			t.Fatalf("render %s PNG failed: %v", name, rerr)
		}
		img, derr := png.Decode(bytes.NewReader(raw))
		if derr != nil || img.Bounds().Dx() < 800 || img.Bounds().Dy() < 300 {
			t.Fatalf("invalid %s PNG: bounds=%v err=%v", name, img.Bounds(), derr)
		}
	}
}

func TestCommitTradingFillAtomicRollback(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	now := time.Now()
	acct := &model.TradingAccount{
		InitialTokens: 100_000_000, CashTokens: 100_000_000, TokensPerCNY: 100,
		PeakNavTokens: 100_000_000, LastNavTokens: 100_000_000, StartedAt: now, UpdatedAt: now,
	}
	if err := st.SaveTradingAccount(ctx, acct); err != nil {
		t.Fatalf("SaveTradingAccount: %v", err)
	}
	// Cancel context to force transaction rollback and verify no partial state is written.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	nextAcct := *acct
	nextAcct.CashTokens = 90_000_000
	err = st.CommitTradingFill(cctx, store.TradingFillCommit{
		Account: &nextAcct,
		UpsertPosition: &model.TradingPosition{
			Symbol: "crypto:BTC", Name: "BTC", Market: "crypto", Currency: "USD",
			Qty: 1, SellableQty: 1, AvgCostLocal: 100000, AvgFXToCNY: 7.25, AvgCostTokens: 10_000_000,
			OpenedAt: now, UpdatedAt: now,
		},
		Order: &model.TradingOrder{
			Symbol: "crypto:BTC", Name: "BTC", Market: "crypto", Currency: "USD",
			Side: "buy", OrderType: "market", Qty: 1, FillPrice: 100000, Status: "filled", CreatedAt: now, FilledAt: now,
		},
		Now: now,
	})
	if err == nil {
		t.Fatal("expected CommitTradingFill error on canceled ctx")
	}
	afterAcct, _ := st.GetTradingAccount(ctx)
	if afterAcct.CashTokens != 100_000_000 {
		t.Fatalf("expected rolled-back cash=100M, got %v", afterAcct.CashTokens)
	}
	if pos, _ := st.GetTradingPosition(ctx, "crypto:BTC"); pos != nil {
		t.Fatalf("expected no leaked position after rollback, got %+v", pos)
	}
}

type strictMockMarket struct {
	*mockMarket
	fxLive bool
}

func (m *strictMockMarket) RateToCNYStrict(_ context.Context, currency string) (float64, bool) {
	cur := strings.ToUpper(strings.TrimSpace(currency))
	if cur == "" || cur == "CNY" || cur == "CNH" {
		return 1.0, true
	}
	if !m.fxLive {
		return 7.25, false
	}
	return m.mockMarket.RateToCNY(context.Background(), cur), true
}

func TestPartialLimitSellOrphanCleanupAndDeferredProactive(t *testing.T) {
	ctx := context.Background()
	mkt := newMockMarket()
	mkt.setQuote("crypto:BTC", "BTC/USDT", 100000.0, 1.0)
	cfg := defaultTestTradingConfig()
	cfg.MinHoldHours = 24
	svc, st := newTestService(t, nil, mkt, cfg)
	disp := &recDispatcher{}
	svc.SetHooks(disp, nil)
	chWhite := model.ChannelID("onebot:999:group:10001")
	_, _ = st.EnsureChannel(ctx, chWhite)

	now := time.Date(2026, 12, 17, 14, 0, 0, 0, market.ShanghaiLocation())
	acct, _ := svc.EnsureAccount(ctx, now)

	// Buy 10M BTC at 100,000 -> ~0.13875 BTC
	resBuy, err := svc.executeBuyLocked(ctx, acct, nil, cfg, buyRequest{
		Symbol: "crypto:BTC", Snapshot: mkt.quotes["crypto:BTC"], FXToCNY: 7.2,
		TargetTokens: 10_000_000, OrderType: "market", TriggerSource: "llm",
	}, now)
	if err != nil {
		t.Fatalf("buy BTC: %v", err)
	}
	origQty := resBuy.Position.Qty

	// Place a take-profit limit_sell for 40% at 112,000 (+12% -> allowed even inside 24h min-hold cooldown!)
	limRes, err := svc.executeSellLocked(ctx, acct, cfg, sellRequest{
		Symbol: "crypto:BTC", Snapshot: mkt.quotes["crypto:BTC"], FXToCNY: 7.2,
		SellRatio: 0.40, OrderType: "limit", LimitPrice: 112000.0, TriggerSource: "llm", Reason: "部分止盈",
	}, now.Add(time.Hour))
	if err != nil || limRes.Order.Status != "pending" {
		t.Fatalf("expected partial limit_sell to succeed during cooldown at +12%% limit, got res=%+v err=%v", limRes, err)
	}
	wantSellQty := limRes.Order.Qty

	// Price reaches 112,500 -> sentinel fills ONLY wantSellQty (40%), leaving ~60% open!
	mkt.setQuote("crypto:BTC", "BTC/USDT", 112500.0, 2.0)
	pos, _ := st.ListTradingPositions(ctx)
	pend, _ := st.ListTradingOrders(ctx, "pending", 10)
	evs, _, _, _ := svc.runSentinelLocked(ctx, acct, pos, pend, cfg, now.Add(2*time.Hour))
	if len(evs) != 1 || evs[0].Order.Side != "sell" {
		t.Fatalf("expected 1 limit_sell fill, got %+v", evs)
	}
	if math.Abs(evs[0].Order.Qty-wantSellQty) > 1e-5 {
		t.Fatalf("limit_sell filled qty=%v, want %v (origQty=%v)", evs[0].Order.Qty, wantSellQty, origQty)
	}
	remPos, _ := st.GetTradingPosition(ctx, "crypto:BTC")
	if remPos == nil || math.Abs(remPos.Qty-(origQty-wantSellQty)) > 1e-5 {
		t.Fatalf("expected remaining 60%% BTC position, got %+v", remPos)
	}
	if journals, _ := st.ListTradingJournal(ctx, 5); len(journals) == 0 || journals[0].Kind != "limit_match" {
		t.Fatalf("expected limit_match journal entry, got %+v", journals)
	}

	// Adjust stop-loss upward cleanly
	adjPos, line, err := svc.adjustStopsLocked(ctx, "crypto:BTC", 112500.0, 105000.0, 130000.0, 0, 0, "跌破105k")
	if err != nil || adjPos.StopLossPrice != 105000.0 || adjPos.TakeProfitPrice != 130000.0 || line == "" {
		t.Fatalf("adjustStopsLocked failed: pos=%+v line=%q err=%v", adjPos, line, err)
	}

	// Orphaned limit_sell for closed symbol must be auto-cancelled by sentinel.
	_ = st.AddTradingOrder(ctx, &model.TradingOrder{
		Symbol: "crypto:ETH", Name: "ETH/USDT", Market: "crypto", Currency: "USD",
		Side: "sell", OrderType: "limit", Qty: 1, LimitPrice: 4000, Status: "pending",
		ExpiresAt: now.Add(48 * time.Hour), CreatedAt: now,
	})
	pos, _ = st.ListTradingPositions(ctx)
	pend, _ = st.ListTradingOrders(ctx, "pending", 10)
	svc.runSentinelLocked(ctx, acct, pos, pend, cfg, now.Add(3*time.Hour))
	if stillPend, _ := st.ListTradingOrders(ctx, "pending", 10); len(stillPend) != 0 {
		t.Fatalf("expected orphaned limit_sell to be cancelled, still pending: %+v", stillPend)
	}

	// Quiet-hour proactive trade alert (23:15 CST) must be deferred and flushed at 09:05 CST next morning.
	night := time.Date(2026, 12, 17, 23, 15, 0, 0, market.ShanghaiLocation())
	svc.maybeDispatchProactiveTrade(ctx, acct, []tradeExecResult{{SummaryLine: "买入 英伟达(usNVDA) 1500万 Token"}}, night)
	if len(disp.snapshot()) != 0 || len(svc.pendingProactive) != 1 {
		t.Fatalf("expected quiet-hour alert to defer, events=%d pending=%v", len(disp.snapshot()), svc.pendingProactive)
	}
	morning := time.Date(2026, 12, 18, 9, 5, 0, 0, market.ShanghaiLocation())
	svc.flushDeferredProactiveLocked(ctx, acct, morning)
	if evs := disp.snapshot(); len(evs) != 1 || !strings.Contains(evs[0].Prompt, "usNVDA") {
		t.Fatalf("expected morning flush of deferred US trade alert, got %+v", evs)
	}
}

func TestTargetWeightDeltaAndFXSafety(t *testing.T) {
	ctx := context.Background()
	baseMkt := newMockMarket()
	baseMkt.fx["USD"] = 6.71
	baseMkt.setQuote("sh511010", "国债ETF", 142.0, 0.1)
	baseMkt.setQuote("usNVDA", "英伟达", 140.0, 9.0)
	baseMkt.setQuote("crypto:BTC", "BTC/USDT", 47000.0, 2.0)
	mkt := &strictMockMarket{mockMarket: baseMkt, fxLive: true}

	// LLM asks to bring sh511010 to target_weight_pct=17% when already holding ~11.36% -> must ONLY buy ~5.64% delta!
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "mock-trader",
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{
					"role":    "assistant",
					"content": `{"market_view":"稳健加仓","mood":"平稳","diary":"把国债加到17%防守","actions":[{"op":"limit_buy","symbol":"sh511010","target_weight_pct":17,"limit_price":142.05,"stop_loss_pct":5,"take_profit_pct":12,"thesis":"加仓至17%"}]}`,
				},
			}},
		})
	}))
	defer llmSrv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: llmSrv.URL, APIKey: "k", Model: "mock-trader", TimeoutSec: 10},
	})
	cfg := defaultTestTradingConfig()
	svc, st := newTestService(t, hub, baseMkt, cfg)
	svc.mkt = mkt

	now := time.Date(2026, 12, 18, 10, 15, 0, 0, market.ShanghaiLocation())
	acct, _ := svc.EnsureAccount(ctx, now)
	// Seed existing 800 shares of sh511010 (~11.36M Token = 11.36%)
	if _, err := svc.executeBuyLocked(ctx, acct, nil, cfg, buyRequest{
		Symbol: "sh511010", Snapshot: baseMkt.quotes["sh511010"], FXToCNY: 1.0,
		TargetTokens: 11_400_000, OrderType: "market", TriggerSource: "llm",
	}, now); err != nil {
		t.Fatalf("seed sh511010: %v", err)
	}
	// Run decision: should place limit_buy for ONLY ~400 shares (~5.68M), NOT ~900 shares (12.78M)!
	res, err := svc.runAutonomousDecisionLocked(ctx, acct, cfg, "manual:test", "", nil, now.Add(time.Minute))
	if err != nil || len(res.Executed) != 1 {
		t.Fatalf("decision failed: res=%+v err=%v", res, err)
	}
	pend, _ := st.ListTradingOrders(ctx, "pending", 5)
	if len(pend) != 1 || pend[0].Qty < 300 || pend[0].Qty > 500 {
		t.Fatalf("expected incremental delta buy ~400 shares (not +17%% full weight), got %+v", pend)
	}

	// Verify normalizePctFrac(1.0) == 0.01 (1%), not 1.0 (100%)
	if got := normalizePctFrac(1.0, 0.12); math.Abs(got-0.01) > 1e-9 {
		t.Fatalf("normalizePctFrac(1.0) = %v, want 0.01", got)
	}

	// Seed USD position with live FX=6.71, then simulate FX outage (fxLive=false returning 7.25):
	// recordDailyNavLocked MUST NOT overwrite LastFXToCNY with fallback 7.25!
	if _, err := svc.executeBuyLocked(ctx, acct, nil, cfg, buyRequest{
		Symbol: "crypto:BTC", Snapshot: baseMkt.quotes["crypto:BTC"], FXToCNY: 6.71,
		TargetTokens: 10_000_000, OrderType: "market", TriggerSource: "llm",
	}, now); err != nil {
		t.Fatalf("seed BTC: %v", err)
	}
	mkt.fxLive = false
	positions, _ := st.ListTradingPositions(ctx)
	svc.recordDailyNavLocked(ctx, acct, positions, "2026-12-18", now.Add(6*time.Hour))
	btcAfter, _ := st.GetTradingPosition(ctx, "crypto:BTC")
	if btcAfter == nil || math.Abs(btcAfter.LastFXToCNY-6.71) > 1e-6 {
		t.Fatalf("FX outage corrupted persisted LastFXToCNY: got %v, want 6.71", btcAfter.LastFXToCNY)
	}

	// Recently opened position (<3h) with high daily ChangePct (+9%) but 0% entry PnL must NOT trigger emergency review.
	baseMkt.setQuote("crypto:BTC", "BTC/USDT", 47050.0, 9.0)
	positions, _ = st.ListTradingPositions(ctx)
	_, emergSym, _, _ := svc.runSentinelLocked(ctx, acct, positions, nil, cfg, now.Add(30*time.Minute))
	if emergSym != "" {
		t.Fatalf("expected no false emergency review right after opening, got emergSym=%q", emergSym)
	}
}
