package cron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

type captureDisp struct {
	events []model.SystemTriggerEvent
}

func (c *captureDisp) DispatchSystem(ev model.SystemTriggerEvent) {
	c.events = append(c.events, ev)
}

func TestSchedulerValidationAndDispatch(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	disp := &captureDisp{}
	sc := NewScheduler(st, nil, disp, time.UTC, 2, 5, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")

	// Reject cron expression with <5m interval (* * * * *).
	if _, err := sc.CreateSchedule(ctx, ch, "u1", "cron", "* * * * *", "", "spam"); err == nil {
		t.Fatal("expected <5m cron interval to be rejected")
	}

	// Accept valid 10-minute cron.
	if _, err := sc.CreateSchedule(ctx, ch, "u1", "cron", "*/10 * * * *", "", "check status"); err != nil {
		t.Fatalf("expected */10 cron to succeed: %v", err)
	}

	// Accept one-shot due soon and verify tick dispatches SystemTriggerEvent (never transport).
	one, err := sc.CreateSchedule(ctx, ch, "u1", "once", "", "1s", "remind me")
	if err != nil {
		t.Fatalf("create once: %v", err)
	}
	// Exceeding maxPerChannel=2 must fail.
	if _, err := sc.CreateSchedule(ctx, ch, "u1", "once", "", "1h", "third"); err == nil {
		t.Fatal("expected maxPerChannel limit to reject 3rd schedule")
	}

	sc.tick(ctx, one.NextRunAt.Add(time.Second))
	if len(disp.events) != 1 || disp.events[0].Prompt != "remind me" {
		t.Fatalf("expected 1 dispatched SystemTriggerEvent, got %+v", disp.events)
	}
}

type mockMemHooks struct {
	reloads   int
	distilled []model.ChannelID
}

func (m *mockMemHooks) DistillIncremental(_ context.Context, ch model.ChannelID) (int, error) {
	m.distilled = append(m.distilled, ch)
	return 1, nil
}
func (m *mockMemHooks) ReloadIndex(_ context.Context) (int, error) {
	m.reloads++
	return 10, nil
}

type mockFilter struct{ denied model.ChannelID }

func (f mockFilter) ChannelAllowed(ch model.ChannelID) bool { return ch != f.denied }

func TestIncrementalDistillAndDailyDigestHooks(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	chAllowed := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	chDenied := model.MakeChannelID("onebot", "1", model.ChannelGroup, "200")
	_, _ = st.EnsureChannel(ctx, chAllowed)
	_, _ = st.EnsureChannel(ctx, chDenied)

	// Append enough messages from "yesterday" in chAllowed (and only 1 in a quiet channel)
	// so daily digest generates for active channels and skips near-empty dormant channels.
	now := time.Date(2026, 11, 28, 0, 20, 0, 0, time.UTC)
	chQuiet := model.MakeChannelID("onebot", "1", model.ChannelGroup, "101")
	_, _ = st.EnsureChannel(ctx, chQuiet)
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID:  chQuiet,
		SenderID:   "u1",
		SenderName: "Alice",
		Parts:      []model.Part{{Kind: model.PartText, Text: "是的"}},
		CreatedAt:  now.Add(-6 * time.Hour),
	})
	for i := 0; i < 10; i++ {
		sender := "u1"
		name := "Alice"
		if i%2 == 1 {
			sender = "u2"
			name = "Bob"
		}
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID:  chAllowed,
			SenderID:   sender,
			SenderName: name,
			Parts:      []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("yesterday discussion %d", i)}},
			CreatedAt:  now.Add(-6*time.Hour + time.Duration(i)*time.Minute),
		})
	}

	sc := NewScheduler(st, nil, &captureDisp{}, time.UTC, 10, 5, 4, nil)
	hooks := &mockMemHooks{}
	sc.SetMemoryHooks(hooks, mockFilter{denied: chDenied})

	// Incremental distill must reload index and skip denied channel.
	sc.RunIncrementalDistill(ctx)
	if hooks.reloads != 1 || len(hooks.distilled) != 2 {
		t.Fatalf("unexpected incremental distill run: reloads=%d distilled=%+v", hooks.reloads, hooks.distilled)
	}

	// Daily digest fires once after 00:15 for active channels, skips dormant 1-msg channels, and is idempotent.
	sc.maybeRunDailyDigests(ctx, now)
	sc.maybeRunDailyDigests(ctx, now.Add(time.Minute))
	digests, err := st.ListDailyDigests(ctx, chAllowed, 5)
	if err != nil || len(digests) != 1 || digests[0].DayKey != "2026-11-27" {
		t.Fatalf("expected 1 daily digest for 2026-11-27, got %+v err=%v", digests, err)
	}
	if quietDigests, err := st.ListDailyDigests(ctx, chQuiet, 5); err != nil || len(quietDigests) != 0 {
		t.Fatalf("expected dormant 1-msg channel to skip daily digest, got %+v err=%v", quietDigests, err)
	}
}

type mockPriceFetcher struct {
	quotes map[string]PriceQuote
	calls  int
}

func (m *mockPriceFetcher) FetchLivePrices(_ context.Context, _ []string) map[string]PriceQuote {
	m.calls++
	return m.quotes
}

func (m *mockPriceFetcher) ResolveAlertSymbol(_ context.Context, raw string) (string, string, string, error) {
	if raw == "BTC" {
		return "crypto:BTC", "BTC/USDT", "crypto", nil
	}
	return "usNVDA", "英伟达", "us", nil
}

func TestTradingCalendarAndZeroLLMPriceAlerts(t *testing.T) {
	// Holiday & weekend calendar checks
	cnHoliday := time.Date(2026, 10, 1, 10, 0, 0, 0, shanghaiLoc)
	if IsTradingDay("cn", cnHoliday) || IsMarketOpen("cn", cnHoliday) {
		t.Fatal("2026-10-01 must be recognized as CN holiday")
	}
	cnOpen := time.Date(2026, 11, 27, 10, 30, 0, 0, shanghaiLoc) // Friday
	if !IsTradingDay("cn", cnOpen) || !IsMarketOpen("cn", cnOpen) {
		t.Fatal("Friday 10:30 CST must be CN market open")
	}
	cnClosed := time.Date(2026, 11, 27, 21, 0, 0, 0, shanghaiLoc)
	if IsMarketOpen("cn", cnClosed) {
		t.Fatal("Friday 21:00 CST must be CN market closed")
	}
	if !IsMarketOpen("crypto", cnClosed) {
		t.Fatal("crypto market must be 24/7 open")
	}

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	disp := &captureDisp{}
	sc := NewScheduler(st, nil, disp, shanghaiLoc, 10, 5, 4, nil)
	pf := &mockPriceFetcher{
		quotes: map[string]PriceQuote{
			"crypto:BTC": {Symbol: "crypto:BTC", Name: "BTC/USDT", Price: 101500, ChangePct: 4.2, Market: "crypto"},
		},
	}
	sc.SetPriceFetcher(pf)

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")

	// With 0 alerts, CheckPriceAlerts must make ZERO network fetches.
	sc.CheckPriceAlerts(ctx, cnClosed)
	if pf.calls != 0 {
		t.Fatalf("expected 0 fetches when no alerts exist, got %d", pf.calls)
	}

	// Create a one-shot above alert and a recurring pct_up alert with 30m cooldown.
	a1, err := sc.CreatePriceAlert(ctx, ch, "u1", "BTC", "above", 100000, 0, "大饼破10万了")
	if err != nil || a1.Symbol != "crypto:BTC" {
		t.Fatalf("CreatePriceAlert a1 failed: %+v err=%v", a1, err)
	}
	a2, err := sc.CreatePriceAlert(ctx, ch, "u1", "BTC", "pct_up", 3.0, 30, "日内大涨")
	if err != nil {
		t.Fatalf("CreatePriceAlert a2 failed: %v", err)
	}

	// First check fires both alerts.
	sc.CheckPriceAlerts(ctx, cnClosed)
	if len(disp.events) != 2 || disp.events[0].Kind != "price_alert" {
		t.Fatalf("expected 2 price_alert dispatches, got %+v", disp.events)
	}
	// 5 minutes later: a1 is disabled (one-shot), a2 is in 30m cooldown -> 0 new dispatches.
	sc.CheckPriceAlerts(ctx, cnClosed.Add(5*time.Minute))
	if len(disp.events) != 2 {
		t.Fatalf("expected cooldown & one-shot disable to suppress re-trigger, got %d events", len(disp.events))
	}
	// 35 minutes later: a2 cooldown elapsed -> fires again (total 3).
	sc.CheckPriceAlerts(ctx, cnClosed.Add(35*time.Minute))
	if len(disp.events) != 3 {
		t.Fatalf("expected recurring alert #%d to re-fire after cooldown, got %d events", a2.ID, len(disp.events))
	}

	// Verify market_days_only skips firing on CN holiday while advancing schedule.
	scHol, err := sc.CreateScheduleWithMarket(ctx, ch, "u1", "cron", "0 15 * * 1-5", "", "A股收盘速报", "cn")
	if err != nil {
		t.Fatalf("CreateScheduleWithMarket: %v", err)
	}
	_ = st.UpdateScheduleNextRun(ctx, scHol.ID, cnHoliday, true)
	prevEv := len(disp.events)
	sc.tick(ctx, cnHoliday.Add(time.Minute))
	if len(disp.events) != prevEv {
		t.Fatalf("expected market_days_only=cn cron to skip 2026-10-01 holiday, got %d events", len(disp.events)-prevEv)
	}
}

type filterWithBots struct {
	ignored map[string]bool
}

func (f filterWithBots) ChannelAllowed(model.ChannelID) bool { return true }
func (f filterWithBots) IsIgnoredBot(id string) bool         { return f.ignored[id] }

type circuitOpenHooks struct {
	calls int
}

func (h *circuitOpenHooks) ReloadIndex(context.Context) (int, error) { return 0, nil }
func (h *circuitOpenHooks) DistillIncremental(context.Context, model.ChannelID) (int, error) {
	h.calls++
	return 0, infer.ErrCircuitOpen
}

type backfillHooks struct {
	reloaded  int
	backfills int
	distills  int
}

func (h *backfillHooks) ReloadIndex(context.Context) (int, error) {
	h.reloaded++
	return 10, nil
}
func (h *backfillHooks) DistillIncremental(context.Context, model.ChannelID) (int, error) {
	h.distills++
	return 1, nil
}
func (h *backfillHooks) BackfillMissingEmbeddings(context.Context, int) (int, error) {
	h.backfills++
	return 2, nil
}

func TestRunIncrementalDistillBackfillsEmbeddings(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "700")
	_, _ = st.EnsureChannel(ctx, ch)

	sc := NewScheduler(st, nil, &captureDisp{}, time.UTC, 10, 5, 4, nil)
	hooks := &backfillHooks{}
	sc.SetMemoryHooks(hooks, filterWithBots{})

	aborted := sc.runIncrementalDistill(ctx)
	if aborted {
		t.Fatal("expected aborted=false on healthy incremental distill")
	}
	if hooks.reloaded != 1 || hooks.backfills != 1 || hooks.distills != 1 {
		t.Fatalf("expected reload=1 backfill=1 distill=1, got %+v", hooks)
	}
}

func TestDailyDigestExcludesIgnoredBotsAndUniformlySamples(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	var capturedPrompt string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req infer.ChatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if len(req.Messages) >= 2 {
			if s, ok := req.Messages[1].Content.(string); ok {
				capturedPrompt = s
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "全天核心讨论总结"},
			}},
		})
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Fast: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "fast-model", TimeoutSec: 5},
	})
	sc := NewScheduler(st, hub, &captureDisp{}, time.UTC, 10, 5, 4, nil)
	hooks := &circuitOpenHooks{}
	sc.SetMemoryHooks(hooks, filterWithBots{ignored: map[string]bool{"bot999": true}})

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "555")
	_, _ = st.EnsureChannel(ctx, ch)
	day := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)

	// Insert 260 noisy ignored-bot messages and 260 human messages spanning 00:00..23:30.
	for i := 0; i < 260; i++ {
		ts := day.Add(time.Duration(i*5) * time.Minute)
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch, SenderID: "bot999", SenderName: "TickerBot",
			Parts: []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("ticker-%d", i)}}, CreatedAt: ts,
		})
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch, SenderID: "u1", SenderName: "Alice",
			Parts: []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("human-msg-%03d", i)}}, CreatedAt: ts.Add(time.Minute),
		})
	}

	d, err := sc.GenerateDailyDigest(ctx, ch, day)
	if err != nil || d == nil {
		t.Fatalf("GenerateDailyDigest failed: d=%v err=%v", d, err)
	}
	if strings.Contains(d.StatsJSON, "bot999") || strings.Contains(capturedPrompt, "TickerBot") {
		t.Fatalf("ignored bot leaked into digest stats=%s prompt_len=%d", d.StatsJSON, len(capturedPrompt))
	}
	if !strings.Contains(capturedPrompt, "human-msg-000") || !strings.Contains(capturedPrompt, "human-msg-259") {
		t.Fatalf("expected uniform sampling to cover both early and late human messages, got len=%d", len(capturedPrompt))
	}

	// Verify RunIncrementalDistill stops immediately after the first ErrCircuitOpen channel.
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "556")
	_, _ = st.EnsureChannel(ctx, ch2)
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: ch2, SenderID: "u1", SenderName: "Alice",
		Parts: []model.Part{{Kind: model.PartText, Text: "hi"}}, CreatedAt: day,
	})
	sc.RunIncrementalDistill(ctx)
	if hooks.calls != 1 {
		t.Fatalf("expected RunIncrementalDistill to abort after 1st circuit-open channel, got %d calls", hooks.calls)
	}
}

func TestRunIncrementalDistillSkipsWastedReloadOnCircuitOpenAndEmptyRetry(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "701")
	_, _ = st.EnsureChannel(ctx, ch)

	sc := NewScheduler(st, nil, &captureDisp{}, time.UTC, 10, 5, 4, nil)

	// Circuit-open abort with 0 new episodes and 0 backfilled embeddings must NOT wastefully reload the index.
	coHooks := &circuitOpenReloadHooks{}
	sc.SetMemoryHooks(coHooks, filterWithBots{})
	if aborted := sc.runIncrementalDistillWithMode(ctx, false); !aborted {
		t.Fatal("expected aborted=true when DistillIncremental returns ErrCircuitOpen")
	}
	if coHooks.reloads != 0 {
		t.Fatalf("expected 0 reloads on circuit-open abort with no new data, got %d", coHooks.reloads)
	}

	// Retry run with 0 new episodes and 0 backfills must NOT reload the index again.
	idleHooks := &idleMemHooks{}
	sc.SetMemoryHooks(idleHooks, filterWithBots{})
	if aborted := sc.runIncrementalDistillWithMode(ctx, true); aborted {
		t.Fatal("expected aborted=false on idle retry")
	}
	if idleHooks.reloads != 0 {
		t.Fatalf("expected 0 reloads on idle retry, got %d", idleHooks.reloads)
	}
	// Normal top-of-hour run still reloads once to pick up any external CLI backfill.
	if aborted := sc.runIncrementalDistillWithMode(ctx, false); aborted {
		t.Fatal("expected aborted=false on top-of-hour run")
	}
	if idleHooks.reloads != 1 {
		t.Fatalf("expected 1 reload on top-of-hour run, got %d", idleHooks.reloads)
	}
}

type circuitOpenReloadHooks struct{ reloads int }

func (h *circuitOpenReloadHooks) ReloadIndex(context.Context) (int, error) {
	h.reloads++
	return 100, nil
}
func (h *circuitOpenReloadHooks) DistillIncremental(context.Context, model.ChannelID) (int, error) {
	return 0, infer.ErrCircuitOpen
}

type idleMemHooks struct{ reloads int }

func (h *idleMemHooks) ReloadIndex(context.Context) (int, error) {
	h.reloads++
	return 100, nil
}
func (h *idleMemHooks) DistillIncremental(context.Context, model.ChannelID) (int, error) {
	return 0, nil
}

type fastFallbackMemHooks struct {
	fastCalls int
	lastRole  string
	lastMax   int
}

func (h *fastFallbackMemHooks) ReloadIndex(context.Context) (int, error) { return 1, nil }
func (h *fastFallbackMemHooks) DistillIncremental(context.Context, model.ChannelID) (int, error) {
	return 0, infer.ErrCircuitOpen
}
func (h *fastFallbackMemHooks) DistillIncrementalWithRole(_ context.Context, _ model.ChannelID, role string, maxEp int) (int, error) {
	h.fastCalls++
	h.lastRole, h.lastMax = role, maxEp
	return 1, nil
}

func TestRunIncrementalDistillFallsBackToFastWhenDistillOpen(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "702")
	_, _ = st.EnsureChannel(ctx, ch)

	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: "http://127.0.0.1:1", Model: "local-d", TimeoutSec: 1},
		Fast:    config.ModelEndpointConfig{BaseURL: "http://127.0.0.1:2", Model: "fast-m", TimeoutSec: 1},
	})
	sc := NewScheduler(st, hub, &captureDisp{}, time.UTC, 10, 5, 4, nil)
	hooks := &fastFallbackMemHooks{}
	sc.SetMemoryHooks(hooks, filterWithBots{})

	if aborted := sc.runIncrementalDistillWithMode(ctx, false); aborted {
		t.Fatal("expected fast fallback to complete without aborting")
	}
	if hooks.fastCalls != 1 || hooks.lastRole != "fast" || hooks.lastMax != 2 {
		t.Fatalf("expected fast fallback with role=fast max=2, got %+v", hooks)
	}
}

func TestDailyDigestRetryBackoffAndPerChannelSkip(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "801")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "802")
	_, _ = st.EnsureChannel(ctx, ch1)
	_, _ = st.EnsureChannel(ctx, ch2)

	now := time.Date(2026, 11, 28, 0, 20, 0, 0, time.UTC)
	for i := range 12 {
		ts := now.Add(-6*time.Hour + time.Duration(i)*time.Minute)
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch1, SenderID: "u1", SenderName: "Alice",
			Parts: []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("alpha-topic-%d", i)}}, CreatedAt: ts,
		})
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch2, SenderID: "u2", SenderName: "Bob",
			Parts: []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("beta-topic-%d", i)}}, CreatedAt: ts,
		})
	}

	var (
		mu          sync.Mutex
		alphaCalls  int
		betaCalls   int
		failBeta    = true
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req infer.ChatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		prompt := ""
		if len(req.Messages) >= 2 {
			prompt, _ = req.Messages[1].Content.(string)
		}
		mu.Lock()
		isAlpha := strings.Contains(prompt, "alpha-topic-")
		if isAlpha {
			alphaCalls++
		} else {
			betaCalls++
		}
		shouldFail := !isAlpha && failBeta
		mu.Unlock()
		if shouldFail {
			http.Error(w, "upstream overloaded", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": "今日讨论要点总结"},
			}},
		})
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Fast: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "fast-model", TimeoutSec: 5},
	})
	sc := NewScheduler(st, hub, &captureDisp{}, time.UTC, 10, 5, 4, nil)

	// Attempt 1: ch1 succeeds, ch2 fails -> backoff set to 15m; 10s later must NOT retry.
	sc.maybeRunDailyDigests(ctx, now)
	if _, _, pending := sc.digestTargetDay(now.Add(10 * time.Second)); pending {
		t.Fatal("expected daily digest retry to be backed off 10s after fallback")
	}
	sc.maybeRunDailyDigests(ctx, now.Add(10*time.Second))
	mu.Lock()
	a1, b1 := alphaCalls, betaCalls
	mu.Unlock()
	if a1 != 1 || b1 != 1 {
		t.Fatalf("expected 1 call each after attempt 1 + blocked 10s tick, got alpha=%d beta=%d", a1, b1)
	}

	// Attempt 2 at +15m: ch1 must be SKIPPED (already succeeded), ch2 retried & fails -> backoff grows to 30m.
	t2 := now.Add(15 * time.Minute)
	if _, _, pending := sc.digestTargetDay(t2); !pending {
		t.Fatal("expected daily digest retry allowed after 15m backoff")
	}
	sc.maybeRunDailyDigests(ctx, t2)
	mu.Lock()
	a2, b2 := alphaCalls, betaCalls
	mu.Unlock()
	if a2 != 1 || b2 != 2 {
		t.Fatalf("expected ch1 skipped and ch2 retried on attempt 2, got alpha=%d beta=%d", a2, b2)
	}
	if _, _, pending := sc.digestTargetDay(t2.Add(20 * time.Minute)); pending {
		t.Fatal("expected 30m backoff after 2nd failure (20m should still be blocked)")
	}

	// Attempt 3 at +30m from attempt 2: ch2 succeeds -> day marked complete, ch1 still called only once.
	mu.Lock()
	failBeta = false
	mu.Unlock()
	t3 := t2.Add(30 * time.Minute)
	sc.maybeRunDailyDigests(ctx, t3)
	mu.Lock()
	a3, b3 := alphaCalls, betaCalls
	mu.Unlock()
	if a3 != 1 || b3 != 3 {
		t.Fatalf("expected ch1=1 ch2=3 after recovery, got alpha=%d beta=%d", a3, b3)
	}
	if _, _, pending := sc.digestTargetDay(t3.Add(2 * time.Hour)); pending {
		t.Fatal("expected day to be marked done after all channels succeeded")
	}

	// Next day resets retry/done state cleanly.
	nextDay := now.Add(24 * time.Hour)
	if _, _, pending := sc.digestTargetDay(nextDay); !pending {
		t.Fatal("expected next day digest to be pending")
	}
}

type failingResolveFetcher struct {
	err error
	sym string
}

func (f failingResolveFetcher) FetchLivePrices(context.Context, []string) map[string]PriceQuote {
	return nil
}
func (f failingResolveFetcher) ResolveAlertSymbol(context.Context, string) (string, string, string, error) {
	return f.sym, "", "", f.err
}

func TestCreatePriceAlertRejectsResolveError(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	sc := NewScheduler(st, nil, &captureDisp{}, time.UTC, 10, 5, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "810")

	sc.SetPriceFetcher(failingResolveFetcher{err: errors.New("unknown ticker")})
	if _, err := sc.CreatePriceAlert(ctx, ch, "u1", "NOT_A_TICKER", "above", 100, 0, ""); err == nil {
		t.Fatal("expected CreatePriceAlert to return error when ResolveAlertSymbol fails")
	}

	sc.SetPriceFetcher(failingResolveFetcher{sym: ""})
	if _, err := sc.CreatePriceAlert(ctx, ch, "u1", "EMPTY", "above", 100, 0, ""); err == nil {
		t.Fatal("expected CreatePriceAlert to return error when ResolveAlertSymbol returns empty symbol")
	}

	alerts, err := st.AllEnabledPriceAlerts(ctx)
	if err != nil || len(alerts) != 0 {
		t.Fatalf("expected 0 alerts saved after resolve failures, got %+v err=%v", alerts, err)
	}
}

func TestSpawnRecoversPanicAndResetsBusy(t *testing.T) {
	sc := NewScheduler(nil, nil, nil, time.UTC, 10, 5, 4, nil)
	var wg sync.WaitGroup
	var busy atomic.Bool

	sc.spawn(&wg, &busy, func() {
		panic("simulated background hook panic")
	})
	wg.Wait()

	if busy.Load() {
		t.Fatal("expected busy flag reset to false after recovered panic")
	}
}

type fakeProfileMaintHooks struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeProfileMaintHooks) DistillIncremental(context.Context, model.ChannelID) (int, error) {
	return 0, nil
}
func (f *fakeProfileMaintHooks) DistillIncrementalWithRole(context.Context, model.ChannelID, string, int) (int, error) {
	return 0, nil
}
func (f *fakeProfileMaintHooks) ReloadIndex(context.Context) (int, error) { return 0, nil }
func (f *fakeProfileMaintHooks) MaintainChannelProfiles(_ context.Context, ch model.ChannelID, role string, maxConsolidate int, _ time.Time, _ *time.Location) (int64, int, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, string(ch)+":"+role)
	if role == "distill" {
		return 0, 0, 0, infer.ErrCapacityUnavailable
	}
	return 1, 1, 2, nil
}

func TestMaintainProfilesRetriesFirstChannelOnFastFallback(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "901")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "902")
	for _, ch := range []model.ChannelID{ch1, ch2} {
		_, _ = st.EnsureChannel(ctx, ch)
		_ = st.AppendMessage(ctx, &model.Message{ChannelID: ch, SenderID: "u1", SenderName: "A", Parts: []model.Part{{Kind: model.PartText, Text: "hi"}}, CreatedAt: time.Now()})
	}

	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: "http://127.0.0.1:1", Model: "d"},
		Fast:    config.ModelEndpointConfig{BaseURL: "http://127.0.0.1:2", Model: "f"},
	})
	hooks := &fakeProfileMaintHooks{}
	sc := NewScheduler(st, hub, nil, time.UTC, 10, 5, 4, nil)
	sc.SetMemoryHooks(hooks, nil)

	sc.maintainProfiles(ctx, time.Now())

	hooks.mu.Lock()
	calls := append([]string(nil), hooks.calls...)
	hooks.mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("expected 3 calls (ch1 distill fail -> ch1 fast retry -> ch2 fast), got %v", calls)
	}
	if !strings.HasSuffix(calls[0], ":distill") || !strings.HasSuffix(calls[1], ":fast") || !strings.HasSuffix(calls[2], ":fast") {
		t.Fatalf("unexpected fallback call sequence: %v", calls)
	}
	if strings.Split(calls[0], ":")[0] != strings.Split(calls[1], ":")[0] {
		t.Fatalf("expected first channel retried immediately on fast, got %v", calls)
	}
}
