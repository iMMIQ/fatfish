package cron

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

// PriceQuote carries the minimal live quote needed by the zero-LLM price alert watcher.
type PriceQuote struct {
	Symbol, Name, Market, Status string
	Price, ChangePct             float64
}

// PriceFetcher decouples internal/cron from internal/tool (preserving the strict DAG).
type PriceFetcher interface {
	FetchLivePrices(ctx context.Context, symbols []string) map[string]PriceQuote
	ResolveAlertSymbol(ctx context.Context, raw string) (symbol, displayName, market string, err error)
}

// SetPriceFetcher attaches the pure-Go live price provider for background alert evaluation.
func (s *Scheduler) SetPriceFetcher(pf PriceFetcher) {
	s.mu.Lock()
	s.priceFetcher = pf
	s.mu.Unlock()
}

func (s *Scheduler) getPriceFetcher() PriceFetcher {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.priceFetcher
}

var alertConds = map[string]struct {
	unit, labelCN string
	match         func(th, price, pct float64) bool
}{
	"above":    {"price", "涨破/达到", func(th, p, _ float64) bool { return p >= th }},
	"below":    {"price", "跌破/触及", func(th, p, _ float64) bool { return p <= th }},
	"pct_up":   {"percentage", "日涨幅达到+", func(th, _, pct float64) bool { return pct >= th }},
	"pct_down": {"percentage", "日跌幅达到-", func(th, _, pct float64) bool { return pct <= -math.Abs(th) }},
	"pct_abs":  {"percentage", "日振幅达到±", func(th, _, pct float64) bool { return math.Abs(pct) >= math.Abs(th) }},
}

// CreatePriceAlert validates and persists a zero-LLM market price/change alert.
func (s *Scheduler) CreatePriceAlert(ctx context.Context, ch model.ChannelID, creatorID, rawSymbol, condition string, threshold float64, cooldownMin int, prompt string) (*model.PriceAlert, error) {
	if rawSymbol = strings.TrimSpace(rawSymbol); rawSymbol == "" {
		return nil, errors.New("price_alert: symbol is required")
	}
	cond := strings.ToLower(strings.TrimSpace(condition))
	spec, ok := alertConds[cond]
	if !ok {
		return nil, fmt.Errorf("price_alert: invalid condition %q (use above|below|pct_up|pct_down|pct_abs)", condition)
	}
	if math.IsNaN(threshold) || math.IsInf(threshold, 0) {
		return nil, errors.New("price_alert: threshold must be a finite number")
	}
	if spec.unit == "percentage" {
		threshold = math.Abs(threshold)
	}
	if threshold <= 0 {
		return nil, fmt.Errorf("price_alert: %s threshold must be > 0", spec.unit)
	}

	sym, name, market := rawSymbol, rawSymbol, "us"
	if pf := s.getPriceFetcher(); pf != nil {
		if rSym, rName, rMkt, err := pf.ResolveAlertSymbol(ctx, rawSymbol); err == nil && rSym != "" {
			sym, name, market = rSym, rName, rMkt
		}
	}
	alert := &model.PriceAlert{
		ChannelID: ch, CreatorID: creatorID, Symbol: sym, DisplayName: name, Market: market,
		Condition: cond, Threshold: threshold, CooldownMin: max(cooldownMin, 0),
		Prompt: strings.TrimSpace(prompt), Enabled: true,
	}
	if err := s.store.CreatePriceAlert(ctx, alert, 20); err != nil {
		return nil, err
	}
	s.withLock(func() { s.alertsKnownEmpty, s.alertsCheckedAt = false, time.Time{} })
	return alert, nil
}

// CheckPriceAlerts polls active alerts in pure Go (zero LLM calls unless a condition hits).
func (s *Scheduler) CheckPriceAlerts(ctx context.Context, now time.Time) {
	pf := s.getPriceFetcher()
	if pf == nil || s.store == nil {
		return
	}
	s.mu.RLock()
	knownEmpty, checkedAt := s.alertsKnownEmpty, s.alertsCheckedAt
	s.mu.RUnlock()
	if knownEmpty && !checkedAt.IsZero() && now.Sub(checkedAt) < 5*time.Minute {
		return
	}
	alerts, err := s.store.AllEnabledPriceAlerts(ctx)
	if err != nil {
		return
	}
	if len(alerts) == 0 {
		s.withLock(func() { s.alertsKnownEmpty, s.alertsCheckedAt = true, now })
		return
	}
	s.withLock(func() { s.alertsKnownEmpty, s.alertsCheckedAt = false, now })
	var eligible []model.PriceAlert
	var syms []string
	for _, a := range alerts {
		if (s.chanFilter != nil && !s.chanFilter.ChannelAllowed(a.ChannelID)) || !IsMarketOpen(a.Market, now) ||
			(a.CooldownMin > 0 && !a.LastTriggeredAt.IsZero() && now.Sub(a.LastTriggeredAt) < time.Duration(a.CooldownMin)*time.Minute) {
			continue
		}
		eligible = append(eligible, a)
		if !slices.Contains(syms, a.Symbol) {
			syms = append(syms, a.Symbol)
		}
	}
	if len(eligible) == 0 {
		return
	}
	fetchCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	quotes := pf.FetchLivePrices(fetchCtx, syms)
	for _, a := range eligible {
		q, ok := quotes[a.Symbol]
		spec := alertConds[a.Condition]
		if !ok || q.Price <= 0 || spec.match == nil || !spec.match(a.Threshold, q.Price, q.ChangePct) {
			continue
		}
		if err := s.store.MarkPriceAlertTriggered(ctx, a.ID, now, a.CooldownMin > 0); err != nil {
			s.log.Warn("mark price alert triggered failed", "id", a.ID, "err", err)
		} else if s.dispatcher != nil {
			msg := fmt.Sprintf("价格预警 #%d 触发: %s (%s) 现价 %.4g (当日 %+.2f%%)，命中条件 %s %.4g。请简短自然播报预警，并顺手调用 quote(symbol=%q, chart_mode=\"kline\") 附走势图、并发查 quote(mode=\"news\", query=%q) 看有无最新异动快讯（若无相关快讯直接报价格与走势即可）。",
				a.ID, cmp.Or(q.Name, a.DisplayName), a.Symbol, q.Price, q.ChangePct, spec.labelCN, a.Threshold, a.Symbol, cmp.Or(q.Name, a.DisplayName))
			if a.Prompt != "" {
				msg += " 备注: " + a.Prompt
			}
			s.dispatcher.DispatchSystem(model.SystemTriggerEvent{
				ChannelID: a.ChannelID, Kind: "price_alert", Prompt: msg, CreatorID: a.CreatorID, CreatedAt: now,
			})
		}
	}
}

// --- Trading Calendar & Market Hours (CN / HK / US / Crypto / FX) ---

type marketSpec struct {
	loc      *time.Location
	holidays string   // space-separated YYYY-MM-DD known holidays (2025-2027)
	sessions [][2]int // inclusive [startMin, endMin] in loc; nil means continuous when trading
	fxRule   bool     // international FX: closed Saturday and Sunday before 22:00 UTC
}

var (
	shanghaiLoc = mustLoadLoc("Asia/Shanghai", 8*3600)
	newYorkLoc  = mustLoadLoc("America/New_York", -5*3600)
	cnSpec      = marketSpec{shanghaiLoc, "2025-01-01 2025-01-28 2025-01-29 2025-01-30 2025-01-31 2025-02-03 2025-02-04 2025-04-04 2025-05-01 2025-05-02 2025-05-05 2025-06-02 2025-10-01 2025-10-02 2025-10-03 2025-10-06 2025-10-07 2025-10-08 2026-01-01 2026-01-02 2026-02-16 2026-02-17 2026-02-18 2026-02-19 2026-02-20 2026-02-23 2026-04-06 2026-05-01 2026-05-04 2026-05-05 2026-06-19 2026-09-25 2026-10-01 2026-10-02 2026-10-05 2026-10-06 2026-10-07 2027-01-01 2027-02-05 2027-02-08 2027-02-09 2027-02-10 2027-02-11 2027-04-05 2027-05-03 2027-06-09 2027-10-01 2027-10-04 2027-10-05 2027-10-06 2027-10-07", [][2]int{{9*60 + 15, 11*60 + 35}, {12*60 + 55, 15*60 + 5}}, false}
	marketSpecs = map[string]marketSpec{
		"cn": cnSpec, "fund": cnSpec,
		"hk":     {shanghaiLoc, "2025-01-01 2025-01-29 2025-01-30 2025-01-31 2025-04-04 2025-04-18 2025-04-21 2025-05-01 2025-05-05 2025-07-01 2025-10-01 2025-10-07 2025-10-29 2025-12-25 2025-12-26 2026-01-01 2026-02-17 2026-02-18 2026-02-19 2026-04-03 2026-04-06 2026-04-07 2026-05-01 2026-05-25 2026-06-19 2026-07-01 2026-09-26 2026-10-01 2026-10-19 2026-12-25 2027-01-01 2027-02-08 2027-02-09 2027-03-26 2027-03-29 2027-04-05 2027-05-01 2027-07-01 2027-10-01 2027-12-27", [][2]int{{9*60 + 20, 12*60 + 5}, {12*60 + 55, 16*60 + 10}}, false},
		"us":     {newYorkLoc, "2025-01-01 2025-01-20 2025-02-17 2025-04-18 2025-05-26 2025-06-19 2025-07-04 2025-09-01 2025-11-27 2025-12-25 2026-01-01 2026-01-19 2026-02-16 2026-04-03 2026-05-25 2026-06-19 2026-07-03 2026-09-07 2026-11-26 2026-12-25 2027-01-01 2027-01-18 2027-02-15 2027-03-26 2027-05-31 2027-06-18 2027-07-05 2027-09-06 2027-11-25 2027-12-24", [][2]int{{9 * 60, 16*60 + 30}}, false},
		"fx":     {fxRule: true},
		"crypto": {},
	}
)

func mustLoadLoc(name string, offset int) *time.Location {
	if loc, err := time.LoadLocation(name); err == nil {
		return loc
	}
	return time.FixedZone(name, offset)
}

func (m marketSpec) isTradingDay(now time.Time) bool {
	if m.fxRule {
		u := now.UTC()
		return u.Weekday() != time.Saturday && !(u.Weekday() == time.Sunday && u.Hour() < 22)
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
