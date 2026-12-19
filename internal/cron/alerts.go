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

	"github.com/iMMIQ/fatfish/internal/market"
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
		rSym, rName, rMkt, err := pf.ResolveAlertSymbol(ctx, rawSymbol)
		if err != nil {
			return nil, fmt.Errorf("price_alert: resolve symbol %q: %w", rawSymbol, err)
		}
		if strings.TrimSpace(rSym) == "" {
			return nil, fmt.Errorf("price_alert: could not resolve symbol %q", rawSymbol)
		}
		sym, name, market = rSym, cmp.Or(rName, rSym), cmp.Or(rMkt, "us")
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

// --- Trading Calendar & Market Hours (delegated to internal/market) ---

var shanghaiLoc = market.ShanghaiLocation()

// IsTradingDay checks whether the local market date is a weekday and not a known holiday.
func IsTradingDay(mkt string, now time.Time) bool { return market.IsTradingDay(mkt, now) }

// IsMarketOpen checks whether the target market is currently in trading hours (with small auction/pre-market buffer).
func IsMarketOpen(mkt string, now time.Time) bool { return market.IsMarketOpen(mkt, now) }
