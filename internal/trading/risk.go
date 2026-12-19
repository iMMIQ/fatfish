package trading

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/model"
)

func marketAllowed(cfg config.TradingConfig, mkt string) bool {
	if len(cfg.AllowedMarkets) == 0 {
		return true
	}
	for _, m := range cfg.AllowedMarkets {
		if strings.EqualFold(strings.TrimSpace(m), mkt) || strings.TrimSpace(m) == "*" {
			return true
		}
	}
	return false
}

// riskCheckBuy enforces unbypassable pure-Go pre-trade buy guardrails and returns the clamped spendable Token amount.
func (s *Service) riskCheckBuy(ctx context.Context, acct *model.TradingAccount, positions []model.TradingPosition, cfg config.TradingConfig, req buyRequest, now time.Time) (float64, error) {
	if acct.Paused && req.TriggerSource != "admin" {
		return 0, errors.New("risk: trading account is paused")
	}
	sym := req.Snapshot.Symbol
	mkt := market.TradeMarket(sym)
	if mkt == "fx" {
		return 0, fmt.Errorf("risk: spot FX pair %s is reference-only and not tradable", sym)
	}
	if !marketAllowed(cfg, mkt) {
		return 0, fmt.Errorf("risk: market %q is disabled in allowed_markets", mkt)
	}
	if market.IsPureIndex(sym) {
		return 0, fmt.Errorf("risk: pure index %s is not directly tradable (use a tracking ETF such as sh510300 / usSPY / usQQQ / hk02800)", sym)
	}
	if mkt == "cn" && market.IsSTName(req.Snapshot.Name) {
		return 0, fmt.Errorf("risk: blocked ST/delisting-risk stock %s (%s)", sym, req.Snapshot.Name)
	}

	isLimit := strings.EqualFold(req.OrderType, "limit")
	if isLimit && req.LimitPrice <= 0 {
		return 0, errors.New("risk: limit_buy requires positive limit_price")
	}
	if !isLimit && req.TriggerSource != "admin" && !market.IsMarketOpen(mkt, now) {
		return 0, fmt.Errorf("risk: %s market is currently closed for market buy (%s); submit limit_buy instead", MarketLabelZH(mkt), sym)
	}
	if !isLimit && mkt == "cn" {
		if lim := market.CNPriceLimitPct(sym); lim > 0 && req.Snapshot.ChangePct >= lim {
			return 0, fmt.Errorf("risk: %s is locked at CN daily limit-up (%+.2f%%)", sym, req.Snapshot.ChangePct)
		}
	}
	if req.TriggerSource != "admin" && !acct.CircuitUntil.IsZero() && now.Before(acct.CircuitUntil) {
		return 0, fmt.Errorf("risk: drawdown circuit breaker active until %s (%s); new buys blocked",
			acct.CircuitUntil.Format("01-02 15:04"), cmp.Or(acct.CircuitReason, "defensive mode"))
	}

	if req.TriggerSource != "admin" && req.TriggerSource != "limit_match" {
		shNow := now.In(market.ShanghaiLocation())
		dayStart := time.Date(shNow.Year(), shNow.Month(), shNow.Day(), 0, 0, 0, 0, market.ShanghaiLocation())
		if cnt, err := s.store.CountFilledTradesSince(ctx, dayStart); err == nil && cnt >= cfg.MaxDailyTrades {
			return 0, fmt.Errorf("risk: daily trade cap reached (%d/%d)", cnt, cfg.MaxDailyTrades)
		}
	}

	val := ComputeValuation(acct, positions)
	if val.NavTokens <= 0 {
		return 0, errors.New("risk: portfolio NAV is zero")
	}

	// Reserve pending limit_buy orders' cash, position slots, and crypto exposure so multiple
	// limit orders in one cycle cannot exceed MaxPositions, MaxCryptoPct, or MinCashPct.
	var pendingReservedCash, pendingCryptoTok, pendingSymTok float64
	pendingNewSymbols := make(map[string]struct{})
	if s.store != nil {
		if pendOrders, perr := s.store.ListTradingOrders(ctx, "pending", 20); perr == nil {
			for _, po := range pendOrders {
				if po.Side != "buy" {
					continue
				}
				if req.SupersedeOrder != nil && po.ID == req.SupersedeOrder.ID {
					continue
				}
				pendingReservedCash += po.NotionalTokens
				if po.Market == "crypto" {
					pendingCryptoTok += po.NotionalTokens
				}
				if po.Symbol == sym {
					pendingSymTok += po.NotionalTokens
				}
				if po.Symbol != sym {
					pendingNewSymbols[po.Symbol] = struct{}{}
				}
			}
		}
	}

	var existing *model.TradingPosition
	for i := range positions {
		delete(pendingNewSymbols, positions[i].Symbol)
		if positions[i].Symbol == sym {
			existing = &positions[i]
		}
	}
	if existing == nil && len(positions)+len(pendingNewSymbols) >= cfg.MaxPositions {
		return 0, fmt.Errorf("risk: max open positions reached (%d/%d incl. pending); sell or trim before opening %s", len(positions)+len(pendingNewSymbols), cfg.MaxPositions, sym)
	}

	// Clamp spend to MaxOrderPct, MaxSinglePosPct, MaxCryptoPct, and MinCashPct floor.
	target := req.TargetTokens
	if target <= 0 {
		target = val.NavTokens * min(0.12, cfg.MaxOrderPct)
	}
	maxOrder := val.NavTokens * cfg.MaxOrderPct
	if target > maxOrder {
		target = maxOrder
	}
	existingVal := pendingSymTok
	if existing != nil {
		existingVal += PositionValueTokens(*existing, acct.TokensPerCNY)
	}
	singleHeadroom := val.NavTokens*cfg.MaxSinglePosPct - existingVal
	if singleHeadroom <= 0 {
		return 0, fmt.Errorf("risk: %s already at single-position cap (%.1f%%)", sym, existingVal/val.NavTokens*100)
	}
	target = min(target, singleHeadroom)

	if mkt == "crypto" {
		cryptoHeadroom := val.NavTokens*cfg.MaxCryptoPct - (val.CryptoTokens + pendingCryptoTok)
		if cryptoHeadroom <= 0 {
			return 0, fmt.Errorf("risk: crypto exposure already at cap (%.1f%%/%.0f%%)", (val.CryptoTokens+pendingCryptoTok)/val.NavTokens*100, cfg.MaxCryptoPct*100)
		}
		target = min(target, cryptoHeadroom)
	}

	cashFloor := val.NavTokens * cfg.MinCashPct
	spendableCash := acct.CashTokens - pendingReservedCash - cashFloor
	if spendableCash <= 0 {
		return 0, fmt.Errorf("risk: cash reserve floor reached (cash %.1f%% <= floor %.0f%%)", val.CashPct, cfg.MinCashPct*100)
	}
	target = min(target, spendableCash)

	minNotional := max(val.NavTokens*0.015, 1000.0)
	if target < minNotional {
		return 0, fmt.Errorf("risk: clamped order size %s below minimum meaningful position (%s)", FormatTokens(target), FormatTokens(minNotional))
	}
	return target, nil
}

// riskCheckSell enforces T+1, limit-down, market hours, and minimum hold cooldown (bypassed for protective stops).
func (s *Service) riskCheckSell(ctx context.Context, pos *model.TradingPosition, cfg config.TradingConfig, req sellRequest, now time.Time) error {
	isProtective := slices.Contains([]string{"stop_loss", "take_profit", "trailing_stop", "admin", "limit_match"}, req.TriggerSource)
	isLimit := strings.EqualFold(req.OrderType, "limit")
	if isLimit && req.LimitPrice <= 0 {
		return errors.New("risk: limit_sell requires positive limit_price")
	}
	if !isLimit && pos.SellableQty <= 1e-9 {
		return fmt.Errorf("risk: %s shares are T+1 locked until next trading day", pos.Symbol)
	}
	if !isLimit && req.TriggerSource != "admin" && !market.IsMarketOpen(pos.Market, now) {
		return fmt.Errorf("risk: %s market is currently closed for market sell (%s)", MarketLabelZH(pos.Market), pos.Symbol)
	}
	if !isLimit && pos.Market == "cn" {
		if lim := market.CNPriceLimitPct(pos.Symbol); lim > 0 && req.Snapshot.ChangePct <= -lim {
			return fmt.Errorf("risk: %s is locked at CN daily limit-down (%+.2f%%)", pos.Symbol, req.Snapshot.ChangePct)
		}
	}
	if !isProtective {
		shNow := now.In(market.ShanghaiLocation())
		dayStart := time.Date(shNow.Year(), shNow.Month(), shNow.Day(), 0, 0, 0, 0, market.ShanghaiLocation())
		if cnt, err := s.store.CountFilledTradesSince(ctx, dayStart); err == nil && cnt >= cfg.MaxDailyTrades {
			return fmt.Errorf("risk: daily trade cap reached (%d/%d)", cnt, cfg.MaxDailyTrades)
		}
		if cfg.MinHoldHours > 0 && !pos.OpenedAt.IsZero() && now.Sub(pos.OpenedAt) < time.Duration(cfg.MinHoldHours*float64(time.Hour)) {
			// Allow early discretionary exit if profit/loss has moved materially (>=5% loss or >=10% gain).
			// For limit_sell, evaluate at LimitPrice so take-profit limit orders are not blocked during cooldown.
			evalPrice := req.Snapshot.Price
			if isLimit && req.LimitPrice > 0 {
				evalPrice = req.LimitPrice
			}
			pnlPct := 0.0
			if pos.AvgCostLocal > 0 && evalPrice > 0 {
				pnlPct = (evalPrice/pos.AvgCostLocal - 1) * 100.0
			}
			if pnlPct > -5.0 && pnlPct < 10.0 {
				return fmt.Errorf("risk: %s still within %.0fh min-hold cooldown (PnL %+.1f%%)", pos.Symbol, cfg.MinHoldHours, pnlPct)
			}
		}
	}
	return nil
}

const (
	metaCircuitPeakNav   = "trading_circuit_peak_nav"
	metaCircuitClearedAt = "trading_circuit_cleared_at"
)

func (s *Service) resetCircuitWatermark(ctx context.Context, navTokens float64, now time.Time) {
	if s.store == nil {
		return
	}
	if navTokens > 0 {
		_ = s.store.SetMeta(ctx, metaCircuitPeakNav, strconv.FormatFloat(navTokens, 'f', 6, 64))
	}
	_ = s.store.SetMeta(ctx, metaCircuitClearedAt, strconv.FormatInt(now.UnixMilli(), 10))
}

func (s *Service) clearCircuitMeta(ctx context.Context) {
	if s.store == nil {
		return
	}
	_ = s.store.SetMeta(ctx, metaCircuitPeakNav, "")
	_ = s.store.SetMeta(ctx, metaCircuitClearedAt, "")
}

// evaluateCircuitBreakerLocked engages a 48h defensive buy freeze if post-cooldown drawdown or 7-day drop exceeds thresholds.
func (s *Service) evaluateCircuitBreakerLocked(ctx context.Context, acct *model.TradingAccount, positions []model.TradingPosition, cfg config.TradingConfig, now time.Time) bool {
	val := ComputeValuation(acct, positions)
	if val.NavTokens <= 0 {
		return false
	}
	if val.NavTokens > acct.PeakNavTokens {
		acct.PeakNavTokens = val.NavTokens
	}
	acct.LastNavTokens = val.NavTokens
	if val.DrawdownPct > acct.MaxDrawdownPct {
		acct.MaxDrawdownPct = val.DrawdownPct
	}
	if !acct.CircuitUntil.IsZero() && now.Before(acct.CircuitUntil) {
		return false
	}

	var circuitPeak float64
	if !acct.CircuitUntil.IsZero() {
		// Cooldown expired: clear circuit state and reset watermark to current NAV
		// so the account starts fresh post-cooldown instead of immediately re-tripping.
		acct.CircuitUntil = time.Time{}
		acct.CircuitReason = ""
		circuitPeak = val.NavTokens
		s.resetCircuitWatermark(ctx, circuitPeak, now)
	} else {
		var persistedPeak float64
		if s.store != nil {
			if raw, err := s.store.GetMeta(ctx, metaCircuitPeakNav); err == nil && raw != "" {
				if v, perr := strconv.ParseFloat(raw, 64); perr == nil && v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0) {
					persistedPeak = v
				}
			}
		}
		circuitPeak = persistedPeak
		if circuitPeak <= 0 {
			circuitPeak = max(acct.PeakNavTokens, val.NavTokens)
		}
		if val.NavTokens > circuitPeak {
			circuitPeak = val.NavTokens
		}
		if s.store != nil && circuitPeak > 0 && circuitPeak != persistedPeak {
			_ = s.store.SetMeta(ctx, metaCircuitPeakNav, strconv.FormatFloat(circuitPeak, 'f', 6, 64))
		}
	}

	circuitDDPct := 0.0
	if circuitPeak > 0 && val.NavTokens < circuitPeak {
		circuitDDPct = (circuitPeak - val.NavTokens) / circuitPeak * 100.0
	}

	var triggerReason string
	if cfg.MaxDrawdownCircuitPct > 0 && circuitDDPct >= cfg.MaxDrawdownCircuitPct*100.0 {
		triggerReason = fmt.Sprintf("阶段峰值回撤达 %.1f%% (阈值 %.0f%%)", circuitDDPct, cfg.MaxDrawdownCircuitPct*100)
	} else if cfg.WeeklyLossCircuitPct > 0 && s.store != nil {
		var clearedAtMs int64
		if raw, err := s.store.GetMeta(ctx, metaCircuitClearedAt); err == nil && raw != "" {
			if ms, perr := strconv.ParseInt(raw, 10, 64); perr == nil && ms > 0 {
				clearedAtMs = ms
			}
		}
		if navs, err := s.store.ListTradingNavHistory(ctx, 8); err == nil && len(navs) >= 2 {
			eligible := navs
			if clearedAtMs > 0 {
				eligible = make([]model.TradingNavPoint, 0, len(navs))
				for _, pt := range navs {
					if pt.CreatedAt.UnixMilli() > clearedAtMs {
						eligible = append(eligible, pt)
					}
				}
			}
			if len(eligible) >= 2 {
				ref := eligible[0].NavTokens
				if ref > 0 {
					wkDrop := (ref - val.NavTokens) / ref * 100.0
					if wkDrop >= cfg.WeeklyLossCircuitPct*100.0 {
						triggerReason = fmt.Sprintf("近7日回撤达 %.1f%% (阈值 %.0f%%)", wkDrop, cfg.WeeklyLossCircuitPct*100)
					}
				}
			}
		}
	}
	if triggerReason == "" {
		return false
	}
	acct.CircuitUntil = now.Add(48 * time.Hour)
	acct.CircuitReason = triggerReason
	_ = s.store.AddTradingJournal(ctx, &model.TradingJournalEntry{
		Kind:      "circuit",
		Diary:     "触发回撤熔断保护，未来48小时只防不攻，先管住手冷静两天。",
		RiskNotes: triggerReason,
		NavTokens: val.NavTokens,
		CreatedAt: now,
	})
	return true
}

func checkBracketTrigger(pos model.TradingPosition, price float64, cfg config.TradingConfig) (triggerSource, reason string, updatedHigh float64, trailingNowActive bool) {
	updatedHigh = max(pos.HighWaterPrice, price)
	trailingNowActive = pos.TrailingActive
	if pos.AvgCostLocal > 0 && cfg.TrailingStopActivatePct > 0 && updatedHigh >= pos.AvgCostLocal*(1+cfg.TrailingStopActivatePct) {
		trailingNowActive = true
	}
	if pos.SellableQty <= 1e-9 || price <= 0 {
		return "", "", updatedHigh, trailingNowActive
	}
	if pos.StopLossPrice > 0 && price <= pos.StopLossPrice {
		return "stop_loss", fmt.Sprintf("触及硬止损线 %s (现价 %s)", market.FormatNum(pos.StopLossPrice), market.FormatNum(price)), updatedHigh, trailingNowActive
	}
	trailPct := cmp.Or(pos.TrailingStopPct, cfg.TrailingStopDrawdownPct)
	if trailingNowActive && trailPct > 0 && updatedHigh > 0 {
		trailLine := updatedHigh * (1 - trailPct)
		if price <= trailLine {
			return "trailing_stop", fmt.Sprintf("触发移动止盈锁利（峰值 %s 回撤 %.1f%% 至 %s）", market.FormatNum(updatedHigh), (1-price/updatedHigh)*100, market.FormatNum(price)), updatedHigh, trailingNowActive
		}
	}
	if pos.TakeProfitPrice > 0 && price >= pos.TakeProfitPrice {
		return "take_profit", fmt.Sprintf("触及目标止盈线 %s (现价 %s)", market.FormatNum(pos.TakeProfitPrice), market.FormatNum(price)), updatedHigh, trailingNowActive
	}
	return "", "", updatedHigh, trailingNowActive
}

func isValidPrice(p float64) bool { return p > 0 && !math.IsNaN(p) && !math.IsInf(p, 0) }
