package trading

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

// MarketProvider abstracts internal/market.Client so broker/decision logic can be fully unit-tested offline.
type MarketProvider interface {
	ResolveSymbol(ctx context.Context, raw string) (string, error)
	FetchOne(ctx context.Context, raw, period string, days int, withKlines bool) (*market.Snapshot, error)
	FetchBatch(ctx context.Context, symbols []string) map[string]*market.Snapshot
	FetchMarketPulse(ctx context.Context) (string, error)
	FetchFinanceNews(ctx context.Context, keyword string) (string, error)
	FetchFundamentals(ctx context.Context, rawSym string) (string, error)
	SearchSymbols(ctx context.Context, query string, limit int) ([]market.SymbolHit, error)
	RateToCNY(ctx context.Context, currency string) float64
}

type marketMicroRule struct {
	lotSize      float64 // >0 enforces integer multiples (e.g. 100 for CN/HK), 0 allows fractional
	qtyPrecision int     // decimal places when lotSize == 0
	tPlusOne     bool
	slipBps      float64
	buyFeeBps    float64
	sellFeeBps   float64
	minFeeCNY    float64
}

func microRuleFor(sym, mkt string) marketMicroRule {
	switch mkt {
	case "cn":
		sellFee := 7.5 // 2.5bps commission + 5bps stamp duty
		if market.IsCNETF(sym) {
			sellFee = 2.5 // CN ETFs are stamp-duty exempt
		}
		return marketMicroRule{lotSize: 100, tPlusOne: true, slipBps: 6, buyFeeBps: 2.5, sellFeeBps: sellFee, minFeeCNY: 5}
	case "hk":
		return marketMicroRule{lotSize: 100, tPlusOne: false, slipBps: 8, buyFeeBps: 15, sellFeeBps: 15, minFeeCNY: 15}
	case "us":
		return marketMicroRule{lotSize: 0, qtyPrecision: 2, tPlusOne: false, slipBps: 8, buyFeeBps: 2, sellFeeBps: 2, minFeeCNY: 1}
	case "crypto":
		return marketMicroRule{lotSize: 0, qtyPrecision: 6, tPlusOne: false, slipBps: 10, buyFeeBps: 10, sellFeeBps: 10, minFeeCNY: 0}
	case "commodity":
		return marketMicroRule{lotSize: 0, qtyPrecision: 3, tPlusOne: false, slipBps: 8, buyFeeBps: 5, sellFeeBps: 5, minFeeCNY: 0}
	case "fund":
		return marketMicroRule{lotSize: 0, qtyPrecision: 2, tPlusOne: true, slipBps: 0, buyFeeBps: 15, sellFeeBps: 15, minFeeCNY: 0}
	default:
		return marketMicroRule{lotSize: 0, qtyPrecision: 2, tPlusOne: false, slipBps: 8, buyFeeBps: 5, sellFeeBps: 5, minFeeCNY: 0}
	}
}

func roundQty(qty float64, rule marketMicroRule, allowOddLot bool) float64 {
	if qty <= 0 || math.IsNaN(qty) || math.IsInf(qty, 0) {
		return 0
	}
	if rule.lotSize > 0 && !allowOddLot {
		return math.Floor(qty/rule.lotSize+1e-9) * rule.lotSize
	}
	pow := math.Pow10(rule.qtyPrecision)
	return math.Floor(qty*pow+1e-9) / pow
}

func calcFeeTokens(notionalTokens, feeBps, minFeeCNY, tokensPerCNY float64) float64 {
	fee := notionalTokens * feeBps / 10000.0
	if minFee := minFeeCNY * tokensPerCNY; minFee > fee {
		return minFee
	}
	return fee
}

// PositionValueTokens computes current mark-to-market value of pos in Token units.
func PositionValueTokens(p model.TradingPosition, tokensPerCNY float64) float64 {
	price := cmp.Or(p.LastPrice, p.AvgCostLocal)
	fx := cmp.Or(p.LastFXToCNY, p.AvgFXToCNY, 1.0)
	return p.Qty * price * fx * cmp.Or(tokensPerCNY, 100.0)
}

// PositionCostTokens computes total Token cost basis of pos.
func PositionCostTokens(p model.TradingPosition) float64 {
	return p.Qty * p.AvgCostTokens
}

// PositionPnL returns unrealized Token profit/loss and percentage return.
func PositionPnL(p model.TradingPosition, tokensPerCNY float64) (pnlTokens, pnlPct float64) {
	val := PositionValueTokens(p, tokensPerCNY)
	cost := PositionCostTokens(p)
	pnlTokens = val - cost
	if cost > 0 {
		pnlPct = pnlTokens / cost * 100.0
	}
	return pnlTokens, pnlPct
}

// PortfolioValuation aggregates total Token NAV, invested equity, cash ratio, return %, and drawdown %.
type PortfolioValuation struct {
	NavTokens     float64
	CashTokens    float64
	EquityTokens  float64
	CashPct       float64
	ReturnTokens  float64
	ReturnPct     float64
	DrawdownPct   float64
	CryptoTokens  float64
	CryptoPct     float64
	UnrealizedPnL float64
}

func ComputeValuation(acct *model.TradingAccount, positions []model.TradingPosition) PortfolioValuation {
	if acct == nil {
		return PortfolioValuation{}
	}
	tpCNY := cmp.Or(acct.TokensPerCNY, 100.0)
	var eq, cryptoVal, unreal float64
	for _, p := range positions {
		val := PositionValueTokens(p, tpCNY)
		eq += val
		unreal += val - PositionCostTokens(p)
		if p.Market == "crypto" {
			cryptoVal += val
		}
	}
	nav := acct.CashTokens + eq
	v := PortfolioValuation{
		NavTokens:     nav,
		CashTokens:    acct.CashTokens,
		EquityTokens:  eq,
		ReturnTokens:  nav - acct.InitialTokens,
		CryptoTokens:  cryptoVal,
		UnrealizedPnL: unreal,
	}
	if nav > 0 {
		v.CashPct = acct.CashTokens / nav * 100.0
		v.CryptoPct = cryptoVal / nav * 100.0
	}
	if acct.InitialTokens > 0 {
		v.ReturnPct = v.ReturnTokens / acct.InitialTokens * 100.0
	}
	peak := max(acct.PeakNavTokens, nav)
	if peak > 0 {
		v.DrawdownPct = max(0, (peak-nav)/peak*100.0)
	}
	return v
}

// FormatTokens formats Token quantities concisely (e.g. "1.04亿 Token", "328.5万 Token", "8,500 Token").
func FormatTokens(v float64) string {
	sign := ""
	if v < 0 {
		sign, v = "-", -v
	}
	switch {
	case v >= 1e8:
		return fmt.Sprintf("%s%.2f亿 Token", sign, v/1e8)
	case v >= 1e4:
		return fmt.Sprintf("%s%.1f万 Token", sign, v/1e4)
	default:
		return fmt.Sprintf("%s%.0f Token", sign, v)
	}
}

// FormatSignedTokens formats signed Token PnL (e.g. "+428.5万 Token", "-162.0万 Token").
func FormatSignedTokens(v float64) string {
	if v > 0 {
		return "+" + FormatTokens(v)
	}
	return FormatTokens(v)
}

// FormatCompactTokens formats short Token amounts without repeating the unit word (for dense tables/charts).
func FormatCompactTokens(v float64) string {
	sign := ""
	if v < 0 {
		sign, v = "-", -v
	}
	switch {
	case v >= 1e8:
		return fmt.Sprintf("%s%.2f亿", sign, v/1e8)
	case v >= 1e4:
		return fmt.Sprintf("%s%.1f万", sign, v/1e4)
	default:
		return fmt.Sprintf("%s%.0f", sign, v)
	}
}

func MarketLabelZH(mkt string) string {
	switch mkt {
	case "cn":
		return "A股"
	case "hk":
		return "港股"
	case "us":
		return "美股"
	case "crypto":
		return "加密"
	case "commodity":
		return "商品"
	case "fund":
		return "基金"
	default:
		return strings.ToUpper(mkt)
	}
}

func TriggerSourceZH(src string) string {
	switch src {
	case "llm":
		return "自主决策"
	case "stop_loss":
		return "硬止损平仓"
	case "take_profit":
		return "目标止盈"
	case "trailing_stop":
		return "移动止盈锁利"
	case "limit_match":
		return "限价挂单成交"
	case "admin":
		return "后台手动"
	default:
		return cmp.Or(src, "系统")
	}
}

func FormatQty(qty float64, mkt string) string {
	if mkt == "cn" || mkt == "hk" {
		if math.Abs(qty-math.Round(qty)) < 1e-6 {
			return fmt.Sprintf("%.0f股", math.Round(qty))
		}
		return fmt.Sprintf("%.2f股", qty)
	}
	if mkt == "crypto" {
		s := strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.5f", qty), "0"), ".")
		return s + "枚"
	}
	if math.Abs(qty-math.Round(qty)) < 1e-6 {
		return fmt.Sprintf("%.0f份", math.Round(qty))
	}
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.2f", qty), "0"), ".") + "份"
}

type tradeExecResult struct {
	Order       *model.TradingOrder
	Position    *model.TradingPosition // nil if closed
	ClosedPitch *model.TradingPitch
	Significant bool
	SummaryLine string
}

type buyRequest struct {
	Symbol          string
	Snapshot        *market.Snapshot
	FXToCNY         float64
	TargetTokens    float64
	ExactQty        float64 // >0 starts from exact share/coin qty (used by limit_buy fills so fees aren't double-divided)
	OrderType       string  // "market" | "limit"
	LimitPrice      float64
	StopLossPct     float64
	TakeProfitPct   float64
	TrailingStopPct float64
	Thesis          string
	Invalidation    string
	TriggerSource   string
	PitchID         int64
	SupersedeOrder  *model.TradingOrder
}

type strictFXProvider interface {
	RateToCNYStrict(ctx context.Context, currency string) (float64, bool)
}

// fetchFXRate retrieves the CNY conversion rate for currency together with live=true when
// backed by a live or cached FX quote. When live FX is unavailable, it reuses any existing
// position's recorded FX rate for the same currency (with live=false) so closed/open positions
// never split across inconsistent static fallback rates.
func (s *Service) fetchFXRate(ctx context.Context, currency string, positions []model.TradingPosition) (float64, bool) {
	cur := strings.ToUpper(strings.TrimSpace(currency))
	if cur == "" || cur == "CNY" || cur == "CNH" {
		return 1.0, true
	}
	if cur == "USDT" {
		cur = "USD"
	}
	if s.mkt != nil {
		if sp, ok := s.mkt.(strictFXProvider); ok {
			if r, live := sp.RateToCNYStrict(ctx, cur); live && r > 0 {
				return r, true
			}
			for _, p := range positions {
				pCur := strings.ToUpper(strings.TrimSpace(p.Currency))
				if pCur == "USDT" {
					pCur = "USD"
				}
				if pCur == cur {
					if r := cmp.Or(p.LastFXToCNY, p.AvgFXToCNY); r > 0 {
						return r, false
					}
				}
			}
			r, live := sp.RateToCNYStrict(ctx, cur)
			return cmp.Or(r, 1.0), live
		}
		if r := s.mkt.RateToCNY(ctx, cur); r > 0 {
			return r, true
		}
	}
	return 1.0, false
}

type sellRequest struct {
	Symbol         string
	Snapshot       *market.Snapshot
	FXToCNY        float64
	SellRatio      float64 // 0..1 (1.0 = full close of sellable qty; ignored when ExactQty > 0)
	ExactQty       float64 // >0 sells up to this exact share/coin quantity (used by limit_sell fills)
	OrderType      string  // "market" | "limit"
	LimitPrice     float64
	TriggerSource  string
	Reason         string
	SupersedeOrder *model.TradingOrder
}

// unlockSettledPositions releases T+1 locked shares once the market enters a new local trading day.
func (s *Service) unlockSettledPositions(ctx context.Context, positions []model.TradingPosition, now time.Time) bool {
	changed := false
	for i := range positions {
		p := &positions[i]
		if p.BoughtTodayQty > 0 && p.BoughtDayKey != "" && p.BoughtDayKey != market.TradingDayKey(p.Market, now) {
			p.SellableQty = p.Qty
			p.BoughtTodayQty = 0
			p.BoughtDayKey = ""
			_ = s.store.UpsertTradingPosition(ctx, p)
			changed = true
		}
	}
	return changed
}

// executeBuyLocked fills a market buy or places a pending limit buy after hard risk validation.
func (s *Service) executeBuyLocked(ctx context.Context, acct *model.TradingAccount, positions []model.TradingPosition, cfg config.TradingConfig, req buyRequest, now time.Time) (*tradeExecResult, error) {
	if req.Snapshot == nil || req.Snapshot.Price <= 0 {
		return nil, errors.New("broker: missing live quote for buy")
	}
	sym := req.Snapshot.Symbol
	mkt := market.TradeMarket(sym)
	cur := market.CurrencyForSymbol(sym)
	fx := cmp.Or(req.FXToCNY, 1.0)
	tpCNY := cmp.Or(acct.TokensPerCNY, cfg.TokensPerCNY, 100.0)
	rule := microRuleFor(sym, mkt)

	adjustedTokens, err := s.riskCheckBuy(ctx, acct, positions, cfg, req, now)
	if err != nil {
		return nil, err
	}

	slPct := clampFloat(req.StopLossPct, 0.04, 0.22, pickFloat(mkt == "crypto", max(cfg.DefaultStopLossPct, 0.12), cfg.DefaultStopLossPct))
	tpPct := clampFloat(req.TakeProfitPct, 0.08, 0.65, pickFloat(mkt == "crypto", max(cfg.DefaultTakeProfitPct, 0.25), cfg.DefaultTakeProfitPct))
	trailPct := clampFloat(req.TrailingStopPct, 0.03, 0.15, cfg.TrailingStopDrawdownPct)

	orderType := cmp.Or(strings.ToLower(strings.TrimSpace(req.OrderType)), "market")
	if orderType == "limit" {
		if req.LimitPrice <= 0 {
			return nil, errors.New("broker: limit_buy requires positive limit_price")
		}
		unitTok := req.LimitPrice * fx * tpCNY
		qty := roundQty(adjustedTokens/(unitTok*(1+rule.buyFeeBps/10000.0)), rule, false)
		if qty <= 0 {
			return nil, fmt.Errorf("broker: target %s insufficient for minimum lot of %s at %.4g", FormatTokens(adjustedTokens), sym, req.LimitPrice)
		}
		ord := &model.TradingOrder{
			Symbol: sym, Name: cmp.Or(req.Snapshot.Name, sym), Market: mkt, Currency: cur,
			Side: "buy", OrderType: "limit", Qty: qty, LimitPrice: req.LimitPrice, FXToCNY: fx,
			NotionalTokens: qty * unitTok, StopLossPrice: req.LimitPrice * (1 - slPct),
			TakeProfitPrice: req.LimitPrice * (1 + tpPct), TrailingStopPct: trailPct,
			Status: "pending", TriggerSource: cmp.Or(req.TriggerSource, "llm"),
			Thesis: req.Thesis, Invalidation: req.Invalidation, Reason: req.Thesis,
			PitchID: req.PitchID, ExpiresAt: now.Add(72 * time.Hour), CreatedAt: now,
		}
		if err := s.store.AddTradingOrder(ctx, ord); err != nil {
			return nil, err
		}
		return &tradeExecResult{
			Order:       ord,
			SummaryLine: fmt.Sprintf("挂限价买单 %s(%s) %s @ %s (%s)", ord.Name, sym, FormatQty(qty, mkt), market.FormatNum(req.LimitPrice), FormatTokens(ord.NotionalTokens)),
		}, nil
	}

	fillPrice := req.Snapshot.Price * (1 + rule.slipBps/10000.0)
	if req.TriggerSource == "limit_match" && req.LimitPrice > 0 {
		fillPrice = min(req.LimitPrice, req.Snapshot.Price)
	}
	unitTok := fillPrice * fx * tpCNY
	if unitTok <= 0 {
		return nil, errors.New("broker: invalid token unit price")
	}
	var qty float64
	if req.ExactQty > 0 {
		qty = roundQty(req.ExactQty, rule, false)
		if qty*unitTok > adjustedTokens+1e-6 {
			qty = roundQty(adjustedTokens/unitTok, rule, false)
		}
	} else {
		qty = roundQty(adjustedTokens/(unitTok*(1+rule.buyFeeBps/10000.0)), rule, false)
	}
	if qty <= 0 {
		return nil, fmt.Errorf("broker: target %s insufficient for 1 lot of %s (%s)", FormatTokens(adjustedTokens), sym, FormatTokens(unitTok*max(rule.lotSize, 1)))
	}
	notional := qty * unitTok
	fee := calcFeeTokens(notional, rule.buyFeeBps, rule.minFeeCNY, tpCNY)
	for notional+fee > acct.CashTokens && qty > 0 {
		if rule.lotSize > 0 {
			qty -= rule.lotSize
		} else {
			qty = roundQty((acct.CashTokens-fee)/unitTok*0.999, rule, false)
		}
		if qty <= 0 {
			return nil, fmt.Errorf("broker: insufficient cash (%s) after fees for %s", FormatTokens(acct.CashTokens), sym)
		}
		notional = qty * unitTok
		fee = calcFeeTokens(notional, rule.buyFeeBps, rule.minFeeCNY, tpCNY)
	}

	existing, err := s.store.GetTradingPosition(ctx, sym)
	if err != nil {
		return nil, err
	}
	nextAcct := *acct
	nextAcct.CashTokens -= notional + fee
	nextAcct.TotalFees += fee

	dayKey := market.TradingDayKey(mkt, now)
	var pos *model.TradingPosition
	if existing != nil && existing.Qty > 0 {
		totalQty := existing.Qty + qty
		oldCostTok := existing.Qty * existing.AvgCostTokens
		newCostTok := notional + fee
		oldLocalNotional := existing.Qty * existing.AvgCostLocal
		newLocalNotional := qty * fillPrice
		pos = existing
		pos.Name = cmp.Or(req.Snapshot.Name, pos.Name)
		pos.AvgCostLocal = (oldLocalNotional + newLocalNotional) / totalQty
		if denom := oldLocalNotional + newLocalNotional; denom > 0 {
			pos.AvgFXToCNY = (oldLocalNotional*existing.AvgFXToCNY + newLocalNotional*fx) / denom
		} else {
			pos.AvgFXToCNY = fx
		}
		pos.AvgCostTokens = (oldCostTok + newCostTok) / totalQty
		pos.Qty = totalQty
		if rule.tPlusOne {
			if pos.BoughtDayKey == dayKey {
				pos.BoughtTodayQty += qty
			} else {
				pos.SellableQty = existing.Qty
				pos.BoughtTodayQty = qty
				pos.BoughtDayKey = dayKey
			}
		} else {
			pos.SellableQty = totalQty
		}
		pos.LastPrice = req.Snapshot.Price
		pos.LastFXToCNY = fx
		pos.LastChangePct = req.Snapshot.ChangePct
		pos.HighWaterPrice = max(pos.HighWaterPrice, req.Snapshot.Price)
		// Recalculate stop-loss and take-profit safely on position additions so
		// StopLossPrice < Price < TakeProfitPrice always holds (both averaging down and pyramiding up).
		newSL := pos.AvgCostLocal * (1 - slPct)
		slCeiling := req.Snapshot.Price * (1 - slPct*0.5)
		if pos.StopLossPrice <= 0 || pos.StopLossPrice >= req.Snapshot.Price {
			pos.StopLossPrice = min(newSL, slCeiling)
		} else {
			pos.StopLossPrice = min(max(pos.StopLossPrice, newSL), slCeiling)
		}
		tpFloor := req.Snapshot.Price * (1 + tpPct*0.5)
		pos.TakeProfitPrice = max(pos.TakeProfitPrice, pos.AvgCostLocal*(1+tpPct), tpFloor)
		if req.Thesis != "" {
			pos.Thesis = req.Thesis
		}
		if req.Invalidation != "" {
			pos.Invalidation = req.Invalidation
		}
		if req.PitchID > 0 && pos.PitchID == 0 {
			pos.PitchID = req.PitchID
		}
	} else {
		sellable := qty
		boughtToday := 0.0
		boughtKey := ""
		if rule.tPlusOne {
			sellable = 0
			boughtToday = qty
			boughtKey = dayKey
		}
		pos = &model.TradingPosition{
			Symbol: sym, Name: cmp.Or(req.Snapshot.Name, sym), Market: mkt, Currency: cur,
			Qty: qty, SellableQty: sellable, BoughtTodayQty: boughtToday, BoughtDayKey: boughtKey,
			AvgCostLocal: fillPrice, AvgFXToCNY: fx, AvgCostTokens: (notional + fee) / qty,
			LastPrice: req.Snapshot.Price, LastFXToCNY: fx, LastChangePct: req.Snapshot.ChangePct,
			HighWaterPrice: req.Snapshot.Price, StopLossPrice: fillPrice * (1 - slPct),
			TakeProfitPrice: fillPrice * (1 + tpPct), TrailingStopPct: trailPct,
			Thesis: req.Thesis, Invalidation: req.Invalidation, PitchID: req.PitchID,
			OpenedAt: now, UpdatedAt: now,
		}
	}
	appliedSlipBps := rule.slipBps
	if req.TriggerSource == "limit_match" && req.LimitPrice > 0 {
		appliedSlipBps = 0
	}
	ord := &model.TradingOrder{
		Symbol: sym, Name: pos.Name, Market: mkt, Currency: cur,
		Side: "buy", OrderType: "market", Qty: qty, FillPrice: fillPrice, FXToCNY: fx,
		NotionalTokens: notional, FeeTokens: fee, SlippageBps: appliedSlipBps,
		StopLossPrice: pos.StopLossPrice, TakeProfitPrice: pos.TakeProfitPrice, TrailingStopPct: pos.TrailingStopPct,
		Status: "filled", TriggerSource: cmp.Or(req.TriggerSource, "llm"),
		Thesis: req.Thesis, Invalidation: req.Invalidation, Reason: req.Thesis,
		PitchID: req.PitchID, CreatedAt: now, FilledAt: now,
	}
	var pitchStatus string
	if req.PitchID > 0 {
		pitchStatus = "adopted"
	}
	if err := s.store.CommitTradingFill(ctx, store.TradingFillCommit{
		Account:          &nextAcct,
		UpsertPosition:   pos,
		Order:            ord,
		SupersedePending: req.SupersedeOrder,
		PitchID:          req.PitchID,
		PitchStatus:      pitchStatus,
		PitchNote:        req.Thesis,
		Now:              now,
	}); err != nil {
		return nil, err
	}
	*acct = nextAcct
	return &tradeExecResult{
		Order:       ord,
		Position:    pos,
		Significant: notional >= acct.InitialTokens*0.12,
		SummaryLine: fmt.Sprintf("买入 %s(%s) %s @ %s %s，成交 %s（手续费 %s）", pos.Name, sym, FormatQty(qty, mkt), market.FormatNum(fillPrice), cur, FormatTokens(notional), FormatTokens(fee)),
	}, nil
}

// executeSellLocked fills a market sell or places a pending limit sell after hard risk validation.
func (s *Service) executeSellLocked(ctx context.Context, acct *model.TradingAccount, cfg config.TradingConfig, req sellRequest, now time.Time) (*tradeExecResult, error) {
	pos, err := s.store.GetTradingPosition(ctx, req.Symbol)
	if err != nil || pos == nil || pos.Qty <= 0 {
		return nil, fmt.Errorf("broker: no open position for %s", req.Symbol)
	}
	if req.Snapshot == nil || req.Snapshot.Price <= 0 {
		return nil, fmt.Errorf("broker: missing live quote for %s", req.Symbol)
	}
	if pos.BoughtTodayQty > 0 && pos.BoughtDayKey != "" && pos.BoughtDayKey != market.TradingDayKey(pos.Market, now) {
		pos.SellableQty = pos.Qty
		pos.BoughtTodayQty = 0
		pos.BoughtDayKey = ""
	}
	if err := s.riskCheckSell(ctx, pos, cfg, req, now); err != nil {
		return nil, err
	}

	mkt := pos.Market
	cur := cmp.Or(pos.Currency, market.CurrencyForSymbol(pos.Symbol))
	fx := cmp.Or(req.FXToCNY, pos.LastFXToCNY, 1.0)
	tpCNY := cmp.Or(acct.TokensPerCNY, cfg.TokensPerCNY, 100.0)
	rule := microRuleFor(pos.Symbol, mkt)

	orderType := cmp.Or(strings.ToLower(strings.TrimSpace(req.OrderType)), "market")
	availQty := pos.SellableQty
	if orderType == "limit" && availQty <= 1e-9 {
		// Allow placing a limit_sell on T+0 (e.g. A-share bought today) for next-day execution.
		availQty = pos.Qty
	}

	var qty float64
	var fullClose bool
	if req.ExactQty > 0 {
		qty = min(req.ExactQty, availQty)
		fullClose = math.Abs(qty-pos.Qty) < 1e-8
		if !fullClose {
			qty = roundQty(qty, rule, false)
			if qty <= 0 {
				if req.ExactQty >= availQty*0.9 {
					qty = availQty
					fullClose = math.Abs(qty-pos.Qty) < 1e-8
				} else {
					return nil, fmt.Errorf("broker: sell quantity %.4g below minimum lot for %s", req.ExactQty, pos.Symbol)
				}
			}
		}
	} else {
		ratio := req.SellRatio
		if ratio <= 0 || ratio >= 0.98 {
			ratio = 1.0
		}
		fullClose = ratio >= 1.0 && math.Abs(availQty-pos.Qty) < 1e-9
		qty = availQty
		if !fullClose {
			qty = roundQty(availQty*ratio, rule, false)
			if qty <= 0 {
				if ratio >= 0.9 {
					qty = availQty
					fullClose = math.Abs(qty-pos.Qty) < 1e-9
				} else {
					return nil, fmt.Errorf("broker: sell ratio %.0f%% below minimum lot for %s", ratio*100, pos.Symbol)
				}
			}
		}
	}

	if orderType == "limit" {
		if req.LimitPrice <= 0 {
			return nil, errors.New("broker: limit_sell requires positive limit_price")
		}
		ord := &model.TradingOrder{
			Symbol: pos.Symbol, Name: pos.Name, Market: mkt, Currency: cur,
			Side: "sell", OrderType: "limit", Qty: qty, LimitPrice: req.LimitPrice, FXToCNY: fx,
			NotionalTokens: qty * req.LimitPrice * fx * tpCNY,
			Status:         "pending", TriggerSource: cmp.Or(req.TriggerSource, "llm"),
			Reason: req.Reason, PitchID: pos.PitchID, ExpiresAt: now.Add(72 * time.Hour), CreatedAt: now,
		}
		if err := s.store.AddTradingOrder(ctx, ord); err != nil {
			return nil, err
		}
		return &tradeExecResult{
			Order:       ord,
			Position:    pos,
			SummaryLine: fmt.Sprintf("挂限价卖单 %s(%s) %s @ %s", pos.Name, pos.Symbol, FormatQty(qty, mkt), market.FormatNum(req.LimitPrice)),
		}, nil
	}

	fillPrice := req.Snapshot.Price * (1 - rule.slipBps/10000.0)
	if req.TriggerSource == "limit_match" && req.LimitPrice > 0 {
		fillPrice = max(req.LimitPrice, req.Snapshot.Price)
	}
	unitTok := fillPrice * fx * tpCNY
	notional := qty * unitTok
	fee := calcFeeTokens(notional, rule.sellFeeBps, rule.minFeeCNY, tpCNY)
	costTok := qty * pos.AvgCostTokens
	realizedPnL := notional - fee - costTok
	realizedPct := 0.0
	if costTok > 0 {
		realizedPct = realizedPnL / costTok * 100.0
	}

	nextAcct := *acct
	nextAcct.CashTokens += max(0, notional-fee)
	nextAcct.RealizedPnL += realizedPnL
	nextAcct.TotalFees += fee
	if realizedPnL >= 0 {
		nextAcct.WinTrades++
		if nextAcct.WinStreak >= 0 {
			nextAcct.WinStreak++
		} else {
			nextAcct.WinStreak = 1
		}
	} else {
		nextAcct.LossTrades++
		if nextAcct.WinStreak <= 0 {
			nextAcct.WinStreak--
		} else {
			nextAcct.WinStreak = -1
		}
	}

	var closedPitch *model.TradingPitch
	var deleteSym, pitchStatus, pitchNote string
	var pitchID int64
	var upsertPos *model.TradingPosition
	remaining := pos.Qty - qty
	if remaining <= 1e-8 || fullClose {
		if pos.PitchID > 0 {
			if p, err := s.store.GetTradingPitch(ctx, pos.PitchID); err == nil && p != nil {
				closedPitch = p
			}
			pitchID = pos.PitchID
			pitchStatus = "closed"
			pitchNote = fmt.Sprintf("平仓盈亏 %+.2f%% (%s)", realizedPct, FormatSignedTokens(realizedPnL))
		}
		deleteSym = pos.Symbol
		pos = nil
	} else {
		pos.Qty = remaining
		pos.SellableQty = max(0, pos.SellableQty-qty)
		pos.LastPrice = req.Snapshot.Price
		pos.LastFXToCNY = fx
		pos.LastChangePct = req.Snapshot.ChangePct
		upsertPos = pos
	}

	appliedSlipBps := rule.slipBps
	if req.TriggerSource == "limit_match" && req.LimitPrice > 0 {
		appliedSlipBps = 0
	}
	ord := &model.TradingOrder{
		Symbol: req.Symbol, Name: cmp.Or(req.Snapshot.Name, req.Symbol), Market: mkt, Currency: cur,
		Side: "sell", OrderType: "market", Qty: qty, FillPrice: fillPrice, FXToCNY: fx,
		NotionalTokens: notional, FeeTokens: fee, SlippageBps: appliedSlipBps,
		RealizedPnL: realizedPnL, RealizedPnLPct: realizedPct,
		Status: "filled", TriggerSource: cmp.Or(req.TriggerSource, "llm"),
		Reason: req.Reason, CreatedAt: now, FilledAt: now,
	}
	if closedPitch != nil {
		ord.PitchID = closedPitch.ID
	}
	if err := s.store.CommitTradingFill(ctx, store.TradingFillCommit{
		Account:          &nextAcct,
		UpsertPosition:   upsertPos,
		DeleteSymbol:     deleteSym,
		Order:            ord,
		SupersedePending: req.SupersedeOrder,
		PitchID:          pitchID,
		PitchStatus:      pitchStatus,
		PitchNote:        pitchNote,
		Now:              now,
	}); err != nil {
		return nil, err
	}
	*acct = nextAcct

	sig := math.Abs(realizedPct) >= 7.0 || math.Abs(realizedPnL) >= acct.InitialTokens*0.02 ||
		req.TriggerSource == "stop_loss" || req.TriggerSource == "take_profit" || req.TriggerSource == "trailing_stop"
	return &tradeExecResult{
		Order:       ord,
		Position:    pos,
		ClosedPitch: closedPitch,
		Significant: sig,
		SummaryLine: fmt.Sprintf("%s 卖出 %s(%s) %s @ %s %s，实现盈亏 %s (%+.2f%%)",
			TriggerSourceZH(ord.TriggerSource), ord.Name, ord.Symbol, FormatQty(qty, mkt), market.FormatNum(fillPrice), cur, FormatSignedTokens(realizedPnL), realizedPct),
	}, nil
}

// adjustStopsLocked updates stop-loss / take-profit / invalidation brackets on an existing holding safely.
func (s *Service) adjustStopsLocked(ctx context.Context, sym string, curPrice, stopLossPrice, takeProfitPrice, stopLossPct, takeProfitPct float64, invalidation string) (*model.TradingPosition, string, error) {
	pos, err := s.store.GetTradingPosition(ctx, sym)
	if err != nil || pos == nil || pos.Qty <= 0 {
		return nil, "", fmt.Errorf("broker: no open position for %s", sym)
	}
	refPrice := cmp.Or(curPrice, pos.LastPrice, pos.AvgCostLocal)
	if refPrice <= 0 {
		return nil, "", fmt.Errorf("broker: missing reference price for %s", sym)
	}
	changed := false
	if stopLossPrice > 0 {
		if stopLossPrice >= refPrice*0.99 {
			return nil, "", fmt.Errorf("risk: stop_loss_price %s must be below current price %s", market.FormatNum(stopLossPrice), market.FormatNum(refPrice))
		}
		pos.StopLossPrice = stopLossPrice
		changed = true
	} else if stopLossPct > 0 {
		slPct := clampFloat(stopLossPct, 0.03, 0.25, 0.08)
		pos.StopLossPrice = refPrice * (1 - slPct)
		changed = true
	}
	if takeProfitPrice > 0 {
		if takeProfitPrice <= refPrice*1.01 {
			return nil, "", fmt.Errorf("risk: take_profit_price %s must be above current price %s", market.FormatNum(takeProfitPrice), market.FormatNum(refPrice))
		}
		pos.TakeProfitPrice = takeProfitPrice
		changed = true
	} else if takeProfitPct > 0 {
		tpPct := clampFloat(takeProfitPct, 0.06, 0.80, 0.18)
		pos.TakeProfitPrice = refPrice * (1 + tpPct)
		changed = true
	}
	if strings.TrimSpace(invalidation) != "" {
		pos.Invalidation = strings.TrimSpace(invalidation)
		changed = true
	}
	if !changed {
		return pos, "", errors.New("broker: adjust_stops requires stop_loss_price/pct or take_profit_price/pct")
	}
	if err := s.store.UpsertTradingPosition(ctx, pos); err != nil {
		return nil, "", err
	}
	line := fmt.Sprintf("调整 %s(%s) 风控线: 止损 %s / 止盈 %s", pos.Name, pos.Symbol, market.FormatNum(pos.StopLossPrice), market.FormatNum(pos.TakeProfitPrice))
	return pos, line, nil
}

func clampFloat(v, lo, hi, def float64) float64 {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return def
	}
	return min(max(v, lo), hi)
}

func pickFloat(cond bool, a, b float64) float64 {
	if cond {
		return a
	}
	return b
}
