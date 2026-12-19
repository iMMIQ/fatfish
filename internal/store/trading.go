package store

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/iMMIQ/fatfish/internal/model"
)

// --- Autonomous Paper-Trading Persistence ---

const tradingAccountCols = `initial_tokens, cash_tokens, tokens_per_cny, realized_pnl, total_fees,
	peak_nav_tokens, last_nav_tokens, max_drawdown_pct, win_trades, loss_trades, win_streak,
	paused, circuit_until, circuit_reason, mood_text, lessons_json,
	last_decision_slot, last_decision_at, last_review_week, last_nav_day, last_proactive_at,
	started_at, updated_at`

func (s *Store) GetTradingAccount(ctx context.Context) (*model.TradingAccount, error) {
	acct, err := selectOnePtr[model.TradingAccount](ctx, s.readDB, `SELECT `+tradingAccountCols+` FROM trading_account WHERE id = 1`)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return acct, err
}

// EnsureTradingAccount inserts the initial trading account row if missing (never overwriting an existing row)
// and returns the authoritative persisted account.
func (s *Store) EnsureTradingAccount(ctx context.Context, a *model.TradingAccount) (*model.TradingAccount, error) {
	if existing, err := s.GetTradingAccount(ctx); err != nil || existing != nil {
		return existing, err
	}
	if a == nil {
		return nil, nil
	}
	now := time.Now()
	if a.StartedAt.IsZero() {
		a.StartedAt = now
	}
	a.UpdatedAt = now
	if err := s.exec(ctx, `
		INSERT OR IGNORE INTO trading_account(id, `+tradingAccountCols+`)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.InitialTokens, a.CashTokens, a.TokensPerCNY, a.RealizedPnL, a.TotalFees,
		a.PeakNavTokens, a.LastNavTokens, a.MaxDrawdownPct, a.WinTrades, a.LossTrades, a.WinStreak,
		a.Paused, toUnixMs(a.CircuitUntil), a.CircuitReason, a.MoodText, cmp.Or(a.LessonsJSON, "[]"),
		a.LastDecisionSlot, toUnixMs(a.LastDecisionAt), a.LastReviewWeek, a.LastNavDay, toUnixMs(a.LastProactiveAt),
		toUnixMs(a.StartedAt), toUnixMs(a.UpdatedAt)); err != nil {
		return nil, err
	}
	return s.GetTradingAccount(ctx)
}

func (s *Store) SaveTradingAccount(ctx context.Context, a *model.TradingAccount) error {
	if a == nil {
		return nil
	}
	now := time.Now()
	if a.StartedAt.IsZero() {
		a.StartedAt = now
	}
	a.UpdatedAt = now
	return s.exec(ctx, `
		INSERT INTO trading_account(id, `+tradingAccountCols+`)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			initial_tokens = excluded.initial_tokens, cash_tokens = excluded.cash_tokens,
			tokens_per_cny = excluded.tokens_per_cny, realized_pnl = excluded.realized_pnl,
			total_fees = excluded.total_fees, peak_nav_tokens = excluded.peak_nav_tokens,
			last_nav_tokens = excluded.last_nav_tokens, max_drawdown_pct = excluded.max_drawdown_pct,
			win_trades = excluded.win_trades, loss_trades = excluded.loss_trades,
			win_streak = excluded.win_streak, paused = excluded.paused,
			circuit_until = excluded.circuit_until, circuit_reason = excluded.circuit_reason,
			mood_text = excluded.mood_text, lessons_json = excluded.lessons_json,
			last_decision_slot = excluded.last_decision_slot, last_decision_at = excluded.last_decision_at,
			last_review_week = excluded.last_review_week, last_nav_day = excluded.last_nav_day,
			last_proactive_at = excluded.last_proactive_at, started_at = excluded.started_at,
			updated_at = excluded.updated_at`,
		a.InitialTokens, a.CashTokens, a.TokensPerCNY, a.RealizedPnL, a.TotalFees,
		a.PeakNavTokens, a.LastNavTokens, a.MaxDrawdownPct, a.WinTrades, a.LossTrades, a.WinStreak,
		a.Paused, toUnixMs(a.CircuitUntil), a.CircuitReason, a.MoodText, cmp.Or(a.LessonsJSON, "[]"),
		a.LastDecisionSlot, toUnixMs(a.LastDecisionAt), a.LastReviewWeek, a.LastNavDay, toUnixMs(a.LastProactiveAt),
		toUnixMs(a.StartedAt), toUnixMs(a.UpdatedAt))
}

const tradingPositionCols = `symbol, name, market, currency, qty, sellable_qty, bought_today_qty, bought_day_key,
	avg_cost_local, avg_fx_to_cny, avg_cost_tokens, last_price, last_fx_to_cny, last_change_pct,
	high_water_price, stop_loss_price, take_profit_price, trailing_stop_pct, trailing_active,
	thesis, invalidation, pitch_id, opened_at, updated_at`

func (s *Store) ListTradingPositions(ctx context.Context) ([]model.TradingPosition, error) {
	return selectAll[model.TradingPosition](ctx, s.readDB, `SELECT `+tradingPositionCols+` FROM trading_positions ORDER BY (qty * last_price * last_fx_to_cny) DESC, opened_at ASC`)
}

func (s *Store) GetTradingPosition(ctx context.Context, symbol string) (*model.TradingPosition, error) {
	p, err := selectOnePtr[model.TradingPosition](ctx, s.readDB, `SELECT `+tradingPositionCols+` FROM trading_positions WHERE symbol = ?`, symbol)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return p, err
}

func (s *Store) UpsertTradingPosition(ctx context.Context, p *model.TradingPosition) error {
	if p == nil || p.Symbol == "" {
		return nil
	}
	now := time.Now()
	if p.OpenedAt.IsZero() {
		p.OpenedAt = now
	}
	p.UpdatedAt = now
	return s.exec(ctx, `
		INSERT INTO trading_positions(`+tradingPositionCols+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(symbol) DO UPDATE SET
			name = excluded.name, market = excluded.market, currency = excluded.currency,
			qty = excluded.qty, sellable_qty = excluded.sellable_qty,
			bought_today_qty = excluded.bought_today_qty, bought_day_key = excluded.bought_day_key,
			avg_cost_local = excluded.avg_cost_local, avg_fx_to_cny = excluded.avg_fx_to_cny,
			avg_cost_tokens = excluded.avg_cost_tokens, last_price = excluded.last_price,
			last_fx_to_cny = excluded.last_fx_to_cny, last_change_pct = excluded.last_change_pct,
			high_water_price = excluded.high_water_price, stop_loss_price = excluded.stop_loss_price,
			take_profit_price = excluded.take_profit_price, trailing_stop_pct = excluded.trailing_stop_pct,
			trailing_active = excluded.trailing_active, thesis = excluded.thesis,
			invalidation = excluded.invalidation, pitch_id = excluded.pitch_id,
			opened_at = excluded.opened_at, updated_at = excluded.updated_at`,
		p.Symbol, p.Name, p.Market, cmp.Or(p.Currency, "CNY"), p.Qty, p.SellableQty, p.BoughtTodayQty, p.BoughtDayKey,
		p.AvgCostLocal, p.AvgFXToCNY, p.AvgCostTokens, p.LastPrice, p.LastFXToCNY, p.LastChangePct,
		p.HighWaterPrice, p.StopLossPrice, p.TakeProfitPrice, p.TrailingStopPct, p.TrailingActive,
		p.Thesis, p.Invalidation, p.PitchID, toUnixMs(p.OpenedAt), toUnixMs(p.UpdatedAt))
}

// TradingFillCommit bundles all mutations of a filled buy/sell execution into one atomic SQLite transaction.
type TradingFillCommit struct {
	Account          *model.TradingAccount
	UpsertPosition   *model.TradingPosition
	DeleteSymbol     string
	Order            *model.TradingOrder
	SupersedePending *model.TradingOrder
	PitchID          int64
	PitchStatus      string
	PitchNote        string
	Now              time.Time
}

// CommitTradingFill atomically applies position upsert/delete, filled order insert, optional pending-order cancellation,
// optional pitch status update, and trading_account save inside a single transaction.
func (s *Store) CommitTradingFill(ctx context.Context, c TradingFillCommit) error {
	now := c.Now
	if now.IsZero() {
		now = time.Now()
	}
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if c.DeleteSymbol != "" {
			if _, err := tx.ExecContext(ctx, `DELETE FROM trading_positions WHERE symbol = ?`, c.DeleteSymbol); err != nil {
				return err
			}
		} else if p := c.UpsertPosition; p != nil && p.Symbol != "" {
			if p.OpenedAt.IsZero() {
				p.OpenedAt = now
			}
			p.UpdatedAt = now
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO trading_positions(`+tradingPositionCols+`)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(symbol) DO UPDATE SET
					name = excluded.name, market = excluded.market, currency = excluded.currency,
					qty = excluded.qty, sellable_qty = excluded.sellable_qty,
					bought_today_qty = excluded.bought_today_qty, bought_day_key = excluded.bought_day_key,
					avg_cost_local = excluded.avg_cost_local, avg_fx_to_cny = excluded.avg_fx_to_cny,
					avg_cost_tokens = excluded.avg_cost_tokens, last_price = excluded.last_price,
					last_fx_to_cny = excluded.last_fx_to_cny, last_change_pct = excluded.last_change_pct,
					high_water_price = excluded.high_water_price, stop_loss_price = excluded.stop_loss_price,
					take_profit_price = excluded.take_profit_price, trailing_stop_pct = excluded.trailing_stop_pct,
					trailing_active = excluded.trailing_active, thesis = excluded.thesis,
					invalidation = excluded.invalidation, pitch_id = excluded.pitch_id,
					opened_at = excluded.opened_at, updated_at = excluded.updated_at`,
				p.Symbol, p.Name, p.Market, cmp.Or(p.Currency, "CNY"), p.Qty, p.SellableQty, p.BoughtTodayQty, p.BoughtDayKey,
				p.AvgCostLocal, p.AvgFXToCNY, p.AvgCostTokens, p.LastPrice, p.LastFXToCNY, p.LastChangePct,
				p.HighWaterPrice, p.StopLossPrice, p.TakeProfitPrice, p.TrailingStopPct, p.TrailingActive,
				p.Thesis, p.Invalidation, p.PitchID, toUnixMs(p.OpenedAt), toUnixMs(p.UpdatedAt)); err != nil {
				return err
			}
		}
		if o := c.Order; o != nil {
			if o.CreatedAt.IsZero() {
				o.CreatedAt = now
			}
			id, err := execInsertID(ctx, tx, `
				INSERT INTO trading_orders(symbol, name, market, currency, side, order_type, qty, limit_price, fill_price,
					fx_to_cny, notional_tokens, fee_tokens, slippage_bps, realized_pnl, realized_pnl_pct,
					stop_loss_price, take_profit_price, trailing_stop_pct, status, trigger_source,
					thesis, invalidation, reason, pitch_id, expires_at, created_at, filled_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				o.Symbol, o.Name, o.Market, cmp.Or(o.Currency, "CNY"), o.Side, cmp.Or(o.OrderType, "market"),
				o.Qty, o.LimitPrice, o.FillPrice, o.FXToCNY, o.NotionalTokens, o.FeeTokens, o.SlippageBps,
				o.RealizedPnL, o.RealizedPnLPct, o.StopLossPrice, o.TakeProfitPrice, o.TrailingStopPct,
				cmp.Or(o.Status, "filled"), cmp.Or(o.TriggerSource, "llm"), o.Thesis, o.Invalidation, o.Reason,
				o.PitchID, toUnixMs(o.ExpiresAt), o.CreatedAt.UnixMilli(), toUnixMs(o.FilledAt))
			if err != nil {
				return err
			}
			o.ID = id
		}
		if sup := c.SupersedePending; sup != nil && sup.ID > 0 {
			reason := sup.Reason
			if c.Order != nil && c.Order.ID > 0 && reason == "" {
				reason = "限价单已撮合转成交"
			}
			if _, err := tx.ExecContext(ctx, `UPDATE trading_orders SET status = ?, reason = ? WHERE id = ? AND status = 'pending'`,
				cmp.Or(sup.Status, "cancelled"), reason, sup.ID); err != nil {
				return err
			}
		}
		if c.PitchID > 0 && c.PitchStatus != "" {
			if _, err := tx.ExecContext(ctx, `UPDATE trading_pitches SET status = ?, decision_note = ?, evaluated_at = ? WHERE id = ?`,
				c.PitchStatus, c.PitchNote, now.UnixMilli(), c.PitchID); err != nil {
				return err
			}
		}
		if a := c.Account; a != nil {
			if a.StartedAt.IsZero() {
				a.StartedAt = now
			}
			a.UpdatedAt = now
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO trading_account(id, `+tradingAccountCols+`)
				VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(id) DO UPDATE SET
					initial_tokens = excluded.initial_tokens, cash_tokens = excluded.cash_tokens,
					tokens_per_cny = excluded.tokens_per_cny, realized_pnl = excluded.realized_pnl,
					total_fees = excluded.total_fees, peak_nav_tokens = excluded.peak_nav_tokens,
					last_nav_tokens = excluded.last_nav_tokens, max_drawdown_pct = excluded.max_drawdown_pct,
					win_trades = excluded.win_trades, loss_trades = excluded.loss_trades,
					win_streak = excluded.win_streak, paused = excluded.paused,
					circuit_until = excluded.circuit_until, circuit_reason = excluded.circuit_reason,
					mood_text = excluded.mood_text, lessons_json = excluded.lessons_json,
					last_decision_slot = excluded.last_decision_slot, last_decision_at = excluded.last_decision_at,
					last_review_week = excluded.last_review_week, last_nav_day = excluded.last_nav_day,
					last_proactive_at = excluded.last_proactive_at, started_at = excluded.started_at,
					updated_at = excluded.updated_at`,
				a.InitialTokens, a.CashTokens, a.TokensPerCNY, a.RealizedPnL, a.TotalFees,
				a.PeakNavTokens, a.LastNavTokens, a.MaxDrawdownPct, a.WinTrades, a.LossTrades, a.WinStreak,
				a.Paused, toUnixMs(a.CircuitUntil), a.CircuitReason, a.MoodText, cmp.Or(a.LessonsJSON, "[]"),
				a.LastDecisionSlot, toUnixMs(a.LastDecisionAt), a.LastReviewWeek, a.LastNavDay, toUnixMs(a.LastProactiveAt),
				toUnixMs(a.StartedAt), toUnixMs(a.UpdatedAt)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) DeleteTradingPosition(ctx context.Context, symbol string) error {
	return s.exec(ctx, `DELETE FROM trading_positions WHERE symbol = ?`, symbol)
}

const tradingOrderCols = `id, symbol, name, market, currency, side, order_type, qty, limit_price, fill_price,
	fx_to_cny, notional_tokens, fee_tokens, slippage_bps, realized_pnl, realized_pnl_pct,
	stop_loss_price, take_profit_price, trailing_stop_pct, status, trigger_source,
	thesis, invalidation, reason, pitch_id, expires_at, created_at, filled_at`

func (s *Store) AddTradingOrder(ctx context.Context, o *model.TradingOrder) (err error) {
	if o == nil {
		return nil
	}
	if o.CreatedAt.IsZero() {
		o.CreatedAt = time.Now()
	}
	o.ID, err = execInsertID(ctx, s.writeDB, `
		INSERT INTO trading_orders(symbol, name, market, currency, side, order_type, qty, limit_price, fill_price,
			fx_to_cny, notional_tokens, fee_tokens, slippage_bps, realized_pnl, realized_pnl_pct,
			stop_loss_price, take_profit_price, trailing_stop_pct, status, trigger_source,
			thesis, invalidation, reason, pitch_id, expires_at, created_at, filled_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		o.Symbol, o.Name, o.Market, cmp.Or(o.Currency, "CNY"), o.Side, cmp.Or(o.OrderType, "market"),
		o.Qty, o.LimitPrice, o.FillPrice, o.FXToCNY, o.NotionalTokens, o.FeeTokens, o.SlippageBps,
		o.RealizedPnL, o.RealizedPnLPct, o.StopLossPrice, o.TakeProfitPrice, o.TrailingStopPct,
		cmp.Or(o.Status, "pending"), cmp.Or(o.TriggerSource, "llm"), o.Thesis, o.Invalidation, o.Reason,
		o.PitchID, toUnixMs(o.ExpiresAt), o.CreatedAt.UnixMilli(), toUnixMs(o.FilledAt))
	return err
}

func (s *Store) UpdateTradingOrder(ctx context.Context, o *model.TradingOrder) error {
	if o == nil || o.ID <= 0 {
		return nil
	}
	return s.exec(ctx, `
		UPDATE trading_orders SET
			qty = ?, fill_price = ?, fx_to_cny = ?, notional_tokens = ?, fee_tokens = ?, slippage_bps = ?,
			realized_pnl = ?, realized_pnl_pct = ?, status = ?, trigger_source = ?, reason = ?, filled_at = ?
		WHERE id = ?`,
		o.Qty, o.FillPrice, o.FXToCNY, o.NotionalTokens, o.FeeTokens, o.SlippageBps,
		o.RealizedPnL, o.RealizedPnLPct, o.Status, o.TriggerSource, o.Reason, toUnixMs(o.FilledAt), o.ID)
}

func (s *Store) GetTradingOrder(ctx context.Context, id int64) (*model.TradingOrder, error) {
	o, err := selectOnePtr[model.TradingOrder](ctx, s.readDB, `SELECT `+tradingOrderCols+` FROM trading_orders WHERE id = ?`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return o, err
}

func (s *Store) ListTradingOrders(ctx context.Context, status string, limit int) ([]model.TradingOrder, error) {
	limit = defaultLimit(limit, 30)
	if status != "" {
		return selectAll[model.TradingOrder](ctx, s.readDB,
			`SELECT `+tradingOrderCols+` FROM trading_orders WHERE status = ? ORDER BY created_at DESC, id DESC LIMIT ?`, status, limit)
	}
	return selectAll[model.TradingOrder](ctx, s.readDB,
		`SELECT `+tradingOrderCols+` FROM trading_orders ORDER BY CASE WHEN filled_at > 0 THEN filled_at ELSE created_at END DESC, id DESC LIMIT ?`, limit)
}

func (s *Store) CountFilledTradesSince(ctx context.Context, since time.Time) (int, error) {
	return queryScalarOrZero[int](ctx, s.readDB,
		`SELECT COUNT(*) FROM trading_orders WHERE status = 'filled' AND filled_at >= ?`, since.UnixMilli())
}

const tradingNavCols = `day_key, nav_tokens, cash_tokens, equity_tokens, return_pct, drawdown_pct, bench_cn, bench_us, bench_btc, holdings_count, created_at`

func (s *Store) UpsertTradingNav(ctx context.Context, pt model.TradingNavPoint) error {
	if pt.DayKey == "" {
		return nil
	}
	if pt.CreatedAt.IsZero() {
		pt.CreatedAt = time.Now()
	}
	return s.exec(ctx, `
		INSERT INTO trading_nav_history(`+tradingNavCols+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(day_key) DO UPDATE SET
			nav_tokens = excluded.nav_tokens, cash_tokens = excluded.cash_tokens, equity_tokens = excluded.equity_tokens,
			return_pct = excluded.return_pct, drawdown_pct = excluded.drawdown_pct,
			bench_cn = CASE WHEN excluded.bench_cn > 0 THEN excluded.bench_cn ELSE trading_nav_history.bench_cn END,
			bench_us = CASE WHEN excluded.bench_us > 0 THEN excluded.bench_us ELSE trading_nav_history.bench_us END,
			bench_btc = CASE WHEN excluded.bench_btc > 0 THEN excluded.bench_btc ELSE trading_nav_history.bench_btc END,
			holdings_count = excluded.holdings_count, created_at = excluded.created_at`,
		pt.DayKey, pt.NavTokens, pt.CashTokens, pt.EquityTokens, pt.ReturnPct, pt.DrawdownPct,
		pt.BenchCN, pt.BenchUS, pt.BenchBTC, pt.HoldingsCount, pt.CreatedAt.UnixMilli())
}

func (s *Store) ListTradingNavHistory(ctx context.Context, limit int) ([]model.TradingNavPoint, error) {
	rows, err := selectAll[model.TradingNavPoint](ctx, s.readDB,
		`SELECT `+tradingNavCols+` FROM trading_nav_history ORDER BY day_key DESC LIMIT ?`, defaultLimit(limit, 180))
	if err != nil {
		return nil, err
	}
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
	return rows, nil
}

const tradingJournalCols = `id, kind, symbol, market_view, diary, decision_json, risk_notes, nav_tokens, created_at`

func (s *Store) AddTradingJournal(ctx context.Context, e *model.TradingJournalEntry) (err error) {
	if e == nil {
		return nil
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now()
	}
	e.ID, err = execInsertID(ctx, s.writeDB,
		`INSERT INTO trading_journal(kind, symbol, market_view, diary, decision_json, risk_notes, nav_tokens, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		cmp.Or(e.Kind, "decision"), e.Symbol, e.MarketView, e.Diary, e.DecisionJSON, e.RiskNotes, e.NavTokens, e.CreatedAt.UnixMilli())
	return err
}

func (s *Store) ListTradingJournal(ctx context.Context, limit int) ([]model.TradingJournalEntry, error) {
	return selectAll[model.TradingJournalEntry](ctx, s.readDB,
		`SELECT `+tradingJournalCols+` FROM trading_journal ORDER BY created_at DESC, id DESC LIMIT ?`, defaultLimit(limit, 20))
}

const tradingPitchCols = `id, channel_id, member_id, member_name, symbol, name, market, note, pitch_price, status, decision_note, outcome_notified, created_at, evaluated_at`

func (s *Store) AddTradingPitch(ctx context.Context, p *model.TradingPitch) (err error) {
	if p == nil {
		return nil
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = time.Now()
	}
	p.ID, err = execInsertID(ctx, s.writeDB,
		`INSERT INTO trading_pitches(channel_id, member_id, member_name, symbol, name, market, note, pitch_price, status, decision_note, outcome_notified, created_at, evaluated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(p.ChannelID), p.MemberID, p.MemberName, p.Symbol, p.Name, p.Market, p.Note, p.PitchPrice,
		cmp.Or(p.Status, "pending"), p.DecisionNote, p.OutcomeNotified, p.CreatedAt.UnixMilli(), toUnixMs(p.EvaluatedAt))
	return err
}

func (s *Store) GetTradingPitch(ctx context.Context, id int64) (*model.TradingPitch, error) {
	p, err := selectOnePtr[model.TradingPitch](ctx, s.readDB, `SELECT `+tradingPitchCols+` FROM trading_pitches WHERE id = ?`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return p, err
}

func (s *Store) ListTradingPitches(ctx context.Context, status string, limit int) ([]model.TradingPitch, error) {
	limit = defaultLimit(limit, 30)
	if status != "" {
		return selectAll[model.TradingPitch](ctx, s.readDB,
			`SELECT `+tradingPitchCols+` FROM trading_pitches WHERE status = ? ORDER BY created_at ASC, id ASC LIMIT ?`, status, limit)
	}
	return selectAll[model.TradingPitch](ctx, s.readDB,
		`SELECT `+tradingPitchCols+` FROM trading_pitches ORDER BY created_at DESC, id DESC LIMIT ?`, limit)
}

func (s *Store) ListUnnotifiedRejectedPitches(ctx context.Context, limit int) ([]model.TradingPitch, error) {
	return selectAll[model.TradingPitch](ctx, s.readDB,
		`SELECT `+tradingPitchCols+` FROM trading_pitches WHERE status = 'rejected' AND outcome_notified = 0 ORDER BY created_at ASC, id ASC LIMIT ?`,
		defaultLimit(limit, 12))
}

// ListChannelTradingPitches returns strictly channel-scoped member pitches (never leaking across channels).
func (s *Store) ListChannelTradingPitches(ctx context.Context, ch model.ChannelID, limit int) ([]model.TradingPitch, error) {
	return selectAll[model.TradingPitch](ctx, s.readDB,
		`SELECT `+tradingPitchCols+` FROM trading_pitches WHERE channel_id = ? ORDER BY created_at DESC, id DESC LIMIT ?`,
		string(ch), defaultLimit(limit, 10))
}

func (s *Store) UpdateTradingPitchStatus(ctx context.Context, id int64, status, decisionNote string, evaluatedAt time.Time) error {
	return s.exec(ctx,
		`UPDATE trading_pitches SET status = ?, decision_note = CASE WHEN ? != '' THEN ? ELSE decision_note END, evaluated_at = CASE WHEN ? > 0 THEN ? ELSE evaluated_at END WHERE id = ?`,
		status, decisionNote, decisionNote, toUnixMs(evaluatedAt), toUnixMs(evaluatedAt), id)
}

func (s *Store) MarkTradingPitchNotified(ctx context.Context, id int64) error {
	return s.exec(ctx, `UPDATE trading_pitches SET outcome_notified = 1 WHERE id = ?`, id)
}

const tradingWatchCols = `symbol, name, market, note, source, added_at, updated_at`

func (s *Store) UpsertTradingWatch(ctx context.Context, w model.TradingWatchItem) error {
	if w.Symbol == "" {
		return nil
	}
	now := time.Now()
	if w.AddedAt.IsZero() {
		w.AddedAt = now
	}
	w.UpdatedAt = now
	return s.exec(ctx, `
		INSERT INTO trading_watchlist(`+tradingWatchCols+`) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(symbol) DO UPDATE SET
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE trading_watchlist.name END,
			market = CASE WHEN excluded.market != '' THEN excluded.market ELSE trading_watchlist.market END,
			note = CASE WHEN excluded.note != '' THEN excluded.note ELSE trading_watchlist.note END,
			source = excluded.source, updated_at = excluded.updated_at`,
		w.Symbol, w.Name, w.Market, w.Note, cmp.Or(w.Source, "llm"), w.AddedAt.UnixMilli(), w.UpdatedAt.UnixMilli())
}

func (s *Store) DeleteTradingWatch(ctx context.Context, symbol string) error {
	return s.exec(ctx, `DELETE FROM trading_watchlist WHERE symbol = ?`, symbol)
}

func (s *Store) ListTradingWatchlist(ctx context.Context, limit int) ([]model.TradingWatchItem, error) {
	return selectAll[model.TradingWatchItem](ctx, s.readDB,
		`SELECT `+tradingWatchCols+` FROM trading_watchlist ORDER BY updated_at DESC LIMIT ?`, defaultLimit(limit, 30))
}

// ResetTradingLedger wipes all paper-trading positions/orders/history/journal and re-seeds the account atomically.
func (s *Store) ResetTradingLedger(ctx context.Context, initialTokens, tokensPerCNY float64) (*model.TradingAccount, error) {
	now := time.Now()
	acct := &model.TradingAccount{
		InitialTokens: initialTokens,
		CashTokens:    initialTokens,
		TokensPerCNY:  tokensPerCNY,
		PeakNavTokens: initialTokens,
		LastNavTokens: initialTokens,
		LessonsJSON:   "[]",
		StartedAt:     now,
		UpdatedAt:     now,
	}
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for _, q := range []string{
			`DELETE FROM trading_positions`,
			`DELETE FROM trading_orders`,
			`DELETE FROM trading_nav_history`,
			`DELETE FROM trading_journal`,
			`DELETE FROM trading_pitches`,
			`DELETE FROM trading_watchlist`,
			`DELETE FROM trading_account`,
		} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, `
			INSERT INTO trading_account(id, `+tradingAccountCols+`)
			VALUES (1, ?, ?, ?, 0, 0, ?, ?, 0, 0, 0, 0, 0, 0, '', '', '[]', '', 0, '', '', 0, ?, ?)`,
			acct.InitialTokens, acct.CashTokens, acct.TokensPerCNY, acct.PeakNavTokens, acct.LastNavTokens,
			now.UnixMilli(), now.UnixMilli())
		return err
	})
	return acct, err
}
