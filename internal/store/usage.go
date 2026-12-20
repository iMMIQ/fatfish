package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// APIUsageRow aggregates daily API calls, tokens, errors, and latency by (day, provider, role, model, sku).
type APIUsageRow struct {
	DayKey           string `db:"day_key" json:"day_key"`
	Provider         string `db:"provider" json:"provider"`
	Role             string `db:"role" json:"role"`
	ModelID          string `db:"model_id" json:"model_id"`
	SKU              string `db:"sku" json:"sku"`
	Calls            int64  `db:"calls" json:"calls"`
	Errors           int64  `db:"errors" json:"errors"`
	PromptTokens     int64  `db:"prompt_tokens" json:"prompt_tokens"`
	CachedTokens     int64  `db:"cached_tokens" json:"cached_tokens"`
	CompletionTokens int64  `db:"completion_tokens" json:"completion_tokens"`
	LatencyMs        int64  `db:"latency_ms" json:"latency_ms"`
	UpdatedAt        int64  `db:"updated_at" json:"updated_at"`
}

// BillingSnapshot caches an external provider quota or official billing export snapshot.
type BillingSnapshot struct {
	Provider    string `db:"provider" json:"provider"`
	PeriodKey   string `db:"period_key" json:"period_key"`
	PayloadJSON string `db:"payload_json" json:"payload_json"`
	ErrorText   string `db:"error_text" json:"error_text"`
	FetchedAt   int64  `db:"fetched_at" json:"fetched_at"`
}

// LegacyKVRow summarizes historical kv_metrics entries grouped by model_id.
type LegacyKVRow struct {
	ModelID          string `db:"model_id" json:"model_id"`
	Calls            int64  `db:"calls" json:"calls"`
	PromptTokens     int64  `db:"prompt_tokens" json:"prompt_tokens"`
	CachedTokens     int64  `db:"cached_tokens" json:"cached_tokens"`
	CompletionTokens int64  `db:"completion_tokens" json:"completion_tokens"`
}

// AddAPIUsage atomically increments a daily usage bucket in SQLite.
func (s *Store) AddAPIUsage(ctx context.Context, r APIUsageRow) error {
	if s == nil || r.DayKey == "" || r.Provider == "" || r.SKU == "" {
		return nil
	}
	now := time.Now().UnixMilli()
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO api_usage_daily (day_key, provider, role, model_id, sku, calls, errors, prompt_tokens, cached_tokens, completion_tokens, latency_ms, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(day_key, provider, role, model_id, sku) DO UPDATE SET
			calls             = calls + excluded.calls,
			errors            = errors + excluded.errors,
			prompt_tokens     = prompt_tokens + excluded.prompt_tokens,
			cached_tokens     = cached_tokens + excluded.cached_tokens,
			completion_tokens = completion_tokens + excluded.completion_tokens,
			latency_ms        = latency_ms + excluded.latency_ms,
			updated_at        = excluded.updated_at`,
		r.DayKey, r.Provider, r.Role, r.ModelID, r.SKU,
		r.Calls, r.Errors, r.PromptTokens, r.CachedTokens, r.CompletionTokens, r.LatencyMs, now)
	return err
}

// ListAPIUsageGrouped aggregates usage rows across [fromDay, toDay] grouped by (provider, role, model_id, sku).
func (s *Store) ListAPIUsageGrouped(ctx context.Context, fromDay, toDay string) ([]APIUsageRow, error) {
	if s == nil {
		return nil, nil
	}
	var out []APIUsageRow
	err := s.readDB.SelectContext(ctx, &out, `
		SELECT '' AS day_key, provider, role, model_id, sku,
		       SUM(calls) AS calls, SUM(errors) AS errors,
		       SUM(prompt_tokens) AS prompt_tokens, SUM(cached_tokens) AS cached_tokens,
		       SUM(completion_tokens) AS completion_tokens, SUM(latency_ms) AS latency_ms,
		       MAX(updated_at) AS updated_at
		FROM api_usage_daily
		WHERE day_key >= ? AND day_key <= ?
		GROUP BY provider, role, model_id, sku
		ORDER BY SUM(prompt_tokens) DESC, SUM(calls) DESC`, fromDay, toDay)
	return out, err
}

// GetMonthProviderSKUCalls sums calls in the calendar month prefix ("YYYY-MM") for a provider+SKU.
func (s *Store) GetMonthProviderSKUCalls(ctx context.Context, monthPrefix, provider, sku string) (int64, error) {
	if s == nil || monthPrefix == "" || provider == "" || sku == "" {
		return 0, nil
	}
	var total int64
	err := s.readDB.GetContext(ctx, &total, `
		SELECT COALESCE(SUM(calls), 0) FROM api_usage_daily
		WHERE day_key LIKE ? AND provider = ? AND sku = ?`, monthPrefix+"-%", provider, sku)
	return total, err
}

// SaveBillingSnapshot upserts an external quota or BigQuery billing snapshot.
func (s *Store) SaveBillingSnapshot(ctx context.Context, snap BillingSnapshot) error {
	if s == nil || snap.Provider == "" || snap.PeriodKey == "" {
		return nil
	}
	ts := snap.FetchedAt
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO billing_snapshots (provider, period_key, payload_json, error_text, fetched_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(provider, period_key) DO UPDATE SET
			payload_json = excluded.payload_json,
			error_text   = excluded.error_text,
			fetched_at   = excluded.fetched_at`,
		snap.Provider, snap.PeriodKey, snap.PayloadJSON, snap.ErrorText, ts)
	return err
}

// GetBillingSnapshot fetches a cached external snapshot (nil, nil if absent).
func (s *Store) GetBillingSnapshot(ctx context.Context, provider, periodKey string) (*BillingSnapshot, error) {
	if s == nil {
		return nil, nil
	}
	var snap BillingSnapshot
	err := s.readDB.GetContext(ctx, &snap, `SELECT * FROM billing_snapshots WHERE provider = ? AND period_key = ?`, provider, periodKey)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

// ListLegacyKVUsageSummary summarizes historical kv_metrics since sinceMs (for transition visibility).
func (s *Store) ListLegacyKVUsageSummary(ctx context.Context, sinceMs int64) ([]LegacyKVRow, error) {
	if s == nil {
		return nil, nil
	}
	var out []LegacyKVRow
	err := s.readDB.SelectContext(ctx, &out, `
		SELECT model_id, COUNT(*) AS calls,
		       COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
		       COALESCE(SUM(cached_tokens), 0) AS cached_tokens,
		       COALESCE(SUM(completion_tokens), 0) AS completion_tokens
		FROM kv_metrics
		WHERE created_at >= ?
		GROUP BY model_id
		ORDER BY SUM(prompt_tokens) DESC`, sinceMs)
	return out, err
}

// PruneAPIUsage deletes daily usage rows older than cutoffDay ("YYYY-MM-DD").
func (s *Store) PruneAPIUsage(ctx context.Context, cutoffDay string) error {
	if s == nil || cutoffDay == "" {
		return nil
	}
	_, err := s.writeDB.ExecContext(ctx, `DELETE FROM api_usage_daily WHERE day_key < ?`, cutoffDay)
	return err
}
