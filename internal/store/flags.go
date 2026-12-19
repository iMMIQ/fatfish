package store

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/iMMIQ/fatfish/internal/model"
)

const memberFlagCols = `id, channel_id, member_id, member_name, quote, category, keyword, status, check_after_at, expires_at, created_at, triggered_at`

// AddMemberFlag records a channel-scoped member flag, deduplicating identical category flags
// from the same member within 12h and pruning oldest active flags beyond maxActivePerChannel.
func (s *Store) AddMemberFlag(ctx context.Context, f *model.MemberFlag, maxActivePerChannel int) (bool, error) {
	if f == nil || f.ChannelID == "" || f.MemberID == "" || strings.TrimSpace(f.Quote) == "" {
		return false, nil
	}
	now := time.Now()
	if f.CreatedAt.IsZero() {
		f.CreatedAt = now
	}
	f.Category = cmp.Or(strings.TrimSpace(f.Category), "general")
	f.Status = cmp.Or(strings.TrimSpace(f.Status), "active")
	if f.ExpiresAt.IsZero() {
		f.ExpiresAt = f.CreatedAt.Add(10 * 24 * time.Hour)
	}
	dedupSince := f.CreatedAt.Add(-12 * time.Hour).UnixMilli()
	var added bool
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		exists, err := queryScalarOrZero[int](ctx, tx,
			`SELECT COUNT(*) FROM member_flags WHERE channel_id = ? AND member_id = ? AND category = ? AND status = 'active' AND created_at >= ?`,
			string(f.ChannelID), f.MemberID, f.Category, dedupSince)
		if err != nil {
			return err
		}
		if exists > 0 {
			return nil
		}
		id, err := execInsertID(ctx, tx,
			`INSERT INTO member_flags(channel_id, member_id, member_name, quote, category, keyword, status, check_after_at, expires_at, created_at, triggered_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			string(f.ChannelID), f.MemberID, f.MemberName, strings.TrimSpace(f.Quote), f.Category, strings.TrimSpace(f.Keyword),
			f.Status, toUnixMs(f.CheckAfterAt), toUnixMs(f.ExpiresAt), f.CreatedAt.UnixMilli(), toUnixMs(f.TriggeredAt))
		if err != nil {
			return err
		}
		f.ID = id
		if capN := defaultLimit(maxActivePerChannel, 30); capN > 0 {
			if _, err := tx.ExecContext(ctx, `
				UPDATE member_flags SET status = 'expired'
				WHERE channel_id = ? AND status = 'active'
				  AND id NOT IN (SELECT id FROM member_flags WHERE channel_id = ? AND status = 'active' ORDER BY created_at DESC, id DESC LIMIT ?)`,
				string(f.ChannelID), string(f.ChannelID), capN); err != nil {
				return err
			}
		}
		added = true
		return nil
	})
	return added, err
}

// ListActiveMemberFlags returns unexpired active flags for a specific member in a channel.
func (s *Store) ListActiveMemberFlags(ctx context.Context, ch model.ChannelID, memberID string, now time.Time, limit int) ([]model.MemberFlag, error) {
	return selectAll[model.MemberFlag](ctx, s.readDB,
		`SELECT `+memberFlagCols+` FROM member_flags
		 WHERE channel_id = ? AND member_id = ? AND status = 'active' AND (expires_at = 0 OR expires_at > ?)
		 ORDER BY created_at DESC, id DESC LIMIT ?`,
		string(ch), memberID, now.UnixMilli(), defaultLimit(limit, 8))
}

// ListChannelFlags lists flags in a channel, optionally filtered by status.
func (s *Store) ListChannelFlags(ctx context.Context, ch model.ChannelID, status string, limit int) ([]model.MemberFlag, error) {
	limit = defaultLimit(limit, 20)
	if status != "" {
		return selectAll[model.MemberFlag](ctx, s.readDB,
			`SELECT `+memberFlagCols+` FROM member_flags WHERE channel_id = ? AND status = ? ORDER BY created_at DESC, id DESC LIMIT ?`,
			string(ch), status, limit)
	}
	return selectAll[model.MemberFlag](ctx, s.readDB,
		`SELECT `+memberFlagCols+` FROM member_flags WHERE channel_id = ? ORDER BY created_at DESC, id DESC LIMIT ?`,
		string(ch), limit)
}

// ListDueFlags returns active flags whose scheduled check_after_at has passed and that have not expired.
func (s *Store) ListDueFlags(ctx context.Context, now time.Time, limit int) ([]model.MemberFlag, error) {
	ms := now.UnixMilli()
	return selectAll[model.MemberFlag](ctx, s.readDB,
		`SELECT `+memberFlagCols+` FROM member_flags
		 WHERE status = 'active' AND check_after_at > 0 AND check_after_at <= ? AND (expires_at = 0 OR expires_at > ?)
		 ORDER BY check_after_at ASC, id ASC LIMIT ?`,
		ms, ms, defaultLimit(limit, 5))
}

// MarkFlagStatus transitions a flag to busted/checked/expired (for system scheduler use).
func (s *Store) MarkFlagStatus(ctx context.Context, id int64, status string, triggeredAt time.Time) error {
	return s.exec(ctx, `UPDATE member_flags SET status = ?, triggered_at = ? WHERE id = ?`, status, toUnixMs(triggeredAt), id)
}

// MarkChannelFlagStatus transitions a flag scoped strictly to channel_id and returns rows affected.
func (s *Store) MarkChannelFlagStatus(ctx context.Context, ch model.ChannelID, id int64, status string, triggeredAt time.Time) (int64, error) {
	return execRowsAffected(ctx, s.writeDB, `UPDATE member_flags SET status = ?, triggered_at = ? WHERE id = ? AND channel_id = ?`,
		status, toUnixMs(triggeredAt), id, string(ch))
}

// ExpireStaleFlags marks overdue active flags as expired.
func (s *Store) ExpireStaleFlags(ctx context.Context, now time.Time) (int64, error) {
	return execRowsAffected(ctx, s.writeDB,
		`UPDATE member_flags SET status = 'expired' WHERE status = 'active' AND expires_at > 0 AND expires_at <= ?`,
		now.UnixMilli())
}

// ListChannelFlagsSince returns recent flags in a channel created or triggered since cutoff.
func (s *Store) ListChannelFlagsSince(ctx context.Context, ch model.ChannelID, since time.Time, limit int) ([]model.MemberFlag, error) {
	ms := since.UnixMilli()
	return selectAll[model.MemberFlag](ctx, s.readDB,
		`SELECT `+memberFlagCols+` FROM member_flags
		 WHERE channel_id = ? AND (created_at >= ? OR triggered_at >= ?)
		 ORDER BY CASE WHEN status = 'busted' THEN 0 ELSE 1 END, created_at DESC LIMIT ?`,
		string(ch), ms, ms, defaultLimit(limit, 12))
}

// GazetteMessageRow is a lightweight message projection for weekly gazette & comedy analytics.
type GazetteMessageRow struct {
	ID         int64  `db:"id"`
	SenderID   string `db:"sender_id"`
	SenderName string `db:"sender_name"`
	FromBot    bool   `db:"from_bot"`
	PlainText  string `db:"plain_text"`
	CreatedAt  int64  `db:"created_at"`
}

// ListMessagesRange returns the most recent lightweight message rows in a channel since cutoff,
// ordered ascending by (created_at, id) so binary searches on CreatedAt stay valid and newest rows are preserved.
func (s *Store) ListMessagesRange(ctx context.Context, ch model.ChannelID, since time.Time, limit int) ([]GazetteMessageRow, error) {
	rows, err := selectAll[GazetteMessageRow](ctx, s.readDB,
		`SELECT id, sender_id, sender_name, from_bot, plain_text, created_at
		 FROM messages WHERE channel_id = ? AND created_at >= ?
		 ORDER BY created_at DESC, id DESC LIMIT ?`,
		string(ch), since.UnixMilli(), defaultLimit(limit, 8000))
	if err != nil {
		return nil, err
	}
	slices.Reverse(rows)
	return rows, nil
}

// ListRecentDailyDigests returns the most recent N daily digest reports for a channel.
func (s *Store) ListRecentDailyDigests(ctx context.Context, ch model.ChannelID, sinceDayKey string, limit int) ([]model.DailyDigest, error) {
	return selectAll[model.DailyDigest](ctx, s.readDB,
		`SELECT channel_id, day_key, report, stats_json, created_at
		 FROM daily_digests WHERE channel_id = ? AND day_key >= ?
		 ORDER BY day_key DESC LIMIT ?`,
		string(ch), sinceDayKey, defaultLimit(limit, 7))
}

// DeliveryRow is a compact projection of deliveries for offline comedy/engagement analytics.
type DeliveryRow struct {
	ID        int64           `db:"id"`
	ChannelID model.ChannelID `db:"channel_id"`
	PlanJSON  string          `db:"plan_json"`
	CreatedAt int64           `db:"created_at"`
}

// ListDeliveriesSince returns recent deliveries (optionally filtered to one channel) since cutoff.
func (s *Store) ListDeliveriesSince(ctx context.Context, ch model.ChannelID, since time.Time, limit int) ([]DeliveryRow, error) {
	limit = defaultLimit(limit, 2000)
	if ch != "" {
		return selectAll[DeliveryRow](ctx, s.readDB,
			`SELECT id, channel_id, plan_json, created_at FROM deliveries WHERE channel_id = ? AND created_at >= ? ORDER BY created_at DESC LIMIT ?`,
			string(ch), since.UnixMilli(), limit)
	}
	return selectAll[DeliveryRow](ctx, s.readDB,
		`SELECT id, channel_id, plan_json, created_at FROM deliveries WHERE created_at >= ? ORDER BY created_at DESC LIMIT ?`,
		since.UnixMilli(), limit)
}
