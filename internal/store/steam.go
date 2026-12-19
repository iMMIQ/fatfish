package store

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/iMMIQ/fatfish/internal/model"
)

const (
	steamGameCols = `app_id, itad_id, name_cn, name_en, app_type, header_url, short_desc, release_date,
		currency, is_free, initial_fen, final_fen, discount_pct, review_score_desc, review_pct, review_total,
		hist_low_fen, hist_low_cut, hist_low_at, hist_low_source, hist_updated_at, observed_low_fen, observed_low_at, updated_at`
	steamWatchCols = `id, channel_id, creator_id, creator_name, app_id, game_name, mode,
		target_price_fen, min_discount_pct, note, enabled, last_in_sale, last_notified_price_fen,
		last_notified_at, created_at, updated_at`
)

// GetSteamGame loads a cached Steam game record by AppID (returns nil, nil if absent).
func (s *Store) GetSteamGame(ctx context.Context, appID int64) (*model.SteamGame, error) {
	if appID <= 0 {
		return nil, nil
	}
	g, err := selectOnePtr[model.SteamGame](ctx, s.readDB, `SELECT `+steamGameCols+` FROM steam_games WHERE app_id = ?`, appID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return g, err
}

// GetSteamGames loads multiple cached Steam games by AppID into a map.
func (s *Store) GetSteamGames(ctx context.Context, appIDs []int64) (map[int64]*model.SteamGame, error) {
	out := make(map[int64]*model.SteamGame, len(appIDs))
	if len(appIDs) == 0 {
		return out, nil
	}
	rows, err := selectAll[model.SteamGame](ctx, s.readDB, `SELECT `+steamGameCols+` FROM steam_games WHERE app_id IN (?)`, appIDs)
	if err != nil {
		return nil, err
	}
	for i := range rows {
		g := rows[i]
		out[g.AppID] = &g
	}
	return out, nil
}

// UpsertSteamGame persists or merges a SteamGame record while preserving monotonically lower observed_low_fen
// and non-empty historical low fields when partial updates occur.
func (s *Store) UpsertSteamGame(ctx context.Context, g *model.SteamGame) error {
	if g == nil || g.AppID <= 0 {
		return errors.New("store: invalid steam game")
	}
	now := cmp.Or(toUnixMs(g.UpdatedAt), nowMs())
	if g.FinalFen > 0 && !g.IsFree {
		if g.ObservedLowFen <= 0 || g.FinalFen < g.ObservedLowFen {
			g.ObservedLowFen = g.FinalFen
			g.ObservedLowAt = time.UnixMilli(now)
		}
	}
	return s.exec(ctx, `
		INSERT INTO steam_games (
			app_id, itad_id, name_cn, name_en, app_type, header_url, short_desc, release_date,
			currency, is_free, initial_fen, final_fen, discount_pct, review_score_desc, review_pct, review_total,
			hist_low_fen, hist_low_cut, hist_low_at, hist_low_source, hist_updated_at,
			observed_low_fen, observed_low_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(app_id) DO UPDATE SET
			itad_id           = CASE WHEN excluded.itad_id != '' THEN excluded.itad_id ELSE steam_games.itad_id END,
			name_cn           = CASE WHEN excluded.name_cn != '' THEN excluded.name_cn ELSE steam_games.name_cn END,
			name_en           = CASE WHEN excluded.name_en != '' THEN excluded.name_en ELSE steam_games.name_en END,
			app_type          = CASE WHEN excluded.app_type != '' THEN excluded.app_type ELSE steam_games.app_type END,
			header_url        = CASE WHEN excluded.header_url != '' THEN excluded.header_url ELSE steam_games.header_url END,
			short_desc        = CASE WHEN excluded.short_desc != '' THEN excluded.short_desc ELSE steam_games.short_desc END,
			release_date      = CASE WHEN excluded.release_date != '' THEN excluded.release_date ELSE steam_games.release_date END,
			currency          = CASE WHEN excluded.currency != '' THEN excluded.currency ELSE steam_games.currency END,
			is_free           = excluded.is_free,
			initial_fen       = CASE WHEN excluded.initial_fen > 0 OR excluded.is_free = 1 THEN excluded.initial_fen ELSE steam_games.initial_fen END,
			final_fen         = CASE WHEN excluded.final_fen > 0 OR excluded.is_free = 1 THEN excluded.final_fen ELSE steam_games.final_fen END,
			discount_pct      = CASE WHEN excluded.final_fen > 0 OR excluded.is_free = 1 THEN excluded.discount_pct ELSE steam_games.discount_pct END,
			review_score_desc = CASE WHEN excluded.review_score_desc != '' THEN excluded.review_score_desc ELSE steam_games.review_score_desc END,
			review_pct        = CASE WHEN excluded.review_total > 0 THEN excluded.review_pct ELSE steam_games.review_pct END,
			review_total      = CASE WHEN excluded.review_total > 0 THEN excluded.review_total ELSE steam_games.review_total END,
			hist_low_fen      = CASE WHEN excluded.hist_low_fen > 0 THEN excluded.hist_low_fen ELSE steam_games.hist_low_fen END,
			hist_low_cut      = CASE WHEN excluded.hist_low_fen > 0 THEN excluded.hist_low_cut ELSE steam_games.hist_low_cut END,
			hist_low_at       = CASE WHEN excluded.hist_low_fen > 0 AND excluded.hist_low_at > 0 THEN excluded.hist_low_at ELSE steam_games.hist_low_at END,
			hist_low_source   = CASE WHEN excluded.hist_low_source != '' THEN excluded.hist_low_source ELSE steam_games.hist_low_source END,
			hist_updated_at   = CASE WHEN excluded.hist_updated_at > 0 THEN excluded.hist_updated_at ELSE steam_games.hist_updated_at END,
			observed_low_fen  = CASE
				WHEN excluded.observed_low_fen > 0 AND (steam_games.observed_low_fen <= 0 OR excluded.observed_low_fen < steam_games.observed_low_fen) THEN excluded.observed_low_fen
				ELSE steam_games.observed_low_fen
			END,
			observed_low_at   = CASE
				WHEN excluded.observed_low_fen > 0 AND (steam_games.observed_low_fen <= 0 OR excluded.observed_low_fen < steam_games.observed_low_fen) THEN excluded.observed_low_at
				ELSE steam_games.observed_low_at
			END,
			updated_at        = excluded.updated_at`,
		g.AppID, strings.TrimSpace(g.ITADID), strings.TrimSpace(g.NameCN), strings.TrimSpace(g.NameEN),
		cmp.Or(strings.TrimSpace(g.AppType), "game"), strings.TrimSpace(g.HeaderURL),
		strings.TrimSpace(g.ShortDesc), strings.TrimSpace(g.ReleaseDate), cmp.Or(strings.TrimSpace(g.Currency), "CNY"),
		pick(g.IsFree, 1, 0), g.InitialFen, g.FinalFen, g.DiscountPct,
		strings.TrimSpace(g.ReviewScoreDesc), g.ReviewPct, g.ReviewTotal,
		g.HistLowFen, g.HistLowCut, toUnixMs(g.HistLowAt), strings.TrimSpace(g.HistLowSource), toUnixMs(g.HistUpdatedAt),
		g.ObservedLowFen, toUnixMs(g.ObservedLowAt), now)
}

// UpsertSteamWatch creates or updates a strictly channel-scoped Steam watchlist entry.
// Returns (watch, updatedExisting, error). Enforces maxPerChannel for new entries.
func (s *Store) UpsertSteamWatch(ctx context.Context, w *model.SteamWatch, maxPerChannel int) (*model.SteamWatch, bool, error) {
	if w == nil || w.ChannelID == "" || w.AppID <= 0 {
		return nil, false, errors.New("store: invalid steam watch")
	}
	now := time.Now()
	nowMilli := now.UnixMilli()
	var updated bool
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		existing, err := selectOnePtr[model.SteamWatch](ctx, tx,
			`SELECT `+steamWatchCols+` FROM steam_watches WHERE channel_id = ? AND app_id = ?`,
			string(w.ChannelID), w.AppID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if existing != nil {
			updated = true
			w.ID = existing.ID
			w.CreatedAt = existing.CreatedAt
			w.UpdatedAt = now
			// Reset notification price when user explicitly updates target/mode so new rules can fire cleanly.
			resetNotif := existing.Mode != w.Mode || existing.TargetPriceFen != w.TargetPriceFen || existing.MinDiscountPct != w.MinDiscountPct || !existing.Enabled
			lastPrice := existing.LastNotifiedPriceFen
			lastAt := toUnixMs(existing.LastNotifiedAt)
			if resetNotif {
				lastPrice, lastAt = 0, 0
			}
			_, err = tx.ExecContext(ctx, `
				UPDATE steam_watches
				SET creator_id = ?, creator_name = ?, game_name = ?, mode = ?,
				    target_price_fen = ?, min_discount_pct = ?, note = ?, enabled = 1,
				    last_notified_price_fen = ?, last_notified_at = ?, updated_at = ?
				WHERE id = ?`,
				w.CreatorID, strings.TrimSpace(w.CreatorName), strings.TrimSpace(w.GameName), w.Mode,
				w.TargetPriceFen, w.MinDiscountPct, strings.TrimSpace(w.Note),
				lastPrice, lastAt, nowMilli, existing.ID)
			return err
		}
		if capN := defaultLimit(maxPerChannel, 30); capN > 0 {
			cnt, cerr := queryScalarOrZero[int](ctx, tx,
				`SELECT COUNT(*) FROM steam_watches WHERE channel_id = ? AND enabled = 1`, string(w.ChannelID))
			if cerr != nil {
				return cerr
			}
			if cnt >= capN {
				return fmt.Errorf("store: channel steam watch quota reached (%d)", capN)
			}
		}
		w.CreatedAt, w.UpdatedAt, w.Enabled = now, now, true
		id, ierr := execInsertID(ctx, tx, `
			INSERT INTO steam_watches (
				channel_id, creator_id, creator_name, app_id, game_name, mode,
				target_price_fen, min_discount_pct, note, enabled,
				last_in_sale, last_notified_price_fen, last_notified_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)`,
			string(w.ChannelID), w.CreatorID, strings.TrimSpace(w.CreatorName), w.AppID, strings.TrimSpace(w.GameName),
			w.Mode, w.TargetPriceFen, w.MinDiscountPct, strings.TrimSpace(w.Note),
			pick(w.LastInSale, 1, 0), w.LastNotifiedPriceFen, toUnixMs(w.LastNotifiedAt), nowMilli, nowMilli)
		if ierr != nil {
			return ierr
		}
		w.ID = id
		return nil
	})
	return w, updated, err
}

// DeleteSteamWatch removes a channel-scoped watch by ID or AppID. Returns rows deleted.
func (s *Store) DeleteSteamWatch(ctx context.Context, ch model.ChannelID, id, appID int64) (int64, error) {
	if id > 0 {
		return execRowsAffected(ctx, s.writeDB, `DELETE FROM steam_watches WHERE channel_id = ? AND id = ?`, string(ch), id)
	}
	if appID > 0 {
		return execRowsAffected(ctx, s.writeDB, `DELETE FROM steam_watches WHERE channel_id = ? AND app_id = ?`, string(ch), appID)
	}
	return 0, nil
}

// ListChannelSteamWatches returns active watches for one channel.
func (s *Store) ListChannelSteamWatches(ctx context.Context, ch model.ChannelID) ([]model.SteamWatch, error) {
	return selectAll[model.SteamWatch](ctx, s.readDB,
		`SELECT `+steamWatchCols+` FROM steam_watches WHERE channel_id = ? AND enabled = 1 ORDER BY created_at DESC, id DESC`,
		string(ch))
}

// AllEnabledSteamWatches returns all active watches across all channels for pure-Go background polling.
func (s *Store) AllEnabledSteamWatches(ctx context.Context) ([]model.SteamWatch, error) {
	return selectAll[model.SteamWatch](ctx, s.readDB,
		`SELECT `+steamWatchCols+` FROM steam_watches WHERE enabled = 1 ORDER BY channel_id, app_id`)
}

// UpdateSteamWatchPollState persists sale-cycle tracking and optional trigger notification state.
func (s *Store) UpdateSteamWatchPollState(ctx context.Context, id int64, inSale bool, notified bool, priceFen int64, at time.Time) error {
	nowMilli := cmp.Or(toUnixMs(at), nowMs())
	if notified {
		return s.exec(ctx, `
			UPDATE steam_watches
			SET last_in_sale = ?, last_notified_price_fen = ?, last_notified_at = ?, updated_at = ?
			WHERE id = ?`,
			pick(inSale, 1, 0), priceFen, nowMilli, nowMilli, id)
	}
	return s.exec(ctx, `UPDATE steam_watches SET last_in_sale = ?, updated_at = ? WHERE id = ?`,
		pick(inSale, 1, 0), nowMilli, id)
}

// RecentSteamDealDispatches returns app_id -> SteamDealDispatch notified within dedupDays for a channel.
func (s *Store) RecentSteamDealDispatches(ctx context.Context, ch model.ChannelID, since time.Time) (map[int64]model.SteamDealDispatch, error) {
	rows, err := selectAll[model.SteamDealDispatch](ctx, s.readDB,
		`SELECT channel_id, app_id, price_fen, notified_at FROM steam_deal_dispatches WHERE channel_id = ? AND notified_at >= ?`,
		string(ch), since.UnixMilli())
	if err != nil {
		return nil, err
	}
	out := make(map[int64]model.SteamDealDispatch, len(rows))
	for _, r := range rows {
		out[r.AppID] = r
	}
	return out, nil
}

// RecordSteamDealDispatches records dispatched deal AppIDs for a channel to prevent repeat spam in the same sale cycle.
func (s *Store) RecordSteamDealDispatches(ctx context.Context, ch model.ChannelID, items map[int64]int64, at time.Time) error {
	if len(items) == 0 {
		return nil
	}
	ts := cmp.Or(toUnixMs(at), nowMs())
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for appID, priceFen := range items {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO steam_deal_dispatches(channel_id, app_id, price_fen, notified_at)
				VALUES (?, ?, ?, ?)
				ON CONFLICT(channel_id, app_id) DO UPDATE SET price_fen = excluded.price_fen, notified_at = excluded.notified_at`,
				string(ch), appID, priceFen, ts); err != nil {
				return err
			}
		}
		return nil
	})
}

// PruneOldSteamDealDispatches removes stale dispatch records older than cutoff.
func (s *Store) PruneOldSteamDealDispatches(ctx context.Context, before time.Time) error {
	return s.exec(ctx, `DELETE FROM steam_deal_dispatches WHERE notified_at < ?`, before.UnixMilli())
}
