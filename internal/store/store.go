package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jmoiron/sqlx"
	_ "modernc.org/sqlite"

	"github.com/iMMIQ/fatfish/internal/model"
)

// Store provides dual-pool SQLite persistence (writeDB=1 conn, readDB=6 conns) plus SHA-256 BlobStore.
type Store struct {
	dataDir          string
	writeDB, readDB  *sqlx.DB
	blobs            *BlobStore
	calSampleCnt     atomic.Int64
	profilesFTSReady sync.Map // model.ChannelID -> struct{}
	notesMu          sync.RWMutex
	notesCache       map[model.ChannelID][]model.Note
	notesGen         map[model.ChannelID]uint64
}

// DataDir returns the filesystem directory backing this Store (empty if unset).
func (s *Store) DataDir() string {
	if s == nil {
		return ""
	}
	return s.dataDir
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

func escapeLike(s string) string {
	return likeEscaper.Replace(s)
}

const currentSchemaVersion = 10

// Open initializes SQLite WAL databases, runs schema migrations, and initializes BlobStore.
func Open(dataDir string, imageMaxDim, maxImageMiB int) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("store: mkdir %s: %w", dataDir, err)
	}
	dbPath := filepath.Join(dataDir, "fatfish.db")
	openPool := func(readOnly bool, conns int) (*sqlx.DB, error) {
		q := url.Values{"_pragma": {"busy_timeout(5000)", "temp_store(MEMORY)", pick(readOnly, "mmap_size(134217728)", "mmap_size(33554432)"), pick(readOnly, "cache_size(-8000)", "cache_size(-8000)")}}
		q.Set("mode", pick(readOnly, "ro", "rwc"))
		if !readOnly {
			q.Set("_txlock", "immediate")
			q["_pragma"] = append(q["_pragma"], "journal_mode(WAL)", "synchronous(NORMAL)", "foreign_keys(ON)", "journal_size_limit(33554432)")
		}
		db, err := sqlx.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?"+q.Encode())
		if err == nil {
			db.SetMaxOpenConns(conns)
			db.SetMaxIdleConns(conns)
		}
		return db, err
	}
	writeDB, err := openPool(false, 1)
	if err != nil {
		return nil, fmt.Errorf("store: open writeDB: %w", err)
	}
	var userVer int
	_ = writeDB.QueryRow(`PRAGMA user_version`).Scan(&userVer)
	if userVer == 0 {
		// Enable incremental auto_vacuum on brand-new databases before creating tables.
		_, _ = writeDB.Exec(`PRAGMA auto_vacuum = INCREMENTAL`)
	}
	if userVer < currentSchemaVersion {
		if _, err := writeDB.Exec(schemaSQL); err != nil {
			_ = writeDB.Close()
			return nil, fmt.Errorf("store: migrate schema: %w", err)
		}
		for _, mig := range [...]string{
			`ALTER TABLE profiles ADD COLUMN style_note TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE profiles ADD COLUMN events_json TEXT NOT NULL DEFAULT '[]'`,
			`ALTER TABLE profiles ADD COLUMN relation_note TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE profiles ADD COLUMN summary TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE profiles ADD COLUMN style_history_json TEXT NOT NULL DEFAULT '[]'`,
			`ALTER TABLE profiles ADD COLUMN relation_history_json TEXT NOT NULL DEFAULT '[]'`,
			`ALTER TABLE profiles ADD COLUMN boundary_note TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE profiles ADD COLUMN dismiss_count INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE profiles ADD COLUMN last_dismissed_at INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE profiles ADD COLUMN quiet_until INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE profiles ADD COLUMN behavior_tag TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE profiles ADD COLUMN pending_obs INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE profiles ADD COLUMN last_consolidated_at INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE schedules ADD COLUMN market_days_only TEXT NOT NULL DEFAULT ''`,
			`DROP INDEX IF EXISTS idx_messages_dedup`,
			`ALTER TABLE deliveries ADD COLUMN trigger_user_id TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN weather_humidity INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN weather_temp_max_c REAL NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN weather_temp_min_c REAL NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN sunrise_local TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN sunset_local TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN prev_weather_code INTEGER NOT NULL DEFAULT -1`,
			`ALTER TABLE travel_state ADD COLUMN prev_weather_temp_c REAL NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN rain_streak INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN prev_tz_offset_sec INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN pending_arrival_post INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN next_journal_at INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN stay_json TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN trips_since_home INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN planned_next_city_id TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN transit_layover_city_id TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN transit_delay_min INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_state ADD COLUMN luggage_json TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN trip_arc_json TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN last_journal_facet TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_state ADD COLUMN carry_status_ttl INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE travel_visits ADD COLUMN highlight TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE travel_suggestions ADD COLUMN kind TEXT NOT NULL DEFAULT 'next_city'`,
			`ALTER TABLE channels ADD COLUMN last_committed_seq INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE segments ADD COLUMN last_committed_seq INTEGER NOT NULL DEFAULT 0`,
			`CREATE INDEX IF NOT EXISTS idx_deliveries_chan_status_ts_user ON deliveries(channel_id, status, created_at DESC, trigger_user_id)`,
			`CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(created_at, id)`,
			`CREATE INDEX IF NOT EXISTS idx_episodes_embed_len ON episodes(COALESCE(length(embed_f16), 0), id DESC)`,
			`CREATE INDEX IF NOT EXISTS idx_daily_digests_embed_len ON daily_digests(COALESCE(length(embed_f16), 0), created_at DESC)`,
			`CREATE INDEX IF NOT EXISTS idx_travel_suggestions_errands ON travel_suggestions(city_id, kind, status, created_at)`,
		} {
			_, _ = writeDB.Exec(mig)
		}
		_, _ = writeDB.Exec(`UPDATE deliveries SET trigger_user_id = COALESCE(json_extract(plan_json, '$.trigger_user_id'), '') WHERE trigger_user_id = '' AND plan_json LIKE '%trigger_user_id%'`)
		if userVer < 3 {
			for _, ddl := range [...]string{
				`DROP INDEX IF EXISTS idx_messages_chan_sender_bot`,
				`DROP INDEX IF EXISTS idx_messages_chan_sender`,
				`CREATE INDEX IF NOT EXISTS idx_messages_chan_sender ON messages(channel_id, sender_id, created_at DESC, from_bot)`,
				`DROP INDEX IF EXISTS idx_messages_platform_id`,
				`CREATE INDEX IF NOT EXISTS idx_messages_platform_id ON messages(channel_id, platform_msg_id) WHERE platform_msg_id IS NOT NULL AND platform_msg_id != ''`,
			} {
				if _, err := writeDB.Exec(ddl); err != nil {
					_ = writeDB.Close()
					return nil, fmt.Errorf("store: migrate v3 indexes: %w", err)
				}
			}
		}
		if userVer < 5 {
			for _, ddl := range [...]string{
				`DROP INDEX IF EXISTS idx_episodes_embed_len`,
				`CREATE INDEX IF NOT EXISTS idx_episodes_embed_len ON episodes(COALESCE(length(embed_f16), 0), channel_id, id DESC)`,
				`DROP INDEX IF EXISTS idx_daily_digests_embed_len`,
				`CREATE INDEX IF NOT EXISTS idx_daily_digests_embed_len ON daily_digests(COALESCE(length(embed_f16), 0), channel_id, created_at DESC)`,
				`CREATE INDEX IF NOT EXISTS idx_stickers_status_created ON stickers(status, created_at)`,
				`CREATE INDEX IF NOT EXISTS idx_stickers_rel_path ON stickers(rel_path)`,
				`CREATE INDEX IF NOT EXISTS idx_profiles_chan_pending ON profiles(channel_id, pending_obs DESC, updated_at DESC)`,
				`CREATE INDEX IF NOT EXISTS idx_member_flags_chan_status_ts ON member_flags(channel_id, status, created_at DESC)`,
				`CREATE INDEX IF NOT EXISTS idx_deliveries_chan_ts ON deliveries(channel_id, created_at DESC)`,
				`CREATE INDEX IF NOT EXISTS idx_trading_pitches_chan_ts ON trading_pitches(channel_id, created_at DESC)`,
				`CREATE INDEX IF NOT EXISTS idx_schedules_chan_enabled ON schedules(channel_id, enabled, next_run_at)`,
				`CREATE INDEX IF NOT EXISTS idx_travel_visits_city_ts ON travel_visits(city_id, arrived_at DESC)`,
			} {
				if _, err := writeDB.Exec(ddl); err != nil {
					_ = writeDB.Close()
					return nil, fmt.Errorf("store: migrate v5 indexes: %w", err)
				}
			}
		}
	}
	readDB, err := openPool(true, 6)
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("store: open readDB: %w", err)
	}
	blobs, err := NewBlobStore(filepath.Join(dataDir, "blobs"), imageMaxDim, maxImageMiB)
	if err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, err
	}
	st := &Store{
		dataDir:    dataDir,
		writeDB:    writeDB,
		readDB:     readDB,
		blobs:      blobs,
		notesCache: make(map[model.ChannelID][]model.Note),
		notesGen:   make(map[model.ChannelID]uint64),
	}
	if userVer < currentSchemaVersion {
		if err := st.migrateScopedFTSTables(context.Background()); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("store: migrate fts: %w", err)
		}
		_, _ = writeDB.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, currentSchemaVersion))
	}
	return st, nil
}

// migrateScopedFTSTables upgrades legacy episodes_fts / profiles_fts / lore_fts tables lacking indexed ch_key.
func (s *Store) migrateScopedFTSTables(ctx context.Context) error {
	needsUpgrade := func(table string) bool {
		var ddl string
		if err := s.writeDB.QueryRowContext(ctx, `SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&ddl); err != nil || ddl == "" {
			return false
		}
		return !strings.Contains(ddl, "ch_key")
	}
	if needsUpgrade("episodes_fts") {
		if _, err := s.writeDB.ExecContext(ctx, `DROP TABLE IF EXISTS episodes_fts; CREATE VIRTUAL TABLE episodes_fts USING fts5(tokens, ch_key, channel_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61')`); err != nil {
			return err
		}
		if err := s.rebuildEpisodesFTS(ctx); err != nil {
			return err
		}
	}
	if needsUpgrade("lore_fts") {
		if _, err := s.writeDB.ExecContext(ctx, `DROP TABLE IF EXISTS lore_fts; CREATE VIRTUAL TABLE lore_fts USING fts5(tokens, ch_key, channel_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61')`); err != nil {
			return err
		}
		if err := s.rebuildLoreFTS(ctx); err != nil {
			return err
		}
	}
	if needsUpgrade("profiles_fts") {
		if _, err := s.writeDB.ExecContext(ctx, `DROP TABLE IF EXISTS profiles_fts; CREATE VIRTUAL TABLE profiles_fts USING fts5(tokens, ch_key, channel_id UNINDEXED, member_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61')`); err != nil {
			return err
		}
		if err := s.rebuildProfilesFTS(ctx); err != nil {
			return err
		}
	}
	if needsUpgrade("messages_fts") {
		if _, err := s.writeDB.ExecContext(ctx, `DROP TABLE IF EXISTS messages_fts; CREATE VIRTUAL TABLE messages_fts USING fts5(tokens, ch_key, channel_id UNINDEXED, sender_id UNINDEXED, created_at UNINDEXED, content='', contentless_delete=1, tokenize='unicode61')`); err != nil {
			return err
		}
		if raw, merr := s.GetMeta(ctx, "fts_pruned_cursor"); merr == nil && raw != "" {
			if tsStr, idStr, ok := strings.Cut(raw, ":"); ok {
				lastTS, err1 := strconv.ParseInt(tsStr, 10, 64)
				lastID, err2 := strconv.ParseInt(idStr, 10, 64)
				if err1 == nil && err2 == nil {
					if err := s.rebuildMessagesFTSSinceCursor(ctx, lastTS, lastID); err != nil {
						return err
					}
					return nil
				}
			}
		}
		var startID int64
		if raw, merr := s.GetMeta(ctx, "fts_pruned_max_msg_id"); merr == nil && raw != "" {
			startID, _ = strconv.ParseInt(raw, 10, 64)
		}
		if err := s.rebuildMessagesFTSSince(ctx, startID); err != nil {
			return err
		}
	}
	return nil
}

// IncrementalVacuum reclaims up to pages free pages when auto_vacuum=INCREMENTAL is active.
func (s *Store) IncrementalVacuum(ctx context.Context, pages int) error {
	if pages <= 0 {
		pages = 512
	}
	return s.exec(ctx, fmt.Sprintf("PRAGMA incremental_vacuum(%d)", pages))
}

func (s *Store) Blobs() *BlobStore { return s.blobs }

func (s *Store) Checkpoint(ctx context.Context, mode string) error {
	var busy, logPages, checkpointed int
	return s.writeDB.QueryRowContext(ctx, "PRAGMA wal_checkpoint("+pick(mode == "TRUNCATE", "TRUNCATE", "PASSIVE")+")").Scan(&busy, &logPages, &checkpointed)
}

func (s *Store) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.Checkpoint(ctx, "PASSIVE")
	err1 := s.readDB.Close()
	return cmp.Or(s.writeDB.Close(), err1)
}

// --- Channel & Epoch State ---

type ChannelState struct {
	ChannelID        model.ChannelID `db:"channel_id"`
	Epoch            int64           `db:"epoch"`
	ActiveSegmentID  int64           `db:"active_segment_id"`
	MuteUntil        time.Time       `db:"mute_until"`
	LastCommittedSeq int64           `db:"last_committed_seq"`
	UpdatedAt        time.Time       `db:"updated_at"`
}

const (
	channelSelect    = `SELECT channel_id, epoch, active_segment_id, mute_until, last_committed_seq, updated_at FROM channels`
	insertChanSQL    = `INSERT OR IGNORE INTO channels (channel_id, epoch, active_segment_id, mute_until, last_committed_seq, updated_at) VALUES (?, 1, 0, 0, 0, ?)`
	upsertAliasSQL   = `INSERT INTO member_aliases (channel_id, member_id, alias, first_seen, last_seen) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, member_id, alias) DO UPDATE SET first_seen = MIN(first_seen, excluded.first_seen), last_seen = MAX(last_seen, excluded.last_seen)`
	msgSelect        = `SELECT id, channel_id, seq, platform_msg_id, sender_id, sender_name, from_bot, parts_json, created_at FROM messages`
	msgAliasCols     = `m.id, m.channel_id, m.seq, m.platform_msg_id, m.sender_id, m.sender_name, m.from_bot, m.parts_json, m.created_at`
	insertMsgSQL     = `INSERT INTO messages (channel_id, seq, platform_msg_id, sender_id, sender_name, from_bot, parts_json, plain_text, dedup_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	insertMsgFTSSQL  = `INSERT INTO messages_fts (rowid, tokens, ch_key, channel_id, sender_id, created_at) VALUES (?, ?, ?, ?, ?, ?)`
	segmentSelect    = `SELECT id, channel_id, epoch, scope_hash, pinned_snapshot, summary_text, last_committed_seq, created_at, last_active_at, closed_at FROM segments`
	episodeCols      = `id, channel_id, start_seq, end_seq, start_ts, end_ts, topic, summary, participants_json, notable_json, created_at`
	episodeSelect    = `SELECT ` + episodeCols + ` FROM episodes`
	profileSelect    = `SELECT channel_id, member_id, summary, facts_json, jokes_json, events_json, style_note, style_history_json, relation_note, relation_history_json, boundary_note, dismiss_count, last_dismissed_at, quiet_until, behavior_tag, pending_obs, last_consolidated_at, updated_at FROM profiles`
	stickerSelect    = `SELECT sticker_id, pack_id, sha256, rel_path, status, ocr_text, intent_text, content_text, intent_f16, content_f16, created_at FROM stickers`
	stickerMetaSel   = `SELECT sticker_id, pack_id, sha256, rel_path, status, ocr_text, intent_text, content_text, created_at FROM stickers`
	scheduleSelect   = `SELECT id, channel_id, creator_id, kind, cron_expr, market_days_only, next_run_at, prompt, enabled, created_at FROM schedules`
	priceAlertSelect = `SELECT id, channel_id, creator_id, symbol, display_name, market, condition, threshold, cooldown_min, last_triggered_at, prompt, enabled, created_at FROM price_alerts`
)

func (s *Store) EnsureChannel(ctx context.Context, ch model.ChannelID) (ChannelState, error) {
	if st, err := selectOne[ChannelState](ctx, s.readDB, channelSelect+` WHERE channel_id = ?`, string(ch)); err == nil {
		return st, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return ChannelState{}, err
	}
	if err := s.exec(ctx, insertChanSQL, string(ch), nowMs()); err != nil {
		return ChannelState{}, err
	}
	return selectOne[ChannelState](ctx, s.readDB, channelSelect+` WHERE channel_id = ?`, string(ch))
}

func (s *Store) ListChannels(ctx context.Context) ([]ChannelState, error) {
	return selectAll[ChannelState](ctx, s.readDB, channelSelect+` ORDER BY updated_at DESC`)
}
func (s *Store) LatestHumanMessageTime(ctx context.Context, ch model.ChannelID) (time.Time, bool, error) {
	return queryNullableTime(ctx, s.readDB, `SELECT MAX(created_at) FROM messages WHERE channel_id = ? AND from_bot = 0`, string(ch))
}
func (s *Store) BumpChannelEpoch(ctx context.Context, ch model.ChannelID) (int64, error) {
	var ep int64
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		maxSeq, _ := queryScalarOrZero[int64](ctx, tx, `SELECT COALESCE(MAX(seq), 0) FROM messages WHERE channel_id = ?`, string(ch))
		var qerr error
		ep, qerr = queryScalar[int64](ctx, tx,
			`INSERT INTO channels (channel_id, epoch, active_segment_id, mute_until, last_committed_seq, updated_at) VALUES (?, 2, 0, 0, ?, ?) ON CONFLICT(channel_id) DO UPDATE SET epoch = epoch + 1, active_segment_id = 0, last_committed_seq = MAX(last_committed_seq, excluded.last_committed_seq), updated_at = excluded.updated_at RETURNING epoch`,
			string(ch), maxSeq, nowMs())
		if qerr != nil {
			return qerr
		}
		_, qerr = tx.ExecContext(ctx, `DELETE FROM room_runtime_state WHERE channel_id = ?`, string(ch))
		return qerr
	})
	return ep, err
}

func (s *Store) SaveRoomRuntimeState(ctx context.Context, ch model.ChannelID, epoch int64, stateJSON string, updatedAt time.Time) error {
	return s.exec(ctx,
		`INSERT INTO room_runtime_state (channel_id, epoch, state_json, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT(channel_id) DO UPDATE SET epoch = excluded.epoch, state_json = excluded.state_json, updated_at = excluded.updated_at`,
		string(ch), epoch, stateJSON, tsOrNow(updatedAt))
}

func (s *Store) LoadRoomRuntimeState(ctx context.Context, ch model.ChannelID) (epoch int64, stateJSON string, updatedAt time.Time, ok bool, err error) {
	type roomStateRow struct {
		Epoch     int64     `db:"epoch"`
		StateJSON string    `db:"state_json"`
		UpdatedAt time.Time `db:"updated_at"`
	}
	row, err := selectOne[roomStateRow](ctx, s.readDB, `SELECT epoch, state_json, updated_at FROM room_runtime_state WHERE channel_id = ?`, string(ch))
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", time.Time{}, false, nil
	}
	if err != nil {
		return 0, "", time.Time{}, false, err
	}
	return row.Epoch, row.StateJSON, row.UpdatedAt, true, nil
}

func (s *Store) DeleteRoomRuntimeState(ctx context.Context, ch model.ChannelID) error {
	return s.exec(ctx, `DELETE FROM room_runtime_state WHERE channel_id = ?`, string(ch))
}

func (s *Store) PruneRoomRuntimeStates(ctx context.Context, cutoff time.Time) (int64, error) {
	return execRowsAffected(ctx, s.writeDB, `DELETE FROM room_runtime_state WHERE updated_at < ?`, cutoff.UnixMilli())
}
func (s *Store) SetChannelActiveSegment(ctx context.Context, ch model.ChannelID, segID int64) error {
	return s.exec(ctx, `UPDATE channels SET active_segment_id = ?, updated_at = ? WHERE channel_id = ?`, segID, nowMs(), string(ch))
}
func (s *Store) SetChannelMuteUntil(ctx context.Context, ch model.ChannelID, until time.Time) error {
	return s.exec(ctx, `INSERT INTO channels (channel_id, epoch, active_segment_id, mute_until, updated_at) VALUES (?, 1, 0, ?, ?) ON CONFLICT(channel_id) DO UPDATE SET mute_until = excluded.mute_until, updated_at = excluded.updated_at`, string(ch), until.UnixMilli(), nowMs())
}

// --- Members & Alias Ledger ---

func isPlaceholderDisplayName(name, memberID string) bool {
	t := strings.TrimSpace(name)
	return t == "" || t == memberID || strings.Trim(t, "0123456789") == ""
}

func (s *Store) UpsertMember(ctx context.Context, m model.Member) error {
	if m.MemberID == "" {
		return nil
	}
	ts, role, name := tsOrNow(m.UpdatedAt), cmp.Or(m.Role, "member"), cmp.Or(strings.TrimSpace(m.DisplayName), m.MemberID)
	realName := !isPlaceholderDisplayName(name, m.MemberID)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO members (channel_id, member_id, display_name, role, last_seen_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, member_id) DO UPDATE SET display_name = CASE WHEN ? THEN excluded.display_name ELSE members.display_name END, role = CASE WHEN ? AND excluded.role != 'member' THEN excluded.role ELSE members.role END, last_seen_at = MAX(last_seen_at, excluded.last_seen_at)`,
			string(m.ChannelID), m.MemberID, name, role, ts, realName, realName); err != nil || !realName {
			return err
		}
		_, err := tx.ExecContext(ctx, upsertAliasSQL, string(m.ChannelID), m.MemberID, name, ts, ts)
		return err
	})
}

func (s *Store) ResolveMembersByAlias(ctx context.Context, ch model.ChannelID, aliasLike string) ([]string, error) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(aliasLike), "@"))
	if trimmed == "" {
		return nil, nil
	}
	// Support transcript format "nickname(member_id)" commonly copied verbatim by LLMs.
	if lp := strings.LastIndexByte(trimmed, '('); lp > 0 && strings.HasSuffix(trimmed, ")") {
		candID := strings.TrimSpace(trimmed[lp+1 : len(trimmed)-1])
		if candID != "" && !strings.ContainsAny(candID, " \t\n()") {
			if exact, err := queryCol[string](ctx, s.readDB, `SELECT DISTINCT member_id FROM members WHERE channel_id = ? AND member_id = ?`, string(ch), candID); err == nil && len(exact) > 0 {
				return exact, nil
			}
			// Fallback to matching the nickname portion before "(id)".
			if namePart := strings.TrimSpace(trimmed[:lp]); namePart != "" {
				trimmed = namePart
			}
		}
	}
	pat := "%" + escapeLike(trimmed) + "%"
	return queryCol[string](ctx, s.readDB, `SELECT DISTINCT member_id FROM member_aliases WHERE channel_id = ? AND alias LIKE ? ESCAPE '\' UNION SELECT DISTINCT member_id FROM members WHERE channel_id = ? AND (display_name LIKE ? ESCAPE '\' OR member_id = ?)`, string(ch), pat, string(ch), pat, trimmed)
}
func (s *Store) GetMemberNames(ctx context.Context, ch model.ChannelID) (map[string]string, error) {
	return queryMap[string, string](ctx, s.readDB, `SELECT member_id AS k, display_name AS v FROM members WHERE channel_id = ?`, string(ch))
}
func (s *Store) GetMemberNamesByIDs(ctx context.Context, ch model.ChannelID, memberIDs []string) (map[string]string, error) {
	if len(memberIDs) == 0 {
		return make(map[string]string), nil
	}
	return queryMap[string, string](ctx, s.readDB, `SELECT member_id AS k, display_name AS v FROM members WHERE channel_id = ? AND member_id IN (?)`, string(ch), memberIDs)
}
func (s *Store) GetMemberName(ctx context.Context, ch model.ChannelID, memberID string) (string, error) {
	if memberID == "" {
		return "", nil
	}
	return queryScalarOrZero[string](ctx, s.readDB, `SELECT display_name FROM members WHERE channel_id = ? AND member_id = ?`, string(ch), memberID)
}

// --- L0 Messages & FTS5 ---

func hydrateMessage(m *model.Message) {
	if m.ReplyToMsgID == "" {
		if i := slices.IndexFunc(m.Parts, func(p model.Part) bool { return p.Kind == model.PartQuote && p.RefMsgID != "" }); i >= 0 {
			m.ReplyToMsgID = m.Parts[i].RefMsgID
		}
	}
}

func (s *Store) queryMessages(ctx context.Context, query string, args ...any) ([]model.Message, error) {
	out, err := selectAll[model.Message](ctx, s.readDB, query, args...)
	for i := range out {
		hydrateMessage(&out[i])
	}
	return out, err
}

func indexMessageFTS(ctx context.Context, tx *sqlx.Tx, msg *model.Message, plain string) error {
	if toks := TokenizeCJK(msg.SenderName + " " + plain); toks != "" {
		_, err := tx.ExecContext(ctx, insertMsgFTSSQL, msg.ID, toks, FTSChannelKey(string(msg.ChannelID)), string(msg.ChannelID), msg.SenderID, msg.CreatedAt.UnixMilli())
		return err
	}
	return nil
}

func (s *Store) AppendMessage(ctx context.Context, msg *model.Message) error {
	msg.CreatedAt = pick(msg.CreatedAt.IsZero(), time.Now(), msg.CreatedAt)
	partsJSON, err := json.Marshal(msg.Parts)
	if err != nil {
		return err
	}
	plain := msg.PlainText()
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if msg.Seq <= 0 {
			maxSeq, err := queryScalar[int64](ctx, tx, `SELECT COALESCE(MAX(seq), 0) FROM messages WHERE channel_id = ?`, string(msg.ChannelID))
			if err != nil {
				return err
			}
			msg.Seq = maxSeq + 1
		}
		id, err := execInsertID(ctx, tx, insertMsgSQL, string(msg.ChannelID), msg.Seq, msg.PlatformMsgID, msg.SenderID, msg.SenderName, msg.FromBot, string(partsJSON), plain, model.DedupHash(plain), msg.CreatedAt.UnixMilli())
		if err != nil {
			return err
		}
		msg.ID = id
		return indexMessageFTS(ctx, tx, msg, plain)
	})
}

// IngestMessagesBatch inserts historical messages in 2000-row chunks, idempotent on (channel_id, created_at, sender_id, dedup_hash).
func (s *Store) IngestMessagesBatch(ctx context.Context, msgs []*model.Message) (inserted, skipped int, err error) {
	maxSeqByCh := make(map[string]int64)
	queries := [5]string{
		`SELECT 1 FROM messages WHERE channel_id = ? AND created_at = ? AND sender_id = ? AND dedup_hash = ? LIMIT 1`,
		insertMsgSQL, insertMsgFTSSQL,
		`INSERT INTO members (channel_id, member_id, display_name, role, last_seen_at) VALUES (?, ?, ?, 'member', ?) ON CONFLICT(channel_id, member_id) DO UPDATE SET display_name = CASE WHEN excluded.display_name != excluded.member_id THEN excluded.display_name ELSE members.display_name END, last_seen_at = MAX(last_seen_at, excluded.last_seen_at)`,
		upsertAliasSQL,
	}
	for chunk := range slices.Chunk(msgs, 2000) {
		if err = withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
			var st [5]*sql.Stmt
			defer func() {
				for _, p := range st {
					if p != nil {
						_ = p.Close()
					}
				}
			}()
			for i, q := range queries {
				if st[i], err = tx.PrepareContext(ctx, q); err != nil {
					return err
				}
			}
			for _, msg := range chunk {
				chStr, tsMs, plain := string(msg.ChannelID), msg.CreatedAt.UnixMilli(), msg.PlainText()
				dedup := model.DedupHash(plain)
				var exists int
				if st[0].QueryRowContext(ctx, chStr, tsMs, msg.SenderID, dedup).Scan(&exists) == nil {
					skipped++
					continue
				}
				seq, ok := maxSeqByCh[chStr]
				if !ok {
					seq, _ = queryScalar[int64](ctx, tx, `SELECT COALESCE(MAX(seq), 0) FROM messages WHERE channel_id = ?`, chStr)
				}
				seq++
				maxSeqByCh[chStr], msg.Seq = seq, seq
				res, ierr := st[1].ExecContext(ctx, chStr, seq, msg.PlatformMsgID, msg.SenderID, msg.SenderName, msg.FromBot, mustJSON(msg.Parts), plain, dedup, tsMs)
				if ierr != nil {
					return ierr
				}
				msg.ID, _ = res.LastInsertId()
				inserted++
				if toks := TokenizeCJK(msg.SenderName + " " + plain); toks != "" {
					_, _ = st[2].ExecContext(ctx, msg.ID, toks, FTSChannelKey(chStr), chStr, msg.SenderID, tsMs)
				}
				name := cmp.Or(strings.TrimSpace(msg.SenderName), msg.SenderID)
				_, _ = st[3].ExecContext(ctx, chStr, msg.SenderID, name, tsMs)
				if !isPlaceholderDisplayName(name, msg.SenderID) {
					_, _ = st[4].ExecContext(ctx, chStr, msg.SenderID, name, tsMs, tsMs)
				}
			}
			now := nowMs()
			for chStr := range maxSeqByCh {
				_, _ = tx.ExecContext(ctx, insertChanSQL, chStr, now)
			}
			return nil
		}); err != nil {
			return inserted, skipped, err
		}
	}
	return inserted, skipped, nil
}

func (s *Store) PatchMessageParts(ctx context.Context, msg *model.Message) error {
	partsJSON, err := json.Marshal(msg.Parts)
	if err != nil {
		return err
	}
	plain := msg.PlainText()
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE messages SET parts_json = ?, plain_text = ?, dedup_hash = ? WHERE id = ?`, string(partsJSON), plain, model.DedupHash(plain), msg.ID); err != nil {
			return err
		}
		_, _ = tx.ExecContext(ctx, `DELETE FROM messages_fts WHERE rowid = ?`, msg.ID)
		return indexMessageFTS(ctx, tx, msg, plain)
	})
}

func (s *Store) RecentMessages(ctx context.Context, ch model.ChannelID, limit int) ([]model.Message, error) {
	out, err := s.queryMessages(ctx, msgSelect+` WHERE channel_id = ? ORDER BY seq DESC LIMIT ?`, string(ch), defaultLimit(limit, 30))
	slices.Reverse(out)
	return out, err
}
func (s *Store) MessagesAfterSeqSince(ctx context.Context, ch model.ChannelID, afterSeq, sinceMs int64, limit int) ([]model.Message, error) {
	args := []any{string(ch), afterSeq}
	q := msgSelect + ` WHERE channel_id = ? AND seq > ?` + optClause(sinceMs > 0, ` AND created_at >= ?`, sinceMs, &args) + ` ORDER BY seq ASC LIMIT ?`
	return s.queryMessages(ctx, q, append(args, defaultLimit(limit, 500))...)
}
func (s *Store) MessagesInRange(ctx context.Context, ch model.ChannelID, startTS, endTS time.Time, limit int) ([]model.Message, error) {
	return s.queryMessages(ctx, msgSelect+` WHERE channel_id = ? AND created_at >= ? AND created_at <= ? ORDER BY seq ASC LIMIT ?`, string(ch), startTS.UnixMilli(), endTS.UnixMilli(), defaultLimit(limit, 500))
}

// PlainMessageRow holds lightweight message metadata without decoding parts_json (for daily digests).
type PlainMessageRow struct {
	SenderID   string    `db:"sender_id"`
	SenderName string    `db:"sender_name"`
	FromBot    bool      `db:"from_bot"`
	PlainText  string    `db:"plain_text"`
	CreatedAt  time.Time `db:"created_at"`
}

func (s *Store) MessagesPlainInRange(ctx context.Context, ch model.ChannelID, startTS, endTS time.Time, limit int) ([]PlainMessageRow, error) {
	return selectAll[PlainMessageRow](ctx, s.readDB,
		`SELECT sender_id, sender_name, from_bot, plain_text, created_at FROM messages WHERE channel_id = ? AND created_at >= ? AND created_at <= ? ORDER BY seq ASC LIMIT ?`,
		string(ch), startTS.UnixMilli(), endTS.UnixMilli(), defaultLimit(limit, 500))
}
func (s *Store) MessagesInSeqRange(ctx context.Context, ch model.ChannelID, startSeq, endSeq int64, limit int) ([]model.Message, error) {
	return s.queryMessages(ctx, msgSelect+` WHERE channel_id = ? AND seq >= ? AND seq <= ? ORDER BY seq ASC LIMIT ?`, string(ch), startSeq, endSeq, defaultLimit(limit, 500))
}
func (s *Store) MessagesAroundSeqs(ctx context.Context, ch model.ChannelID, seqs []int64, radius int) ([][]model.Message, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	r := int64(max(radius, 0))
	type span struct{ lo, hi int64 }
	spans := make([]span, 0, len(seqs))
	for _, sq := range seqs {
		if sq > 0 {
			spans = append(spans, span{lo: max(int64(1), sq-r), hi: sq + r})
		}
	}
	if len(spans) == 0 {
		return nil, nil
	}
	slices.SortFunc(spans, func(a, b span) int { return cmp.Compare(a.lo, b.lo) })
	merged := []span{spans[0]}
	for _, sp := range spans[1:] {
		last := &merged[len(merged)-1]
		if sp.lo <= last.hi+1 {
			last.hi = max(last.hi, sp.hi)
		} else {
			merged = append(merged, sp)
		}
	}
	groups := make([][]model.Message, 0, len(merged))
	for _, sp := range merged {
		msgs, err := s.MessagesInSeqRange(ctx, ch, sp.lo, sp.hi, int(sp.hi-sp.lo+1))
		if err != nil {
			return groups, err
		}
		if len(msgs) > 0 {
			groups = append(groups, msgs)
		}
	}
	return groups, nil
}
func (s *Store) AuditChannelMsgRange(ctx context.Context, ch model.ChannelID, sinceMs int64) (count int, minSeq, maxSeq int64, err error) {
	err = s.readDB.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(MIN(seq), 0), COALESCE(MAX(seq), 0) FROM messages WHERE channel_id = ? AND created_at >= ?`,
		string(ch), sinceMs).Scan(&count, &minSeq, &maxSeq)
	return count, minSeq, maxSeq, err
}
func (s *Store) GetMessageByPlatformID(ctx context.Context, ch model.ChannelID, platformMsgID string) (*model.Message, error) {
	msg, err := selectOnePtr[model.Message](ctx, s.readDB, msgSelect+` WHERE channel_id = ? AND platform_msg_id = ? AND platform_msg_id IS NOT NULL AND platform_msg_id != '' LIMIT 1`, string(ch), platformMsgID)
	if err == nil {
		hydrateMessage(msg)
	}
	return msg, err
}

func (s *Store) SearchMessagesFTS(ctx context.Context, ch model.ChannelID, query string, senderIDs []string, sinceMs, untilMs int64, limit int) ([]model.Message, error) {
	lim := defaultLimit(limit, 20)
	args := []any{string(ch)}
	cond := `m.channel_id = ?` +
		optClause(len(senderIDs) > 0, ` AND m.sender_id IN (?)`, senderIDs, &args) +
		optClause(sinceMs > 0, ` AND m.created_at >= ?`, sinceMs, &args) +
		optClause(untilMs > 0, ` AND m.created_at <= ?`, untilMs, &args)
	ftsSQL := `SELECT ` + msgAliasCols + ` FROM messages_fts f JOIN messages m ON m.id = f.rowid WHERE messages_fts MATCH ? AND ` + cond + ` ORDER BY bm25(messages_fts, 1.0, 0.0), m.created_at DESC LIMIT ?`
	chKey := FTSChannelKey(string(ch))
	andQ, nToks := BuildFTSQueryFiltered(query, true)
	orQ, _ := BuildFTSQueryFiltered(query, false)
	if orQ == "" {
		orQ = BuildFTSQuery(query, false)
	}
	if orQ != "" {
		var out []model.Message
		seen := make(map[int64]bool, lim)
		if andQ != "" && nToks >= 2 && nToks <= 6 {
			scopedAnd := fmt.Sprintf(`ch_key : "%s" AND tokens : (%s)`, chKey, andQ)
			if hits, err := s.queryMessages(ctx, ftsSQL, append(append([]any{scopedAnd}, args...), lim)...); err == nil {
				for _, m := range hits {
					seen[m.ID] = true
					out = append(out, m)
				}
			}
		}
		if len(out) < min(lim, 5) {
			scopedOr := fmt.Sprintf(`ch_key : "%s" AND tokens : (%s)`, chKey, orQ)
			hits, err := s.queryMessages(ctx, ftsSQL, append(append([]any{scopedOr}, args...), lim)...)
			if err != nil {
				return out, err
			}
			for _, m := range hits {
				if !seen[m.ID] {
					seen[m.ID] = true
					out = append(out, m)
					if len(out) >= lim {
						break
					}
				}
			}
		}
		return out, nil
	}
	return s.queryMessages(ctx, `SELECT `+msgAliasCols+` FROM messages m WHERE `+cond+` ORDER BY m.created_at DESC LIMIT ?`, append(args, lim)...)
}

// --- Channel-Scoped Media Assets ---

func (s *Store) RegisterMediaAsset(ctx context.Context, ch model.ChannelID, senderID string, blob CanonicalBlob, retention time.Duration) (model.MediaAsset, error) {
	now := time.Now()
	exp := now.Add(cmp.Or(max(retention, 0), 24*time.Hour))
	asset := model.MediaAsset{ChannelID: ch, SHA256: blob.SHA256, MimeType: blob.MimeType, ByteSize: blob.ByteSize, Width: blob.Width, Height: blob.Height, SenderID: senderID, CreatedAt: now, ExpiresAt: exp}
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		cnt, _ := queryScalar[int](ctx, tx, `SELECT COUNT(*) FROM media_assets WHERE channel_id = ?`, string(ch))
		mediaID := fmt.Sprintf("m_%04d", cnt+1)
		for attempt := range 16 {
			if _, err := tx.ExecContext(ctx, `INSERT INTO media_assets (channel_id, media_id, sha256, mime_type, byte_size, width, height, sender_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				string(ch), mediaID, blob.SHA256, blob.MimeType, blob.ByteSize, blob.Width, blob.Height, senderID, now.UnixMilli(), exp.UnixMilli()); err == nil {
				asset.MediaID = mediaID
				return nil
			}
			mediaID = fmt.Sprintf("m_%04d_%d", cnt+1+attempt, (now.UnixNano()+int64(attempt))%10000)
		}
		return errors.New("store: failed to allocate unique media_id")
	})
	return asset, err
}

func (s *Store) GetMediaAsset(ctx context.Context, ch model.ChannelID, mediaID string) (model.MediaAsset, error) {
	return selectOne[model.MediaAsset](ctx, s.readDB, `SELECT channel_id, media_id, sha256, mime_type, byte_size, width, height, sender_id, created_at, expires_at FROM media_assets WHERE channel_id = ? AND media_id = ?`, string(ch), mediaID)
}

func (s *Store) collectReferencedBlobSHAs(ctx context.Context) (map[string]struct{}, error) {
	refs := make(map[string]struct{})
	shas, err := queryCol[string](ctx, s.readDB, `SELECT DISTINCT sha256 FROM media_assets WHERE sha256 != ''`)
	if err != nil {
		return nil, err
	}
	for _, sha := range shas {
		refs[sha] = struct{}{}
	}
	travelSHAs, err := queryCol[string](ctx, s.readDB, `SELECT DISTINCT sha256 FROM travel_photos WHERE sha256 != ''`)
	if err != nil {
		return nil, err
	}
	for _, sha := range travelSHAs {
		refs[sha] = struct{}{}
	}
	payloads, err := queryCol[string](ctx, s.readDB, `SELECT f.payload_json FROM frames f JOIN segments s ON f.segment_id = s.id WHERE s.closed_at = 0`)
	if err != nil {
		return nil, err
	}
	var fp struct {
		Images []struct {
			SHA256 string `json:"sha256"`
		} `json:"images"`
	}
	for _, raw := range payloads {
		fp.Images = nil
		if json.Unmarshal([]byte(raw), &fp) == nil {
			for _, img := range fp.Images {
				if img.SHA256 != "" {
					refs[img.SHA256] = struct{}{}
				}
			}
		}
	}
	return refs, nil
}

func (s *Store) deleteMediaByQuery(ctx context.Context, query string, args ...any) (int, error) {
	type item struct {
		ChannelID string `db:"channel_id"`
		MediaID   string `db:"media_id"`
		SHA256    string `db:"sha256"`
		MimeType  string `db:"mime_type"`
	}
	items, err := selectAll[item](ctx, s.readDB, query, args...)
	if err != nil || len(items) == 0 {
		return 0, err
	}
	deleted, shaMime := 0, make(map[string]string, len(items))
	if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for _, it := range items {
			if _, err := tx.ExecContext(ctx, `DELETE FROM media_assets WHERE channel_id = ? AND media_id = ?`, it.ChannelID, it.MediaID); err == nil {
				deleted++
				if it.SHA256 != "" {
					shaMime[it.SHA256] = it.MimeType
				}
			}
		}
		return nil
	}); err != nil {
		return 0, err
	}
	if len(shaMime) > 0 {
		refs, rerr := s.collectReferencedBlobSHAs(ctx)
		if rerr != nil {
			return deleted, rerr
		}
		for sha, mime := range shaMime {
			if _, ok := refs[sha]; !ok {
				_ = s.blobs.Delete(sha, mime)
			}
		}
	}
	return deleted, nil
}

func (s *Store) PruneExpiredMedia(ctx context.Context, now time.Time) (int, error) {
	return s.deleteMediaByQuery(ctx, `SELECT channel_id, media_id, sha256, mime_type FROM media_assets WHERE expires_at < ?`, now.UnixMilli())
}

// EnforceMediaQuotas enforces per-channel soft and global hard byte quotas via oldest-first eviction.
func (s *Store) EnforceMediaQuotas(ctx context.Context, roomMaxBytes, totalMaxBytes int64) (int, error) {
	rm, tm := cmp.Or(max(roomMaxBytes, 0), int64(256<<20)), cmp.Or(max(totalMaxBytes, 0), int64(1024<<20))
	return s.deleteMediaByQuery(ctx,
		`WITH per_chan AS (SELECT channel_id, media_id, sha256, mime_type, byte_size, created_at, SUM(byte_size) OVER (PARTITION BY channel_id ORDER BY created_at DESC, media_id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS chan_cum FROM media_assets),
		 surviving AS (SELECT channel_id, media_id, sha256, mime_type, SUM(byte_size) OVER (ORDER BY created_at DESC, channel_id DESC, media_id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS global_cum FROM per_chan WHERE chan_cum <= ?)
		 SELECT channel_id, media_id, sha256, mime_type FROM per_chan WHERE chan_cum > ? UNION ALL SELECT channel_id, media_id, sha256, mime_type FROM surviving WHERE global_cum > ?`, rm, rm, tm)
}

// PruneOrphanBlobs removes on-disk blob files older than minAge that are unreferenced by media_assets, travel_photos, or open frames.
func (s *Store) PruneOrphanBlobs(ctx context.Context, minAge time.Duration) (int, error) {
	if s.blobs == nil || s.blobs.Dir() == "" {
		return 0, nil
	}
	if minAge <= 0 {
		minAge = 48 * time.Hour
	}
	refs, err := s.collectReferencedBlobSHAs(ctx)
	if err != nil {
		return 0, err
	}
	cutoff, removed := time.Now().Add(-minAge), 0
	err = filepath.WalkDir(s.blobs.Dir(), func(path string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() || ctx.Err() != nil {
			return ctx.Err()
		}
		info, err := d.Info()
		if err != nil || !info.ModTime().Before(cutoff) {
			return nil
		}
		sha, _, _ := strings.Cut(d.Name(), ".")
		if _, referenced := refs[sha]; sha != "" && !referenced && os.Remove(path) == nil {
			s.blobs.EvictCache(sha)
			removed++
		}
		return nil
	})
	return removed, err
}

// --- Segments & FrozenFrames (KV Prefix Cache) ---

type (
	SegmentRecord struct {
		ID               int64           `db:"id"`
		ChannelID        model.ChannelID `db:"channel_id"`
		Epoch            int64           `db:"epoch"`
		ScopeHash        string          `db:"scope_hash"`
		PinnedSnapshot   string          `db:"pinned_snapshot"`
		SummaryText      string          `db:"summary_text"`
		LastCommittedSeq int64           `db:"last_committed_seq"`
		CreatedAt        time.Time       `db:"created_at"`
		LastActiveAt     time.Time       `db:"last_active_at"`
		ClosedAt         time.Time       `db:"closed_at"`
	}
	FrameRecord struct {
		ID          int64           `db:"id"`
		SegmentID   int64           `db:"segment_id"`
		ChannelID   model.ChannelID `db:"channel_id"`
		FrameIndex  int             `db:"frame_index"`
		Role        string          `db:"role"`
		PayloadJSON string          `db:"payload_json"`
		EstTokens   int             `db:"est_tokens"`
		CreatedAt   time.Time       `db:"created_at"`
	}
)

func (s *Store) CreateSegment(ctx context.Context, seg *SegmentRecord) error {
	now := time.Now()
	seg.CreatedAt, seg.LastActiveAt = pick(seg.CreatedAt.IsZero(), now, seg.CreatedAt), pick(seg.LastActiveAt.IsZero(), now, seg.LastActiveAt)
	id, err := execInsertID(ctx, s.writeDB, `INSERT INTO segments (channel_id, epoch, scope_hash, pinned_snapshot, summary_text, created_at, last_active_at, closed_at) VALUES (?, ?, ?, ?, ?, ?, ?, 0)`,
		string(seg.ChannelID), seg.Epoch, seg.ScopeHash, seg.PinnedSnapshot, seg.SummaryText, seg.CreatedAt.UnixMilli(), seg.LastActiveAt.UnixMilli())
	if err != nil {
		return err
	}
	seg.ID = id
	return s.SetChannelActiveSegment(ctx, seg.ChannelID, id)
}

func (s *Store) GetSegment(ctx context.Context, segID int64) (*SegmentRecord, error) {
	return selectOnePtr[SegmentRecord](ctx, s.readDB, segmentSelect+` WHERE id = ?`, segID)
}
func (s *Store) LatestClosedSegmentSummary(ctx context.Context, ch model.ChannelID) (string, error) {
	return queryScalarOrZero[string](ctx, s.readDB, `SELECT summary_text FROM segments WHERE channel_id = ? AND closed_at > 0 AND summary_text != '' ORDER BY id DESC LIMIT 1`, string(ch))
}
func (s *Store) LatestClosedSegment(ctx context.Context, ch model.ChannelID) (*SegmentRecord, error) {
	seg, err := selectOnePtr[SegmentRecord](ctx, s.readDB, segmentSelect+` WHERE channel_id = ? AND closed_at > 0 ORDER BY id DESC LIMIT 1`, string(ch))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return seg, err
}
func (s *Store) CloseSegment(ctx context.Context, segID int64, summary string) error {
	return s.exec(ctx, `UPDATE segments SET summary_text = CASE WHEN ? != '' THEN ? ELSE summary_text END, closed_at = ? WHERE id = ?`, summary, summary, nowMs(), segID)
}
func (s *Store) CountSegmentFrames(ctx context.Context, segID int64) (int, error) {
	return queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM frames WHERE segment_id = ?`, segID)
}

func (s *Store) DeleteEmptySegment(ctx context.Context, ch model.ChannelID, segID int64) (deleted bool, err error) {
	err = withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if cnt, err := queryScalar[int](ctx, tx, `SELECT COUNT(*) FROM frames WHERE segment_id = ?`, segID); err != nil || cnt > 0 {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM segments WHERE id = ?`, segID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE channels SET active_segment_id = 0, updated_at = ? WHERE channel_id = ? AND active_segment_id = ?`, nowMs(), string(ch), segID); err != nil {
			return err
		}
		deleted = true
		return nil
	})
	return deleted, err
}

func (s *Store) ListIdleOpenSegments(ctx context.Context, idleCutoff time.Time, limit int) ([]*SegmentRecord, error) {
	recs, err := selectAll[SegmentRecord](ctx, s.readDB, segmentSelect+` WHERE closed_at = 0 AND last_active_at < ? ORDER BY last_active_at ASC LIMIT ?`, idleCutoff.UnixMilli(), defaultLimit(limit, 20))
	out := make([]*SegmentRecord, len(recs))
	for i := range recs {
		out[i] = &recs[i]
	}
	return out, err
}

func (s *Store) ListFrames(ctx context.Context, segID int64) ([]FrameRecord, error) {
	return selectAll[FrameRecord](ctx, s.readDB, `SELECT id, segment_id, channel_id, frame_index, role, payload_json, est_tokens, created_at FROM frames WHERE segment_id = ? ORDER BY frame_index ASC`, segID)
}
func (s *Store) DeleteFramesUpToIndex(ctx context.Context, segID int64, maxFrameIndex int) error {
	return s.exec(ctx, `DELETE FROM frames WHERE segment_id = ? AND frame_index <= ?`, segID, maxFrameIndex)
}

func (s *Store) UpdateSegmentScope(ctx context.Context, segID int64, scopeHash string, touchAt time.Time) error {
	touchAt = pick(touchAt.IsZero(), time.Now(), touchAt)
	return s.exec(ctx, `UPDATE segments SET scope_hash = ?, last_active_at = ? WHERE id = ?`, scopeHash, touchAt.UnixMilli(), segID)
}

func (s *Store) CommitTurnFrames(ctx context.Context, segID int64, trimUpToIdx int, recs []FrameRecord, touchAt time.Time) error {
	return s.CommitTurnFramesWithSeq(ctx, segID, trimUpToIdx, 0, recs, touchAt)
}

func (s *Store) CommitTurnFramesWithSeq(ctx context.Context, segID int64, trimUpToIdx int, lastCommittedSeq int64, recs []FrameRecord, touchAt time.Time) error {
	touchAt = pick(touchAt.IsZero(), time.Now(), touchAt)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if trimUpToIdx >= 0 {
			if _, err := tx.ExecContext(ctx, `DELETE FROM frames WHERE segment_id = ? AND frame_index <= ?`, segID, trimUpToIdx); err != nil {
				return err
			}
		}
		maxIdx, err := queryScalar[int](ctx, tx, `SELECT COALESCE(MAX(frame_index), -1) FROM frames WHERE segment_id = ?`, segID)
		if err != nil {
			return err
		}
		var chID model.ChannelID
		for i, rec := range recs {
			if chID == "" && rec.ChannelID != "" {
				chID = rec.ChannelID
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO frames (segment_id, channel_id, frame_index, role, payload_json, est_tokens, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				segID, string(rec.ChannelID), maxIdx+1+i, rec.Role, rec.PayloadJSON, rec.EstTokens, pick(rec.CreatedAt.IsZero(), touchAt, rec.CreatedAt).UnixMilli()); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE segments SET last_active_at = ?, last_committed_seq = MAX(last_committed_seq, ?) WHERE id = ?`, touchAt.UnixMilli(), lastCommittedSeq, segID); err != nil {
			return err
		}
		if lastCommittedSeq > 0 {
			if chID == "" {
				if rawCh, qerr := queryScalarOrZero[string](ctx, tx, `SELECT channel_id FROM segments WHERE id = ?`, segID); qerr == nil {
					chID = model.ChannelID(rawCh)
				}
			}
			if chID != "" {
				if _, err := tx.ExecContext(ctx, `UPDATE channels SET last_committed_seq = MAX(last_committed_seq, ?), updated_at = ? WHERE channel_id = ?`, lastCommittedSeq, touchAt.UnixMilli(), string(chID)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// --- Delivery Ledger & KV Metrics ---

func (s *Store) CreateDelivery(ctx context.Context, plan model.TurnPlan) (int64, error) {
	return s.CreateDeliveryWithStatus(ctx, plan, model.DeliveryPlanned)
}
func (s *Store) CreateDeliveryWithStatus(ctx context.Context, plan model.TurnPlan, status model.DeliveryStatus) (int64, error) {
	b, err := json.Marshal(plan)
	if err != nil {
		return 0, err
	}
	return execInsertID(ctx, s.writeDB, `INSERT INTO deliveries (channel_id, epoch, segment_id, status, trigger_user_id, plan_json, sent_json, created_at) VALUES (?, ?, ?, ?, ?, ?, '[]', ?)`,
		string(plan.ChannelID), plan.Epoch, plan.SegmentID, string(status), plan.TriggerUserID, string(b), nowMs())
}
func (s *Store) UpdateDelivery(ctx context.Context, id int64, status model.DeliveryStatus, sent []model.SentItem) error {
	b, err := json.Marshal(sent)
	if err != nil {
		return err
	}
	return s.exec(ctx, `UPDATE deliveries SET status = ?, sent_json = ? WHERE id = ?`, string(status), string(b), id)
}
func (s *Store) UpdateDeliveryWithPlan(ctx context.Context, id int64, status model.DeliveryStatus, plan model.TurnPlan, sent []model.SentItem) error {
	pb, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	sb, err := json.Marshal(sent)
	if err != nil {
		return err
	}
	return s.exec(ctx, `UPDATE deliveries SET status = ?, plan_json = ?, sent_json = ? WHERE id = ?`, string(status), string(pb), string(sb), id)
}
func (s *Store) MaxMessageSeq(ctx context.Context, ch model.ChannelID) (int64, error) {
	return queryScalar[int64](ctx, s.readDB, `SELECT COALESCE(MAX(seq), 0) FROM messages WHERE channel_id = ?`, string(ch))
}
func (s *Store) RecordKVMetric(ctx context.Context, m model.KVMetric) error {
	return s.exec(ctx, `INSERT INTO kv_metrics (channel_id, segment_id, model_id, attempt, prompt_tokens, cached_tokens, completion_tokens, prefix_hash, miss_reason, latency_ms, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(m.ChannelID), m.SegmentID, m.ModelID, m.Attempt, m.PromptTokens, m.CachedTokens, m.CompletionTokens, m.PrefixHash, m.MissReason, m.LatencyMs, tsOrNow(m.CreatedAt))
}
func (s *Store) RecentKVMetrics(ctx context.Context, limit int) ([]model.KVMetric, error) {
	return selectAll[model.KVMetric](ctx, s.readDB, `SELECT id, channel_id, segment_id, model_id, attempt, prompt_tokens, cached_tokens, completion_tokens, prefix_hash, miss_reason, latency_ms, created_at FROM kv_metrics ORDER BY id DESC LIMIT ?`, defaultLimit(limit, 50))
}
func (s *Store) RecordInferError(ctx context.Context, e model.InferError) error {
	return s.exec(ctx, `INSERT INTO infer_errors (role, model_id, status_code, err_kind, err_text, fallback_used, latency_ms, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		e.Role, e.ModelID, e.StatusCode, e.ErrKind, e.ErrText, pick(e.FallbackUsed, 1, 0), e.LatencyMs, tsOrNow(e.CreatedAt))
}
func (s *Store) ListRecentInferErrors(ctx context.Context, limit int) ([]model.InferError, error) {
	return selectAll[model.InferError](ctx, s.readDB, `SELECT id, role, model_id, status_code, err_kind, err_text, fallback_used, latency_ms, created_at FROM infer_errors ORDER BY id DESC LIMIT ?`, defaultLimit(limit, 50))
}

// --- L1 Episodes & L2 Profiles / Lore / Notes ---

func (s *Store) selectEpisodesWithEmbeds(ctx context.Context, query string, args ...any) ([]model.Episode, [][]byte, error) {
	type row struct {
		model.Episode
		EmbedF16 []byte `db:"embed_f16"`
	}
	rows, err := selectAll[row](ctx, s.readDB, query, args...)
	if err != nil || len(rows) == 0 {
		return nil, nil, err
	}
	eps, blobs := make([]model.Episode, len(rows)), make([][]byte, len(rows))
	for i, r := range rows {
		eps[i], blobs[i] = r.Episode, r.EmbedF16
	}
	return eps, blobs, nil
}

type EpisodeSeqRange struct {
	StartSeq int64 `db:"start_seq"`
	EndSeq   int64 `db:"end_seq"`
}

func (s *Store) ListEpisodeSeqRangesSince(ctx context.Context, ch model.ChannelID, minEndSeq int64) ([]EpisodeSeqRange, error) {
	return selectAll[EpisodeSeqRange](ctx, s.readDB, `SELECT start_seq, end_seq FROM episodes WHERE channel_id = ? AND end_seq >= ? ORDER BY start_seq ASC`, string(ch), minEndSeq)
}

func (s *Store) HasOverlappingEpisode(ctx context.Context, ch model.ChannelID, startSeq, endSeq int64) (bool, error) {
	if startSeq <= 0 || endSeq <= 0 {
		return false, nil
	}
	cnt, err := queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM episodes WHERE channel_id = ? AND start_seq <= ? AND end_seq >= ?`, string(ch), endSeq, startSeq)
	return cnt > 0, err
}

// EpisodeCoverageRatio computes the fraction [0,1] of [startSeq..endSeq] already covered by existing episodes.
func (s *Store) EpisodeCoverageRatio(ctx context.Context, ch model.ChannelID, startSeq, endSeq int64) (float64, error) {
	if startSeq <= 0 || endSeq < startSeq {
		return 0, nil
	}
	ranges, err := selectAll[EpisodeSeqRange](ctx, s.readDB, `SELECT start_seq, end_seq FROM episodes WHERE channel_id = ? AND start_seq <= ? AND end_seq >= ? ORDER BY start_seq ASC`, string(ch), endSeq, startSeq)
	if err != nil || len(ranges) == 0 {
		return 0, err
	}
	var covered, curLo, curHi int64
	for _, r := range ranges {
		lo, hi := max(r.StartSeq, startSeq), min(r.EndSeq, endSeq)
		if lo > hi {
			continue
		}
		if curHi == 0 {
			curLo, curHi = lo, hi
		} else if lo <= curHi+1 {
			curHi = max(curHi, hi)
		} else {
			covered += curHi - curLo + 1
			curLo, curHi = lo, hi
		}
	}
	if curHi > 0 {
		covered += curHi - curLo + 1
	}
	return float64(covered) / float64(endSeq-startSeq+1), nil
}

func (s *Store) SaveEpisode(ctx context.Context, ep *model.Episode, embedF16 []byte) error {
	return s.SaveEpisodeWithSearchText(ctx, ep, embedF16, "")
}

func (s *Store) SaveEpisodeWithSearchText(ctx context.Context, ep *model.Episode, embedF16 []byte, extraSearchText string) error {
	ep.CreatedAt = pick(ep.CreatedAt.IsZero(), time.Now(), ep.CreatedAt)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		id, err := execInsertID(ctx, tx, `INSERT INTO episodes (channel_id, start_seq, end_seq, start_ts, end_ts, topic, summary, participants_json, notable_json, embed_f16, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			string(ep.ChannelID), ep.StartSeq, ep.EndSeq, ep.StartTS.UnixMilli(), ep.EndTS.UnixMilli(), ep.Topic, ep.Summary, mustJSON(ep.Participants), mustJSON(ep.Notable), embedF16, ep.CreatedAt.UnixMilli())
		if err != nil {
			return err
		}
		ep.ID = id
		searchText := ep.Topic + " " + ep.Summary + " " + strings.Join(ep.Notable, " ")
		if extra := strings.TrimSpace(extraSearchText); extra != "" {
			searchText += " " + extra
		}
		if toks := TokenizeCJK(searchText); toks != "" {
			_, err = tx.ExecContext(ctx, `INSERT INTO episodes_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`, id, toks, FTSChannelKey(string(ep.ChannelID)), string(ep.ChannelID))
		}
		return err
	})
}

type EpisodeIndexRow struct {
	ID           int64                      `db:"id"`
	ChannelID    model.ChannelID            `db:"channel_id"`
	StartTS      time.Time                  `db:"start_ts"`
	EndTS        time.Time                  `db:"end_ts"`
	Participants []model.EpisodeParticipant `db:"participants_json"`
	EmbedF16     []byte                     `db:"embed_f16"`
}

func (s *Store) streamEpisodeIndexQuery(ctx context.Context, fn func(r EpisodeIndexRow), query string, args ...any) (int, error) {
	rows, err := s.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	var (
		id, startMs, endMs int64
		ch, partRaw        string
		blob               []byte
	)
	for rows.Next() {
		if err := rows.Scan(&id, &ch, &startMs, &endMs, &partRaw, &blob); err != nil {
			return n, err
		}
		var parts []model.EpisodeParticipant
		if len(partRaw) > 2 {
			_ = json.Unmarshal([]byte(partRaw), &parts)
		}
		r := EpisodeIndexRow{
			ID:           id,
			ChannelID:    model.ChannelID(ch),
			Participants: parts,
			EmbedF16:     blob,
		}
		if startMs > 0 {
			r.StartTS = time.UnixMilli(startMs)
		}
		if endMs > 0 {
			r.EndTS = time.UnixMilli(endMs)
		}
		fn(r)
		n++
	}
	return n, rows.Err()
}

func (s *Store) StreamEpisodeIndexRows(ctx context.Context, fn func(r EpisodeIndexRow)) (int, error) {
	return s.streamEpisodeIndexQuery(ctx, fn,
		`SELECT id, channel_id, start_ts, end_ts, participants_json, embed_f16 FROM episodes WHERE embed_f16 IS NOT NULL ORDER BY id ASC`)
}

// StreamEpisodeIndexRowsAfterID streams only newly inserted episodes (id > afterID) for zero-copy incremental index reloads.
func (s *Store) StreamEpisodeIndexRowsAfterID(ctx context.Context, afterID int64, fn func(r EpisodeIndexRow)) (int, error) {
	return s.streamEpisodeIndexQuery(ctx, fn,
		`SELECT id, channel_id, start_ts, end_ts, participants_json, embed_f16 FROM episodes WHERE id > ? AND embed_f16 IS NOT NULL ORDER BY id ASC`, afterID)
}

func (s *Store) bumpMetaRevTx(ctx context.Context, tx *sqlx.Tx, key string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO kv_meta (key, value) VALUES (?, '1') ON CONFLICT(key) DO UPDATE SET value = CAST(COALESCE(CAST(value AS INTEGER), 0) + 1 AS TEXT)`, key)
	return err
}

func (s *Store) bumpMetaRev(ctx context.Context, key string) error {
	return s.exec(ctx, `INSERT INTO kv_meta (key, value) VALUES (?, '1') ON CONFLICT(key) DO UPDATE SET value = CAST(COALESCE(CAST(value AS INTEGER), 0) + 1 AS TEXT)`, key)
}

func (s *Store) metaRevInt64(ctx context.Context, key string) int64 {
	raw, err := s.GetMeta(ctx, key)
	if err != nil || raw == "" {
		return 0
	}
	v, _ := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	return v
}

// EpisodeVecRev returns a monotonic revision bumped on in-place episode/digest embedding rewrites.
func (s *Store) EpisodeVecRev(ctx context.Context) int64 {
	return s.metaRevInt64(ctx, "episode_vec_rev")
}

func (s *Store) UpdateEpisodeEmbed(ctx context.Context, id int64, embedF16 []byte) error {
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE episodes SET embed_f16 = ? WHERE id = ?`, embedF16, id); err != nil {
			return err
		}
		return s.bumpMetaRevTx(ctx, tx, "episode_vec_rev")
	})
}
func (s *Store) BatchUpdateEpisodeEmbeds(ctx context.Context, updates map[int64][]byte) error {
	if len(updates) == 0 {
		return nil
	}
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		stmt, err := tx.PrepareContext(ctx, `UPDATE episodes SET embed_f16 = ? WHERE id = ?`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for id, blob := range updates {
			if _, err := stmt.ExecContext(ctx, blob, id); err != nil {
				return err
			}
		}
		return s.bumpMetaRevTx(ctx, tx, "episode_vec_rev")
	})
}
func (s *Store) ListEpisodes(ctx context.Context, ch model.ChannelID, limit int) ([]model.Episode, [][]byte, error) {
	return s.selectEpisodesWithEmbeds(ctx, `SELECT `+episodeCols+`, embed_f16 FROM episodes WHERE channel_id = ? ORDER BY end_ts DESC LIMIT ?`, string(ch), defaultLimit(limit, 200))
}
func (s *Store) ListEpisodesMeta(ctx context.Context, ch model.ChannelID, limit int) ([]model.Episode, error) {
	return selectAll[model.Episode](ctx, s.readDB, episodeSelect+` WHERE channel_id = ? ORDER BY end_ts DESC LIMIT ?`, string(ch), defaultLimit(limit, 200))
}
func (s *Store) CountEpisodesByChannel(ctx context.Context) (map[model.ChannelID]int, error) {
	// Unary +channel_id prevents SQLite from choosing idx_episodes_chan_seq (which forces random
	// table lookups to evaluate length(embed_f16)) and directs it to covering idx_episodes_embed_len.
	return queryMap[model.ChannelID, int](ctx, s.readDB, `SELECT channel_id AS k, COUNT(*) AS v FROM episodes WHERE COALESCE(length(embed_f16), 0) > 0 GROUP BY +channel_id`)
}
func (s *Store) AuditChannelEpisodeStats(ctx context.Context, ch model.ChannelID, expectedBytes int) (total, missing int, err error) {
	err = s.readDB.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(SUM(CASE WHEN COALESCE(length(embed_f16), 0) != ? THEN 1 ELSE 0 END), 0) FROM episodes WHERE channel_id = ?`,
		expectedBytes, string(ch)).Scan(&total, &missing)
	return total, missing, err
}
func (s *Store) RecentEpisodesSince(ctx context.Context, ch model.ChannelID, sinceTS time.Time, limit int) ([]model.Episode, error) {
	return selectAll[model.Episode](ctx, s.readDB, episodeSelect+` WHERE channel_id = ? AND end_ts >= ? ORDER BY end_ts DESC LIMIT ?`, string(ch), sinceTS.UnixMilli(), defaultLimit(limit, 3))
}
func (s *Store) AllEpisodesWithEmbeds(ctx context.Context) ([]model.Episode, [][]byte, error) {
	return s.selectEpisodesWithEmbeds(ctx, `SELECT `+episodeCols+`, embed_f16 FROM episodes ORDER BY id ASC`)
}
func (s *Store) EpisodeEmbedStats(ctx context.Context) (count int, maxID int64, err error) {
	err = s.readDB.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(MAX(id), 0) FROM episodes WHERE COALESCE(length(embed_f16), 0) > 0`).Scan(&count, &maxID)
	return count, maxID, err
}
func (s *Store) EpisodesMissingEmbed(ctx context.Context, expectedBytes, limit int) ([]model.Episode, error) {
	return selectAll[model.Episode](ctx, s.readDB, episodeSelect+` WHERE COALESCE(length(embed_f16), 0) < ? OR COALESCE(length(embed_f16), 0) > ? ORDER BY id DESC LIMIT ?`, expectedBytes, expectedBytes, defaultLimit(limit, 20))
}
func (s *Store) StreamEpisodeEmbeds(ctx context.Context, fn func(id int64, ch model.ChannelID, blob []byte)) (int, error) {
	type row struct {
		ID        int64           `db:"id"`
		ChannelID model.ChannelID `db:"channel_id"`
		EmbedF16  []byte          `db:"embed_f16"`
	}
	return streamRows(ctx, s.readDB, func(r row) bool { fn(r.ID, r.ChannelID, r.EmbedF16); return true }, `SELECT id, channel_id, embed_f16 FROM episodes WHERE embed_f16 IS NOT NULL ORDER BY id ASC`)
}

func (s *Store) SearchEpisodesFTS(ctx context.Context, ch model.ChannelID, query string, limit int) ([]model.Episode, error) {
	return s.SearchEpisodesFTSFiltered(ctx, ch, query, nil, 0, 0, limit)
}

func (s *Store) SearchEpisodesFTSFiltered(ctx context.Context, ch model.ChannelID, query string, memberIDs []string, sinceMs, untilMs int64, limit int) ([]model.Episode, error) {
	lim := defaultLimit(limit, 20)
	args := []any{string(ch)}
	cond := `e.channel_id = ?` +
		optClause(sinceMs > 0, ` AND e.end_ts >= ?`, sinceMs, &args) +
		optClause(untilMs > 0, ` AND e.start_ts <= ?`, untilMs, &args)
	if len(memberIDs) > 0 {
		mConds := make([]string, 0, min(len(memberIDs), 5))
		for _, mid := range memberIDs[:min(len(memberIDs), 5)] {
			if t := strings.TrimSpace(mid); t != "" {
				mConds = append(mConds, `e.participants_json LIKE ? ESCAPE '\'`)
				args = append(args, `%"id":"`+escapeLike(t)+`"%`)
			}
		}
		if len(mConds) > 0 {
			cond += ` AND (` + strings.Join(mConds, ` OR `) + `)`
		}
	}
	ftsQ, _ := BuildFTSQueryFiltered(query, false)
	if ftsQ == "" {
		ftsQ = BuildFTSQuery(query, false)
	}
	epColsE := `e.id, e.channel_id, e.start_seq, e.end_seq, e.start_ts, e.end_ts, e.topic, e.summary, e.participants_json, e.notable_json, e.created_at`
	if ftsQ == "" {
		return selectAll[model.Episode](ctx, s.readDB, `SELECT `+epColsE+` FROM episodes e WHERE `+cond+` ORDER BY e.end_ts DESC LIMIT ?`, append(args, lim)...)
	}
	scopedMatch := fmt.Sprintf(`ch_key : "%s" AND tokens : (%s)`, FTSChannelKey(string(ch)), ftsQ)
	return selectAll[model.Episode](ctx, s.readDB,
		`SELECT `+epColsE+` FROM episodes_fts f JOIN episodes e ON e.id = f.rowid WHERE episodes_fts MATCH ? AND `+cond+` ORDER BY bm25(episodes_fts, 1.0, 0.0), e.end_ts DESC LIMIT ?`,
		append(append([]any{scopedMatch}, args...), lim)...)
}

func (s *Store) GetEpisodesByIDs(ctx context.Context, ch model.ChannelID, ids []int64) (map[int64]model.Episode, error) {
	out := make(map[int64]model.Episode, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	eps, err := selectAll[model.Episode](ctx, s.readDB, episodeSelect+` WHERE channel_id = ? AND id IN (?)`, string(ch), ids)
	for _, ep := range eps {
		out[ep.ID] = ep
	}
	return out, err
}

func mustJSONSlice[T any](s []T) string {
	if len(s) == 0 {
		return "[]"
	}
	return mustJSON(s)
}

func (s *Store) GetProfile(ctx context.Context, ch model.ChannelID, memberID string) (*model.MemberProfile, error) {
	p, err := selectOnePtr[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? AND member_id = ?`, string(ch), memberID)
	if errors.Is(err, sql.ErrNoRows) {
		return &model.MemberProfile{ChannelID: ch, MemberID: memberID}, nil
	}
	return p, err
}
func (s *Store) GetMemberQuietUntil(ctx context.Context, ch model.ChannelID, memberID string) (int64, error) {
	if memberID == "" {
		return 0, nil
	}
	return queryScalarOrZero[int64](ctx, s.readDB, `SELECT quiet_until FROM profiles WHERE channel_id = ? AND member_id = ?`, string(ch), memberID)
}
func buildProfileFTSText(p *model.MemberProfile, displayName string, aliases []string, nowMs int64) string {
	var parts []string
	if dn := strings.TrimSpace(displayName); dn != "" {
		parts = append(parts, dn)
	}
	for _, al := range aliases {
		if t := strings.TrimSpace(al); t != "" {
			parts = append(parts, t)
		}
	}
	if s := strings.TrimSpace(p.Summary); s != "" {
		parts = append(parts, s)
	}
	for _, f := range p.Facts {
		if !f.Tentative && f.Confidence >= 0.5 && strings.TrimSpace(f.Text) != "" {
			parts = append(parts, f.Text)
		}
	}
	for _, ev := range p.RecentEvents {
		if strings.TrimSpace(ev.Text) != "" && (ev.ExpiresAt <= 0 || ev.ExpiresAt > nowMs) {
			parts = append(parts, ev.Text)
		}
	}
	for _, j := range p.Jokes {
		if (j.Hits >= 2 || j.Hits == 0) && strings.TrimSpace(j.Text) != "" {
			parts = append(parts, j.Text)
		}
	}
	if st := strings.TrimSpace(p.StyleNote); st != "" {
		parts = append(parts, st)
	}
	if bt := strings.TrimSpace(p.BehaviorTag); bt != "" {
		parts = append(parts, bt)
	}
	return strings.Join(parts, " ")
}

func (s *Store) SaveProfile(ctx context.Context, p *model.MemberProfile) error {
	now := nowMs()
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		rowid, err := queryScalar[int64](ctx, tx, `INSERT INTO profiles (channel_id, member_id, summary, facts_json, jokes_json, events_json, style_note, style_history_json, relation_note, relation_history_json, boundary_note, dismiss_count, last_dismissed_at, quiet_until, behavior_tag, pending_obs, last_consolidated_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(channel_id, member_id) DO UPDATE SET summary = excluded.summary, facts_json = excluded.facts_json, jokes_json = excluded.jokes_json, events_json = excluded.events_json, style_note = excluded.style_note, style_history_json = excluded.style_history_json, relation_note = excluded.relation_note, relation_history_json = excluded.relation_history_json, boundary_note = excluded.boundary_note, dismiss_count = excluded.dismiss_count, last_dismissed_at = excluded.last_dismissed_at, quiet_until = excluded.quiet_until, behavior_tag = excluded.behavior_tag, pending_obs = excluded.pending_obs, last_consolidated_at = excluded.last_consolidated_at, updated_at = excluded.updated_at RETURNING rowid`,
			string(p.ChannelID), p.MemberID, strings.TrimSpace(p.Summary),
			mustJSONSlice(p.Facts), mustJSONSlice(p.Jokes), mustJSONSlice(p.RecentEvents),
			strings.TrimSpace(p.StyleNote), mustJSONSlice(p.StyleHistory),
			strings.TrimSpace(p.RelationNote), mustJSONSlice(p.RelationHistory),
			strings.TrimSpace(p.BoundaryNote), p.DismissCount, p.LastDismissedAt, p.QuietUntil,
			strings.TrimSpace(p.BehaviorTag), p.PendingObs, p.LastConsolidatedAt, now)
		if err != nil {
			return err
		}
		_, _ = tx.ExecContext(ctx, `DELETE FROM profiles_fts WHERE rowid = ?`, rowid)
		dn, _ := queryScalarOrZero[string](ctx, tx, `SELECT display_name FROM members WHERE channel_id = ? AND member_id = ?`, string(p.ChannelID), p.MemberID)
		var aliases []string
		_ = tx.SelectContext(ctx, &aliases, `SELECT alias FROM member_aliases WHERE channel_id = ? AND member_id = ? ORDER BY last_seen DESC LIMIT 6`, string(p.ChannelID), p.MemberID)
		if toks := TokenizeCJK(buildProfileFTSText(p, dn, aliases, now)); toks != "" {
			if _, err = tx.ExecContext(ctx, `INSERT INTO profiles_fts (rowid, tokens, ch_key, channel_id, member_id) VALUES (?, ?, ?, ?, ?)`, rowid, toks, FTSChannelKey(string(p.ChannelID)), string(p.ChannelID), p.MemberID); err == nil {
				s.profilesFTSReady.Store(p.ChannelID, struct{}{})
			}
		}
		return err
	})
}
func (s *Store) ListProfiles(ctx context.Context, ch model.ChannelID, limit int) ([]model.MemberProfile, error) {
	return selectAll[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? ORDER BY updated_at DESC LIMIT ?`, string(ch), defaultLimit(limit, 50))
}
func (s *Store) ListAllProfiles(ctx context.Context, ch model.ChannelID) ([]model.MemberProfile, error) {
	return selectAll[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? ORDER BY updated_at DESC`, string(ch))
}
func (s *Store) ListProfilesPendingConsolidation(ctx context.Context, ch model.ChannelID, minPending, limit int) ([]model.MemberProfile, error) {
	return selectAll[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? AND pending_obs >= ? ORDER BY pending_obs DESC, updated_at DESC LIMIT ?`, string(ch), max(minPending, 1), defaultLimit(limit, 10))
}
func (s *Store) ListProfilesNeedingConsolidation(ctx context.Context, ch model.ChannelID, minPending int, staleCutoffMs int64, limit int) ([]model.MemberProfile, error) {
	return selectAll[model.MemberProfile](ctx, s.readDB,
		profileSelect+` WHERE channel_id = ? AND (pending_obs >= ? OR (pending_obs >= 2 AND last_consolidated_at < ?)) ORDER BY pending_obs DESC, updated_at DESC LIMIT ?`,
		string(ch), max(minPending, 1), staleCutoffMs, defaultLimit(limit, 10))
}
func (s *Store) SearchProfilesFTS(ctx context.Context, ch model.ChannelID, query string, limit int) ([]string, error) {
	ftsQ, _ := BuildFTSQueryFiltered(query, false)
	if ftsQ == "" {
		ftsQ = BuildFTSQuery(query, false)
	}
	if ftsQ == "" {
		return nil, nil
	}
	scopedMatch := fmt.Sprintf(`ch_key : "%s" AND tokens : (%s)`, FTSChannelKey(string(ch)), ftsQ)
	return queryCol[string](ctx, s.readDB,
		`SELECT p.member_id FROM profiles_fts f JOIN profiles p ON p.rowid = f.rowid WHERE profiles_fts MATCH ? AND p.channel_id = ? ORDER BY bm25(profiles_fts, 1.0, 0.0) LIMIT ?`,
		scopedMatch, string(ch), defaultLimit(limit, 15))
}
func (s *Store) HasProfilesFTSForChannel(ctx context.Context, ch model.ChannelID) bool {
	if _, ok := s.profilesFTSReady.Load(ch); ok {
		return true
	}
	var hit int
	err := s.readDB.QueryRowContext(ctx, `SELECT 1 FROM profiles_fts WHERE profiles_fts MATCH ? LIMIT 1`, `ch_key : "`+FTSChannelKey(string(ch))+`"`).Scan(&hit)
	if err == nil && hit == 1 {
		s.profilesFTSReady.Store(ch, struct{}{})
		return true
	}
	return false
}
func (s *Store) DeleteProfile(ctx context.Context, ch model.ChannelID, memberID string) error {
	s.profilesFTSReady.Delete(ch)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if rowid, err := queryScalar[int64](ctx, tx, `SELECT rowid FROM profiles WHERE channel_id = ? AND member_id = ?`, string(ch), memberID); err == nil && rowid > 0 {
			_, _ = tx.ExecContext(ctx, `DELETE FROM profiles_fts WHERE rowid = ?`, rowid)
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM profiles WHERE channel_id = ? AND member_id = ?`, string(ch), memberID)
		return err
	})
}
func (s *Store) DeleteProfilesByIDs(ctx context.Context, ch model.ChannelID, memberIDs []string) (int64, error) {
	if len(memberIDs) == 0 {
		return 0, nil
	}
	var affected int64
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		qSel, argsSel, err := sqlx.In(`SELECT rowid FROM profiles WHERE channel_id = ? AND member_id IN (?)`, string(ch), memberIDs)
		if err != nil {
			return err
		}
		var rowids []int64
		if err := tx.SelectContext(ctx, &rowids, qSel, argsSel...); err == nil {
			for _, rid := range rowids {
				_, _ = tx.ExecContext(ctx, `DELETE FROM profiles_fts WHERE rowid = ?`, rid)
			}
		}
		q, args, err := sqlx.In(`DELETE FROM profiles WHERE channel_id = ? AND member_id IN (?)`, string(ch), memberIDs)
		if err != nil {
			return err
		}
		affected, err = execRowsAffected(ctx, tx, q, args...)
		return err
	})
	return affected, err
}
func (s *Store) ListChannelMemberAliases(ctx context.Context, ch model.ChannelID) (map[string][]string, error) {
	type row struct {
		MemberID string `db:"member_id"`
		Alias    string `db:"alias"`
	}
	out := make(map[string][]string)
	_, err := streamRows(ctx, s.readDB, func(r row) bool {
		if a := strings.TrimSpace(r.Alias); a != "" {
			out[r.MemberID] = append(out[r.MemberID], a)
		}
		return true
	}, `SELECT member_id, alias FROM member_aliases WHERE channel_id = ? ORDER BY last_seen DESC`, string(ch))
	return out, err
}
func (s *Store) ListMemberAliasesByIDs(ctx context.Context, ch model.ChannelID, memberIDs []string) (map[string][]string, error) {
	out := make(map[string][]string, len(memberIDs))
	if len(memberIDs) == 0 {
		return out, nil
	}
	type row struct {
		MemberID string `db:"member_id"`
		Alias    string `db:"alias"`
	}
	_, err := streamRows(ctx, s.readDB, func(r row) bool {
		if a := strings.TrimSpace(r.Alias); a != "" {
			out[r.MemberID] = append(out[r.MemberID], a)
		}
		return true
	}, `SELECT member_id, alias FROM member_aliases WHERE channel_id = ? AND member_id IN (?) ORDER BY last_seen DESC`, string(ch), memberIDs)
	return out, err
}
func (s *Store) ListEpisodesForMember(ctx context.Context, ch model.ChannelID, memberID string, limit int) ([]model.Episode, error) {
	if strings.TrimSpace(memberID) == "" {
		return nil, nil
	}
	pat := `%"id":"` + escapeLike(strings.TrimSpace(memberID)) + `"%`
	return selectAll[model.Episode](ctx, s.readDB, episodeSelect+` WHERE channel_id = ? AND participants_json LIKE ? ESCAPE '\' ORDER BY end_ts DESC LIMIT ?`, string(ch), pat, defaultLimit(limit, 8))
}

func (s *Store) GetProfilesByIDs(ctx context.Context, ch model.ChannelID, memberIDs []string) ([]model.MemberProfile, error) {
	seen, uniq := make(map[string]bool, len(memberIDs)), make([]string, 0, len(memberIDs))
	for _, id := range memberIDs {
		if id = strings.TrimSpace(id); id != "" && !seen[id] {
			seen[id] = true
			uniq = append(uniq, id)
		}
	}
	if len(uniq) == 0 {
		return nil, nil
	}
	return selectAll[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? AND member_id IN (?)`, string(ch), uniq)
}

func (s *Store) UpsertLore(ctx context.Context, entry model.LoreEntry) error {
	ts := tsOrNow(entry.UpdatedAt)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		var id int64
		var meaning string
		if err := tx.QueryRowContext(ctx,
			`INSERT INTO lore (channel_id, term, meaning, confidence, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, term) DO UPDATE SET meaning = CASE WHEN lore.confidence >= 0.75 AND excluded.confidence < lore.confidence THEN lore.meaning ELSE excluded.meaning END, confidence = MIN(0.95, MAX(lore.confidence, excluded.confidence) + 0.15), updated_at = excluded.updated_at RETURNING id, meaning`,
			string(entry.ChannelID), entry.Term, entry.Meaning, cmp.Or(max(entry.Confidence, 0), 0.45), ts).Scan(&id, &meaning); err != nil {
			return err
		}
		_, _ = tx.ExecContext(ctx, `DELETE FROM lore_fts WHERE rowid = ?`, id)
		if toks := TokenizeCJK(entry.Term + " " + meaning); toks != "" {
			_, err := tx.ExecContext(ctx, `INSERT INTO lore_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`, id, toks, FTSChannelKey(string(entry.ChannelID)), string(entry.ChannelID))
			return err
		}
		return nil
	})
}

// ReplaceLoreEntry directly saves a curated lore entry (preserving explicit confidence/timestamp during consolidation).
func (s *Store) ReplaceLoreEntry(ctx context.Context, entry model.LoreEntry) error {
	ts := tsOrNow(entry.UpdatedAt)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		var id int64
		if err := tx.QueryRowContext(ctx,
			`INSERT INTO lore (channel_id, term, meaning, confidence, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, term) DO UPDATE SET meaning = excluded.meaning, confidence = excluded.confidence, updated_at = excluded.updated_at RETURNING id`,
			string(entry.ChannelID), entry.Term, entry.Meaning, cmp.Or(max(entry.Confidence, 0), 0.55), ts).Scan(&id); err != nil {
			return err
		}
		_, _ = tx.ExecContext(ctx, `DELETE FROM lore_fts WHERE rowid = ?`, id)
		if toks := TokenizeCJK(entry.Term + " " + entry.Meaning); toks != "" {
			_, err := tx.ExecContext(ctx, `INSERT INTO lore_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`, id, toks, FTSChannelKey(string(entry.ChannelID)), string(entry.ChannelID))
			return err
		}
		return nil
	})
}

// ReplaceLorePoolAtomic deletes deleteIDs and inserts/updates entries inside a single SQLite transaction
// so lore consolidation can never leave a channel with wiped lore on mid-way failure.
func (s *Store) ReplaceLorePoolAtomic(ctx context.Context, deleteIDs []int64, entries []model.LoreEntry) error {
	if len(deleteIDs) == 0 && len(entries) == 0 {
		return nil
	}
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for chunk := range slices.Chunk(deleteIDs, 200) {
			for _, id := range chunk {
				_, _ = tx.ExecContext(ctx, `DELETE FROM lore_fts WHERE rowid = ?`, id)
			}
			q, args, err := sqlx.In(`DELETE FROM lore WHERE id IN (?)`, chunk)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, q, args...); err != nil {
				return err
			}
		}
		for _, entry := range entries {
			ts := tsOrNow(entry.UpdatedAt)
			var id int64
			if err := tx.QueryRowContext(ctx,
				`INSERT INTO lore (channel_id, term, meaning, confidence, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, term) DO UPDATE SET meaning = excluded.meaning, confidence = excluded.confidence, updated_at = excluded.updated_at RETURNING id`,
				string(entry.ChannelID), entry.Term, entry.Meaning, cmp.Or(max(entry.Confidence, 0), 0.55), ts).Scan(&id); err != nil {
				return err
			}
			_, _ = tx.ExecContext(ctx, `DELETE FROM lore_fts WHERE rowid = ?`, id)
			if toks := TokenizeCJK(entry.Term + " " + entry.Meaning); toks != "" {
				if _, err := tx.ExecContext(ctx, `INSERT INTO lore_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`, id, toks, FTSChannelKey(string(entry.ChannelID)), string(entry.ChannelID)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// ReplaceLoreEntriesBatch atomically replaces multiple curated lore entries in a single transaction.
func (s *Store) ReplaceLoreEntriesBatch(ctx context.Context, entries []model.LoreEntry) error {
	if len(entries) == 0 {
		return nil
	}
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for _, entry := range entries {
			ts := tsOrNow(entry.UpdatedAt)
			var id int64
			if err := tx.QueryRowContext(ctx,
				`INSERT INTO lore (channel_id, term, meaning, confidence, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, term) DO UPDATE SET meaning = excluded.meaning, confidence = excluded.confidence, updated_at = excluded.updated_at RETURNING id`,
				string(entry.ChannelID), entry.Term, entry.Meaning, cmp.Or(max(entry.Confidence, 0), 0.55), ts).Scan(&id); err != nil {
				return err
			}
			_, _ = tx.ExecContext(ctx, `DELETE FROM lore_fts WHERE rowid = ?`, id)
			if toks := TokenizeCJK(entry.Term + " " + entry.Meaning); toks != "" {
				if _, err := tx.ExecContext(ctx, `INSERT INTO lore_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`, id, toks, FTSChannelKey(string(entry.ChannelID)), string(entry.ChannelID)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Store) DeleteLoreByIDs(ctx context.Context, ids []int64) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	var total int64
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for chunk := range slices.Chunk(ids, 200) {
			for _, id := range chunk {
				_, _ = tx.ExecContext(ctx, `DELETE FROM lore_fts WHERE rowid = ?`, id)
			}
			q, args, err := sqlx.In(`DELETE FROM lore WHERE id IN (?)`, chunk)
			if err != nil {
				return err
			}
			n, err := execRowsAffected(ctx, tx, q, args...)
			if err != nil {
				return err
			}
			total += n
		}
		return nil
	})
	return total, err
}

func (s *Store) PruneLoreByTerms(ctx context.Context, lowerTerms []string) (int64, error) {
	clean := make([]string, 0, len(lowerTerms))
	for _, t := range lowerTerms {
		if v := strings.ToLower(strings.TrimSpace(t)); v != "" {
			clean = append(clean, v)
		}
	}
	if len(clean) == 0 {
		return 0, nil
	}
	q, args, err := sqlx.In(`SELECT id FROM lore WHERE LOWER(TRIM(term)) IN (?)`, clean)
	if err != nil {
		return 0, err
	}
	var ids []int64
	if err := s.readDB.SelectContext(ctx, &ids, q, args...); err != nil || len(ids) == 0 {
		return 0, err
	}
	return s.DeleteLoreByIDs(ctx, ids)
}

func loreDecayedScore(conf float64, updatedAtMs, nowMs int64) float64 {
	if updatedAtMs <= 0 || nowMs <= updatedAtMs {
		return conf
	}
	ageDays := float64(nowMs-updatedAtMs) / (24 * 3600 * 1000)
	return conf * math.Exp(-math.Ln2*ageDays/60.0)
}

// PruneStaleLore expires stale low-confidence lore and enforces per-channel caps using 60-day
// half-life decay plus a protected fresh-candidate pool so immortal old terms never starve new lore.
func (s *Store) PruneStaleLore(ctx context.Context, maxPerChannel, expireLowConfDays int) (total int64, err error) {
	now := time.Now()
	nowMillis := now.UnixMilli()
	if expireLowConfDays > 0 {
		cutoff := now.AddDate(0, 0, -expireLowConfDays).UnixMilli()
		var expiredIDs []int64
		if err = s.readDB.SelectContext(ctx, &expiredIDs, `SELECT id FROM lore WHERE confidence < 0.55 AND updated_at < ?`, cutoff); err != nil {
			return 0, err
		}
		if len(expiredIDs) > 0 {
			if total, err = s.DeleteLoreByIDs(ctx, expiredIDs); err != nil {
				return 0, err
			}
		}
	}
	if maxPerChannel <= 0 {
		return total, nil
	}
	type loreSlim struct {
		ID         int64   `db:"id"`
		ChannelID  string  `db:"channel_id"`
		Confidence float64 `db:"confidence"`
		UpdatedAt  int64   `db:"updated_at"`
	}
	rows, err := selectAll[loreSlim](ctx, s.readDB, `SELECT id, channel_id, confidence, updated_at FROM lore`)
	if err != nil || len(rows) == 0 {
		return total, err
	}
	byCh := make(map[string][]loreSlim)
	for _, r := range rows {
		byCh[r.ChannelID] = append(byCh[r.ChannelID], r)
	}
	freshCutoff := now.AddDate(0, 0, -14).UnixMilli()
	var dropIDs []int64
	for _, list := range byCh {
		if len(list) <= maxPerChannel {
			continue
		}
		kept := make(map[int64]bool, maxPerChannel)
		// Reserve up to 25% (max 30) of capacity for fresh (<14d) tentative candidates when cap >= 10
		// so active channels with ~120 old conf>=0.60 entries never starve newly discovered lore.
		if maxPerChannel >= 10 {
			reserveCap := min(maxPerChannel/4, 30)
			var freshCand []loreSlim
			for _, it := range list {
				if it.Confidence < 0.60 && it.UpdatedAt >= freshCutoff {
					freshCand = append(freshCand, it)
				}
			}
			slices.SortFunc(freshCand, func(a, b loreSlim) int {
				return cmp.Or(cmp.Compare(b.UpdatedAt, a.UpdatedAt), cmp.Compare(b.ID, a.ID))
			})
			for _, it := range freshCand[:min(len(freshCand), reserveCap)] {
				kept[it.ID] = true
			}
		}
		remSlots := maxPerChannel - len(kept)
		var others []loreSlim
		for _, it := range list {
			if !kept[it.ID] {
				others = append(others, it)
			}
		}
		slices.SortFunc(others, func(a, b loreSlim) int {
			sa, sb := loreDecayedScore(a.Confidence, a.UpdatedAt, nowMillis), loreDecayedScore(b.Confidence, b.UpdatedAt, nowMillis)
			return cmp.Or(cmp.Compare(sb, sa), cmp.Compare(b.UpdatedAt, a.UpdatedAt), cmp.Compare(b.ID, a.ID))
		})
		for _, it := range others[:min(len(others), remSlots)] {
			kept[it.ID] = true
		}
		for _, it := range list {
			if !kept[it.ID] {
				dropIDs = append(dropIDs, it.ID)
			}
		}
	}
	if len(dropIDs) == 0 {
		return total, nil
	}
	n, err := s.DeleteLoreByIDs(ctx, dropIDs)
	return total + n, err
}

func (s *Store) ListLore(ctx context.Context, ch model.ChannelID, limit int) ([]model.LoreEntry, error) {
	return selectAll[model.LoreEntry](ctx, s.readDB, `SELECT id, channel_id, term, meaning, confidence, updated_at FROM lore WHERE channel_id = ? ORDER BY confidence DESC, updated_at DESC LIMIT ?`, string(ch), defaultLimit(limit, 30))
}

func (s *Store) ListAllLore(ctx context.Context, ch model.ChannelID) ([]model.LoreEntry, error) {
	return selectAll[model.LoreEntry](ctx, s.readDB, `SELECT id, channel_id, term, meaning, confidence, updated_at FROM lore WHERE channel_id = ? ORDER BY confidence DESC, updated_at DESC`, string(ch))
}

func (s *Store) SearchLoreFTS(ctx context.Context, ch model.ChannelID, query string, limit int) ([]model.LoreEntry, error) {
	lim := defaultLimit(limit, 10)
	ftsQ, _ := BuildFTSQueryFiltered(query, false)
	if ftsQ == "" {
		ftsQ = BuildFTSQuery(query, false)
	}
	if ftsQ == "" {
		return s.ListLore(ctx, ch, lim)
	}
	scopedMatch := fmt.Sprintf(`ch_key : "%s" AND tokens : (%s)`, FTSChannelKey(string(ch)), ftsQ)
	return selectAll[model.LoreEntry](ctx, s.readDB,
		`SELECT l.id, l.channel_id, l.term, l.meaning, l.confidence, l.updated_at FROM lore_fts f JOIN lore l ON l.id = f.rowid WHERE lore_fts MATCH ? AND l.channel_id = ? ORDER BY bm25(lore_fts, 1.0, 0.0), l.confidence DESC, l.updated_at DESC LIMIT ?`,
		scopedMatch, string(ch), lim)
}

func (s *Store) checkChannelLimit(ctx context.Context, query string, ch model.ChannelID, limit int, kind string) error {
	if cnt, _ := queryScalar[int](ctx, s.readDB, query, string(ch)); cnt >= limit {
		return fmt.Errorf("store: channel %s limit (%d) reached", kind, limit)
	}
	return nil
}

func (s *Store) invalidateNotesCache(ch model.ChannelID) {
	s.notesMu.Lock()
	if s.notesGen == nil {
		s.notesGen = make(map[model.ChannelID]uint64)
	}
	s.notesGen[ch]++
	delete(s.notesCache, ch)
	s.notesMu.Unlock()
}

func (s *Store) SaveNote(ctx context.Context, note model.Note, maxPerChannel int) error {
	if _, err := queryScalar[int](ctx, s.readDB, `SELECT 1 FROM notes WHERE channel_id = ? AND key = ?`, string(note.ChannelID), note.Key); errors.Is(err, sql.ErrNoRows) {
		if err := s.checkChannelLimit(ctx, `SELECT COUNT(*) FROM notes WHERE channel_id = ?`, note.ChannelID, defaultLimit(maxPerChannel, 50), "note"); err != nil {
			return err
		}
	}
	now := nowMs()
	err := s.exec(ctx, `INSERT INTO notes (channel_id, key, content, author_id, pinned, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(channel_id, key) DO UPDATE SET content = excluded.content, author_id = excluded.author_id, pinned = excluded.pinned, updated_at = excluded.updated_at`,
		string(note.ChannelID), note.Key, note.Content, note.AuthorID, note.Pinned, now, now)
	if err == nil {
		s.invalidateNotesCache(note.ChannelID)
	}
	return err
}
func (s *Store) ListNotes(ctx context.Context, ch model.ChannelID, pinnedOnly bool) ([]model.Note, error) {
	s.notesMu.RLock()
	cached, ok := s.notesCache[ch]
	gen := s.notesGen[ch]
	s.notesMu.RUnlock()

	var all []model.Note
	if ok {
		all = cached
	} else {
		var err error
		all, err = selectAll[model.Note](ctx, s.readDB, `SELECT id, channel_id, key, content, author_id, pinned, created_at, updated_at FROM notes WHERE channel_id = ? ORDER BY pinned DESC, updated_at DESC`, string(ch))
		if err != nil {
			return nil, err
		}
		s.notesMu.Lock()
		if s.notesGen[ch] == gen {
			if s.notesCache == nil {
				s.notesCache = make(map[model.ChannelID][]model.Note)
			}
			s.notesCache[ch] = slices.Clone(all)
		}
		s.notesMu.Unlock()
	}
	if !pinnedOnly {
		return slices.Clone(all), nil
	}
	out := make([]model.Note, 0, len(all))
	for _, n := range all {
		if n.Pinned {
			out = append(out, n)
		}
	}
	return out, nil
}
func (s *Store) GetNote(ctx context.Context, ch model.ChannelID, key string) (*model.Note, error) {
	return selectOnePtr[model.Note](ctx, s.readDB, `SELECT id, channel_id, key, content, author_id, pinned, created_at, updated_at FROM notes WHERE channel_id = ? AND key = ?`, string(ch), key)
}
func (s *Store) DeleteNote(ctx context.Context, ch model.ChannelID, key string) (bool, error) {
	n, err := execRowsAffected(ctx, s.writeDB, `DELETE FROM notes WHERE channel_id = ? AND key = ?`, string(ch), key)
	if err == nil && n > 0 {
		s.invalidateNotesCache(ch)
	}
	return n > 0, err
}

// --- Stickers ---

type StickerRow struct {
	Sticker    model.Sticker
	IntentF16  []byte `db:"intent_f16"`
	ContentF16 []byte `db:"content_f16"`
}

func reindexStickerFTS(ctx context.Context, tx *sqlx.Tx, rowid int64, packID, ocr, intent, content string) error {
	_, _ = tx.ExecContext(ctx, `DELETE FROM stickers_fts WHERE rowid = ?`, rowid)
	if toks := TokenizeCJK(ocr + " " + intent + " " + content); toks != "" {
		_, err := tx.ExecContext(ctx, `INSERT INTO stickers_fts (rowid, tokens, pack_id) VALUES (?, ?, ?)`, rowid, toks, packID)
		return err
	}
	return nil
}

func (s *Store) UpsertSticker(ctx context.Context, st model.Sticker, intentF16, contentF16 []byte) error {
	st.Status = cmp.Or(st.Status, "ready")
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		var (
			rowid       int64
			packID      string
			ocrText     string
			intentText  string
			contentText string
		)
		if err := tx.QueryRowContext(ctx,
			`INSERT INTO stickers (sticker_id, pack_id, sha256, rel_path, status, ocr_text, intent_text, content_text, intent_f16, content_f16, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			 ON CONFLICT(sha256) DO UPDATE SET
			   pack_id = excluded.pack_id,
			   rel_path = excluded.rel_path,
			   status = CASE WHEN excluded.status = 'needs_review' AND stickers.status IN ('ready', 'disabled') THEN stickers.status ELSE excluded.status END,
			   ocr_text = CASE WHEN excluded.ocr_text != '' THEN excluded.ocr_text ELSE stickers.ocr_text END,
			   intent_text = CASE WHEN excluded.intent_text != '' THEN excluded.intent_text ELSE stickers.intent_text END,
			   content_text = CASE WHEN excluded.content_text != '' THEN excluded.content_text ELSE stickers.content_text END,
			   intent_f16 = COALESCE(excluded.intent_f16, stickers.intent_f16),
			   content_f16 = COALESCE(excluded.content_f16, stickers.content_f16)
			 RETURNING rowid, pack_id, ocr_text, intent_text, content_text`,
			st.StickerID, st.PackID, st.SHA256, st.RelPath, st.Status, st.OCRText, st.IntentText, st.ContentText, intentF16, contentF16, tsOrNow(st.CreatedAt),
		).Scan(&rowid, &packID, &ocrText, &intentText, &contentText); err != nil {
			return err
		}
		return reindexStickerFTS(ctx, tx, rowid, packID, ocrText, intentText, contentText)
	})
}

func (s *Store) UpdateStickerVectors(ctx context.Context, stickerID string, intentF16, contentF16 []byte) error {
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE stickers SET intent_f16 = ?, content_f16 = ? WHERE sticker_id = ?`, intentF16, contentF16, stickerID); err != nil {
			return err
		}
		return s.bumpMetaRevTx(ctx, tx, "sticker_vec_rev")
	})
}

type StickerVectorUpdate struct {
	StickerID  string
	IntentF16  []byte
	ContentF16 []byte
}

func (s *Store) BatchUpdateStickerVectors(ctx context.Context, updates []StickerVectorUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		stmt, err := tx.PrepareContext(ctx, `UPDATE stickers SET intent_f16 = ?, content_f16 = ? WHERE sticker_id = ?`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, u := range updates {
			if _, err := stmt.ExecContext(ctx, u.IntentF16, u.ContentF16, u.StickerID); err != nil {
				return err
			}
		}
		return s.bumpMetaRevTx(ctx, tx, "sticker_vec_rev")
	})
}

func (s *Store) UpdateStickerStatus(ctx context.Context, stickerID, status, ocr, intent, content string) error {
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		var rowid int64
		var packID string
		if err := tx.QueryRowContext(ctx, `UPDATE stickers SET status = ?, ocr_text = ?, intent_text = ?, content_text = ? WHERE sticker_id = ? RETURNING rowid, pack_id`, status, ocr, intent, content, stickerID).Scan(&rowid, &packID); err != nil {
			return err
		}
		if err := reindexStickerFTS(ctx, tx, rowid, packID, ocr, intent, content); err != nil {
			return err
		}
		return s.bumpMetaRevTx(ctx, tx, "sticker_vec_rev")
	})
}

// StickerIndexStats returns an index-only fingerprint for ready stickers plus the monotonic mutation revision.
func (s *Store) StickerIndexStats(ctx context.Context) (count int, maxCreatedMs, sumRowID, rev int64, err error) {
	err = s.readDB.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(MAX(created_at), 0), COALESCE(SUM(rowid), 0) FROM stickers WHERE status = 'ready'`).
		Scan(&count, &maxCreatedMs, &sumRowID)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	rev = s.metaRevInt64(ctx, "sticker_vec_rev")
	return count, maxCreatedMs, sumRowID, rev, nil
}

func (s *Store) ListStickers(ctx context.Context, status string) (out []StickerRow, err error) {
	_, err = s.StreamStickers(ctx, status, func(r StickerRow) { out = append(out, r) })
	return out, err
}
func (s *Store) ListStickersMeta(ctx context.Context, status string) ([]model.Sticker, error) {
	var args []any
	return selectAll[model.Sticker](ctx, s.readDB, stickerMetaSel+optClause(status != "", ` WHERE status = ?`, status, &args)+` ORDER BY sticker_id ASC`, args...)
}
func (s *Store) GetStickerByID(ctx context.Context, stickerID string) (*StickerRow, error) {
	return selectOnePtr[StickerRow](ctx, s.readDB, stickerSelect+` WHERE sticker_id = ?`, stickerID)
}
func (s *Store) CountStickers(ctx context.Context, status string) (int, error) {
	var args []any
	return queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM stickers`+optClause(status != "", ` WHERE status = ?`, status, &args), args...)
}
func (s *Store) HasStickerSHA256(ctx context.Context, sha256 string) (bool, error) {
	if sha256 == "" {
		return false, nil
	}
	n, err := queryScalar[int](ctx, s.readDB, `SELECT EXISTS(SELECT 1 FROM stickers WHERE sha256 = ?)`, sha256)
	return n != 0, err
}
func (s *Store) StickerRelPathRefs(ctx context.Context, relPath string) (int, error) {
	if strings.TrimSpace(relPath) == "" {
		return 0, nil
	}
	return queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM stickers WHERE rel_path = ? AND status != 'disabled'`, relPath)
}

// EvictOldestReviewStickers keeps at most maxKeep newest needs_review stickers (FIFO rotation),
// deleting older unreviewed rows + FTS entries and returning unreferenced rel_paths safe to unlink.
func (s *Store) EvictOldestReviewStickers(ctx context.Context, maxKeep int) ([]string, error) {
	if maxKeep < 0 {
		maxKeep = 0
	}
	type victim struct {
		RowID   int64  `db:"rowid"`
		RelPath string `db:"rel_path"`
	}
	var unreferenced []string
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		victims, err := selectAll[victim](ctx, tx,
			`SELECT rowid, rel_path FROM stickers WHERE status = 'needs_review' ORDER BY created_at DESC, rowid DESC LIMIT -1 OFFSET ?`, maxKeep)
		if err != nil || len(victims) == 0 {
			return err
		}
		candidatePaths := make(map[string]struct{}, len(victims))
		for _, v := range victims {
			if _, err := tx.ExecContext(ctx, `DELETE FROM stickers_fts WHERE rowid = ?`, v.RowID); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM stickers WHERE rowid = ?`, v.RowID); err != nil {
				return err
			}
			if v.RelPath != "" {
				candidatePaths[v.RelPath] = struct{}{}
			}
		}
		for rp := range candidatePaths {
			cnt, err := queryScalar[int](ctx, tx, `SELECT COUNT(*) FROM stickers WHERE rel_path = ?`, rp)
			if err == nil && cnt == 0 {
				unreferenced = append(unreferenced, rp)
			}
		}
		return nil
	})
	return unreferenced, err
}

// PruneStaleStickers deletes disabled stickers older than disabledDays and unreviewed needs_review
// stickers older than reviewDays (plus their FTS rows), returning rel_paths safe to unlink from disk.
func (s *Store) PruneStaleStickers(ctx context.Context, now time.Time, disabledDays, reviewDays int) ([]string, error) {
	if disabledDays <= 0 && reviewDays <= 0 {
		return nil, nil
	}
	disabledCut := now.AddDate(0, 0, -disabledDays).UnixMilli()
	reviewCut := now.AddDate(0, 0, -reviewDays).UnixMilli()
	type victim struct {
		RowID   int64  `db:"rowid"`
		RelPath string `db:"rel_path"`
	}
	var unreferenced []string
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		var victims []victim
		if disabledDays > 0 {
			rows, err := selectAll[victim](ctx, tx, `SELECT rowid, rel_path FROM stickers WHERE status = 'disabled' AND created_at < ?`, disabledCut)
			if err != nil {
				return err
			}
			victims = append(victims, rows...)
		}
		if reviewDays > 0 {
			rows, err := selectAll[victim](ctx, tx, `SELECT rowid, rel_path FROM stickers WHERE status = 'needs_review' AND created_at < ?`, reviewCut)
			if err != nil {
				return err
			}
			victims = append(victims, rows...)
		}
		if len(victims) == 0 {
			return nil
		}
		candidatePaths := make(map[string]struct{}, len(victims))
		for _, v := range victims {
			if _, err := tx.ExecContext(ctx, `DELETE FROM stickers_fts WHERE rowid = ?`, v.RowID); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM stickers WHERE rowid = ?`, v.RowID); err != nil {
				return err
			}
			if v.RelPath != "" {
				candidatePaths[v.RelPath] = struct{}{}
			}
		}
		for rp := range candidatePaths {
			cnt, err := queryScalar[int](ctx, tx, `SELECT COUNT(*) FROM stickers WHERE rel_path = ?`, rp)
			if err == nil && cnt == 0 {
				unreferenced = append(unreferenced, rp)
			}
		}
		return nil
	})
	return unreferenced, err
}
func (s *Store) StreamStickers(ctx context.Context, status string, fn func(r StickerRow)) (int, error) {
	var args []any
	// Scan sequentially by rowid with direct rows.Scan (zero reflection overhead) to avoid random B-tree seeks.
	q := stickerSelect + optClause(status != "", ` WHERE status = ?`, status, &args) + ` ORDER BY rowid ASC`
	rows, err := s.readDB.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	var (
		r         StickerRow
		createdMs int64
	)
	for rows.Next() {
		if err := rows.Scan(
			&r.Sticker.StickerID, &r.Sticker.PackID, &r.Sticker.SHA256, &r.Sticker.RelPath,
			&r.Sticker.Status, &r.Sticker.OCRText, &r.Sticker.IntentText, &r.Sticker.ContentText,
			&r.IntentF16, &r.ContentF16, &createdMs,
		); err != nil {
			return n, err
		}
		if createdMs > 0 {
			r.Sticker.CreatedAt = time.UnixMilli(createdMs)
		} else {
			r.Sticker.CreatedAt = time.Time{}
		}
		fn(r)
		n++
	}
	return n, rows.Err()
}

func (s *Store) SearchStickersFTS(ctx context.Context, query, packID string, limit int) ([]string, error) {
	ftsQ := BuildFTSQuery(query, false)
	if ftsQ == "" {
		return nil, nil
	}
	args := []any{ftsQ}
	q := `SELECT s.sticker_id FROM stickers_fts f JOIN stickers s ON s.rowid = f.rowid WHERE f.tokens MATCH ? AND s.status = 'ready'` + optClause(packID != "", ` AND s.pack_id = ?`, packID, &args) + ` ORDER BY bm25(stickers_fts) LIMIT ?`
	return queryCol[string](ctx, s.readDB, q, append(args, defaultLimit(limit, 20))...)
}

func (s *Store) RecordStickerUse(ctx context.Context, ch model.ChannelID, stickerID string) error {
	return s.exec(ctx, `INSERT INTO sticker_uses (channel_id, sticker_id, used_at) VALUES (?, ?, ?)`, string(ch), stickerID, nowMs())
}
func (s *Store) recentStickerUses(ctx context.Context, ch model.ChannelID, limit int) ([]string, error) {
	var args []any
	return queryCol[string](ctx, s.readDB, `SELECT sticker_id FROM sticker_uses`+optClause(ch != "", ` WHERE channel_id = ?`, string(ch), &args)+` ORDER BY used_at DESC LIMIT ?`, append(args, limit)...)
}
func (s *Store) RecentStickerUses(ctx context.Context, ch model.ChannelID, limit int) ([]string, error) {
	return s.recentStickerUses(ctx, ch, defaultLimit(limit, 30))
}
func (s *Store) RecentStickerUsesGlobal(ctx context.Context, limit int) ([]string, error) {
	return s.recentStickerUses(ctx, "", defaultLimit(limit, 12))
}

func (s *Store) MemberActivityCounts(ctx context.Context, ch model.ChannelID, memberIDs []string, since time.Time) (map[string]int, error) {
	if len(memberIDs) == 0 {
		return make(map[string]int), nil
	}
	return queryMap[string, int](ctx, s.readDB, `SELECT sender_id AS k, COUNT(*) AS v FROM messages WHERE channel_id = ? AND from_bot = 0 AND created_at >= ? AND sender_id IN (?) GROUP BY sender_id`, string(ch), since.UnixMilli(), memberIDs)
}

func (s *Store) MemberBotInteractionCounts(ctx context.Context, ch model.ChannelID, memberIDs []string, since time.Time) (map[string]int, error) {
	if len(memberIDs) == 0 {
		return make(map[string]int), nil
	}
	return queryMap[string, int](ctx, s.readDB, `SELECT trigger_user_id AS k, COUNT(*) AS v FROM deliveries WHERE channel_id = ? AND status = 'sent' AND created_at >= ? AND trigger_user_id IN (?) GROUP BY trigger_user_id`, string(ch), since.UnixMilli(), memberIDs)
}

// MemberBehavioralStats computes zero-LLM deterministic 30-day behavioral metrics per channel member.
func (s *Store) MemberBehavioralStats(ctx context.Context, ch model.ChannelID, since time.Time, loc *time.Location) (map[string]model.MemberBehaviorStats, error) {
	if loc == nil {
		loc = time.UTC
	}
	_, tzOff := time.Now().In(loc).Zone()
	type msgRow struct {
		SenderID  string `db:"sender_id"`
		Total     int    `db:"total"`
		LateNight int    `db:"late_night"`
		Daytime   int    `db:"daytime"`
		LongCnt   int    `db:"long_cnt"`
		QuestCnt  int    `db:"quest_cnt"`
		LastTS    int64  `db:"last_ts"`
	}
	out := make(map[string]model.MemberBehaviorStats)
	_, err := streamRows(ctx, s.readDB, func(r msgRow) bool {
		if r.SenderID == "" {
			return true
		}
		out[r.SenderID] = model.MemberBehaviorStats{
			MemberID:      r.SenderID,
			MsgCount30d:   r.Total,
			LateNightMsgs: r.LateNight,
			DaytimeMsgs:   r.Daytime,
			LongMsgs:      r.LongCnt,
			QuestionMsgs:  r.QuestCnt,
			LastSeenAt:    time.UnixMilli(r.LastTS),
		}
		return true
	}, `SELECT sender_id,
		COUNT(*) AS total,
		SUM(CASE WHEN ((((created_at/1000) + ?) / 3600) % 24 + 24) % 24 BETWEEN 0 AND 5 THEN 1 ELSE 0 END) AS late_night,
		SUM(CASE WHEN ((((created_at/1000) + ?) / 3600) % 24 + 24) % 24 BETWEEN 8 AND 19 THEN 1 ELSE 0 END) AS daytime,
		SUM(CASE WHEN LENGTH(plain_text) >= 45 THEN 1 ELSE 0 END) AS long_cnt,
		SUM(CASE WHEN plain_text LIKE '%?%' OR plain_text LIKE '%？%' OR plain_text LIKE '%推荐%' OR plain_text LIKE '%怎么%' OR plain_text LIKE '%请问%' THEN 1 ELSE 0 END) AS quest_cnt,
		MAX(created_at) AS last_ts
		FROM messages WHERE channel_id = ? AND from_bot = 0 AND created_at >= ? GROUP BY sender_id`, tzOff, tzOff, string(ch), since.UnixMilli())
	if err != nil {
		return nil, err
	}
	if botMap, berr := queryMap[string, int](ctx, s.readDB, `SELECT trigger_user_id AS k, COUNT(*) AS v FROM deliveries WHERE channel_id = ? AND status = 'sent' AND created_at >= ? AND trigger_user_id != '' GROUP BY trigger_user_id`, string(ch), since.UnixMilli()); berr == nil {
		for id, cnt := range botMap {
			if st, ok := out[id]; ok {
				st.BotTurns30d = cnt
				out[id] = st
			}
		}
	}
	return out, nil
}

// --- Schedules, Price Alerts & Daily Digests ---

func (s *Store) cancelOwned(ctx context.Context, table string, ch model.ChannelID, id int64, requesterID string, isAdmin bool) (bool, error) {
	args := []any{id, string(ch)}
	n, err := execRowsAffected(ctx, s.writeDB, `UPDATE `+table+` SET enabled = 0 WHERE id = ? AND channel_id = ?`+optClause(!isAdmin, ` AND creator_id = ?`, requesterID, &args), args...)
	return n > 0, err
}

func (s *Store) CreateSchedule(ctx context.Context, sc *model.Schedule, maxPerChannel int) error {
	if err := s.checkChannelLimit(ctx, `SELECT COUNT(*) FROM schedules WHERE channel_id = ? AND enabled = 1`, sc.ChannelID, defaultLimit(maxPerChannel, 10), "active schedule"); err != nil {
		return err
	}
	sc.CreatedAt = time.Now()
	id, err := execInsertID(ctx, s.writeDB, `INSERT INTO schedules (channel_id, creator_id, kind, cron_expr, market_days_only, next_run_at, prompt, enabled, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)`,
		string(sc.ChannelID), sc.CreatorID, sc.Kind, sc.CronExpr, sc.MarketDaysOnly, sc.NextRunAt.UnixMilli(), sc.Prompt, sc.CreatedAt.UnixMilli())
	if err == nil {
		sc.ID, sc.Enabled = id, true
	}
	return err
}

func (s *Store) ListSchedules(ctx context.Context, ch model.ChannelID, enabledOnly bool) ([]model.Schedule, error) {
	return selectAll[model.Schedule](ctx, s.readDB, scheduleSelect+` WHERE channel_id = ?`+pick(enabledOnly, ` AND enabled = 1`, "")+` ORDER BY next_run_at ASC`, string(ch))
}
func (s *Store) DueSchedules(ctx context.Context, now time.Time) ([]model.Schedule, error) {
	return selectAll[model.Schedule](ctx, s.readDB, scheduleSelect+` WHERE enabled = 1 AND next_run_at <= ? ORDER BY next_run_at ASC`, now.UnixMilli())
}
func (s *Store) NextEnabledScheduleAt(ctx context.Context) (time.Time, error) {
	t, _, err := queryNullableTime(ctx, s.readDB, `SELECT MIN(next_run_at) FROM schedules WHERE enabled = 1`)
	return t, err
}
func (s *Store) UpdateScheduleNextRun(ctx context.Context, id int64, next time.Time, enabled bool) error {
	return s.exec(ctx, `UPDATE schedules SET next_run_at = ?, enabled = ? WHERE id = ?`, next.UnixMilli(), enabled, id)
}
func (s *Store) CancelSchedule(ctx context.Context, ch model.ChannelID, id int64, requesterID string, isAdmin bool) (bool, error) {
	return s.cancelOwned(ctx, "schedules", ch, id, requesterID, isAdmin)
}

func (s *Store) CreatePriceAlert(ctx context.Context, a *model.PriceAlert, maxPerChannel int) error {
	if err := s.checkChannelLimit(ctx, `SELECT COUNT(*) FROM price_alerts WHERE channel_id = ? AND enabled = 1`, a.ChannelID, defaultLimit(maxPerChannel, 20), "active price alert"); err != nil {
		return err
	}
	a.CreatedAt = time.Now()
	id, err := execInsertID(ctx, s.writeDB, `INSERT INTO price_alerts (channel_id, creator_id, symbol, display_name, market, condition, threshold, cooldown_min, last_triggered_at, prompt, enabled, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 1, ?)`,
		string(a.ChannelID), a.CreatorID, a.Symbol, a.DisplayName, a.Market, a.Condition, a.Threshold, a.CooldownMin, a.Prompt, a.CreatedAt.UnixMilli())
	if err == nil {
		a.ID, a.Enabled = id, true
	}
	return err
}

func (s *Store) ListPriceAlerts(ctx context.Context, ch model.ChannelID, enabledOnly bool) ([]model.PriceAlert, error) {
	return selectAll[model.PriceAlert](ctx, s.readDB, priceAlertSelect+` WHERE channel_id = ?`+pick(enabledOnly, ` AND enabled = 1`, "")+` ORDER BY id ASC`, string(ch))
}
func (s *Store) AllEnabledPriceAlerts(ctx context.Context) ([]model.PriceAlert, error) {
	return selectAll[model.PriceAlert](ctx, s.readDB, priceAlertSelect+` WHERE enabled = 1 ORDER BY id ASC`)
}
func (s *Store) MarkPriceAlertTriggered(ctx context.Context, id int64, triggeredAt time.Time, keepEnabled bool) error {
	return s.exec(ctx, `UPDATE price_alerts SET last_triggered_at = ?, enabled = ? WHERE id = ?`, triggeredAt.UnixMilli(), keepEnabled, id)
}
func (s *Store) CancelPriceAlert(ctx context.Context, ch model.ChannelID, id int64, requesterID string, isAdmin bool) (bool, error) {
	return s.cancelOwned(ctx, "price_alerts", ch, id, requesterID, isAdmin)
}
func (s *Store) SaveDailyDigest(ctx context.Context, d model.DailyDigest, embedF16 []byte) error {
	return s.exec(ctx, `INSERT INTO daily_digests (channel_id, day_key, report, stats_json, embed_f16, created_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(channel_id, day_key) DO UPDATE SET report = excluded.report, stats_json = excluded.stats_json, embed_f16 = excluded.embed_f16, created_at = excluded.created_at`,
		string(d.ChannelID), d.DayKey, d.Report, d.StatsJSON, embedF16, tsOrNow(d.CreatedAt))
}
func (s *Store) ListDailyDigests(ctx context.Context, ch model.ChannelID, limit int) ([]model.DailyDigest, error) {
	return selectAll[model.DailyDigest](ctx, s.readDB, `SELECT channel_id, day_key, report, stats_json, created_at FROM daily_digests WHERE channel_id = ? ORDER BY day_key DESC LIMIT ?`, string(ch), defaultLimit(limit, 14))
}
func (s *Store) DailyDigestsMissingEmbed(ctx context.Context, expectedBytes, limit int) ([]model.DailyDigest, error) {
	return selectAll[model.DailyDigest](ctx, s.readDB, `SELECT channel_id, day_key, report, stats_json, created_at FROM daily_digests WHERE COALESCE(length(embed_f16), 0) < ? OR COALESCE(length(embed_f16), 0) > ? ORDER BY day_key DESC LIMIT ?`, expectedBytes, expectedBytes, defaultLimit(limit, 20))
}
func (s *Store) ListAllDailyDigests(ctx context.Context) ([]model.DailyDigest, error) {
	return selectAll[model.DailyDigest](ctx, s.readDB, `SELECT channel_id, day_key, report, stats_json, created_at FROM daily_digests ORDER BY day_key ASC`)
}
func (s *Store) UpdateDailyDigestEmbed(ctx context.Context, ch model.ChannelID, dayKey string, embedF16 []byte) error {
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE daily_digests SET embed_f16 = ? WHERE channel_id = ? AND day_key = ?`, embedF16, string(ch), dayKey); err != nil {
			return err
		}
		return s.bumpMetaRevTx(ctx, tx, "episode_vec_rev")
	})
}
func (s *Store) DailyDigestEmbedStats(ctx context.Context) (count int, maxCreatedAt int64, err error) {
	err = s.readDB.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(MAX(created_at), 0) FROM daily_digests WHERE COALESCE(length(embed_f16), 0) > 0`).Scan(&count, &maxCreatedAt)
	return count, maxCreatedAt, err
}
func (s *Store) CountDailyDigestsByChannel(ctx context.Context) (map[model.ChannelID]int, error) {
	return queryMap[model.ChannelID, int](ctx, s.readDB, `SELECT channel_id AS k, COUNT(*) AS v FROM daily_digests WHERE COALESCE(length(embed_f16), 0) > 0 GROUP BY +channel_id`)
}
func (s *Store) StreamDailyDigestEmbeds(ctx context.Context, fn func(ch model.ChannelID, dayKey string, blob []byte)) (int, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT channel_id, day_key, embed_f16 FROM daily_digests WHERE embed_f16 IS NOT NULL ORDER BY channel_id ASC, day_key ASC`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	var (
		ch, dayKey string
		blob       []byte
	)
	for rows.Next() {
		if err := rows.Scan(&ch, &dayKey, &blob); err != nil {
			return n, err
		}
		fn(model.ChannelID(ch), dayKey, blob)
		n++
	}
	return n, rows.Err()
}
func (s *Store) GetDailyDigestsByDayKeys(ctx context.Context, ch model.ChannelID, dayKeys []string) ([]model.DailyDigest, error) {
	if len(dayKeys) == 0 {
		return nil, nil
	}
	return selectAll[model.DailyDigest](ctx, s.readDB, `SELECT channel_id, day_key, report, stats_json, created_at FROM daily_digests WHERE channel_id = ? AND day_key IN (?)`, string(ch), dayKeys)
}
func (s *Store) ListDailyDigestsInRange(ctx context.Context, ch model.ChannelID, sinceDay, untilDay string, limit int) ([]model.DailyDigest, error) {
	args := []any{string(ch)}
	cond := `channel_id = ?` +
		optClause(sinceDay != "", ` AND day_key >= ?`, sinceDay, &args) +
		optClause(untilDay != "", ` AND day_key <= ?`, untilDay, &args)
	return selectAll[model.DailyDigest](ctx, s.readDB, `SELECT channel_id, day_key, report, stats_json, created_at FROM daily_digests WHERE `+cond+` ORDER BY day_key DESC LIMIT ?`, append(args, defaultLimit(limit, 10))...)
}

// --- MCP Cache, Calibrator, Meta, Pruning & FTS Rebuild ---

func (s *Store) SaveMCPToolCache(ctx context.Context, serverName, toolsJSON string) error {
	return s.exec(ctx, `INSERT INTO mcp_tool_cache (server_name, tools_json, updated_at) VALUES (?, ?, ?) ON CONFLICT(server_name) DO UPDATE SET tools_json = excluded.tools_json, updated_at = excluded.updated_at`, serverName, toolsJSON, nowMs())
}
func (s *Store) LoadMCPToolCache(ctx context.Context, serverName string) (string, error) {
	return queryScalarOrZero[string](ctx, s.readDB, `SELECT tools_json FROM mcp_tool_cache WHERE server_name = ?`, serverName)
}

type CalibratorSample struct {
	ModelKey   string    `db:"model_key"`
	EstText    int       `db:"est_text"`
	ActualTok  int       `db:"actual_tok"`
	ImageCount int       `db:"image_count"`
	CreatedAt  time.Time `db:"created_at"`
}

func (s *Store) AddCalibratorSample(ctx context.Context, sample CalibratorSample) error {
	if err := s.exec(ctx, `INSERT INTO calibrator_samples (model_key, est_text, actual_tok, image_count, created_at) VALUES (?, ?, ?, ?, ?)`,
		sample.ModelKey, sample.EstText, sample.ActualTok, sample.ImageCount, tsOrNow(sample.CreatedAt)); err != nil {
		return err
	}
	if s.calSampleCnt.Add(1)%16 == 0 {
		for _, op := range [2]string{"= 0", "> 0"} {
			_ = s.exec(ctx, `DELETE FROM calibrator_samples WHERE model_key = ? AND image_count `+op+` AND id NOT IN (SELECT id FROM calibrator_samples WHERE model_key = ? AND image_count `+op+` ORDER BY id DESC LIMIT ?)`, sample.ModelKey, sample.ModelKey, pick(op == "> 0", 128, 64))
		}
	}
	return nil
}

func (s *Store) RecentCalibratorSamplesBalanced(ctx context.Context, modelKey string, textLimit, mmLimit int) ([]CalibratorSample, error) {
	const cols = `model_key, est_text, actual_tok, image_count, created_at`
	return selectAll[CalibratorSample](ctx, s.readDB,
		`SELECT `+cols+` FROM (SELECT `+cols+` FROM calibrator_samples WHERE model_key = ? AND image_count = 0 ORDER BY id DESC LIMIT ?) UNION ALL SELECT `+cols+` FROM (SELECT `+cols+` FROM calibrator_samples WHERE model_key = ? AND image_count > 0 ORDER BY id DESC LIMIT ?)`,
		modelKey, defaultLimit(textLimit, 48), modelKey, defaultLimit(mmLimit, 96))
}

func (s *Store) GetMeta(ctx context.Context, key string) (string, error) {
	return queryScalarOrZero[string](ctx, s.readDB, `SELECT value FROM kv_meta WHERE key = ?`, key)
}
func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	return s.exec(ctx, `INSERT INTO kv_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, value)
}
func (s *Store) GetDistillCheckpoint(ctx context.Context, ch model.ChannelID) (int64, error) {
	v, err := s.GetMeta(ctx, "distill_seq:"+string(ch))
	if err != nil || v == "" {
		return 0, err
	}
	return strconv.ParseInt(v, 10, 64)
}
func (s *Store) SetDistillCheckpoint(ctx context.Context, ch model.ChannelID, seq int64) error {
	return s.SetMeta(ctx, "distill_seq:"+string(ch), strconv.FormatInt(seq, 10))
}

func (s *Store) PruneHistoricalData(ctx context.Context, now time.Time) (total int64, err error) {
	return s.PruneHistoricalDataWithRetention(ctx, now, 0)
}

// PruneHistoricalDataWithRetention cleans telemetry/closed frames/stale domain rows and optionally trims old
// messages_fts entries past ftsRetentionDays while leaving raw L0 messages intact.
func (s *Store) PruneHistoricalDataWithRetention(ctx context.Context, now time.Time, ftsRetentionDays int) (total int64, err error) {
	now = pick(now.IsZero(), time.Now(), now)
	c7 := now.AddDate(0, 0, -7).UnixMilli()
	c14 := now.AddDate(0, 0, -14).UnixMilli()
	c30 := now.AddDate(0, 0, -30).UnixMilli()
	c90 := now.AddDate(0, 0, -90).UnixMilli()
	c180 := now.AddDate(0, 0, -180).UnixMilli()
	for _, st := range [...]struct {
		q   string
		arg int64
	}{
		{`DELETE FROM kv_metrics WHERE created_at < ?`, c30},
		{`DELETE FROM infer_errors WHERE created_at < ?`, c14},
		{`DELETE FROM deliveries WHERE created_at < ?`, c30},
		{`DELETE FROM sticker_uses WHERE used_at < ?`, c30},
		{`DELETE FROM frames WHERE segment_id IN (SELECT id FROM segments WHERE closed_at > 0 AND closed_at < ?)`, c7},
		{`DELETE FROM segments WHERE closed_at > 0 AND closed_at < ? AND id NOT IN (SELECT MAX(id) FROM segments WHERE closed_at > 0 GROUP BY channel_id) AND id NOT IN (SELECT active_segment_id FROM channels WHERE active_segment_id > 0) AND NOT EXISTS (SELECT 1 FROM frames WHERE segment_id = segments.id)`, c30},
		{`DELETE FROM member_flags WHERE status != 'active' AND created_at < ?`, c90},
		{`DELETE FROM trading_journal WHERE created_at < ?`, c180},
		{`DELETE FROM trading_orders WHERE status != 'filled' AND created_at < ?`, c90},
		{`DELETE FROM trading_pitches WHERE status != 'pending' AND created_at < ?`, c180},
		{`DELETE FROM schedules WHERE kind = 'once' AND enabled = 0 AND created_at < ?`, c30},
	} {
		n, err := execRowsAffected(ctx, s.writeDB, st.q, st.arg)
		if err != nil {
			return total, err
		}
		total += n
	}
	if ftsRetentionDays > 0 {
		ftsCut := now.AddDate(0, 0, -ftsRetentionDays).UnixMilli()
		var lastTS, lastID int64
		if raw, merr := s.GetMeta(ctx, "fts_pruned_cursor"); merr == nil && raw != "" {
			if tsStr, idStr, ok := strings.Cut(raw, ":"); ok {
				lastTS, _ = strconv.ParseInt(tsStr, 10, 64)
				lastID, _ = strconv.ParseInt(idStr, 10, 64)
			}
		}
		type msgCursorRow struct {
			ID        int64 `db:"id"`
			CreatedAt int64 `db:"created_at"`
		}
		// Use composite (created_at, id) cursor backed by idx_messages_ts so out-of-order backfilled IDs never stall pruning.
		var oldRows []msgCursorRow
		if err := s.readDB.SelectContext(ctx, &oldRows,
			`SELECT id, created_at FROM messages WHERE created_at < ? AND (created_at > ? OR (created_at = ? AND id > ?)) ORDER BY created_at ASC, id ASC LIMIT 20000`,
			ftsCut, lastTS, lastTS, lastID); err == nil && len(oldRows) > 0 {
			var prunedAny int64
			for chunk := range slices.Chunk(oldRows, 400) {
				if ctx.Err() != nil {
					break
				}
				var ftsDeleted int64
				if txErr := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
					stmt, serr := tx.PrepareContext(ctx, `DELETE FROM messages_fts WHERE rowid = ?`)
					if serr != nil {
						return serr
					}
					defer stmt.Close()
					for _, row := range chunk {
						if res, derr := stmt.ExecContext(ctx, row.ID); derr == nil {
							if n, _ := res.RowsAffected(); n > 0 {
								ftsDeleted += n
							}
						}
					}
					return nil
				}); txErr == nil {
					total += ftsDeleted
					prunedAny += ftsDeleted
					tail := chunk[len(chunk)-1]
					_ = s.SetMeta(ctx, "fts_pruned_cursor", strconv.FormatInt(tail.CreatedAt, 10)+":"+strconv.FormatInt(tail.ID, 10))
					_ = s.SetMeta(ctx, "fts_pruned_max_msg_id", strconv.FormatInt(tail.ID, 10))
				} else {
					break
				}
				if len(oldRows) > 400 {
					select {
					case <-ctx.Done():
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			if prunedAny > 0 && ctx.Err() == nil {
				// Compact FTS5 tombstones incrementally to reclaim b-tree space promptly.
				_ = s.exec(ctx, `INSERT INTO messages_fts(messages_fts, rank) VALUES('merge', 200)`)
			}
		}
	}
	_ = s.exec(ctx, `PRAGMA analysis_limit = 400`)
	_ = s.exec(ctx, `PRAGMA optimize`)
	return total, nil
}

type ftsRebuildRow struct {
	ID   int64  `db:"id"`
	Text string `db:"text"`
	A    string `db:"a"`
	B    string `db:"b"`
	TS   int64  `db:"ts"`
}

func (s *Store) rebuildFTSTable(ctx context.Context, sel, ins string, bind func(ftsRebuildRow, string) []any) error {
	const batchSize = 2000
	for lastID := int64(0); ; {
		batch, err := selectAll[ftsRebuildRow](ctx, s.readDB, sel, lastID, batchSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		lastID = batch[len(batch)-1].ID
		if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
			stmt, err := tx.PrepareContext(ctx, ins)
			if err != nil {
				return err
			}
			defer stmt.Close()
			for _, r := range batch {
				if toks := TokenizeCJK(r.Text); toks != "" {
					if _, err := stmt.ExecContext(ctx, bind(r, toks)...); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if len(batch) < batchSize {
			break
		}
	}
	return nil
}

func (s *Store) rebuildEpisodesFTS(ctx context.Context) error {
	type epRebuildRow struct {
		ID               int64  `db:"id"`
		ChannelID        string `db:"channel_id"`
		Topic            string `db:"topic"`
		Summary          string `db:"summary"`
		ParticipantsJSON string `db:"participants_json"`
		NotableJSON      string `db:"notable_json"`
	}
	memberCache := make(map[string]map[string]string)
	lookupName := func(ch, mid string) string {
		m, ok := memberCache[ch]
		if !ok {
			m, _ = s.GetMemberNames(ctx, model.ChannelID(ch))
			if m == nil {
				m = map[string]string{}
			}
			memberCache[ch] = m
		}
		return m[mid]
	}
	for lastID := int64(0); ; {
		batch, err := selectAll[epRebuildRow](ctx, s.readDB,
			`SELECT id, channel_id, topic, summary, participants_json, notable_json FROM episodes WHERE id > ? ORDER BY id ASC LIMIT ?`,
			lastID, 1000)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		lastID = batch[len(batch)-1].ID
		if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
			stmt, err := tx.PrepareContext(ctx, `INSERT INTO episodes_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`)
			if err != nil {
				return err
			}
			defer stmt.Close()
			var sb strings.Builder
			for _, r := range batch {
				sb.Reset()
				sb.WriteString(r.Topic)
				sb.WriteByte(' ')
				sb.WriteString(r.Summary)
				if r.NotableJSON != "" && r.NotableJSON != "[]" {
					var notable []string
					if json.Unmarshal([]byte(r.NotableJSON), &notable) == nil {
						for _, n := range notable {
							if n != "" {
								sb.WriteByte(' ')
								sb.WriteString(n)
							}
						}
					}
				}
				if r.ParticipantsJSON != "" && r.ParticipantsJSON != "[]" {
					var parts []model.EpisodeParticipant
					if json.Unmarshal([]byte(r.ParticipantsJSON), &parts) == nil {
						for _, p := range parts {
							if p.MemberID != "" {
								sb.WriteByte(' ')
								sb.WriteString(cmp.Or(lookupName(r.ChannelID, p.MemberID), p.MemberID))
							}
						}
					} else {
						var ids []string
						if json.Unmarshal([]byte(r.ParticipantsJSON), &ids) == nil {
							for _, id := range ids {
								if id != "" {
									sb.WriteByte(' ')
									sb.WriteString(cmp.Or(lookupName(r.ChannelID, id), id))
								}
							}
						}
					}
				}
				if toks := TokenizeCJK(sb.String()); toks != "" {
					if _, err := stmt.ExecContext(ctx, r.ID, toks, FTSChannelKey(r.ChannelID), r.ChannelID); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if len(batch) < 1000 {
			break
		}
	}
	return nil
}

func (s *Store) rebuildLoreFTS(ctx context.Context) error {
	return s.rebuildFTSTable(ctx,
		`SELECT id, term || ' ' || meaning AS text, channel_id AS a FROM lore WHERE id > ? ORDER BY id ASC LIMIT ?`,
		`INSERT INTO lore_fts (rowid, tokens, ch_key, channel_id) VALUES (?, ?, ?, ?)`,
		func(r ftsRebuildRow, toks string) []any { return []any{r.ID, toks, FTSChannelKey(r.A), r.A} })
}

func (s *Store) rebuildProfilesFTS(ctx context.Context) error {
	type profFTSRow struct {
		RowID int64 `db:"rowid"`
		model.MemberProfile
	}
	nowMillis := nowMs()
	for lastID := int64(0); ; {
		batch, err := selectAll[profFTSRow](ctx, s.readDB,
			`SELECT rowid, channel_id, member_id, summary, facts_json, jokes_json, events_json, style_note, behavior_tag FROM profiles WHERE rowid > ? ORDER BY rowid ASC LIMIT ?`,
			lastID, 500)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		lastID = batch[len(batch)-1].RowID
		type preparedProf struct {
			rowID int64
			ch    string
			mid   string
			toks  string
		}
		prepped := make([]preparedProf, 0, len(batch))
		for _, r := range batch {
			dn, _ := queryScalarOrZero[string](ctx, s.readDB, `SELECT display_name FROM members WHERE channel_id = ? AND member_id = ?`, string(r.ChannelID), r.MemberID)
			var aliases []string
			_ = s.readDB.SelectContext(ctx, &aliases, `SELECT alias FROM member_aliases WHERE channel_id = ? AND member_id = ? ORDER BY last_seen DESC LIMIT 6`, string(r.ChannelID), r.MemberID)
			if toks := TokenizeCJK(buildProfileFTSText(&r.MemberProfile, dn, aliases, nowMillis)); toks != "" {
				prepped = append(prepped, preparedProf{rowID: r.RowID, ch: string(r.ChannelID), mid: r.MemberID, toks: toks})
			}
		}
		if len(prepped) > 0 {
			if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
				stmt, err := tx.PrepareContext(ctx, `INSERT INTO profiles_fts (rowid, tokens, ch_key, channel_id, member_id) VALUES (?, ?, ?, ?, ?)`)
				if err != nil {
					return err
				}
				defer stmt.Close()
				for _, p := range prepped {
					if _, err := stmt.ExecContext(ctx, p.rowID, p.toks, FTSChannelKey(p.ch), p.ch, p.mid); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if len(batch) < 500 {
			break
		}
	}
	return nil
}

func (s *Store) rebuildMessagesFTSSinceCursor(ctx context.Context, startTS, startID int64) error {
	const batchSize = 2000
	for lastTS, lastID := startTS, startID; ; {
		batch, err := selectAll[ftsRebuildRow](ctx, s.readDB,
			`SELECT id, sender_name || ' ' || plain_text AS text, channel_id AS a, sender_id AS b, created_at AS ts FROM messages WHERE created_at > ? OR (created_at = ? AND id > ?) ORDER BY created_at ASC, id ASC LIMIT ?`,
			lastTS, lastTS, lastID, batchSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		tail := batch[len(batch)-1]
		lastTS, lastID = tail.TS, tail.ID
		if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
			stmt, err := tx.PrepareContext(ctx, insertMsgFTSSQL)
			if err != nil {
				return err
			}
			defer stmt.Close()
			for _, r := range batch {
				if toks := TokenizeCJK(r.Text); toks != "" {
					if _, err := stmt.ExecContext(ctx, r.ID, toks, FTSChannelKey(r.A), r.A, r.B, r.TS); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if len(batch) < batchSize {
			break
		}
	}
	return nil
}

func (s *Store) rebuildMessagesFTSSince(ctx context.Context, startID int64) error {
	const batchSize = 2000
	for lastID := startID; ; {
		batch, err := selectAll[ftsRebuildRow](ctx, s.readDB,
			`SELECT id, sender_name || ' ' || plain_text AS text, channel_id AS a, sender_id AS b, created_at AS ts FROM messages WHERE id > ? ORDER BY id ASC LIMIT ?`,
			lastID, batchSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		lastID = batch[len(batch)-1].ID
		if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
			stmt, err := tx.PrepareContext(ctx, insertMsgFTSSQL)
			if err != nil {
				return err
			}
			defer stmt.Close()
			for _, r := range batch {
				if toks := TokenizeCJK(r.Text); toks != "" {
					if _, err := stmt.ExecContext(ctx, r.ID, toks, FTSChannelKey(r.A), r.A, r.B, r.TS); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if len(batch) < batchSize {
			break
		}
	}
	return nil
}

// RebuildFTS rebuilds messages_fts, episodes_fts, stickers_fts, lore_fts, and profiles_fts in bounded streaming batches.
func (s *Store) RebuildFTS(ctx context.Context) error {
	s.profilesFTSReady.Range(func(k, _ any) bool { s.profilesFTSReady.Delete(k); return true })
	if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for _, tbl := range [...]string{"messages_fts", "episodes_fts", "stickers_fts", "lore_fts", "profiles_fts"} {
			if _, err := tx.ExecContext(ctx, "INSERT INTO "+tbl+"("+tbl+") VALUES('delete-all')"); err != nil {
				return err
			}
		}
		_, _ = tx.ExecContext(ctx, `DELETE FROM kv_meta WHERE key IN ('fts_pruned_max_msg_id', 'fts_pruned_cursor')`)
		return nil
	}); err != nil {
		return err
	}
	if err := s.rebuildMessagesFTSSince(ctx, 0); err != nil {
		return err
	}
	if err := s.rebuildEpisodesFTS(ctx); err != nil {
		return err
	}
	if err := s.rebuildFTSTable(ctx,
		`SELECT rowid AS id, ocr_text || ' ' || intent_text || ' ' || content_text AS text, pack_id AS a FROM stickers WHERE rowid > ? ORDER BY rowid ASC LIMIT ?`,
		`INSERT INTO stickers_fts (rowid, tokens, pack_id) VALUES (?, ?, ?)`,
		func(r ftsRebuildRow, toks string) []any { return []any{r.ID, toks, r.A} }); err != nil {
		return err
	}
	if err := s.rebuildLoreFTS(ctx); err != nil {
		return err
	}
	return s.rebuildProfilesFTS(ctx)
}
