package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jmoiron/sqlx"
	_ "modernc.org/sqlite"

	"github.com/iMMIQ/fatfish/internal/model"
)

// Store provides dual-pool SQLite persistence (writeDB=1 conn 8MiB, readDB=6 conns 12MiB)
// plus the SHA-256 canonical BlobStore.
type Store struct {
	writeDB, readDB *sqlx.DB
	blobs           *BlobStore
	calSampleCnt    atomic.Int64
}

// Open initializes SQLite WAL databases, runs schema migrations, and initializes BlobStore.
func Open(dataDir string, imageMaxDim, maxImageMiB int) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("store: mkdir %s: %w", dataDir, err)
	}
	dbPath := filepath.Join(dataDir, "fatfish.db")

	writeDB, err := openPool(dbPath, false, 1)
	if err != nil {
		return nil, fmt.Errorf("store: open writeDB: %w", err)
	}
	if _, err := writeDB.Exec(schemaSQL); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("store: migrate schema: %w", err)
	}
	for _, mig := range []string{
		`ALTER TABLE profiles ADD COLUMN style_note TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE schedules ADD COLUMN market_days_only TEXT NOT NULL DEFAULT ''`,
		`DROP INDEX IF EXISTS idx_messages_dedup`,
	} {
		_, _ = writeDB.Exec(mig)
	}

	readDB, err := openPool(dbPath, true, 6)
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
	return &Store{writeDB: writeDB, readDB: readDB, blobs: blobs}, nil
}

func openPool(dbPath string, readOnly bool, conns int) (*sqlx.DB, error) {
	q := url.Values{"_pragma": {"busy_timeout(5000)", "temp_store(MEMORY)"}}
	if readOnly {
		q.Set("mode", "ro")
		q.Add("_pragma", "cache_size(-2000)")
	} else {
		q.Set("mode", "rwc")
		q["_pragma"] = append(q["_pragma"], "journal_mode(WAL)", "synchronous(NORMAL)", "foreign_keys(ON)", "cache_size(-8000)")
	}
	db, err := sqlx.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?"+q.Encode())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(conns)
	db.SetMaxIdleConns(conns)
	return db, nil
}

func (s *Store) Blobs() *BlobStore { return s.blobs }

// Checkpoint executes PRAGMA wal_checkpoint(mode) ("PASSIVE" or "TRUNCATE").
func (s *Store) Checkpoint(ctx context.Context, mode string) error {
	if mode != "TRUNCATE" {
		mode = "PASSIVE"
	}
	return s.exec(ctx, "PRAGMA wal_checkpoint("+mode+")")
}

// Close flushes WAL with PASSIVE checkpoint and closes both pools.
func (s *Store) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.Checkpoint(ctx, "PASSIVE")
	err1 := s.readDB.Close()
	if err2 := s.writeDB.Close(); err2 != nil {
		return err2
	}
	return err1
}

// --- Channel & Epoch State ---

type ChannelState struct {
	ChannelID       model.ChannelID `db:"channel_id"`
	Epoch           int64           `db:"epoch"`
	ActiveSegmentID int64           `db:"active_segment_id"`
	MuteUntil       time.Time       `db:"mute_until"`
	UpdatedAt       time.Time       `db:"updated_at"`
}

const channelSelect = `SELECT channel_id, epoch, active_segment_id, mute_until, updated_at FROM channels`

func (s *Store) EnsureChannel(ctx context.Context, ch model.ChannelID) (ChannelState, error) {
	if err := s.exec(ctx,
		`INSERT OR IGNORE INTO channels (channel_id, epoch, active_segment_id, mute_until, updated_at) VALUES (?, 1, 0, 0, ?)`,
		string(ch), nowMs()); err != nil {
		return ChannelState{}, err
	}
	return selectOne[ChannelState](ctx, s.readDB, channelSelect+` WHERE channel_id = ?`, string(ch))
}

func (s *Store) ListChannels(ctx context.Context) ([]ChannelState, error) {
	return selectAll[ChannelState](ctx, s.readDB, channelSelect+` ORDER BY updated_at DESC`)
}

// LatestHumanMessageTime returns the timestamp of the most recent non-bot message in ch.
func (s *Store) LatestHumanMessageTime(ctx context.Context, ch model.ChannelID) (time.Time, bool, error) {
	return queryNullableTime(ctx, s.readDB, `SELECT MAX(created_at) FROM messages WHERE channel_id = ? AND from_bot = 0`, string(ch))
}

func (s *Store) BumpChannelEpoch(ctx context.Context, ch model.ChannelID) (int64, error) {
	return queryScalar[int64](ctx, s.writeDB,
		`INSERT INTO channels (channel_id, epoch, active_segment_id, mute_until, updated_at) VALUES (?, 2, 0, 0, ?)
		 ON CONFLICT(channel_id) DO UPDATE SET epoch = epoch + 1, active_segment_id = 0, updated_at = excluded.updated_at
		 RETURNING epoch`, string(ch), nowMs())
}

func (s *Store) SetChannelActiveSegment(ctx context.Context, ch model.ChannelID, segID int64) error {
	return s.exec(ctx, `UPDATE channels SET active_segment_id = ?, updated_at = ? WHERE channel_id = ?`, segID, nowMs(), string(ch))
}

func (s *Store) SetChannelMuteUntil(ctx context.Context, ch model.ChannelID, until time.Time) error {
	return s.exec(ctx,
		`INSERT INTO channels (channel_id, epoch, active_segment_id, mute_until, updated_at) VALUES (?, 1, 0, ?, ?)
		 ON CONFLICT(channel_id) DO UPDATE SET mute_until = excluded.mute_until, updated_at = excluded.updated_at`,
		string(ch), until.UnixMilli(), nowMs())
}

// --- Members & Alias Ledger ---

func isPlaceholderDisplayName(name, memberID string) bool {
	t := strings.TrimSpace(name)
	if t == "" || t == memberID {
		return true
	}
	for _, r := range t {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func (s *Store) UpsertMember(ctx context.Context, m model.Member) error {
	if m.MemberID == "" {
		return nil
	}
	ts, role, name := tsOrNow(m.UpdatedAt), cmp.Or(m.Role, "member"), cmp.Or(strings.TrimSpace(m.DisplayName), m.MemberID)
	realName := !isPlaceholderDisplayName(name, m.MemberID)
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO members (channel_id, member_id, display_name, role, last_seen_at) VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT(channel_id, member_id) DO UPDATE SET
			   display_name = CASE WHEN ? THEN excluded.display_name ELSE members.display_name END,
			   role = CASE WHEN ? AND excluded.role != 'member' THEN excluded.role ELSE members.role END,
			   last_seen_at = MAX(last_seen_at, excluded.last_seen_at)`,
			string(m.ChannelID), m.MemberID, name, role, ts, boolInt(realName), boolInt(realName)); err != nil {
			return err
		}
		if !realName {
			return nil
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO member_aliases (channel_id, member_id, alias, first_seen, last_seen) VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT(channel_id, member_id, alias) DO UPDATE SET first_seen = MIN(first_seen, excluded.first_seen), last_seen = MAX(last_seen, excluded.last_seen)`,
			string(m.ChannelID), m.MemberID, name, ts, ts)
		return err
	})
}

func (s *Store) ResolveMembersByAlias(ctx context.Context, ch model.ChannelID, aliasLike string) ([]string, error) {
	trimmed := strings.TrimSpace(aliasLike)
	pat := "%" + trimmed + "%"
	return queryCol[string](ctx, s.readDB,
		`SELECT DISTINCT member_id FROM member_aliases WHERE channel_id = ? AND alias LIKE ?
		 UNION SELECT DISTINCT member_id FROM members WHERE channel_id = ? AND (display_name LIKE ? OR member_id = ?)`,
		string(ch), pat, string(ch), pat, trimmed)
}

func (s *Store) GetMemberNames(ctx context.Context, ch model.ChannelID) (map[string]string, error) {
	return queryMap[string, string](ctx, s.readDB, `SELECT member_id, display_name FROM members WHERE channel_id = ?`, string(ch))
}

func (s *Store) GetMemberName(ctx context.Context, ch model.ChannelID, memberID string) (string, error) {
	if memberID == "" {
		return "", nil
	}
	return queryScalarOrZero[string](ctx, s.readDB, `SELECT display_name FROM members WHERE channel_id = ? AND member_id = ?`, string(ch), memberID)
}

// --- L0 Messages & FTS5 ---

const (
	msgSelect    = `SELECT id, channel_id, seq, platform_msg_id, sender_id, sender_name, from_bot, parts_json, created_at FROM messages`
	msgAliasCols = `m.id, m.channel_id, m.seq, m.platform_msg_id, m.sender_id, m.sender_name, m.from_bot, m.parts_json, m.created_at`
)

func hydrateMessage(m *model.Message) {
	if m.ReplyToMsgID != "" {
		return
	}
	for _, p := range m.Parts {
		if p.Kind == model.PartQuote && p.RefMsgID != "" {
			m.ReplyToMsgID = p.RefMsgID
			return
		}
	}
}

func (s *Store) queryMessages(ctx context.Context, query string, args ...any) ([]model.Message, error) {
	out, err := selectIn[model.Message](ctx, s.readDB, query, args...)
	for i := range out {
		hydrateMessage(&out[i])
	}
	return out, err
}

func indexMessageFTS(ctx context.Context, tx *sqlx.Tx, msg *model.Message, plain string) error {
	if toks := TokenizeCJK(msg.SenderName + " " + plain); toks != "" {
		_, err := tx.ExecContext(ctx, `INSERT INTO messages_fts (rowid, tokens, channel_id, sender_id, created_at) VALUES (?, ?, ?, ?, ?)`,
			msg.ID, toks, string(msg.ChannelID), msg.SenderID, msg.CreatedAt.UnixMilli())
		return err
	}
	return nil
}

func (s *Store) AppendMessage(ctx context.Context, msg *model.Message) error {
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}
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
		id, err := execInsertID(ctx, tx,
			`INSERT INTO messages (channel_id, seq, platform_msg_id, sender_id, sender_name, from_bot, parts_json, plain_text, dedup_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			string(msg.ChannelID), msg.Seq, msg.PlatformMsgID, msg.SenderID, msg.SenderName,
			boolInt(msg.FromBot), string(partsJSON), plain, model.DedupHash(plain), msg.CreatedAt.UnixMilli())
		if err != nil {
			return err
		}
		msg.ID = id
		return indexMessageFTS(ctx, tx, msg, plain)
	})
}

// IngestMessagesBatch inserts historical messages in transactional chunks (2000 rows/tx),
// idempotent on (channel_id, created_at, sender_id, dedup_hash).
func (s *Store) IngestMessagesBatch(ctx context.Context, msgs []*model.Message) (inserted, skipped int, err error) {
	maxSeqByCh := make(map[string]int64)
	for chunk := range slices.Chunk(msgs, 2000) {
		ins, skp, cerr := s.ingestMessageChunk(ctx, chunk, maxSeqByCh)
		inserted, skipped = inserted+ins, skipped+skp
		if cerr != nil {
			return inserted, skipped, cerr
		}
	}
	return inserted, skipped, nil
}

func (s *Store) ingestMessageChunk(ctx context.Context, chunk []*model.Message, maxSeqByCh map[string]int64) (inserted, skipped int, err error) {
	err = withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		queries := [5]string{
			`SELECT 1 FROM messages WHERE channel_id = ? AND created_at = ? AND sender_id = ? AND dedup_hash = ? LIMIT 1`,
			`INSERT INTO messages (channel_id, seq, platform_msg_id, sender_id, sender_name, from_bot, parts_json, plain_text, dedup_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			`INSERT INTO messages_fts (rowid, tokens, channel_id, sender_id, created_at) VALUES (?, ?, ?, ?, ?)`,
			`INSERT INTO members (channel_id, member_id, display_name, role, last_seen_at) VALUES (?, ?, ?, 'member', ?) ON CONFLICT(channel_id, member_id) DO UPDATE SET display_name = CASE WHEN excluded.display_name != excluded.member_id THEN excluded.display_name ELSE members.display_name END, last_seen_at = MAX(last_seen_at, excluded.last_seen_at)`,
			`INSERT INTO member_aliases (channel_id, member_id, alias, first_seen, last_seen) VALUES (?, ?, ?, ?, ?) ON CONFLICT(channel_id, member_id, alias) DO UPDATE SET first_seen = MIN(first_seen, excluded.first_seen), last_seen = MAX(last_seen, excluded.last_seen)`,
		}
		var stmts [5]*sql.Stmt
		for i, q := range queries {
			if stmts[i], err = tx.PrepareContext(ctx, q); err != nil {
				return err
			}
			defer stmts[i].Close()
		}
		checkStmt, insMsgStmt, insFTSStmt, memStmt, aliasStmt := stmts[0], stmts[1], stmts[2], stmts[3], stmts[4]
		for _, msg := range chunk {
			chStr, tsMs, plain := string(msg.ChannelID), msg.CreatedAt.UnixMilli(), msg.PlainText()
			dedup := model.DedupHash(plain)
			var exists int
			if checkStmt.QueryRowContext(ctx, chStr, tsMs, msg.SenderID, dedup).Scan(&exists) == nil {
				skipped++
				continue
			}
			seq, ok := maxSeqByCh[chStr]
			if !ok {
				seq, _ = queryScalar[int64](ctx, tx, `SELECT COALESCE(MAX(seq), 0) FROM messages WHERE channel_id = ?`, chStr)
			}
			seq++
			maxSeqByCh[chStr], msg.Seq = seq, seq

			res, ierr := insMsgStmt.ExecContext(ctx, chStr, seq, msg.PlatformMsgID, msg.SenderID, msg.SenderName,
				boolInt(msg.FromBot), mustJSON(msg.Parts), plain, dedup, tsMs)
			if ierr != nil {
				return ierr
			}
			msg.ID, _ = res.LastInsertId()
			inserted++
			if toks := TokenizeCJK(msg.SenderName + " " + plain); toks != "" {
				_, _ = insFTSStmt.ExecContext(ctx, msg.ID, toks, chStr, msg.SenderID, tsMs)
			}
			name := cmp.Or(strings.TrimSpace(msg.SenderName), msg.SenderID)
			_, _ = memStmt.ExecContext(ctx, chStr, msg.SenderID, name, tsMs)
			if !isPlaceholderDisplayName(name, msg.SenderID) {
				_, _ = aliasStmt.ExecContext(ctx, chStr, msg.SenderID, name, tsMs, tsMs)
			}
		}
		now := nowMs()
		for chStr := range maxSeqByCh {
			_, _ = tx.ExecContext(ctx, `INSERT OR IGNORE INTO channels (channel_id, epoch, active_segment_id, mute_until, updated_at) VALUES (?, 1, 0, 0, ?)`, chStr, now)
		}
		return nil
	})
	return inserted, skipped, err
}

// PatchMessageParts updates a persisted message's parts (e.g. async ASR backfill) and re-indexes FTS5.
func (s *Store) PatchMessageParts(ctx context.Context, msg *model.Message) error {
	partsJSON, err := json.Marshal(msg.Parts)
	if err != nil {
		return err
	}
	plain := msg.PlainText()
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE messages SET parts_json = ?, plain_text = ?, dedup_hash = ? WHERE id = ?`,
			string(partsJSON), plain, model.DedupHash(plain), msg.ID); err != nil {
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
	if sinceMs > 0 {
		args = append(args, sinceMs)
	}
	return s.queryMessages(ctx, msgSelect+` WHERE channel_id = ? AND seq > ?`+optFilter(sinceMs > 0, ` AND created_at >= ?`)+` ORDER BY seq ASC LIMIT ?`,
		append(args, defaultLimit(limit, 500))...)
}

func (s *Store) MessagesInRange(ctx context.Context, ch model.ChannelID, startTS, endTS time.Time, limit int) ([]model.Message, error) {
	return s.queryMessages(ctx, msgSelect+` WHERE channel_id = ? AND created_at >= ? AND created_at <= ? ORDER BY seq ASC LIMIT ?`,
		string(ch), startTS.UnixMilli(), endTS.UnixMilli(), defaultLimit(limit, 500))
}

func (s *Store) GetMessageByPlatformID(ctx context.Context, ch model.ChannelID, platformMsgID string) (*model.Message, error) {
	msg, err := selectOnePtr[model.Message](ctx, s.readDB, msgSelect+` WHERE channel_id = ? AND platform_msg_id = ? LIMIT 1`, string(ch), platformMsgID)
	if err == nil {
		hydrateMessage(msg)
	}
	return msg, err
}

// SearchMessagesFTS performs channel-scoped FTS5 lookup with optional sender and time filters.
func (s *Store) SearchMessagesFTS(ctx context.Context, ch model.ChannelID, query string, senderIDs []string, sinceMs, untilMs int64, limit int) ([]model.Message, error) {
	where, args := []string{"m.channel_id = ?"}, []any{string(ch)}
	if len(senderIDs) > 0 {
		where, args = append(where, "m.sender_id IN (?)"), append(args, senderIDs)
	}
	if sinceMs > 0 {
		where, args = append(where, "m.created_at >= ?"), append(args, sinceMs)
	}
	if untilMs > 0 {
		where, args = append(where, "m.created_at <= ?"), append(args, untilMs)
	}
	cond := strings.Join(where, " AND ")
	if ftsQ := BuildFTSQuery(query, false); ftsQ != "" {
		return s.queryMessages(ctx,
			`SELECT `+msgAliasCols+` FROM messages_fts f JOIN messages m ON m.id = f.rowid WHERE f.tokens MATCH ? AND `+cond+` ORDER BY bm25(messages_fts), m.created_at DESC LIMIT ?`,
			append(append([]any{ftsQ}, args...), defaultLimit(limit, 20))...)
	}
	return s.queryMessages(ctx, `SELECT `+msgAliasCols+` FROM messages m WHERE `+cond+` ORDER BY m.created_at DESC LIMIT ?`,
		append(args, defaultLimit(limit, 20))...)
}

// --- Channel-Scoped Media Assets ---

func (s *Store) RegisterMediaAsset(ctx context.Context, ch model.ChannelID, senderID string, blob CanonicalBlob, retention time.Duration) (model.MediaAsset, error) {
	if retention <= 0 {
		retention = 24 * time.Hour
	}
	now := time.Now()
	exp := now.Add(retention)
	var asset model.MediaAsset
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		cnt, _ := queryScalar[int](ctx, tx, `SELECT COUNT(*) FROM media_assets WHERE channel_id = ?`, string(ch))
		mediaID := fmt.Sprintf("m_%04d", cnt+1)
		for attempt := range 16 {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO media_assets (channel_id, media_id, sha256, mime_type, byte_size, width, height, sender_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				string(ch), mediaID, blob.SHA256, blob.MimeType, blob.ByteSize, blob.Width, blob.Height, senderID, now.UnixMilli(), exp.UnixMilli()); err == nil {
				asset = model.MediaAsset{
					ChannelID: ch, MediaID: mediaID, SHA256: blob.SHA256, MimeType: blob.MimeType,
					ByteSize: blob.ByteSize, Width: blob.Width, Height: blob.Height, SenderID: senderID, CreatedAt: now, ExpiresAt: exp,
				}
				return nil
			}
			mediaID = fmt.Sprintf("m_%04d_%d", cnt+1+attempt, (now.UnixNano()+int64(attempt))%10000)
		}
		return errors.New("store: failed to allocate unique media_id")
	})
	return asset, err
}

func (s *Store) GetMediaAsset(ctx context.Context, ch model.ChannelID, mediaID string) (model.MediaAsset, error) {
	return selectOne[model.MediaAsset](ctx, s.readDB,
		`SELECT channel_id, media_id, sha256, mime_type, byte_size, width, height, sender_id, created_at, expires_at FROM media_assets WHERE channel_id = ? AND media_id = ?`,
		string(ch), mediaID)
}

type mediaItem struct {
	ChannelID string `db:"channel_id"`
	MediaID   string `db:"media_id"`
	SHA256    string `db:"sha256"`
	MimeType  string `db:"mime_type"`
}

func (s *Store) deleteMediaItems(ctx context.Context, items []mediaItem) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}
	deleted, shaMime := 0, make(map[string]string, len(items))
	if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		stmt, err := tx.PrepareContext(ctx, `DELETE FROM media_assets WHERE channel_id = ? AND media_id = ?`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, it := range items {
			if _, err := stmt.ExecContext(ctx, it.ChannelID, it.MediaID); err == nil {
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
	for sha, mime := range shaMime {
		if refs, err := queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM media_assets WHERE sha256 = ?`, sha); err == nil && refs == 0 {
			_ = s.blobs.Delete(sha, mime)
		}
	}
	return deleted, nil
}

// PruneExpiredMedia removes expired media rows in a single write transaction and deletes unreferenced blob files.
func (s *Store) PruneExpiredMedia(ctx context.Context, now time.Time) (int, error) {
	items, err := selectAll[mediaItem](ctx, s.readDB, `SELECT channel_id, media_id, sha256, mime_type FROM media_assets WHERE expires_at < ?`, now.UnixMilli())
	if err != nil {
		return 0, err
	}
	return s.deleteMediaItems(ctx, items)
}

// EnforceMediaQuotas enforces soft per-channel and hard global byte quotas via oldest-first eviction (SPEC §4.4).
func (s *Store) EnforceMediaQuotas(ctx context.Context, roomMaxBytes, totalMaxBytes int64) (int, error) {
	if roomMaxBytes <= 0 {
		roomMaxBytes = 256 << 20
	}
	if totalMaxBytes <= 0 {
		totalMaxBytes = 1024 << 20
	}
	items, err := selectAll[mediaItem](ctx, s.readDB, `
		WITH per_chan AS (
			SELECT channel_id, media_id, sha256, mime_type, byte_size, created_at,
			       SUM(byte_size) OVER (PARTITION BY channel_id ORDER BY created_at DESC, media_id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS chan_cum
			FROM media_assets
		),
		surviving AS (
			SELECT channel_id, media_id, sha256, mime_type,
			       SUM(byte_size) OVER (ORDER BY created_at DESC, channel_id DESC, media_id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS global_cum
			FROM per_chan WHERE chan_cum <= ?
		)
		SELECT channel_id, media_id, sha256, mime_type FROM per_chan WHERE chan_cum > ?
		UNION ALL
		SELECT channel_id, media_id, sha256, mime_type FROM surviving WHERE global_cum > ?`,
		roomMaxBytes, roomMaxBytes, totalMaxBytes)
	if err != nil {
		return 0, err
	}
	return s.deleteMediaItems(ctx, items)
}

// --- Segments & FrozenFrames (KV Prefix Cache) ---

type SegmentRecord struct {
	ID             int64           `db:"id"`
	ChannelID      model.ChannelID `db:"channel_id"`
	Epoch          int64           `db:"epoch"`
	ScopeHash      string          `db:"scope_hash"`
	PinnedSnapshot string          `db:"pinned_snapshot"`
	SummaryText    string          `db:"summary_text"`
	CreatedAt      time.Time       `db:"created_at"`
	LastActiveAt   time.Time       `db:"last_active_at"`
	ClosedAt       time.Time       `db:"closed_at"`
}

type FrameRecord struct {
	ID          int64           `db:"id"`
	SegmentID   int64           `db:"segment_id"`
	ChannelID   model.ChannelID `db:"channel_id"`
	FrameIndex  int             `db:"frame_index"`
	Role        string          `db:"role"`
	PayloadJSON string          `db:"payload_json"`
	EstTokens   int             `db:"est_tokens"`
	CreatedAt   time.Time       `db:"created_at"`
}

const segmentSelect = `SELECT id, channel_id, epoch, scope_hash, pinned_snapshot, summary_text, created_at, last_active_at, closed_at FROM segments`

func (s *Store) CreateSegment(ctx context.Context, seg *SegmentRecord) error {
	now := time.Now()
	if seg.CreatedAt.IsZero() {
		seg.CreatedAt = now
	}
	if seg.LastActiveAt.IsZero() {
		seg.LastActiveAt = now
	}
	id, err := execInsertID(ctx, s.writeDB,
		`INSERT INTO segments (channel_id, epoch, scope_hash, pinned_snapshot, summary_text, created_at, last_active_at, closed_at) VALUES (?, ?, ?, ?, ?, ?, ?, 0)`,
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
	return queryScalarOrZero[string](ctx, s.readDB,
		`SELECT summary_text FROM segments WHERE channel_id = ? AND closed_at > 0 AND summary_text != '' ORDER BY id DESC LIMIT 1`, string(ch))
}

func (s *Store) CloseSegment(ctx context.Context, segID int64, summary string) error {
	return s.exec(ctx, `UPDATE segments SET summary_text = CASE WHEN ? != '' THEN ? ELSE summary_text END, closed_at = ? WHERE id = ?`, summary, summary, nowMs(), segID)
}

func (s *Store) CountSegmentFrames(ctx context.Context, segID int64) (int, error) {
	return queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM frames WHERE segment_id = ?`, segID)
}

// DeleteEmptySegment removes a 0-frame segment atomically and clears active_segment_id if still active.
func (s *Store) DeleteEmptySegment(ctx context.Context, ch model.ChannelID, segID int64) (bool, error) {
	deleted := false
	err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		if cnt, err := queryScalar[int](ctx, tx, `SELECT COUNT(*) FROM frames WHERE segment_id = ?`, segID); err != nil || cnt > 0 {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM segments WHERE id = ?`, segID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE channels SET active_segment_id = 0, updated_at = ? WHERE channel_id = ? AND active_segment_id = ?`,
			nowMs(), string(ch), segID); err != nil {
			return err
		}
		deleted = true
		return nil
	})
	return deleted, err
}

func (s *Store) ListIdleOpenSegments(ctx context.Context, idleCutoff time.Time, limit int) ([]*SegmentRecord, error) {
	recs, err := selectAll[SegmentRecord](ctx, s.readDB,
		segmentSelect+` WHERE closed_at = 0 AND last_active_at < ? ORDER BY last_active_at ASC LIMIT ?`,
		idleCutoff.UnixMilli(), defaultLimit(limit, 20))
	if err != nil {
		return nil, err
	}
	out := make([]*SegmentRecord, len(recs))
	for i := range recs {
		out[i] = &recs[i]
	}
	return out, nil
}

func (s *Store) ListFrames(ctx context.Context, segID int64) ([]FrameRecord, error) {
	return selectAll[FrameRecord](ctx, s.readDB,
		`SELECT id, segment_id, channel_id, frame_index, role, payload_json, est_tokens, created_at FROM frames WHERE segment_id = ? ORDER BY frame_index ASC`, segID)
}

func (s *Store) DeleteFramesUpToIndex(ctx context.Context, segID int64, maxFrameIndex int) error {
	return s.exec(ctx, `DELETE FROM frames WHERE segment_id = ? AND frame_index <= ?`, segID, maxFrameIndex)
}

// CommitTurnFrames atomically trims obsolete frames, appends new FrozenFrames with contiguous indices,
// and updates segments.last_active_at in one transaction.
func (s *Store) CommitTurnFrames(ctx context.Context, segID int64, trimUpToIdx int, recs []FrameRecord, touchAt time.Time) error {
	if touchAt.IsZero() {
		touchAt = time.Now()
	}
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
		if len(recs) > 0 {
			stmt, err := tx.PrepareContext(ctx, `INSERT INTO frames (segment_id, channel_id, frame_index, role, payload_json, est_tokens, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`)
			if err != nil {
				return err
			}
			defer stmt.Close()
			for i, rec := range recs {
				created := rec.CreatedAt
				if created.IsZero() {
					created = touchAt
				}
				if _, err := stmt.ExecContext(ctx, segID, string(rec.ChannelID), maxIdx+1+i, rec.Role, rec.PayloadJSON, rec.EstTokens, created.UnixMilli()); err != nil {
					return err
				}
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE segments SET last_active_at = ? WHERE id = ?`, touchAt.UnixMilli(), segID)
		return err
	})
}

// --- Delivery Ledger & KV Metrics ---

func (s *Store) CreateDelivery(ctx context.Context, plan model.TurnPlan) (int64, error) {
	planBytes, err := json.Marshal(plan)
	if err != nil {
		return 0, err
	}
	return execInsertID(ctx, s.writeDB,
		`INSERT INTO deliveries (channel_id, epoch, segment_id, status, plan_json, sent_json, created_at) VALUES (?, ?, ?, ?, ?, '[]', ?)`,
		string(plan.ChannelID), plan.Epoch, plan.SegmentID, string(model.DeliveryPlanned), string(planBytes), nowMs())
}

func (s *Store) UpdateDelivery(ctx context.Context, id int64, status model.DeliveryStatus, sent []model.SentItem) error {
	sentBytes, err := json.Marshal(sent)
	if err != nil {
		return err
	}
	return s.exec(ctx, `UPDATE deliveries SET status = ?, sent_json = ? WHERE id = ?`, string(status), string(sentBytes), id)
}

func (s *Store) RecordKVMetric(ctx context.Context, m model.KVMetric) error {
	return s.exec(ctx,
		`INSERT INTO kv_metrics (channel_id, segment_id, model_id, attempt, prompt_tokens, cached_tokens, completion_tokens, prefix_hash, miss_reason, latency_ms, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(m.ChannelID), m.SegmentID, m.ModelID, m.Attempt, m.PromptTokens, m.CachedTokens, m.CompletionTokens, m.PrefixHash, m.MissReason, m.LatencyMs, tsOrNow(m.CreatedAt))
}

func (s *Store) RecentKVMetrics(ctx context.Context, limit int) ([]model.KVMetric, error) {
	return selectAll[model.KVMetric](ctx, s.readDB,
		`SELECT id, channel_id, segment_id, model_id, attempt, prompt_tokens, cached_tokens, completion_tokens, prefix_hash, miss_reason, latency_ms, created_at FROM kv_metrics ORDER BY id DESC LIMIT ?`,
		defaultLimit(limit, 50))
}

// --- L1 Episodes & L2 Profiles / Lore / Notes ---

const episodeCols = `id, channel_id, start_seq, end_seq, start_ts, end_ts, topic, summary, participants_json, notable_json, created_at`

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

func (s *Store) HasOverlappingEpisode(ctx context.Context, ch model.ChannelID, startSeq, endSeq int64) (bool, error) {
	if startSeq <= 0 || endSeq <= 0 {
		return false, nil
	}
	cnt, err := queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM episodes WHERE channel_id = ? AND start_seq <= ? AND end_seq >= ?`, string(ch), endSeq, startSeq)
	return cnt > 0, err
}

func (s *Store) SaveEpisode(ctx context.Context, ep *model.Episode, embedF16 []byte) error {
	if ep.CreatedAt.IsZero() {
		ep.CreatedAt = time.Now()
	}
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		id, err := execInsertID(ctx, tx,
			`INSERT INTO episodes (channel_id, start_seq, end_seq, start_ts, end_ts, topic, summary, participants_json, notable_json, embed_f16, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			string(ep.ChannelID), ep.StartSeq, ep.EndSeq, ep.StartTS.UnixMilli(), ep.EndTS.UnixMilli(),
			ep.Topic, ep.Summary, mustJSON(ep.Participants), mustJSON(ep.Notable), embedF16, ep.CreatedAt.UnixMilli())
		if err != nil {
			return err
		}
		ep.ID = id
		if toks := TokenizeCJK(ep.Topic + " " + ep.Summary + " " + strings.Join(ep.Notable, " ")); toks != "" {
			_, err = tx.ExecContext(ctx, `INSERT INTO episodes_fts (rowid, tokens, channel_id) VALUES (?, ?, ?)`, id, toks, string(ep.ChannelID))
		}
		return err
	})
}

func (s *Store) UpdateEpisodeEmbed(ctx context.Context, id int64, embedF16 []byte) error {
	return s.exec(ctx, `UPDATE episodes SET embed_f16 = ? WHERE id = ?`, embedF16, id)
}

func (s *Store) ListEpisodes(ctx context.Context, ch model.ChannelID, limit int) ([]model.Episode, [][]byte, error) {
	return s.selectEpisodesWithEmbeds(ctx, `SELECT `+episodeCols+`, embed_f16 FROM episodes WHERE channel_id = ? ORDER BY end_ts DESC LIMIT ?`, string(ch), defaultLimit(limit, 200))
}

func (s *Store) RecentEpisodesSince(ctx context.Context, ch model.ChannelID, sinceTS time.Time, limit int) ([]model.Episode, error) {
	return selectAll[model.Episode](ctx, s.readDB, `SELECT `+episodeCols+` FROM episodes WHERE channel_id = ? AND end_ts >= ? ORDER BY end_ts DESC LIMIT ?`,
		string(ch), sinceTS.UnixMilli(), defaultLimit(limit, 3))
}

func (s *Store) AllEpisodesWithEmbeds(ctx context.Context) ([]model.Episode, [][]byte, error) {
	return s.selectEpisodesWithEmbeds(ctx, `SELECT `+episodeCols+`, embed_f16 FROM episodes ORDER BY id ASC`)
}

func (s *Store) EpisodeEmbedStats(ctx context.Context) (count int, maxID int64, err error) {
	err = s.readDB.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(MAX(id), 0) FROM episodes WHERE embed_f16 IS NOT NULL`).Scan(&count, &maxID)
	return count, maxID, err
}

func (s *Store) EpisodesMissingEmbed(ctx context.Context, expectedBytes, limit int) ([]model.Episode, error) {
	return selectAll[model.Episode](ctx, s.readDB,
		`SELECT `+episodeCols+` FROM episodes WHERE embed_f16 IS NULL OR length(embed_f16) != ? ORDER BY id DESC LIMIT ?`,
		expectedBytes, defaultLimit(limit, 20))
}

// StreamEpisodeEmbeds streams only (id, channel_id, embed_f16) without allocating full Episode structs.
func (s *Store) StreamEpisodeEmbeds(ctx context.Context, fn func(id int64, ch model.ChannelID, blob []byte)) (int, error) {
	type row struct {
		ID        int64           `db:"id"`
		ChannelID model.ChannelID `db:"channel_id"`
		EmbedF16  []byte          `db:"embed_f16"`
	}
	return streamRows(ctx, s.readDB, func(r row) bool { fn(r.ID, r.ChannelID, r.EmbedF16); return true },
		`SELECT id, channel_id, embed_f16 FROM episodes WHERE embed_f16 IS NOT NULL ORDER BY id ASC`)
}

func (s *Store) SearchEpisodesFTS(ctx context.Context, ch model.ChannelID, query string, limit int) ([]model.Episode, error) {
	limit = defaultLimit(limit, 20)
	ftsQ := BuildFTSQuery(query, false)
	if ftsQ == "" {
		eps, _, err := s.ListEpisodes(ctx, ch, limit)
		return eps, err
	}
	return selectAll[model.Episode](ctx, s.readDB,
		`SELECT e.id, e.channel_id, e.start_seq, e.end_seq, e.start_ts, e.end_ts, e.topic, e.summary, e.participants_json, e.notable_json, e.created_at
		 FROM episodes_fts f JOIN episodes e ON e.id = f.rowid
		 WHERE f.tokens MATCH ? AND e.channel_id = ? ORDER BY bm25(episodes_fts), e.end_ts DESC LIMIT ?`, ftsQ, string(ch), limit)
}

func (s *Store) GetEpisodesByIDs(ctx context.Context, ch model.ChannelID, ids []int64) (map[int64]model.Episode, error) {
	out := make(map[int64]model.Episode, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	eps, err := selectIn[model.Episode](ctx, s.readDB, `SELECT `+episodeCols+` FROM episodes WHERE channel_id = ? AND id IN (?)`, string(ch), ids)
	for _, ep := range eps {
		out[ep.ID] = ep
	}
	return out, err
}

const profileSelect = `SELECT channel_id, member_id, facts_json, jokes_json, style_note, updated_at FROM profiles`

func (s *Store) GetProfile(ctx context.Context, ch model.ChannelID, memberID string) (*model.MemberProfile, error) {
	p, err := selectOnePtr[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? AND member_id = ?`, string(ch), memberID)
	if errors.Is(err, sql.ErrNoRows) {
		return &model.MemberProfile{ChannelID: ch, MemberID: memberID}, nil
	}
	return p, err
}

func (s *Store) SaveProfile(ctx context.Context, p *model.MemberProfile) error {
	return s.exec(ctx,
		`INSERT INTO profiles (channel_id, member_id, facts_json, jokes_json, style_note, updated_at) VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT(channel_id, member_id) DO UPDATE SET facts_json = excluded.facts_json, jokes_json = excluded.jokes_json, style_note = excluded.style_note, updated_at = excluded.updated_at`,
		string(p.ChannelID), p.MemberID, mustJSON(p.Facts), mustJSON(p.Jokes), strings.TrimSpace(p.StyleNote), nowMs())
}

func (s *Store) ListProfiles(ctx context.Context, ch model.ChannelID, limit int) ([]model.MemberProfile, error) {
	return selectAll[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? ORDER BY updated_at DESC LIMIT ?`, string(ch), defaultLimit(limit, 50))
}

func (s *Store) GetProfilesByIDs(ctx context.Context, ch model.ChannelID, memberIDs []string) ([]model.MemberProfile, error) {
	seen, uniq := make(map[string]struct{}, len(memberIDs)), make([]string, 0, len(memberIDs))
	for _, id := range memberIDs {
		if id = strings.TrimSpace(id); id != "" {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				uniq = append(uniq, id)
			}
		}
	}
	if len(uniq) == 0 {
		return nil, nil
	}
	return selectIn[model.MemberProfile](ctx, s.readDB, profileSelect+` WHERE channel_id = ? AND member_id IN (?)`, string(ch), uniq)
}

func (s *Store) UpsertLore(ctx context.Context, entry model.LoreEntry) error {
	conf := entry.Confidence
	if conf <= 0 {
		conf = 0.45
	}
	return s.exec(ctx,
		`INSERT INTO lore (channel_id, term, meaning, confidence, updated_at) VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(channel_id, term) DO UPDATE SET meaning = excluded.meaning, confidence = MIN(0.95, MAX(confidence, excluded.confidence) + 0.15), updated_at = excluded.updated_at`,
		string(entry.ChannelID), entry.Term, entry.Meaning, conf, nowMs())
}

// PruneStaleLore removes uncorroborated (confidence < 0.55) lore older than expireLowConfDays
// and caps each channel to at most maxPerChannel entries ordered by confidence & recency.
func (s *Store) PruneStaleLore(ctx context.Context, maxPerChannel, expireLowConfDays int) (int64, error) {
	var total int64
	if expireLowConfDays > 0 {
		n, err := execRowsAffected(ctx, s.writeDB, `DELETE FROM lore WHERE confidence < 0.55 AND updated_at < ?`,
			time.Now().AddDate(0, 0, -expireLowConfDays).UnixMilli())
		if err != nil {
			return 0, err
		}
		total += n
	}
	if maxPerChannel > 0 {
		n, err := execRowsAffected(ctx, s.writeDB,
			`DELETE FROM lore WHERE id IN (SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY channel_id ORDER BY confidence DESC, updated_at DESC) AS rn FROM lore) WHERE rn > ?)`,
			maxPerChannel)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (s *Store) ListLore(ctx context.Context, ch model.ChannelID, limit int) ([]model.LoreEntry, error) {
	return selectAll[model.LoreEntry](ctx, s.readDB,
		`SELECT id, channel_id, term, meaning, confidence, updated_at FROM lore WHERE channel_id = ? ORDER BY confidence DESC, updated_at DESC LIMIT ?`,
		string(ch), defaultLimit(limit, 30))
}

func (s *Store) checkChannelLimit(ctx context.Context, query string, ch model.ChannelID, limit int, kind string) error {
	if cnt, _ := queryScalar[int](ctx, s.readDB, query, string(ch)); cnt >= limit {
		return fmt.Errorf("store: channel %s limit (%d) reached", kind, limit)
	}
	return nil
}

func (s *Store) SaveNote(ctx context.Context, note model.Note, maxPerChannel int) error {
	if _, err := queryScalar[int](ctx, s.readDB, `SELECT 1 FROM notes WHERE channel_id = ? AND key = ?`, string(note.ChannelID), note.Key); errors.Is(err, sql.ErrNoRows) {
		if err := s.checkChannelLimit(ctx, `SELECT COUNT(*) FROM notes WHERE channel_id = ?`, note.ChannelID, defaultLimit(maxPerChannel, 50), "note"); err != nil {
			return err
		}
	}
	now := nowMs()
	return s.exec(ctx,
		`INSERT INTO notes (channel_id, key, content, author_id, pinned, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(channel_id, key) DO UPDATE SET content = excluded.content, author_id = excluded.author_id, pinned = excluded.pinned, updated_at = excluded.updated_at`,
		string(note.ChannelID), note.Key, note.Content, note.AuthorID, boolInt(note.Pinned), now, now)
}

func (s *Store) ListNotes(ctx context.Context, ch model.ChannelID, pinnedOnly bool) ([]model.Note, error) {
	return selectAll[model.Note](ctx, s.readDB,
		`SELECT id, channel_id, key, content, author_id, pinned, created_at, updated_at FROM notes WHERE channel_id = ?`+optFilter(pinnedOnly, ` AND pinned = 1`)+` ORDER BY pinned DESC, updated_at DESC`,
		string(ch))
}

func (s *Store) DeleteNote(ctx context.Context, ch model.ChannelID, key string) (bool, error) {
	return execAffected(ctx, s.writeDB, `DELETE FROM notes WHERE channel_id = ? AND key = ?`, string(ch), key)
}

// --- Stickers ---

type StickerRow struct {
	Sticker    model.Sticker
	IntentF16  []byte `db:"intent_f16"`
	ContentF16 []byte `db:"content_f16"`
}

const stickerSelect = `SELECT sticker_id, pack_id, sha256, rel_path, status, ocr_text, intent_text, content_text, intent_f16, content_f16, created_at FROM stickers`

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
		rowid, err := queryScalar[int64](ctx, tx,
			`INSERT INTO stickers (sticker_id, pack_id, sha256, rel_path, status, ocr_text, intent_text, content_text, intent_f16, content_f16, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			 ON CONFLICT(sha256) DO UPDATE SET
			   pack_id = excluded.pack_id, rel_path = excluded.rel_path, status = excluded.status,
			   ocr_text = CASE WHEN excluded.ocr_text != '' THEN excluded.ocr_text ELSE stickers.ocr_text END,
			   intent_text = CASE WHEN excluded.intent_text != '' THEN excluded.intent_text ELSE stickers.intent_text END,
			   content_text = CASE WHEN excluded.content_text != '' THEN excluded.content_text ELSE stickers.content_text END,
			   intent_f16 = COALESCE(excluded.intent_f16, stickers.intent_f16),
			   content_f16 = COALESCE(excluded.content_f16, stickers.content_f16)
			 RETURNING rowid`,
			st.StickerID, st.PackID, st.SHA256, st.RelPath, st.Status, st.OCRText, st.IntentText, st.ContentText,
			intentF16, contentF16, tsOrNow(st.CreatedAt))
		if err != nil {
			return err
		}
		return reindexStickerFTS(ctx, tx, rowid, st.PackID, st.OCRText, st.IntentText, st.ContentText)
	})
}

func (s *Store) UpdateStickerVectors(ctx context.Context, stickerID string, intentF16, contentF16 []byte) error {
	return s.exec(ctx, `UPDATE stickers SET intent_f16 = ?, content_f16 = ? WHERE sticker_id = ?`, intentF16, contentF16, stickerID)
}

func (s *Store) UpdateStickerStatus(ctx context.Context, stickerID, status, ocr, intent, content string) error {
	return withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		var rowid int64
		var packID string
		if err := tx.QueryRowContext(ctx,
			`UPDATE stickers SET status = ?, ocr_text = ?, intent_text = ?, content_text = ? WHERE sticker_id = ? RETURNING rowid, pack_id`,
			status, ocr, intent, content, stickerID).Scan(&rowid, &packID); err != nil {
			return err
		}
		return reindexStickerFTS(ctx, tx, rowid, packID, ocr, intent, content)
	})
}

func (s *Store) ListStickers(ctx context.Context, status string) ([]StickerRow, error) {
	var out []StickerRow
	_, err := s.StreamStickers(ctx, status, func(r StickerRow) { out = append(out, r) })
	return out, err
}

func (s *Store) GetStickerByID(ctx context.Context, stickerID string) (*StickerRow, error) {
	return selectOnePtr[StickerRow](ctx, s.readDB, stickerSelect+` WHERE sticker_id = ?`, stickerID)
}

func (s *Store) CountStickers(ctx context.Context, status string) (int, error) {
	if status != "" {
		return queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM stickers WHERE status = ?`, status)
	}
	return queryScalar[int](ctx, s.readDB, `SELECT COUNT(*) FROM stickers`)
}

// StreamStickers streams sticker rows without materializing all float16 blobs in an intermediate slice.
func (s *Store) StreamStickers(ctx context.Context, status string, fn func(r StickerRow)) (int, error) {
	var args []any
	if status != "" {
		args = append(args, status)
	}
	return streamRows(ctx, s.readDB, func(r StickerRow) bool { fn(r); return true },
		stickerSelect+optFilter(status != "", ` WHERE status = ?`)+` ORDER BY sticker_id ASC`, args...)
}

func (s *Store) SearchStickersFTS(ctx context.Context, query, packID string, limit int) ([]string, error) {
	ftsQ := BuildFTSQuery(query, false)
	if ftsQ == "" {
		return nil, nil
	}
	args := []any{ftsQ}
	if packID != "" {
		args = append(args, packID)
	}
	return queryCol[string](ctx, s.readDB,
		`SELECT s.sticker_id FROM stickers_fts f JOIN stickers s ON s.rowid = f.rowid WHERE f.tokens MATCH ? AND s.status = 'ready'`+
			optFilter(packID != "", ` AND s.pack_id = ?`)+` ORDER BY bm25(stickers_fts) LIMIT ?`,
		append(args, defaultLimit(limit, 20))...)
}

func (s *Store) RecordStickerUse(ctx context.Context, ch model.ChannelID, stickerID string) error {
	return s.exec(ctx, `INSERT INTO sticker_uses (channel_id, sticker_id, used_at) VALUES (?, ?, ?)`, string(ch), stickerID, nowMs())
}

func (s *Store) recentStickerUses(ctx context.Context, ch model.ChannelID, limit int) ([]string, error) {
	if ch != "" {
		return queryCol[string](ctx, s.readDB, `SELECT sticker_id FROM sticker_uses WHERE channel_id = ? ORDER BY used_at DESC LIMIT ?`, string(ch), limit)
	}
	return queryCol[string](ctx, s.readDB, `SELECT sticker_id FROM sticker_uses ORDER BY used_at DESC LIMIT ?`, limit)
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
	q, args, err := sqlx.In(
		`SELECT sender_id, COUNT(*) FROM messages WHERE channel_id = ? AND from_bot = 0 AND created_at >= ? AND sender_id IN (?) GROUP BY sender_id`,
		string(ch), since.UnixMilli(), memberIDs)
	if err != nil {
		return make(map[string]int), err
	}
	return queryMap[string, int](ctx, s.readDB, q, args...)
}

// --- Schedules, Price Alerts & Daily Digests ---

func (s *Store) cancelOwned(ctx context.Context, table string, ch model.ChannelID, id int64, requesterID string, isAdmin bool) (bool, error) {
	if isAdmin {
		return execAffected(ctx, s.writeDB, `UPDATE `+table+` SET enabled = 0 WHERE id = ? AND channel_id = ?`, id, string(ch))
	}
	return execAffected(ctx, s.writeDB, `UPDATE `+table+` SET enabled = 0 WHERE id = ? AND channel_id = ? AND creator_id = ?`, id, string(ch), requesterID)
}

const scheduleSelect = `SELECT id, channel_id, creator_id, kind, cron_expr, market_days_only, next_run_at, prompt, enabled, created_at FROM schedules`

func (s *Store) CreateSchedule(ctx context.Context, sc *model.Schedule, maxPerChannel int) error {
	if err := s.checkChannelLimit(ctx, `SELECT COUNT(*) FROM schedules WHERE channel_id = ? AND enabled = 1`, sc.ChannelID, defaultLimit(maxPerChannel, 10), "active schedule"); err != nil {
		return err
	}
	sc.CreatedAt = time.Now()
	id, err := execInsertID(ctx, s.writeDB,
		`INSERT INTO schedules (channel_id, creator_id, kind, cron_expr, market_days_only, next_run_at, prompt, enabled, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)`,
		string(sc.ChannelID), sc.CreatorID, sc.Kind, sc.CronExpr, sc.MarketDaysOnly, sc.NextRunAt.UnixMilli(), sc.Prompt, sc.CreatedAt.UnixMilli())
	if err != nil {
		return err
	}
	sc.ID, sc.Enabled = id, true
	return nil
}

func (s *Store) ListSchedules(ctx context.Context, ch model.ChannelID, enabledOnly bool) ([]model.Schedule, error) {
	return selectAll[model.Schedule](ctx, s.readDB,
		scheduleSelect+` WHERE channel_id = ?`+optFilter(enabledOnly, ` AND enabled = 1`)+` ORDER BY next_run_at ASC`, string(ch))
}

func (s *Store) DueSchedules(ctx context.Context, now time.Time) ([]model.Schedule, error) {
	return selectAll[model.Schedule](ctx, s.readDB, scheduleSelect+` WHERE enabled = 1 AND next_run_at <= ? ORDER BY next_run_at ASC`, now.UnixMilli())
}

func (s *Store) NextEnabledScheduleAt(ctx context.Context) (time.Time, error) {
	t, _, err := queryNullableTime(ctx, s.readDB, `SELECT MIN(next_run_at) FROM schedules WHERE enabled = 1`)
	return t, err
}

func (s *Store) UpdateScheduleNextRun(ctx context.Context, id int64, next time.Time, enabled bool) error {
	return s.exec(ctx, `UPDATE schedules SET next_run_at = ?, enabled = ? WHERE id = ?`, next.UnixMilli(), boolInt(enabled), id)
}

func (s *Store) CancelSchedule(ctx context.Context, ch model.ChannelID, id int64, requesterID string, isAdmin bool) (bool, error) {
	return s.cancelOwned(ctx, "schedules", ch, id, requesterID, isAdmin)
}

const priceAlertSelect = `SELECT id, channel_id, creator_id, symbol, display_name, market, condition, threshold, cooldown_min, last_triggered_at, prompt, enabled, created_at FROM price_alerts`

func (s *Store) CreatePriceAlert(ctx context.Context, a *model.PriceAlert, maxPerChannel int) error {
	if err := s.checkChannelLimit(ctx, `SELECT COUNT(*) FROM price_alerts WHERE channel_id = ? AND enabled = 1`, a.ChannelID, defaultLimit(maxPerChannel, 20), "active price alert"); err != nil {
		return err
	}
	a.CreatedAt = time.Now()
	id, err := execInsertID(ctx, s.writeDB,
		`INSERT INTO price_alerts (channel_id, creator_id, symbol, display_name, market, condition, threshold, cooldown_min, last_triggered_at, prompt, enabled, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 1, ?)`,
		string(a.ChannelID), a.CreatorID, a.Symbol, a.DisplayName, a.Market, a.Condition, a.Threshold, a.CooldownMin, a.Prompt, a.CreatedAt.UnixMilli())
	if err != nil {
		return err
	}
	a.ID, a.Enabled = id, true
	return nil
}

func (s *Store) ListPriceAlerts(ctx context.Context, ch model.ChannelID, enabledOnly bool) ([]model.PriceAlert, error) {
	return selectAll[model.PriceAlert](ctx, s.readDB,
		priceAlertSelect+` WHERE channel_id = ?`+optFilter(enabledOnly, ` AND enabled = 1`)+` ORDER BY id ASC`, string(ch))
}

func (s *Store) AllEnabledPriceAlerts(ctx context.Context) ([]model.PriceAlert, error) {
	return selectAll[model.PriceAlert](ctx, s.readDB, priceAlertSelect+` WHERE enabled = 1 ORDER BY id ASC`)
}

func (s *Store) MarkPriceAlertTriggered(ctx context.Context, id int64, triggeredAt time.Time, keepEnabled bool) error {
	return s.exec(ctx, `UPDATE price_alerts SET last_triggered_at = ?, enabled = ? WHERE id = ?`, triggeredAt.UnixMilli(), boolInt(keepEnabled), id)
}

func (s *Store) CancelPriceAlert(ctx context.Context, ch model.ChannelID, id int64, requesterID string, isAdmin bool) (bool, error) {
	return s.cancelOwned(ctx, "price_alerts", ch, id, requesterID, isAdmin)
}

func (s *Store) SaveDailyDigest(ctx context.Context, d model.DailyDigest, embedF16 []byte) error {
	return s.exec(ctx,
		`INSERT INTO daily_digests (channel_id, day_key, report, stats_json, embed_f16, created_at) VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT(channel_id, day_key) DO UPDATE SET report = excluded.report, stats_json = excluded.stats_json, embed_f16 = excluded.embed_f16, created_at = excluded.created_at`,
		string(d.ChannelID), d.DayKey, d.Report, d.StatsJSON, embedF16, tsOrNow(d.CreatedAt))
}

func (s *Store) ListDailyDigests(ctx context.Context, ch model.ChannelID, limit int) ([]model.DailyDigest, error) {
	return selectAll[model.DailyDigest](ctx, s.readDB,
		`SELECT channel_id, day_key, report, stats_json, created_at FROM daily_digests WHERE channel_id = ? ORDER BY day_key DESC LIMIT ?`,
		string(ch), defaultLimit(limit, 14))
}

// --- MCP Cached Tool Manifest & Budget Calibrator ---

func (s *Store) SaveMCPToolCache(ctx context.Context, serverName, toolsJSON string) error {
	return s.exec(ctx,
		`INSERT INTO mcp_tool_cache (server_name, tools_json, updated_at) VALUES (?, ?, ?) ON CONFLICT(server_name) DO UPDATE SET tools_json = excluded.tools_json, updated_at = excluded.updated_at`,
		serverName, toolsJSON, nowMs())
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
	if err := s.exec(ctx,
		`INSERT INTO calibrator_samples (model_key, est_text, actual_tok, image_count, created_at) VALUES (?, ?, ?, ?, ?)`,
		sample.ModelKey, sample.EstText, sample.ActualTok, sample.ImageCount, tsOrNow(sample.CreatedAt)); err != nil {
		return err
	}
	if s.calSampleCnt.Add(1)%16 == 0 {
		for _, b := range []struct {
			cmp string
			lim int
		}{{"= 0", 64}, {"> 0", 128}} {
			_ = s.exec(ctx,
				`DELETE FROM calibrator_samples WHERE model_key = ? AND image_count `+b.cmp+` AND id NOT IN (SELECT id FROM calibrator_samples WHERE model_key = ? AND image_count `+b.cmp+` ORDER BY id DESC LIMIT ?)`,
				sample.ModelKey, sample.ModelKey, b.lim)
		}
	}
	return nil
}

func (s *Store) RecentCalibratorSamplesBalanced(ctx context.Context, modelKey string, textLimit, mmLimit int) ([]CalibratorSample, error) {
	return selectAll[CalibratorSample](ctx, s.readDB,
		`SELECT model_key, est_text, actual_tok, image_count, created_at FROM (SELECT model_key, est_text, actual_tok, image_count, created_at FROM calibrator_samples WHERE model_key = ? AND image_count = 0 ORDER BY id DESC LIMIT ?)
		 UNION ALL
		 SELECT model_key, est_text, actual_tok, image_count, created_at FROM (SELECT model_key, est_text, actual_tok, image_count, created_at FROM calibrator_samples WHERE model_key = ? AND image_count > 0 ORDER BY id DESC LIMIT ?)`,
		modelKey, defaultLimit(textLimit, 48), modelKey, defaultLimit(mmLimit, 96))
}

// --- Metadata KV, Historical Pruning & FTS Rebuild ---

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

// PruneHistoricalData trims old telemetry/delivery/usage logs and obsolete closed-segment frames and optimizes SQLite.
func (s *Store) PruneHistoricalData(ctx context.Context, now time.Time) (int64, error) {
	if now.IsZero() {
		now = time.Now()
	}
	c30, c7 := now.AddDate(0, 0, -30).UnixMilli(), now.AddDate(0, 0, -7).UnixMilli()
	var total int64
	for _, st := range []struct {
		q   string
		arg int64
	}{
		{`DELETE FROM kv_metrics WHERE created_at < ?`, c30},
		{`DELETE FROM deliveries WHERE created_at < ?`, c30},
		{`DELETE FROM sticker_uses WHERE used_at < ?`, c30},
		{`DELETE FROM frames WHERE segment_id IN (SELECT id FROM segments WHERE closed_at > 0 AND closed_at < ?)`, c7},
	} {
		n, err := execRowsAffected(ctx, s.writeDB, st.q, st.arg)
		if err != nil {
			return total, err
		}
		total += n
	}
	_ = s.exec(ctx, `PRAGMA optimize`)
	return total, nil
}

// RebuildFTS rebuilds messages_fts, episodes_fts, and stickers_fts in bounded streaming batches.
func (s *Store) RebuildFTS(ctx context.Context) error {
	type ftsRow struct {
		ID   int64  `db:"id"`
		Text string `db:"text"`
		A    string `db:"a"`
		B    string `db:"b"`
		TS   int64  `db:"ts"`
	}
	specs := []struct {
		table, sel, ins string
		bind            func(ftsRow, string) []any
	}{
		{"messages_fts",
			`SELECT id, sender_name || ' ' || plain_text AS text, channel_id AS a, sender_id AS b, created_at AS ts FROM messages WHERE id > ? ORDER BY id ASC LIMIT ?`,
			`INSERT INTO messages_fts (rowid, tokens, channel_id, sender_id, created_at) VALUES (?, ?, ?, ?, ?)`,
			func(r ftsRow, toks string) []any { return []any{r.ID, toks, r.A, r.B, r.TS} }},
		{"episodes_fts",
			`SELECT id, topic || ' ' || summary || CASE WHEN json_valid(notable_json) AND json_type(notable_json) = 'array' THEN ' ' || COALESCE((SELECT group_concat(value, ' ') FROM json_each(notable_json)), '') ELSE '' END AS text, channel_id AS a FROM episodes WHERE id > ? ORDER BY id ASC LIMIT ?`,
			`INSERT INTO episodes_fts (rowid, tokens, channel_id) VALUES (?, ?, ?)`,
			func(r ftsRow, toks string) []any { return []any{r.ID, toks, r.A} }},
		{"stickers_fts",
			`SELECT rowid AS id, ocr_text || ' ' || intent_text || ' ' || content_text AS text, pack_id AS a FROM stickers WHERE rowid > ? ORDER BY rowid ASC LIMIT ?`,
			`INSERT INTO stickers_fts (rowid, tokens, pack_id) VALUES (?, ?, ?)`,
			func(r ftsRow, toks string) []any { return []any{r.ID, toks, r.A} }},
	}
	if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
		for _, sp := range specs {
			if _, err := tx.ExecContext(ctx, "INSERT INTO "+sp.table+"("+sp.table+") VALUES('delete-all')"); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	const batchSize = 2000
	for _, sp := range specs {
		for lastID := int64(0); ; {
			batch, err := selectAll[ftsRow](ctx, s.readDB, sp.sel, lastID, batchSize)
			if err != nil {
				return err
			}
			if len(batch) == 0 {
				break
			}
			lastID = batch[len(batch)-1].ID
			if err := withTx(ctx, s.writeDB, func(tx *sqlx.Tx) error {
				stmt, err := tx.PrepareContext(ctx, sp.ins)
				if err != nil {
					return err
				}
				defer stmt.Close()
				for _, r := range batch {
					if toks := TokenizeCJK(r.Text); toks != "" {
						if _, err := stmt.ExecContext(ctx, sp.bind(r, toks)...); err != nil {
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
	}
	return nil
}
