package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestOpenMigratesLegacyV0Schema(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	// Construct a legacy v0 schema lacking deliveries.trigger_user_id, travel_suggestions.kind, and FTS ch_key columns.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	legacyDDL := `
	CREATE TABLE deliveries (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		channel_id TEXT NOT NULL,
		epoch INTEGER NOT NULL,
		segment_id INTEGER NOT NULL,
		status TEXT NOT NULL,
		plan_json TEXT NOT NULL,
		sent_json TEXT NOT NULL DEFAULT '[]',
		created_at INTEGER NOT NULL
	);
	INSERT INTO deliveries (channel_id, epoch, segment_id, status, plan_json, sent_json, created_at)
	VALUES ('onebot:1:group:100', 1, 1, 'sent', '{"trigger_user_id":"u42"}', '[]', 1700000000000);

	CREATE TABLE travel_suggestions (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		channel_id TEXT NOT NULL,
		member_id TEXT NOT NULL,
		member_name TEXT NOT NULL,
		city_id TEXT NOT NULL,
		city_name TEXT NOT NULL,
		note TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'pending',
		created_at INTEGER NOT NULL,
		visited_at INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE episodes (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		channel_id TEXT NOT NULL,
		start_seq INTEGER NOT NULL,
		end_seq INTEGER NOT NULL,
		start_ts INTEGER NOT NULL,
		end_ts INTEGER NOT NULL,
		topic TEXT NOT NULL,
		summary TEXT NOT NULL,
		participants_json TEXT NOT NULL,
		notable_json TEXT NOT NULL,
		embed_f16 BLOB,
		created_at INTEGER NOT NULL
	);
	INSERT INTO episodes (channel_id, start_seq, end_seq, start_ts, end_ts, topic, summary, participants_json, notable_json, created_at)
	VALUES ('onebot:1:group:100', 1, 5, 1700000000000, 1700000005000, '东京拉面', '大家聊了一兰拉面', '["u42"]', '[]', 1700000005000);

	CREATE VIRTUAL TABLE episodes_fts USING fts5(tokens, channel_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61');
	CREATE VIRTUAL TABLE profiles_fts USING fts5(tokens, channel_id UNINDEXED, member_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61');
	CREATE VIRTUAL TABLE lore_fts USING fts5(tokens, channel_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61');
	`
	if _, err := db.Exec(legacyDDL); err != nil {
		_ = db.Close()
		t.Fatalf("exec legacy ddl: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open legacy v0 db failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	counts, err := st.MemberBotInteractionCounts(ctx, model.ChannelID("onebot:1:group:100"), []string{"u42"}, time.UnixMilli(1600000000000))
	if err != nil || counts["u42"] != 1 {
		t.Fatalf("expected backfilled trigger_user_id count=1, got %v err=%v", counts, err)
	}
	eps, err := st.SearchEpisodesFTS(ctx, model.ChannelID("onebot:1:group:100"), "拉面", 5)
	if err != nil || len(eps) != 1 || eps[0].Topic != "东京拉面" {
		t.Fatalf("expected rebuilt episodes_fts hit, got %+v err=%v", eps, err)
	}
	var uv int
	if err := st.readDB.QueryRow(`PRAGMA user_version`).Scan(&uv); err != nil || uv != currentSchemaVersion {
		t.Fatalf("expected user_version=%d, got %d err=%v", currentSchemaVersion, uv, err)
	}
}

func TestMigrateV5ToV6CreatesSteamTables(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open v5 db: %v", err)
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		t.Fatalf("init schema: %v", err)
	}
	if _, err := db.Exec(`DROP TABLE steam_games; DROP TABLE steam_watches; DROP TABLE steam_deal_dispatches; PRAGMA user_version = 5;`); err != nil {
		_ = db.Close()
		t.Fatalf("simulate v5: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open v5 db failed: %v", err)
	}
	defer st.Close()

	watches, err := st.AllEnabledSteamWatches(context.Background())
	if err != nil || len(watches) != 0 {
		t.Fatalf("expected empty steam_watches after v5->v6 migration, got %v err=%v", watches, err)
	}
}

func TestMigrateV2ToV3IndexesAndQueryPlans(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	// Simulate a v2 database with legacy redundant idx_messages_chan_sender_bot & full idx_messages_platform_id.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open v2 db: %v", err)
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		t.Fatalf("init schema: %v", err)
	}
	v2Legacy := `
	DROP INDEX IF EXISTS idx_messages_chan_sender;
	DROP INDEX IF EXISTS idx_messages_platform_id;
	CREATE INDEX idx_messages_chan_sender ON messages(channel_id, sender_id, created_at DESC);
	CREATE INDEX idx_messages_chan_sender_bot ON messages(channel_id, sender_id, from_bot, created_at DESC);
	CREATE INDEX idx_messages_platform_id ON messages(channel_id, platform_msg_id);
	PRAGMA user_version = 2;
	`
	if _, err := db.Exec(v2Legacy); err != nil {
		_ = db.Close()
		t.Fatalf("setup v2 legacy indexes: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open v2->v3 failed: %v", err)
	}
	defer st.Close()

	// 1. Legacy redundant index must be dropped.
	var legacyCnt int
	if err := st.readDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_messages_chan_sender_bot'`).Scan(&legacyCnt); err != nil || legacyCnt != 0 {
		t.Fatalf("expected idx_messages_chan_sender_bot dropped, count=%d err=%v", legacyCnt, err)
	}

	// 2. Partial platform_msg_id index & covering sender index must be active and chosen by SQLite planner.
	explainPlan := func(q string, args ...any) string {
		rows, err := st.readDB.Query(`EXPLAIN QUERY PLAN `+q, args...)
		if err != nil {
			t.Fatalf("explain %s: %v", q, err)
		}
		defer rows.Close()
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err == nil {
				details = append(details, detail)
			}
		}
		return strings.Join(details, " | ")
	}

	platPlan := explainPlan(
		`SELECT id FROM messages WHERE channel_id = ? AND platform_msg_id = ? AND platform_msg_id IS NOT NULL AND platform_msg_id != '' LIMIT 1`,
		"onebot:1:group:100", "pm_1",
	)
	if !strings.Contains(platPlan, "idx_messages_platform_id") {
		t.Fatalf("expected GetMessageByPlatformID to use partial idx_messages_platform_id, got plan: %s", platPlan)
	}
	actPlan := explainPlan(
		`SELECT sender_id, COUNT(*) FROM messages WHERE channel_id = ? AND from_bot = 0 AND created_at >= ? AND sender_id IN (?, ?) GROUP BY sender_id`,
		"onebot:1:group:100", int64(1700000000000), "u1", "u2",
	)
	if !strings.Contains(actPlan, "COVERING INDEX idx_messages_chan_sender") {
		t.Fatalf("expected MemberActivityCounts to use COVERING INDEX idx_messages_chan_sender, got plan: %s", actPlan)
	}

	// 3. Verify PruneStaleStickers deletes stale rows + returns unreferenced rel_paths only.
	ctx := context.Background()
	now := time.Now()
	oldDisabled := model.Sticker{StickerID: "stk_old_dis", PackID: "p", SHA256: "sha_dis", RelPath: "p/dis.png", Status: "disabled", CreatedAt: now.AddDate(0, 0, -10)}
	oldReview := model.Sticker{StickerID: "stk_old_rev", PackID: "p", SHA256: "sha_rev", RelPath: "p/rev.png", Status: "needs_review", CreatedAt: now.AddDate(0, 0, -40)}
	freshReady := model.Sticker{StickerID: "stk_ok", PackID: "p", SHA256: "sha_ok", RelPath: "p/ok.png", Status: "ready", CreatedAt: now.AddDate(0, 0, -60)}
	for _, s := range []model.Sticker{oldDisabled, oldReview, freshReady} {
		if err := st.UpsertSticker(ctx, s, nil, nil); err != nil {
			t.Fatalf("UpsertSticker %s: %v", s.StickerID, err)
		}
	}
	pruned, err := st.PruneStaleStickers(ctx, now, 7, 30)
	if err != nil {
		t.Fatalf("PruneStaleStickers: %v", err)
	}
	if len(pruned) != 2 {
		t.Fatalf("expected 2 pruned rel_paths, got %v", pruned)
	}
	if ok, _ := st.HasStickerSHA256(ctx, "sha_ok"); !ok {
		t.Fatal("expected ready sticker preserved")
	}
	if ok, _ := st.HasStickerSHA256(ctx, "sha_dis"); ok {
		t.Fatal("expected stale disabled sticker deleted")
	}
}
