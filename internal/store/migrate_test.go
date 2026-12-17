package store

import (
	"context"
	"database/sql"
	"path/filepath"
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
