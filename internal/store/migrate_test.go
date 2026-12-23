package store

import (
	"context"
	"database/sql"
	"fmt"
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

	// 4. Verify EvictOldestReviewStickers FIFO-rotates needs_review queue while preserving newest & ready rows.
	for i := 0; i < 4; i++ {
		if err := st.UpsertSticker(ctx, model.Sticker{
			StickerID: fmt.Sprintf("stk_fifo_%d", i), PackID: "p", SHA256: fmt.Sprintf("sha_fifo_%d", i),
			RelPath: fmt.Sprintf("p/fifo_%d.png", i), Status: "needs_review", CreatedAt: now.Add(time.Duration(i) * time.Minute),
		}, nil, nil); err != nil {
			t.Fatalf("UpsertSticker fifo %d: %v", i, err)
		}
	}
	evicted, err := st.EvictOldestReviewStickers(ctx, 2)
	if err != nil || len(evicted) != 2 {
		t.Fatalf("EvictOldestReviewStickers: evicted=%v err=%v", evicted, err)
	}
	if cnt, _ := st.CountStickers(ctx, "needs_review"); cnt != 2 {
		t.Fatalf("expected 2 newest needs_review remaining, got %d", cnt)
	}
	if ok, _ := st.HasStickerSHA256(ctx, "sha_fifo_0"); ok {
		t.Fatal("expected oldest fifo_0 evicted")
	}
	if ok, _ := st.HasStickerSHA256(ctx, "sha_fifo_3"); !ok {
		t.Fatal("expected newest fifo_3 kept")
	}
}

func TestMigratePreV5ProfilesLackingPendingObs(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open pre-v5 db: %v", err)
	}
	preV5DDL := `
	CREATE TABLE profiles (
		channel_id TEXT NOT NULL,
		member_id  TEXT NOT NULL,
		facts_json TEXT NOT NULL,
		jokes_json TEXT NOT NULL,
		updated_at INTEGER NOT NULL,
		PRIMARY KEY (channel_id, member_id)
	);
	INSERT INTO profiles (channel_id, member_id, facts_json, jokes_json, updated_at)
	VALUES ('onebot:1:group:100', 'u1', '[]', '[]', 1700000000000);
	PRAGMA user_version = 4;
	`
	if _, err := db.Exec(preV5DDL); err != nil {
		_ = db.Close()
		t.Fatalf("exec pre-v5 ddl: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open pre-v5 db without pending_obs failed: %v", err)
	}
	defer st.Close()

	var idxCnt int
	if err := st.readDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_profiles_chan_pending'`).Scan(&idxCnt); err != nil || idxCnt != 1 {
		t.Fatalf("expected idx_profiles_chan_pending created post-ALTER, count=%d err=%v", idxCnt, err)
	}
	p, err := st.GetProfile(context.Background(), model.ChannelID("onebot:1:group:100"), "u1")
	if err != nil || p.MemberID != "u1" {
		t.Fatalf("expected migrated profile readable, got %+v err=%v", p, err)
	}
}

func TestMigrateMessagesFTSRespectsPrunedCursor(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		t.Fatalf("init schema: %v", err)
	}
	// Replace messages_fts with a legacy table lacking ch_key, insert out-of-order backfilled timestamps,
	// and set fts_pruned_cursor so only messages strictly after (created_at=2000, id=1) should be reindexed.
	setup := `
	DROP TABLE messages_fts;
	CREATE VIRTUAL TABLE messages_fts USING fts5(tokens, channel_id UNINDEXED, sender_id UNINDEXED, created_at UNINDEXED, content='', contentless_delete=1, tokenize='unicode61');
	INSERT INTO messages (id, channel_id, seq, sender_id, sender_name, from_bot, parts_json, plain_text, dedup_hash, created_at) VALUES
		(1, 'onebot:1:group:100', 1, 'u1', 'Alice', 0, '[{"kind":"text","text":"旧消息阿尔法"}]', '旧消息阿尔法', 'h1', 2000),
		(2, 'onebot:1:group:100', 2, 'u1', 'Alice', 0, '[{"kind":"text","text":"更早回填贝塔"}]', '更早回填贝塔', 'h2', 1000),
		(3, 'onebot:1:group:100', 3, 'u1', 'Alice', 0, '[{"kind":"text","text":"新消息伽马"}]', '新消息伽马', 'h3', 3000);
	INSERT INTO kv_meta (key, value) VALUES ('fts_pruned_cursor', '2000:1'), ('fts_pruned_max_msg_id', '1');
	PRAGMA user_version = 5;
	`
	if _, err := db.Exec(setup); err != nil {
		_ = db.Close()
		t.Fatalf("setup cursor test: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open cursor migration failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	ch := model.ChannelID("onebot:1:group:100")
	if hits, err := st.SearchMessagesFTS(ctx, ch, "伽马", nil, 0, 0, 5); err != nil || len(hits) != 1 {
		t.Fatalf("expected post-cursor message indexed, got %+v err=%v", hits, err)
	}
	if hits, err := st.SearchMessagesFTS(ctx, ch, "贝塔", nil, 0, 0, 5); err != nil || len(hits) != 0 {
		t.Fatalf("expected older backfilled message before cursor NOT reindexed, got %+v err=%v", hits, err)
	}
}

func TestMigrateV8ToV9CreatesTravelAndBillingTables(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open v8 db: %v", err)
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		t.Fatalf("init schema: %v", err)
	}
	if _, err := db.Exec(`
		DROP TABLE poi_geo_cache;
		DROP TABLE travel_poi_notes;
		DROP TABLE api_usage_daily;
		DROP TABLE billing_snapshots;
		PRAGMA user_version = 8;
	`); err != nil {
		_ = db.Close()
		t.Fatalf("simulate v8: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open v8 db failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	for _, tbl := range []string{"poi_geo_cache", "travel_poi_notes", "api_usage_daily", "billing_snapshots"} {
		var exists int
		if err := st.readDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, tbl).Scan(&exists); err != nil || exists != 1 {
			t.Fatalf("expected table %s created after v8->v9 migration, count=%d err=%v", tbl, exists, err)
		}
	}
	if err := st.AddAPIUsage(ctx, APIUsageRow{DayKey: "2026-12-21", Provider: "gemini", Role: "primary", ModelID: "m", SKU: "chat", Calls: 1}); err != nil {
		t.Fatalf("AddAPIUsage after migration: %v", err)
	}
	if err := st.SaveBillingSnapshot(ctx, BillingSnapshot{Provider: "zhipu", PeriodKey: "live", PayloadJSON: `{}`, FetchedAt: 1}); err != nil {
		t.Fatalf("SaveBillingSnapshot after migration: %v", err)
	}
	var uv int
	if err := st.readDB.QueryRow(`PRAGMA user_version`).Scan(&uv); err != nil || uv != currentSchemaVersion {
		t.Fatalf("expected user_version=%d, got %d err=%v", currentSchemaVersion, uv, err)
	}
}

func TestMigrateV9ToV10AddsCommittedSeqAndRoomRuntimeState(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fatfish.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open v9 db: %v", err)
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		t.Fatalf("init schema: %v", err)
	}
	// Simulate a v9 DB lacking room_runtime_state and last_committed_seq on channels/segments.
	if _, err := db.Exec(`
		DROP TABLE room_runtime_state;
		CREATE TABLE channels_v9 (
			channel_id TEXT PRIMARY KEY,
			epoch INTEGER NOT NULL DEFAULT 1,
			active_segment_id INTEGER NOT NULL DEFAULT 0,
			mute_until INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL
		);
		DROP TABLE channels;
		ALTER TABLE channels_v9 RENAME TO channels;
		CREATE TABLE segments_v9 (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			channel_id TEXT NOT NULL,
			epoch INTEGER NOT NULL,
			scope_hash TEXT NOT NULL,
			pinned_snapshot TEXT NOT NULL,
			summary_text TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			last_active_at INTEGER NOT NULL,
			closed_at INTEGER NOT NULL DEFAULT 0
		);
		DROP TABLE frames;
		DROP TABLE segments;
		ALTER TABLE segments_v9 RENAME TO segments;
		PRAGMA user_version = 9;
	`); err != nil {
		_ = db.Close()
		t.Fatalf("simulate v9: %v", err)
	}
	_ = db.Close()

	st, err := Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("Open v9 db failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "999")
	if _, err := st.EnsureChannel(ctx, ch); err != nil {
		t.Fatalf("EnsureChannel: %v", err)
	}
	seg := &SegmentRecord{ChannelID: ch, Epoch: 1, ScopeHash: "s1", PinnedSnapshot: "snap"}
	if err := st.CreateSegment(ctx, seg); err != nil {
		t.Fatalf("CreateSegment: %v", err)
	}
	if err := st.CommitTurnFramesWithSeq(ctx, seg.ID, -1, 42, []FrameRecord{{
		SegmentID: seg.ID, ChannelID: ch, Role: "user", PayloadJSON: `{"role":"user","text":"hi"}`, EstTokens: 5,
	}}, time.Now()); err != nil {
		t.Fatalf("CommitTurnFramesWithSeq: %v", err)
	}
	chState, err := st.EnsureChannel(ctx, ch)
	if err != nil || chState.LastCommittedSeq != 42 {
		t.Fatalf("expected channel last_committed_seq=42, got %+v err=%v", chState, err)
	}
	gotSeg, err := st.GetSegment(ctx, seg.ID)
	if err != nil || gotSeg.LastCommittedSeq != 42 {
		t.Fatalf("expected segment last_committed_seq=42, got %+v err=%v", gotSeg, err)
	}
	if err := st.UpdateSegmentScope(ctx, seg.ID, "s2", time.Now()); err != nil {
		t.Fatalf("UpdateSegmentScope: %v", err)
	}
	gotSeg2, _ := st.GetSegment(ctx, seg.ID)
	if gotSeg2.ScopeHash != "s2" {
		t.Fatalf("expected updated scope_hash=s2, got %q", gotSeg2.ScopeHash)
	}
	if err := st.SaveRoomRuntimeState(ctx, ch, 1, `{"v":1}`, time.Now()); err != nil {
		t.Fatalf("SaveRoomRuntimeState: %v", err)
	}
	ep, raw, updatedAt, ok, err := st.LoadRoomRuntimeState(ctx, ch)
	if err != nil || !ok || ep != 1 || raw != `{"v":1}` || updatedAt.IsZero() {
		t.Fatalf("unexpected LoadRoomRuntimeState: ep=%d raw=%q ts=%v ok=%v err=%v", ep, raw, updatedAt, ok, err)
	}
	// BumpChannelEpoch must wipe room_runtime_state and advance last_committed_seq watermark.
	_ = st.AppendMessage(ctx, &model.Message{ChannelID: ch, SenderID: "u1", SenderName: "A", Parts: []model.Part{{Kind: model.PartText, Text: "m1"}}, CreatedAt: time.Now()})
	if _, err := st.BumpChannelEpoch(ctx, ch); err != nil {
		t.Fatalf("BumpChannelEpoch: %v", err)
	}
	if _, _, _, ok, err := st.LoadRoomRuntimeState(ctx, ch); err != nil || ok {
		t.Fatalf("expected room_runtime_state deleted on BumpChannelEpoch, ok=%v err=%v", ok, err)
	}
}
