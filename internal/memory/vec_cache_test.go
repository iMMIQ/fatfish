package memory

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/vec"
)

func TestEpisodeVecCacheRoundTripDeltaRevAndCorruption(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	now := time.Now().Truncate(time.Millisecond)

	ep1 := &model.Episode{
		ChannelID:    ch,
		StartSeq:     1,
		EndSeq:       10,
		StartTS:      now.Add(-2 * time.Hour),
		EndTS:        now.Add(-1 * time.Hour),
		Topic:        "咖啡",
		Summary:      "讨论手冲咖啡",
		Participants: []model.EpisodeParticipant{{MemberID: "u1", Role: "发起人"}},
	}
	if err := st.SaveEpisode(ctx, ep1, vec.EncodeFloat16([]float32{1, 0, 0, 0})); err != nil {
		t.Fatalf("SaveEpisode 1: %v", err)
	}
	id1 := ep1.ID
	ep2 := &model.Episode{
		ChannelID:    ch,
		StartSeq:     11,
		EndSeq:       20,
		StartTS:      now.Add(-50 * time.Minute),
		EndTS:        now.Add(-30 * time.Minute),
		Topic:        "显卡",
		Summary:      "讨论显卡显存",
		Participants: []model.EpisodeParticipant{{MemberID: "u2", Role: "参与者"}},
	}
	if err := st.SaveEpisode(ctx, ep2, vec.EncodeFloat16([]float32{0, 1, 0, 0})); err != nil {
		t.Fatalf("SaveEpisode 2: %v", err)
	}
	id2 := ep2.ID
	if err := st.SaveDailyDigest(ctx, model.DailyDigest{
		ChannelID: ch,
		DayKey:    "2026-12-29",
		Report:    "今日咖啡与显卡讨论",
		CreatedAt: now,
	}, vec.EncodeFloat16([]float32{0, 0, 1, 0})); err != nil {
		t.Fatalf("SaveDailyDigest: %v", err)
	}

	svc := NewService(st, nil, 4, nil)
	svc.SetEpisodeCenterAlpha(0.0)
	if n, err := svc.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("cold LoadIndex: n=%d err=%v", n, err)
	}
	cachePath := filepath.Join(dir, episodeVecCacheFile)
	info1, err := os.Stat(cachePath)
	if err != nil || info1.Size() == 0 {
		t.Fatalf("expected non-empty episode cache file, err=%v", err)
	}

	// Warm exact hit into a fresh Service.
	svcWarm := NewService(st, nil, 4, nil)
	svcWarm.SetEpisodeCenterAlpha(0.0)
	if n, err := svcWarm.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("warm LoadIndex: n=%d err=%v", n, err)
	}
	v1, ok := svcWarm.epIndices[ch].Vector(episodeKey(id1))
	if !ok || math.Abs(float64(v1[0]-1)) > 1e-3 {
		t.Fatalf("unexpected warm vector for id1=%d: ok=%v v=%v", id1, ok, v1)
	}
	if svcWarm.dgLoadedCnt != 1 || !svcWarm.digestIndices[ch].Has("2026-12-29") {
		t.Fatalf("expected warm daily digest loaded, got cnt=%d", svcWarm.dgLoadedCnt)
	}

	// Append 1 new episode -> incremental delta load from cache + SQLite delta -> refreshes cache.
	ep3 := &model.Episode{
		ChannelID:    ch,
		StartSeq:     21,
		EndSeq:       30,
		StartTS:      now.Add(-20 * time.Minute),
		EndTS:        now.Add(-10 * time.Minute),
		Topic:        "机票",
		Summary:      "讨论春节机票",
		Participants: []model.EpisodeParticipant{{MemberID: "u1", Role: "发起人"}},
	}
	if err := st.SaveEpisode(ctx, ep3, vec.EncodeFloat16([]float32{0, 0, 0, 1})); err != nil {
		t.Fatalf("SaveEpisode 3: %v", err)
	}
	id3 := ep3.ID
	svcDelta := NewService(st, nil, 4, nil)
	svcDelta.SetEpisodeCenterAlpha(0.0)
	if n, err := svcDelta.LoadIndex(ctx); err != nil || n != 3 {
		t.Fatalf("delta LoadIndex: n=%d err=%v", n, err)
	}
	if v3, ok := svcDelta.epIndices[ch].Vector(episodeKey(id3)); !ok || math.Abs(float64(v3[3]-1)) > 1e-3 {
		t.Fatalf("unexpected delta vector for id3=%d: ok=%v v=%v", id3, ok, v3)
	}

	// In-place embedding update bumps episode_vec_rev -> invalidates cache and reloads new vector.
	if err := st.UpdateEpisodeEmbed(ctx, id2, vec.EncodeFloat16([]float32{0, 0, 1, 0})); err != nil {
		t.Fatalf("UpdateEpisodeEmbed: %v", err)
	}
	svcRev := NewService(st, nil, 4, nil)
	svcRev.SetEpisodeCenterAlpha(0.0)
	if n, err := svcRev.LoadIndex(ctx); err != nil || n != 3 {
		t.Fatalf("rev-invalidated LoadIndex: n=%d err=%v", n, err)
	}
	if v2, ok := svcRev.epIndices[ch].Vector(episodeKey(id2)); !ok || math.Abs(float64(v2[2]-1)) > 1e-3 {
		t.Fatalf("expected updated vector for id2=%d, got ok=%v v=%v", id2, ok, v2)
	}

	// Corrupt cache file -> falls back cleanly to SQLite and rewrites valid cache.
	if err := os.WriteFile(cachePath, []byte("corrupted-bytes"), 0o644); err != nil {
		t.Fatalf("corrupt cache: %v", err)
	}
	svcCorrupt := NewService(st, nil, 4, nil)
	svcCorrupt.SetEpisodeCenterAlpha(0.0)
	if n, err := svcCorrupt.LoadIndex(ctx); err != nil || n != 3 {
		t.Fatalf("corrupt fallback LoadIndex: n=%d err=%v", n, err)
	}
	// Verify rewritten cache now passes validation directly.
	if res, ok := loadEpisodeVecCache(cachePath, 4, st.EpisodeVecRev(ctx), 3, id3, 1, now.UnixMilli()); !ok || !res.exact {
		t.Fatalf("expected rewritten cache to validate as exact hit, ok=%v res=%+v", ok, res)
	}
}
