package sticker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/vec"
)

func TestStickerHybridSearchAndAntiRepeatDecay(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	s1 := model.Sticker{
		StickerID:   "stk_1",
		PackID:      "default",
		SHA256:      "aaa1",
		RelPath:     "1.png",
		Status:      "ready",
		OCRText:     "无语",
		IntentText:  "无语 摊手 敷衍",
		ContentText: "鱼 摊手",
	}
	s2 := model.Sticker{
		StickerID:   "stk_2",
		PackID:      "default",
		SHA256:      "aaa2",
		RelPath:     "2.png",
		Status:      "ready",
		OCRText:     "无语",
		IntentText:  "无语 白眼 嫌弃",
		ContentText: "鱼 翻白眼",
	}
	_ = st.UpsertSticker(ctx, s1, vec.EncodeFloat16([]float32{1, 0, 0, 0}), vec.EncodeFloat16([]float32{1, 0, 0, 0}))
	_ = st.UpsertSticker(ctx, s2, vec.EncodeFloat16([]float32{0, 1, 0, 0}), vec.EncodeFloat16([]float32{0, 1, 0, 0}))

	eng := NewEngine(st, nil, config.StickerConfig{
		Enabled:              true,
		DocCenteringAlpha:    0.7,
		ReactionIntentWeight: 0.75,
		ExplicitIntentWeight: 0.25,
		RecentWindow:         30,
		MMRLambda:            0.7,
	}, 4, nil)
	if n, err := eng.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("LoadIndex: n=%d err=%v", n, err)
	}

	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	// Record stk_1 as just used -> stk_2 should overtake stk_1 via anti-repeat decay!
	_ = st.RecordStickerUse(ctx, ch, "stk_1")

	hits, err := eng.Search(ctx, SearchOptions{ChannelID: ch, Query: "无语", TopK: 2})
	if err != nil || len(hits) != 2 {
		t.Fatalf("Search: hits=%+v err=%v", hits, err)
	}
	if hits[0].Sticker.StickerID != "stk_2" {
		t.Fatalf("expected stk_2 to rank ahead of recently-used stk_1, got %+v", hits)
	}
	if hits[1].DecayFactor >= 0.5 {
		t.Fatalf("expected strong decay penalty on recently-used stk_1, got %v", hits[1].DecayFactor)
	}
}

func TestStickerPackFilterNoRWMutexDeadlock(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": []float32{1, 0, 0, 0}}},
		})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	_ = st.UpsertSticker(ctx, model.Sticker{
		StickerID: "stk_p1", PackID: "packA", SHA256: "h1", RelPath: "1.png", Status: "ready", IntentText: "ok",
	}, vec.EncodeFloat16([]float32{1, 0, 0, 0}), vec.EncodeFloat16([]float32{1, 0, 0, 0}))

	hub := infer.NewHub(config.ModelsConfig{
		Embed: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "e", Dim: 4, TimeoutSec: 5},
	})
	cfg := config.StickerConfig{Enabled: true, DocCenteringAlpha: 0.7, ReactionIntentWeight: 0.75, ExplicitIntentWeight: 0.25, RecentWindow: 30, MMRLambda: 0.7}
	eng := NewEngine(st, hub, cfg, 4, nil)
	_, _ = eng.LoadIndex(ctx)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _ = eng.Search(ctx, SearchOptions{Query: "ok", PackID: "packA", TopK: 5})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			eng.UpdateConfig(cfg)
		}
	}()
	wg.Wait()
}

func TestHasSolidLexicalStickerMatchDegradedGuard(t *testing.T) {
	sleepy := model.Sticker{
		StickerID:   "stk_sleep",
		IntentText:  "用于困倦、睡觉、准备休息、工作时小睡",
		ContentText: "一只小猪呼呼大睡",
	}
	working := model.Sticker{
		StickerID:   "stk_work",
		IntentText:  "用于认真干活、敲键盘、准备维权打官司",
		ContentText: "认真敲键盘工作",
	}
	if hasSolidLexicalStickerMatch("准备干活", sleepy) {
		t.Fatal("expected single incidental bigram '准备' not to match sleepy sticker in degraded FTS5 mode")
	}
	if !hasSolidLexicalStickerMatch("准备干活", working) {
		t.Fatal("expected genuine multi-bigram overlap to match working sticker in degraded mode")
	}
	// Mood-synonym bucket fallback: "歪头懵逼" should match a "满头问号" sticker when embed/rerank are offline.
	confused := model.Sticker{StickerID: "stk_q", IntentText: "用于疑惑、满头问号、看不懂", ContentText: "小猫头上飘着问号"}
	if !hasSolidLexicalStickerMatch("歪头懵逼", confused) {
		t.Fatal("expected mood-synonym bucket match for 歪头懵逼 -> 问号 sticker")
	}
	if expanded := expandStickerMoodSynonyms("歪头懵"); expanded == "" {
		t.Fatal("expected non-empty mood synonym expansion for 歪头懵")
	}
}

func TestMoodClusterAntiRepeatDecay(t *testing.T) {
	idx := vec.NewFlatF16Index(4, 0)
	idx.Upsert("recent_eye_roll", []float32{1, 0, 0, 0})
	idx.Upsert("cand_same_mood", []float32{0.98, 0.2, 0, 0})
	idx.Upsert("cand_happy", []float32{0, 1, 0, 0})

	cands := []SearchHit{
		{Sticker: model.Sticker{StickerID: "cand_same_mood"}, FinalScore: 1.0, DecayFactor: 1.0},
		{Sticker: model.Sticker{StickerID: "cand_happy"}, FinalScore: 1.0, DecayFactor: 1.0},
	}
	applyMoodClusterDecayFromIndex(idx, nil, cands, []string{"cand_same_mood", "cand_happy"}, []string{"recent_eye_roll"})
	if cands[0].FinalScore >= 0.85 {
		t.Fatalf("expected same-mood cluster candidate to be decayed, got score=%.3f", cands[0].FinalScore)
	}
	if cands[1].FinalScore != 1.0 {
		t.Fatalf("expected distinct-mood candidate untouched, got score=%.3f", cands[1].FinalScore)
	}
}

func TestComedyVarietyAdjustments(t *testing.T) {
	eng := NewEngine(nil, nil, config.StickerConfig{}, 4, nil)
	eng.stickers = map[string]model.Sticker{
		"recent_roll": {StickerID: "recent_roll", IntentText: "翻白眼 无语 嫌弃"},
		"cand_roll":   {StickerID: "cand_roll", IntentText: "翻白眼 死鱼眼 嫌弃"},
		"cand_meme":   {StickerID: "cand_meme", IntentText: "吃瓜 看戏", OCRText: "还有这种好事"},
	}
	cands := []SearchHit{
		{Sticker: eng.stickers["cand_roll"], FinalScore: 1.0, DecayFactor: 1.0},
		{Sticker: eng.stickers["cand_meme"], FinalScore: 1.0, DecayFactor: 1.0},
	}
	eng.applyComedyVarietyAdjustments(cands, []string{"recent_roll"})
	if cands[0].FinalScore >= 0.9 {
		t.Fatalf("expected dismissive sticker damped after recent eye-roll, got %.3f", cands[0].FinalScore)
	}
	if cands[1].FinalScore <= 1.05 {
		t.Fatalf("expected concise OCR text meme boosted, got %.3f", cands[1].FinalScore)
	}
}

func TestStickerPathPreventsTraversal(t *testing.T) {
	base := t.TempDir()
	packDir := filepath.Join(base, "pack")
	if err := os.MkdirAll(filepath.Join(packDir, "default"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	inside := filepath.Join(packDir, "default", "ok.png")
	outside := filepath.Join(base, "secret.png")
	_ = os.WriteFile(inside, []byte("ok-img"), 0o644)
	_ = os.WriteFile(outside, []byte("secret-img"), 0o644)

	eng := NewEngine(nil, nil, config.StickerConfig{PackDir: packDir}, 4, nil)
	if got, err := eng.ReadStickerFile(model.Sticker{RelPath: "default/ok.png"}); err != nil || string(got) != "ok-img" {
		t.Fatalf("expected valid relative sticker readable, got %q err=%v", string(got), err)
	}
	for _, bad := range []string{outside, "../secret.png", "default/../../secret.png", "."} {
		if _, err := eng.ReadStickerFile(model.Sticker{RelPath: bad}); err == nil {
			t.Fatalf("expected out-of-bounds sticker path %q rejected, got nil", bad)
		}
	}
}

func TestStickerRerankCapsCandidatesToTen(t *testing.T) {
	var seenDocs int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		docs, _ := body["documents"].([]any)
		seenDocs = len(docs)
		results := make([]map[string]any, len(docs))
		for i := range docs {
			results[i] = map[string]any{"index": i, "relevance_score": 0.9 - float64(i)*0.01}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	for i := range 18 {
		id := "stk_" + string(rune('a'+i))
		_ = st.UpsertSticker(ctx, model.Sticker{
			StickerID: id, PackID: "default", SHA256: id + "sha", RelPath: id + ".png",
			Status: "ready", IntentText: "无语 吃瓜 笑死", ContentText: "猫猫 无语",
		}, vec.EncodeFloat16([]float32{1, 0, 0, 0}), vec.EncodeFloat16([]float32{1, 0, 0, 0}))
	}
	hub := infer.NewHub(config.ModelsConfig{
		Rerank: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "r", MaxBatch: 32, TimeoutSec: 5},
	})
	eng := NewEngine(st, hub, config.StickerConfig{Enabled: true, ReactionIntentWeight: 0.75, ExplicitIntentWeight: 0.25, RecentWindow: 30, MMRLambda: 0.7}, 4, nil)
	if _, err := eng.LoadIndex(ctx); err != nil {
		t.Fatalf("LoadIndex: %v", err)
	}
	hits, err := eng.Search(ctx, SearchOptions{Query: "无语", TopK: 3})
	if err != nil || len(hits) == 0 {
		t.Fatalf("Search failed: hits=%d err=%v", len(hits), err)
	}
	if seenDocs != 10 {
		t.Fatalf("expected Rerank candidate pool capped at 10, got %d", seenDocs)
	}
}
