package sticker

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/vec"
)

func TestStickerVecCacheRoundTripInvalidationAndCorruption(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	s1 := model.Sticker{
		StickerID:   "stk_a",
		PackID:      "default",
		SHA256:      "sha_a",
		RelPath:     "a.png",
		Status:      "ready",
		OCRText:     "收到",
		IntentText:  "收到 好的",
		ContentText: "蓝鱼点赞",
	}
	s2 := model.Sticker{
		StickerID:   "stk_b",
		PackID:      "default",
		SHA256:      "sha_b",
		RelPath:     "b.png",
		Status:      "ready",
		OCRText:     "疑惑",
		IntentText:  "疑惑 问号",
		ContentText: "蓝鱼歪头",
	}
	if err := st.UpsertSticker(ctx, s1, vec.EncodeFloat16([]float32{1, 0, 0, 0}), vec.EncodeFloat16([]float32{0, 1, 0, 0})); err != nil {
		t.Fatalf("UpsertSticker s1: %v", err)
	}
	if err := st.UpsertSticker(ctx, s2, vec.EncodeFloat16([]float32{0, 0, 1, 0}), vec.EncodeFloat16([]float32{0, 0, 0, 1})); err != nil {
		t.Fatalf("UpsertSticker s2: %v", err)
	}

	cfg := config.StickerConfig{Enabled: true, DocCenteringAlpha: 0.0}
	eng1 := NewEngine(st, nil, cfg, 4, nil)
	if n, err := eng1.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("cold LoadIndex: n=%d err=%v", n, err)
	}
	cachePath := filepath.Join(dir, stickerVecCacheFile)
	if info, err := os.Stat(cachePath); err != nil || info.Size() == 0 {
		t.Fatalf("expected non-empty sticker cache file, err=%v", err)
	}

	// Warm hit into fresh Engine.
	eng2 := NewEngine(st, nil, cfg, 4, nil)
	if n, err := eng2.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("warm LoadIndex: n=%d err=%v", n, err)
	}
	if v, ok := eng2.idxs[0].Vector("stk_a"); !ok || math.Abs(float64(v[0]-1)) > 1e-3 {
		t.Fatalf("unexpected warm intent vec for stk_a: ok=%v v=%v", ok, v)
	}
	if eng2.stickers["stk_b"].IntentText != "疑惑 问号" {
		t.Fatalf("unexpected warm sticker meta: %+v", eng2.stickers["stk_b"])
	}

	// In-place vector update bumps sticker_vec_rev -> invalidates cache cleanly.
	if err := st.UpdateStickerVectors(ctx, "stk_a", vec.EncodeFloat16([]float32{0, 0, 0, 1}), vec.EncodeFloat16([]float32{1, 0, 0, 0})); err != nil {
		t.Fatalf("UpdateStickerVectors: %v", err)
	}
	eng3 := NewEngine(st, nil, cfg, 4, nil)
	if n, err := eng3.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("rev-invalidated LoadIndex: n=%d err=%v", n, err)
	}
	if v, ok := eng3.idxs[0].Vector("stk_a"); !ok || math.Abs(float64(v[3]-1)) > 1e-3 {
		t.Fatalf("expected updated vec for stk_a after rev bump, got ok=%v v=%v", ok, v)
	}

	// Corrupt cache file -> falls back cleanly to SQLite and rewrites valid cache.
	if err := os.WriteFile(cachePath, []byte("bad"), 0o644); err != nil {
		t.Fatalf("corrupt cache: %v", err)
	}
	eng4 := NewEngine(st, nil, cfg, 4, nil)
	if n, err := eng4.LoadIndex(ctx); err != nil || n != 2 {
		t.Fatalf("corrupt fallback LoadIndex: n=%d err=%v", n, err)
	}
	cnt, maxC, sumR, rev, err := st.StickerIndexStats(ctx)
	if err != nil {
		t.Fatalf("StickerIndexStats: %v", err)
	}
	if _, _, ok := loadStickerVecCache(cachePath, 4, cnt, maxC, sumR, rev, 0); !ok {
		t.Fatalf("expected rewritten sticker cache to validate cleanly")
	}
}
