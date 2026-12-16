package store

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"os"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestTokenizeCJKAndFTS5(t *testing.T) {
	got := TokenizeCJK("今天NVDA暴涨了大肥鱼摸鱼")
	if got == "" {
		t.Fatal("empty tokens")
	}

	st, err := Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "200")

	m1 := &model.Message{
		ChannelID:  ch1,
		SenderID:   "u1",
		SenderName: "小明",
		Parts:      []model.Part{{Kind: model.PartText, Text: "今天NVDA财报超预期，大肥鱼在摸鱼"}},
		CreatedAt:  time.Now(),
	}
	m2 := &model.Message{
		ChannelID:  ch2,
		SenderID:   "u2",
		SenderName: "小红",
		Parts:      []model.Part{{Kind: model.PartText, Text: "今天NVDA在另一个群"}},
		CreatedAt:  time.Now(),
	}
	if err := st.AppendMessage(ctx, m1); err != nil {
		t.Fatalf("AppendMessage m1: %v", err)
	}
	if err := st.AppendMessage(ctx, m2); err != nil {
		t.Fatalf("AppendMessage m2: %v", err)
	}

	// Channel isolation must prevent ch2 message from appearing in ch1 search.
	hits, err := st.SearchMessagesFTS(ctx, ch1, "NVDA 摸鱼", nil, 0, 0, 10)
	if err != nil {
		t.Fatalf("SearchMessagesFTS: %v", err)
	}
	if len(hits) != 1 || hits[0].ChannelID != ch1 {
		t.Fatalf("expected 1 channel-isolated hit in ch1, got %+v", hits)
	}

	// Verify contentless FTS5 RebuildFTS and PatchMessageParts work cleanly.
	m1.Parts = append(m1.Parts, model.Part{Kind: model.PartAudio, Transcript: "语音转写测试", ASRStatus: "ok"})
	if err := st.PatchMessageParts(ctx, m1); err != nil {
		t.Fatalf("PatchMessageParts: %v", err)
	}
	if err := st.RebuildFTS(ctx); err != nil {
		t.Fatalf("RebuildFTS: %v", err)
	}
	hits2, err := st.SearchMessagesFTS(ctx, ch1, "语音转写", nil, 0, 0, 10)
	if err != nil || len(hits2) != 1 {
		t.Fatalf("SearchMessagesFTS after Patch+Rebuild: hits=%+v err=%v", hits2, err)
	}
}

func TestBlobStoreCanonicalAndChannelMediaOwnership(t *testing.T) {
	st, err := Open(t.TempDir(), 256, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Create an opaque 400x200 image -> should resize to 256x128 and encode as deterministic JPEG.
	img := image.NewRGBA(image.Rect(0, 0, 400, 200))
	for y := 0; y < 200; y++ {
		for x := 0; x < 400; x++ {
			img.Set(x, y, color.RGBA{R: 120, G: 180, B: 220, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png encode: %v", err)
	}

	b1, err := st.Blobs().PutImage(buf.Bytes())
	if err != nil {
		t.Fatalf("PutImage 1: %v", err)
	}
	b2, err := st.Blobs().PutImage(buf.Bytes())
	if err != nil {
		t.Fatalf("PutImage 2: %v", err)
	}
	if b1.SHA256 != b2.SHA256 || b1.MimeType != "image/jpeg" || b1.Width != 256 || b1.Height != 128 {
		t.Fatalf("unexpected canonical blob: b1=%+v b2=%+v", b1, b2)
	}

	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "200")
	asset, err := st.RegisterMediaAsset(ctx, ch1, "u1", b1, time.Hour)
	if err != nil {
		t.Fatalf("RegisterMediaAsset: %v", err)
	}
	if _, err := st.GetMediaAsset(ctx, ch1, asset.MediaID); err != nil {
		t.Fatalf("expected ch1 access to succeed: %v", err)
	}
	if _, err := st.GetMediaAsset(ctx, ch2, asset.MediaID); err == nil {
		t.Fatalf("expected cross-channel media access to fail")
	}

	// Animated GIF must store canonical static image for LLM AND preserve raw GIF for send_media.
	pal := color.Palette{color.RGBA{0, 0, 0, 255}, color.RGBA{255, 0, 0, 255}}
	f1 := image.NewPaletted(image.Rect(0, 0, 8, 8), pal)
	f2 := image.NewPaletted(image.Rect(0, 0, 8, 8), pal)
	f2.SetColorIndex(1, 1, 1)
	var gifBuf bytes.Buffer
	if err := gif.EncodeAll(&gifBuf, &gif.GIF{Image: []*image.Paletted{f1, f2}, Delay: []int{10, 10}}); err != nil {
		t.Fatalf("gif encode: %v", err)
	}
	gb, err := st.Blobs().PutImage(gifBuf.Bytes())
	if err != nil {
		t.Fatalf("PutImage gif: %v", err)
	}
	rawMedia, rawMime, err := st.Blobs().ReadMediaBytes(gb.SHA256, gb.MimeType)
	if err != nil || rawMime != "image/gif" || !bytes.Equal(rawMedia, gifBuf.Bytes()) {
		t.Fatalf("expected preserved raw animated GIF, mime=%q err=%v", rawMime, err)
	}

	// EnforceMediaQuotas must evict oldest assets when channel exceeds quota.
	_, _ = st.RegisterMediaAsset(ctx, ch1, "u1", gb, time.Hour)
	evicted, err := st.EnforceMediaQuotas(ctx, 1, 1)
	if err != nil || evicted < 1 {
		t.Fatalf("expected EnforceMediaQuotas to evict assets, evicted=%d err=%v", evicted, err)
	}
}

func TestRefactoredStoreInvariants(t *testing.T) {
	st, err := Open(t.TempDir(), 256, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "101")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "102")

	// 1. BumpChannelEpoch RETURNING + EnsureChannel
	cs, err := st.EnsureChannel(ctx, ch1)
	if err != nil || cs.Epoch != 1 {
		t.Fatalf("EnsureChannel: %+v err=%v", cs, err)
	}
	ep2, err := st.BumpChannelEpoch(ctx, ch1)
	if err != nil || ep2 != 2 {
		t.Fatalf("BumpChannelEpoch: %d err=%v", ep2, err)
	}
	ep3, err := st.BumpChannelEpoch(ctx, ch2)
	if err != nil || ep3 != 2 {
		t.Fatalf("BumpChannelEpoch new ch: %d err=%v", ep3, err)
	}

	// 2. UpsertMember must not overwrite a real display name with a placeholder numeric ID.
	if err := st.UpsertMember(ctx, model.Member{ChannelID: ch1, MemberID: "12345", DisplayName: "老王", Role: "admin"}); err != nil {
		t.Fatalf("UpsertMember real: %v", err)
	}
	if err := st.UpsertMember(ctx, model.Member{ChannelID: ch1, MemberID: "12345", DisplayName: "12345", Role: "member"}); err != nil {
		t.Fatalf("UpsertMember placeholder: %v", err)
	}
	if got, err := st.GetMemberName(ctx, ch1, "12345"); err != nil || got != "老王" {
		t.Fatalf("expected display name preserved as 老王, got %q err=%v", got, err)
	}

	// 3. Multi-row streamRows non-aliasing across JSON slices & []byte blobs + RebuildFTS across all 3 FTS tables.
	epA := &model.Episode{
		ChannelID: ch1, StartSeq: 1, EndSeq: 5, StartTS: time.Now().Add(-2 * time.Hour), EndTS: time.Now().Add(-time.Hour),
		Topic: "芯片讨论", Summary: "聊了GPU", Notable: []string{"显卡", "算力"},
	}
	epB := &model.Episode{
		ChannelID: ch1, StartSeq: 6, EndSeq: 10, StartTS: time.Now().Add(-time.Hour), EndTS: time.Now(),
		Topic: "旅游计划", Summary: "打算去京都", Notable: nil,
	}
	if err := st.SaveEpisode(ctx, epA, []byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("SaveEpisode A: %v", err)
	}
	if err := st.SaveEpisode(ctx, epB, []byte{5, 6, 7, 8}); err != nil {
		t.Fatalf("SaveEpisode B: %v", err)
	}
	eps, blobs, err := st.ListEpisodes(ctx, ch1, 10)
	if err != nil || len(eps) != 2 || len(blobs) != 2 {
		t.Fatalf("ListEpisodes: len=%d blobs=%d err=%v", len(eps), len(blobs), err)
	}
	if len(eps[0].Notable) != 0 || len(eps[1].Notable) != 2 || bytes.Equal(blobs[0], blobs[1]) {
		t.Fatalf("unexpected row aliasing in ListEpisodes: eps=%+v blobs=%v", eps, blobs)
	}

	if err := st.UpsertSticker(ctx, model.Sticker{
		StickerID: "stk_1", PackID: "p1", SHA256: "aaaa1111", RelPath: "p1/a.png",
		OCRText: "摸鱼中", IntentText: "偷懒", ContentText: "小猫躺平",
	}, []byte{1, 2}, []byte{3, 4}); err != nil {
		t.Fatalf("UpsertSticker: %v", err)
	}
	if err := st.UpdateStickerStatus(ctx, "stk_1", "ready", "认真摸鱼", "打工人偷懒", "小猫躺平"); err != nil {
		t.Fatalf("UpdateStickerStatus: %v", err)
	}
	if err := st.RebuildFTS(ctx); err != nil {
		t.Fatalf("RebuildFTS: %v", err)
	}
	if hits, err := st.SearchEpisodesFTS(ctx, ch1, "算力", 5); err != nil || len(hits) != 1 || hits[0].ID != epA.ID {
		t.Fatalf("SearchEpisodesFTS after RebuildFTS: hits=%+v err=%v", hits, err)
	}
	if sids, err := st.SearchStickersFTS(ctx, "打工人", "p1", 5); err != nil || len(sids) != 1 || sids[0] != "stk_1" {
		t.Fatalf("SearchStickersFTS after RebuildFTS: sids=%+v err=%v", sids, err)
	}

	// 4. EnforceMediaQuotas: per-channel soft quota + global hard quota with identical timestamps.
	mkBlob := func(sha string, sz int64) CanonicalBlob {
		return CanonicalBlob{SHA256: sha, MimeType: "image/jpeg", Ext: ".jpg", Width: 10, Height: 10, ByteSize: sz}
	}
	a1, _ := st.RegisterMediaAsset(ctx, ch1, "u1", mkBlob("1111", 60), time.Hour)
	a2, _ := st.RegisterMediaAsset(ctx, ch1, "u1", mkBlob("2222", 60), time.Hour)
	b1, _ := st.RegisterMediaAsset(ctx, ch2, "u2", mkBlob("3333", 60), time.Hour)
	evicted, err := st.EnforceMediaQuotas(ctx, 100, 100)
	if err != nil || evicted != 2 {
		t.Fatalf("EnforceMediaQuotas expected 2 evictions (1 room + 1 global), got %d err=%v (a1=%s a2=%s b1=%s)", evicted, err, a1.MediaID, a2.MediaID, b1.MediaID)
	}

	// 5. BlobStore DataURI cache hit & O(1) Delete invalidation.
	img := image.NewRGBA(image.Rect(0, 0, 8, 8))
	var pngBuf bytes.Buffer
	_ = png.Encode(&pngBuf, img)
	cb, err := st.Blobs().PutImage(pngBuf.Bytes())
	if err != nil {
		t.Fatalf("PutImage: %v", err)
	}
	uri1, err := st.Blobs().DataURI(cb.SHA256, cb.MimeType)
	if err != nil || uri1 == "" {
		t.Fatalf("DataURI 1: %v", err)
	}
	uri2, err := st.Blobs().DataURI(cb.SHA256, cb.MimeType)
	if err != nil || uri1 != uri2 {
		t.Fatalf("DataURI cache mismatch")
	}
	if err := st.Blobs().Delete(cb.SHA256, cb.MimeType); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := st.Blobs().DataURI(cb.SHA256, cb.MimeType); err == nil {
		t.Fatalf("expected DataURI to fail after Delete invalidated cache")
	}

	// 6. PruneOrphanBlobs removes old unreferenced blobs but preserves active media_assets blobs.
	cbKeep, err := st.Blobs().PutImage(pngBuf.Bytes())
	if err != nil {
		t.Fatalf("PutImage keep: %v", err)
	}
	_, _ = st.RegisterMediaAsset(ctx, ch1, "u1", cbKeep, time.Hour)

	img2 := image.NewRGBA(image.Rect(0, 0, 8, 8))
	img2.Set(0, 0, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	var pngBuf2 bytes.Buffer
	_ = png.Encode(&pngBuf2, img2)
	cbOrphan, err := st.Blobs().PutImage(pngBuf2.Bytes())
	if err != nil {
		t.Fatalf("PutImage orphan: %v", err)
	}
	oldTS := time.Now().Add(-72 * time.Hour)
	_ = os.Chtimes(cbKeep.Path, oldTS, oldTS)
	_ = os.Chtimes(cbOrphan.Path, oldTS, oldTS)

	removed, err := st.PruneOrphanBlobs(ctx, 48*time.Hour)
	if err != nil || removed != 1 {
		t.Fatalf("PruneOrphanBlobs expected 1 removed, got %d err=%v", removed, err)
	}
	if _, err := os.Stat(cbKeep.Path); err != nil {
		t.Fatalf("expected referenced blob to survive PruneOrphanBlobs: %v", err)
	}
	if _, err := os.Stat(cbOrphan.Path); !os.IsNotExist(err) {
		t.Fatalf("expected orphan blob to be deleted, stat err=%v", err)
	}

	// 7. UpsertLore protects high-confidence meaning from low-confidence overwrite, and PruneLoreByTerms deletes stop terms.
	for i := 0; i < 3; i++ {
		_ = st.UpsertLore(ctx, model.LoreEntry{ChannelID: ch1, Term: "狗子", Meaning: "指代Google", Confidence: 0.45})
	}
	_ = st.UpsertLore(ctx, model.LoreEntry{ChannelID: ch1, Term: "狗子", Meaning: "错误误抽", Confidence: 0.45})
	_ = st.UpsertLore(ctx, model.LoreEntry{ChannelID: ch1, Term: "老师", Meaning: "泛用词", Confidence: 0.80})
	if n, err := st.PruneLoreByTerms(ctx, []string{"老师"}); err != nil || n != 1 {
		t.Fatalf("PruneLoreByTerms expected 1 deleted, got %d err=%v", n, err)
	}
	lores, err := st.ListLore(ctx, ch1, 10)
	if err != nil || len(lores) != 1 || lores[0].Meaning != "指代Google" {
		t.Fatalf("expected high-confidence lore meaning preserved and stop term pruned, got %+v err=%v", lores, err)
	}

	// 8. PruneHistoricalDataWithRetention trims old messages_fts rows while keeping raw L0 messages intact.
	oldMsg := &model.Message{
		ChannelID: ch1, SenderID: "u9", SenderName: "OldUser",
		Parts:     []model.Part{{Kind: model.PartText, Text: "百年陈酿测试词条"}},
		CreatedAt: time.Now().AddDate(0, 0, -400),
	}
	if err := st.AppendMessage(ctx, oldMsg); err != nil {
		t.Fatalf("AppendMessage old: %v", err)
	}
	if _, err := st.PruneHistoricalDataWithRetention(ctx, time.Now(), 365); err != nil {
		t.Fatalf("PruneHistoricalDataWithRetention: %v", err)
	}
	if hits, err := st.SearchMessagesFTS(ctx, ch1, "百年陈酿", nil, 0, 0, 5); err != nil || len(hits) != 0 {
		t.Fatalf("expected old messages_fts row trimmed, got hits=%+v err=%v", hits, err)
	}
	if raw, err := st.MessagesInSeqRange(ctx, ch1, oldMsg.Seq, oldMsg.Seq, 5); err != nil || len(raw) != 1 {
		t.Fatalf("expected raw L0 message preserved after FTS trim, got %+v err=%v", raw, err)
	}
}
