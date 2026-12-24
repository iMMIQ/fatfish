package frame

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

// TestKVCacheInvariants is a mandatory CI guard from SPEC 6.2.
// Simulates 10 multi-turn interactions with images, tool calls, mid-segment new members,
// and verifies tools, msg[0], msg[1] (Segment-Pinned Snapshot), and all FrozenFrame[0..i-1]
// remain 100% bit-for-bit identical across turns.
func TestKVCacheInvariants(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer st.Close()

	cfg := config.FrameConfig{
		InputTokenBudget:   32768,
		TrimHighWater:      0.80,
		TrimLowWater:       0.50,
		SegmentIdleMinutes: 30,
		SummaryTokenBudget: 512,
		PinnedSnapshotBudgets: config.PinnedSnapshotBudgets{
			Lore:     120,
			Notes:    140,
			Profiles: 220,
		},
		MaxImagesPerRequest: 6,
		ImageTokenReserve:   1600,
	}
	builder := NewBuilder(st, cfg)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "55555")

	// Prepare one canonical test image.
	img := image.NewRGBA(image.Rect(0, 0, 64, 64))
	for y := 0; y < 64; y++ {
		for x := 0; x < 64; x++ {
			img.Set(x, y, color.RGBA{R: uint8(x * 3), G: 100, B: 200, A: 255})
		}
	}
	var imgBuf bytes.Buffer
	_ = png.Encode(&imgBuf, img)
	blob, err := st.Blobs().PutImage(imgBuf.Bytes())
	if err != nil {
		t.Fatalf("PutImage: %v", err)
	}
	asset, err := st.RegisterMediaAsset(ctx, ch, "u1", blob, time.Hour)
	if err != nil {
		t.Fatalf("RegisterMediaAsset: %v", err)
	}

	persona := "You are fatfish test persona."
	scopeHash := ScopeHash("persona_hash_v1", "tools_hash_frozen_v1", "test-model")

	// Frozen initial snapshot returned on segment creation.
	snapshotCalls := 0
	seg, _, err := builder.EnsureActiveSegment(ctx, ch, 1, scopeHash, func(context.Context) (SnapshotInput, error) {
		snapshotCalls++
		return SnapshotInput{
			Lore:        []model.LoreEntry{{Term: "摸鱼", Meaning: "slacking playfully"}},
			PinnedNotes: []model.Note{{Key: "rule", Content: "no spoilers"}},
			MemberCards: []string{"u1(Alice): engineer"},
		}, nil
	})
	if err != nil {
		t.Fatalf("EnsureActiveSegment: %v", err)
	}

	var prevSerialized [][]byte
	for turn := 1; turn <= 10; turn++ {
		// Even if DB notes/lore change mid-segment, EnsureActiveSegment MUST keep the same pinned snapshot.
		_ = st.SaveNote(ctx, model.Note{ChannelID: ch, Key: fmt.Sprintf("k%d", turn), Content: "mid-segment mutation", AuthorID: "u1", Pinned: true}, 50)

		seg2, _, err := builder.EnsureActiveSegment(ctx, ch, 1, scopeHash, func(context.Context) (SnapshotInput, error) {
			snapshotCalls++
			return SnapshotInput{PinnedNotes: []model.Note{{Key: "mutated", Content: "MUST NOT APPEAR"}}}, nil
		})
		if err != nil {
			t.Fatalf("turn %d EnsureActiveSegment: %v", turn, err)
		}
		if seg2.ID != seg.ID {
			t.Fatalf("turn %d unexpectedly rotated segment", turn)
		}

		// Turn 3 includes an image; turn 5 includes a mid-segment new member delta.
		var parts []model.Part
		parts = append(parts, model.Part{Kind: model.PartText, Text: fmt.Sprintf("turn %d hello", turn)})
		if turn == 3 {
			parts = append(parts, model.Part{Kind: model.PartImage, MediaID: asset.MediaID, SHA256: asset.SHA256, MimeType: asset.MimeType})
		}
		var delta []string
		if turn == 5 {
			delta = []string{"u2(Bob): likes coffee"}
		}

		userPayload := FormatUserTurn([]model.Message{{
			ChannelID:  ch,
			SenderID:   "u1",
			SenderName: "Alice",
			Parts:      parts,
			CreatedAt:  time.Unix(1760000000+int64(turn*60), 0),
		}}, time.UTC, delta)

		msgs, _, _, _, err := builder.Assemble(ctx, seg2, persona, &userPayload, "primary|test|m")
		if err != nil {
			t.Fatalf("turn %d Assemble: %v", turn, err)
		}

		// Assert EVERY message from previous turn prefix [0..len(prevSerialized)-1] is 100% bit-for-bit identical!
		for i := 0; i < len(prevSerialized); i++ {
			curBytes, _ := json.Marshal(msgs[i])
			if !bytes.Equal(curBytes, prevSerialized[i]) {
				t.Fatalf("KV prefix drift at turn %d msg[%d]!\nprev=%s\ncurr=%s", turn, i, string(prevSerialized[i]), string(curBytes))
			}
		}

		// Freeze this turn's user + optional tool call + assistant frames.
		toFreeze := []StoredFramePayload{userPayload}
		if turn == 4 {
			toFreeze = append(toFreeze,
				StoredFramePayload{
					Role: "assistant",
					ToolCalls: []infer.ToolCall{{
						ID:   "call_1",
						Type: "function",
						Function: infer.ToolCallFunction{
							Name:      "recall",
							Arguments: `{"mode":"recent"}`,
						},
					}},
				},
				StoredFramePayload{
					Role:       "tool",
					ToolCallID: "call_1",
					Name:       "recall",
					Text:       "recent history ok",
				},
			)
		}
		toFreeze = append(toFreeze, StoredFramePayload{
			Role: "assistant",
			Text: fmt.Sprintf("reply %d", turn),
		})

		if err := builder.AppendFrozenFrames(ctx, seg2, toFreeze...); err != nil {
			t.Fatalf("turn %d AppendFrozenFrames: %v", turn, err)
		}

		// Snapshot the now-frozen messages [0..end] to compare against turn+1.
		frozenMsgs, _, _, _, err := builder.Assemble(ctx, seg2, persona, nil, "primary|test|m")
		if err != nil {
			t.Fatalf("turn %d Assemble frozen: %v", turn, err)
		}
		prevSerialized = make([][]byte, len(frozenMsgs))
		for i, fm := range frozenMsgs {
			prevSerialized[i], _ = json.Marshal(fm)
		}
	}

	if snapshotCalls != 1 {
		t.Fatalf("expected Segment-Pinned Snapshot to build exactly ONCE, got %d", snapshotCalls)
	}
}

func TestKVCacheMultiImageTrimAndCalibratorNoCompounding(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer st.Close()

	cfg := config.FrameConfig{
		InputTokenBudget:    32768,
		TrimHighWater:       0.80,
		TrimLowWater:        0.50,
		SegmentIdleMinutes:  30,
		SummaryTokenBudget:  512,
		MaxImagesPerRequest: 6,
		ImageTokenReserve:   1600,
	}
	builder := NewBuilder(st, cfg)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "77777")

	img := image.NewRGBA(image.Rect(0, 0, 32, 32))
	var imgBuf bytes.Buffer
	_ = png.Encode(&imgBuf, img)
	blob, err := st.Blobs().PutImage(imgBuf.Bytes())
	if err != nil {
		t.Fatalf("PutImage: %v", err)
	}
	asset, err := st.RegisterMediaAsset(ctx, ch, "u1", blob, time.Hour)
	if err != nil {
		t.Fatalf("RegisterMediaAsset: %v", err)
	}

	seg, _, err := builder.EnsureActiveSegment(ctx, ch, 1, ScopeHash("p", "t", "m"), nil)
	if err != nil {
		t.Fatalf("EnsureActiveSegment: %v", err)
	}

	// Add 7 turns each with 1 image -> turn 7 must batch-trim oldest complete turns
	// rather than mutating surviving FrozenFrames into text-only!
	for turn := 1; turn <= 7; turn++ {
		up := FormatUserTurn([]model.Message{{
			ChannelID:  ch,
			SenderID:   "u1",
			SenderName: "Alice",
			Parts: []model.Part{
				{Kind: model.PartText, Text: fmt.Sprintf("img turn %d", turn)},
				{Kind: model.PartImage, MediaID: asset.MediaID, SHA256: asset.SHA256, MimeType: asset.MimeType},
			},
			CreatedAt: time.Unix(1760000000+int64(turn*60), 0),
		}}, time.UTC, nil)

		msgs, _, _, imgCount, err := builder.Assemble(ctx, seg, "persona", &up, "primary|t|m")
		if err != nil {
			t.Fatalf("turn %d Assemble: %v", turn, err)
		}
		if imgCount > cfg.MaxImagesPerRequest {
			t.Fatalf("turn %d exceeded max images: got %d > %d", turn, imgCount, cfg.MaxImagesPerRequest)
		}
		// Every surviving user frame [4..] (after system, shared cache anchor, and PinnedSnapshot)
		// must still carry its multimodal ContentPart slice intact!
		for i := 4; i < len(msgs); i++ {
			if msgs[i].Role == "user" {
				if _, ok := msgs[i].Content.([]infer.ContentPart); !ok {
					t.Fatalf("turn %d msg[%d] mutated from multimodal to plain text!", turn, i)
				}
			}
		}
		if err := builder.AppendFrozenFrames(ctx, seg, up, StoredFramePayload{Role: "assistant", Text: "ok"}); err != nil {
			t.Fatalf("AppendFrozenFrames: %v", err)
		}
	}

	// Verify calibrator does not compound multiplier and adjusts image reserve strictly upward.
	for i := 0; i < 5; i++ {
		builder.RecordCalibratorSample(ctx, "primary|t|m", 1000, 1000, 0)
	}
	mult, imgRes := builder.CalibratedBudget(ctx, "primary|t|m")
	if mult < 1.19 || mult > 1.21 {
		t.Fatalf("expected stable 1.20x multiplier for 1:1 text ratio, got %v", mult)
	}
	if imgRes != 1600 {
		t.Fatalf("expected baseline 1600 image reserve, got %d", imgRes)
	}
	// Record multimodal sample consuming 3000 tokens for 1 image -> imgReserve must adjust upward!
	builder.RecordCalibratorSample(ctx, "primary|t|m", 1000, 4000, 1)
	_, imgRes2 := builder.CalibratedBudget(ctx, "primary|t|m")
	if imgRes2 <= 1600 {
		t.Fatalf("expected image reserve to adjust upward from 1600, got %d", imgRes2)
	}

	// Verify p75 calibration resists a single extreme outlier instead of pinning to the ceiling.
	outlierModel := "primary|t|outlier"
	for i := 0; i < 4; i++ {
		builder.RecordCalibratorSample(ctx, outlierModel, 1000, 1000, 0)
	}
	for i := 0; i < 7; i++ {
		builder.RecordCalibratorSample(ctx, outlierModel, 1000, 2600, 1) // ~1760 implied
	}
	builder.RecordCalibratorSample(ctx, outlierModel, 1000, 9000, 1) // single huge outlier (~8800 implied)
	_, imgResOutlier := builder.CalibratedBudget(ctx, outlierModel)
	if imgResOutlier >= 4000 {
		t.Fatalf("expected p75 image reserve to resist single extreme outlier, got %d", imgResOutlier)
	}

	// Verify balanced calibrator preserves text-only samples even after heavy multimodal traffic.
	balModel := "primary|t|balanced"
	for i := 0; i < 4; i++ {
		builder.RecordCalibratorSample(ctx, balModel, 1000, 1500, 0) // 1.5x text ratio -> ~1.80 mult
	}
	for i := 0; i < 140; i++ {
		builder.RecordCalibratorSample(ctx, balModel, 1000, 2600, 1)
	}
	balMult, _ := builder.CalibratedBudget(ctx, balModel)
	if balMult < 1.75 || balMult > 1.85 {
		t.Fatalf("expected preserved text multiplier ~1.80 despite 140 multimodal samples, got %v", balMult)
	}

	// Verify high-sample calibration tightens text margin to ~1.08x and allows imgReserve to calibrate downward (floor 600).
	tightModel := "primary|t|tight"
	for i := 0; i < 12; i++ {
		builder.RecordCalibratorSample(ctx, tightModel, 1000, 1040, 0) // 1.04 ratio -> ~1.123x
	}
	for i := 0; i < 10; i++ {
		builder.RecordCalibratorSample(ctx, tightModel, 1000, 1840, 1) // ~800 extra -> ~880 implied
	}
	tightMult, tightImgRes := builder.CalibratedBudget(ctx, tightModel)
	if tightMult < 1.11 || tightMult > 1.14 {
		t.Fatalf("expected tightened ~1.123x multiplier with >=10 samples, got %v", tightMult)
	}
	if tightImgRes < 850 || tightImgRes > 950 {
		t.Fatalf("expected downward calibrated image reserve ~880 with >=8 samples, got %d", tightImgRes)
	}

	// Verify FormatUserTurnWithLimits skips stale (>5m) background images and prefers newest recent one.
	tNow := time.Unix(1760003600, 0)
	turnP := FormatUserTurnWithLimits([]model.Message{
		{
			ChannelID: ch, PlatformMsgID: "old", SenderID: "u1", SenderName: "A",
			Parts:     []model.Part{{Kind: model.PartImage, MediaID: "m_old", SHA256: "sha_old", MimeType: "image/jpeg"}},
			CreatedAt: tNow.Add(-20 * time.Minute),
		},
		{
			ChannelID: ch, PlatformMsgID: "recent1", SenderID: "u2", SenderName: "B",
			Parts:     []model.Part{{Kind: model.PartImage, MediaID: "m_r1", SHA256: "sha_r1", MimeType: "image/jpeg"}},
			CreatedAt: tNow.Add(-3 * time.Minute),
		},
		{
			ChannelID: ch, PlatformMsgID: "recent2", SenderID: "u3", SenderName: "C",
			Parts:     []model.Part{{Kind: model.PartImage, MediaID: "m_r2", SHA256: "sha_r2", MimeType: "image/jpeg"}},
			CreatedAt: tNow.Add(-1 * time.Minute),
		},
		{
			ChannelID: ch, PlatformMsgID: "trig", SenderID: "u4", SenderName: "D",
			Parts:     []model.Part{{Kind: model.PartText, Text: "hi"}},
			CreatedAt: tNow,
		},
	}, time.UTC, nil, "trig", 1, 10)
	if len(turnP.Images) != 1 || turnP.Images[0].MediaID != "m_r2" {
		t.Fatalf("expected newest recent background image m_r2, got %+v", turnP.Images)
	}

	// Visual cue ("评价一下照片") from same sender must recover photos sent 17m ago (up to 3 images).
	turnVis := FormatUserTurnWithLimits([]model.Message{
		{
			ChannelID: ch, PlatformMsgID: "p1", SenderID: "u1", SenderName: "A",
			Parts:     []model.Part{{Kind: model.PartImage, MediaID: "m_p1", SHA256: "sha_p1", MimeType: "image/jpeg"}},
			CreatedAt: tNow.Add(-17 * time.Minute),
		},
		{
			ChannelID: ch, PlatformMsgID: "p2", SenderID: "u1", SenderName: "A",
			Parts:     []model.Part{{Kind: model.PartImage, MediaID: "m_p2", SHA256: "sha_p2", MimeType: "image/jpeg"}},
			CreatedAt: tNow.Add(-17 * time.Minute),
		},
		{
			ChannelID: ch, PlatformMsgID: "trig_vis", SenderID: "u1", SenderName: "A", MentionedBot: true,
			Parts:     []model.Part{{Kind: model.PartText, Text: "评价一下照片"}},
			CreatedAt: tNow,
		},
	}, time.UTC, nil, "trig_vis", 1, 10)
	if len(turnVis.Images) != 2 {
		t.Fatalf("expected both 17m-old same-sender photos attached on visual cue, got %+v", turnVis.Images)
	}

	// Line-boundary snapshot truncation must drop whole lines rather than chopping mid-entry.
	lines := strings.Join([]string{
		"- Alice(10001): 熟人常客 | 互动风格: 直率吐槽 | 梗: 一条完整成员信息",
		"- Bob(10002): 活跃群友 | 互动风格: 温和冷静 | 梗: 第二条会被整行丢弃而不是半截截断",
	}, "\n")
	clipped := truncateLinesToTokens(lines, 35)
	if strings.Contains(clipped, "Bob") || strings.HasSuffix(clipped, "...") {
		t.Fatalf("expected clean line-boundary drop without mid-entry ellipsis, got %q", clipped)
	}

	// BuildPinnedSnapshot must preserve caller priority order (trigger sender first) instead of alphabetical sort.
	tightCfg := config.FrameConfig{}
	tightCfg.PinnedSnapshotBudgets.Profiles = 45
	pb := NewBuilder(nil, tightCfg)
	snap := pb.BuildPinnedSnapshot(SnapshotInput{
		ChannelVibe: "本群人类画风：极短句(中位6字)、几乎不用逗号(3%)；贴近本群短平快节奏。",
		MemberCards: []string{
			"- 张三(10009): 熟人常客 | 常驻杭州; 从事后端开发",
			"- AAA路人(10001): 熟人常客 | 互动风格: 话多爱分享 | 一大段背景信息用于测试预算截断优先级",
		},
	})
	if !strings.Contains(snap, "[Channel Vibe]") || !strings.Contains(snap, "极短句(中位6字)") {
		t.Fatalf("expected [Channel Vibe] section in PinnedSnapshot, got %q", snap)
	}
	if !strings.Contains(snap, "张三(10009)") || strings.Contains(snap, "AAA路人") {
		t.Fatalf("expected trigger sender 张三 preserved over alphabetical AAA路人 under tight budget, got %q", snap)
	}
}

func TestSharedCacheAnchorIdenticalAcrossChannels(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer st.Close()
	builder := NewBuilder(st, config.FrameConfig{InputTokenBudget: 32768, SegmentIdleMinutes: 30})
	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "10001")
	ch2 := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "20002")
	seg1, _, err := builder.EnsureActiveSegment(ctx, ch1, 1, "scope-v1", func(context.Context) (SnapshotInput, error) {
		return SnapshotInput{SessionTime: "T1", MemberCards: []string{"u1(Alice): group A"}}, nil
	})
	if err != nil {
		t.Fatalf("seg1: %v", err)
	}
	seg2, _, err := builder.EnsureActiveSegment(ctx, ch2, 1, "scope-v1", func(context.Context) (SnapshotInput, error) {
		return SnapshotInput{SessionTime: "T2", MemberCards: []string{"u2(Bob): group B"}}, nil
	})
	if err != nil {
		t.Fatalf("seg2: %v", err)
	}
	up := StoredFramePayload{Role: "user", Text: "hello"}
	m1, _, _, _, err := builder.Assemble(ctx, seg1, "shared persona", &up, "primary|g|m")
	if err != nil {
		t.Fatalf("Assemble ch1: %v", err)
	}
	m2, _, _, _, err := builder.Assemble(ctx, seg2, "shared persona", &up, "primary|g|m")
	if err != nil {
		t.Fatalf("Assemble ch2: %v", err)
	}
	if len(m1) != 5 || len(m2) != 5 {
		t.Fatalf("expected 5 messages [sys, anchor_u, anchor_a, snap, cur], got %d and %d", len(m1), len(m2))
	}
	b1, _ := json.Marshal(m1[:3])
	b2, _ := json.Marshal(m2[:3])
	if !bytes.Equal(b1, b2) {
		t.Fatalf("expected [msg 0..2] (system + shared anchor) bit-for-bit identical across channels!\nch1=%s\nch2=%s", b1, b2)
	}
	if m1[1].Role != "user" || m1[1].Content != SharedCacheAnchorUser || m1[2].Role != "assistant" || m1[2].Content != SharedCacheAnchorAssistant {
		t.Fatalf("unexpected shared anchor messages: %+v %+v", m1[1], m1[2])
	}
	if m1[3].Content == m2[3].Content {
		t.Fatalf("expected distinct channel PinnedSnapshots at msg[3]")
	}
}

func TestSoftScopeMigrationPreservesHistoryUnlessToolRemoved(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer st.Close()
	builder := NewBuilder(st, config.FrameConfig{InputTokenBudget: 32768, SegmentIdleMinutes: 30})
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "33333")

	seg1, _, err := builder.EnsureActiveSegment(ctx, ch, 1, ScopeHash("p1", "t1", "m1"), func(context.Context) (SnapshotInput, error) {
		return SnapshotInput{SessionTime: "initial"}, nil
	})
	if err != nil {
		t.Fatalf("create seg1: %v", err)
	}
	if err := builder.AppendFrozenFrames(ctx, seg1,
		StoredFramePayload{Role: "user", Text: "check weather"},
		StoredFramePayload{
			Role: "assistant",
			ToolCalls: []infer.ToolCall{{
				ID: "tc1", Type: "function",
				Function: infer.ToolCallFunction{Name: "weather", Arguments: `{"city":"Hangzhou"}`},
			}},
		},
		StoredFramePayload{Role: "tool", ToolCallID: "tc1", Name: "weather", Text: "sunny"},
		StoredFramePayload{Role: "assistant", Text: "晴天"},
	); err != nil {
		t.Fatalf("AppendFrozenFrames: %v", err)
	}

	// 1. Persona/tool-description/model change while "weather" still exists -> soft in-place migration!
	closedCalled := 0
	seg2, closedSeg, err := builder.EnsureActiveSegmentWithOptions(ctx, ch, 1, ScopeHash("p2", "t2", "m2"),
		func(context.Context) (SnapshotInput, error) {
			t.Fatal("snapshotFn must not run on soft scope migration")
			return SnapshotInput{}, nil
		},
		func(context.Context, *store.SegmentRecord) string {
			closedCalled++
			return "should not close"
		},
		SegmentOptions{HasTool: func(name string) bool { return name == "weather" || name == "new_tool" }},
	)
	if err != nil {
		t.Fatalf("soft migrate: %v", err)
	}
	if seg2.ID != seg1.ID || closedSeg != nil || closedCalled != 0 {
		t.Fatalf("expected soft migration to keep seg %d, got seg=%d closed=%v calls=%d", seg1.ID, seg2.ID, closedSeg, closedCalled)
	}
	if frames, ferr := st.ListFrames(ctx, seg2.ID); ferr != nil || len(frames) != 4 {
		t.Fatalf("expected all 4 historical frames preserved, got %d err=%v", len(frames), ferr)
	}

	// 2. Removing an already-invoked tool ("weather") MUST rotate the segment cleanly.
	seg3, closedSeg3, err := builder.EnsureActiveSegmentWithOptions(ctx, ch, 1, ScopeHash("p2", "t3_removed", "m2"),
		func(context.Context) (SnapshotInput, error) { return SnapshotInput{SessionTime: "rotated"}, nil },
		func(context.Context, *store.SegmentRecord) string {
			closedCalled++
			return "weather checked"
		},
		SegmentOptions{HasTool: func(name string) bool { return name != "weather" }},
	)
	if err != nil {
		t.Fatalf("rotate on removed tool: %v", err)
	}
	if seg3.ID == seg1.ID || closedSeg3 == nil || closedCalled != 1 {
		t.Fatalf("expected rotation when invoked tool removed, got seg3=%d closed=%v calls=%d", seg3.ID, closedSeg3, closedCalled)
	}

	// 3. Epoch bump (/reset) MUST always rotate even with identical scopeHash.
	seg4, closedSeg4, err := builder.EnsureActiveSegmentWithOptions(ctx, ch, 2, seg3.ScopeHash,
		func(context.Context) (SnapshotInput, error) { return SnapshotInput{SessionTime: "after reset"}, nil },
		nil,
		SegmentOptions{HasTool: func(string) bool { return true }},
	)
	if err != nil || seg4.ID == seg3.ID || closedSeg4 == nil {
		t.Fatalf("expected epoch bump to force rotation, got seg4=%d closed=%v err=%v", seg4.ID, closedSeg4, err)
	}
}

func TestFormatPreviousSummaryWithAge(t *testing.T) {
	now := time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)
	groupCh := model.ChannelID("onebot:100001:group:500")
	dmCh := model.ChannelID("onebot:100001:dm:200")

	if got := formatPreviousSummaryWithAge(&store.SegmentRecord{SummaryText: "刚聊完咖啡", LastActiveAt: now.Add(-20 * time.Minute)}, groupCh, now); got != "刚聊完咖啡" {
		t.Fatalf("expected recent summary unprefixed, got %q", got)
	}
	if got := formatPreviousSummaryWithAge(&store.SegmentRecord{SummaryText: "聊了机票", LastActiveAt: now.Add(-3 * time.Hour)}, groupCh, now); got != "[约3小时前对话摘要] 聊了机票" {
		t.Fatalf("expected 3h summary age-tagged, got %q", got)
	}
	if got := formatPreviousSummaryWithAge(&store.SegmentRecord{SummaryText: "昨天的话题", LastActiveAt: now.Add(-30 * time.Hour)}, groupCh, now); got != "" {
		t.Fatalf("expected >24h group summary expired, got %q", got)
	}
	if got := formatPreviousSummaryWithAge(&store.SegmentRecord{SummaryText: "前天私聊", LastActiveAt: now.Add(-30 * time.Hour)}, dmCh, now); got != "[前一天对话摘要] 前天私聊" {
		t.Fatalf("expected 30h DM summary kept with day tag, got %q", got)
	}
	if got := formatPreviousSummaryWithAge(&store.SegmentRecord{SummaryText: "五天前私聊", LastActiveAt: now.Add(-120 * time.Hour)}, dmCh, now); got != "" {
		t.Fatalf("expected >48h DM summary expired, got %q", got)
	}
}
