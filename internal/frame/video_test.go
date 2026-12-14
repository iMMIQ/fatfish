package frame

import (
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestFormatUserTurnAnimatedImageAndVideo(t *testing.T) {
	now := time.Date(2026, 6, 1, 14, 30, 0, 0, time.UTC)

	// 1. Animated GIF (FrameCount=4) + QQ video (FrameCount=6 + Transcript) on trigger turn.
	msgs := []model.Message{
		{
			ChannelID:     "onebot:1:group:100",
			PlatformMsgID: "m1",
			SenderID:      "u1",
			SenderName:    "群友A",
			CreatedAt:     now.Add(-2 * time.Minute),
			Parts: []model.Part{
				{Kind: model.PartVideo, MediaID: "m_0001", SHA256: "vidsha", MimeType: "image/jpeg", FrameCount: 6, DurationMs: 18000, Transcript: "今天去吃了拉面"},
			},
		},
		{
			ChannelID:     "onebot:1:group:100",
			PlatformMsgID: "m2",
			SenderID:      "u1",
			SenderName:    "群友A",
			MentionedBot:  true,
			CreatedAt:     now,
			Parts: []model.Part{
				{Kind: model.PartText, Text: "帮我看看上面那个视频里拍了啥"},
			},
		},
	}

	p := FormatUserTurnWithLimits(msgs, time.UTC, nil, "m2", 1, 6)
	if len(p.Images) != 1 || p.Images[0].SHA256 != "vidsha" {
		t.Fatalf("expected background video storyboard recalled via visual cue '视频', got imgs=%+v", p.Images)
	}
	if !strings.Contains(p.Images[0].Label, "视频 00:18 6帧时序拼图") {
		t.Fatalf("expected video storyboard label, got %q", p.Images[0].Label)
	}
	if !strings.Contains(p.Text, "[视频 00:18 media_id=m_0001]") || !strings.Contains(p.Text, "[视频语音转写: 今天去吃了拉面]") {
		t.Fatalf("expected video tag and transcript in formatted text, got:\n%s", p.Text)
	}

	// 2. Animated image label + unloaded/oversized video placeholders must never be dropped silently.
	msgs2 := []model.Message{
		{
			ChannelID:     "onebot:1:group:100",
			PlatformMsgID: "m3",
			SenderID:      "u2",
			SenderName:    "群友B",
			MentionedBot:  true,
			CreatedAt:     now,
			Parts: []model.Part{
				{Kind: model.PartImage, MediaID: "m_0002", SHA256: "gifsha", MimeType: "image/jpeg", FrameCount: 4, DurationMs: 2400},
				{Kind: model.PartVideo, DurationMs: 95000, MediaStatus: "too_large"},
			},
		},
	}
	p2 := FormatUserTurnWithLimits(msgs2, time.UTC, nil, "m3", 1, 6)
	if len(p2.Images) != 1 || !strings.Contains(p2.Images[0].Label, "动图 4帧时序拼图") || !strings.Contains(p2.Images[0].Label, "时长2.4s") {
		t.Fatalf("unexpected animated image label: %+v", p2.Images)
	}
	if !strings.Contains(p2.Text, "[动图 media_id=m_0002]") || !strings.Contains(p2.Text, "[视频 01:35，文件过大未加载画面]") {
		t.Fatalf("unexpected formatted text for animated + oversized video:\n%s", p2.Text)
	}

	// 3. Forward containing video attaches storyboard and transcript.
	msgs3 := []model.Message{
		{
			ChannelID:     "onebot:1:group:100",
			PlatformMsgID: "m4",
			SenderID:      "u3",
			SenderName:    "群友C",
			MentionedBot:  true,
			CreatedAt:     now,
			Parts: []model.Part{
				{
					Kind: model.PartForward,
					Nodes: []model.Part{
						{Kind: model.PartText, Text: "小王: [转发内视频]"},
						{Kind: model.PartVideo, MediaID: "m_0003", SHA256: "fwdvidsha", MimeType: "image/jpeg", FrameCount: 4, DurationMs: 12000, Text: "小王", Transcript: "哈哈笑死"},
					},
				},
			},
		},
	}
	p3 := FormatUserTurnWithLimits(msgs3, time.UTC, nil, "m4", 1, 6)
	if len(p3.Images) != 1 || p3.Images[0].SHA256 != "fwdvidsha" || !strings.Contains(p3.Images[0].Label, "合并转发") {
		t.Fatalf("expected forward video storyboard attached, got %+v", p3.Images)
	}
	if !strings.Contains(p3.Text, "[转发内视频语音: 哈哈笑死]") || strings.Contains(p3.Text, "当前不可见") {
		t.Fatalf("unexpected forward video text:\n%s", p3.Text)
	}
}
