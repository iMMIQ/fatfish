package gazette

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

type captureDisp struct {
	mu  sync.Mutex
	evs []model.SystemTriggerEvent
}

func (d *captureDisp) DispatchSystem(ev model.SystemTriggerEvent) {
	d.mu.Lock()
	d.evs = append(d.evs, ev)
	d.mu.Unlock()
}

func TestBuildReportAndChannelIsolation(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	chA := model.ChannelID("onebot:100001:group:501")
	chB := model.ChannelID("onebot:100001:group:502")
	_, _ = st.EnsureChannel(ctx, chA)
	_, _ = st.EnsureChannel(ctx, chB)

	now := time.Date(2026, 12, 20, 21, 0, 0, 0, shLoc) // Sunday 21:00
	nightTs := time.Date(2026, 12, 19, 3, 15, 0, 0, shLoc)

	// Seed channel A messages: top talker, night owl, echo phrase, recall notice.
	seed := []model.Message{
		{ChannelID: chA, SenderID: "u1", SenderName: "Alice", Parts: []model.Part{{Kind: model.PartText, Text: "牛回速归"}}, CreatedAt: now.Add(-4 * time.Hour)},
		{ChannelID: chA, SenderID: "u2", SenderName: "Bob", Parts: []model.Part{{Kind: model.PartText, Text: "牛回速归"}}, CreatedAt: now.Add(-3 * time.Hour)},
		{ChannelID: chA, SenderID: "u3", SenderName: "Carol", Parts: []model.Part{{Kind: model.PartText, Text: "牛回速归"}}, CreatedAt: now.Add(-2 * time.Hour)},
		{ChannelID: chA, SenderID: "u2", SenderName: "Bob", Parts: []model.Part{{Kind: model.PartText, Text: "凌晨三点还在肝"}}, CreatedAt: nightTs},
		{ChannelID: chA, SenderID: "u2", SenderName: "Bob", Parts: []model.Part{{Kind: model.PartText, Text: "睡不着啊"}}, CreatedAt: nightTs.Add(time.Minute)},
		{ChannelID: chA, SenderID: "u1", SenderName: "Alice", Parts: []model.Part{{Kind: model.PartNotice, Text: "[撤回了刚才的消息: \"手滑了\"]"}}, CreatedAt: now.Add(-1 * time.Hour)},
		// Channel B message must NEVER leak into channel A report.
		{ChannelID: chB, SenderID: "u9", SenderName: "SecretUserB", Parts: []model.Part{{Kind: model.PartText, Text: "绝密频道B发言"}}, CreatedAt: now.Add(-1 * time.Hour)},
	}
	for i := range seed {
		if err := st.AppendMessage(ctx, &seed[i]); err != nil {
			t.Fatalf("AppendMessage: %v", err)
		}
	}
	_, _ = st.AddMemberFlag(ctx, &model.MemberFlag{
		ChannelID: chA, MemberID: "u2", MemberName: "Bob", Quote: "今晚一定早睡", Category: "sleep", Status: "busted", CreatedAt: now.Add(-12 * time.Hour), TriggeredAt: nightTs,
	}, 30)
	_ = st.SaveDailyDigest(ctx, model.DailyDigest{
		ChannelID: chA, DayKey: "2026-12-19", Report: "- 全群围绕神秘反转展开热烈吃瓜讨论", StatsJSON: "{}", CreatedAt: now.Add(-6 * time.Hour),
	}, nil)

	svc := NewService(st, nil, config.GazetteConfig{ProactiveEnabled: true, ProactiveChannels: []string{"501"}, Weekday: 0, Hour: 20, Minute: 30}, shLoc, "", nil, nil)
	svc.SetBotBillProviders(
		func(context.Context) string { return "目前落脚 摩洛哥·马拉喀什" },
		func(context.Context) string { return "1亿Token模拟盘 +0.50%" },
	)

	rep, err := svc.BuildReport(ctx, chA, 7, now)
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if rep.NightOwl.Name != "Bob" || rep.NightOwl.Count != 2 {
		t.Fatalf("expected NightOwl=Bob(2), got %+v", rep.NightOwl)
	}
	if rep.RecallKing.Name != "Alice" || rep.RecallKing.Count != 1 {
		t.Fatalf("expected RecallKing=Alice(1), got %+v", rep.RecallKing)
	}
	if rep.TopEchoPhrase.Phrase != "牛回速归" || rep.TopEchoPhrase.Users != 3 {
		t.Fatalf("expected TopEchoPhrase=牛回速归(3 users), got %+v", rep.TopEchoPhrase)
	}
	sum := rep.TextSummary()
	if strings.Contains(sum, "SecretUserB") {
		t.Fatalf("channel B leaked into channel A summary: %s", sum)
	}

	// Scheduled Tick fires once per ISO week only for whitelisted channel 501.
	disp := &captureDisp{}
	svc.SetHooks(disp, nil)
	if err := svc.Tick(ctx, now); err != nil {
		t.Fatalf("Tick 1: %v", err)
	}
	if err := svc.Tick(ctx, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("Tick 2: %v", err)
	}
	if len(disp.evs) != 1 || disp.evs[0].ChannelID != chA || disp.evs[0].Kind != "gazette" {
		t.Fatalf("expected exactly 1 gazette trigger for chA, got %+v", disp.evs)
	}

	// RenderPNG produces valid PNG bytes and serves identical cached bytes on repeat render.
	png1, err := svc.RenderPNG(ctx, rep)
	if err != nil {
		t.Skipf("svgrender backend unavailable in test env: %v", err)
	}
	if len(png1) < 500 || string(png1[:4]) != "\x89PNG" {
		t.Fatalf("expected valid PNG output, got %d bytes", len(png1))
	}
	png2, err := svc.RenderPNG(ctx, rep)
	if err != nil || len(png2) != len(png1) {
		t.Fatalf("expected cached RenderPNG hit matching first render, err=%v len1=%d len2=%d", err, len(png1), len(png2))
	}
}
