package room

import (
	"context"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestFlagDetectAndRedHandedBust(t *testing.T) {
	shLoc, _ := time.LoadLocation("Asia/Shanghai")
	t0 := time.Date(2026, 12, 18, 22, 0, 0, 0, shLoc)

	det, ok := detectMemberFlag("今晚一定早睡 再熬夜我是狗", t0)
	if !ok || det.category != "sleep" {
		t.Fatalf("expected sleep flag, got ok=%v det=%+v", ok, det)
	}
	if _, ok := detectMemberFlag("你说再熬夜是不是狗？", t0); ok {
		t.Fatalf("question should not trigger flag capture")
	}

	sleepFlag := model.MemberFlag{Category: "sleep", Status: "active", CreatedAt: t0}
	if isFlagBustedByMessage(sleepFlag, "哈哈", t0.Add(30*time.Minute), shLoc) {
		t.Fatalf("should not bust within 90m grace window")
	}
	if !isFlagBustedByMessage(sleepFlag, "怎么睡不着", time.Date(2026, 12, 19, 2, 15, 0, 0, shLoc), shLoc) {
		t.Fatalf("expected 02:15 message to bust sleep flag")
	}

	detQuit, ok := detectMemberFlag("从今天起戒奶茶了 绝不再碰", t0)
	if !ok || detQuit.category != "quit" || detQuit.keyword != "奶茶" {
		t.Fatalf("expected quit flag with keyword=奶茶, got ok=%v det=%+v", ok, detQuit)
	}
	for _, tc := range []struct {
		txt, cat string
	}{
		{"今晚准备不熬夜了 11点前睡", "sleep"},
		{"涨到200我就清仓止盈", "trade"},
		{"再也不做多大黄", "trade"},
		{"再也不做多btc了", "trade"},
		{"我再也不乱卖了", "trade"},
		{"誓死效忠恒科", "trade"},
		{"这月绝不乱买东西了 发誓不再买", "spend"},
		{"再也不买娃娃了", "spend"},
		{"从明天起不喝可乐了", "quit"},
		{"我再也不喝了", "quit"},
		{"再也不抽了", "quit"},
		{"明天必须开始减肥跑步", "goal"},
		{"我明天一定要做意面", "goal"},
	} {
		if d, ok := detectMemberFlag(tc.txt, t0); !ok || d.category != tc.cat {
			t.Fatalf("detectMemberFlag(%q): expected cat=%s, got ok=%v det=%+v", tc.txt, tc.cat, ok, d)
		}
	}
	if !isUnsafePlusOnePhrase("@alice sb") || !isUnsafePlusOnePhrase("cnm") || !isUnsafePlusOnePhrase("傻b") {
		t.Fatalf("expected abusive phrases blocked by isUnsafePlusOnePhrase")
	}
	if isUnsafePlusOnePhrase("usb接口坏了") || isUnsafePlusOnePhrase("snmp协议") {
		t.Fatalf("expected benign technical terms allowed by isUnsafePlusOnePhrase")
	}
	quitFlag := model.MemberFlag{Category: "quit", Keyword: "奶茶", Status: "active", CreatedAt: t0}
	if !isFlagBustedByMessage(quitFlag, "刚点了一杯奶茶 真香", t0.Add(5*time.Hour), shLoc) {
		t.Fatalf("expected milk tea purchase to bust quit flag")
	}

	// Verify Store roundtrip and busting status update.
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ch := model.ChannelID("onebot:100001:group:601")
	rec := &model.MemberFlag{
		ChannelID: ch, MemberID: "u1", MemberName: "Alice", Quote: "再熬夜我是狗", Category: "sleep",
		Status: "active", ExpiresAt: t0.Add(48 * time.Hour), CreatedAt: t0,
	}
	added, err := st.AddMemberFlag(ctx, rec, 30)
	if err != nil || !added || rec.ID == 0 {
		t.Fatalf("AddMemberFlag failed: added=%v id=%d err=%v", added, rec.ID, err)
	}
	// Duplicate within 12h is deduped.
	added2, err := st.AddMemberFlag(ctx, &model.MemberFlag{
		ChannelID: ch, MemberID: "u1", MemberName: "Alice", Quote: "再熬夜我是狗2", Category: "sleep",
		Status: "active", ExpiresAt: t0.Add(48 * time.Hour), CreatedAt: t0.Add(time.Hour),
	}, 30)
	if err != nil || added2 {
		t.Fatalf("expected 12h dedup to skip duplicate flag, added2=%v err=%v", added2, err)
	}
}

func TestPlusOneTwistAction(t *testing.T) {
	r := newRoom(nil, model.ChannelID("onebot:100001:group:602"))
	cfg := &config.Config{}
	cfg.Policy.PlusOne = config.PlusOneConfig{Enabled: true, MinUsers: 2, RepeatProb: 0, BreakProb: 0, TwistProb: 1.0, CooldownSec: 10}
	m1 := &model.Message{SenderID: "u1", Parts: []model.Part{{Kind: model.PartText, Text: "今天好冷"}}}
	m2 := &model.Message{SenderID: "u2", Parts: []model.Part{{Kind: model.PartText, Text: "今天好冷"}}}
	if act := r.tryPlusOne(context.Background(), m1, cfg); act != plusOneNone {
		t.Fatalf("first user should not trigger plusOne, got %v", act)
	}
	if act := r.tryPlusOne(context.Background(), m2, cfg); act != plusOneTwist {
		t.Fatalf("expected plusOneTwist with TwistProb=1.0, got %v", act)
	}
}
