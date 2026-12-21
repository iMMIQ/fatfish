package room

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestRoomRestartHydratesRuntimeStateAndBackfillsPendingMsgs(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	pol, err := policy.NewEngine(config.PolicyConfig{
		IgnoredBots: []string{"bot_other"},
	})
	if err != nil {
		t.Fatalf("policy.NewEngine: %v", err)
	}
	fb := frame.NewBuilder(st, config.FrameConfig{InputTokenBudget: 32768, SegmentIdleMinutes: 30})
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "88001")

	// Create an active segment and commit turn #1 up to Seq=1.
	seg, _, err := fb.EnsureActiveSegment(ctx, ch, 1, "scope-v1", func(context.Context) (frame.SnapshotInput, error) {
		return frame.SnapshotInput{SessionTime: "t0"}, nil
	})
	if err != nil {
		t.Fatalf("EnsureActiveSegment: %v", err)
	}
	now := time.Now()
	mCommitted := model.Message{
		ChannelID: ch, PlatformMsgID: "p1", SenderID: "u1", SenderName: "Alice",
		Parts: []model.Part{{Kind: model.PartText, Text: "already committed"}}, CreatedAt: now.Add(-5 * time.Minute),
	}
	if err := st.AppendMessage(ctx, &mCommitted); err != nil {
		t.Fatalf("AppendMessage m1: %v", err)
	}
	if err := fb.AppendFrozenFramesWithSeq(ctx, seg, -1, mCommitted.Seq,
		frame.StoredFramePayload{Role: "user", Text: "already committed"},
		frame.StoredFramePayload{Role: "assistant", Text: "got it"},
	); err != nil {
		t.Fatalf("AppendFrozenFramesWithSeq: %v", err)
	}

	// Simulate post-commit messages that arrived BEFORE restart (uncommitted):
	// 1) Normal bot reply (must be skipped during backfill since already in FrozenFrames)
	// 2) Bot link preview (must be preserved)
	// 3) Ignored bot long output (must be compacted to 100 runes as SilentNotice)
	// 4) Human message with patched image metadata (must be preserved verbatim)
	botReply := model.Message{
		ChannelID: ch, PlatformMsgID: "pb1", SenderID: "10001", SenderName: "Fatfish", FromBot: true,
		Parts: []model.Part{{Kind: model.PartText, Text: "got it"}}, CreatedAt: now.Add(-4 * time.Minute),
	}
	botPreview := model.Message{
		ChannelID: ch, PlatformMsgID: "pb2", SenderID: "10001", SenderName: "Fatfish", FromBot: true,
		Parts: []model.Part{{Kind: model.PartText, Text: "[替 Alice 自动展开的链接预览]\n标题测试"}}, CreatedAt: now.Add(-3 * time.Minute),
	}
	peerBot := model.Message{
		ChannelID: ch, PlatformMsgID: "p_peer", SenderID: "bot_other", SenderName: "PeerBot",
		Parts: []model.Part{{Kind: model.PartText, Text: strings.Repeat("行情数据", 40)}}, CreatedAt: now.Add(-2 * time.Minute),
	}
	humanPending := model.Message{
		ChannelID: ch, PlatformMsgID: "p2", SenderID: "u2", SenderName: "Bob",
		Parts: []model.Part{
			{Kind: model.PartText, Text: "帮我看看这张图"},
			{Kind: model.PartImage, MediaID: "m_img1", SHA256: "sha_img1", MimeType: "image/jpeg"},
		}, CreatedAt: now.Add(-1 * time.Minute),
	}
	for _, m := range []*model.Message{&botReply, &botPreview, &peerBot, &humanPending} {
		if err := st.AppendMessage(ctx, m); err != nil {
			t.Fatalf("AppendMessage %s: %v", m.PlatformMsgID, err)
		}
	}

	// Run Manager #1, mutate ephemeral room state on actor goroutine, then Drain (simulating graceful redeploy).
	mgr1 := NewManager(Dependencies{Store: st, Policy: pol, Frames: fb})
	r1 := mgr1.getOrCreate(ch)
	ready := make(chan struct{})
	r1.post(func() {
		r1.lastSegID = seg.ID
		r1.seenInSegment["u1"] = true
		r1.seenInSegment["u2"] = true
		r1.threadUserID = "u2"
		r1.threadTurns = 2
		r1.threadLastAt = now.Add(-30 * time.Second)
		r1.threadAdvisoryDomain = AdvisoryDomainTravel
		r1.lastProactive = now.Add(-40 * time.Second)
		r1.recentLinks.set("https://example.com/a", now.Add(-5*time.Minute), 64, 30*time.Minute)
		r1.recentReactEmojis = []string{"271"}
		r1.recentTailEmojis = []string{"🔥"}
		r1.recordOutbound(now.Add(-10 * time.Second))
		r1.noteReaction("Bob", "消息", "271", now.Add(-20*time.Second))
		r1.pendingSysTriggers = append(r1.pendingSysTriggers, model.SystemTriggerEvent{
			ChannelID: ch, Kind: "travel", Prompt: "落地冒泡", CreatedAt: now,
		})
		close(ready)
	})
	<-ready
	mgr1.Drain(3 * time.Second)

	// Start Manager #2 on the SAME Store (simulating fresh process after redeploy).
	mgr2 := NewManager(Dependencies{Store: st, Policy: pol, Frames: fb})
	defer mgr2.Drain(3 * time.Second)
	r2 := mgr2.getOrCreate(ch)

	type inspect struct {
		lastSegID    int64
		seenU2       bool
		threadUser   string
		threadTurns  int
		threadDomain AdvisoryDomain
		outCount     int
		hasLink      bool
		pending      []model.Message
		sysTriggers  int
	}
	resCh := make(chan inspect, 1)
	r2.post(func() {
		resCh <- inspect{
			lastSegID:    r2.lastSegID,
			seenU2:       r2.seenInSegment["u2"],
			threadUser:   r2.threadUserID,
			threadTurns:  r2.threadTurns,
			threadDomain: r2.threadAdvisoryDomain,
			outCount:     r2.outCount(time.Now(), nil),
			hasLink:      r2.recentLinks.has("https://example.com/a", time.Now(), 30*time.Minute),
			pending:      append([]model.Message(nil), r2.pendingMsgs...),
			sysTriggers:  len(r2.pendingSysTriggers),
		}
	})
	got := <-resCh

	if got.lastSegID != seg.ID || !got.seenU2 {
		t.Fatalf("expected restored lastSegID=%d and seenInSegment[u2]=true, got %+v", seg.ID, got)
	}
	if got.threadUser != "u2" || got.threadTurns != 2 || got.threadDomain != AdvisoryDomainTravel {
		t.Fatalf("expected restored travel thread state, got %+v", got)
	}
	if got.outCount != 1 || !got.hasLink || got.sysTriggers != 1 {
		t.Fatalf("expected restored rate-limit/link-dedup/sys-triggers, got %+v", got)
	}
	// Expect 4 backfilled/restored items: botPreview, peerBot (compacted), humanPending, reaction SilentNotice.
	// Must NOT contain mCommitted (already committed) or botReply (normal bot reply).
	if len(got.pending) != 4 {
		t.Fatalf("expected 4 hydrated pendingMsgs (preview + peerBot + human + notice), got %d: %+v", len(got.pending), got.pending)
	}
	var sawCommitted, sawBotReply, sawPreview, sawPeerCompact, sawHumanImg, sawNotice bool
	for _, m := range got.pending {
		txt := m.PlainText()
		switch {
		case strings.Contains(txt, "already committed"):
			sawCommitted = true
		case m.PlatformMsgID == "pb1":
			sawBotReply = true
		case strings.Contains(txt, "自动展开的链接预览"):
			sawPreview = true
		case m.SenderRole == "ignored_bot" && m.SilentNotice && len([]rune(txt)) <= 103:
			sawPeerCompact = true
		case m.PlatformMsgID == "p2" && len(m.Parts) == 2 && m.Parts[1].SHA256 == "sha_img1":
			sawHumanImg = true
		case m.Seq == 0 && m.SilentNotice && strings.Contains(txt, "吃瓜"):
			sawNotice = true
		}
	}
	if sawCommitted || sawBotReply || !sawPreview || !sawPeerCompact || !sawHumanImg || !sawNotice {
		t.Fatalf("unexpected hydrated pendingMsgs flags: committed=%v botReply=%v preview=%v peer=%v humanImg=%v notice=%v",
			sawCommitted, sawBotReply, sawPreview, sawPeerCompact, sawHumanImg, sawNotice)
	}

	// Verify /reset (BumpChannelEpoch) wipes persisted state and prevents replaying pre-reset messages on restart.
	if _, err := st.BumpChannelEpoch(ctx, ch); err != nil {
		t.Fatalf("BumpChannelEpoch: %v", err)
	}
	mgr3 := NewManager(Dependencies{Store: st, Policy: pol, Frames: fb})
	defer mgr3.Drain(3 * time.Second)
	r3 := mgr3.getOrCreate(ch)
	afterResetCh := make(chan struct {
		pendingLen int
		threadUser string
		lastSegID  int64
	}, 1)
	r3.post(func() {
		afterResetCh <- struct {
			pendingLen int
			threadUser string
			lastSegID  int64
		}{len(r3.pendingMsgs), r3.threadUserID, r3.lastSegID}
	})
	ar := <-afterResetCh
	if ar.pendingLen != 0 || ar.threadUser != "" || ar.lastSegID != 0 {
		t.Fatalf("expected clean state after /reset + restart, got %+v", ar)
	}
}

func TestDrainWaitsForInFlightWorkerToApplyOutcomeBeforeSnapshotting(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "88002")
	mgr := NewManager(Dependencies{Store: st})
	r := mgr.getOrCreate(ch)

	// Launch a simulated in-flight worker on mgr.wg that finishes after Drain begins
	// and posts an actor state update (just like runTurnWorker -> applyTurnOutcome).
	workerStarted := make(chan struct{})
	mgr.wg.Go(func() {
		close(workerStarted)
		time.Sleep(120 * time.Millisecond)
		r.post(func() {
			r.threadUserID = "u_inflight"
			r.threadTurns = 1
			r.threadLastAt = time.Now()
		})
	})
	<-workerStarted

	// Drain must keep actor goroutine alive until mgr.wg finishes, then snapshot the applied state.
	mgr.Drain(3 * time.Second)

	_, raw, _, ok, err := st.LoadRoomRuntimeState(context.Background(), ch)
	if err != nil || !ok || !strings.Contains(raw, `"thread_user_id":"u_inflight"`) {
		t.Fatalf("expected in-flight worker outcome persisted before actor exit, ok=%v err=%v raw=%q", ok, err, raw)
	}
}
