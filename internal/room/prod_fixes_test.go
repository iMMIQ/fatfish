package room

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
)

func TestPrecloseIdleSegmentsDoesNotDoubleRetryFailedSummary(t *testing.T) {
	var fastCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fastCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"upstream failed"}`))
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
models:
  fast:
    base_url: "` + srv.URL + `"
    model: "fast-test"
    timeout_sec: 2
frame:
  segment_idle_minutes: 10
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, err := config.NewManager(cfgPath, policy.ValidateConfig)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	hub := infer.NewHub(cfgMgr.Get().Models)
	mgr := NewManager(Dependencies{Config: cfgMgr, Store: st, Hub: hub})

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "777")
	_, _ = st.EnsureChannel(ctx, ch)
	oldTime := time.Now().Add(-30 * time.Minute)
	seg := &store.SegmentRecord{ChannelID: ch, Epoch: 1, ScopeHash: "scope", PinnedSnapshot: "snap", CreatedAt: oldTime, LastActiveAt: oldTime}
	if err := st.CreateSegment(ctx, seg); err != nil {
		t.Fatalf("CreateSegment: %v", err)
	}
	// Insert 4 non-trivial frames so generateSegmentSummary calls fast instead of trivial-banter skip.
	frames := make([]store.FrameRecord, 0, 4)
	for i := range 4 {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		raw, _ := json.Marshal(frame.StoredFramePayload{Role: role, Text: "讨论生产架构、延迟指标与存储缓存优化方案的详细技术复盘记录"})
		frames = append(frames, store.FrameRecord{
			SegmentID: seg.ID, ChannelID: ch, Role: role, PayloadJSON: string(raw), EstTokens: 45, CreatedAt: oldTime,
		})
	}
	if err := st.CommitTurnFramesWithSeq(ctx, seg.ID, -1, 10, frames, oldTime); err != nil {
		t.Fatalf("CommitTurnFramesWithSeq: %v", err)
	}

	closed := mgr.PrecloseIdleSegmentsDetailed(ctx, time.Now())
	if len(closed) != 1 {
		t.Fatalf("expected 1 closed channel, got %v", closed)
	}
	mgr.Drain(2 * time.Second)
	if got := fastCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 fast summary attempt (no redundant retry in summarizeClosedSegment), got %d", got)
	}
}

func TestRunTurnWorkerPreLLMStaleCheckSkipsLLMAndDeletesEmptySegment(t *testing.T) {
	var primaryCalls, fastCalls atomic.Int32
	var r *Room

	fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n := fastCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			// Call 1: proactive gate (when decision engine is disabled) returns {"action":"reply"} so turn proceeds to EnsureActiveSegment.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": `{"action":"reply"}`}}},
			})
			return
		}
		// Call 2: EnsureActiveSegment old-segment summary — simulate new group messages arriving during slow DB/summary work.
		if r != nil {
			r.msgCount.Store(6)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "旧段摘要"}}},
		})
	}))
	defer fastSrv.Close()

	priSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		primaryCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "should not run"}}},
		})
	}))
	defer priSrv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "Asia/Shanghai"
models:
  primary:
    base_url: "` + priSrv.URL + `"
    model: "test-primary"
    timeout_sec: 5
  fast:
    base_url: "` + fastSrv.URL + `"
    model: "test-fast"
    timeout_sec: 5
frame:
  input_token_budget: 32768
  trim_high_water: 0.8
  trim_low_water: 0.5
  segment_idle_minutes: 10
policy:
  decision:
    enabled: false
  rules:
    drop_stale: "proactive && (new_msgs >= 3 || wait_sec >= 14)"
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, err := config.NewManager(cfgPath, policy.ValidateConfig)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	cfg := cfgMgr.Get()
	pol, err := policy.NewEngine(cfg.Policy)
	if err != nil {
		t.Fatalf("policy.NewEngine: %v", err)
	}
	hub := infer.NewHub(cfg.Models)
	fb := frame.NewBuilder(st, cfg.Frame)
	reg := tool.NewRegistry(5)
	runner := agent.NewRunner(hub, st, fb, reg, nil)
	mgr := NewManager(Dependencies{
		Config: cfgMgr,
		Store:  st,
		Hub:    hub,
		Policy: pol,
		Frames: fb,
		Runner: runner,
	})
	defer mgr.Drain(2 * time.Second)

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "888")
	_, _ = st.EnsureChannel(ctx, ch)
	// Seed an idle open segment with frames so EnsureActiveSegment rotates it via fastSrv (which bumps msgCount).
	oldTime := time.Now().Add(-30 * time.Minute)
	oldSeg := &store.SegmentRecord{ChannelID: ch, Epoch: 1, ScopeHash: "old-scope", PinnedSnapshot: "snap", CreatedAt: oldTime, LastActiveAt: oldTime}
	if err := st.CreateSegment(ctx, oldSeg); err != nil {
		t.Fatalf("CreateSegment old: %v", err)
	}
	var oldFrames []store.FrameRecord
	for i := range 4 {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		raw, _ := json.Marshal(frame.StoredFramePayload{Role: role, Text: "这是一段较长的历史对话用于触发关闭旧段并生成摘要的测试内容"})
		oldFrames = append(oldFrames, store.FrameRecord{
			SegmentID: oldSeg.ID, ChannelID: ch, Role: role, PayloadJSON: string(raw), EstTokens: 45, CreatedAt: oldTime,
		})
	}
	if err := st.CommitTurnFramesWithSeq(ctx, oldSeg.ID, -1, 5, oldFrames, oldTime); err != nil {
		t.Fatalf("CommitTurnFramesWithSeq: %v", err)
	}

	r = newRoom(mgr, ch)
	r.epoch.Store(1)
	r.msgCount.Store(1) // fresh at pre_gen!
	trig := triggerState{
		kind:       "proactive",
		proactive:  true,
		enqueuedAt: time.Now(),
		enqMsgCnt:  1,
		msg: model.Message{
			ChannelID:  ch,
			Seq:        6,
			SenderID:   "u1",
			SenderName: "Alice",
			Parts:      []model.Part{{Kind: model.PartText, Text: "聊点啥"}},
			CreatedAt:  time.Now(),
		},
	}
	out := r.runTurnWorker(ctx, trig, []model.Message{trig.msg}, 1, oldSeg.ID, map[string]bool{}, nil, cfg)
	if fastCalls.Load() != 2 {
		t.Fatalf("expected fast gate + EnsureActiveSegment summary (2 calls), got %d", fastCalls.Load())
	}
	if primaryCalls.Load() != 0 {
		t.Fatalf("expected pre_llm stale check to skip primary LLM call, got %d", primaryCalls.Load())
	}
	if out.segID != oldSeg.ID {
		t.Fatalf("expected newly created empty segment to be deleted and segID restored to %d, got %d", oldSeg.ID, out.segID)
	}
	if segs, err := st.ListIdleOpenSegments(ctx, time.Now().Add(time.Hour), 10); err != nil || len(segs) != 0 {
		t.Fatalf("expected newly created empty segment to be deleted from DB, got %+v err=%v", segs, err)
	}
}
