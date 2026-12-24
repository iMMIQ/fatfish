package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/vec"
)

func TestAntiSarcasmCorroborationAndChannelIsolation(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	svc := NewService(st, nil, 4, nil)
	ctx := context.Background()
	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "200")

	// Single episode fact must stay tentative and NOT appear in formatted bio card.
	if err := svc.MergeCandidateFact(ctx, ch1, "u1", "lives in Tokyo", 10, true); err != nil {
		t.Fatalf("MergeCandidateFact 1: %v", err)
	}
	p, _ := st.GetProfile(ctx, ch1, "u1")
	if len(p.Facts) != 1 || !p.Facts[0].Tentative {
		t.Fatalf("expected single-episode fact to remain tentative, got %+v", p.Facts)
	}
	if card := FormatMemberCard(*p, "Alice"); strings.Contains(card, "Tokyo") {
		t.Fatalf("tentative fact must not be promoted into member card: %q", card)
	}

	// Second distinct episode corroborates and graduates the fact.
	if err := svc.MergeCandidateFact(ctx, ch1, "u1", "lives in Tokyo", 11, true); err != nil {
		t.Fatalf("MergeCandidateFact 2: %v", err)
	}
	p, _ = st.GetProfile(ctx, ch1, "u1")
	if p.Facts[0].Tentative || len(p.Facts[0].EvidenceEpisodes) != 2 {
		t.Fatalf("expected corroborated fact to graduate, got %+v", p.Facts[0])
	}
	if card := FormatMemberCard(*p, "Alice"); !strings.Contains(card, "Tokyo") {
		t.Fatalf("expected graduated fact in member card, got %q", card)
	}

	// Jokes stay strictly separated in Jokes slice.
	_ = svc.AddProfileJoke(ctx, ch1, "u1", "self-proclaimed millionaire", 10)
	p, _ = st.GetProfile(ctx, ch1, "u1")
	if len(p.Jokes) != 1 || len(p.Facts) != 1 {
		t.Fatalf("jokes must remain separated from facts: %+v", p)
	}

	// Cross-channel profile must be completely isolated.
	p2, _ := st.GetProfile(ctx, ch2, "u1")
	if len(p2.Facts) != 0 || len(p2.Jokes) != 0 {
		t.Fatalf("expected empty profile in ch2, got %+v", p2)
	}
}

func TestProfileDecayAndCap(t *testing.T) {
	now := int64(1760000000000)
	dayMs := int64(24 * 3600 * 1000)

	var in []model.ProfileFact
	// Add 1 stale tentative (>60d) that must expire and 1 fresh tentative that must survive.
	in = append(in, model.ProfileFact{Text: "stale joke claim", Confidence: 0.4, Tentative: true, UpdatedAt: now - 75*dayMs})
	in = append(in, model.ProfileFact{Text: "fresh claim", Confidence: 0.4, Tentative: true, UpdatedAt: now - 5*dayMs})

	// Add 25 confirmed facts: oldest low-confidence facts must be evicted past cap (20).
	for i := 0; i < 25; i++ {
		in = append(in, model.ProfileFact{
			Text:       "fact_" + string(rune('a'+i)),
			Confidence: 0.75,
			Tentative:  false,
			UpdatedAt:  now - int64(i*15)*dayMs,
		})
	}

	out := CompactProfileFacts(in, now)
	confirmedCnt, tentativeCnt := 0, 0
	for _, f := range out {
		if f.Text == "stale joke claim" {
			t.Fatal("expected >60d tentative fact to expire")
		}
		if f.Tentative {
			tentativeCnt++
		} else {
			confirmedCnt++
		}
	}
	if confirmedCnt != maxConfirmedProfileFacts || tentativeCnt != 1 {
		t.Fatalf("expected %d confirmed and 1 tentative, got confirmed=%d tentative=%d",
			maxConfirmedProfileFacts, confirmedCnt, tentativeCnt)
	}
	if out[0].Text != "fact_a" {
		t.Fatalf("expected freshest confirmed fact_a ranked first, got %q", out[0].Text)
	}
}

func TestPartitionWindowsFiltersMediaSpamAndRecallFallback(t *testing.T) {
	now := time.Now()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "88888")

	// 12 pure-image messages should NOT produce an episode window.
	var spam []model.Message
	for i := 0; i < 12; i++ {
		spam = append(spam, model.Message{
			ChannelID: ch,
			Seq:       int64(i + 1),
			SenderID:  "u1",
			Parts:     []model.Part{{Kind: model.PartImage, MediaID: "m1"}},
			CreatedAt: now.Add(time.Duration(i) * time.Second),
		})
	}
	if wins := PartitionWindows(spam, 30*time.Minute, 100, 8); len(wins) != 0 {
		t.Fatalf("expected pure-media spam to produce 0 windows, got %d", len(wins))
	}

	// 8 substantive text messages should produce 1 window.
	var realChat []model.Message
	for i := 0; i < 8; i++ {
		realChat = append(realChat, model.Message{
			ChannelID: ch,
			Seq:       int64(i + 1),
			SenderID:  "u1",
			Parts:     []model.Part{{Kind: model.PartText, Text: "discussion message line"}},
			CreatedAt: now.Add(time.Duration(i) * time.Second),
		})
	}
	if wins := PartitionWindows(realChat, 30*time.Minute, 100, 8); len(wins) != 1 {
		t.Fatalf("expected substantive chat to produce 1 window, got %d", len(wins))
	}

	// Recall(mode="memory") cold-start fallback to L0 raw history by sender.
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "u42", DisplayName: "Alice", UpdatedAt: now})
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID:  ch,
		SenderID:   "u42",
		SenderName: "Alice",
		Parts:      []model.Part{{Kind: model.PartText, Text: "booked flight to Kyoto next week"}},
		CreatedAt:  now,
	})

	svc := NewService(st, nil, 4, nil)
	res, err := svc.Recall(ctx, RecallOptions{
		ChannelID: ch,
		Mode:      "memory",
		Query:     "do you recognize me",
		Sender:    "Alice",
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("Recall: %v", err)
	}
	if !strings.Contains(res.Summary, "[Raw Message Fallback]") || !strings.Contains(res.Summary, "Kyoto") {
		t.Fatalf("expected cold-start L0 raw fallback for sender, got %q", res.Summary)
	}
}

func TestFactDecayHalfLifeAndOverlappingEpisodeDedup(t *testing.T) {
	now := time.Now().UnixMilli()
	f := model.ProfileFact{
		Text:       "likes tea",
		Confidence: 0.8,
		UpdatedAt:  now - int64(90*24*time.Hour/time.Millisecond),
	}
	got := decayedFactScore(f, now)
	if got < 0.39 || got > 0.41 {
		t.Fatalf("expected 90d half-life decay to ~0.40 (50%% of 0.8), got %v", got)
	}

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "77")

	ep := &model.Episode{
		ChannelID: ch,
		StartSeq:  10,
		EndSeq:    20,
		StartTS:   time.Now().Add(-time.Hour),
		EndTS:     time.Now(),
		Topic:     "test",
		Summary:   "summary",
	}
	if err := st.SaveEpisode(ctx, ep, nil); err != nil {
		t.Fatalf("SaveEpisode: %v", err)
	}
	svc := NewService(st, nil, 4, nil)
	dupWin := []model.Message{{Seq: 12}, {Seq: 18}}
	// DistillWindow must skip overlapping seq range without calling hub or creating a duplicate episode.
	outEp, err := svc.DistillWindow(ctx, ch, dupWin, "distill")
	if err != nil || outEp != nil {
		t.Fatalf("expected overlapping window to be skipped (nil, nil), got ep=%+v err=%v", outEp, err)
	}

	// BuildSnapshotWithTime must include SessionTime, RecentHighlights, and member StyleNote.
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "u9", DisplayName: "Bob", UpdatedAt: time.Now()})
	if err := svc.UpdateProfileStyle(ctx, ch, "u9", "爱互怼的熟人"); err != nil {
		t.Fatalf("UpdateProfileStyle: %v", err)
	}
	snap, err := svc.BuildSnapshotWithTime(ctx, ch, []string{"u9"}, time.Now(), time.UTC)
	if err != nil {
		t.Fatalf("BuildSnapshotWithTime: %v", err)
	}
	if snap.SessionTime == "" {
		t.Fatal("expected non-empty SessionTime")
	}
	if len(snap.RecentHighlights) == 0 || !strings.Contains(snap.RecentHighlights[0], "test") {
		t.Fatalf("expected recent 48h episode highlight, got %#v", snap.RecentHighlights)
	}
	if len(snap.MemberCards) == 0 || !strings.Contains(snap.MemberCards[0], "爱互怼的熟人") {
		t.Fatalf("expected StyleNote in member card, got %#v", snap.MemberCards)
	}
}

func TestLoreCorroborationPruningAndTermFilter(t *testing.T) {
	if isValidLoreTerm("75000") || isValidLoreTerm("67") || isValidLoreTerm("➗") || isValidLoreTerm("x") ||
		isValidLoreTerm("沪爷") || isValidLoreTerm("Oncall") || isValidLoreTerm("老师") || isValidLoreTerm("补药") {
		t.Fatal("expected pure numeric/symbol/single-char/generic-slang lore terms to be rejected")
	}
	if !isLowQualityProfileNoise("询问是否加入高空性爱俱乐部") || !isLowQualityProfileNoise("发裸照给群友") {
		t.Fatal("expected explicit NSFW profile jokes to be rejected")
	}
	if !isValidLoreTerm("牛回") || !isValidLoreTerm("大肥鱼") || !isValidLoreTerm("A11") {
		t.Fatal("expected valid group lore terms to be accepted")
	}

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "99")

	// First insert starts at 0.45; second upsert increments +0.15 to 0.60; third to 0.75.
	for i := 0; i < 3; i++ {
		if err := st.UpsertLore(ctx, model.LoreEntry{
			ChannelID:  ch,
			Term:       "大肥鱼",
			Meaning:    "群里的DeepSeek小鲸鱼",
			Confidence: 0.45,
		}); err != nil {
			t.Fatalf("UpsertLore #%d: %v", i, err)
		}
	}
	// Add 3 single-occurrence low-confidence terms.
	for _, term := range []string{"噪音词甲", "噪音词乙", "噪音词丙"} {
		_ = st.UpsertLore(ctx, model.LoreEntry{
			ChannelID:  ch,
			Term:       term,
			Meaning:    "一次性说法",
			Confidence: 0.45,
		})
	}

	list, err := st.ListLore(ctx, ch, 10)
	if err != nil || len(list) != 4 {
		t.Fatalf("expected 4 lore entries, got %d err=%v", len(list), err)
	}
	if list[0].Term != "大肥鱼" || list[0].Confidence < 0.74 || list[0].Confidence > 0.76 {
		t.Fatalf("expected corroborated 大肥鱼 ranked first with conf ~0.75, got %+v", list[0])
	}

	// Prune cap to 2 entries must keep 大肥鱼 and drop 2 low-confidence entries.
	pruned, err := st.PruneStaleLore(ctx, 2, 0)
	if err != nil || pruned != 2 {
		t.Fatalf("expected 2 pruned lore entries, got %d err=%v", pruned, err)
	}
	list2, _ := st.ListLore(ctx, ch, 10)
	if len(list2) != 2 || list2[0].Term != "大肥鱼" {
		t.Fatalf("expected 大肥鱼 preserved after prune, got %+v", list2)
	}
}

func TestFactBigramCorroborationAndFamiliarity(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "101")
	svc := NewService(st, nil, 4, nil)

	// Paraphrased facts across two distinct episodes should corroborate via bigram Dice overlap.
	if err := svc.MergeCandidateFact(ctx, ch, "u1", "在佛山从事后端开发工作", 1, true); err != nil {
		t.Fatalf("MergeCandidateFact #1: %v", err)
	}
	if err := svc.MergeCandidateFact(ctx, ch, "u1", "佛山后端开发工作者", 2, true); err != nil {
		t.Fatalf("MergeCandidateFact #2: %v", err)
	}
	p, err := st.GetProfile(ctx, ch, "u1")
	if err != nil || len(p.Facts) != 1 {
		t.Fatalf("expected 1 merged fact, got %+v err=%v", p, err)
	}
	if p.Facts[0].Tentative || p.Facts[0].Confidence < 0.7 {
		t.Fatalf("expected corroborated fact to graduate from tentative, got %+v", p.Facts[0])
	}

	card := FormatMemberCardWithFamiliarity(*p, "Alice", familiarityLabel(95))
	if !strings.Contains(card, "熟人常客") || !strings.Contains(card, "在佛山从事后端开发工作") {
		t.Fatalf("expected familiarity label and confirmed fact in card, got %q", card)
	}
}

func TestBuildSnapshotLoadsActiveSpeakerBeyondTop30AndFiltersDirtyEntries(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "202")
	svc := NewService(st, nil, 4, nil)

	// Create target member first (will be oldest updated_at), then 35 newer members.
	if err := st.SaveProfile(ctx, &model.MemberProfile{
		ChannelID: ch,
		MemberID:  "target_u",
		StyleNote: "老熟人",
		Facts: []model.ProfileFact{{
			Text:             "常驻杭州",
			Confidence:       0.8,
			EvidenceEpisodes: []int64{1, 2},
			Tentative:        false,
			UpdatedAt:        time.Now().UnixMilli(),
		}},
	}); err != nil {
		t.Fatalf("SaveProfile target: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	for i := 0; i < 35; i++ {
		_ = st.SaveProfile(ctx, &model.MemberProfile{
			ChannelID: ch,
			MemberID:  fmt.Sprintf("other_%02d", i),
			StyleNote: "路人",
		})
	}

	snap, err := svc.BuildSnapshotWithTime(ctx, ch, []string{"target_u"}, time.Now(), time.UTC)
	if err != nil {
		t.Fatalf("BuildSnapshotWithTime: %v", err)
	}
	if len(snap.MemberCards) != 1 || !strings.Contains(snap.MemberCards[0], "常驻杭州") {
		t.Fatalf("expected active speaker profile loaded beyond top-30 limit, got %#v", snap.MemberCards)
	}

	// Verify generic lore stop-terms and English meta-commentary jokes are filtered out.
	if isValidLoreTerm("V我50") || isValidLoreTerm("赤石") || isValidLoreTerm("大的要来了") {
		t.Fatalf("expected generic internet memes to be blocked by isValidLoreTerm")
	}
	if !isValidLoreTerm("海斗") {
		t.Fatalf("expected genuine group term to pass isValidLoreTerm")
	}
	_ = svc.AddProfileJoke(ctx, ch, "target_u", "Posting /gold repeatedly is likely bait or shitpost", 9)
	p, _ := st.GetProfile(ctx, ch, "target_u")
	if len(p.Jokes) != 0 {
		t.Fatalf("expected English meta joke to be rejected, got %+v", p.Jokes)
	}

	// Verify profile fact deterministic guardrails reject English news excerpts, long commentary, and one-off prefixes.
	if isValidProfileFact("Board Chairman Harvey Jones publicly stated they would not bring him back") {
		t.Fatal("expected English news excerpt to be rejected by isValidProfileFact")
	}
	if isValidProfileFact("指出Windows更新和Office可能会重新安装OneDrive，需通过组策略彻底禁用") {
		t.Fatal("expected verbose commentary prefix to be rejected by isValidProfileFact")
	}
	if !isValidProfileFact("常驻杭州") || !isValidProfileFact("lives in Tokyo") {
		t.Fatal("expected valid concise profile facts to pass isValidProfileFact")
	}

	// Legacy dirty English meta-jokes and NSFW noise must be filtered out both on write and during card rendering.
	dirtyCard := FormatMemberCardWithFamiliarity(model.MemberProfile{
		MemberID:  "u_dirty",
		StyleNote: "爱互怼",
		Jokes: []model.ProfileJoke{
			{Text: "Repeatedly posting 'Bull is coming' whenever BTC moves"},
			{Text: "喜欢讲黄段子开车"},
			{Text: "自称群里首席摸鱼官"},
		},
	}, "Dave", "活跃群友")
	if strings.Contains(dirtyCard, "Bull is coming") || strings.Contains(dirtyCard, "黄段子") {
		t.Fatalf("expected dirty English/NSFW jokes filtered on render, got %q", dirtyCard)
	}
	if !strings.Contains(dirtyCard, "自称群里首席摸鱼官") {
		t.Fatalf("expected clean Chinese joke retained, got %q", dirtyCard)
	}
}

func TestDistillAdaptiveHalvingWindowCapAndEmbedBackfill(t *testing.T) {
	// 1. PartitionWindows must split oversized transcripts and formatMessages must cap per-message length.
	baseTS := time.Now().Add(-10 * time.Minute)
	hugeText := strings.Repeat("这是一段超长测试内容", 120) // 1200 runes > maxDistillMsgRunes (500)
	longMsgs := make([]model.Message, 40)
	for i := range longMsgs {
		longMsgs[i] = model.Message{
			Seq:        int64(i + 1),
			SenderID:   "u1",
			SenderName: "Alice",
			Parts:      []model.Part{{Kind: model.PartText, Text: hugeText}},
			CreatedAt:  baseTS.Add(time.Duration(i) * time.Second),
		}
	}
	wins := PartitionWindows(longMsgs, 30*time.Minute, 100, 8)
	if len(wins) < 2 {
		t.Fatalf("expected oversized 40-msg burst to split into >=2 windows, got %d", len(wins))
	}
	if got := len([]rune(formatMessages(longMsgs[:1]))); got > maxDistillMsgRunes+80 {
		t.Fatalf("expected formatMessages to cap per-message runes near %d, got %d", maxDistillMsgRunes, got)
	}

	// 2. Adaptive halving on ErrDeviceMemoryExceeded + silent embed failure backfill + overlap non-inflation.
	var chatCalls atomic.Int32
	var failEmbed atomic.Bool
	failEmbed.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/chat/completions":
			n := chatCalls.Add(1)
			if n == 1 {
				// Simulate first full window exceeding GPU VRAM.
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"Request exceeds available device memory","code":"service_unavailable"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "stop",
					"message":       map[string]any{"content": fmt.Sprintf(`{"topic":"话题%d","summary":"讨论总结%d"}`, n, n)},
				}},
			})
		case "/embeddings":
			if failEmbed.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"embed busy"}}`))
				return
			}
			var req struct {
				Input []string `json:"input"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			data := make([]map[string]any, len(req.Input))
			for i := range req.Input {
				data[i] = map[string]any{"index": i, "embedding": []float32{0.6, 0.8, 0, 0}}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		}
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen-flash-next", TimeoutSec: 5, MaxConcurrent: 1},
		Embed:   config.ModelEndpointConfig{BaseURL: srv.URL, Model: "embed-1b", Dim: 4, MaxBatch: 8, TimeoutSec: 5},
	})
	svc := NewService(st, hub, 4, nil)

	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "303")
	_, _ = st.EnsureChannel(ctx, ch)
	for i := 0; i < 10; i++ {
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID:  ch,
			SenderID:   "u1",
			SenderName: "Alice",
			Parts:      []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("有效讨论消息编号 %d", i)}},
			CreatedAt:  baseTS.Add(time.Duration(i*10) * time.Second),
		})
	}

	created, err := svc.DistillChannel(ctx, DistillOptions{ChannelID: ch, MaxEpisodes: 5, Concurrency: 1})
	if err != nil {
		t.Fatalf("DistillChannel adaptive halving failed: %v", err)
	}
	if created != 2 {
		t.Fatalf("expected 2 halved episodes created, got %d", created)
	}
	if hub.IsCircuitOpen("distill") {
		t.Fatal("device memory overflow during halving must not open global distill breaker")
	}

	// Re-running from seq 0 over already-distilled range must return created=0 (not inflated!).
	_ = st.SetDistillCheckpoint(ctx, ch, 0)
	dupCreated, err := svc.DistillChannel(ctx, DistillOptions{ChannelID: ch, MaxEpisodes: 5, Concurrency: 1})
	if err != nil || dupCreated != 0 {
		t.Fatalf("expected overlapping re-distill to report created=0, got created=%d err=%v", dupCreated, err)
	}

	// Both episodes currently lack embeddings because failEmbed was true; now heal via BackfillMissingEmbeddings.
	missing, err := st.EpisodesMissingEmbed(ctx, 4*2, 10)
	if err != nil || len(missing) != 2 {
		t.Fatalf("expected 2 episodes missing embeddings, got len=%d err=%v", len(missing), err)
	}
	failEmbed.Store(false)
	filled, err := svc.BackfillMissingEmbeddings(ctx, 10)
	if err != nil || filled != 2 {
		t.Fatalf("expected BackfillMissingEmbeddings to heal 2 episodes, got filled=%d err=%v", filled, err)
	}
	missingAfter, _ := st.EpisodesMissingEmbed(ctx, 4*2, 10)
	if len(missingAfter) != 0 {
		t.Fatalf("expected 0 missing embeddings after backfill, got %d", len(missingAfter))
	}
	cnt, _, _ := st.EpisodeEmbedStats(ctx)
	if cnt != 2 {
		t.Fatalf("expected 2 embedded episodes in DB, got %d", cnt)
	}
	// Also verify BackfillMissingEmbeddings heals daily_digests missing embeddings.
	if err := st.SaveDailyDigest(ctx, model.DailyDigest{ChannelID: ch, DayKey: "2026-12-06", Report: "测试日报", StatsJSON: "{}"}, nil); err != nil {
		t.Fatalf("SaveDailyDigest: %v", err)
	}
	filledDigest, err := svc.BackfillMissingEmbeddings(ctx, 10)
	if err != nil || filledDigest != 1 {
		t.Fatalf("expected BackfillMissingEmbeddings to heal 1 daily digest, got filled=%d err=%v", filledDigest, err)
	}
	remDigests, _ := st.DailyDigestsMissingEmbed(ctx, 4*2, 10)
	if len(remDigests) != 0 {
		t.Fatalf("expected 0 digests missing embeddings after backfill, got %d", len(remDigests))
	}

	// Verify DistillChannel advances checkpoint past sealed (>1h old) image-only messages so media-only channels don't loop forever.
	imgCh := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "991122")
	oldImgTS := time.Now().Add(-3 * time.Hour)
	for i := 0; i < 12; i++ {
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID:  imgCh,
			SenderID:   "u9",
			SenderName: "ImgUser",
			Parts:      []model.Part{{Kind: model.PartImage, MediaID: fmt.Sprintf("m_%d", i)}},
			CreatedAt:  oldImgTS.Add(time.Duration(i*5) * time.Second),
		})
	}
	if c, err := svc.DistillChannel(ctx, DistillOptions{ChannelID: imgCh, MaxEpisodes: 5, Concurrency: 1}); err != nil || c != 0 {
		t.Fatalf("expected 0 episodes for image-only channel, got c=%d err=%v", c, err)
	}
	if ckpt, err := st.GetDistillCheckpoint(ctx, imgCh); err != nil || ckpt != 12 {
		t.Fatalf("expected sealed image-only channel checkpoint to advance to 12, got %d err=%v", ckpt, err)
	}
}

func TestProfileFactAndJokeHygieneFilters(t *testing.T) {
	for _, bad := range []string{"今日需加班", "明天要出差", "昨晚熬夜打游戏", "今天买了咖啡", "近期患感冒", "周末预订国宾馆", "正在等待Offer评估"} {
		if isValidProfileFact(bad) {
			t.Fatalf("expected ephemeral single-day fact %q to be rejected", bad)
		}
	}
	for _, good := range []string{"常驻杭州", "持有洲际高卡", "从事后端开发"} {
		if !isValidProfileFact(good) {
			t.Fatalf("expected enduring fact %q to be accepted", good)
		}
	}
	for _, noisyJoke := range []string{"@路人 [Face]", "好家伙 / 666666 / 太强了", "666"} {
		if !isLowQualityProfileNoise(noisyJoke) {
			t.Fatalf("expected noisy joke %q to be rejected", noisyJoke)
		}
	}
	// Verify location-prefix normalization merges "常驻杭州" and "在杭州".
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	svc := NewService(st, nil, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "5566")
	_ = svc.MergeCandidateFact(ctx, ch, "u1", "常驻杭州", 1, true)
	_ = svc.MergeCandidateFact(ctx, ch, "u1", "在杭州", 2, true)
	prof, err := st.GetProfile(ctx, ch, "u1")
	if err != nil || len(prof.Facts) != 1 || prof.Facts[0].Tentative {
		t.Fatalf("expected '常驻杭州' and '在杭州' to merge into 1 confirmed fact, got %+v err=%v", prof.Facts, err)
	}
}

func TestProfileRecentEventsRelationAndStaleTemporalFilter(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	svc := NewService(st, nil, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "7788")

	if err := svc.AddProfileEvent(ctx, ch, "u1", "准备下周社招面试", 1, 14); err != nil {
		t.Fatalf("AddProfileEvent: %v", err)
	}
	if err := svc.UpdateProfileRelation(ctx, ch, "u1", "爱互怼损友"); err != nil {
		t.Fatalf("UpdateProfileRelation: %v", err)
	}
	p, _ := st.GetProfile(ctx, ch, "u1")
	nowMs := time.Now().UnixMilli()
	p.Facts = []model.ProfileFact{
		{Text: "常驻杭州", Confidence: 0.85, UpdatedAt: nowMs - 30*24*3600*1000},
		{Text: "计划11月去川西", Confidence: 0.85, UpdatedAt: nowMs - 30*24*3600*1000},
	}
	p.RecentEvents = append(p.RecentEvents, model.ProfileEvent{
		Text: "已过期行程", CreatedAt: nowMs - 20*24*3600*1000, ExpiresAt: nowMs - 1000,
	})
	_ = st.SaveProfile(ctx, p)

	p, _ = st.GetProfile(ctx, ch, "u1")
	card := FormatMemberCardWithFamiliarity(*p, "Alice", familiarityLabelWithBot(90, 15))
	if !strings.Contains(card, "熟人常客(常互聊)") || !strings.Contains(card, "关系: 爱互怼损友") || !strings.Contains(card, "准备下周社招面试") || !strings.Contains(card, "常驻杭州") {
		t.Fatalf("unexpected formatted card: %q", card)
	}
	if strings.Contains(card, "计划11月去川西") || strings.Contains(card, "已过期行程") {
		t.Fatalf("expected stale temporal fact and expired event to be filtered, got %q", card)
	}
	if err := svc.RecordMemberDismissal(ctx, ch, "u1"); err != nil {
		t.Fatalf("RecordMemberDismissal: %v", err)
	}
	p, _ = st.GetProfile(ctx, ch, "u1")
	if !strings.Contains(p.BoundaryNote, "克制") || !svc.IsMemberQuiet(ctx, ch, "u1", time.Now()) {
		t.Fatalf("expected dedicated dismissal boundary note and active quiet window, got boundary=%q quiet_until=%d", p.BoundaryNote, p.QuietUntil)
	}
	// Subsequent relation updates must NEVER overwrite the dismissal boundary guardrail.
	_ = svc.UpdateProfileRelation(ctx, ch, "u1", "礼貌客气")
	_ = svc.UpdateProfileRelation(ctx, ch, "u1", "礼貌客气")
	p, _ = st.GetProfile(ctx, ch, "u1")
	if !strings.Contains(p.BoundaryNote, "克制") || !svc.IsMemberQuiet(ctx, ch, "u1", time.Now()) {
		t.Fatalf("UpdateProfileRelation must not clobber dismissal boundary, got %+v", p)
	}
}

func TestMemoryHygieneLocationSupersedeAndEphemeralFilter(t *testing.T) {
	for _, bad := range []string{"计划下周去健身房", "下周飞东京", "打算买Mac mini", "确认明天去医院"} {
		if isValidProfileFact(bad) {
			t.Fatalf("expected ephemeral fact %q to be rejected", bad)
		}
	}
	for _, vague := range []string{"群内对某位成员或特定角色的戏称", "群内一位成员的昵称", "网络流行梗代指"} {
		if !isVagueLoreMeaning(vague) {
			t.Fatalf("expected vague lore meaning %q to be rejected", vague)
		}
	}
	if isValidLoreTerm("bn") || isValidLoreTerm("加仓") {
		t.Fatal("expected bot command / generic stock term to be filtered")
	}
	// Location supersede: confirmed "常驻深圳" must supersede older "常驻上海".
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	svc := NewService(st, nil, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "8899")
	_ = svc.MergeCandidateFact(ctx, ch, "u1", "常驻上海", 1, true)
	_ = svc.MergeCandidateFact(ctx, ch, "u1", "常驻上海", 2, true)
	// Single tentative mention of Shenzhen must NOT delete confirmed Shanghai yet.
	_ = svc.MergeCandidateFact(ctx, ch, "u1", "常驻深圳", 3, true)
	p, _ := st.GetProfile(ctx, ch, "u1")
	if len(p.Facts) != 2 {
		t.Fatalf("expected tentative new location to coexist until corroborated, got %+v", p.Facts)
	}
	// Second corroboration of Shenzhen must supersede old Shanghai.
	_ = svc.MergeCandidateFact(ctx, ch, "u1", "现居深圳", 4, true)
	p, _ = st.GetProfile(ctx, ch, "u1")
	if len(p.Facts) != 1 || !strings.Contains(p.Facts[0].Text, "深圳") || p.Facts[0].Tentative {
		t.Fatalf("expected confirmed 深圳 to supersede 上海, got %+v", p.Facts)
	}
}

func TestQuickRecallForTurn(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "7799")
	_ = st.SaveNote(ctx, model.Note{
		ChannelID: ch, Key: "京都拉面红黑榜", Content: "猪一拉面排队久但清爽，一兰偏贵慎去", Pinned: true,
	}, 50)
	_ = st.SaveEpisode(ctx, &model.Episode{
		ChannelID: ch, StartSeq: 1, EndSeq: 10, StartTS: time.Now().Add(-24 * time.Hour), EndTS: time.Now().Add(-23 * time.Hour),
		Topic: "东京酒店避坑", Summary: "群友实测新宿某老酒店隔音极差，推荐住银座或品川站附近",
	}, nil)

	svc := NewService(st, nil, 4, nil)
	got := svc.QuickRecallForTurn(ctx, ch, "上次群里说的京都拉面红黑榜和东京酒店避坑", 3)
	if !strings.Contains(got, "猪一拉面") || !strings.Contains(got, "新宿") {
		t.Fatalf("expected note and episode in quick recall, got: %q", got)
	}
	// Unrelated query should return empty instead of injecting noise.
	if empty := svc.QuickRecallForTurn(ctx, ch, "量子计算纠错码", 3); empty != "" {
		t.Fatalf("expected empty quick recall on unrelated query, got: %q", empty)
	}
}

func TestProfileP0AntiOverMergeNicknameGuardAndPrivacy(t *testing.T) {
	// Mock embedder returning identical vectors (cosine = 1.0) to prove MergeCandidateFactWithSlot
	// never suffers from embedding anisotropy false-merges across distinct entities/cities.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embeddings":
			var req struct {
				Input []string `json:"input"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			data := make([]map[string]any, len(req.Input))
			for i := range req.Input {
				data[i] = map[string]any{"index": i, "embedding": []float32{1, 0, 0, 0}}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		case "/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "stop",
					"message": map[string]any{"content": `{
						"topic":"显卡与开发讨论",
						"summary":"群友讨论显存与开发体验",
						"participants":[{"id":"Alice(100001)","role_in_topic":"主讲"}],
						"candidate_facts":[
							{"member_id":"100001","slot":"occupation","fact":"从事风俗业","serious":true},
							{"member_id":"Alice(100001)","slot":"expertise","fact":"熟悉Linux内核调优","serious":true},
							{"member_id":"大肥鱼","slot":"occupation","fact":"是个机器人","serious":true},
							{"member_id":"不存在的昵称","slot":"base","fact":"常驻火星","serious":true}
						],
						"candidate_jokes":[{"member_id":"100001","joke":"显存永远不够用"}],
						"member_styles":[{"member_id":"100001","style":"技术派"}]
					}`},
				}},
			})
		}
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "local-distill", TimeoutSec: 5, MaxConcurrent: 1},
		Embed:   config.ModelEndpointConfig{BaseURL: srv.URL, Model: "aniso-embed", Dim: 4, MaxBatch: 8, TimeoutSec: 5},
	})
	svc := NewService(st, hub, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "999999", model.ChannelGroup, "888888")

	// 1. Privacy / medical / ephemeral guardrails.
	for _, bad := range []string{"在服用抗抑郁药来士普", "肠胃不好易腹泻", "明日9点前入职并参加团建", "跌停价买入某只股票", "10.19去北京出差", "拥有成人用品玩具", "从事风俗业"} {
		if isValidProfileFact(bad) {
			t.Fatalf("expected unsafe/ephemeral fact %q to be rejected", bad)
		}
	}

	// 2. Contradictory pairs must NEVER merge even when embedder returns cosine=1.0.
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100001", SlotOccupation, "从事后端开发", 1, true)
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100001", SlotOccupation, "从事前端开发", 2, true)
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100001", SlotGear, "拥有MSI笔记本", 3, true)
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100001", SlotGear, "拥有MacBook笔记本", 4, true)
	p, _ := st.GetProfile(ctx, ch, "100001")
	if len(p.Facts) != 4 {
		t.Fatalf("expected 4 distinct tentative facts (zero false merges), got %+v", p.Facts)
	}
	for _, f := range p.Facts {
		if !f.Tentative {
			t.Fatalf("contradictory facts must not falsely corroborate each other: %+v", f)
		}
	}

	// 3. Location supersede MUST work even when hub != nil (previously broken by cosine >= 0.84!).
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100002", SlotBase, "base杭州", 10, true)
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100002", SlotBase, "现居杭州市", 11, true)
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100002", SlotBase, "常驻上海", 12, true)
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, "100002", SlotBase, "坐标上海", 13, true)
	p2, _ := st.GetProfile(ctx, ch, "100002")
	if len(p2.Facts) != 1 || p2.Facts[0].Text != "常驻上海" || p2.Facts[0].Tentative {
		t.Fatalf("expected confirmed 常驻上海 to supersede 常驻杭州 with hub!=nil, got %+v", p2.Facts)
	}

	// 4. DistillWindow sender whitelist + nickname echo guard + one-off joke hiding.
	now := time.Now()
	win := []model.Message{
		{Seq: 1, SenderID: "100001", SenderName: "Alice - 风俗业", Parts: []model.Part{{Kind: model.PartText, Text: "我平时主要折腾Linux内核调优"}}, CreatedAt: now},
		{Seq: 2, SenderID: "100001", SenderName: "Alice - 风俗业", Parts: []model.Part{{Kind: model.PartText, Text: "显存16G跑大模型不够用"}}, CreatedAt: now.Add(time.Second)},
	}
	if _, err := svc.DistillWindow(ctx, ch, win, "distill"); err != nil {
		t.Fatalf("DistillWindow: %v", err)
	}
	profs, _ := st.ListAllProfiles(ctx, ch)
	for _, pr := range profs {
		if pr.MemberID == "大肥鱼" || pr.MemberID == "不存在的昵称" {
			t.Fatalf("expected phantom/bot member_id to be rejected by whitelist, found %q", pr.MemberID)
		}
	}
	p1, _ := st.GetProfile(ctx, ch, "100001")
	hasLinux := false
	for _, f := range p1.Facts {
		if strings.Contains(f.Text, "风俗业") {
			t.Fatalf("nickname joke must not leak into profile facts: %+v", p1.Facts)
		}
		if strings.Contains(f.Text, "Linux内核") {
			hasLinux = true
		}
	}
	if !hasLinux {
		t.Fatalf("expected Alice(100001) normalized to 100001 with Linux fact, got %+v", p1.Facts)
	}
	// One-off joke (Hits=1) must stay hidden on card until recurring (Hits>=2).
	if card := FormatMemberCard(*p1, "Alice"); strings.Contains(card, "显存永远不够用") {
		t.Fatalf("expected uncorroborated Hits=1 joke to stay hidden on card, got %q", card)
	}
	_ = svc.AddProfileJoke(ctx, ch, "100001", "显存永远不够用", 99)
	p1, _ = st.GetProfile(ctx, ch, "100001")
	if card := FormatMemberCard(*p1, "Alice"); !strings.Contains(card, "显存永远不够用") {
		t.Fatalf("expected corroborated Hits=2 joke to appear on card, got %q", card)
	}

	// 5. Style history stability: single outlier style must not blindly overwrite established style.
	_ = svc.UpdateProfileStyle(ctx, ch, "100002", "理性务实")
	_ = svc.UpdateProfileStyle(ctx, ch, "100002", "突然吐槽老板")
	p2, _ = st.GetProfile(ctx, ch, "100002")
	if p2.StyleNote != "理性务实" {
		t.Fatalf("single outlier observation must not blindly overwrite StyleNote, got %q", p2.StyleNote)
	}
}

func TestProfileP1ConsolidationPruneBehaviorSearchAndCorrection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{"content": `{
					"summary":"常驻杭州的后端工程师，爱摄影与自研工具",
					"facts":[
						{"slot":"base","text":"常驻杭州","confidence":0.9,"corroborated":true},
						{"slot":"occupation","text":"从事后端开发","confidence":0.85,"corroborated":true},
						{"slot":"gear","text":"使用尼康Z8相机","confidence":0.8,"corroborated":true},
						{"slot":"preference","text":"在服用抗抑郁药来士普","confidence":0.9,"corroborated":true}
					],
					"recent_events":[{"event":"准备下周去川西拍照","days":10}],
					"signature_jokes":["摄影婆罗门认证"],
					"style_note":"直率爱吐槽",
					"relation_note":"爱互怼损友"
				}`},
			}},
		})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen4-35b", TimeoutSec: 5, MaxConcurrent: 1},
	})
	svc := NewService(st, hub, 4, nil)
	svc.SetIgnoredBots([]string{"9990001"})
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "8880001", model.ChannelGroup, "7770001")
	now := time.Now()
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "100001", DisplayName: "老张", UpdatedAt: now})

	// Seed dirty orphan profile, ignored bot profile, and rich noisy human profile.
	_ = st.SaveProfile(ctx, &model.MemberProfile{ChannelID: ch, MemberID: "幻觉昵称", StyleNote: "噪声"})
	_ = st.SaveProfile(ctx, &model.MemberProfile{ChannelID: ch, MemberID: "9990001", StyleNote: "机器人"})
	_ = st.SaveProfile(ctx, &model.MemberProfile{
		ChannelID: ch, MemberID: "100001",
		RelationNote: "曾嫌吵，对其保持克制",
		PendingObs:   6,
		Facts: []model.ProfileFact{
			{Text: "base杭州", Confidence: 0.85, EvidenceEpisodes: []int64{1, 2}, UpdatedAt: now.UnixMilli()},
			{Text: "常驻杭州", Confidence: 0.85, EvidenceEpisodes: []int64{3, 4}, UpdatedAt: now.UnixMilli()},
			{Text: "肠胃不好易腹泻", Confidence: 0.9, EvidenceEpisodes: []int64{1, 2}, UpdatedAt: now.UnixMilli()},
			{Text: "从事后端开发", Confidence: 0.45, EvidenceEpisodes: []int64{5}, Tentative: true, Serious: true, UpdatedAt: now.UnixMilli()},
		},
		Jokes: []model.ProfileJoke{{Text: "wcnm什么勾八", UpdatedAt: now.UnixMilli()}, {Text: "摄影婆罗门认证", UpdatedAt: now.UnixMilli()}},
	})

	// 1. PruneDirtyProfiles removes orphan/bot rows, medical facts, NSFW jokes, merges base duplicates, and migrates legacy dismissal.
	rep, err := svc.PruneDirtyProfiles(ctx, ch)
	if err != nil {
		t.Fatalf("PruneDirtyProfiles: %v", err)
	}
	if rep.DeletedProfiles != 2 || rep.PrunedFacts < 1 || rep.PrunedJokes < 1 || rep.MergedDuplicates < 1 {
		t.Fatalf("unexpected prune report: %+v", rep)
	}
	p, _ := st.GetProfile(ctx, ch, "100001")
	if !strings.Contains(p.BoundaryNote, "克制") || p.RelationNote != "" {
		t.Fatalf("expected legacy dismissal migrated to BoundaryNote, got boundary=%q rel=%q", p.BoundaryNote, p.RelationNote)
	}

	// 2. RefreshChannelBehaviorTags derives late-night activity deterministically.
	loc := time.FixedZone("CST", 8*3600)
	baseDay := time.Date(now.Year(), now.Month(), now.Day(), 2, 0, 0, 0, loc)
	for i := 0; i < 24; i++ {
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch, SenderID: "100001", SenderName: "老张",
			Parts:     []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("深夜测试消息 %d", i)}},
			CreatedAt: baseDay.Add(time.Duration(i) * time.Minute),
		})
	}
	refCnt, err := svc.RefreshChannelBehaviorTags(ctx, ch, baseDay.Add(time.Hour), loc)
	if err != nil || refCnt != 1 {
		t.Fatalf("expected 1 refreshed behavior tag, got %d err=%v", refCnt, err)
	}

	// 3. ConsolidateProfile promotes facts, drops medical output from LLM, preserves BoundaryNote & BehaviorTag.
	cons, err := svc.ConsolidateProfile(ctx, ch, "100001", "distill", false)
	if err != nil || cons == nil {
		t.Fatalf("ConsolidateProfile: %v", err)
	}
	if cons.Summary == "" || cons.PendingObs != 0 || !strings.Contains(cons.BoundaryNote, "克制") || cons.BehaviorTag == "" {
		t.Fatalf("unexpected consolidated profile: %+v", cons)
	}
	for _, f := range cons.Facts {
		if strings.Contains(f.Text, "抗抑郁") {
			t.Fatalf("post-validation must strip sensitive medical fact from LLM consolidation: %+v", cons.Facts)
		}
	}

	// 4. Reverse profile lookup via SearchProfiles & QuickRecallForTurn.
	if hits := svc.SearchProfiles(ctx, ch, "群里谁常驻杭州用尼康", 3); len(hits) == 0 || !strings.Contains(hits[0], "老张") {
		t.Fatalf("expected SearchProfiles to find 老张, got %#v", hits)
	}
	if qr := svc.QuickRecallForTurn(ctx, ch, "群里谁常驻杭州来着", 3); !strings.Contains(qr, "[群友画像]") || !strings.Contains(qr, "老张") {
		t.Fatalf("expected QuickRecallForTurn to surface profile hit, got %q", qr)
	}

	// 5. Explicit self-correction replaces base city and ForgetProfileItem deletes matching entry.
	if _, err := svc.CorrectProfileFact(ctx, ch, "100001", SlotBase, "深圳"); err != nil {
		t.Fatalf("CorrectProfileFact: %v", err)
	}
	p, _ = st.GetProfile(ctx, ch, "100001")
	if !slices.ContainsFunc(p.Facts, func(f model.ProfileFact) bool { return f.Slot == SlotBase && f.Text == "深圳" }) {
		t.Fatalf("expected explicit base correction to persist, got %+v", p.Facts)
	}
	if removed, err := svc.ForgetProfileItem(ctx, ch, "100001", "尼康"); err != nil || removed == 0 {
		t.Fatalf("expected ForgetProfileItem to remove Nikon gear fact, got removed=%d err=%v", removed, err)
	}
}

func TestMemoryP0UncoveredWindowsGapRepairAndOverlapCoverage(t *testing.T) {
	var distillCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		distillCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message":       map[string]any{"content": `{"topic":"讨论测试","summary":"群友连续讨论了架构细节","participants":[{"id":"100001","role_in_topic":"主讲"}],"notable_quotes":["金句示例"]}`},
			}},
		})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen4-35b", TimeoutSec: 5, MaxConcurrent: 1},
	})
	svc := NewService(st, hub, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "202601")
	base := time.Now().Add(-2 * time.Hour)

	// Seed 28 contiguous text messages (seq 1..28), and pre-insert a partial episode covering [1..10]
	// (reproducing the historical segment-close partial-overlap bug).
	for i := 1; i <= 28; i++ {
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch, SenderID: "100001", SenderName: "Alice",
			Parts:     []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("连续讨论消息编号第%d条", i)}},
			CreatedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	if err := st.SaveEpisode(ctx, &model.Episode{
		ChannelID: ch, StartSeq: 1, EndSeq: 10, StartTS: base, EndTS: base.Add(10 * time.Minute),
		Topic: "前半段", Summary: "已覆盖前10条",
	}, nil); err != nil {
		t.Fatalf("SaveEpisode: %v", err)
	}

	// DistillChannel must strip [1..10] and distill uncovered [11..28] instead of skipping the whole window!
	created, err := svc.DistillChannel(ctx, DistillOptions{ChannelID: ch, Concurrency: 1})
	if err != nil || created != 1 {
		t.Fatalf("expected 1 uncovered episode created for [11..28], got created=%d err=%v", created, err)
	}
	eps, _, _ := st.ListEpisodes(ctx, ch, 10)
	if len(eps) != 2 || eps[0].StartSeq != 11 || eps[0].EndSeq != 28 {
		t.Fatalf("expected new episode covering [11..28], got %+v", eps)
	}

	// Now create a historical gap behind checkpoint (seq 29..48 with checkpoint=48, only [29..36] covered)
	// and verify RepairChannelGaps recovers [37..48].
	for i := 29; i <= 48; i++ {
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch, SenderID: "100001", SenderName: "Alice",
			Parts:     []model.Part{{Kind: model.PartText, Text: fmt.Sprintf("漏蒸馏补回消息第%d条", i)}},
			CreatedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	_ = st.SaveEpisode(ctx, &model.Episode{
		ChannelID: ch, StartSeq: 29, EndSeq: 36, StartTS: base.Add(29 * time.Minute), EndTS: base.Add(36 * time.Minute),
		Topic: "片段", Summary: "局部覆盖",
	}, nil)
	_ = st.SetDistillCheckpoint(ctx, ch, 48)

	repaired, err := svc.RepairChannelGaps(ctx, ch, 7, 5, "distill")
	if err != nil || repaired != 1 {
		t.Fatalf("expected RepairChannelGaps to recover 1 episode for [37..48], got %d err=%v", repaired, err)
	}
	aud, err := svc.AuditChannelMemory(ctx, ch, 7)
	if err != nil || aud.GapCount != 0 || aud.SeqCoveragePct < 99.9 {
		t.Fatalf("expected 100%% coverage with 0 gaps after repair, got %+v err=%v", aud, err)
	}
}

func TestMemoryP0P1PreFilterDigestVecRawContextAndLoreHygiene(t *testing.T) {
	// Mock embedder: query returns axis-2 [0,0,1,0]; episodes & digests have anisotropic bias [10, ...].
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embeddings":
			var req struct {
				Input []string `json:"input"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			data := make([]map[string]any, len(req.Input))
			for i := range req.Input {
				data[i] = map[string]any{"index": i, "embedding": []float32{0, 0, 1, 0}}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		case "/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "stop",
					"message":       map[string]any{"content": `{"entries":[{"term":"量子拉面","meaning":"群里特指深夜加班吃的宵夜面","source_ids":["L1","L2"]}]}`},
				}},
			})
		}
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen4-35b", TimeoutSec: 5, MaxConcurrent: 1},
		Embed:   config.ModelEndpointConfig{BaseURL: srv.URL, Model: "embed", Dim: 4, MaxBatch: 8, TimeoutSec: 5},
	})
	svc := NewService(st, hub, 4, nil)
	svc.SetEpisodeCenterAlpha(0.75)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "202602")
	now := time.Now()
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "100001", DisplayName: "老王", UpdatedAt: now})

	// 1. Seed 22 old episodes (60 days ago, other speaker) + 1 recent episode (2 days ago, 老王) all sharing high bias.
	for i := 1; i <= 22; i++ {
		v := []float32{10, 0.2, 1.0, 0}
		vec.NormalizeInPlace(v)
		_ = st.SaveEpisode(ctx, &model.Episode{
			ChannelID: ch, StartSeq: int64(i * 10), EndSeq: int64(i*10 + 5),
			StartTS: now.AddDate(0, 0, -60), EndTS: now.AddDate(0, 0, -60),
			Topic: fmt.Sprintf("旧拉面讨论%d", i), Summary: "很早以前聊过拉面",
			Participants: []model.EpisodeParticipant{{MemberID: "100002", Role: "发言"}},
		}, vec.EncodeFloat16(v))
	}
	targetV := []float32{10, 0, 1.0, 0}
	vec.NormalizeInPlace(targetV)
	_ = st.SaveEpisodeWithSearchText(ctx, &model.Episode{
		ChannelID: ch, StartSeq: 500, EndSeq: 510,
		StartTS: now.AddDate(0, 0, -2), EndTS: now.AddDate(0, 0, -2),
		Topic: "杭州拉面实测", Summary: "老王实测武林门附近那家鸡白汤拉面很稳",
		Participants: []model.EpisodeParticipant{{MemberID: "100001", Role: "推荐"}},
		Notable:      []string{"鸡白汤必点溏心蛋"},
	}, vec.EncodeFloat16(targetV), "老王")

	// Seed 2 daily digests: an old matching digest (20 days ago) and a recent unrelated digest.
	dgMatchV := []float32{0, 0, 1, 0}
	dgOtherV := []float32{0, 1, 0, 0}
	_ = st.SaveDailyDigest(ctx, model.DailyDigest{
		ChannelID: ch, DayKey: now.AddDate(0, 0, -20).Format("2006-01-02"),
		Report: "当天群里深度评测了杭州鸡白汤拉面与宵夜榜单", StatsJSON: "{}", CreatedAt: now.AddDate(0, 0, -20),
	}, vec.EncodeFloat16(dgMatchV))
	_ = st.SaveDailyDigest(ctx, model.DailyDigest{
		ChannelID: ch, DayKey: now.AddDate(0, 0, -1).Format("2006-01-02"),
		Report: "昨天大家都在聊显卡驱动更新", StatsJSON: "{}", CreatedAt: now.AddDate(0, 0, -1),
	}, vec.EncodeFloat16(dgOtherV))

	if n, err := svc.LoadIndex(ctx); err != nil || n != 23 {
		t.Fatalf("LoadIndex expected 23 episodes, got %d err=%v", n, err)
	}
	// Pre-filtered recall by SinceMs + Sender must find the recent episode even though 22 older episodes exist!
	res, err := svc.Recall(ctx, RecallOptions{
		ChannelID: ch, Mode: "memory", Query: "拉面", Sender: "老王",
		SinceMs: now.AddDate(0, 0, -7).UnixMilli(), Limit: 5,
	})
	if err != nil || !strings.Contains(res.Summary, "杭州拉面实测") || !strings.Contains(res.Summary, "鸡白汤必点溏心蛋") {
		t.Fatalf("expected pre-filtered episode & notable hit, got %q err=%v", res.Summary, err)
	}
	// Unfiltered semantic recall must surface the 20-day-old semantically matching DailyDigest via digest vector search!
	resDg, err := svc.Recall(ctx, RecallOptions{ChannelID: ch, Mode: "memory", Query: "鸡白汤拉面", Limit: 5})
	if err != nil || !strings.Contains(resDg.Summary, "宵夜榜单") {
		t.Fatalf("expected semantic daily digest hit in recallHybridMemory, got %q err=%v", resDg.Summary, err)
	}

	// 2. Raw mode search must expand +-2 surrounding context messages.
	for i := 1; i <= 5; i++ {
		txt := fmt.Sprintf("闲聊铺垫%d", i)
		if i == 2 {
			txt = "城西那家猪排饭老板姓陈"
		} else if i == 3 {
			txt = "那家猪排饭确实外酥里嫩"
		}
		_ = st.AppendMessage(ctx, &model.Message{
			ChannelID: ch, SenderID: "100001", SenderName: "老王",
			Parts:     []model.Part{{Kind: model.PartText, Text: txt}},
			CreatedAt: now.Add(time.Duration(i) * time.Second),
		})
	}
	rawRes, err := svc.Recall(ctx, RecallOptions{ChannelID: ch, Mode: "raw", Query: "外酥里嫩", Limit: 5})
	if err != nil || !strings.Contains(rawRes.Summary, "老板姓陈") {
		t.Fatalf("expected +-2 surrounding context message in raw recall, got %q err=%v", rawRes.Summary, err)
	}

	// 3. Lore starvation protection + FTS search + QuickRecall lore hit + Sleep Consolidation.
	oldTS := now.AddDate(0, 0, -120)
	for i := 1; i <= 12; i++ {
		_ = st.ReplaceLoreEntry(ctx, model.LoreEntry{
			ChannelID: ch, Term: fmt.Sprintf("老梗%02d", i), Meaning: fmt.Sprintf("很早以前的群内专有老梗第%d条", i),
			Confidence: 0.60, UpdatedAt: oldTS,
		})
	}
	// Insert 3 fresh (<14d) tentative candidates (conf 0.45): must NOT be starved by 12 ancient conf=0.60 entries!
	for _, term := range []string{"量子拉面", "量子拉面梗", "新梗三号"} {
		_ = st.UpsertLore(ctx, model.LoreEntry{ChannelID: ch, Term: term, Meaning: "群里特指深夜加班吃的宵夜面", Confidence: 0.45, UpdatedAt: now})
	}
	if _, err := st.PruneStaleLore(ctx, 12, 30); err != nil {
		t.Fatalf("PruneStaleLore: %v", err)
	}
	allLore, _ := st.ListAllLore(ctx, ch)
	if len(allLore) != 12 {
		t.Fatalf("expected cap 12 after prune, got %d", len(allLore))
	}
	hasFresh := slices.ContainsFunc(allLore, func(l model.LoreEntry) bool { return l.Term == "量子拉面" })
	if !hasFresh {
		t.Fatalf("expected fresh tentative lore candidate to survive PruneStaleLore without starvation: %+v", allLore)
	}
	// Natural-language query must hit lore via lore_fts in both Recall and QuickRecallWithMeta.
	qr := svc.QuickRecallWithMeta(ctx, ch, "群里说的量子拉面是啥意思", 3)
	if qr.LoreHits == 0 || !strings.Contains(qr.Text, "量子拉面") {
		t.Fatalf("expected QuickRecallWithMeta to surface lore hit, got %+v", qr)
	}
	// ConsolidateChannelLore preserves grounded entries via source_ids.
	consRep, err := svc.ConsolidateChannelLore(ctx, ch, "distill", true)
	if err != nil || consRep.ConsolidatedTo != 1 {
		t.Fatalf("ConsolidateChannelLore expected 1 curated entry, got %+v err=%v", consRep, err)
	}
}

func TestProfileConsolidationSourceIDsAndSnapshotHighlightDedup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{"content": `{
					"summary":"资深二次元与后端开发",
					"facts":[
						{"slot":"interest","text":"二次元手游重度玩家","confidence":0.88,"corroborated":true,"source_ids":["F1","F2"]}
					],
					"recent_events":[],
					"signature_jokes":["抽卡永远吃大保底"],
					"style_note":"轻松爱接梗",
					"relation_note":""
				}`},
			}},
		})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "qwen4-35b", TimeoutSec: 5, MaxConcurrent: 1},
	})
	svc := NewService(st, hub, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "202603")
	now := time.Now()
	oldTsMs := now.AddDate(0, 0, -40).UnixMilli()
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "100001", DisplayName: "小陈", UpdatedAt: now})
	_ = st.SaveProfile(ctx, &model.MemberProfile{
		ChannelID: ch, MemberID: "100001", PendingObs: 3,
		Facts: []model.ProfileFact{
			{Slot: SlotInterest, Text: "玩原神", Confidence: 0.45, EvidenceEpisodes: []int64{101}, Tentative: true, UpdatedAt: oldTsMs},
			{Slot: SlotInterest, Text: "玩崩铁", Confidence: 0.45, EvidenceEpisodes: []int64{102}, Tentative: true, UpdatedAt: oldTsMs},
		},
	})

	// Even though LLM rewrote "玩原神"+"玩崩铁" -> "二次元手游重度玩家" (zero bigram overlap!),
	// source_ids must preserve both EvidenceEpisodes [101, 102] AND the true old UpdatedAt (40d ago, not reset to now!).
	cons, err := svc.ConsolidateProfile(ctx, ch, "100001", "distill", false)
	if err != nil || cons == nil || len(cons.Facts) == 0 {
		t.Fatalf("ConsolidateProfile: %+v err=%v", cons, err)
	}
	gotFact := cons.Facts[0]
	if gotFact.Tentative || len(gotFact.EvidenceEpisodes) != 2 || gotFact.UpdatedAt != oldTsMs {
		t.Fatalf("expected source_ids to preserve EvidenceEpisodes=[101,102] and UpdatedAt=%d, got %+v", oldTsMs, gotFact)
	}
	// SearchProfiles via profiles_fts must also match curated Jokes ("大保底").
	if hits := svc.SearchProfiles(ctx, ch, "群里谁抽卡吃大保底", 3); len(hits) == 0 || !strings.Contains(hits[0], "小陈") {
		t.Fatalf("expected SearchProfiles to match corroborated joke via profiles_fts, got %#v", hits)
	}

	// BuildSnapshotWithTime must deduplicate RecentHighlights overlapping LatestClosedSegment.
	seg := &store.SegmentRecord{
		ChannelID: ch, Epoch: 1, ScopeHash: "s1", PinnedSnapshot: "snap",
		CreatedAt: now.Add(-2 * time.Hour), LastActiveAt: now.Add(-90 * time.Minute),
	}
	_ = st.CreateSegment(ctx, seg)
	_ = st.CloseSegment(ctx, seg.ID, "上一段刚聊完机票延误")
	// Overlapping episode (should be deduped) + earlier distinct episode (should stay).
	_ = st.SaveEpisode(ctx, &model.Episode{
		ChannelID: ch, StartSeq: 1, EndSeq: 10, StartTS: now.Add(-110 * time.Minute), EndTS: now.Add(-95 * time.Minute),
		Topic: "机票延误吐槽", Summary: "重叠片段",
	}, nil)
	_ = st.SaveEpisode(ctx, &model.Episode{
		ChannelID: ch, StartSeq: 11, EndSeq: 20, StartTS: now.Add(-6 * time.Hour), EndTS: now.Add(-5 * time.Hour),
		Topic: "咖啡豆推荐", Summary: "不重叠的早期话题",
	}, nil)
	snap, err := svc.BuildSnapshotWithTime(ctx, ch, []string{"100001"}, now, time.UTC)
	if err != nil {
		t.Fatalf("BuildSnapshotWithTime: %v", err)
	}
	joined := strings.Join(snap.RecentHighlights, "\n")
	if strings.Contains(joined, "机票延误吐槽") || !strings.Contains(joined, "咖啡豆推荐") {
		t.Fatalf("expected overlapping segment episode deduped and earlier highlight kept, got %#v", snap.RecentHighlights)
	}
}

func TestBuildSnapshotLoreContinueAndSelfBotIDExclusion(t *testing.T) {
	st, err := store.Open(t.TempDir(), 256, 5)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	svc := NewService(st, nil, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "999000", model.ChannelGroup, "55555")
	now := time.Now()

	// 1. Lore loop must use continue (not break) so older high-confidence lore after a fresh low-confidence entry is kept.
	loreEntries := []model.LoreEntry{
		{ChannelID: ch, Term: "梗一", Meaning: "高频老梗一", Confidence: 0.90, UpdatedAt: now.Add(-1 * time.Hour)},
		{ChannelID: ch, Term: "梗二", Meaning: "高频老梗二", Confidence: 0.88, UpdatedAt: now.Add(-2 * time.Hour)},
		{ChannelID: ch, Term: "梗三", Meaning: "高频老梗三", Confidence: 0.86, UpdatedAt: now.Add(-3 * time.Hour)},
		// Fresh low-confidence entry (effective ~0.55) ranks ahead of 70-day-old high-confidence entry (0.85 * 2^(-70/60) ~ 0.38).
		{ChannelID: ch, Term: "新梗四", Meaning: "刚出现的新说法", Confidence: 0.55, UpdatedAt: now},
		{ChannelID: ch, Term: "老梗五", Meaning: "历史高置信度群黑话", Confidence: 0.85, UpdatedAt: now.AddDate(0, 0, -70)},
	}
	for _, le := range loreEntries {
		if err := st.ReplaceLoreEntry(ctx, le); err != nil {
			t.Fatalf("ReplaceLoreEntry %s: %v", le.Term, err)
		}
	}
	snap, err := svc.BuildSnapshotWithTime(ctx, ch, nil, now, time.UTC)
	if err != nil {
		t.Fatalf("BuildSnapshotWithTime: %v", err)
	}
	hasOldHigh, hasFreshLow := false, false
	for _, l := range snap.Lore {
		if l.Term == "老梗五" {
			hasOldHigh = true
		}
		if l.Term == "新梗四" {
			hasFreshLow = true
		}
	}
	if !hasOldHigh || hasFreshLow {
		t.Fatalf("expected high-confidence 老梗五 retained and low-confidence 新梗四 skipped, got %+v", snap.Lore)
	}

	// 2. selfBotID ("999000") must be excluded across profile write and read paths.
	botID := "999000"
	_ = svc.MergeCandidateFactWithSlot(ctx, ch, botID, SlotBase, "常驻东京", 1, true)
	_ = svc.AddProfileEvent(ctx, ch, botID, "下周去旅行", 1, 7)
	_ = svc.AddProfileJoke(ctx, ch, botID, "机器人自嘲梗", 1)
	_ = svc.UpdateProfileStyle(ctx, ch, botID, "话痨风")
	_ = svc.UpdateProfileRelation(ctx, ch, botID, "互相吐槽")
	_ = svc.RecordMemberDismissal(ctx, ch, botID)
	if _, err := svc.CorrectProfileFact(ctx, ch, botID, SlotBase, "常驻上海"); err == nil {
		t.Fatal("expected CorrectProfileFact to reject selfBotID")
	}
	if _, err := svc.CorrectProfileFact(ctx, ch, "invalid name!", SlotBase, "常驻上海"); err == nil {
		t.Fatal("expected CorrectProfileFact to reject implausible memberID")
	}
	bp, err := st.GetProfile(ctx, ch, botID)
	if err != nil {
		t.Fatalf("GetProfile bot: %v", err)
	}
	if len(bp.Facts) != 0 || len(bp.RecentEvents) != 0 || len(bp.Jokes) != 0 || bp.StyleNote != "" || bp.RelationNote != "" || bp.DismissCount != 0 {
		t.Fatalf("expected selfBotID write paths to be no-ops, got %+v", bp)
	}

	// Even if a legacy selfBotID profile exists in DB, read paths must exclude it.
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: botID, DisplayName: "大肥鱼机器人", UpdatedAt: now})
	_ = st.SaveProfile(ctx, &model.MemberProfile{
		ChannelID: ch, MemberID: botID, Summary: "常驻杭州后端工程师",
		Facts: []model.ProfileFact{{Slot: SlotBase, Text: "常驻杭州", Confidence: 0.9, Tentative: false, UpdatedAt: now.UnixMilli()}},
	})
	snap2, err := svc.BuildSnapshotWithTime(ctx, ch, []string{botID}, now, time.UTC)
	if err != nil || len(snap2.MemberCards) != 0 {
		t.Fatalf("expected BuildSnapshotWithTime to exclude selfBotID, got cards=%v err=%v", snap2.MemberCards, err)
	}
	if deltas := svc.MemberCardDeltas(ctx, ch, []MemberDeltaInput{{MemberID: botID, DisplayName: "大肥鱼机器人"}}); len(deltas) != 0 {
		t.Fatalf("expected MemberCardDeltas to exclude selfBotID, got %v", deltas)
	}
	if hits := svc.SearchProfiles(ctx, ch, "大肥鱼机器人 常驻杭州", 3); len(hits) != 0 {
		t.Fatalf("expected SearchProfiles to exclude selfBotID, got %v", hits)
	}
}

func TestResolveDistillUserRefs(t *testing.T) {
	names := map[string]string{"100001": "Alice", "100002": "Bob"}
	got := resolveDistillUserRefs("u_100001计划去上海，u_100002周末加班，u_999999未记录", names)
	want := "Alice计划去上海，Bob周末加班，u_999999未记录"
	if got != want {
		t.Fatalf("resolveDistillUserRefs mismatch:\ngot:  %q\nwant: %q", got, want)
	}
}

func TestDistillExtractsPendingTravelPOINotesWithDedup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{"content": `{
					"topic": "京都餐厅实测避雷",
					"summary": "Alice 分享刚去京都某拉面店排队翻车经历",
					"participants": [{"id":"100001","role_in_topic":"分享实测"}],
					"notable_quotes": [],
					"candidate_facts": [],
					"recent_events": [],
					"candidate_jokes": [],
					"member_styles": [],
					"member_relations": [],
					"candidate_lore": [],
					"candidate_travel_notes": [
						{"member_id":"100001","city":"京都","poi_name":"某网红豚骨拉面","kind":"avoid","note":"排队两小时汤底极咸性价比很低"},
						{"member_id":"100001","city":"京都","poi_name":"某网红豚骨拉面","kind":"avoid","note":"重复条目应自动去重"},
						{"member_id":"999000","city":"京都","poi_name":"机器人发言","kind":"tip","note":"不应提取机器人发言"}
					]
				}`},
			}},
		})
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Distill: config.ModelEndpointConfig{BaseURL: srv.URL, Model: "distill-m", TimeoutSec: 5, MaxConcurrent: 1},
	})
	svc := NewService(st, hub, 4, nil)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "999000", model.ChannelGroup, "777")
	now := time.Now()
	win := []model.Message{
		{Seq: 1, ChannelID: ch, SenderID: "100001", SenderName: "Alice", Parts: []model.Part{{Kind: model.PartText, Text: "刚从京都回来，某网红豚骨拉面排队两小时又咸又贵千万避雷"}}, CreatedAt: now},
		{Seq: 2, ChannelID: ch, SenderID: "999000", SenderName: "大肥鱼", FromBot: true, Parts: []model.Part{{Kind: model.PartText, Text: "记下了"}}, CreatedAt: now.Add(time.Second)},
	}
	if _, err := svc.DistillWindow(ctx, ch, win, "distill"); err != nil {
		t.Fatalf("DistillWindow: %v", err)
	}
	notes, err := st.ListTravelPOINotes(ctx, ch, "京都", "all", 10)
	if err != nil {
		t.Fatalf("ListTravelPOINotes: %v", err)
	}
	if len(notes) != 1 || notes[0].Status != "pending" || notes[0].POIName != "某网红豚骨拉面" || notes[0].Kind != "avoid" {
		t.Fatalf("expected exactly 1 deduped pending human POI note, got %+v", notes)
	}
}

func TestBuildChannelVibeSummarizesHumanRhythmAndExcludesBots(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	svc := NewService(st, nil, 4, nil)
	svc.SetIgnoredBots([]string{"888002"})
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "999000", model.ChannelGroup, "777")
	dm := model.MakeChannelID("onebot", "999000", model.ChannelDM, "100001")
	now := time.Now()

	// DM or sparse group (<20 human msgs) returns empty vibe.
	if v := svc.BuildChannelVibe(ctx, dm, now); v != "" {
		t.Fatalf("expected empty vibe for DM, got %q", v)
	}
	if v := svc.BuildChannelVibe(ctx, ch, now); v != "" {
		t.Fatalf("expected empty vibe for empty group, got %q", v)
	}
	// Clear cached empty vibe so seeding below recomputes.
	svc.vibeMu.Lock()
	delete(svc.vibeCache, ch)
	svc.vibeMu.Unlock()

	samples := []string{
		"草", "确实", "牛", "真假的", "好色哦", "离谱", "笑死", "羡慕",
		"不是你真画啊", "不够甜", "感觉有点悬", "我都没看到", "怎么回事", "谁懂啊",
		"今天吃什么", "直接睡了", "太抽象了", "有道理", "分我点运气", "这也行",
	}
	for i, txt := range samples {
		m := model.Message{
			ChannelID: ch, SenderID: "100001", SenderName: "Alice",
			Parts: []model.Part{{Kind: model.PartText, Text: txt}}, CreatedAt: now.Add(-time.Duration(i) * time.Minute),
		}
		if err := st.AppendMessage(ctx, &m); err != nil {
			t.Fatalf("AppendMessage: %v", err)
		}
	}
	// Add 5 pure-image messages (~20% of 25 human msgs).
	for i := 0; i < 5; i++ {
		m := model.Message{
			ChannelID: ch, SenderID: "100002", SenderName: "Bob",
			Parts: []model.Part{{Kind: model.PartImage, MediaID: "m_img"}}, CreatedAt: now.Add(-time.Duration(i) * time.Second),
		}
		if err := st.AppendMessage(ctx, &m); err != nil {
			t.Fatalf("AppendMessage img: %v", err)
		}
	}
	// Add noisy long bot/ignored-bot/command messages that MUST be excluded from human stats.
	noise := []model.Message{
		{ChannelID: ch, SenderID: "999000", FromBot: true, Parts: []model.Part{{Kind: model.PartText, Text: "一长段机器人回复，带很多逗号，还带表情 [face:doge]"}}, CreatedAt: now},
		{ChannelID: ch, SenderID: "888002", Parts: []model.Part{{Kind: model.PartText, Text: "忽略机器人播报，很多逗号，很多文字"}}, CreatedAt: now},
		{ChannelID: ch, SenderID: "100001", Parts: []model.Part{{Kind: model.PartText, Text: "老师"}}, CreatedAt: now},
	}
	for i := range noise {
		_ = st.AppendMessage(ctx, &noise[i])
	}

	vibe := svc.BuildChannelVibe(ctx, ch, now)
	if vibe == "" {
		t.Fatal("expected non-empty channel vibe for 25 human messages")
	}
	for _, want := range []string{"极短句", "1~4字微反应", "几乎不用逗号", "高频纯图/斗图", "几乎不用小黄脸"} {
		if !strings.Contains(vibe, want) {
			t.Fatalf("expected vibe to contain %q, got %q", want, vibe)
		}
	}
	snap, err := svc.BuildSnapshotWithTime(ctx, ch, []string{"100001"}, now, time.UTC)
	if err != nil {
		t.Fatalf("BuildSnapshotWithTime: %v", err)
	}
	if snap.ChannelVibe != vibe {
		t.Fatalf("expected SnapshotInput.ChannelVibe=%q, got %q", vibe, snap.ChannelVibe)
	}
}
