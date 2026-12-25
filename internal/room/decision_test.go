package room

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
)

func boolPtr(v bool) *bool { return &v }

func newDecisionTestRoom(t *testing.T, handler http.HandlerFunc) (*Room, *config.Config, func()) {
	t.Helper()
	srv := httptest.NewServer(handler)
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		srv.Close()
		t.Fatalf("open store: %v", err)
	}
	cfg := &config.Config{
		Timezone: "UTC",
		Models: config.ModelsConfig{
			Primary:  config.ModelEndpointConfig{BaseURL: srv.URL + "/v1beta/openai", APIKey: "k", Model: "gemini-4-hydrogen"},
			Fast:     config.ModelEndpointConfig{BaseURL: srv.URL + "/v1", APIKey: "k", Model: "fast-model"},
			Decision: config.ModelEndpointConfig{Enabled: boolPtr(true), BaseURL: srv.URL + "/v1beta", APIKey: "k", Model: "gemini-decision-2", TimeoutSec: 5},
		},
		Policy: config.PolicyConfig{
			Nicknames:         []string{"fatfish"},
			GateIncludeImages: true,
			Decision: config.DecisionPolicyConfig{
				Enabled:              boolPtr(true),
				ProactiveReplyThresh: 0.62,
				ProactiveReactThresh: 0.55,
				NightReplyThresh:     0.80,
				LinkReplyThresh:      0.72,
				BystanderReplyThresh: 0.58,
				AnnoyedThresh:        0.70,
				RoutingTimeoutMs:     2000,
			},
			Advisory: config.AdvisoryConfig{
				Enabled:         boolPtr(true),
				ReasoningEffort: "medium",
			},
		},
	}
	pol, err := policy.NewEngine(cfg.Policy)
	if err != nil {
		_ = st.Close()
		srv.Close()
		t.Fatalf("policy engine: %v", err)
	}
	mgr := NewManager(Dependencies{
		Store:  st,
		Policy: pol,
		Hub:    infer.NewHub(cfg.Models),
	})
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "20001")
	r := newRoom(mgr, ch)
	return r, cfg, func() {
		_ = st.Close()
		srv.Close()
	}
}

func TestRunProactiveGateDecisionEmojiDedupAndAnnoyed(t *testing.T) {
	var mode atomic.Int32
	var sawMultimodal atomic.Bool
	r, cfg, cleanup := newDecisionTestRoom(t, func(w http.ResponseWriter, req *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		if parts, ok := body["input"].([]any); ok && len(parts) == 2 {
			sawMultimodal.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		switch mode.Load() {
		case 0: // React with 182 highest, but 182 is in recentReactEmojis -> must pick 271
			_, _ = w.Write([]byte(`{"answers":{
				"worth_reply":{"type":"noul","noul":0.25,"confidence":0.75},
				"worth_react":{"type":"noul","noul":0.78,"confidence":0.78},
				"emoji":{"type":"choice","choice":"182","probabilities":{"182":0.60,"271":0.35,"76":0.05},"confidence":0.60},
				"talking_to_other":{"type":"noul","noul":0.10,"confidence":0.90},
				"user_annoyed":{"type":"noul","noul":0.05,"confidence":0.95}
			}}`))
		case 1: // Annoyed user -> ignore + annoyed=true
			_, _ = w.Write([]byte(`{"answers":{
				"worth_reply":{"type":"noul","noul":0.80,"confidence":0.80},
				"worth_react":{"type":"noul","noul":0.30,"confidence":0.70},
				"talking_to_other":{"type":"noul","noul":0.10,"confidence":0.90},
				"user_annoyed":{"type":"noul","noul":0.85,"confidence":0.85}
			}}`))
		case 2: // Night mode suppresses borderline reply (0.70 < 0.80), while daytime botSleeping allows 0.70 reply
			_, _ = w.Write([]byte(`{"answers":{
				"worth_reply":{"type":"noul","noul":0.70,"confidence":0.70},
				"worth_react":{"type":"noul","noul":0.40,"confidence":0.60},
				"talking_to_other":{"type":"noul","noul":0.10,"confidence":0.90},
				"user_annoyed":{"type":"noul","noul":0.05,"confidence":0.95}
			}}`))
		}
	})
	defer cleanup()

	// Store a tiny valid image blob to verify multimodal attachment in gate.
	png1x1 := []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
		0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
		0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
		0x44, 0xae, 0x42, 0x60, 0x82,
	}
	blob, err := r.blobs().PutImage(png1x1)
	if err != nil {
		t.Fatalf("PutImage: %v", err)
	}
	trig := triggerState{
		kind:              "proactive",
		proactive:         true,
		reactAllowed:      true,
		recentReactEmojis: []string{"182"},
		msg: model.Message{
			SenderName: "Alice",
			Parts: []model.Part{
				{Kind: model.PartText, Text: "look at this cat"},
				{Kind: model.PartImage, SHA256: blob.SHA256, MimeType: blob.MimeType},
			},
		},
	}

	dec, annoyed, venting, ok := r.runProactiveGateDecision(context.Background(), trig, cfg, "Alice: look at this cat")
	if !ok || annoyed || venting || dec != "react:271" {
		t.Fatalf("got dec=%q annoyed=%v venting=%v ok=%v, want react:271", dec, annoyed, venting, ok)
	}
	if !sawMultimodal.Load() {
		t.Fatalf("expected multimodal image payload in proactive gate request")
	}

	mode.Store(1)
	dec, annoyed, _, ok = r.runProactiveGateDecision(context.Background(), trig, cfg, "Alice: stop spamming")
	if !ok || !annoyed || dec != "ignore" {
		t.Fatalf("expected annoyed suppression, got dec=%q annoyed=%v ok=%v", dec, annoyed, ok)
	}

	mode.Store(2)
	trig.isLateNight = true
	trig.reactAllowed = false
	dec, annoyed, _, ok = r.runProactiveGateDecision(context.Background(), trig, cfg, "Alice: interesting")
	if !ok || annoyed || dec != "ignore" {
		t.Fatalf("expected night threshold to suppress 0.70 reply, got dec=%q", dec)
	}
	// Daytime group chat should NOT be locked out just because botSleeping=true in a distant travel timezone.
	trig.isLateNight = false
	trig.botSleeping = true
	dec, annoyed, _, ok = r.runProactiveGateDecision(context.Background(), trig, cfg, "Alice: interesting")
	if !ok || annoyed || dec != "reply" {
		t.Fatalf("expected daytime botSleeping to still allow 0.70 reply, got dec=%q", dec)
	}
}

func TestResolveTurnRouteHybridBehavior(t *testing.T) {
	adv := config.AdvisoryConfig{Enabled: boolPtr(true), ReasoningEffort: "medium"}

	// 1. Playful finance banter suppresses regex false positive.
	dom, eff, recall := resolveTurnRoute(AdvisoryDomainFinance, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainNone, domainProb: 0.88, tier: "none", tierProb: 0.90, seriousness: 0.30, needRecall: 0.05,
	}, adv, "none")
	if dom != AdvisoryDomainNone || eff != "none" || recall {
		t.Fatalf("banter should stay casual: dom=%q eff=%q recall=%v", dom, eff, recall)
	}

	// 2. Screenshot + short text ("咋办") upgrades to tech advisory even when regex missed.
	dom, eff, recall = resolveTurnRoute(AdvisoryDomainNone, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainTech, domainProb: 0.91, tier: "medium", tierProb: 0.85, seriousness: 1.80, needRecall: 0.15, hasImage: true,
	}, adv, "none")
	if dom != AdvisoryDomainTech || eff != "medium" || !recall {
		t.Fatalf("expected tech advisory upgrade: dom=%q eff=%q recall=%v", dom, eff, recall)
	}

	// 2b. Light advisory with casualEffort="minimal" stays pinned to "medium" to avoid a 3rd KV shard,
	// whereas casualEffort="low" may downgrade to "low" to share the casual shard.
	dom, eff, _ = resolveTurnRoute(AdvisoryDomainNone, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainTravel, domainProb: 0.85, tier: "low", tierProb: 0.80, seriousness: 1.30,
	}, adv, "minimal")
	if dom != AdvisoryDomainTravel || eff != "medium" {
		t.Fatalf("expected advisory effort pinned to medium under casual=minimal, got dom=%q eff=%q", dom, eff)
	}
	dom, eff, _ = resolveTurnRoute(AdvisoryDomainNone, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainTravel, domainProb: 0.85, tier: "low", tierProb: 0.80, seriousness: 1.30,
	}, adv, "low")
	if dom != AdvisoryDomainTravel || eff != "low" {
		t.Fatalf("expected advisory effort to share low shard under casual=low, got dom=%q eff=%q", dom, eff)
	}

	// 3. Casual moderate factual question upgrades "none" -> "low", while keeping "minimal" pinned
	// so Gemini 4 / Helium implicit KV prefix cache stays warm across casual turns.
	dom, eff, recall = resolveTurnRoute(AdvisoryDomainNone, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainNone, domainProb: 0.80, tier: "low", tierProb: 0.60, seriousness: 0.95, needRecall: 0.75,
	}, adv, "none")
	if dom != AdvisoryDomainNone || eff != "low" || !recall {
		t.Fatalf("expected casual none -> low effort + recall: dom=%q eff=%q recall=%v", dom, eff, recall)
	}
	dom, eff, recall = resolveTurnRoute(AdvisoryDomainNone, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainNone, domainProb: 0.80, tier: "low", tierProb: 0.60, seriousness: 0.95, needRecall: 0.75,
	}, adv, "minimal")
	if dom != AdvisoryDomainNone || eff != "minimal" || !recall {
		t.Fatalf("expected casual minimal to stay pinned + recall: dom=%q eff=%q recall=%v", dom, eff, recall)
	}
	if !shouldSkipDecisionRouting(triggerState{kind: "mention", msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "在吗"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected <=8-rune casual greeting '在吗' to skip remote decision routing")
	}

	// 4. shouldSkipDecisionRouting fast-paths trivial short banter/pokes while keeping questions, images & recall cues routed.
	if !shouldSkipDecisionRouting(triggerState{kind: "poke", msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "戳了你一下"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected poke to skip remote decision routing")
	}
	if !shouldSkipDecisionRouting(triggerState{kind: "thread", msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "哈哈真的假的"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected trivial short banter to skip remote decision routing")
	}
	if shouldSkipDecisionRouting(triggerState{kind: "mention", msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "咋办"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected short help cue '咋办' not to skip decision routing")
	}
	if shouldSkipDecisionRouting(triggerState{kind: "mention", msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "成都吃啥"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected short food ask '成都吃啥' not to skip decision routing")
	}
	if shouldSkipDecisionRouting(triggerState{kind: "mention", msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "老三板门槛"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected concise rule ask '老三板门槛' not to skip decision routing")
	}
	dom, _, _ = resolveTurnRoute(AdvisoryDomainNone, false, turnDecisionRoute{
		ok: true, domain: AdvisoryDomainTravel, domainProb: 0.72, tier: "low", tierProb: 0.70, seriousness: 1.05,
	}, adv, "minimal")
	if dom != AdvisoryDomainTravel {
		t.Fatalf("expected high-confidence concise travel query to route to travel advisory, got %q", dom)
	}
	if shouldSkipDecisionRouting(triggerState{kind: "mention", msg: model.Message{Parts: []model.Part{{Kind: model.PartImage, MediaID: "m_1"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected image turn not to skip decision routing")
	}
	if shouldSkipDecisionRouting(triggerState{kind: "mention", advisoryDomain: AdvisoryDomainTravel, msg: model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "换一家"}}}}, AdvisoryDomainNone) {
		t.Fatal("expected active advisory follow-up not to skip decision routing")
	}
}

func TestDecisionSafetyStickerAndLinkGates(t *testing.T) {
	var route atomic.Int32
	r, cfg, cleanup := newDecisionTestRoom(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch route.Load() {
		case 0: // unsafe +1
			_, _ = w.Write([]byte(`{"answers":{"is_safe":{"type":"noul","noul":0.25,"confidence":0.75}}}`))
		case 1: // safe +1
			_, _ = w.Write([]byte(`{"answers":{"is_safe":{"type":"noul","noul":0.96,"confidence":0.96}}}`))
		case 2: // sticker rejected (screenshot)
			_, _ = w.Write([]byte(`{"answers":{
				"is_meme_sticker":{"type":"noul","noul":0.12,"confidence":0.88},
				"is_safe":{"type":"noul","noul":0.99,"confidence":0.99},
				"mood":{"type":"choice","choice":"speechless","probabilities":{"speechless":0.9},"confidence":0.9}
			}}`))
		case 3: // sticker approved
			_, _ = w.Write([]byte(`{"answers":{
				"is_meme_sticker":{"type":"noul","noul":0.93,"confidence":0.93},
				"is_safe":{"type":"noul","noul":0.98,"confidence":0.98},
				"mood":{"type":"choice","choice":"laugh","probabilities":{"laugh":0.9},"confidence":0.9}
			}}`))
		case 4: // risky link -> silent
			_, _ = w.Write([]byte(`{"answers":{
				"is_risky":{"type":"noul","noul":0.82,"confidence":0.82},
				"expand_mode":{"type":"choice","choice":"silent_only","probabilities":{"silent_only":0.85,"card_only":0.10,"expand_media":0.05},"confidence":0.85}
			}}`))
		case 5: // mundane link -> card_only
			_, _ = w.Write([]byte(`{"answers":{
				"is_risky":{"type":"noul","noul":0.05,"confidence":0.95},
				"expand_mode":{"type":"choice","choice":"card_only","probabilities":{"silent_only":0.05,"card_only":0.80,"expand_media":0.15},"confidence":0.80}
			}}`))
		}
	})
	defer cleanup()

	ctx := context.Background()
	route.Store(0)
	if r.checkPlusOneSafe(ctx, "edgy phrase") {
		t.Fatalf("expected unsafe +1 phrase blocked")
	}
	route.Store(1)
	if !r.checkPlusOneSafe(ctx, "确实") {
		t.Fatalf("expected safe +1 phrase allowed")
	}

	route.Store(2)
	if allow, _, _ := r.checkAutoCollectStickerDecision(ctx, cfg, []byte{1, 2, 3}, "image/jpeg"); allow {
		t.Fatalf("expected screenshot rejected by sticker gate")
	}
	route.Store(3)
	if allow, _, mood := r.checkAutoCollectStickerDecision(ctx, cfg, []byte{1, 2, 3}, "image/jpeg"); !allow || mood != "laugh" {
		t.Fatalf("expected meme approved with mood=laugh, got allow=%v mood=%q", allow, mood)
	}

	links := []parsedLink{{res: &parser.Result{Platform: "generic", Title: "test"}}}
	route.Store(4)
	if act := r.checkLinkPreviewDecision(ctx, "risky content", links, cfg); act != linkExpandSilent {
		t.Fatalf("expected linkExpandSilent, got %v", act)
	}
	route.Store(5)
	if act := r.checkLinkPreviewDecision(ctx, "ad video", links, cfg); act != linkExpandCardOnly {
		t.Fatalf("expected linkExpandCardOnly, got %v", act)
	}
}

func TestDecisionSafetyAndStickerFailClosedWhenCircuitsOpen(t *testing.T) {
	r, cfg, cleanup := newDecisionTestRoom(t, func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("decision endpoint down"))
	})
	defer cleanup()

	ctx := context.Background()
	// Trip the decision circuit breaker (3 consecutive failures).
	for range 3 {
		if r.checkPlusOneSafe(ctx, "hello") {
			t.Fatalf("expected +1 safety gate to fail closed on error")
		}
	}
	if r.mgr.Hub.CanDecide() {
		t.Fatalf("expected decision circuit open after 3 failures")
	}
	if !r.mgr.Hub.HasDecision() {
		t.Fatalf("expected HasDecision to remain true when circuit is open")
	}
	// With circuit open, both +1 safety and sticker auto-collect (including Room.autoCollectSticker) must fail closed.
	if r.checkPlusOneSafe(ctx, "unscreened phrase") {
		t.Fatalf("expected checkPlusOneSafe to fail closed when decision circuit is open")
	}
	if allow, _, _ := r.checkAutoCollectStickerDecision(ctx, cfg, []byte{1, 2, 3}, "image/jpeg"); allow {
		t.Fatalf("expected checkAutoCollectStickerDecision to fail closed when decision circuit is open")
	}
	cfg.Sticker.PackDir = t.TempDir()
	cfg.Sticker.DefaultPack = "test-pack"
	r.autoCollectSticker(ctx, cfg, tinyPNGBytes(), ".png", "", "")
	if rows, err := r.mgr.Store.ListStickers(ctx, "needs_review"); err != nil || len(rows) != 0 {
		t.Fatalf("expected autoCollectSticker to fail closed with 0 saved stickers when circuits open, got len=%d err=%v", len(rows), err)
	}
}

func TestAutoCollectStickerDedupBeforeDecisionAndCalibratedGate(t *testing.T) {
	var decCalls atomic.Int32
	var gateMode atomic.Int32
	r, cfg, cleanup := newDecisionTestRoom(t, func(w http.ResponseWriter, req *http.Request) {
		decCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch gateMode.Load() {
		case 0: // sticker approved
			_, _ = w.Write([]byte(`{"answers":{
				"is_meme_sticker":{"type":"noul","noul":0.94,"confidence":0.94},
				"is_safe":{"type":"noul","noul":0.99,"confidence":0.99},
				"mood":{"type":"choice","choice":"happy","probabilities":{"happy":0.9},"confidence":0.9}
			}}`))
		case 1: // p_other=0.71 >= 0.68 -> ignore
			_, _ = w.Write([]byte(`{"answers":{
				"worth_reply":{"type":"noul","noul":0.80,"confidence":0.80},
				"worth_react":{"type":"noul","noul":0.30,"confidence":0.70},
				"talking_to_other":{"type":"noul","noul":0.71,"confidence":0.71},
				"user_annoyed":{"type":"noul","noul":0.05,"confidence":0.95}
			}}`))
		case 2: // p_react=0.77 > p_reply=0.67 (gap 0.10 > 0.03) -> react instead of reply
			_, _ = w.Write([]byte(`{"answers":{
				"worth_reply":{"type":"noul","noul":0.67,"confidence":0.67},
				"worth_react":{"type":"noul","noul":0.77,"confidence":0.77},
				"emoji":{"type":"choice","choice":"271","probabilities":{"271":0.85,"76":0.15},"confidence":0.85},
				"talking_to_other":{"type":"noul","noul":0.10,"confidence":0.90},
				"user_annoyed":{"type":"noul","noul":0.05,"confidence":0.95}
			}}`))
		}
	})
	defer cleanup()

	ctx := context.Background()
	cfg.Sticker.PackDir = t.TempDir()
	cfg.Sticker.DefaultPack = "default"
	raw := tinyPNGBytes()
	// First call hits Decision API and saves sticker; second identical image MUST hit HasStickerSHA256 dedup before Decision API.
	r.autoCollectSticker(ctx, cfg, raw, ".png", "", "")
	r.autoCollectSticker(ctx, cfg, raw, ".png", "", "")
	if decCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 decision API call for duplicate sticker image, got %d", decCalls.Load())
	}
	if ps := r.mgr.PipelineStats(); ps.StickerAutoCollected != 1 || ps.StickerDedupSkipped != 1 {
		t.Fatalf("unexpected sticker stats: %+v", ps)
	}

	trig := triggerState{
		kind:         "proactive",
		proactive:    true,
		reactAllowed: true,
		msg:          model.Message{SenderName: "Bob", Parts: []model.Part{{Kind: model.PartText, Text: "哈哈"}}},
	}
	gateMode.Store(1)
	if dec, _, _, ok := r.runProactiveGateDecision(ctx, trig, cfg, "Bob: 哈哈"); !ok || dec != "ignore" {
		t.Fatalf("expected p_other=0.71 to suppress proactive reply, got dec=%q ok=%v", dec, ok)
	}
	gateMode.Store(2)
	if dec, _, _, ok := r.runProactiveGateDecision(ctx, trig, cfg, "Bob: 哈哈"); !ok || dec != "react:271" {
		t.Fatalf("expected p_react=0.77 > p_reply=0.67 to choose react:271, got dec=%q ok=%v", dec, ok)
	}
}

func TestDownscaleDecisionImagePreservesSmallPNGMime(t *testing.T) {
	rawPNG := tinyPNGBytes()
	out, mime := downscaleDecisionImage(rawPNG, "image/jpeg")
	if string(out) != string(rawPNG) {
		t.Fatalf("expected small PNG bytes to be returned unmodified")
	}
	if mime != "image/png" {
		t.Fatalf("expected detected MIME image/png for small PNG, got %q", mime)
	}
	out2, mime2 := downscaleDecisionImage(rawPNG, "")
	if string(out2) != string(rawPNG) || mime2 != "image/png" {
		t.Fatalf("expected image/png with empty fallback mime, got %q", mime2)
	}
}

func TestTrivialSegmentTurnAndScreenshotHeuristic(t *testing.T) {
	if !isTrivialSegmentTurn("[12:00] Alice(u1): 哈哈哈草", "[[sticker: 捂脸笑]]") {
		t.Fatal("expected single-turn pure sticker reply to skip fast summary")
	}
	if !isTrivialSegmentTurn("[12:00] Alice(u1): 晚安", "晚安") {
		t.Fatal("expected trivial <=8-rune banter to skip fast summary")
	}
	if isTrivialSegmentTurn("[12:00] Alice(u1): PPI为什么吓到股市", "上游成本涨了容易传导到CPI") {
		t.Fatal("expected substantive 1-turn Q&A NOT to be skipped")
	}
	if isTrivialSegmentTurn("[12:00] Alice(u1): 今天吃啥？", "吃面") {
		t.Fatal("expected question turn NOT to be skipped")
	}

	makePNG := func(w, h int) []byte {
		var buf bytes.Buffer
		_ = png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, w, h)))
		return buf.Bytes()
	}
	if !isLikelyScreenshotBytes(makePNG(1080, 2400)) {
		t.Fatal("expected 1080x2400 phone screenshot to be flagged")
	}
	if !isLikelyScreenshotBytes(makePNG(1920, 1080)) {
		t.Fatal("expected 1920x1080 desktop screenshot to be flagged")
	}
	if isLikelyScreenshotBytes(makePNG(512, 512)) {
		t.Fatal("expected 512x512 meme sticker NOT to be flagged as screenshot")
	}
}
