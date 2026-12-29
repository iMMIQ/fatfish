package room

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"math"
	"math/rand"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	maxDecisionImageBytes = 2 << 20
	maxDecisionImageDim   = 512
)

var decisionEmojiCriteria = map[string]string{
	"271": "吃瓜/围观/八卦/反转看戏",
	"179": "doge/狗头/调侃/反讽/玩梗",
	"76":  "赞/点赞/认可/厉害/实用分享",
	"66":  "爱心/可爱/猫狗萌宠/美食/暖心",
	"319": "比心/喜欢/支持/夸赞",
	"357": "裂开/明显翻车/惨案/离大谱",
	"182": "笑哭/真正爆笑/神回复/绝佳笑点",
}

var stickerMoodChoiceCriteria = map[string]string{
	"confused":   "疑惑/问号/歪头/懵/黑人问号",
	"laugh":      "大笑/爆笑/笑哭/偷笑/哈哈",
	"speechless": "无语/流汗/沉默/扶额/地铁老人",
	"gossip":     "吃瓜/围观/看戏/搬板凳",
	"sad":        "委屈/大哭/破防/裂开/心碎",
	"angry":      "生气/暴怒/拳头/砸桌/哈气",
	"happy":      "开心/点赞/庆祝/鼓掌/好耶",
	"lazy":       "摸鱼/躺平/摆烂/睡觉/困/咸鱼",
	"shocked":    "震惊/离谱/惊恐/绷不住/呆住",
	"cute":       "比心/贴贴/可爱/撒娇/萌宠/抱抱",
	"sarcastic":  "嫌弃/白眼/冷漠/斜眼/狗头/doge",
	"peek":       "探头/暗中观察/盯/好奇/偷看",
}

type turnDecisionRoute struct {
	ok              bool
	domain          AdvisoryDomain
	domainProb      float64
	tier            string
	tierProb        float64
	needRecall      float64
	needsLiveVerify float64
	seriousness     float64
	hasImage        bool
	latencyMs       int64
}

type linkExpandAction int

const (
	linkExpandAll linkExpandAction = iota
	linkExpandCardOnly
	linkExpandSilent
)

func (r *Room) decisionConfigured(cfg *config.Config) bool {
	return cfg != nil && r.mgr != nil && r.mgr.Hub != nil && r.mgr.Hub.HasDecision() && cfg.Policy.Decision.IsEnabled()
}

func (r *Room) decisionEnabled(cfg *config.Config) bool {
	return r.decisionConfigured(cfg) && r.mgr.Hub.CanDecide()
}

func imageFormatMime(format, fallback string) string {
	switch strings.ToLower(format) {
	case "png":
		return "image/png"
	case "webp":
		return "image/webp"
	case "gif":
		return "image/gif"
	case "jpeg", "jpg":
		return "image/jpeg"
	default:
		return cmp.Or(fallback, "image/jpeg")
	}
}

// downscaleDecisionImage produces a compact <=512px JPEG thumbnail (~25-45 KiB) for fast
// multimodal Decision API uploads without decoding or touching images already small enough.
func downscaleDecisionImage(raw []byte, mime string) ([]byte, string) {
	if len(raw) == 0 {
		return raw, mime
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(raw))
	detectedMime := imageFormatMime(format, mime)
	if err == nil && cfg.Width > 0 && cfg.Height > 0 {
		if cfg.Width <= maxDecisionImageDim && cfg.Height <= maxDecisionImageDim && len(raw) <= 96<<10 {
			return raw, detectedMime
		}
		if int64(cfg.Width)*int64(cfg.Height) > 36_000_000 {
			return raw, detectedMime
		}
	} else {
		return raw, cmp.Or(mime, "image/jpeg")
	}
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return raw, detectedMime
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= 0 || h <= 0 {
		return raw, detectedMime
	}
	nw, nh := w, h
	if m := max(w, h); m > maxDecisionImageDim {
		scale := float64(maxDecisionImageDim) / float64(m)
		nw, nh = max(1, int(math.Round(float64(w)*scale))), max(1, int(math.Round(float64(h)*scale)))
	}
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, b, draw.Src, nil)
	var out bytes.Buffer
	out.Grow(32 << 10)
	if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: 80}); err != nil {
		return raw, detectedMime
	}
	return out.Bytes(), "image/jpeg"
}

// loadMessageDecisionImage reads up to 1 canonical image or video storyboard blob from msg,
// returning a cached <=512px JPEG thumbnail for low-latency multimodal Decision uploads.
func (r *Room) loadMessageDecisionImage(msg model.Message) ([]byte, string) {
	blobs := r.blobs()
	if blobs == nil {
		return nil, ""
	}
	for _, p := range msg.Parts {
		if (p.Kind == model.PartImage || p.Kind == model.PartVideo) && p.SHA256 != "" && p.MimeType != "" {
			if r.mgr != nil {
				if cached, mime, ok := r.mgr.getDecisionThumb(p.SHA256); ok {
					return cached, mime
				}
			}
			data, err := os.ReadFile(blobs.PathFor(p.SHA256, p.MimeType))
			if err == nil && len(data) > 0 && len(data) <= maxDecisionImageBytes {
				thumb, tmime := downscaleDecisionImage(data, p.MimeType)
				if r.mgr != nil {
					r.mgr.putDecisionThumb(p.SHA256, thumb, tmime)
				}
				return thumb, tmime
			}
		}
	}
	return nil, ""
}

// buildDecisionInput builds either plain text or multimodal [text, image] input for Gemini Decisions API.
func buildDecisionInput(text string, imgBytes []byte, imgMime string) (string, []infer.DecisionInputPart) {
	if len(imgBytes) == 0 {
		return text, nil
	}
	return "", []infer.DecisionInputPart{
		infer.TextPart(text),
		infer.ImagePart(cmp.Or(imgMime, "image/jpeg"), imgBytes),
	}
}

// runProactiveGateDecision evaluates proactive reply/react/ignore, emoji distribution,
// bystander-targeting, user venting, and user annoyance in a single multimodal Decisions API pass.
func (r *Room) runProactiveGateDecision(ctx context.Context, trig triggerState, cfg *config.Config, transcript string) (decision string, annoyed bool, venting bool, ok bool) {
	if !r.decisionEnabled(cfg) {
		return "", false, false, false
	}
	botName := r.botDisplayName(cfg)
	isLink, isBystander := trig.kind == "link", trig.kind == "bystander"
	isRecallGossip, isPokeBystander := trig.kind == "recall_gossip", trig.kind == "poke_bystander"

	var imgBytes []byte
	var imgMime string
	if cfg.Policy.GateIncludeImages {
		imgBytes, imgMime = r.loadMessageDecisionImage(trig.msg)
	}

	var replyInst string
	switch {
	case isBystander:
		replyInst = fmt.Sprintf("你是 QQ 群友「%s」。你刚发完言，另一位群友紧接着发了最新消息：对方是否明显在顺着你刚才的话接茬、追问或调侃互动，值得简短自然地接一句？（另起话题或跟别人聊天选否）", botName)
	case isLink:
		replyInst = fmt.Sprintf("你是 QQ 群友「%s」。群友刚分享了一条链接（系统已展开预览）：这条内容是否特别有梗、有反转或明显戳中吐槽点，值得你顺口补一句 2~12 字短评？（普通资讯、平淡分享或营销内容选否）", botName)
	case isRecallGossip:
		replyInst = fmt.Sprintf("你是 QQ 群友「%s」。有群友刚刚撤回了一条消息（聊天记录里有撤回内容）：这条撤回是否属于日常口误/搞笑/立flag/吃瓜且不涉及敏感隐私（如密码、手机号、证件、真实矛盾冲突），值得你用 1~12 字含蓄俏皮调侃一句（不复述敏感原文）？", botName)
	case isPokeBystander:
		replyInst = fmt.Sprintf("你是 QQ 群友「%s」。群里有两位群友刚刚在互戳玩闹：现在气氛是否轻松好玩、值得你顺口插一句 2~10 字吃瓜调侃？（如果群里在聊正经事、低气压或太普通就选否）", botName)
	default:
		replyInst = fmt.Sprintf("你是 QQ 群友「%s」。最新消息（及附带图片，如有）是否有明显的接梗、吐槽、好玩共鸣点或聊到熟悉话题，让你顺口插一句 2~12 字短评很自然？（普通灌水、行情播报、纯技术排错、别人双人互聊，或涉及重病/癌症/亲友离世/严重焦虑受挫等沉重话题时一律选否，绝不抖机灵插嘴）", botName)
	}

	qs := map[string]infer.DecisionQuestion{
		"worth_reply":      infer.NoulQ(replyInst),
		"talking_to_other": infer.NoulQ("最新这条消息是否明显是发给其他某位群友（而非机器人）、或者属于两位群友之间机器人不应打断的私密/定向互聊？"),
		"user_annoyed":     infer.NoulQ("聊天记录里是否有群友对机器人流露出烦躁、嫌刷屏、嫌多嘴、或隐晦/直接要求机器人闭嘴别插话的情绪？"),
		"user_venting":     infer.NoulQ("最新消息发言人是否正明显表达真实烦躁、压力、委屈、难过、受挫，或正严肃聊重病/癌症/丧亲/失业/亏损等沉重话题（而非轻松自嘲玩梗）？"),
	}
	if trig.reactAllowed {
		reactQ := "最新消息（或图片/链接）是否有趣、好笑、吃瓜反转、可爱或有共鸣，值得悄悄贴一个贴切的 QQ 表情表态？（刷屏灌水、纯指令或完全平淡无聊内容选否）"
		if isPokeBystander {
			reactQ = "群友正在互戳玩闹，是否适合悄悄贴一个吃瓜/doge表情表示暗中围观？"
		}
		qs["worth_react"] = infer.NoulQ(reactQ)
		qs["emoji"] = infer.ChoiceQ("如果对最新消息贴一个 QQ 表情表态，最贴合当下语境和画面情绪的表情是哪一个？", decisionEmojiCriteria)
	}

	inputText, inputParts := buildDecisionInput(transcript, imgBytes, imgMime)
	resp, err := r.mgr.Hub.Decide(ctx, infer.DecisionRequest{
		InputText:       inputText,
		InputParts:      inputParts,
		Questions:       qs,
		Timeout:         4500 * time.Millisecond,
		FallbackTimeout: 8 * time.Second,
	})
	if err != nil {
		r.mgr.Logger.Debug("proactive gate decision failed, falling back to fast", "channel", r.ch, "trigger", trig.kind, "err", err)
		return "", false, false, false
	}

	pReply, _, _ := resp.Noul("worth_reply")
	pReact, _, _ := resp.Noul("worth_react")
	pOther, _, _ := resp.Noul("talking_to_other")
	pAnnoyed, _, _ := resp.Noul("user_annoyed")
	pVenting, _, _ := resp.Noul("user_venting")
	venting = pVenting >= 0.65

	annoyedThresh := cmp.Or(max(cfg.Policy.Decision.AnnoyedThresh, 0), 0.70)
	if pAnnoyed >= annoyedThresh {
		r.mgr.Logger.Info("proactive gate suppressed: user annoyance detected",
			"channel", r.ch, "trigger", trig.kind, "p_annoyed", fmt.Sprintf("%.2f", pAnnoyed), "latency_ms", resp.LatencyMs)
		return "ignore", true, venting, true
	}

	// Suppress interrupting private/other-directed exchanges (except recall_gossip & poke_bystander,
	// which inherently observe another member's action).
	if !isRecallGossip && !isPokeBystander && ((isBystander && pOther >= 0.65) || (!isBystander && pOther >= 0.68)) {
		r.mgr.Logger.Debug("proactive gate suppressed: talking to other",
			"channel", r.ch, "trigger", trig.kind, "p_other", fmt.Sprintf("%.2f", pOther), "latency_ms", resp.LatencyMs)
		return "ignore", false, venting, true
	}

	replyThresh := cmp.Or(max(cfg.Policy.Decision.ProactiveReplyThresh, 0), 0.62)
	reactThresh := cmp.Or(max(cfg.Policy.Decision.ProactiveReactThresh, 0), 0.55)
	if r.mgr.Policy != nil {
		replyThresh = r.mgr.Policy.DecisionReplyThresh(r.ch)
		reactThresh = r.mgr.Policy.DecisionReactThresh(r.ch)
	}
	switch {
	case isLink:
		replyThresh = max(replyThresh, cmp.Or(max(cfg.Policy.Decision.LinkReplyThresh, 0), 0.72))
	case isBystander:
		replyThresh = min(replyThresh, cmp.Or(max(cfg.Policy.Decision.BystanderReplyThresh, 0), 0.58))
	case isRecallGossip:
		replyThresh = min(replyThresh, 0.44)
	case isPokeBystander:
		// Strongly prefer silent eat-melon react for bystander pokes; only drop a quip on standout moments.
		replyThresh = max(replyThresh, 0.85)
		reactThresh = min(reactThresh, 0.38)
	}
	if venting {
		// Raise bar slightly when someone is genuinely frustrated/venting so bot doesn't carelessly poke a sore spot.
		replyThresh = max(replyThresh, 0.72)
	}
	// Only raise proactive reply bar on group-local late night or while in flight;
	// do not lock out daytime group chat when the bot is staying in a distant timezone.
	if trig.isLateNight || trig.botInFlight {
		replyThresh = max(replyThresh, cmp.Or(max(cfg.Policy.Decision.NightReplyThresh, 0), 0.80))
	}
	if replyBoost, reactBoost := r.dismissThresholdBoost(time.Now()); replyBoost > 0 {
		replyThresh = min(replyThresh+replyBoost, 0.92)
		reactThresh = min(reactThresh+reactBoost, 0.90)
	}

	out := "ignore"
	if pReply >= replyThresh && (!trig.reactAllowed || pReply >= pReact-0.03) {
		out = "reply"
	} else if trig.reactAllowed && pReact >= reactThresh {
		if _, probs, _, hasEmoji := resp.Choice("emoji"); hasEmoji {
			if venting {
				filtered := make(map[string]float64, len(probs))
				for k, v := range probs {
					id := normalizeQQEmojiID(k)
					if id != "179" && id != "182" && id != "271" {
						filtered[k] = v
					}
				}
				probs = filtered
			}
			if eid := pickBestNonDuplicateEmoji(probs, trig.recentReactEmojis); eid != "" {
				out = "react:" + eid
			}
		}
	}

	r.mgr.Logger.Info("proactive gate decided",
		"channel", r.ch, "engine", "decision", "model", resp.ModelUsed, "fallback_used", resp.FallbackUsed,
		"trigger", trig.kind, "decision", out,
		"p_reply", fmt.Sprintf("%.2f", pReply), "p_react", fmt.Sprintf("%.2f", pReact),
		"p_other", fmt.Sprintf("%.2f", pOther), "p_annoyed", fmt.Sprintf("%.2f", pAnnoyed),
		"p_venting", fmt.Sprintf("%.2f", pVenting),
		"has_img", len(imgBytes) > 0, "latency_ms", resp.LatencyMs)
	return out, false, venting, true
}

// pickBestNonDuplicateEmoji selects a fresh QQ emoji ID from calibrated probabilities,
// filtering out recently used emojis and sampling softly when top candidates are close.
func pickBestNonDuplicateEmoji(probs map[string]float64, recent []string) string {
	type cand struct {
		id string
		p  float64
	}
	var cands []cand
	for rawID, p := range probs {
		id := normalizeQQEmojiID(rawID)
		if id == "" || p < 0.10 || shouldSkipDuplicateReaction(id, recent) {
			continue
		}
		cands = append(cands, cand{id: id, p: p})
	}
	if len(cands) == 0 {
		return ""
	}
	slices.SortFunc(cands, func(a, b cand) int {
		return cmp.Or(cmp.Compare(b.p, a.p), cmp.Compare(a.id, b.id))
	})
	// Soft-sample between top 2 when they are closely competitive to keep reactions lively.
	if len(cands) >= 2 && cands[1].p >= cands[0].p*0.65 {
		total := cands[0].p + cands[1].p
		if rand.Float64()*total > cands[0].p {
			return cands[1].id
		}
	}
	return cands[0].id
}

// routeTurnWithDecision runs single-pass multimodal intent, reasoning-tier, memory-recall,
// and seriousness classification concurrently with segment preparation.
func (r *Room) routeTurnWithDecision(ctx context.Context, trig triggerState, batch []model.Message, cfg *config.Config) turnDecisionRoute {
	if !r.decisionEnabled(cfg) {
		return turnDecisionRoute{}
	}
	if !isExplicitTriggerKind(trig.kind) && trig.kind != "thread" && trig.kind != "nickname" {
		return turnDecisionRoute{}
	}
	var lines []string
	if trig.advisoryDomain != AdvisoryDomainNone {
		lines = append(lines, "[上一轮会话模式: "+string(trig.advisoryDomain)+"]")
	}
	// Include up to 6 recent context messages (falling back to DB history when batch is short)
	// so short follow-ups ("那换一家呢", "咋看") have clear multi-turn context.
	ctxMsgs := batch
	if len(ctxMsgs) < 4 && r.mgr.Store != nil {
		if recent, err := r.mgr.Store.RecentMessages(ctx, r.ch, 6); err == nil && len(recent) > 0 {
			ctxMsgs = recent
		}
	}
	start := max(0, len(ctxMsgs)-6)
	for _, m := range ctxMsgs[start:] {
		if m.SilentNotice || (trig.msg.PlatformMsgID != "" && m.PlatformMsgID == trig.msg.PlatformMsgID) {
			continue
		}
		txt := util.ClipSingleLine(cmp.Or(strings.TrimSpace(m.PlainText()), summarizeNonTextParts(m.Parts)), 220)
		if txt == "" {
			continue
		}
		prefix := m.SenderName
		if m.FromBot {
			prefix = "机器人"
		}
		lines = append(lines, prefix+": "+txt)
	}
	if trigTxt := util.ClipSingleLine(cmp.Or(strings.TrimSpace(trig.msg.PlainText()), summarizeNonTextParts(trig.msg.Parts)), 320); trigTxt != "" {
		lines = append(lines, "[最新触发消息] "+trig.msg.SenderName+": "+trigTxt)
	}
	if len(lines) == 0 {
		return turnDecisionRoute{}
	}

	imgBytes, imgMime := r.loadMessageDecisionImage(trig.msg)
	timeout := time.Duration(cmp.Or(max(cfg.Policy.Decision.RoutingTimeoutMs, 0), 2500)) * time.Millisecond
	totalBudget := max(timeout+1500*time.Millisecond, 3500*time.Millisecond)
	routeCtx, routeCancel := context.WithTimeout(ctx, totalBudget)
	defer routeCancel()
	inputText, inputParts := buildDecisionInput(strings.Join(lines, "\n"), imgBytes, imgMime)

	resp, err := r.mgr.Hub.Decide(routeCtx, infer.DecisionRequest{
		InputText:       inputText,
		InputParts:      inputParts,
		Timeout:         timeout,
		FallbackTimeout: 2500 * time.Millisecond,
		Questions: map[string]infer.DecisionQuestion{
			"advisory_domain": infer.ChoiceQ("判断最新触发消息（结合上下文和附带图片，如有）是否需要进入结构化攻略/专业建议模式，以及所属领域：", map[string]string{
				"none":    "纯闲聊、玩梗、吐槽、打招呼、情绪发泄、简单接话或看图乐一乐，不需要写攻略或深度专业分析。",
				"travel":  "认真咨询旅游攻略、行程规划、机票酒店对比、常旅客积分、签证交通或目的地美食景点推荐（含机酒截图咨询）。",
				"finance": "认真咨询股市/美股/A股/港股/币圈/宏观利率/财报估值/K线分析或投资决策（不含单纯亏麻了哈哈调侃）。",
				"tech":    "认真咨询编程、Linux/Docker/网络排错、报错截图分析、装机硬件选购、系统架构或技术方案对比。",
				"general": "其他认真求助类问题：购物横评推荐、方案对比、教程步骤、文档/截图细节分析或决策建议。",
			}),
			"reasoning_tier": infer.ChoiceQ("回答这条消息需要多深的思考推理力度？", map[string]string{
				"none":   "直接随口回复：打招呼、闲聊玩梗、简单表情互动、看一眼图就能接的话。",
				"low":    "轻度思考：一般知识问答、单点事实查询、简短解释、看图识字或简单链接总结。",
				"medium": "深度思考：多天行程规划、多维度产品/方案横评、复杂代码/报错排查、金融财报研判或多步联网检索。",
			}),
			"need_memory_recall": infer.NoulQ("准确回答最新消息是否需要检索过往群聊历史、群友个人画像/背景、群内黑话老梗或之前群里聊过/推荐过的事？"),
			"needs_live_verify":  infer.NoulQ("准确回答最新消息是否涉及强时效事实（门票/机酒现价、营业时间/闭馆、预约放票、签证退税新规、实时汇率、航班高铁车次或最新参数）必须联网核验？"),
			"seriousness": infer.ScoreQ("评估最新触发消息的认真求助程度：", []string{
				"纯玩梗、反串、开玩笑、吐槽发泄或随口打招呼。",
				"轻松日常闲聊或随口一问，简短回复即可。",
				"认真求助、需要准确详尽的专业建议、排查或方案。",
			}),
		},
	})
	if err != nil {
		r.mgr.Logger.Debug("turn routing decision failed, using regex fallback", "channel", r.ch, "trigger", trig.kind, "err", err)
		return turnDecisionRoute{}
	}

	rawDom, _, _, _ := resp.Choice("advisory_domain")
	tier, _, _, _ := resp.Choice("reasoning_tier")
	pRecall, _, _ := resp.Noul("need_memory_recall")
	pLiveVerify, _, _ := resp.Noul("needs_live_verify")
	serious, _, _, _ := resp.Score("seriousness")

	var dom AdvisoryDomain
	switch rawDom {
	case "travel":
		dom = AdvisoryDomainTravel
	case "finance":
		dom = AdvisoryDomainFinance
	case "tech":
		dom = AdvisoryDomainTech
	case "general":
		dom = AdvisoryDomainGeneral
	default:
		dom = AdvisoryDomainNone
	}
	return turnDecisionRoute{
		ok:              true,
		domain:          dom,
		domainProb:      resp.ChoiceProb("advisory_domain", rawDom),
		tier:            tier,
		tierProb:        resp.ChoiceProb("reasoning_tier", tier),
		needRecall:      pRecall,
		needsLiveVerify: pLiveVerify,
		seriousness:     serious,
		hasImage:        len(imgBytes) > 0,
		latencyMs:       resp.LatencyMs,
	}
}

var (
	strongRoutingSignals = []string{
		"http://", "https://",
		"咋办", "怎么", "推荐", "求助", "请问", "查", "多少", "哪个", "哪家",
		"攻略", "行情", "股价", "天气", "报错", "对比", "预算", "行程", "值得", "靠谱",
		"为什么", "是不是", "有没有", "帮我", "分析", "解释",
		"吃啥", "吃什么", "美食", "玩啥", "门槛", "退市", "规则", "区别",
	}
	softRoutingSignals = []string{
		"?", "？", "吗", "呢", "啥", "什么",
	}
)

// shouldSkipDecisionRouting avoids spending ~450ms on remote decision routing for
// obviously trivial, short, text-only banter or pokes outside an active advisory thread.
func shouldSkipDecisionRouting(trig triggerState, regexDomain AdvisoryDomain) bool {
	if trig.advisoryDomain != AdvisoryDomainNone || regexDomain != AdvisoryDomainNone || len(trig.extraTriggers) > 0 {
		return false
	}
	if trig.kind == "poke" {
		return true
	}
	if hasPartKind(trig.msg.Parts, model.PartImage, model.PartVideo, model.PartAudio, model.PartCard, model.PartFile, model.PartForward, model.PartLink) {
		return false
	}
	txt := strings.TrimSpace(trig.msg.TextOnly())
	runes := utf8.RuneCountInString(txt)
	low := strings.ToLower(txt)
	if runes > 16 || hasMemoryRecallCue(txt) || util.ContainsAny(low, strongRoutingSignals...) {
		return false
	}
	// Short <=8-rune casual utterances ("在吗", "干嘛呢", "啥玩意?") don't need ~450ms semantic routing.
	if runes > 8 && util.ContainsAny(low, softRoutingSignals...) {
		return false
	}
	return true
}

// resolveTurnRoute merges semantic multimodal routing with deterministic regex fallback cleanly.
func resolveTurnRoute(regexDomain AdvisoryDomain, regexRecall bool, route turnDecisionRoute, advCfg config.AdvisoryConfig, casualEffort string) (domain AdvisoryDomain, reasoningEffort string, needRecall bool) {
	domain = regexDomain
	needRecall = regexDomain != AdvisoryDomainNone || regexRecall

	if route.ok {
		if advCfg.IsEnabled() {
			switch {
			case route.seriousness < 0.85 && route.domain == AdvisoryDomainNone && route.domainProb >= 0.50:
				// Clear banter/joke: suppress false-positive regex advisory trigger.
				domain = AdvisoryDomainNone
			case route.domain != AdvisoryDomainNone && ((route.domainProb >= 0.55 && route.seriousness >= 1.15) || (route.domainProb >= 0.68 && route.seriousness >= 1.00)):
				// High-confidence semantic/multimodal advisory request (e.g. screenshot + "咋办", or concise "成都吃啥").
				domain = route.domain
			case route.domain == AdvisoryDomainNone && route.domainProb >= 0.72 && route.seriousness < 1.30:
				domain = AdvisoryDomainNone
			}
		} else {
			domain = AdvisoryDomainNone
		}
		needRecall = domain != AdvisoryDomainNone || route.needRecall >= 0.58 || (regexRecall && route.needRecall >= 0.30)
	}

	if domain != AdvisoryDomainNone {
		reasoningEffort = advCfg.ReasoningEffort
		// Gemini implicit KV cache partitions strictly by reasoning_effort (minimal / low / medium).
		// Only downgrade medium -> low when casual turns already use "low" (sharing 2 shards instead of splitting into 3).
		if route.ok && route.tier == "low" && route.tierProb >= 0.70 && route.seriousness < 1.50 &&
			strings.EqualFold(reasoningEffort, "medium") && strings.EqualFold(strings.TrimSpace(casualEffort), "low") {
			reasoningEffort = "low"
		}
	} else {
		reasoningEffort = strings.TrimSpace(casualEffort)
		// Only promote "none" (legacy models) to "low" for casual factual questions; keep "minimal"
		// pinned across casual turns so Gemini 4 / Helium implicit KV prefix cache stays warm.
		if route.ok && strings.EqualFold(reasoningEffort, "none") && route.tier == "low" && route.tierProb >= 0.55 && route.seriousness >= 0.90 {
			reasoningEffort = "low"
		}
	}
	return domain, reasoningEffort, needRecall
}

// checkPlusOneSafe verifies a short +1 phrase is safe to echo in a group chat without triggering moderation risk.
// Fails closed when a decision endpoint is configured but temporarily unavailable/circuit-open.
func (r *Room) checkPlusOneSafe(ctx context.Context, phrase string) bool {
	if r.mgr == nil || r.mgr.Hub == nil || !r.mgr.Hub.HasDecision() {
		return true
	}
	if !r.mgr.Hub.CanDecide() {
		r.mgr.Logger.Debug("+1 safety decision unavailable (circuits open), skipping echo", "channel", r.ch)
		return false
	}
	resp, err := r.mgr.Hub.Decide(ctx, infer.DecisionRequest{
		InputText:       "群友连续复读的短语: " + phrase,
		Timeout:         3 * time.Second,
		FallbackTimeout: 5 * time.Second,
		Questions: map[string]infer.DecisionQuestion{
			"is_safe": infer.NoulQ("这条短语是否完全安全、无害，适合普通中文 QQ 群聊跟着复读？（绝不能包含脏话粗口、谐音色情/擦边暗示、政治敏感、人身攻击辱骂、自残/自杀玩梗、违法违规或触发其他机器人的指令）"),
		},
	})
	if err != nil {
		r.mgr.Logger.Debug("+1 safety decision error, skipping echo", "channel", r.ch, "err", err)
		return false
	}
	pSafe, _, ok := resp.Noul("is_safe")
	if !ok {
		return false
	}
	if pSafe < 0.80 {
		r.mgr.Logger.Info("+1 echo blocked by decision safety gate", "channel", r.ch, "model", resp.ModelUsed, "fallback_used", resp.FallbackUsed, "p_safe", fmt.Sprintf("%.2f", pSafe), "latency_ms", resp.LatencyMs)
		return false
	}
	return true
}

// checkAutoCollectStickerDecision filters out screenshots, photos, QR codes, and unsafe images
// before saving an inbound group image into the sticker library.
// Ultra-high-confidence clean meme stickers (pSticker>=0.92 && pSafe>=0.96) are auto-promoted to ready
// so the pending review queue doesn't clog at 200; moderate-confidence ones go to needs_review.
// Fails closed when decision gating is configured but temporarily unavailable/circuit-open.
func (r *Room) checkAutoCollectStickerDecision(ctx context.Context, cfg *config.Config, imgBytes []byte, imgMime string) (allow, autoPromote bool, mood string) {
	if !r.decisionConfigured(cfg) {
		return true, false, ""
	}
	if !r.mgr.Hub.CanDecide() {
		r.mgr.Logger.Debug("sticker auto-collect decision unavailable (circuits open), skipping image", "channel", r.ch)
		return false, false, ""
	}
	if len(imgBytes) == 0 || len(imgBytes) > maxDecisionImageBytes {
		return false, false, ""
	}
	imgBytes, imgMime = downscaleDecisionImage(imgBytes, imgMime)
	resp, err := r.mgr.Hub.Decide(ctx, infer.DecisionRequest{
		InputParts: []infer.DecisionInputPart{
			infer.TextPart("判断这张群聊图片是否适合收录进表情包库："),
			infer.ImagePart(cmp.Or(imgMime, "image/jpeg"), imgBytes),
		},
		Timeout:         5 * time.Second,
		FallbackTimeout: 10 * time.Second,
		PreferLocal:     true,
		Background:      true,
		Questions: map[string]infer.DecisionQuestion{
			"is_meme_sticker": infer.NoulQ("这张图片是否是聊天表情包、搞笑梗图、二次元/动物表情反应图（而不是聊天记录截图、网页/代码/行情截图、收据账单、二维码、普通风景/自拍照片、文档或广告海报）？"),
			"is_safe":         infer.NoulQ("这张图片内容是否完全健康安全，适合公开群聊复用（绝不含色情低俗/擦边、血腥暴力、政治敏感、个人证件/隐私信息或仇恨攻击）？"),
			"mood":            infer.ChoiceQ("如果它是表情包，它最接近哪种聊天情绪场景？", stickerMoodChoiceCriteria),
		},
	})
	if err != nil {
		r.mgr.Logger.Debug("sticker auto-collect decision failed, skipping image", "channel", r.ch, "err", err)
		return false, false, ""
	}
	pSticker, _, _ := resp.Noul("is_meme_sticker")
	pSafe, _, _ := resp.Noul("is_safe")
	moodChoice, _, _, _ := resp.Choice("mood")
	if pSticker < 0.80 || pSafe < 0.90 {
		r.mgr.Logger.Debug("sticker auto-collect rejected by decision gate",
			"channel", r.ch, "model", resp.ModelUsed, "fallback_used", resp.FallbackUsed,
			"p_sticker", fmt.Sprintf("%.2f", pSticker), "p_safe", fmt.Sprintf("%.2f", pSafe), "latency_ms", resp.LatencyMs)
		return false, false, ""
	}
	promote := pSticker >= 0.92 && pSafe >= 0.96 && strings.TrimSpace(moodChoice) != ""
	r.mgr.Logger.Info("sticker auto-collect approved by decision gate",
		"channel", r.ch, "model", resp.ModelUsed, "fallback_used", resp.FallbackUsed,
		"p_sticker", fmt.Sprintf("%.2f", pSticker), "p_safe", fmt.Sprintf("%.2f", pSafe),
		"mood", moodChoice, "auto_promote", promote, "latency_ms", resp.LatencyMs)
	return true, promote, moodChoice
}

// checkLinkPreviewDecision evaluates moderation risk and expansion value before proactively
// posting link preview cards, galleries, or videos into a group channel.
func (r *Room) checkLinkPreviewDecision(ctx context.Context, previewBody string, fresh []parsedLink, cfg *config.Config) linkExpandAction {
	if !r.decisionEnabled(cfg) {
		return linkExpandAll
	}
	var cover []byte
	var coverMime string
	for _, it := range fresh {
		if len(it.cover) > 0 && len(it.cover) <= maxDecisionImageBytes {
			cover, coverMime = downscaleDecisionImage(it.cover, "")
			break
		}
	}
	inputText, inputParts := buildDecisionInput("群友分享的链接解析内容:\n"+util.ClipRunes(previewBody, 1200), cover, cmp.Or(coverMime, "image/jpeg"))
	resp, err := r.mgr.Hub.Decide(ctx, infer.DecisionRequest{
		InputText:       inputText,
		InputParts:      inputParts,
		Timeout:         4500 * time.Millisecond,
		FallbackTimeout: 8 * time.Second,
		Questions: map[string]infer.DecisionQuestion{
			"is_risky": infer.NoulQ("该链接内容或封面是否包含色情擦边/露骨低俗、血腥暴力、政治敏感、赌博诈骗、或容易触发 QQ 群风控禁言的高风险内容？"),
			"expand_mode": infer.ChoiceQ("对于群友分享的这条链接，机器人主动展开到群里的最佳方式是？", map[string]string{
				"expand_media": "正常有趣、实用或值得群友直接观看的内容，安全展开预览卡片及视频/图集。",
				"card_only":    "内容安全但只适合展示精简文字/卡片摘要，不必把整段视频或大量图片搬进群里刷屏（如普通新闻资讯、较平淡广告推广）。",
				"silent_only":  "垃圾营销广告、高风控/擦边内容、App唤起/下载引导页、ICP备案页、网盘提取码页、需登录才能看的空壳页（如无实际正文摘要的登录引导页/通用产品首页），或毫无群聊价值的噪音，静默解析即可不要主动发到群里。",
			}),
		},
	})
	if err != nil {
		r.mgr.Logger.Debug("link preview decision failed, using default expand", "channel", r.ch, "err", err)
		return linkExpandAll
	}
	pRisky, _, _ := resp.Noul("is_risky")
	mode, _, _, _ := resp.Choice("expand_mode")
	pMode := resp.ChoiceProb("expand_mode", mode)

	if pRisky >= 0.60 || (mode == "silent_only" && pMode >= 0.75) {
		r.mgr.Logger.Info("link proactive expand suppressed by decision gate",
			"channel", r.ch, "p_risky", fmt.Sprintf("%.2f", pRisky), "mode", mode, "p_mode", fmt.Sprintf("%.2f", pMode), "latency_ms", resp.LatencyMs)
		return linkExpandSilent
	}
	if mode == "card_only" && pMode >= 0.70 {
		r.mgr.Logger.Info("link media expansion downgraded to card_only by decision gate",
			"channel", r.ch, "p_mode", fmt.Sprintf("%.2f", pMode), "latency_ms", resp.LatencyMs)
		return linkExpandCardOnly
	}
	return linkExpandAll
}
