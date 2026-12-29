package room

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/image/draw"
	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

// --- Perception Patch & Proactive Link Preview / Media Delivery ---

func (r *Room) onPerceptionPatch(key, seq, expEpoch int64, parts []model.Part, changed, remoteRepliedToBot bool, links []parsedLink) (time.Duration, bool) {
	ip := r.inflightPerc[key]
	delete(r.inflightPerc, key)
	if expEpoch != r.epoch.Load() {
		return 0, false
	}
	if changed {
		match := func(m model.Message) bool {
			return (seq > 0 && m.Seq == seq) || (ip != nil && ip.msg.PlatformMsgID != "" && m.PlatformMsgID == ip.msg.PlatformMsgID)
		}
		if idx := slices.IndexFunc(r.pendingMsgs, match); idx >= 0 {
			r.pendingMsgs[idx].Parts = parts
			if remoteRepliedToBot {
				r.pendingMsgs[idx].RepliedToBot = true
			}
		}
		if r.pendingTrigger != nil {
			if match(r.pendingTrigger.msg) {
				r.pendingTrigger.msg.Parts = parts
				if remoteRepliedToBot {
					r.pendingTrigger.msg.RepliedToBot = true
				}
			}
			for i := range r.pendingTrigger.extraTriggers {
				if match(r.pendingTrigger.extraTriggers[i]) {
					r.pendingTrigger.extraTriggers[i].Parts = parts
					if remoteRepliedToBot {
						r.pendingTrigger.extraTriggers[i].RepliedToBot = true
					}
				}
			}
		}
		if ip != nil {
			ip.msg.Parts = parts
			if remoteRepliedToBot {
				ip.msg.RepliedToBot = true
			}
		}
	}
	if remoteRepliedToBot && ip != nil {
		cfg, now := r.mgr.Config.Get(), time.Now()
		if !r.isMuted(now) && !r.isMentionOnly() && !r.turnActive && (r.pendingTrigger == nil || r.pendingTrigger.proactive) {
			r.armTrigger(cloneMessage(ip.msg), "reply", false, now)
			return secDur(max(cfg.Policy.ExplicitDebounceSec, 0)), true
		}
	}
	if len(links) == 0 || ip == nil {
		return 0, false
	}
	cfg, now := r.mgr.Config.Get(), time.Now()
	ttl := posOr(intSec(cfg.LinkParser.DedupTTLSec), 30*time.Minute)
	r.recentLinks.prune(now, ttl)
	var fresh []parsedLink
	for _, it := range links {
		if u := it.res.CanonicalURL; u != "" && !sinceRecent(r.recentLinks[u], now, ttl) {
			fresh = append(fresh, it)
			r.recentLinks.set(u, now, 0, 0)
		}
	}
	if !ip.linkProactiveCandidate || len(fresh) == 0 || r.isMuted(now) || r.isMentionOnly() || (r.pendingTrigger != nil && !r.pendingTrigger.proactive) {
		return 0, false
	}
	return r.dispatchLinkPreview(fresh, ip, expEpoch, cfg, now)
}

func (r *Room) dispatchLinkPreview(fresh []parsedLink, ip *inflightPerception, expEpoch int64, cfg *config.Config, now time.Time) (time.Duration, bool) {
	var previews, platforms []string
	var videoTarget, galleryTarget, cardItem *parsedLink
	maxDur := posOr(cfg.LinkParser.MaxVideoDurationSec, 300)
	for i := range fresh {
		res := fresh[i].res
		if t := strings.TrimSpace(res.FormatForGroupText()); t != "" {
			previews = append(previews, t)
			if p := strings.TrimSpace(res.Platform); p != "" && !slices.Contains(platforms, p) {
				platforms = append(platforms, p)
			}
		}
		if r.mgr.Parser != nil {
			if videoTarget == nil && cfg.LinkParser.IsSendVideoEnabled() && (res.DurationSec <= 0 || res.DurationSec <= maxDur) &&
				((res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0) || (res.Video != nil && strings.TrimSpace(res.Video.URL) != "")) {
				videoTarget = &fresh[i]
			}
			if galleryTarget == nil && cfg.LinkParser.IsSendImagesEnabled() && len(res.Images) > 0 && isGalleryPlatform(res.Platform) {
				galleryTarget = &fresh[i]
			}
		}
	}
	if len(previews) == 0 || sinceRecent(r.lastLinkProactive, now, intSec(cfg.LinkParser.CooldownSec)) {
		return 0, false
	}
	r.lastLinkProactive = now
	trigMsg, triggerCommentary := cloneMessage(ip.msg), cfg.LinkParser.ProactiveReply
	if r.mgr.Transport == nil || r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) < 2 {
		if triggerCommentary {
			r.armTrigger(cloneMessage(trigMsg), "link", true, time.Now())
			return secDur(cfg.Policy.InputDebounceSec), true
		}
		return 0, false
	}
	if len(fresh) == 1 && shouldRenderLinkCard(cfg.LinkParser.RenderMode, fresh[0].res, cfg.LinkParser.MaxVideoDurationSec) {
		cardItem = &fresh[0]
	}

	previewBody, msgCntAtIngress, botName := strings.Join(previews, "\n---\n"), ip.msgCntAtIngress, r.botDisplayName(cfg)
	textSentCh := make(chan struct{})
	decisionDoneCh := make(chan struct{})
	var textSentOK, cardSent, mediaAllowed atomic.Bool
	mediaAllowed.Store(true)
	mid, emojiID := trigMsg.PlatformMsgID, strings.TrimSpace(cfg.LinkParser.ReactionEmojiID)
	sendReactionChecked := func(c context.Context) {
		if err := r.mgr.Transport.SendReaction(c, r.ch, mid, emojiID); errors.Is(err, transport.ErrRiskMuted) {
			r.engageMuteWithErr(c, cfg, err)
		}
	}
	sendLinkReaction := func() {
		if mid != "" && emojiID != "" {
			r.post(func() {
				if expEpoch == r.epoch.Load() {
					r.noteReaction(trigMsg.SenderName, "链接消息", emojiID, time.Now())
				}
			})
			r.goTimeout(2*time.Second, sendReactionChecked)
		}
	}
	if !r.decisionEnabled(cfg) && mid != "" && emojiID != "" {
		r.noteReaction(trigMsg.SenderName, "链接消息", emojiID, now)
		r.goTimeout(2*time.Second, sendReactionChecked)
		sendLinkReaction = nil
	}

	r.mgr.wg.Go(func() {
		defer close(textSentCh)
		decisionClosed := false
		closeDecision := func() {
			if !decisionClosed {
				decisionClosed = true
				close(decisionDoneCh)
			}
		}
		defer closeDecision()
		if !r.stillValid(expEpoch) {
			mediaAllowed.Store(false)
			return
		}
		switch r.checkLinkPreviewDecision(r.mgr.shutdownCtx, previewBody, fresh, cfg) {
		case linkExpandSilent:
			mediaAllowed.Store(false)
			return
		case linkExpandCardOnly:
			mediaAllowed.Store(false)
		}
		closeDecision()
		if sendLinkReaction != nil {
			sendLinkReaction()
		}
		opts := transport.SendOptions{ReplyToMsgID: pick(cfg.Policy.SmartReplyDecoration && int(r.msgCount.Load()-msgCntAtIngress) > 0, trigMsg.PlatformMsgID, "")}
		pid, asCard, serr := r.sendLinkPreviewContent(cfg, cardItem, previewBody, opts)
		cardSent.Store(asCard)
		if errors.Is(serr, transport.ErrRiskMuted) {
			return
		}
		var botMsg *model.Message
		if serr == nil {
			textSentOK.Store(true)
			l0 := pick(strings.TrimSpace(trigMsg.SenderName) != "", fmt.Sprintf("[替 %s 自动展开的链接预览]\n%s", strings.TrimSpace(trigMsg.SenderName), previewBody), "[自动展开的链接预览]\n"+previewBody)
			bm := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, model.Part{Kind: model.PartText, Text: l0})
			botMsg = &bm
			r.mgr.Logger.Info("link preview sent", "channel", r.ch, "count", len(previews), "platforms", strings.Join(platforms, ","), "card", asCard, "elapsed_ms", time.Since(now).Milliseconds())
		} else {
			r.mgr.Logger.Warn("link preview send failed", "channel", r.ch, "err", serr)
		}
		r.post(func() {
			if expEpoch != r.epoch.Load() {
				return
			}
			if botMsg != nil {
				r.pushPending(*botMsg)
			}
			if triggerCommentary && !r.isMuted(time.Now()) && !r.isMentionOnly() && (r.pendingTrigger == nil || r.pendingTrigger.proactive) {
				r.armTrigger(cloneMessage(trigMsg), "link", true, time.Now())
				r.armDebounce(secDur(r.mgr.Config.Get().Policy.InputDebounceSec))
			}
		})
	})

	if videoTarget != nil {
		r.mgr.wg.Go(func() {
			select {
			case <-decisionDoneCh:
			case <-r.stopCh:
				return
			case <-r.mgr.shutdownCtx.Done():
				return
			}
			if !mediaAllowed.Load() || !r.stillValid(expEpoch) {
				return
			}
			r.downloadAndSendLinkVideo(*videoTarget, expEpoch, cfg, botName, textSentCh, &textSentOK, &mediaAllowed)
		})
	} else if galleryTarget != nil {
		r.mgr.wg.Go(func() {
			select {
			case <-decisionDoneCh:
			case <-r.stopCh:
				return
			case <-r.mgr.shutdownCtx.Done():
				return
			}
			if !mediaAllowed.Load() || !r.stillValid(expEpoch) {
				return
			}
			r.downloadAndSendLinkGallery(*galleryTarget, expEpoch, cfg, botName, textSentCh, &textSentOK, &mediaAllowed, &cardSent)
		})
	}
	return 0, false
}

func (r *Room) sendLinkPreviewContent(cfg *config.Config, cardItem *parsedLink, previewBody string, opts transport.SendOptions) (string, bool, error) {
	if cardItem != nil && cardItem.res != nil && strings.TrimSpace(cfg.Tools.ChartFontPath) != "" {
		res, cover := cardItem.res, cardItem.cover
		if len(cover) == 0 && res.CoverURL != "" && r.mgr.Parser != nil {
			cover = withTimeout(r.mgr.shutdownCtx, 4*time.Second, func(c context.Context) []byte {
				b, _ := r.mgr.Parser.FetchMedia(c, parser.MediaAsset{Kind: parser.MediaImage, URL: res.CoverURL, Headers: res.CoverHeaders}, 8<<20)
				return b
			})
		}
		if pngBytes, rerr := parser.RenderLinkCardWithContext(r.mgr.shutdownCtx, res, cover, cfg.Tools.ChartFontPath); rerr == nil && len(pngBytes) > 0 {
			if pid, err := r.sendImage(r.mgr.shutdownCtx, cfg, 15*time.Second, pngBytes, "image/png", opts); err == nil || errors.Is(err, transport.ErrRiskMuted) {
				return pid, err == nil, err
			}
		}
	}
	pid, err := r.sendText(r.mgr.shutdownCtx, cfg, 10*time.Second, previewBody, opts)
	return pid, false, err
}

func isGalleryPlatform(p string) bool {
	return map[string]bool{
		"xiaohongshu": true, "weibo": true, "twitter": true, "bilibili": true,
		"douyin": true, "tiktok": true, "kuaishou": true, "weixin": true,
	}[p]
}

func shouldRenderLinkCard(mode string, res *parser.Result, maxVideoDur int) bool {
	m := strings.ToLower(strings.TrimSpace(mode))
	if res == nil || (m != "card" && m != "auto") {
		return false
	}
	return m == "card" || map[string]bool{
		"xiaohongshu": true, "weibo": true, "twitter": true, "weixin": true,
		"github": true, "arxiv": true, "huggingface": true, "netease": true,
		"dianping": true, "xiaoheihe": true,
		"douyin":   res.Video == nil || len(res.Images) > 0,
		"tiktok":   res.Video == nil || len(res.Images) > 0,
		"youtube":  res.Video == nil || (res.DurationSec > posOr(maxVideoDur, 300) && res.CoverURL != ""),
		"bilibili": res.AISummary != "" || len(res.Images) > 0 || (res.VideoBvid != "" && res.DurationSec > posOr(maxVideoDur, 300) && res.CoverURL != ""),
		"generic":  res.CoverURL != "" && utf8.RuneCountInString(strings.TrimSpace(res.Summary)) >= 30,
	}[res.Platform]
}

func (r *Room) deliverLinkMedia(
	expEpoch int64, cfg *config.Config, botName, kind, platform string,
	semWait, sendTimeout time.Duration, textSentCh <-chan struct{}, textSentOK *atomic.Bool,
	prepare func() (check func() bool, send func(context.Context) (string, error), finalizePart func(wait bool) model.Part, val int),
) {
	if r.mgr.videoSem != nil {
		semCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, semWait)
		defer cancel()
		select {
		case r.mgr.videoSem <- struct{}{}:
			defer func() { <-r.mgr.videoSem }()
		case <-r.stopCh:
			return
		case <-semCtx.Done():
			if r.mgr.shutdownCtx.Err() == nil && kind == "video" {
				r.mgr.Logger.Info("skipped link video send: downloader busy", "channel", r.ch, "platform", platform)
			}
			return
		}
	}
	started := time.Now()
	if !r.stillValid(expEpoch) {
		return
	}
	check, send, finalizePart, val := prepare()
	if send == nil {
		return
	}
	finalized := false
	defer func() {
		if !finalized && finalizePart != nil {
			finalizePart(false)
		}
	}()
	select {
	case <-textSentCh:
	case <-r.stopCh:
		return
	case <-r.mgr.shutdownCtx.Done():
		return
	}
	if !textSentOK.Load() || !r.stillValid(expEpoch) || (check != nil && !check()) || !r.ensureSlot(r.mgr.shutdownCtx, cfg) || !r.stillValid(expEpoch) {
		return
	}
	metric := pick(kind == "video", "size_kb", "count")
	sctx, scancel := context.WithTimeout(r.mgr.shutdownCtx, sendTimeout)
	pid, serr := send(sctx)
	scancel()
	if serr != nil {
		if !errors.Is(serr, transport.ErrRiskMuted) {
			r.mgr.Logger.Warn("link "+kind+" send failed", "channel", r.ch, "platform", platform, metric, val, "err", serr)
		}
		return
	}
	finalized = true
	part := finalizePart(true)
	botMsg := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, part)
	r.post(func() {
		if expEpoch == r.epoch.Load() {
			r.pushPending(botMsg)
		}
	})
	r.mgr.Logger.Info("link "+kind+" sent", "channel", r.ch, "platform", platform, metric, val, "elapsed_ms", time.Since(started).Milliseconds())
}

func formatLinkMediaNote(kind, title, extra string) string {
	return pick(strings.TrimSpace(title) != "", fmt.Sprintf("[已发送链接%s: %s%s]", kind, util.ClipSingleLine(title, 48), extra), fmt.Sprintf("[已发送链接%s%s]", kind, extra))
}

func (r *Room) downloadAndSendLinkVideo(it parsedLink, expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK, mediaAllowed *atomic.Bool) {
	res, maxMiB := it.res, min(posOr(cfg.LinkParser.MaxVideoMiB, 20), 50)
	r.deliverLinkMedia(expEpoch, cfg, botName, "video", res.Platform, 15*time.Second, 90*time.Second, textSentCh, textSentOK, func() (func() bool, func(context.Context) (string, error), func(bool) model.Part, int) {
		dlTimeout := pick(res.Platform == "twitter" && strings.TrimSpace(cfg.LinkParser.ProxyURL) == "" &&
			res.Video != nil && strings.Contains(strings.ToLower(res.Video.URL), "twimg.com"), 10*time.Second, 45*time.Second)
		dlCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, dlTimeout)
		defer cancel()
		var videoBytes []byte
		var err error
		if maxBytes := int64(maxMiB) << 20; res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0 {
			videoBytes, err = r.mgr.Parser.FetchBilibiliVideoMP4(dlCtx, res.VideoBvid, res.VideoCid, maxBytes)
		} else if res.Video != nil {
			videoBytes, err = r.mgr.Parser.FetchMedia(dlCtx, *res.Video, maxBytes)
		}
		if errors.Is(err, parser.ErrVideoTooLarge) {
			r.mgr.Logger.Info("skipped link video send: exceeds max_video_mib", "channel", r.ch, "platform", res.Platform, "max_mib", maxMiB)
			return nil, nil, nil, 0
		}
		if err != nil || len(videoBytes) == 0 {
			if err != nil {
				r.mgr.Logger.Warn("link video download failed", "channel", r.ch, "platform", res.Platform, "err", err)
			}
			return nil, nil, nil, 0
		}
		basePart := model.Part{Kind: model.PartVideo, Text: formatLinkMediaNote("视频", res.Title, ""), DurationMs: res.DurationSec * 1000}
		finalizePart := func(bool) model.Part { return basePart }
		// Overlap visual storyboard (+ optional ASR) extraction with OneBot video upload so delivery isn't delayed.
		if cfg.Frame.IsVideoEnabled() && r.mgr.Parser != nil && r.mgr.Parser.HasSidecar() && r.mgr.Store != nil &&
			(!res.HasTranscript && strings.TrimSpace(res.AISummary) == "") && (res.DurationSec <= 0 || res.DurationSec <= posOr(cfg.Frame.MaxVideoDurationSec, 180)) {
			anCtx, anCancel := context.WithTimeout(r.mgr.shutdownCtx, 40*time.Second)
			wantASR := cfg.Frame.IsVideoASREnabled() && r.mgr.Hub != nil && !r.mgr.Hub.IsCircuitOpen("asr")
			anDone, analyzedPart := make(chan struct{}), basePart
			r.mgr.wg.Go(func() {
				defer close(anDone)
				defer anCancel()
				analysis, aerr := r.mgr.Parser.AnalyzeVideoBytes(anCtx, videoBytes, parser.VideoAnalyzeOptions{
					MaxFrames: cfg.Frame.VideoGridFrames, MaxDim: cfg.Frame.ImageMaxDim,
					ExtractAudio: wantASR, MaxAudioDurationSec: cfg.Frame.MaxVideoDurationSec,
				})
				if aerr != nil {
					if r.mgr.shutdownCtx.Err() == nil && anCtx.Err() != context.Canceled {
						r.mgr.Logger.Warn("link video storyboard analyze failed", "channel", r.ch, "platform", res.Platform, "err", aerr)
					}
					return
				}
				if analysis == nil || len(analysis.StoryboardJPEG) == 0 {
					return
				}
				retention := time.Duration(posOr(cfg.Frame.MediaRetentionHours, 24)) * time.Hour
				if asset, blob, ok := r.storeVideoStoryboard(anCtx, r.selfID(), analysis.StoryboardJPEG, videoBytes, analysis.FrameCount, analysis.DurationMs, retention); ok {
					analyzedPart.MediaID, analyzedPart.SHA256, analyzedPart.MimeType = asset.MediaID, asset.SHA256, asset.MimeType
					analyzedPart.Width, analyzedPart.Height, analyzedPart.FrameCount, analyzedPart.MediaStatus = asset.Width, asset.Height, blob.FrameCount, "ok"
					if analysis.DurationMs > 0 {
						analyzedPart.DurationMs = analysis.DurationMs
					}
				}
				if wantASR && len(analysis.AudioBytes) > 0 {
					if tr, terr := r.mgr.Hub.TranscribeWithTimeout(anCtx, analysis.AudioFilename, analysis.AudioBytes, 15*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
						analyzedPart.Transcript, analyzedPart.ASRStatus = strings.TrimSpace(tr), "ok"
					}
				}
			})
			finalizePart = func(wait bool) model.Part {
				if !wait {
					anCancel()
					return model.Part{}
				}
				select {
				case <-anDone:
					return analyzedPart
				case <-r.stopCh:
					anCancel()
					return basePart
				case <-r.mgr.shutdownCtx.Done():
					anCancel()
					return basePart
				}
			}
		}
		check := func() bool { return mediaAllowed == nil || mediaAllowed.Load() }
		return check, func(c context.Context) (string, error) {
				return r.sendOutbound(c, cfg, 0, func(sc context.Context) (string, error) {
					return r.mgr.Transport.SendVideo(sc, r.ch, videoBytes, transport.SendOptions{})
				})
			},
			finalizePart, len(videoBytes) / 1024
	})
}

const (
	galleryMaxDim   = 1600
	galleryMaxBytes = 1536 << 10
)

// normalizeGalleryImage converts WebP/exotic or oversized gallery images into <=1600px JPEG
// so NapCat merged-forward resource upload does not choke on social-media WebP payloads.
func normalizeGalleryImage(raw []byte) []byte {
	if len(raw) == 0 {
		return raw
	}
	if _, _, anim := store.DetectAnimatedKind(raw); anim {
		return raw
	}
	cfgImg, format, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfgImg.Width <= 0 || cfgImg.Height <= 0 || int64(cfgImg.Width)*int64(cfgImg.Height) > 36_000_000 {
		return raw
	}
	if (format == "jpeg" || format == "png") && max(cfgImg.Width, cfgImg.Height) <= galleryMaxDim && len(raw) <= galleryMaxBytes {
		return raw
	}
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return raw
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	target := src
	if m := max(w, h); m > galleryMaxDim {
		scale := float64(galleryMaxDim) / float64(m)
		nw, nh := max(1, int(math.Round(float64(w)*scale))), max(1, int(math.Round(float64(h)*scale)))
		dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
		draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, b, draw.Src, nil)
		target = dst
	}
	var out bytes.Buffer
	out.Grow(min(len(raw), 256<<10))
	if err := jpeg.Encode(&out, target, &jpeg.Options{Quality: 85}); err != nil || out.Len() == 0 {
		return raw
	}
	return out.Bytes()
}

func (r *Room) downloadAndSendLinkGallery(it parsedLink, expEpoch int64, cfg *config.Config, botName string, textSentCh <-chan struct{}, textSentOK, mediaAllowed, cardSent *atomic.Bool) {
	res := it.res
	assets := res.Images[:min(len(res.Images), min(posOr(cfg.LinkParser.MaxGalleryImages, 6), 9))]
	r.deliverLinkMedia(expEpoch, cfg, botName, "gallery", res.Platform, 10*time.Second, 55*time.Second, textSentCh, textSentOK, func() (func() bool, func(context.Context) (string, error), func(bool) model.Part, int) {
		dlCtx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 25*time.Second)
		defer cancel()
		rawList := make([][]byte, len(assets))
		var totalBytes atomic.Int64
		const perImgCap, totalCap = 8 << 20, 24 << 20
		g, gctx := errgroup.WithContext(dlCtx)
		g.SetLimit(3)
		for i, asset := range assets {
			if i == 0 && len(it.cover) > 0 && asset.URL != "" && asset.URL == res.CoverURL && totalBytes.Add(int64(len(it.cover))) <= totalCap {
				rawList[0] = normalizeGalleryImage(it.cover)
				continue
			}
			g.Go(func() error {
				if totalBytes.Load() < totalCap {
					if data, err := r.mgr.Parser.FetchMedia(gctx, asset, perImgCap); err == nil && len(data) > 0 && totalBytes.Add(int64(len(data))) <= totalCap {
						rawList[i] = normalizeGalleryImage(data)
					}
				}
				return nil
			})
		}
		_ = g.Wait()
		imgs := slices.DeleteFunc(rawList, func(b []byte) bool { return len(b) == 0 })
		if len(imgs) == 0 || (len(imgs) == 1 && (res.Video != nil || res.DurationSec > 0)) {
			return nil, nil, nil, 0
		}
		check := func() bool {
			if mediaAllowed != nil && !mediaAllowed.Load() {
				return false
			}
			if len(imgs) != 1 || !cardSent.Load() {
				return true
			}
			cfgImg, _, err := image.DecodeConfig(bytes.NewReader(imgs[0]))
			return err == nil && cfgImg.Width > 0 && cfgImg.Height > 0 && float64(cfgImg.Height)/float64(cfgImg.Width) > 0.75
		}
		send := func(c context.Context) (string, error) {
			if len(imgs) == 1 {
				return r.sendImage(c, cfg, 0, imgs[0], "image/jpeg", transport.SendOptions{})
			}
			selfID, nodes := r.mgr.Transport.SelfID(), make([]transport.ForwardNode, 0, len(imgs)+1)
			if hdr := strings.TrimSpace(res.FormatForGroupText()); hdr != "" {
				nodes = append(nodes, transport.ForwardNode{SenderID: selfID, SenderName: botName, Text: hdr})
			}
			for _, b := range imgs {
				nodes = append(nodes, transport.ForwardNode{SenderID: selfID, SenderName: botName, Images: [][]byte{b}})
			}
			// Give SendForward its own 25s sub-timeout so fallback individual image sends still have ~30s budget left on c.
			fwdCtx, fwdCancel := context.WithTimeout(c, 25*time.Second)
			pid, err := r.sendOutbound(fwdCtx, cfg, 0, func(sc context.Context) (string, error) {
				return r.mgr.Transport.SendForward(sc, r.ch, nodes, cmp.Or(res.Title, fmt.Sprintf("图集 (%d张)", len(imgs))))
			})
			fwdCancel()
			if err == nil || errors.Is(err, transport.ErrRiskMuted) || c.Err() != nil {
				return pid, err
			}
			// Fallback: when NapCat merged-forward resource upload fails (e.g. 5/6) or times out, send up to 4 images individually.
			r.mgr.Logger.Info("link gallery forward failed, falling back to individual images", "channel", r.ch, "platform", res.Platform, "count", len(imgs), "err", err)
			var lastPID string
			sentCnt := 0
			for idx, b := range imgs[:min(len(imgs), 4)] {
				if c.Err() != nil {
					break
				}
				if idx > 0 {
					if !sleepOrCtx(c, 500*time.Millisecond) || !r.ensureSlot(c, cfg) {
						break
					}
				}
				p, ierr := r.sendImage(c, cfg, 0, b, "image/jpeg", transport.SendOptions{})
				if errors.Is(ierr, transport.ErrRiskMuted) {
					return lastPID, ierr
				}
				if ierr == nil {
					lastPID, sentCnt = p, sentCnt+1
				}
			}
			if sentCnt > 0 {
				return lastPID, nil
			}
			return "", err
		}
		part := model.Part{Kind: model.PartText, Text: formatLinkMediaNote("图集", res.Title, fmt.Sprintf(" (%d张)", len(imgs)))}
		return check, send, func(bool) model.Part { return part }, len(imgs)
	})
}

func stripURLsForDedup(s string) string {
	return strings.Join(slices.DeleteFunc(strings.Fields(s), func(f string) bool {
		low := strings.ToLower(f)
		return strings.HasPrefix(low, "http://") || strings.HasPrefix(low, "https://")
	}), " ")
}
func cardCoversGenericSummary(cardText, resSummary string) bool {
	c, s := strings.Join(strings.Fields(cardText), ""), strings.Join(strings.Fields(resSummary), "")
	cr, sr := []rune(c), []rune(s)
	return len(cr) >= 24 && len(sr) >= 16 && strings.Contains(c, string(sr[:min(24, len(sr))])) && len(sr) <= len(cr)+40
}
