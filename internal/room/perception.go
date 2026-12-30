package room

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"image"
	"image/jpeg"
	"image/png"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/image/draw"
	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

func (r *Room) maybeLaunchPerception(msg *model.Message, cfg *config.Config, hasLink, blockingTurn, linkCandidate, needsRemoteQuote bool, msgCntAtIngress uint64) {
	hasAudio := hasPartKind(msg.Parts, model.PartAudio)
	hasVideo := cfg.Frame.IsVideoEnabled() && hasPartKind(msg.Parts, model.PartVideo)
	hasFile := hasSupportedFilePart(msg.Parts)
	if !hasLink && !hasAudio && !hasVideo && !hasFile && !needsRemoteQuote && !hasPartKind(msg.Parts, model.PartImage, model.PartForward) {
		return
	}
	waitDur := posOr(max(
		secDur(cfg.Policy.MediaWaitSec),
		pick(hasAudio, secDur(cfg.Policy.ASRWaitSec), 0),
		pick(hasVideo, secDur(posOr(cfg.Policy.VideoWaitSec, 8.0)), 0),
		pick(hasLink, secDur(cfg.LinkParser.WaitSec), 0),
	), 3*time.Second)
	r.percLocalSeq++
	pKey, startEpoch, msgCopy := r.percLocalSeq, r.epoch.Load(), cloneMessage(*msg)
	if blockingTurn || linkCandidate || needsRemoteQuote {
		r.inflightPerc[pKey] = &inflightPerception{
			msg: cloneMessage(msgCopy), deadline: time.Now().Add(waitDur),
			blockingTurn: blockingTurn, linkProactiveCandidate: linkCandidate, msgCntAtIngress: msgCntAtIngress,
		}
	}
	r.mgr.wg.Go(func() {
		select {
		case r.mgr.percSem <- struct{}{}:
			defer func() { <-r.mgr.percSem }()
		case <-r.mgr.shutdownCtx.Done():
			return
		}
		parts, changed, remoteRepliedToBot, links := r.runPerception(&msgCopy, cfg, blockingTurn, needsRemoteQuote)
		r.post(func() {
			if wait, arm := r.onPerceptionPatch(pKey, msgCopy.Seq, startEpoch, parts, changed, remoteRepliedToBot, links); arm && r.pendingTrigger != nil {
				r.armDebounce(wait)
			} else if r.pendingTrigger != nil && !r.turnActive && (!r.debounceArmed || !time.Now().Before(r.debounceAt)) {
				r.launchPendingTurn()
			}
		})
	})
}

func (r *Room) isMissingMsgCached(id string, now time.Time) bool {
	r.missingMsgMu.Lock()
	defer r.missingMsgMu.Unlock()
	return r.missingMsgCache.has(id, now, 5*time.Minute)
}

func (r *Room) markMissingMsg(id string, now time.Time) {
	r.missingMsgMu.Lock()
	r.missingMsgCache.set(id, now, 128, 5*time.Minute)
	r.missingMsgMu.Unlock()
}

func (r *Room) applyQuoteMessage(msg, prev *model.Message, curID string, depth int, chain *[]string) {
	if depth == 0 && prev.FromBot {
		msg.RepliedToBot = true
	}
	prevSender := prev.SenderName + pick(prev.FromBot, "(你自己)", "")
	if txt := cmp.Or(strings.TrimSpace(prev.PlainText()), summarizeNonTextParts(prev.Parts)); txt != "" {
		*chain = append(*chain, prevSender+": "+txt)
	}
	if depth != 0 {
		return
	}
	blobs := r.blobs()
	var attachedImg, attachedVid, attachedLink bool
	for _, pp := range prev.Parts {
		if !attachedImg && pp.Kind == model.PartImage &&
			!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool {
				return ep.Kind == model.PartImage && ((pp.SHA256 != "" && ep.SHA256 == pp.SHA256) || (pp.URL != "" && ep.URL == pp.URL) || (pp.FileID != "" && ep.FileID == pp.FileID))
			}) {
			if pp.SHA256 != "" && pp.MimeType != "" && blobs != nil {
				if _, serr := os.Stat(blobs.PathFor(pp.SHA256, pp.MimeType)); serr == nil {
					qImg := pp
					t := strings.TrimSpace(pp.Text)
					qImg.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
					qImg.Text = pick(t != "" && !strings.HasPrefix(t, "[sticker:"), t+", 原发送者: "+prevSender, "原发送者: "+prevSender)
					msg.Parts, attachedImg = append(msg.Parts, qImg), true
				}
			} else if pp.URL != "" || pp.FileID != "" {
				qImg := pp
				t := strings.TrimSpace(pp.Text)
				qImg.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
				qImg.Text = pick(t != "" && !strings.HasPrefix(t, "[sticker:"), t+", 原发送者: "+prevSender, "原发送者: "+prevSender)
				msg.Parts, attachedImg = append(msg.Parts, qImg), true
			}
		} else if !attachedVid && pp.Kind == model.PartVideo &&
			!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool {
				return ep.Kind == model.PartVideo && ((pp.SHA256 != "" && ep.SHA256 == pp.SHA256) || (pp.FileID != "" && ep.FileID == pp.FileID))
			}) {
			if pp.SHA256 != "" && pp.MimeType != "" && blobs != nil {
				if _, serr := os.Stat(blobs.PathFor(pp.SHA256, pp.MimeType)); serr == nil {
					qVid := pp
					qVid.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
					msg.Parts, attachedVid = append(msg.Parts, qVid), true
				}
			} else if pp.URL != "" || pp.FileID != "" {
				// Quoted video was skipped or pending in background; attach for on-demand perception.
				qVid := pp
				qVid.RefMsgID = cmp.Or(prev.PlatformMsgID, curID)
				qVid.MediaStatus = "pending"
				msg.Parts, attachedVid = append(msg.Parts, qVid), true
			}
		} else if !attachedLink && pp.Kind == model.PartLink && pp.Text != "" &&
			!slices.ContainsFunc(msg.Parts, func(ep model.Part) bool { return ep.Kind == model.PartLink && ep.URL == pp.URL }) {
			msg.Parts, attachedLink = append(msg.Parts, pp), true
		}
	}
}

func setQuoteChainText(msg *model.Message, chain []string) {
	if len(chain) == 0 {
		return
	}
	joined := strings.Join(chain, " <- ")
	for i := range msg.Parts {
		if msg.Parts[i].Kind == model.PartQuote && msg.Parts[i].Text == "" {
			msg.Parts[i].Text = joined
		}
	}
}

// resolveQuoteChain performs fast local SQLite quote chain resolution in the Room Actor loop.
// Returns true if the top-level quoted message was missing locally and should be fetched asynchronously.
func (r *Room) resolveQuoteChain(ctx context.Context, msg *model.Message, maxDepth int) bool {
	curID := msg.ReplyToMsgID
	var chain []string
	for depth := 0; depth < posOr(maxDepth, 3) && curID != ""; depth++ {
		prev, err := r.mgr.Store.GetMessageByPlatformID(ctx, r.ch, curID)
		if err != nil || prev == nil {
			if depth == 0 && r.mgr.Transport != nil && !r.isMissingMsgCached(curID, time.Now()) {
				return true
			}
			break
		}
		r.applyQuoteMessage(msg, prev, curID, depth, &chain)
		if prev.ReplyToMsgID == "" || prev.ReplyToMsgID == curID {
			break
		}
		curID = prev.ReplyToMsgID
	}
	setQuoteChainText(msg, chain)
	return false
}

// resolveQuoteRemote fetches a locally-missing top-level quoted message via Transport outside the Room Actor loop.
func (r *Room) resolveQuoteRemote(ctx context.Context, msg *model.Message) (changed bool, repliedToBot bool) {
	curID := msg.ReplyToMsgID
	if curID == "" || r.mgr.Transport == nil || r.isMissingMsgCached(curID, time.Now()) {
		return false, false
	}
	var prev *model.Message
	var err error
	doTimeout(ctx, 1200*time.Millisecond, func(c context.Context) { prev, err = r.mgr.Transport.GetMessage(c, r.ch, curID) })
	if err != nil || prev == nil {
		r.markMissingMsg(curID, time.Now())
		return false, false
	}
	var chain []string
	r.applyQuoteMessage(msg, prev, curID, 0, &chain)
	setQuoteChainText(msg, chain)
	return true, msg.RepliedToBot
}

// --- Async Media, ASR, Forward & Link Perception ---

func (r *Room) linkParserEnabled(cfg *config.Config) bool {
	return r.mgr.Parser != nil && cfg.LinkParser.Enabled && !channelInList(cfg.LinkParser.DisabledChannels, r.ch)
}

func (r *Room) storeImageAsset(ctx context.Context, senderID string, raw []byte, retention time.Duration) (model.MediaAsset, string, bool) {
	asset, blob, ok := r.storeImageAssetBlob(ctx, senderID, raw, retention)
	return asset, blob.Ext, ok
}

func (r *Room) storeImageAssetBlob(ctx context.Context, senderID string, raw []byte, retention time.Duration) (model.MediaAsset, store.CanonicalBlob, bool) {
	if r.mgr.Store != nil && len(raw) > 0 {
		if blob, err := r.mgr.Store.Blobs().PutImage(raw); err == nil {
			if asset, err := r.mgr.Store.RegisterMediaAsset(ctx, r.ch, senderID, blob, retention); err == nil {
				return asset, blob, true
			}
		}
	}
	return model.MediaAsset{}, store.CanonicalBlob{}, false
}

func (r *Room) storeVideoStoryboard(ctx context.Context, senderID string, storyboardJPEG, rawVideo []byte, frameCount, durationMs int, retention time.Duration) (model.MediaAsset, store.CanonicalBlob, bool) {
	if r.mgr.Store == nil || len(storyboardJPEG) == 0 {
		return model.MediaAsset{}, store.CanonicalBlob{}, false
	}
	compExt, compRaw := "", []byte(nil)
	if len(rawVideo) > 0 && len(rawVideo) <= (25<<20) {
		compExt, compRaw = ".raw.mp4", rawVideo
	}
	blob, err := r.mgr.Store.Blobs().PutStoryboard(storyboardJPEG, compExt, compRaw, frameCount, durationMs)
	if err != nil {
		return model.MediaAsset{}, store.CanonicalBlob{}, false
	}
	asset, err := r.mgr.Store.RegisterMediaAsset(ctx, r.ch, senderID, blob, retention)
	if err != nil {
		return model.MediaAsset{}, store.CanonicalBlob{}, false
	}
	return asset, blob, true
}

func (r *Room) perceiveVideoPart(ctx context.Context, senderID string, p *model.Part, cfg *config.Config, retention time.Duration, wantASR bool) bool {
	if p == nil || !cfg.Frame.IsVideoEnabled() || r.mgr.Parser == nil || !r.mgr.Parser.HasSidecar() || r.mgr.Store == nil {
		return false
	}
	if r.mgr.videoPercSem != nil {
		select {
		case r.mgr.videoPercSem <- struct{}{}:
			defer func() { <-r.mgr.videoPercSem }()
		case <-ctx.Done():
			return false
		}
	}
	// Backfill ASR only when a quoted video already has a cached storyboard + raw MP4 companion.
	asrReady := wantASR && r.mgr.Hub != nil && !r.mgr.Hub.IsCircuitOpen("asr")
	if p.SHA256 != "" {
		if !asrReady || p.Transcript != "" || p.ASRStatus != "" {
			return false
		}
		rawVid, err := r.mgr.Store.Blobs().ReadVideoCompanion(p.SHA256)
		if err != nil || len(rawVid) == 0 {
			return false
		}
		p.ASRStatus = "failed"
		if analysis, aerr := r.mgr.Parser.AnalyzeVideoBytes(ctx, rawVid, parser.VideoAnalyzeOptions{
			MaxFrames: 0, AudioOnly: true, ExtractAudio: true, MaxAudioDurationSec: cfg.Frame.MaxVideoDurationSec,
		}); aerr == nil && analysis != nil && len(analysis.AudioBytes) > 0 {
			if tr, terr := r.mgr.Hub.TranscribeWithTimeout(ctx, analysis.AudioFilename, analysis.AudioBytes, 20*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
				p.Transcript, p.ASRStatus = strings.TrimSpace(tr), "ok"
			}
		}
		return true
	}

	maxBytes := int64(posOr(cfg.Frame.MaxInboundVideoMiB, 25)) << 20
	if p.FileSize > 0 && p.FileSize > maxBytes {
		p.MediaStatus = "too_large"
		return true
	}
	var rawVid []byte
	var err error
	if r.mgr.Transport != nil {
		rawVid, _, err = r.mgr.Transport.FetchVideo(ctx, p.URL, p.FileID, maxBytes)
	} else if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
		rawVid, _, _, err = netutil.FetchLimited(ctx, r.mgr.httpBox.Get(), p.URL, maxBytes, nil)
	}
	if errors.Is(err, netutil.ErrResponseTooLarge) {
		p.MediaStatus = "too_large"
		return true
	}
	if err != nil || len(rawVid) == 0 {
		p.MediaStatus = "failed"
		if err != nil {
			r.mgr.Logger.Warn("video perception fetch failed", "channel", r.ch, "err", err)
		}
		return true
	}

	analysis, aerr := r.mgr.Parser.AnalyzeVideoBytes(ctx, rawVid, parser.VideoAnalyzeOptions{
		MaxFrames:           posOr(cfg.Frame.VideoGridFrames, 6),
		MaxDim:              posOr(cfg.Frame.ImageMaxDim, 1280),
		ExtractAudio:        asrReady,
		MaxAudioDurationSec: posOr(cfg.Frame.MaxVideoDurationSec, 180),
	})
	if aerr != nil || analysis == nil || len(analysis.StoryboardJPEG) == 0 {
		p.MediaStatus = pick(errors.Is(aerr, parser.ErrVideoTooLarge), "too_large", "failed")
		if aerr != nil {
			headLen := min(len(rawVid), 16)
			sniffLen := min(len(rawVid), 512)
			r.mgr.Logger.Warn("video perception analyze failed", "channel", r.ch, "bytes", len(rawVid),
				"sniff", http.DetectContentType(rawVid[:sniffLen]), "head_hex", hex.EncodeToString(rawVid[:headLen]), "err", aerr)
		}
		return true
	}
	if analysis.DurationMs > 0 {
		p.DurationMs = analysis.DurationMs
	}
	asset, blob, ok := r.storeVideoStoryboard(ctx, senderID, analysis.StoryboardJPEG, rawVid, analysis.FrameCount, p.DurationMs, retention)
	if !ok {
		p.MediaStatus = "failed"
		return true
	}
	p.MediaID, p.SHA256, p.MimeType, p.Width, p.Height, p.FrameCount = asset.MediaID, asset.SHA256, asset.MimeType, asset.Width, asset.Height, blob.FrameCount
	p.MediaStatus = "ok"
	if wantASR && len(analysis.AudioBytes) > 0 && r.mgr.Hub != nil {
		p.ASRStatus = "failed"
		if tr, terr := r.mgr.Hub.TranscribeWithTimeout(ctx, analysis.AudioFilename, analysis.AudioBytes, 20*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
			p.Transcript, p.ASRStatus = strings.TrimSpace(tr), "ok"
		}
	}
	return true
}

const maxInboundFileBytes int64 = 10 << 20

var memoryRecallCues = []string{"上次", "之前", "以前", "谁说", "谁推荐", "记得", "还记得", "推荐过", "避坑", "黑榜", "红黑榜", "踩过坑", "买过", "去过", "聊过", "发过", "笔记", "备忘", "啥意思", "什么意思", "黑话", "什么梗", "啥梗", "谁懂", "谁常驻", "群里有谁"}

func hasMemoryRecallCue(text string) bool {
	return strings.TrimSpace(text) != "" && util.ContainsAny(text, memoryRecallCues...)
}

func hasSupportedFilePart(parts []model.Part) bool {
	return slices.ContainsFunc(parts, func(p model.Part) bool {
		return p.Kind == model.PartFile && p.Summary == "" && p.MediaStatus == "" && parser.IsSupportedDocFilename(p.Title)
	})
}

func (r *Room) perceiveFilePart(ctx context.Context, p *model.Part) bool {
	if p == nil || p.Kind != model.PartFile || p.Summary != "" {
		return false
	}
	if p.FileSize > 0 && p.FileSize > maxInboundFileBytes {
		p.MediaStatus = "too_large"
		return true
	}
	var (
		raw   []byte
		fname string
		err   error
	)
	if ff, ok := r.mgr.Transport.(transport.FileFetcher); ok {
		raw, fname, err = ff.FetchFile(ctx, r.ch, p.URL, p.FileID, maxInboundFileBytes)
	} else if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
		raw, _, _, err = netutil.FetchLimited(ctx, r.mgr.httpBox.Get(), p.URL, maxInboundFileBytes, nil)
	} else {
		return false
	}
	if errors.Is(err, netutil.ErrResponseTooLarge) {
		p.MediaStatus = "too_large"
		return true
	}
	if err != nil || len(raw) == 0 {
		p.MediaStatus = "failed"
		if err != nil {
			r.mgr.Logger.Debug("group file perception fetch failed", "channel", r.ch, "title", p.Title, "err", err)
		}
		return true
	}
	name := cmp.Or(strings.TrimSpace(p.Title), strings.TrimSpace(fname))
	summary, ok := parser.ExtractDocumentText(ctx, name, p.MimeType, raw, 2500)
	if !ok {
		p.MediaStatus = "failed"
		return true
	}
	p.Summary, p.MediaStatus = summary, "ok"
	return true
}

func (r *Room) decodeAndAnnotateQR(p *model.Part, raw []byte, cfg *config.Config, record func([]string)) bool {
	found := parser.DecodeQRURLs(raw, cfg.LinkParser.IgnoreDomains, cfg.Tools.SSRFAllowHosts, cfg.LinkParser.MaxURLsPerMsg)
	if len(found) == 0 {
		return false
	}
	record(found)
	if qrNote := "[图片含二维码链接: " + strings.Join(found, ", ") + "]"; strings.TrimSpace(p.Text) == "" {
		p.Text = qrNote
	} else if !strings.Contains(p.Text, found[0]) {
		p.Text = strings.TrimSpace(p.Text) + " " + qrNote
	}
	return true
}

func (r *Room) runPerception(msg *model.Message, cfg *config.Config, blockingTurn, needsRemoteQuote bool) ([]model.Part, bool, bool, []parsedLink) {
	percTimeout := pick(hasPartKind(msg.Parts, model.PartVideo), 45*time.Second, 28*time.Second)
	ctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, percTimeout)
	defer cancel()
	retention, linksOn := time.Duration(cfg.Frame.MediaRetentionHours)*time.Hour, r.linkParserEnabled(cfg)
	var changedFlag atomic.Bool
	var remoteRepliedToBot bool
	if needsRemoteQuote {
		if qChanged, qBot := r.resolveQuoteRemote(ctx, msg); qChanged {
			changedFlag.Store(true)
			remoteRepliedToBot = qBot
		}
	}
	var linkResults []*parser.Result
	var qrMu sync.Mutex
	var qrURLs []string
	recordQR := func(found []string) {
		qrMu.Lock()
		for _, u := range found {
			if !slices.Contains(qrURLs, u) {
				qrURLs = append(qrURLs, u)
			}
		}
		qrMu.Unlock()
	}

	hasLinkPart, linkTimeout := hasPartKind(msg.Parts, model.PartLink), intSec(posOr(cfg.LinkParser.TimeoutSec, 12))
	var msgForLinks model.Message
	if linksOn && !hasLinkPart {
		msgForLinks = cloneMessage(*msg)
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	qrScanned := make([]bool, len(msg.Parts))
	for i := range msg.Parts {
		switch p := &msg.Parts[i]; p.Kind {
		case model.PartImage:
			if p.SHA256 == "" {
				idx := i
				g.Go(func() error {
					raw := r.fetchInboundImage(gctx, p, int64(cfg.Frame.MaxImageMiB)<<20)
					asset, blob, ok := r.storeImageAssetBlob(gctx, msg.SenderID, raw, retention)
					if !ok {
						return nil
					}
					p.MediaID, p.SHA256, p.MimeType, p.Width, p.Height = asset.MediaID, asset.SHA256, asset.MimeType, asset.Width, asset.Height
					p.FrameCount, p.DurationMs = blob.FrameCount, blob.DurationMs
					changedFlag.Store(true)
					qrScanned[idx] = true
					if linksOn && blob.FrameCount <= 1 {
						r.decodeAndAnnotateQR(p, raw, cfg, recordQR)
					}
					if cfg.Sticker.AutoCollect && r.mgr.Policy != nil && !r.isMentionOnly() {
						hour := time.Now().In(cfg.Location()).Hour()
						if ok, err := r.mgr.Policy.EvalAutoCollectSticker(r.ch, policy.PolicyEnv{
							IsGroup: r.ch.IsGroup(), FromBot: msg.FromBot, IsAdmin: cfg.IsAdmin(msg.SenderID),
							IsNight: isNightHour(hour), Hour: hour, ImageKB: len(raw) / 1024, Rand: rand.Float64(),
						}); err == nil && ok {
							rawCopy := raw
							ext, sha, mime := blob.Ext, asset.SHA256, asset.MimeType
							select {
							case r.mgr.autoCollSem <- struct{}{}:
								r.mgr.wg.Go(func() {
									defer func() { <-r.mgr.autoCollSem }()
									acCtx, acCancel := context.WithTimeout(r.mgr.shutdownCtx, 15*time.Second)
									defer acCancel()
									r.autoCollectSticker(acCtx, cfg, rawCopy, ext, sha, mime)
								})
							default:
							}
						}
					}
					return nil
				})
			}
		case model.PartVideo:
			if cfg.Frame.IsVideoEnabled() && (p.SHA256 == "" || (blockingTurn && cfg.Frame.IsVideoASREnabled() && p.Transcript == "" && p.ASRStatus == "")) {
				if !blockingTurn && p.SHA256 == "" && cfg.Frame.VideoBGPerception == "off" {
					p.MediaStatus = "skipped"
					changedFlag.Store(true)
					continue
				}
				wantASR := cfg.Frame.IsVideoASREnabled() && (blockingTurn || cfg.Frame.VideoBGPerception == "full")
				g.Go(func() error {
					if r.perceiveVideoPart(gctx, msg.SenderID, p, cfg, retention, wantASR) {
						changedFlag.Store(true)
					}
					return nil
				})
			}
		case model.PartAudio:
			if p.Transcript == "" && p.FileID != "" && r.mgr.Transport != nil {
				g.Go(func() error {
					p.ASRStatus = "failed"
					if audioBytes, fname, err := r.mgr.Transport.FetchAudio(gctx, p.FileID, "wav"); err == nil {
						if text, terr := r.mgr.Hub.Transcribe(gctx, fname, audioBytes); terr == nil {
							p.Transcript, p.ASRStatus = text, "ok"
						}
					}
					changedFlag.Store(true)
					return nil
				})
			}
		case model.PartFile:
			if p.Summary == "" && p.MediaStatus == "" && (blockingTurn || parser.IsSupportedDocFilename(p.Title)) {
				if !parser.IsSupportedDocFilename(p.Title) {
					p.MediaStatus = "unsupported"
					continue
				}
				g.Go(func() error {
					if r.perceiveFilePart(gctx, p) {
						changedFlag.Store(true)
					}
					return nil
				})
			}
		case model.PartForward:
			if len(p.Nodes) == 0 && p.FileID != "" && r.mgr.Transport != nil {
				g.Go(func() error {
					if nodes, err := r.mgr.Transport.GetForward(gctx, p.FileID, 20); err == nil && len(nodes) > 0 {
						fg, fgCtx := errgroup.WithContext(gctx)
						fg.SetLimit(3)
						for ni := range nodes {
							idx := ni
							if nodes[idx].Kind == model.PartImage && nodes[idx].URL != "" && nodes[idx].SHA256 == "" {
								fg.Go(func() error {
									if fetched, _, ok := r.fetchLinkImagePartWithRaw(fgCtx, msg.SenderID, nodes[idx].URL, nil, cfg, retention); ok {
										fetched.Text, nodes[idx] = nodes[idx].Text, fetched
									}
									return nil
								})
							} else if nodes[idx].Kind == model.PartVideo && nodes[idx].SHA256 == "" && cfg.Frame.IsVideoEnabled() {
								fg.Go(func() error {
									r.perceiveVideoPart(fgCtx, msg.SenderID, &nodes[idx], cfg, retention, blockingTurn && cfg.Frame.IsVideoASREnabled())
									return nil
								})
							}
						}
						_ = fg.Wait()
						p.Nodes = nodes
						changedFlag.Store(true)
					}
					return nil
				})
			}
		}
	}

	if linksOn && !hasLinkPart {
		g.Go(func() error {
			effLinkTimeout := linkTimeout
			if slices.ContainsFunc(r.mgr.Parser.ExtractMessageLinks(&msgForLinks, cfg.LinkParser.MaxURLsPerMsg), func(lk parser.ExtractedLink) bool {
				return strings.Contains(strings.ToLower(lk.URL), "xiaoheihe.cn")
			}) {
				effLinkTimeout = max(effLinkTimeout, 24*time.Second)
			}
			lCtx, lCancel := context.WithTimeout(gctx, effLinkTimeout)
			defer lCancel()
			linkResults = r.mgr.Parser.ParseMessageLinks(lCtx, &msgForLinks, cfg.LinkParser.MaxURLsPerMsg)
			return nil
		})
	}
	_ = g.Wait()

	if blobs := r.blobs(); linksOn && len(linkResults) == 0 && len(qrURLs) == 0 && !hasLinkPart && blobs != nil {
		for i := range msg.Parts {
			if qrScanned[i] {
				continue
			}
			if p := &msg.Parts[i]; p.Kind == model.PartImage && p.SHA256 != "" && p.MimeType != "" && p.FrameCount <= 1 {
				if raw, err := os.ReadFile(blobs.PathFor(p.SHA256, p.MimeType)); err == nil && len(raw) > 0 && r.decodeAndAnnotateQR(p, raw, cfg, recordQR) {
					changedFlag.Store(true)
					break
				}
			}
		}
	}
	if len(qrURLs) > 0 && linksOn {
		qrTimeout := linkTimeout
		if slices.ContainsFunc(qrURLs, func(u string) bool { return strings.Contains(strings.ToLower(u), "xiaoheihe.cn") }) {
			qrTimeout = max(qrTimeout, 24*time.Second)
		}
		for _, qr := range withTimeout(ctx, qrTimeout, func(c context.Context) []*parser.Result {
			return r.mgr.Parser.ParseRawURLs(c, qrURLs, cfg.LinkParser.MaxURLsPerMsg)
		}) {
			if qr != nil && (qr.CanonicalURL == "" || !slices.ContainsFunc(linkResults, func(ex *parser.Result) bool { return ex != nil && ex.CanonicalURL == qr.CanonicalURL })) {
				linkResults = append(linkResults, qr)
			}
		}
	}

	changed := changedFlag.Load()
	var parsedLinks []parsedLink
	if len(linkResults) > 0 {
		var linkChanged bool
		parsedLinks, linkChanged = r.attachParsedLinks(ctx, msg, linkResults, cfg, retention)
		changed = changed || linkChanged
	}
	if changed {
		_ = r.mgr.Store.PatchMessageParts(ctx, msg)
	}
	return slices.Clone(msg.Parts), changed, remoteRepliedToBot, parsedLinks
}

func (r *Room) fetchInboundImage(ctx context.Context, p *model.Part, maxBytes int64) []byte {
	if strings.HasPrefix(p.URL, "http://") || strings.HasPrefix(p.URL, "https://") {
		var code int
		var err error
		for attempt := range 2 {
			var raw []byte
			if raw, _, code, err = netutil.FetchLimited(ctx, r.mgr.httpBox.Get(), p.URL, maxBytes, nil); err == nil && code < 400 && len(raw) > 0 {
				return raw
			}
			if errors.Is(err, netutil.ErrResponseTooLarge) || (code >= 400 && code < 500) || attempt == 1 || !sleepOrCtx(ctx, 300*time.Millisecond) {
				break
			}
		}
		if errors.Is(err, netutil.ErrResponseTooLarge) {
			r.mgr.Logger.Debug("image perception skipped: oversized", "channel", r.ch, "err", err)
		} else {
			r.mgr.Logger.Warn("image perception fetch failed", "channel", r.ch, "status", code, "err", err)
		}
	}
	return nil
}

func (r *Room) attachParsedLinks(ctx context.Context, msg *model.Message, linkResults []*parser.Result, cfg *config.Config, retention time.Duration) ([]parsedLink, bool) {
	var hasRichCard, hasExistingImg bool
	var cardSummaryText string
	for _, p := range msg.Parts {
		if p.Kind == model.PartCard && strings.TrimSpace(p.Title) != "" {
			hasRichCard, cardSummaryText = true, cardSummaryText+" "+strings.TrimSpace(p.Title)+" "+strings.TrimSpace(p.Summary)
		} else if p.Kind == model.PartImage {
			hasExistingImg = true
		}
	}
	isDirectTrigger, visionBudget, userNoURL := msg.MentionedBot || msg.RepliedToBot || !r.ch.IsGroup(), max(cfg.LinkParser.VisionImages, 0), stripURLsForDedup(msg.TextOnly())

	type visionTask struct {
		linkIdx     int
		isCover, ok bool
		isVideoSB   bool
		res         *parser.Result
		url         string
		headers     map[string]string
		part        model.Part
		raw         []byte
	}
	var parsedLinks []parsedLink
	var vTasks []visionTask
	changed := false

	for _, res := range linkResults {
		compact := res.CompactForContext(pick(res.Platform == "bilibili", 700, 450))
		if compact == "" {
			continue
		}
		if res.Platform == "generic" {
			resSum := strings.TrimSpace(res.Summary)
			resTitle := strings.TrimSpace(res.Title)
			if (hasRichCard && ((resSum == "" && strings.TrimSpace(res.Author) == "" && strings.TrimSpace(res.Stats) == "") ||
				cardCoversGenericSummary(cardSummaryText, resSum) ||
				(resTitle != "" && len([]rune(resTitle)) <= 4 && !strings.Contains(cardSummaryText, resTitle)))) ||
				(userNoURL != "" && ((resSum != "" && cardCoversGenericSummary(userNoURL, resSum)) || (resTitle != "" && cardCoversGenericSummary(userNoURL, resTitle)))) {
				continue
			}
		}
		msg.Parts = append(msg.Parts, model.Part{Kind: model.PartLink, URL: res.CanonicalURL, Title: res.Title, Summary: res.Summary, Text: compact})
		linkIdx := len(parsedLinks)
		parsedLinks, changed = append(parsedLinks, parsedLink{res: res}), true

		if !hasExistingImg && len(vTasks) < visionBudget && r.mgr.Store != nil {
			canVideoSB := isDirectTrigger && cfg.Frame.IsVideoEnabled() && r.mgr.Parser != nil && r.mgr.Parser.HasSidecar() &&
				!res.HasTranscript && strings.TrimSpace(res.AISummary) == "" && len(res.Images) == 0 &&
				(res.DurationSec <= 0 || res.DurationSec <= posOr(cfg.Frame.MaxVideoDurationSec, 180)) &&
				((res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0) || (res.Video != nil && strings.TrimSpace(res.Video.URL) != ""))
			if canVideoSB {
				vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isVideoSB: true, res: res})
			} else if len(res.Images) > 0 {
				for _, img := range res.Images[:min(len(res.Images), visionBudget-len(vTasks))] {
					vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isCover: img.URL == res.CoverURL || res.CoverURL == "", url: img.URL, headers: img.Headers})
				}
			} else if res.CoverURL != "" && (isDirectTrigger || !res.HasTranscript) {
				hdrs := res.CoverHeaders
				if len(hdrs) == 0 && res.Platform == "bilibili" {
					hdrs = map[string]string{"Referer": "https://www.bilibili.com/"}
				}
				vTasks = append(vTasks, visionTask{linkIdx: linkIdx, isCover: true, url: res.CoverURL, headers: hdrs})
			}
		}
	}

	if len(vTasks) > 0 {
		hasVidTask := slices.ContainsFunc(vTasks, func(tk visionTask) bool { return tk.isVideoSB })
		vCtx, vCancel := context.WithTimeout(ctx, pick(hasVidTask, 16*time.Second, 3500*time.Millisecond))
		var vg errgroup.Group
		vg.SetLimit(3)
		for i := range vTasks {
			vg.Go(func() error {
				tk := &vTasks[i]
				if tk.isVideoSB && tk.res != nil {
					vURL, hdrs := "", map[string]string(nil)
					if tk.res.Video != nil {
						vURL, hdrs = tk.res.Video.URL, tk.res.Video.Headers
					}
					wantASR := cfg.Frame.IsVideoASREnabled() && r.mgr.Hub != nil
					if analysis, aerr := r.mgr.Parser.AnalyzeVideoRemote(vCtx, vURL, tk.res.VideoBvid, tk.res.VideoCid, hdrs, parser.VideoAnalyzeOptions{
						MaxFrames: posOr(cfg.Frame.VideoGridFrames, 6), MaxDim: posOr(cfg.Frame.ImageMaxDim, 1280),
						ExtractAudio: wantASR, MaxAudioDurationSec: posOr(cfg.Frame.MaxVideoDurationSec, 180),
						MaxBytes: int64(posOr(cfg.LinkParser.MaxVideoMiB, 20)) << 20,
					}); aerr == nil && analysis != nil && len(analysis.StoryboardJPEG) > 0 {
						if asset, blob, ok := r.storeVideoStoryboard(vCtx, msg.SenderID, analysis.StoryboardJPEG, nil, analysis.FrameCount, cmp.Or(analysis.DurationMs, tk.res.DurationSec*1000), retention); ok {
							vp := model.Part{
								Kind: model.PartVideo, URL: tk.res.CanonicalURL, MediaID: asset.MediaID, SHA256: asset.SHA256,
								MimeType: asset.MimeType, Width: asset.Width, Height: asset.Height, FrameCount: blob.FrameCount,
								DurationMs: cmp.Or(analysis.DurationMs, tk.res.DurationSec*1000), MediaStatus: "ok",
							}
							if wantASR && len(analysis.AudioBytes) > 0 {
								if tr, terr := r.mgr.Hub.TranscribeWithTimeout(vCtx, analysis.AudioFilename, analysis.AudioBytes, 10*time.Second); terr == nil && strings.TrimSpace(tr) != "" {
									vp.Transcript, vp.ASRStatus = strings.TrimSpace(tr), "ok"
								}
							}
							tk.part, tk.ok = vp, true
							return nil
						}
					} else if aerr != nil && r.mgr.shutdownCtx.Err() == nil && !errors.Is(aerr, parser.ErrVideoTooLarge) {
						r.mgr.Logger.Warn("link video remote storyboard failed", "channel", r.ch, "platform", tk.res.Platform, "err", aerr)
					}
					// Fallback to cover thumbnail if video storyboard extraction failed.
					if tk.res.CoverURL != "" {
						hdrs := tk.res.CoverHeaders
						if len(hdrs) == 0 && tk.res.Platform == "bilibili" {
							hdrs = map[string]string{"Referer": "https://www.bilibili.com/"}
						}
						if part, raw, ok := r.fetchLinkImagePartWithRaw(vCtx, msg.SenderID, tk.res.CoverURL, hdrs, cfg, retention); ok {
							tk.part, tk.ok = part, true
							if len(raw) <= 8<<20 {
								tk.raw = raw
							}
						}
					}
					return nil
				}
				if part, raw, ok := r.fetchLinkImagePartWithRaw(vCtx, msg.SenderID, tk.url, tk.headers, cfg, retention); ok {
					tk.part, tk.ok = part, true
					if tk.isCover && len(raw) <= 8<<20 {
						tk.raw = raw
					}
				}
				return nil
			})
		}
		_ = vg.Wait()
		vCancel()
		for _, tk := range vTasks {
			if tk.ok {
				msg.Parts = append(msg.Parts, tk.part)
				if len(tk.raw) > 0 && len(parsedLinks[tk.linkIdx].cover) == 0 {
					parsedLinks[tk.linkIdx].cover = tk.raw
				}
			}
		}
	}
	return parsedLinks, changed
}

func (r *Room) fetchLinkImagePartWithRaw(ctx context.Context, senderID, imgURL string, headers map[string]string, cfg *config.Config, retention time.Duration) (model.Part, []byte, bool) {
	if r.mgr.Store == nil || imgURL == "" {
		return model.Part{}, nil, false
	}
	cctx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()
	maxBytes := int64(8 << 20)
	if cfg != nil && cfg.Frame.MaxImageMiB > 0 {
		maxBytes = min(maxBytes, int64(cfg.Frame.MaxImageMiB)<<20)
	}
	var raw []byte
	var err error
	if r.mgr.Parser != nil {
		raw, err = r.mgr.Parser.FetchMedia(cctx, parser.MediaAsset{Kind: parser.MediaImage, URL: imgURL, Headers: headers}, maxBytes)
	} else if data, _, code, ferr := netutil.FetchLimited(cctx, r.mgr.httpBox.Get(), imgURL, maxBytes, headers); ferr == nil && code < 400 {
		raw = data
	}
	if err != nil || len(raw) == 0 {
		return model.Part{}, nil, false
	}
	if asset, blob, ok := r.storeImageAssetBlob(cctx, senderID, raw, retention); ok {
		return model.Part{Kind: model.PartImage, URL: imgURL, MediaID: asset.MediaID, SHA256: asset.SHA256, MimeType: asset.MimeType, Width: asset.Width, Height: asset.Height, FrameCount: blob.FrameCount, DurationMs: blob.DurationMs}, raw, true
	}
	return model.Part{}, nil, false
}

const (
	maxPendingReviewStickers      = 200
	saturatedReadyStickerCount    = 2000
	saturatedAutoCollectSamplePct = 0.10
	staticStickerCompressMin      = 256 << 10
	staticStickerCompressMaxD     = 768
)

// isLikelyScreenshotBytes performs a fast header-only dimension/aspect-ratio check (~0.05ms)
// to skip obvious phone/desktop screenshots before invoking local multimodal Decision inference.
func isLikelyScreenshotBytes(raw []byte) bool {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
		return false
	}
	longSide, shortSide := max(cfg.Width, cfg.Height), min(cfg.Width, cfg.Height)
	aspect := float64(longSide) / float64(shortSide)
	return (longSide >= 1200 && aspect >= 1.9) || (longSide >= 1400 && shortSide >= 800)
}

func imageHasTransparency(img image.Image) bool {
	if op, ok := img.(interface{ Opaque() bool }); ok {
		return !op.Opaque()
	}
	b := img.Bounds()
	stepX, stepY := max(b.Dx()/32, 1), max(b.Dy()/32, 1)
	for y := b.Min.Y; y < b.Max.Y; y += stepY {
		for x := b.Min.X; x < b.Max.X; x += stepX {
			if _, _, _, a := img.At(x, y).RGBA(); a < 0xffff {
				return true
			}
		}
	}
	return false
}

func compressStaticSticker(raw []byte, fallbackExt string) ([]byte, string) {
	cfgImg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfgImg.Width <= 0 || cfgImg.Height <= 0 || int64(cfgImg.Width)*int64(cfgImg.Height) > 36_000_000 {
		return raw, fallbackExt
	}
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return raw, fallbackExt
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	target := src
	if m := max(w, h); m > staticStickerCompressMaxD {
		scale := float64(staticStickerCompressMaxD) / float64(m)
		nw, nh := max(1, int(math.Round(float64(w)*scale))), max(1, int(math.Round(float64(h)*scale)))
		dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
		draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, b, draw.Src, nil)
		target = dst
	}
	var out bytes.Buffer
	if imageHasTransparency(target) {
		if err := (&png.Encoder{CompressionLevel: png.BestCompression}).Encode(&out, target); err == nil && out.Len() > 0 && out.Len() < len(raw) {
			return out.Bytes(), ".png"
		}
		return raw, fallbackExt
	}
	if err := jpeg.Encode(&out, target, &jpeg.Options{Quality: 82}); err == nil && out.Len() > 0 && out.Len() < len(raw) {
		return out.Bytes(), ".jpg"
	}
	return raw, fallbackExt
}

func (r *Room) autoCollectSticker(ctx context.Context, cfg *config.Config, raw []byte, fallbackExt, canonicalSHA, canonicalMime string) {
	if len(raw) == 0 {
		return
	}
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:])

	// Fast pre-Decision dedup: skip already-seen stickers before spending a Decision API call.
	// When Decision is disabled, enforce the needs_review cap upfront; when Decision is enabled,
	// allow high-confidence autoPromote stickers through even when needs_review is full (and FIFO-rotate needs_review).
	if r.mgr.Store != nil {
		if exists, err := r.mgr.Store.HasStickerSHA256(ctx, hash); err == nil && exists {
			r.mgr.statStickerDedupSkipped.Add(1)
			return
		}
		if !r.decisionConfigured(cfg) {
			if cnt, err := r.mgr.Store.CountStickers(ctx, "needs_review"); err == nil && cnt >= maxPendingReviewStickers {
				return
			}
		}
	}

	ext, isAnim := cmp.Or(fallbackExt, ".png"), false
	if ce, _, ok := store.DetectAnimatedKind(raw); ok {
		isAnim = true
		switch ce {
		case ".raw.gif":
			ext = ".gif"
		case ".raw.webp":
			ext = ".webp"
		case ".raw.apng":
			ext = ".png"
		}
	}
	pack := cmp.Or(cfg.Sticker.DefaultPack, "default")
	dir := filepath.Join(cfg.Sticker.PackDir, pack)
	if _, err := os.Stat(filepath.Join(dir, hash[:16]+ext)); err == nil {
		r.mgr.statStickerDedupSkipped.Add(1)
		return
	}

	var draftIntent string
	var autoPromote bool
	if r.decisionConfigured(cfg) {
		if !isAnim && isLikelyScreenshotBytes(raw) {
			return
		}
		if r.mgr.Store != nil {
			if revCnt, err := r.mgr.Store.CountStickers(ctx, "needs_review"); err == nil && revCnt >= maxPendingReviewStickers {
				if readyCnt, rerr := r.mgr.Store.CountStickers(ctx, "ready"); rerr == nil && readyCnt >= saturatedReadyStickerCount && rand.Float64() >= saturatedAutoCollectSamplePct {
					return
				}
			}
		}
		var checkBytes []byte
		var checkMime string
		if canonicalSHA != "" {
			if tb, tm, ok := r.mgr.getDecisionThumb(canonicalSHA); ok && len(tb) > 0 {
				checkBytes, checkMime = tb, tm
			}
		}
		if len(checkBytes) == 0 {
			checkBytes, checkMime = raw, cmp.Or(canonicalMime, "image/jpeg")
			if blobs := r.blobs(); blobs != nil && canonicalSHA != "" && canonicalMime != "" {
				if canon, err := os.ReadFile(blobs.PathFor(canonicalSHA, canonicalMime)); err == nil && len(canon) > 0 {
					checkBytes, checkMime = canon, canonicalMime
				}
			}
			checkBytes, checkMime = downscaleDecisionImage(checkBytes, checkMime)
			if canonicalSHA != "" && len(checkBytes) > 0 {
				r.mgr.putDecisionThumb(canonicalSHA, checkBytes, checkMime)
			}
		}
		allow, promote, mood := r.checkAutoCollectStickerDecision(ctx, cfg, checkBytes, checkMime)
		if !allow {
			return
		}
		if desc := strings.TrimSpace(stickerMoodChoiceCriteria[mood]); desc != "" {
			draftIntent = desc
			autoPromote = promote
		}
	}

	writeBytes := raw
	if !isAnim && len(raw) > staticStickerCompressMin {
		writeBytes, ext = compressStaticSticker(raw, ext)
	}
	name := hash[:16] + ext
	if os.MkdirAll(dir, 0o755) != nil {
		return
	}
	dst := filepath.Join(dir, name)
	if _, err := os.Stat(dst); os.IsNotExist(err) {
		_ = os.WriteFile(dst, writeBytes, 0o644)
	}
	if r.mgr.Store != nil {
		status := "needs_review"
		contentText := ""
		if autoPromote && draftIntent != "" {
			status = "ready"
			contentText = draftIntent
		}
		stkID := "stk_" + hash[:12]
		if err := r.mgr.Store.UpsertSticker(ctx, model.Sticker{
			StickerID: stkID, PackID: pack, SHA256: hash, RelPath: filepath.Join(pack, name),
			Status: status, IntentText: draftIntent, ContentText: contentText, CreatedAt: time.Now(),
		}, nil, nil); err == nil {
			r.mgr.statStickerAutoCollected.Add(1)
			if status == "needs_review" {
				if evicted, eerr := r.mgr.Store.EvictOldestReviewStickers(ctx, maxPendingReviewStickers); eerr == nil {
					for _, rp := range evicted {
						_ = os.Remove(filepath.Join(cfg.Sticker.PackDir, rp))
					}
				}
			}
			if status == "ready" && r.mgr.Stickers != nil {
				r.mgr.wg.Go(func() {
					rctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 15*time.Second)
					defer cancel()
					_ = r.mgr.Stickers.ReindexOne(rctx, stkID)
				})
			}
		}
	}
}
