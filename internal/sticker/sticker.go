package sticker

import (
	"cmp"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
	"github.com/iMMIQ/fatfish/internal/vec"
)

type SearchHit struct {
	Sticker      model.Sticker `json:"sticker"`
	FinalScore   float64       `json:"final_score"`
	IntentScore  float64       `json:"intent_score"`
	ContentScore float64       `json:"content_score"`
	FTSScore     float64       `json:"fts_score"`
	RRFScore     float64       `json:"rrf_score"`
	RerankScore  float64       `json:"rerank_score"`
	DecayFactor  float64       `json:"decay_factor"`
}

// Engine implements dual-vector (v_intent + v_content) sticker retrieval with doc-only centering,
// 3-way hybrid recall (FTS5 + v_intent + v_content), RRF, Rerank, anti-repeat decay, and MMR.
type Engine struct {
	store                 *store.Store
	hub                   *infer.Hub
	cfg                   config.StickerConfig
	dim                   int
	log                   *slog.Logger
	mu                    sync.RWMutex
	stickers              map[string]model.Sticker
	intentIdx, contentIdx *vec.FlatF16Index
	asyncSem              chan struct{}
	asyncWG               sync.WaitGroup
}

func NewEngine(st *store.Store, hub *infer.Hub, cfg config.StickerConfig, dim int, logger *slog.Logger) *Engine {
	dim, alpha := cmp.Or(max(dim, 0), 2048), float32(cfg.DocCenteringAlpha)
	return &Engine{
		store: st, hub: hub, cfg: cfg, dim: dim, log: cmp.Or(logger, slog.Default()),
		stickers: make(map[string]model.Sticker), intentIdx: vec.NewFlatF16Index(dim, alpha),
		contentIdx: vec.NewFlatF16Index(dim, alpha), asyncSem: make(chan struct{}, 32),
	}
}

func (e *Engine) UpdateConfig(cfg config.StickerConfig) { e.mu.Lock(); e.cfg = cfg; e.mu.Unlock() }
func (e *Engine) getConfig() config.StickerConfig       { e.mu.RLock(); defer e.mu.RUnlock(); return e.cfg }
func (e *Engine) Drain(timeout time.Duration) {
	if !util.WaitGroupTimeout(&e.asyncWG, timeout) {
		e.log.Warn("sticker async drain timed out", "timeout", timeout)
	}
}

var stickerMimeByExt = map[string]string{".gif": "image/gif", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".webp": "image/webp"}

func MimeTypeFor(st model.Sticker) string {
	return cmp.Or(stickerMimeByExt[strings.ToLower(filepath.Ext(st.RelPath))], "image/png")
}

// LoadIndex streams all ready stickers and pre-centered float16 dual vectors into RAM.
func (e *Engine) LoadIndex(ctx context.Context) (int, error) {
	cfg := e.getConfig()
	cnt, _ := e.store.CountStickers(ctx, "ready")
	alpha := float32(cfg.DocCenteringAlpha)
	intentIdx, contentIdx := vec.NewFlatF16Index(e.dim, alpha), vec.NewFlatF16Index(e.dim, alpha)
	intentIdx.Reserve(cnt)
	contentIdx.Reserve(cnt)
	stMap, maxBytes, skipped := make(map[string]model.Sticker, cnt), int64(max(cfg.MaxSendMiB, 0))<<20, 0
	if _, err := e.store.StreamStickers(ctx, "ready", func(r store.StickerRow) {
		if maxBytes > 0 && e.stickerFileSize(r.Sticker) > maxBytes {
			skipped++
			return
		}
		stMap[r.Sticker.StickerID] = r.Sticker
		intentIdx.UpsertPreencoded(r.Sticker.StickerID, r.IntentF16)
		contentIdx.UpsertPreencoded(r.Sticker.StickerID, r.ContentF16)
	}); err != nil {
		return 0, err
	}
	if skipped > 0 {
		e.log.Info("skipped oversized stickers from vector index", "count", skipped, "max_send_mib", cfg.MaxSendMiB)
	}
	intentIdx.SetMean(e.loadMeanMeta(ctx, "sticker_mean_intent"), alpha)
	contentIdx.SetMean(e.loadMeanMeta(ctx, "sticker_mean_content"), alpha)
	e.mu.Lock()
	e.stickers, e.intentIdx, e.contentIdx = stMap, intentIdx, contentIdx
	e.mu.Unlock()
	return len(stMap), nil
}

func (e *Engine) saveMeanMeta(ctx context.Context, key string, mean []float32) {
	if e.store != nil && len(mean) == e.dim {
		_ = e.store.SetMeta(ctx, key, base64.StdEncoding.EncodeToString(vec.EncodeFloat16(mean)))
	}
}
func (e *Engine) loadMeanMeta(ctx context.Context, key string) []float32 {
	if e.store != nil {
		if b64, err := e.store.GetMeta(ctx, key); err == nil && b64 != "" {
			if raw, err := base64.StdEncoding.DecodeString(b64); err == nil && len(raw) == e.dim*2 {
				return vec.DecodeFloat16(raw)
			}
		}
	}
	return nil
}

type SearchOptions struct {
	ChannelID      model.ChannelID
	Query          string
	ContextQuery   string
	PackID         string
	ExplicitLookup bool
	TopK           int
}

// Search runs 3-way hybrid recall (FTS5 + v_intent + v_content) -> Weighted RRF -> Rerank -> Decay -> MMR.
func (e *Engine) Search(ctx context.Context, opts SearchOptions) ([]SearchHit, error) {
	cfg := e.getConfig()
	opts.TopK = cmp.Or(max(opts.TopK, 0), 5)
	intentW := float32(cmp.Or(max(cfg.ReactionIntentWeight, 0), 0.75))
	if opts.ExplicitLookup {
		intentW = float32(cmp.Or(max(cfg.ExplicitIntentWeight, 0), 0.25))
	}
	var ftsIDs, recent, globalRecent []string
	var intentHits, contentHits []vec.Hit
	e.mu.RLock()
	hasVecs := e.intentIdx.Len() > 0 || e.contentIdx.Len() > 0
	e.mu.RUnlock()

	util.RunParallel(
		func() { ftsIDs, _ = e.store.SearchStickersFTS(ctx, opts.Query, opts.PackID, 20) },
		func() { globalRecent, _ = e.store.RecentStickerUsesGlobal(ctx, 12) },
		func() {
			if opts.ChannelID != "" {
				recent, _ = e.store.RecentStickerUses(ctx, opts.ChannelID, cfg.RecentWindow)
			}
		},
		func() {
			if e.hub == nil || !hasVecs || strings.TrimSpace(opts.Query) == "" || e.hub.IsCircuitOpen("embed") {
				return
			}
			embCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			embs, err := e.hub.Embed(embCtx, []string{opts.Query})
			cancel()
			if err != nil || len(embs) != 1 || len(embs[0]) != e.dim {
				return
			}
			// Hold e.mu.RLock across both read-only scans; filter never re-locks e.mu.
			e.mu.RLock()
			defer e.mu.RUnlock()
			var filter func(string) bool
			if opts.PackID != "" {
				filter = func(id string) bool { st, ok := e.stickers[id]; return ok && st.PackID == opts.PackID }
			}
			util.RunParallel(
				func() { intentHits = e.intentIdx.Search(embs[0], 30, filter) },
				func() { contentHits = e.contentIdx.Search(embs[0], 30, filter) },
			)
		},
	)

	ftsHits := vec.RankedHits(ftsIDs, 20)
	ftsSc, intentSc, contentSc := vec.HitScores(ftsHits), vec.HitScores(intentHits), vec.HitScores(contentHits)
	fused := vec.WeightedRRF([][]vec.Hit{ftsHits, intentHits, contentHits}, []float32{0.8, intentW, 1.0 - intentW}, 60, 25)
	if len(fused) == 0 {
		return nil, nil
	}
	e.mu.RLock()
	cands := make([]SearchHit, 0, len(fused))
	for _, h := range fused {
		if st, ok := e.stickers[h.ID]; ok {
			cands = append(cands, SearchHit{
				Sticker: st, IntentScore: intentSc[h.ID], ContentScore: contentSc[h.ID], FTSScore: ftsSc[h.ID],
				RRFScore: float64(h.Score), FinalScore: float64(h.Score), DecayFactor: 1.0,
			})
		}
	}
	e.mu.RUnlock()
	if len(cands) == 0 {
		return nil, nil
	}

	usedSemantic, usedRerank := len(intentHits) > 0 || len(contentHits) > 0, false
	if rerankQ := cmp.Or(strings.TrimSpace(opts.ContextQuery), opts.Query); e.hub != nil && len(cands) > 1 && rerankQ != "" && !e.hub.IsCircuitOpen("rerank") {
		docs := make([]string, len(cands))
		for i, c := range cands {
			docs[i] = strings.TrimSpace(c.Sticker.IntentText + " | " + c.Sticker.ContentText + " | " + c.Sticker.OCRText)
		}
		rrCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		rr, err := e.hub.Rerank(rrCtx, rerankQ, docs)
		cancel()
		if err == nil && len(rr) > 0 {
			usedRerank = true
			vec.ApplyRerank(len(cands), rr, func(r infer.RerankResult) (int, float64) { return r.Index, r.Score }, func(i int, sc float64) { cands[i].RerankScore, cands[i].FinalScore = sc, sc })
		}
	}
	if e.hub != nil && hasVecs && !usedSemantic && !usedRerank && !opts.ExplicitLookup {
		if cands = slices.DeleteFunc(cands, func(c SearchHit) bool { return !hasSolidLexicalStickerMatch(opts.Query, c.Sticker) }); len(cands) == 0 {
			return nil, nil
		}
		opts.TopK = min(opts.TopK, 2)
	}

	applyRecentDecay(cands, recent, 0.85, 8.0)
	applyRecentDecay(cands, globalRecent, 0.45, 5.0)
	slices.SortFunc(cands, func(a, b SearchHit) int {
		return cmp.Or(cmp.Compare(b.FinalScore, a.FinalScore), cmp.Compare(a.Sticker.StickerID, b.Sticker.StickerID))
	})
	mmrIn, candIDs, candByID := make([]vec.Hit, len(cands)), make([]string, len(cands)), make(map[string]SearchHit, len(cands))
	for i, c := range cands {
		id := c.Sticker.StickerID
		mmrIn[i], candIDs[i], candByID[id] = vec.Hit{ID: id, Score: float32(c.FinalScore)}, id, c
	}
	diverse := vec.MMRRerankF16(mmrIn, e.lookupMMRVecs(candIDs), float32(cfg.MMRLambda), opts.TopK)
	out := make([]SearchHit, len(diverse))
	for i, d := range diverse {
		out[i] = candByID[d.ID]
	}
	return out, nil
}

func (e *Engine) lookupMMRVecs(ids []string) map[string][]uint16 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	vecs := e.intentIdx.LookupF16Batch(ids)
	if len(vecs) < len(ids) {
		missing := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { _, ok := vecs[id]; return ok })
		if extra := e.contentIdx.LookupF16Batch(missing); len(extra) > 0 {
			if vecs == nil {
				return extra
			}
			maps.Copy(vecs, extra)
		}
	}
	return vecs
}

func applyRecentDecay(cands []SearchHit, recent []string, strength, tau float64) {
	firstPos := make(map[string]int, len(recent))
	for idx, id := range recent {
		if _, seen := firstPos[id]; !seen {
			firstPos[id] = idx
		}
	}
	for i := range cands {
		if pos, used := firstPos[cands[i].Sticker.StickerID]; used {
			d := 1.0 - strength*math.Exp(-float64(pos)/tau)
			cands[i].DecayFactor, cands[i].FinalScore = cands[i].DecayFactor*d, cands[i].FinalScore*d
		}
	}
}

// PickOne selects a sticker from Top-8 via calibrated softmax sampling, preferring files within MaxSendMiB.
func (e *Engine) PickOne(ctx context.Context, opts SearchOptions) (*SearchHit, error) {
	opts.TopK = 8
	hits, err := e.Search(ctx, opts)
	if err != nil || len(hits) == 0 {
		return nil, err
	}
	if maxBytes := int64(max(e.getConfig().MaxSendMiB, 0)) << 20; maxBytes > 0 {
		if hits = slices.DeleteFunc(hits, func(h SearchHit) bool { sz := e.stickerFileSize(h.Sticker); return sz > 0 && sz > maxBytes }); len(hits) == 0 {
			return nil, nil
		}
	}
	if len(hits) == 1 {
		return &hits[0], nil
	}
	temp, maxS := 0.25, hits[0].FinalScore
	if span := maxS - hits[len(hits)-1].FinalScore; span > 0 && span < 0.1 {
		temp = max(span*0.55, 0.003)
	}
	weights, sum := make([]float64, len(hits)), 0.0
	for i, h := range hits {
		weights[i] = math.Exp((h.FinalScore - maxS) / temp)
		sum += weights[i]
	}
	for i, r, acc := 0, rand.Float64()*sum, 0.0; i < len(weights); i++ {
		if acc += weights[i]; r <= acc {
			return &hits[i], nil
		}
	}
	return &hits[0], nil
}

// hasSolidLexicalStickerMatch guards degraded FTS5-only mode against single incidental bigram misfires.
func hasSolidLexicalStickerMatch(query string, st model.Sticker) bool {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return false
	}
	doc := strings.ToLower(st.IntentText + " " + st.ContentText + " " + st.OCRText)
	if strings.Contains(doc, q) {
		return true
	}
	toks, seen, matched := strings.Fields(store.TokenizeCJK(q)), make(map[string]bool), 0
	for _, tok := range toks {
		if !seen[tok] {
			if seen[tok] = true; strings.Contains(doc, tok) {
				matched++
			}
		}
	}
	if len(seen) <= 1 {
		return len(seen) == 1 && matched == 1 && len([]rune(toks[0])) >= 2
	}
	return matched >= 2 && (len(seen) < 5 || matched >= 3)
}

func (e *Engine) stickerPath(st model.Sticker) string {
	if filepath.IsAbs(st.RelPath) {
		return st.RelPath
	}
	return filepath.Join(e.getConfig().PackDir, st.RelPath)
}
func (e *Engine) stickerFileSize(st model.Sticker) int64 {
	if fi, err := os.Stat(e.stickerPath(st)); err == nil {
		return fi.Size()
	}
	return 0
}
func (e *Engine) ReadStickerFile(st model.Sticker) ([]byte, error) {
	return os.ReadFile(e.stickerPath(st))
}
func stickerTexts(st model.Sticker) (string, string) {
	it, ct := strings.TrimSpace(st.IntentText), strings.TrimSpace(st.ContentText+" "+st.OCRText)
	return cmp.Or(it, ct), cmp.Or(ct, it)
}
func (e *Engine) removeFromIndex(stickerID string) {
	e.mu.Lock()
	delete(e.stickers, stickerID)
	e.intentIdx.Delete(stickerID)
	e.contentIdx.Delete(stickerID)
	e.mu.Unlock()
}

// DispatchAsync sends a post-ACK reaction sticker on a bounded worker pool (max=32) with epoch check.
func (e *Engine) DispatchAsync(
	ctx context.Context, ch model.ChannelID, expectedEpoch int64, intentQuery, contextQuery string,
	checkEpoch func() int64, sendFn func(ctx context.Context, st model.Sticker, imgBytes []byte) error,
) bool {
	cfg := e.getConfig()
	if !cfg.Enabled || strings.TrimSpace(intentQuery) == "" {
		return false
	}
	select {
	case e.asyncSem <- struct{}{}:
	default:
		return false
	}
	stale := func() bool { return checkEpoch != nil && checkEpoch() != expectedEpoch }
	withTO := func(d time.Duration, fn func(context.Context)) {
		c, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		fn(c)
	}
	e.asyncWG.Go(func() {
		defer func() { <-e.asyncSem }()
		to := time.Duration(cmp.Or(max(cfg.AsyncSendTimeoutSec, 0), 15)) * time.Second
		var hit *SearchHit
		var err error
		withTO(min(to, 6*time.Second), func(c context.Context) {
			hit, err = e.PickOne(c, SearchOptions{ChannelID: ch, Query: intentQuery, ContextQuery: contextQuery})
		})
		if err != nil || hit == nil || stale() {
			return
		}
		raw, err := e.ReadStickerFile(hit.Sticker)
		if err != nil || stale() {
			if err != nil {
				e.log.Warn("sticker read failed", "id", hit.Sticker.StickerID, "err", err)
			}
			return
		}
		withTO(max(to, 10*time.Second), func(c context.Context) { err = sendFn(c, hit.Sticker, raw) })
		if err != nil {
			e.log.Warn("async sticker send failed", "id", hit.Sticker.StickerID, "err", err)
			return
		}
		withTO(3*time.Second, func(c context.Context) { _ = e.store.RecordStickerUse(c, ch, hit.Sticker.StickerID) })
	})
	return true
}

// EnrichAndTag populates missing intent_text and optionally tags untagged needs_review stickers via vision.
func (e *Engine) EnrichAndTag(ctx context.Context, tagUntagged bool) (int, int, error) {
	if e.hub == nil {
		return 0, 0, fmt.Errorf("sticker: inference hub required for enrich/tag")
	}
	rows, err := e.store.ListStickers(ctx, "")
	if err != nil {
		return 0, 0, err
	}
	var enrichedCnt, taggedCnt atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	for _, r := range rows {
		st := r.Sticker
		switch {
		case st.Status == "ready" && strings.TrimSpace(st.IntentText) == "" && strings.TrimSpace(st.ContentText+st.OCRText) != "":
			g.Go(func() error {
				resp, cerr := e.hub.Chat(gctx, "fast", infer.ChatRequest{Messages: []infer.ChatMessage{
					{Role: "system", Content: "Given a sticker visual description/OCR, output a concise comma-separated list of emotions, tones, and chat reply scenes (intent_text) in Chinese. Output plain text only."},
					{Role: "user", Content: strings.TrimSpace(st.ContentText + " " + st.OCRText)},
				}})
				if cerr == nil && strings.TrimSpace(resp.Content) != "" && e.store.UpdateStickerStatus(gctx, st.StickerID, st.Status, st.OCRText, strings.TrimSpace(resp.Content), st.ContentText) == nil {
					enrichedCnt.Add(1)
				}
				return nil
			})
		case tagUntagged && st.Status == "needs_review" && strings.TrimSpace(st.ContentText+st.IntentText) == "":
			g.Go(func() error {
				raw, rerr := e.ReadStickerFile(st)
				if rerr != nil || len(raw) == 0 {
					return nil
				}
				dataURI := "data:" + MimeTypeFor(st) + ";base64," + base64.StdEncoding.EncodeToString(raw)
				p, cerr := infer.ChatJSON[struct {
					OCRText     string `json:"ocr_text"`
					IntentText  string `json:"intent_text"`
					ContentText string `json:"content_text"`
				}](gctx, e.hub, "primary", infer.ChatRequest{Messages: []infer.ChatMessage{
					{Role: "system", Content: `Tag this chat sticker as JSON: {"ocr_text":"...","intent_text":"emotions/reply scenes in Chinese","content_text":"visual description in Chinese"}`},
					{Role: "user", Content: []infer.ContentPart{{Type: "text", Text: "Analyze this sticker:"}, {Type: "image_url", ImageURL: &infer.ImageURL{URL: dataURI}}}},
				}})
				if cerr == nil && (p.IntentText != "" || p.ContentText != "") && e.store.UpdateStickerStatus(gctx, st.StickerID, "needs_review", strings.TrimSpace(p.OCRText), strings.TrimSpace(p.IntentText), strings.TrimSpace(p.ContentText)) == nil {
					taggedCnt.Add(1)
				}
				return nil
			})
		}
	}
	_ = g.Wait()
	return int(enrichedCnt.Load()), int(taggedCnt.Load()), nil
}

// ReindexOne embeds a single sticker (used when approving in Console) and updates the RAM index in-place.
func (e *Engine) ReindexOne(ctx context.Context, stickerID string) error {
	row, err := e.store.GetStickerByID(ctx, stickerID)
	if err != nil || row.Sticker.Status != "ready" {
		e.removeFromIndex(stickerID)
		return err
	}
	var freshEmbs [][]float32
	var meanI, meanC []float32
	alpha := float32(e.getConfig().DocCenteringAlpha)
	if e.hub != nil {
		if it, ct := stickerTexts(row.Sticker); it != "" {
			if embs, err := e.hub.Embed(ctx, []string{it, ct}); err == nil && len(embs) == 2 && len(embs[0]) == e.dim && len(embs[1]) == e.dim {
				freshEmbs, meanI, meanC = embs, e.loadMeanMeta(ctx, "sticker_mean_intent"), e.loadMeanMeta(ctx, "sticker_mean_content")
			}
		}
	}
	var intentBlob, contentBlob []byte
	e.mu.Lock()
	e.stickers[stickerID] = row.Sticker
	if len(freshEmbs) == 2 {
		upsert := func(idx *vec.FlatF16Index, mean, v []float32) []byte {
			idx.SetMean(mean, alpha)
			idx.Upsert(stickerID, v)
			b, _ := idx.EncodeID(stickerID)
			return b
		}
		intentBlob, contentBlob = upsert(e.intentIdx, meanI, freshEmbs[0]), upsert(e.contentIdx, meanC, freshEmbs[1])
	} else {
		e.intentIdx.UpsertPreencoded(stickerID, row.IntentF16)
		e.contentIdx.UpsertPreencoded(stickerID, row.ContentF16)
	}
	e.mu.Unlock()
	if len(freshEmbs) == 2 {
		_ = e.store.UpdateStickerVectors(ctx, stickerID, intentBlob, contentBlob)
	}
	return nil
}

// Reindex computes embeddings for all ready stickers, applies doc-only centering, persists f16 vectors, and reloads RAM.
func (e *Engine) Reindex(ctx context.Context, alpha float64) (int, error) {
	if e.hub == nil {
		return 0, fmt.Errorf("sticker: inference hub required for reindex")
	}
	rows, err := e.store.ListStickers(ctx, "ready")
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	intentTexts, contentTexts := make([]string, len(rows)), make([]string, len(rows))
	for i, r := range rows {
		intentTexts[i], contentTexts[i] = stickerTexts(r.Sticker)
	}
	var intentEmbs, contentEmbs [][]float32
	eg, ectx := errgroup.WithContext(ctx)
	eg.Go(func() (eerr error) { intentEmbs, eerr = e.hub.Embed(ectx, intentTexts); return eerr })
	eg.Go(func() (eerr error) { contentEmbs, eerr = e.hub.Embed(ectx, contentTexts); return eerr })
	if err := eg.Wait(); err != nil {
		return 0, fmt.Errorf("sticker: embed: %w", err)
	}
	buildIdx := func(embs [][]float32, metaKey string) *vec.FlatF16Index {
		raw := make(map[string][]float32, len(rows))
		for i, r := range rows {
			if i < len(embs) && len(embs[i]) == e.dim {
				raw[r.Sticker.StickerID] = embs[i]
			}
		}
		idx := vec.NewFlatF16Index(e.dim, float32(alpha))
		e.saveMeanMeta(ctx, metaKey, idx.RebuildCentering(raw, float32(alpha)))
		return idx
	}
	iIdx, cIdx := buildIdx(intentEmbs, "sticker_mean_intent"), buildIdx(contentEmbs, "sticker_mean_content")
	for _, r := range rows {
		ib, _ := iIdx.EncodeID(r.Sticker.StickerID)
		cb, _ := cIdx.EncodeID(r.Sticker.StickerID)
		if err := e.store.UpdateStickerVectors(ctx, r.Sticker.StickerID, ib, cb); err != nil {
			return 0, err
		}
	}
	return e.LoadIndex(ctx)
}

type EvalQuery struct {
	Query       string   `yaml:"query"`
	ExpectedIDs []string `yaml:"expected_ids"`
}
type EvalReport struct {
	Alpha, RecallAt5  float64
	UniqueTop1, Total int
}

func (e *Engine) EvaluateBenchmark(ctx context.Context, alpha float64, queries []EvalQuery) EvalReport {
	rep := EvalReport{Alpha: alpha, Total: len(queries)}
	if len(queries) == 0 {
		return rep
	}
	hits, top1Set := 0, make(map[string]bool)
	for _, q := range queries {
		if res, err := e.Search(ctx, SearchOptions{Query: q.Query, TopK: 5}); err == nil && len(res) > 0 {
			top1Set[res[0].Sticker.StickerID] = true
			if slices.ContainsFunc(res, func(r SearchHit) bool { return slices.Contains(q.ExpectedIDs, r.Sticker.StickerID) }) {
				hits++
			}
		}
	}
	rep.RecallAt5, rep.UniqueTop1 = float64(hits)/float64(len(queries)), len(top1Set)
	return rep
}
