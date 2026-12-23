package kb

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
	"github.com/iMMIQ/fatfish/internal/vec"
)

// Chunk represents one structured section stored in a read-only external knowledge base (kb.db).
type Chunk struct {
	ID                                                      int64
	Source, BookID, BookTitle, Entity, Breadcrumb, Category string
	PubYear, Priority                                       int
	SourceTier, VerifiedAt                                  string
	TTLDays                                                 int
	SpamScore                                               float64
	Content                                                 string
	Score                                                   float64
}

// SearchOptions configures a read-only knowledge base lookup.
type SearchOptions struct {
	Query, Entity, Category string
	Limit                   int
	SkipRerank              bool
	SkipVector              bool
}

// Service provides zero-RAM read-only FTS5 retrieval + optional lazy int8 vector fusion & local Rerank
// against kb.db, automatically hot-reopening when kb.db is atomically replaced on disk.
type Service struct {
	hub     *infer.Hub
	log     *slog.Logger
	mu      sync.RWMutex
	path    string
	db      *sql.DB
	modTime time.Time
	size    int64
	hasVec  bool
	hasV3   bool
	vecDim  int
}

func NewService(dbPath string, hub *infer.Hub, logger *slog.Logger) *Service {
	return &Service{hub: hub, log: cmp.Or(logger, slog.Default()), path: strings.TrimSpace(dbPath)}
}

func (s *Service) closeLocked() (err error) {
	if s.db != nil {
		err, s.db = s.db.Close(), nil
		s.hasVec, s.hasV3, s.vecDim = false, false, 0
	}
	return err
}

// UpdatePath hot-swaps the configured kb.db path (closing any open handle so the next query opens cleanly).
func (s *Service) UpdatePath(dbPath string) {
	p := strings.TrimSpace(dbPath)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.path != p {
		_ = s.closeLocked()
		s.path, s.modTime, s.size = p, time.Time{}, 0
	}
}

// Enabled reports whether a non-empty kb.db path is configured and currently exists on disk.
func (s *Service) Enabled() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	p := s.path
	s.mu.RUnlock()
	st, err := os.Stat(p)
	return p != "" && err == nil && !st.IsDir() && st.Size() > 0
}

// Close releases the underlying read-only SQLite connection.
func (s *Service) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeLocked()
}

func (s *Service) withDB(fn func(*sql.DB, bool, bool, int) error) error {
	s.mu.RLock()
	p := s.path
	if p == "" {
		s.mu.RUnlock()
		return fmt.Errorf("kb: database path not configured")
	}
	fi, err := os.Stat(p)
	if err != nil {
		s.mu.RUnlock()
		return fmt.Errorf("kb: database unavailable: %w", err)
	}
	if s.db != nil && fi.ModTime().Equal(s.modTime) && fi.Size() == s.size {
		err := fn(s.db, s.hasVec, s.hasV3, s.vecDim)
		s.mu.RUnlock()
		return err
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.path == "" {
		s.mu.Unlock()
		return fmt.Errorf("kb: database path not configured")
	}
	fi, err = os.Stat(s.path)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("kb: database unavailable: %w", err)
	}
	if s.db == nil || !fi.ModTime().Equal(s.modTime) || fi.Size() != s.size {
		_ = s.closeLocked()
		u := &url.URL{Scheme: "file", Path: s.path, RawQuery: "mode=ro&immutable=1&_pragma=temp_store(MEMORY)&_pragma=cache_size(-4000)&_pragma=mmap_size(33554432)"}
		db, oerr := sql.Open("sqlite", u.String())
		if oerr != nil {
			s.mu.Unlock()
			return fmt.Errorf("kb: open sqlite: %w", oerr)
		}
		db.SetMaxOpenConns(2)
		db.SetMaxIdleConns(1)
		if perr := db.Ping(); perr != nil {
			_ = db.Close()
			s.mu.Unlock()
			return fmt.Errorf("kb: ping sqlite: %w", perr)
		}
		hasVec, vecDim := detectKBVectors(db)
		hasV3 := detectKBSchemaV3(db)
		s.db, s.modTime, s.size, s.hasVec, s.hasV3, s.vecDim = db, fi.ModTime(), fi.Size(), hasVec, hasV3, vecDim
	}
	s.mu.Unlock()

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return fmt.Errorf("kb: database closed")
	}
	return fn(s.db, s.hasVec, s.hasV3, s.vecDim)
}

func detectKBSchemaV3(db *sql.DB) bool {
	rows, err := db.Query(`PRAGMA table_info(kb_chunks)`)
	if err != nil {
		return false
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk) == nil {
			have[name] = true
		}
	}
	return have["source_tier"] && have["verified_at"] && have["ttl_days"] && have["spam_score"]
}

func detectKBVectors(db *sql.DB) (bool, int) {
	var tbl string
	if err := db.QueryRow(`SELECT COALESCE(name, '') FROM sqlite_master WHERE type='table' AND name='kb_vecs'`).Scan(&tbl); err != nil || tbl == "" {
		return false, 0
	}
	var dimStr, quant string
	_ = db.QueryRow(`SELECT value FROM kb_meta WHERE key='vec_dim'`).Scan(&dimStr)
	_ = db.QueryRow(`SELECT value FROM kb_meta WHERE key='vec_quant'`).Scan(&quant)
	dim, _ := strconv.Atoi(dimStr)
	if dim <= 0 || quant != "int8_norm" {
		return false, 0
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM kb_vecs LIMIT 1`).Scan(&cnt); err != nil || cnt == 0 {
		return false, 0
	}
	return true, dim
}

// Meta returns key/value stats from kb_meta (e.g. total_books, total_chunks).
func (s *Service) Meta(ctx context.Context) (map[string]string, error) {
	var out map[string]string
	err := s.withDB(func(db *sql.DB, _ bool, _ bool, _ int) error {
		rows, err := db.QueryContext(ctx, `SELECT key, value FROM kb_meta`)
		if err != nil {
			return err
		}
		defer rows.Close()
		out = make(map[string]string)
		for rows.Next() {
			var k, v string
			if err := rows.Scan(&k, &v); err != nil {
				return err
			}
			out[k] = v
		}
		return rows.Err()
	})
	return out, err
}

var kbIntentExpansions = []struct {
	cues   []string
	expand string
}{
	{[]string{"带爸妈", "带老人", "长辈", "父母", "不累", "少走路", "轻松"}, "慢游 轻松 交通 接驳 休息 缆车"},
	{[]string{"带娃", "亲子", "小孩", "儿童"}, "亲子 室内 体验 公园 博物馆"},
	{[]string{"躺平", "慢逛", "不赶", "佛系"}, "漫步 咖啡 街区 休闲"},
	{[]string{"雨天", "下雨", "室内", "备选"}, "博物馆 美术馆 室内 市场 地下街"},
	{[]string{"小众", "避开人流", "冷门", "不挤"}, "另辟蹊径 清晨 周边 小众"},
	{[]string{"住哪", "住哪里", "哪片区", "住宿选址"}, "住宿 片区 街区 区域 地铁 换乘"},
	{[]string{"吃什么", "吃啥", "必吃", "宵夜"}, "美食 餐饮 就餐 餐厅 小吃 夜市"},
	{[]string{"通票", "周游券", "怎么坐车", "交通卡"}, "交通 通票 地铁 火车 巴士 机场"},
}

// expandKBQuery appends light intent synonyms for FTS recall without distorting the rerank query.
func expandKBQuery(q string) string {
	low := strings.ToLower(strings.TrimSpace(q))
	if low == "" {
		return ""
	}
	var extras []string
	for _, rule := range kbIntentExpansions {
		for _, cue := range rule.cues {
			if strings.Contains(low, cue) {
				extras = append(extras, rule.expand)
				break
			}
		}
	}
	if len(extras) == 0 {
		return q
	}
	return q + " " + strings.Join(extras, " ")
}

// Search performs progressive entity-scoped FTS5 recall, optional zero-RAM int8 vector fusion (RRF),
// independent local/cloud Rerank, year/priority calibration, and category-diverse deduplication.
func (s *Service) Search(ctx context.Context, opts SearchOptions) ([]Chunk, error) {
	limit := min(cmp.Or(max(opts.Limit, 0), 4), 8)
	candLimit := min(max(limit*6, 24), 36)
	rawQuery, entity := strings.TrimSpace(opts.Query), strings.TrimSpace(opts.Entity)
	category := strings.ToLower(strings.TrimSpace(opts.Category))
	if category == "all" {
		category = ""
	}
	if rawQuery == "" && entity == "" {
		return nil, fmt.Errorf("kb: query or entity is required")
	}
	query := expandKBQuery(rawQuery)

	buildQ := func(raw string, requireAll bool) (string, int) {
		if qf, n := store.BuildFTSQueryFiltered(raw, requireAll); qf != "" {
			return qf, n
		}
		return store.BuildFTSQuery(raw, requireAll), 0
	}
	qAnd, qAndN := buildQ(rawQuery, true)
	qExpr, _ := buildQ(query, false)
	eExpr, _ := buildQ(entity, false)
	combAnd, combAndN := buildQ(strings.TrimSpace(entity+" "+rawQuery), true)
	combExpr, _ := buildQ(strings.TrimSpace(entity+" "+query), false)
	var entOnly, entAndQStrict, entAndQ string
	if eExpr != "" {
		entOnly = fmt.Sprintf("entity_tokens : (%s)", eExpr)
		if qAnd != "" && qAndN >= 2 && qAndN <= 5 {
			entAndQStrict = fmt.Sprintf("entity_tokens : (%s) AND tokens : (%s)", eExpr, qAnd)
		}
		if qExpr != "" {
			entAndQ = fmt.Sprintf("entity_tokens : (%s) AND tokens : (%s)", eExpr, qExpr)
		}
	}

	var (
		cands  []Chunk
		hasVec bool
		hasV3  bool
		vecDim int
	)
	seen := make(map[int64]struct{})
	if err := s.withDB(func(db *sql.DB, hv bool, v3 bool, vd int) error {
		hasVec, hasV3, vecDim = hv, v3, vd
		addStage := func(below int, expr, cat string) {
			if len(cands) >= below || expr == "" {
				return
			}
			rows, qerr := queryFTS(ctx, db, expr, cat, candLimit, v3)
			if qerr != nil {
				return
			}
			for _, c := range rows {
				if _, ok := seen[c.ID]; !ok {
					seen[c.ID] = struct{}{}
					cands = append(cands, c)
				}
			}
		}
		// Progressive fallback: strict AND entity+query -> OR entity+expanded -> entity-only -> relax category -> global FTS.
		addStage(1, entAndQStrict, category)
		addStage(limit, entAndQ, category)
		addStage(limit, entOnly, category)
		if category != "" {
			addStage(limit, cmp.Or(entAndQStrict, entAndQ, entOnly), "")
			if entAndQ != "" && entAndQ != entAndQStrict {
				addStage(limit, entAndQ, "")
			}
		}
		if combAnd != "" && combAndN >= 2 && combAndN <= 5 {
			addStage(1, combAnd, category)
		}
		addStage(1, combExpr, category)
		if category != "" {
			if combAnd != "" && combAndN >= 2 && combAndN <= 5 {
				addStage(1, combAnd, "")
			}
			addStage(1, combExpr, "")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if len(cands) == 0 {
		return nil, nil
	}
	cands = cands[:min(len(cands), candLimit)]

	rerankQ := strings.TrimSpace(entity + " " + rawQuery)
	if !opts.SkipVector && hasVec && vecDim > 0 && s.hub != nil && rerankQ != "" {
		cands = s.fuseWithLazyVectors(ctx, cands, category, rerankQ, vecDim, candLimit, hasV3)
	}

	if !opts.SkipRerank && s.hub != nil && len(cands) > 1 && rerankQ != "" {
		rrN := min(len(cands), 12)
		docs := make([]string, rrN)
		for i := range rrN {
			c := cands[i]
			yr := "unknown"
			if c.PubYear > 0 {
				yr = strconv.Itoa(c.PubYear)
			}
			tier := cmp.Or(c.SourceTier, inferSourceTier(c.Source, c.PubYear))
			docs[i] = fmt.Sprintf("[%s | tier=%s | cat=%s | year=%s | %s]\n%s", c.BookTitle, tier, c.Category, yr, c.Breadcrumb, util.ClipRunes(c.Content, 550))
		}
		rrCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		rres, rerr := s.hub.Rerank(rrCtx, rerankQ, docs)
		cancel()
		if rerr == nil && len(rres) > 0 {
			reranked := vec.RerankItems(cands[:rrN], rres, func(r infer.RerankResult) (int, float64) { return r.Index, r.Score }, func(c *Chunk, sc float64) float64 {
				c.Score = sc + chunkQualityBonusV3(c)
				return c.Score
			})
			cands = append(reranked, cands[rrN:]...)
		}
	}

	return selectDiverseChunks(cands, limit, category == ""), nil
}

func inferSourceTier(source string, pubYear int) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "custom":
		return "verified_custom"
	case "official":
		return "official"
	case "wikivoyage":
		return "wikivoyage"
	case "community_verified":
		return "community_recent"
	default:
		if pubYear >= 2023 {
			return "recent_guide"
		}
		if pubYear == 0 || pubYear <= 2018 {
			return "legacy_guide"
		}
		return "guide"
	}
}

func chunkQualityBonus(priority, pubYear int) float64 {
	return chunkQualityBonusV3(&Chunk{Priority: priority, PubYear: pubYear})
}

// chunkQualityBonusV3 applies mild tie-breakers for source authority, edition recency, and spam suppression.
func chunkQualityBonusV3(c *Chunk) float64 {
	if c == nil {
		return 0
	}
	bonus := float64(c.Priority) / 100.0 * 0.035
	tier := strings.ToLower(cmp.Or(c.SourceTier, inferSourceTier(c.Source, c.PubYear)))
	switch tier {
	case "verified_custom":
		bonus += 0.045
	case "official":
		bonus += 0.040
	case "community_recent":
		bonus += 0.025
	case "recent_guide":
		bonus += 0.015
	case "wikivoyage":
		bonus += 0.008
	case "legacy_guide":
		bonus -= 0.035
	case "social_promo":
		bonus -= 0.080
	}
	switch {
	case c.PubYear > 0 && c.PubYear <= 2018:
		bonus -= 0.06
	case c.PubYear == 0:
		bonus -= 0.02
	}
	if c.SpamScore > 0 {
		bonus -= min(c.SpamScore, 1.0) * 0.12
	}
	return bonus
}

// selectDiverseChunks balances top relevance with category diversity on multi-aspect ("all") queries,
// preventing all 4 returned chunks from coming from the same book chapter.
func selectDiverseChunks(cands []Chunk, limit int, diversifyCats bool) []Chunk {
	out := make([]Chunk, 0, limit)
	picked := make(map[int64]bool, limit)
	bcCount := make(map[string]int, limit)
	if diversifyCats && len(cands) > limit {
		topScore := cands[0].Score
		seenCat := make(map[string]bool, limit)
		for _, c := range cands {
			if len(out) >= limit {
				break
			}
			// Only swap in a distinct category if it remains competitive with the top hit.
			if seenCat[c.Category] || (len(out) > 0 && topScore > 0 && c.Score < topScore-0.25) {
				continue
			}
			if key := c.BookID + "|" + c.Breadcrumb; bcCount[key] < 2 {
				seenCat[c.Category] = true
				picked[c.ID] = true
				bcCount[key]++
				out = append(out, c)
			}
		}
	}
	for _, c := range cands {
		if len(out) >= limit {
			break
		}
		if picked[c.ID] {
			continue
		}
		if key := c.BookID + "|" + c.Breadcrumb; bcCount[key] < 2 {
			bcCount[key]++
			picked[c.ID] = true
			out = append(out, c)
		}
	}
	return out
}

// fuseWithLazyVectors streams int8_norm vectors across up to 6 active candidate books plus curated/official
// sources (zero persistent RAM overhead, no premature LIMIT 400 truncation on large country guides)
// and fuses vector similarity with FTS5 rank via WeightedRRF.
func (s *Service) fuseWithLazyVectors(ctx context.Context, ftsCands []Chunk, category, query string, vecDim, candLimit int, hasV3 bool) []Chunk {
	embCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	embs, err := s.hub.EmbedKBQuery(embCtx, []string{query})
	cancel()
	if err != nil || len(embs) == 0 || len(embs[0]) != vecDim {
		return ftsCands
	}
	qVec := normalizeVec(embs[0])
	if qVec == nil {
		return ftsCands
	}

	bookIDs := make([]string, 0, 6)
	bookSeen := make(map[string]bool, 6)
	candMap := make(map[int64]Chunk, len(ftsCands))
	for _, c := range ftsCands {
		candMap[c.ID] = c
		if len(bookIDs) < 6 && c.BookID != "" && !bookSeen[c.BookID] {
			bookSeen[c.BookID] = true
			bookIDs = append(bookIDs, c.BookID)
		}
	}
	type vecHit struct {
		id  int64
		sim float64
	}
	var vecHits []vecHit
	extraIDs := make([]int64, 0, 32)
	_ = s.withDB(func(db *sql.DB, hv bool, _ bool, vd int) error {
		if !hv || vd != vecDim {
			return nil
		}
		var args []any
		var where string
		if len(bookIDs) > 0 {
			ph := strings.TrimSuffix(strings.Repeat("?,", len(bookIDs)), ",")
			for _, b := range bookIDs {
				args = append(args, b)
			}
			where = `(c.book_id IN (` + ph + `) OR c.source IN ('custom', 'official', 'community_verified'))`
		} else {
			where = `c.source IN ('custom', 'official', 'community_verified')`
		}
		if category != "" {
			where += ` AND c.category = ?`
			args = append(args, category)
		}
		// Stream dot products row-by-row with a generous 3200 cap ordered by priority so large
		// country books (Japan/Thailand/Indonesia/China/Wikivoyage hubs) never drop relevant chunks.
		q := `SELECT v.chunk_id, v.vec FROM kb_vecs v JOIN kb_chunks c ON c.id = v.chunk_id WHERE ` + where + ` ORDER BY c.priority DESC, c.id ASC LIMIT 3200`
		rows, qerr := db.QueryContext(ctx, q, args...)
		if qerr != nil {
			return qerr
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var blob []byte
			if err := rows.Scan(&id, &blob); err != nil {
				continue
			}
			if sim, ok := dotInt8Norm(qVec, blob, vecDim); ok {
				vecHits = append(vecHits, vecHit{id: id, sim: sim})
			}
		}
		slices.SortFunc(vecHits, func(a, b vecHit) int {
			return cmp.Compare(b.sim, a.sim)
		})
		if len(vecHits) > candLimit {
			vecHits = vecHits[:candLimit]
		}
		for _, h := range vecHits {
			if _, ok := candMap[h.id]; !ok {
				extraIDs = append(extraIDs, h.id)
			}
		}
		if len(extraIDs) > 0 {
			eph := strings.TrimSuffix(strings.Repeat("?,", len(extraIDs)), ",")
			eargs := make([]any, len(extraIDs))
			for i, id := range extraIDs {
				eargs[i] = id
			}
			cols := `id, source, book_id, book_title, entity, breadcrumb, category, pub_year, priority, content`
			if hasV3 {
				cols += `, source_tier, verified_at, ttl_days, spam_score`
			}
			erows, eerr := db.QueryContext(ctx, `SELECT `+cols+` FROM kb_chunks WHERE id IN (`+eph+`)`, eargs...)
			if eerr == nil {
				defer erows.Close()
				for erows.Next() {
					var c Chunk
					var serr error
					if hasV3 {
						serr = erows.Scan(&c.ID, &c.Source, &c.BookID, &c.BookTitle, &c.Entity, &c.Breadcrumb, &c.Category, &c.PubYear, &c.Priority, &c.Content, &c.SourceTier, &c.VerifiedAt, &c.TTLDays, &c.SpamScore)
					} else {
						serr = erows.Scan(&c.ID, &c.Source, &c.BookID, &c.BookTitle, &c.Entity, &c.Breadcrumb, &c.Category, &c.PubYear, &c.Priority, &c.Content)
					}
					if serr == nil {
						candMap[c.ID] = c
					}
				}
			}
		}
		return nil
	})
	if len(vecHits) == 0 {
		return ftsCands
	}
	ftsList := make([]vec.Hit, len(ftsCands))
	for i, c := range ftsCands {
		ftsList[i] = vec.Hit{ID: strconv.FormatInt(c.ID, 10), Score: float32(len(ftsCands) - i)}
	}
	vecList := make([]vec.Hit, len(vecHits))
	for i, h := range vecHits {
		vecList[i] = vec.Hit{ID: strconv.FormatInt(h.id, 10), Score: float32(h.sim)}
	}
	fused := vec.WeightedRRF([][]vec.Hit{ftsList, vecList}, []float32{1.0, 0.9}, 60, candLimit)
	out := make([]Chunk, 0, len(fused))
	for _, h := range fused {
		id, _ := strconv.ParseInt(h.ID, 10, 64)
		if c, ok := candMap[id]; ok {
			c.Score = float64(h.Score)
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return ftsCands
	}
	return out
}

func normalizeVec(v []float32) []float32 {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	n := math.Sqrt(sum)
	if n <= 1e-12 {
		return nil
	}
	inv := float32(1.0 / n)
	out := make([]float32, len(v))
	for i, x := range v {
		out[i] = x * inv
	}
	return out
}

func dotInt8Norm(unitQ []float32, blob []byte, dim int) (float64, bool) {
	if len(blob) != 4+dim {
		return 0, false
	}
	scale := math.Float32frombits(binary.LittleEndian.Uint32(blob[:4]))
	if scale <= 0 {
		return 0, false
	}
	var acc float64
	qBytes := blob[4:]
	for i := range dim {
		acc += float64(unitQ[i]) * float64(int8(qBytes[i]))
	}
	return acc * float64(scale), true
}

func queryFTS(ctx context.Context, db *sql.DB, matchExpr, category string, limit int, hasV3 bool) ([]Chunk, error) {
	// Fetch a wider bounded inner pool before applying weighted bm25(1.0, 2.5) so entity_tokens
	// weight actually dominates before the top-K cutoff (inner ORDER BY rank uses default 1.0/1.0).
	innerLimit := max(limit*12, 300)
	if category != "" {
		innerLimit = max(limit*16, 420)
	}
	sub := `SELECT c.id, f.score, c.priority, c.pub_year
		FROM (SELECT rowid, bm25(kb_chunks_fts, 1.0, 2.5) AS score FROM kb_chunks_fts WHERE kb_chunks_fts MATCH ? ORDER BY rank LIMIT ?) f
		JOIN kb_chunks c ON c.id = f.rowid`
	args := []any{matchExpr, innerLimit}
	if category != "" {
		sub += ` WHERE c.category = ?`
		args = append(args, category)
	}
	extraCols := ""
	scoreExpr := `f.score - (c.priority * 0.035) + (CASE WHEN c.pub_year > 0 AND c.pub_year <= 2018 THEN 0.45 ELSE 0.0 END)`
	outerScoreExpr := `top.score - (top.priority * 0.035) + (CASE WHEN top.pub_year > 0 AND top.pub_year <= 2018 THEN 0.45 ELSE 0.0 END)`
	if hasV3 {
		extraCols = `, c.source_tier, c.verified_at, c.ttl_days, c.spam_score`
		scoreExpr += ` + (c.spam_score * 0.90)`
		outerScoreExpr += ` + (top.spam_score * 0.90)`
		sub = strings.Replace(sub, `SELECT c.id, f.score, c.priority, c.pub_year`, `SELECT c.id, f.score, c.priority, c.pub_year, c.spam_score`, 1)
	}
	// Defer fetching multi-KB c.content until after top-K ranking completes.
	q := `SELECT c.id, c.source, c.book_id, c.book_title, c.entity, c.breadcrumb, c.category, c.pub_year, c.priority, c.content, top.score` + extraCols + `
		FROM (` + sub + ` ORDER BY ` + scoreExpr + ` ASC LIMIT ?) top
		JOIN kb_chunks c ON c.id = top.id
		ORDER BY ` + outerScoreExpr + ` ASC`
	rows, err := db.QueryContext(ctx, q, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Chunk
	for rows.Next() {
		var c Chunk
		var serr error
		if hasV3 {
			serr = rows.Scan(&c.ID, &c.Source, &c.BookID, &c.BookTitle, &c.Entity,
				&c.Breadcrumb, &c.Category, &c.PubYear, &c.Priority, &c.Content, &c.Score,
				&c.SourceTier, &c.VerifiedAt, &c.TTLDays, &c.SpamScore)
		} else {
			serr = rows.Scan(&c.ID, &c.Source, &c.BookID, &c.BookTitle, &c.Entity,
				&c.Breadcrumb, &c.Category, &c.PubYear, &c.Priority, &c.Content, &c.Score)
		}
		if serr != nil {
			return nil, serr
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// FormatResults formats retrieved chunks concisely for LLM grounding with domain-aware freshness boundaries.
func FormatResults(chunks []Chunk) string {
	if len(chunks) == 0 {
		return "(no matching reference entries found in local knowledge base)"
	}
	hasTravel, hasNonTravel := false, false
	for _, c := range chunks {
		switch strings.ToLower(strings.TrimSpace(c.Category)) {
		case "loyalty", "hardware", "finance", "tech", "guide":
			hasNonTravel = true
		default:
			if strings.Contains(strings.ToLower(c.Source), "travel") || c.Category == "itinerary" || c.Category == "neighborhood" || c.Category == "sights" {
				hasTravel = true
			} else {
				hasNonTravel = true
			}
		}
	}
	var b strings.Builder
	switch {
	case hasNonTravel && !hasTravel:
		b.WriteString("[Reference KB Note: Curated reference knowledge base entry. Use for structural rules, checklists, and baselines; always verify live prices, policy changes, or latest releases via web/Google search before quoting specifics.]\n\n")
	default:
		b.WriteString("[Reference KB Note: Use for geographic structure, route skeletons, neighborhood vibe, rules, and cultural depth. Always verify live prices, business open/closed status, ticket booking rules, and policy updates via web/Google search before quoting specifics.]\n\n")
	}
	for i, c := range chunks {
		yr := "unknown"
		staleTag := ""
		if c.PubYear > 0 {
			yr = strconv.Itoa(c.PubYear)
			if c.PubYear <= 2018 {
				staleTag = ", ⚠️旧版骨架:物价/营业/预约务必联网核验"
			}
		} else if c.Source == "travel_guide" {
			staleTag = ", ⚠️年份未知旧版骨架:物价/营业/预约务必联网核验"
		}
		if c.TTLDays > 0 && c.VerifiedAt != "" {
			if vt, err := time.Parse("2006-01-02", c.VerifiedAt); err == nil && time.Since(vt) > time.Duration(c.TTLDays)*24*time.Hour {
				staleTag = ", ⚠️超核验周期(" + c.VerifiedAt + "):请联网复核"
			}
		}
		tier := cmp.Or(c.SourceTier, inferSourceTier(c.Source, c.PubYear))
		verPart := ""
		if c.VerifiedAt != "" {
			verPart = ", verified=" + c.VerifiedAt
		}
		fmt.Fprintf(&b, "--- [%d] %s | %s (cat=%s, tier=%s, year=%s%s, src=%s%s) ---\n%s\n\n",
			i+1, c.BookTitle, c.Breadcrumb, c.Category, tier, yr, verPart, c.Source, staleTag, util.ClipRunes(c.Content, 750))
	}
	return strings.TrimSpace(b.String())
}
