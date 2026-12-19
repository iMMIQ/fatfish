package kb

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"os"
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
	Content                                                 string
	Score                                                   float64
}

// SearchOptions configures a read-only knowledge base lookup.
type SearchOptions struct {
	Query, Entity, Category string
	Limit                   int
	SkipRerank              bool
}

// Service provides zero-RAM read-only FTS5 retrieval + optional local Rerank against kb.db,
// automatically hot-reopening when kb.db is atomically replaced on disk.
type Service struct {
	hub     *infer.Hub
	log     *slog.Logger
	mu      sync.RWMutex
	path    string
	db      *sql.DB
	modTime time.Time
	size    int64
}

func NewService(dbPath string, hub *infer.Hub, logger *slog.Logger) *Service {
	return &Service{hub: hub, log: cmp.Or(logger, slog.Default()), path: strings.TrimSpace(dbPath)}
}

func (s *Service) closeLocked() (err error) {
	if s.db != nil {
		err, s.db = s.db.Close(), nil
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

func (s *Service) withDB(fn func(*sql.DB) error) error {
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
		err := fn(s.db)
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
		s.db, s.modTime, s.size = db, fi.ModTime(), fi.Size()
	}
	s.mu.Unlock()

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return fmt.Errorf("kb: database closed")
	}
	return fn(s.db)
}

// Meta returns key/value stats from kb_meta (e.g. total_books, total_chunks).
func (s *Service) Meta(ctx context.Context) (map[string]string, error) {
	var out map[string]string
	err := s.withDB(func(db *sql.DB) error {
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

// Search performs progressive entity-scoped FTS5 recall, optional local Rerank, and section deduplication.
func (s *Service) Search(ctx context.Context, opts SearchOptions) ([]Chunk, error) {
	limit := min(cmp.Or(max(opts.Limit, 0), 4), 8)
	candLimit := min(max(limit*5, 20), 32)
	query, entity := strings.TrimSpace(opts.Query), strings.TrimSpace(opts.Entity)
	category := strings.ToLower(strings.TrimSpace(opts.Category))
	if category == "all" {
		category = ""
	}
	if query == "" && entity == "" {
		return nil, fmt.Errorf("kb: query or entity is required")
	}

	buildQ := func(raw string, requireAll bool) (string, int) {
		if qf, n := store.BuildFTSQueryFiltered(raw, requireAll); qf != "" {
			return qf, n
		}
		return store.BuildFTSQuery(raw, requireAll), 0
	}
	qAnd, qAndN := buildQ(query, true)
	qExpr, _ := buildQ(query, false)
	eExpr, _ := buildQ(entity, false)
	combAnd, combAndN := buildQ(strings.TrimSpace(entity+" "+query), true)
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

	var cands []Chunk
	seen := make(map[int64]struct{})
	if err := s.withDB(func(db *sql.DB) error {
		addStage := func(below int, expr, cat string) {
			if len(cands) >= below || expr == "" {
				return
			}
			rows, qerr := queryFTS(ctx, db, expr, cat, candLimit)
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
		// Progressive fallback: strict AND entity+query -> OR entity+query -> entity-only -> relax category -> global FTS (AND then OR).
		addStage(1, entAndQStrict, category)
		addStage(1, entAndQ, category)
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

	if rerankQ := strings.TrimSpace(entity + " " + query); !opts.SkipRerank && s.hub != nil && len(cands) > 1 && rerankQ != "" {
		rrN := min(len(cands), 16)
		docs := make([]string, rrN)
		for i := range rrN {
			c := cands[i]
			docs[i] = fmt.Sprintf("[%s | %s]\n%s", c.BookTitle, c.Breadcrumb, util.ClipRunes(c.Content, 600))
		}
		rrCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		rres, rerr := s.hub.Rerank(rrCtx, rerankQ, docs)
		cancel()
		if rerr == nil && len(rres) > 0 {
			reranked := vec.RerankItems(cands[:rrN], rres, func(r infer.RerankResult) (int, float64) { return r.Index, r.Score }, func(c *Chunk, sc float64) float64 {
				c.Score = sc + float64(c.Priority)/100.0*0.06
				return c.Score
			})
			cands = append(reranked, cands[rrN:]...)
		}
	}

	out, bcCount := make([]Chunk, 0, limit), make(map[string]int)
	for _, c := range cands {
		if key := c.BookID + "|" + c.Breadcrumb; bcCount[key] < 2 {
			bcCount[key]++
			if out = append(out, c); len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func queryFTS(ctx context.Context, db *sql.DB, matchExpr, category string, limit int) ([]Chunk, error) {
	// Bound inner FTS5 posting scan via rank LIMIT before joining kb_chunks to avoid huge OR scans.
	innerLimit := max(limit*6, 150)
	if category != "" {
		innerLimit = max(limit*10, 220)
	}
	sub := `SELECT c.id, f.score, c.priority
		FROM (SELECT rowid, bm25(kb_chunks_fts, 1.0, 2.5) AS score FROM kb_chunks_fts WHERE kb_chunks_fts MATCH ? ORDER BY rank LIMIT ?) f
		JOIN kb_chunks c ON c.id = f.rowid`
	args := []any{matchExpr, innerLimit}
	if category != "" {
		sub += ` WHERE c.category = ?`
		args = append(args, category)
	}
	// Defer fetching multi-KB c.content until after top-K ranking completes.
	q := `SELECT c.id, c.source, c.book_id, c.book_title, c.entity, c.breadcrumb, c.category, c.pub_year, c.priority, c.content, top.score
		FROM (` + sub + ` ORDER BY f.score - (c.priority * 0.05) ASC LIMIT ?) top
		JOIN kb_chunks c ON c.id = top.id
		ORDER BY top.score - (top.priority * 0.05) ASC`
	rows, err := db.QueryContext(ctx, q, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Chunk
	for rows.Next() {
		var c Chunk
		if err := rows.Scan(&c.ID, &c.Source, &c.BookID, &c.BookTitle, &c.Entity,
			&c.Breadcrumb, &c.Category, &c.PubYear, &c.Priority, &c.Content, &c.Score); err != nil {
			return nil, err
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
		if c.PubYear > 0 {
			yr = strconv.Itoa(c.PubYear)
		}
		fmt.Fprintf(&b, "--- [%d] %s | %s (cat=%s, year=%s, src=%s) ---\n%s\n\n",
			i+1, c.BookTitle, c.Breadcrumb, c.Category, yr, c.Source, util.ClipRunes(c.Content, 750))
	}
	return strings.TrimSpace(b.String())
}
