package console

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"html"
	"html/template"
	"io/fs"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/room"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
	"github.com/iMMIQ/fatfish/internal/travel"
	"github.com/iMMIQ/fatfish/web"
)

const sessionCookieName = "fatfish_session"

type Dependencies struct {
	Listen, Token string
	Config        *config.Manager
	Store         *store.Store
	Hub           *infer.Hub
	Rooms         *room.Manager
	Registry      *tool.Registry
	Stickers      *sticker.Engine
	Travel        *travel.Service
	Logs          *LogBroadcaster
}

// Server serves the embedded HTMX admin console on 127.0.0.1:6185 with constant-time Token Auth.
type Server struct {
	deps Dependencies
	tmpl *template.Template
	http *http.Server
}

func pct(a, b int) float64 {
	if b <= 0 {
		return 0
	}
	return float64(a) * 100.0 / float64(b)
}

func NewServer(deps Dependencies) (*Server, error) {
	t, err := template.New("layout.html").Funcs(template.FuncMap{"pct": pct}).ParseFS(web.Assets, "templates/layout.html")
	if err != nil {
		return nil, fmt.Errorf("console: parse templates: %w", err)
	}
	s := &Server{deps: deps, tmpl: t}
	s.http = &http.Server{Addr: deps.Listen, Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	return s, nil
}

// Handler exposes the http.Handler for unit testing without binding a TCP port.
func (s *Server) Handler() http.Handler { return s.http.Handler }

func (s *Server) Start() error {
	if err := s.http.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error { return s.http.Shutdown(ctx) }

func writeBadge(w http.ResponseWriter, status int, cls, msg string) {
	if status != 0 && status != http.StatusOK {
		w.WriteHeader(status)
	}
	_, _ = fmt.Fprintf(w, `<span class="badge %s">%s</span>`, cls, html.EscapeString(msg))
}

func require(present bool, name string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !present {
			http.Error(w, name+" unavailable", http.StatusServiceUnavailable)
			return
		}
		h(w, r)
	}
}

func badgeAction(present bool, dep string, errStatus int, errPrefix string, fn func(*http.Request) (string, error)) http.HandlerFunc {
	return require(present, dep, func(w http.ResponseWriter, r *http.Request) {
		msg, err := fn(r)
		if err != nil {
			writeBadge(w, errStatus, "err", errPrefix+err.Error())
			return
		}
		writeBadge(w, http.StatusOK, "ok", msg)
	})
}

func formTrim(r *http.Request, key string) string { return strings.TrimSpace(r.FormValue(key)) }

func readOptionalFile(path, fallback string) string {
	if b, err := os.ReadFile(path); err == nil {
		return string(b)
	}
	return fallback
}

func (s *Server) render(w http.ResponseWriter, page string, data map[string]any) {
	if data == nil {
		data = map[string]any{}
	}
	data["Page"] = page
	_ = s.tmpl.Execute(w, data)
}

func (s *Server) serveTravelPNG(fn func(*travel.Service, context.Context) ([]byte, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.deps.Travel == nil {
			http.NotFound(w, r)
			return
		}
		raw, err := fn(s.deps.Travel, r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(raw)
	}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	staticFS, _ := fs.Sub(web.Assets, "static")
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(staticFS))))
	mux.HandleFunc("GET /login", func(w http.ResponseWriter, _ *http.Request) { s.render(w, "login", nil) })
	mux.HandleFunc("POST /login", s.handleLoginSubmit)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })

	p := http.NewServeMux()
	p.HandleFunc("GET /{$}", s.handleDashboard)
	p.HandleFunc("GET /config", s.handleConfigPage)
	p.HandleFunc("POST /api/config/validate", badgeAction(true, "", http.StatusBadRequest, "", s.validateConfig))
	p.HandleFunc("POST /api/config/save", badgeAction(s.deps.Config != nil, "config manager", http.StatusBadRequest, "Rejected: ", func(r *http.Request) (string, error) {
		_, err := s.deps.Config.SaveAndReload([]byte(r.FormValue("yaml")))
		return "Validated & Hot-Reloaded", err
	}))
	p.HandleFunc("POST /api/persona/save", badgeAction(s.deps.Config != nil, "config manager", http.StatusBadRequest, "Save Failed: ", func(r *http.Request) (string, error) {
		_, err := s.deps.Config.SavePersona(r.FormValue("persona"))
		return "Persona Saved & Hot-Reloaded", err
	}))
	p.HandleFunc("GET /memory", s.handleMemoryPage)
	p.HandleFunc("POST /api/memory/note", badgeAction(s.deps.Store != nil, "store", http.StatusBadRequest, "", s.saveNote))
	p.HandleFunc("POST /api/memory/note/delete", require(s.deps.Store != nil, "store", func(w http.ResponseWriter, r *http.Request) {
		_, _ = s.deps.Store.DeleteNote(r.Context(), model.ChannelID(formTrim(r, "channel")), formTrim(r, "key"))
		_, _ = w.Write([]byte(`<span class="muted">deleted</span>`))
	}))
	p.HandleFunc("GET /stickers", s.handleStickersPage)
	p.HandleFunc("GET /api/stickers/search", s.handleStickerSearch)
	p.HandleFunc("GET /api/stickers/image", s.handleStickerImage)
	p.HandleFunc("POST /api/stickers/approve", badgeAction(s.deps.Store != nil, "store", http.StatusInternalServerError, "", s.approveSticker))
	p.HandleFunc("POST /api/stickers/reject", require(s.deps.Store != nil, "store", func(w http.ResponseWriter, r *http.Request) {
		if err := s.deps.Store.UpdateStickerStatus(r.Context(), formTrim(r, "id"), "disabled", "", "", ""); err != nil {
			writeBadge(w, http.StatusInternalServerError, "err", err.Error())
			return
		}
		_, _ = w.Write([]byte(`<span class="muted">Rejected</span>`))
	}))
	p.HandleFunc("GET /travel", s.handleTravelPage)
	p.HandleFunc("GET /api/travel/map.png", s.serveTravelPNG((*travel.Service).RenderMapPNG))
	p.HandleFunc("GET /api/travel/ticket.png", s.serveTravelPNG((*travel.Service).RenderBoardingPassPNG))
	p.HandleFunc("POST /api/travel/go", badgeAction(s.deps.Travel != nil, "travel", http.StatusBadRequest, "", s.forceTravel))
	p.HandleFunc("POST /api/travel/diary", badgeAction(s.deps.Travel != nil, "travel", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		e, err := s.deps.Travel.TriggerDiaryNow(r.Context())
		if err != nil {
			return "", err
		}
		return "New entry: " + e.Content, nil
	}))
	p.HandleFunc("POST /api/travel/weather", badgeAction(s.deps.Travel != nil, "travel", http.StatusBadGateway, "", func(r *http.Request) (string, error) {
		info, err := s.deps.Travel.RefreshWeatherNow(r.Context())
		if err != nil {
			return "", err
		}
		return "Weather updated: " + info.Summary, nil
	}))
	p.HandleFunc("GET /logs", func(w http.ResponseWriter, _ *http.Request) {
		var recent []string
		if s.deps.Logs != nil {
			recent = s.deps.Logs.Recent()
		}
		s.render(w, "logs", map[string]any{"RecentLogs": recent})
	})
	p.HandleFunc("GET /api/logs/stream", require(s.deps.Logs != nil, "logs", s.handleLogsStream))

	// Authenticated pprof endpoints (bound on 127.0.0.1:6185 for SSH-tunneled diagnostics).
	p.HandleFunc("GET /debug/pprof/", pprof.Index)
	p.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	p.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	p.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	p.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	mux.Handle("/", s.auth(p))
	return mux
}

func (s *Server) tokenMatch(candidate string) bool {
	return s.deps.Token != "" && candidate != "" && subtle.ConstantTimeCompare([]byte(candidate), []byte(s.deps.Token)) == 1
}

func (s *Server) isAuthenticated(r *http.Request) bool {
	if tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok && s.tokenMatch(strings.TrimSpace(tok)) {
		return true
	}
	ck, err := r.Cookie(sessionCookieName)
	return err == nil && s.tokenMatch(ck.Value)
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.isAuthenticated(r) {
			if strings.HasPrefix(r.URL.Path, "/api/") || strings.Contains(r.Header.Get("Accept"), "application/json") {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	tok := formTrim(r, "token")
	if !s.tokenMatch(tok) {
		w.WriteHeader(http.StatusUnauthorized)
		s.render(w, "login", map[string]any{"Error": "Invalid console token"})
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookieName, Value: tok, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode,
	})
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	data := map[string]any{
		"RSSMiB":      readProcessRSSMiB(ms),
		"HeapMiB":     float64(ms.Alloc) / (1024 * 1024),
		"Goroutines":  runtime.NumGoroutine(),
		"ActiveRooms": 0,
	}
	if s.deps.Hub != nil {
		data["Breakers"] = s.deps.Hub.BreakerSnapshots()
	}
	if s.deps.Registry != nil {
		data["ToolStats"] = s.deps.Registry.Stats()
	}
	if s.deps.Rooms != nil {
		data["ActiveRooms"] = len(s.deps.Rooms.ActiveChannels())
	}
	var sumPrompt, sumCached int
	if s.deps.Store != nil {
		kv, _ := s.deps.Store.RecentKVMetrics(r.Context(), 30)
		data["KVMetrics"] = kv
		for _, m := range kv {
			sumPrompt += m.PromptTokens
			sumCached += m.CachedTokens
		}
	}
	data["KVHitRate"] = pct(sumCached, sumPrompt)
	s.render(w, "dashboard", data)
}

func readProcessRSSMiB(ms runtime.MemStats) float64 {
	if raw, err := os.ReadFile("/proc/self/statm"); err == nil {
		if fields := strings.Fields(string(raw)); len(fields) >= 2 {
			if pages, err := strconv.ParseInt(fields[1], 10, 64); err == nil && pages > 0 {
				return float64(pages*int64(os.Getpagesize())) / (1024 * 1024)
			}
		}
	}
	return float64(ms.Sys) / (1024 * 1024)
}

func (s *Server) handleConfigPage(w http.ResponseWriter, _ *http.Request) {
	var rawYAML, personaMD string
	if s.deps.Config != nil {
		if cfg := s.deps.Config.Get(); cfg != nil {
			rawYAML = readOptionalFile(cfg.ConfigPath, "")
			personaMD = readOptionalFile(cfg.PersonaPath, cfg.PersonaText)
		}
	}
	s.render(w, "config", map[string]any{"ConfigYAML": rawYAML, "PersonaMD": personaMD})
}

func (s *Server) validateConfig(r *http.Request) (string, error) {
	baseDir := ""
	if s.deps.Config != nil && s.deps.Config.Get() != nil && s.deps.Config.Get().ConfigPath != "" {
		baseDir = filepath.Dir(s.deps.Config.Get().ConfigPath)
	}
	cfg, err := config.ParseBytes([]byte(r.FormValue("yaml")), baseDir)
	if err != nil {
		return "", fmt.Errorf("Dry-Run Failed: %w", err)
	}
	if err := policy.ValidateConfig(cfg); err != nil {
		return "", fmt.Errorf("Expr Validation Failed: %w", err)
	}
	return "Dry-Run Validated (YAML + all expr rules OK)", nil
}

func (s *Server) handleMemoryPage(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var channels []store.ChannelState
	if s.deps.Store != nil {
		channels, _ = s.deps.Store.ListChannels(ctx)
	}
	selected := strings.TrimSpace(r.URL.Query().Get("channel"))
	if selected == "" && len(channels) > 0 {
		selected = string(channels[0].ChannelID)
	}
	data := map[string]any{"Channels": channels, "SelectedChannel": selected}
	if selected != "" && s.deps.Store != nil {
		ch := model.ChannelID(selected)
		data["Notes"], _ = s.deps.Store.ListNotes(ctx, ch, false)
		data["Episodes"], _, _ = s.deps.Store.ListEpisodes(ctx, ch, 30)
		data["Profiles"], _ = s.deps.Store.ListProfiles(ctx, ch, 30)
		data["Lore"], _ = s.deps.Store.ListLore(ctx, ch, 50)
	}
	s.render(w, "memory", data)
}

func (s *Server) saveNote(r *http.Request) (string, error) {
	ch, key, content := model.ChannelID(formTrim(r, "channel")), formTrim(r, "key"), formTrim(r, "content")
	if ch == "" || key == "" || content == "" {
		return "", errors.New("missing fields")
	}
	err := s.deps.Store.SaveNote(r.Context(), model.Note{
		ChannelID: ch, Key: key, Content: content, AuthorID: "console", Pinned: true,
	}, 50)
	return "Saved (refresh to view updated table)", err
}

func (s *Server) handleStickersPage(w http.ResponseWriter, r *http.Request) {
	var review []model.Sticker
	if s.deps.Store != nil {
		rows, _ := s.deps.Store.ListStickers(r.Context(), "needs_review")
		for _, row := range rows {
			review = append(review, row.Sticker)
		}
	}
	s.render(w, "stickers", map[string]any{"ReviewStickers": review})
}

func (s *Server) handleStickerSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if s.deps.Stickers == nil || q == "" {
		_, _ = w.Write([]byte(`<p class="muted">No results.</p>`))
		return
	}
	hits, err := s.deps.Stickers.Search(r.Context(), sticker.SearchOptions{
		Query: q, ExplicitLookup: r.URL.Query().Get("explicit") == "1", TopK: 10,
	})
	if err != nil {
		writeBadge(w, http.StatusOK, "err", err.Error())
		return
	}
	var b strings.Builder
	b.WriteString(`<table><thead><tr><th>ID</th><th>Pack</th><th>Final</th><th>v_intent</th><th>v_content</th><th>FTS</th><th>RRF</th><th>Rerank</th><th>Decay</th><th>Intent / Content</th></tr></thead><tbody>`)
	for _, h := range hits {
		fmt.Fprintf(&b, `<tr><td>%s</td><td>%s</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td>%.1f</td><td>%.3f</td><td>%.3f</td><td>%.2f</td><td>%s | %s</td></tr>`,
			html.EscapeString(h.Sticker.StickerID), html.EscapeString(h.Sticker.PackID),
			h.FinalScore, h.IntentScore, h.ContentScore, h.FTSScore, h.RRFScore, h.RerankScore, h.DecayFactor,
			html.EscapeString(h.Sticker.IntentText), html.EscapeString(h.Sticker.ContentText))
	}
	b.WriteString(`</tbody></table>`)
	_, _ = w.Write([]byte(b.String()))
}

func (s *Server) handleStickerImage(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if s.deps.Store == nil || s.deps.Stickers == nil || id == "" {
		http.NotFound(w, r)
		return
	}
	row, err := s.deps.Store.GetStickerByID(r.Context(), id)
	if err != nil || row == nil || (row.Sticker.Status != "needs_review" && row.Sticker.Status != "ready") {
		http.NotFound(w, r)
		return
	}
	raw, err := s.deps.Stickers.ReadStickerFile(row.Sticker)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", sticker.MimeTypeFor(row.Sticker))
	w.Header().Set("Cache-Control", "private, max-age=300")
	_, _ = w.Write(raw)
}

func (s *Server) approveSticker(r *http.Request) (string, error) {
	id := formTrim(r, "id")
	if err := s.deps.Store.UpdateStickerStatus(r.Context(), id, "ready", formTrim(r, "ocr"), formTrim(r, "intent"), formTrim(r, "content")); err != nil {
		return "", err
	}
	if s.deps.Stickers != nil {
		_ = s.deps.Stickers.ReindexOne(r.Context(), id)
	}
	return "Approved & Indexed", nil
}

func (s *Server) handleTravelPage(w http.ResponseWriter, r *http.Request) {
	data := map[string]any{"TravelReady": s.deps.Travel != nil, "Cities": travel.AllCities(), "CacheBust": time.Now().Unix()}
	if s.deps.Travel != nil {
		if ov, err := s.deps.Travel.Overview(r.Context()); err == nil {
			data["Overview"] = ov
		} else {
			data["Error"] = err.Error()
		}
	}
	s.render(w, "travel", data)
}

func (s *Server) forceTravel(r *http.Request) (string, error) {
	instant := r.FormValue("instant") == "1"
	_, target, err := s.deps.Travel.ForceTravel(r.Context(), formTrim(r, "city"), instant)
	if err != nil {
		return "", err
	}
	mode := "departed toward"
	if instant {
		mode = "arrived at"
	}
	return fmt.Sprintf("%s %s·%s (%s) — refresh page to view", mode, target.CountryZH, target.NameZH, target.AirportCode), nil
}

func (s *Server) handleLogsStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch, unsub := s.deps.Logs.Subscribe()
	defer unsub()
	for {
		select {
		case <-r.Context().Done():
			return
		case line := <-ch:
			_, _ = fmt.Fprintf(w, "data: %s\n\n", line)
			flusher.Flush()
		}
	}
}
