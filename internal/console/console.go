package console

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"html/template"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/pprof"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/room"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
	"github.com/iMMIQ/fatfish/internal/trading"
	"github.com/iMMIQ/fatfish/internal/travel"
	"github.com/iMMIQ/fatfish/web"
)

const sessionCookieName = "fatfish_session"

type (
	Dependencies struct {
		Listen, Token                                    string
		TrustAuthHeader, TrustRoleHeader, TrustRoleValue string
		Config                                           *config.Manager
		Store                                            *store.Store
		Hub                                              *infer.Hub
		Rooms                                            *room.Manager
		Memory                                           *memory.Service
		Registry                                         *tool.Registry
		Stickers                                         *sticker.Engine
		Travel                                           *travel.Service
		Trading                                          *trading.Service
		Logs                                             *LogBroadcaster
	}
	loginFailEntry struct {
		count       int
		lockedUntil time.Time
		lastAt      time.Time
	}
	// Server serves the embedded HTMX admin console on 127.0.0.1:6185 with constant-time Token Auth.
	Server struct {
		deps         Dependencies
		tmpl         *template.Template
		assetVer     string
		http         *http.Server
		shutdownCh   chan struct{}
		shutdownOnce sync.Once
		loginMu      sync.Mutex
		loginFails   map[string]loginFailEntry
	}
)

var pageMeta = map[string][2]string{
	"login":     {"Sign In", ""},
	"dashboard": {"Dashboard", "Runtime telemetry, circuit breakers & KV prefix cache"},
	"config":    {"Config & Policy", "Live Persona & YAML / expr hot-reload editor"},
	"memory":    {"Memory Explorer", "Channel-isolated notes, episodes, profiles & lore"},
	"stickers":  {"Stickers", "Dual-vector search lab & review queue"},
	"travel":    {"Travel", "Footprint map, boarding pass & micro-journal"},
	"trading":   {"Trading", "Autonomous portfolio, quant lab & audit ledger"},
	"logs":      {"Live Logs", "Real-time structured JSON stream (SSE)"},
}

func computeAssetVersion() string {
	h := sha256.New()
	for _, p := range []string{"static/console.css", "static/console.js"} {
		if raw, err := web.Assets.ReadFile(p); err == nil {
			_, _ = h.Write(raw)
		}
	}
	return hex.EncodeToString(h.Sum(nil))[:8]
}

func pct(a, b int) float64 {
	if b <= 0 {
		return 0
	}
	return float64(a) * 100.0 / float64(b)
}
func clampPct(part, total float64) int {
	if total <= 0 || part <= 0 {
		return 0
	}
	v := int(part * 100.0 / total)
	if v > 100 {
		return 100
	}
	return v
}
func initials(name, fallback string) string {
	s := strings.TrimSpace(name)
	if s == "" {
		s = strings.TrimSpace(fallback)
	}
	if s == "" {
		return "?"
	}
	r, _ := utf8.DecodeRuneInString(s)
	return string(unicode.ToUpper(r))
}
func NewServer(deps Dependencies) (*Server, error) {
	t, err := template.New("layout.html").Funcs(template.FuncMap{
		"pct":          pct,
		"clampPct":     clampPct,
		"initials":     initials,
		"gtf":          func(a, b float64) bool { return a > b },
		"ltf":          func(a, b float64) bool { return a < b },
		"fmtPct100":    func(v float64) string { return fmt.Sprintf("%.1f%%", v*100) },
		"fmtTokens":    trading.FormatTokens,
		"fmtSignedTok": trading.FormatSignedTokens,
		"mktLabel":     trading.MarketLabelZH,
		"trigSource":   trading.TriggerSourceZH,
		"posValTokens": trading.PositionValueTokens,
		"posPnLPct": func(p model.TradingPosition, tpCNY float64) float64 {
			_, pp := trading.PositionPnL(p, tpCNY)
			return pp
		},
	}).ParseFS(web.Assets, "templates/*.html")
	if err != nil {
		return nil, fmt.Errorf("console: parse templates: %w", err)
	}
	s := &Server{deps: deps, tmpl: t, assetVer: computeAssetVersion(), shutdownCh: make(chan struct{}), loginFails: make(map[string]loginFailEntry)}
	s.http = &http.Server{Addr: deps.Listen, Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second}
	return s, nil
}
func (s *Server) Handler() http.Handler { return s.http.Handler }
func (s *Server) Shutdown(ctx context.Context) error {
	s.shutdownOnce.Do(func() { close(s.shutdownCh) })
	return s.http.Shutdown(ctx)
}
func (s *Server) Start() error {
	if err := s.http.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
func setHTMXToast(w http.ResponseWriter, level, msg string, refresh bool) {
	payload := map[string]any{
		"consoleToast": map[string]string{"message": msg, "level": level},
	}
	if refresh {
		payload["refreshPage"] = map[string]int{"delay": 650}
	}
	if raw, err := json.Marshal(payload); err == nil {
		w.Header().Set("HX-Trigger", string(raw))
	}
}
func writeBadge(w http.ResponseWriter, status int, cls, msg string) {
	if status != 0 && status != http.StatusOK {
		w.WriteHeader(status)
	}
	_, _ = fmt.Fprintf(w, `<span class="badge %s">%s</span>`, cls, html.EscapeString(msg))
}
func writeAsset(w http.ResponseWriter, ct, cc string, raw []byte) {
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", cc)
	_, _ = w.Write(raw)
}
func require(ok bool, name string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !ok {
			http.Error(w, name+" unavailable", http.StatusServiceUnavailable)
			return
		}
		h(w, r)
	}
}
func badgeAction(ok bool, dep string, errStatus int, errPrefix string, fn func(*http.Request) (string, error)) http.HandlerFunc {
	return badgeActionOpt(ok, dep, errStatus, errPrefix, false, fn)
}
func badgeActionRefresh(ok bool, dep string, errStatus int, errPrefix string, fn func(*http.Request) (string, error)) http.HandlerFunc {
	return badgeActionOpt(ok, dep, errStatus, errPrefix, true, fn)
}
func badgeActionOpt(ok bool, dep string, errStatus int, errPrefix string, refresh bool, fn func(*http.Request) (string, error)) http.HandlerFunc {
	return require(ok, dep, func(w http.ResponseWriter, r *http.Request) {
		if msg, err := fn(r); err != nil {
			errText := errPrefix + err.Error()
			setHTMXToast(w, "err", errText, false)
			writeBadge(w, errStatus, "err", errText)
		} else {
			setHTMXToast(w, "ok", msg, refresh)
			writeBadge(w, http.StatusOK, "ok", msg)
		}
	})
}
func formTrim(r *http.Request, key string) string { return strings.TrimSpace(r.FormValue(key)) }
func readOptionalFile(path, fallback string) string {
	if b, err := os.ReadFile(path); err == nil {
		return string(b)
	}
	return fallback
}
func (s *Server) render(w http.ResponseWriter, r *http.Request, page string, data map[string]any) {
	if data == nil {
		data = map[string]any{}
	}
	data["Page"] = page
	data["AssetVer"] = s.assetVer
	if meta, ok := pageMeta[page]; ok {
		data["PageTitle"] = meta[0]
		data["PageSub"] = meta[1]
	}
	if r != nil {
		data["ProxyAuth"] = s.proxyAuthOK(r)
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = s.tmpl.ExecuteTemplate(w, "layout.html", data)
}
func (s *Server) serveTravelPNG(fn func(*travel.Service, context.Context) ([]byte, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.deps.Travel == nil {
			http.NotFound(w, r)
		} else if raw, err := fn(s.deps.Travel, r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		} else {
			writeAsset(w, "image/png", "no-store", raw)
		}
	}
}
func (s *Server) serveTradingPNG(fn func(*trading.Service, context.Context) ([]byte, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.deps.Trading == nil {
			http.NotFound(w, r)
		} else if raw, err := fn(s.deps.Trading, r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		} else {
			writeAsset(w, "image/png", "no-store", raw)
		}
	}
}

func (s *Server) routes() http.Handler {
	d := s.deps
	mux, p := http.NewServeMux(), http.NewServeMux()
	staticFS, _ := fs.Sub(web.Assets, "static")
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(staticFS))))
	mux.HandleFunc("GET /login", func(w http.ResponseWriter, r *http.Request) {
		if s.proxyAuthOK(r) {
			http.Redirect(w, r, "/", http.StatusSeeOther)
			return
		}
		s.render(w, r, "login", nil)
	})
	mux.HandleFunc("POST /login", s.handleLoginSubmit)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })

	p.HandleFunc("POST /logout", func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: sessionCookieName, Value: "", Path: "/", MaxAge: -1, HttpOnly: true, SameSite: http.SameSiteStrictMode})
		http.Redirect(w, r, "/login", http.StatusSeeOther)
	})
	p.HandleFunc("GET /{$}", s.handleDashboard)
	p.HandleFunc("GET /api/dashboard/partial", s.handleDashboardPartial)
	p.HandleFunc("GET /config", func(w http.ResponseWriter, r *http.Request) {
		var rawYAML, personaMD string
		if d.Config != nil {
			if cfg := d.Config.Get(); cfg != nil {
				rawYAML, personaMD = readOptionalFile(cfg.ConfigPath, ""), readOptionalFile(cfg.PersonaPath, cfg.PersonaText)
			}
		}
		s.render(w, r, "config", map[string]any{"ConfigYAML": rawYAML, "PersonaMD": personaMD})
	})
	p.HandleFunc("POST /api/config/validate", badgeAction(true, "", http.StatusBadRequest, "", s.validateConfig))
	p.HandleFunc("POST /api/config/save", badgeAction(d.Config != nil, "config manager", http.StatusBadRequest, "Rejected: ", func(r *http.Request) (string, error) {
		_, err := d.Config.SaveAndReload([]byte(r.FormValue("yaml")))
		return "Validated & Hot-Reloaded", err
	}))
	p.HandleFunc("POST /api/persona/save", badgeAction(d.Config != nil, "config manager", http.StatusBadRequest, "Save Failed: ", func(r *http.Request) (string, error) {
		_, err := d.Config.SavePersona(r.FormValue("persona"))
		return "Persona Saved & Hot-Reloaded", err
	}))
	p.HandleFunc("GET /memory", s.handleMemoryPage)
	p.HandleFunc("POST /api/memory/note", badgeActionRefresh(d.Store != nil, "store", http.StatusBadRequest, "", func(r *http.Request) (string, error) {
		ch, key, content := model.ChannelID(formTrim(r, "channel")), formTrim(r, "key"), formTrim(r, "content")
		if ch == "" || key == "" || content == "" {
			return "", errors.New("missing fields")
		}
		return "Pinned note saved", d.Store.SaveNote(r.Context(), model.Note{ChannelID: ch, Key: key, Content: content, AuthorID: "console", Pinned: true}, 50)
	}))
	p.HandleFunc("POST /api/memory/note/delete", require(d.Store != nil, "store", func(w http.ResponseWriter, r *http.Request) {
		_, _ = d.Store.DeleteNote(r.Context(), model.ChannelID(formTrim(r, "channel")), formTrim(r, "key"))
		setHTMXToast(w, "ok", "Pinned note deleted", false)
		_, _ = w.Write([]byte(`<span class="muted">deleted</span>`))
	}))
	p.HandleFunc("POST /api/memory/profile/delete-fact", require(d.Memory != nil, "memory", func(w http.ResponseWriter, r *http.Request) {
		ch, mid, txt := model.ChannelID(formTrim(r, "channel")), formTrim(r, "member_id"), formTrim(r, "text")
		if _, err := d.Memory.DeleteProfileFact(r.Context(), ch, mid, txt); err != nil {
			setHTMXToast(w, "err", err.Error(), false)
			writeBadge(w, http.StatusInternalServerError, "err", err.Error())
			return
		}
		setHTMXToast(w, "ok", "Fact removed", false)
		_, _ = w.Write([]byte(`<span class="muted">removed</span>`))
	}))
	p.HandleFunc("POST /api/memory/profile/delete-joke", require(d.Memory != nil, "memory", func(w http.ResponseWriter, r *http.Request) {
		ch, mid, txt := model.ChannelID(formTrim(r, "channel")), formTrim(r, "member_id"), formTrim(r, "text")
		if _, err := d.Memory.DeleteProfileJoke(r.Context(), ch, mid, txt); err != nil {
			setHTMXToast(w, "err", err.Error(), false)
			writeBadge(w, http.StatusInternalServerError, "err", err.Error())
			return
		}
		setHTMXToast(w, "ok", "Joke removed", false)
		_, _ = w.Write([]byte(`<span class="muted">removed</span>`))
	}))
	p.HandleFunc("POST /api/memory/profile/clear-boundary", badgeActionRefresh(d.Memory != nil, "memory", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		err := d.Memory.ClearMemberBoundary(r.Context(), model.ChannelID(formTrim(r, "channel")), formTrim(r, "member_id"))
		return "Boundary cleared", err
	}))
	p.HandleFunc("POST /api/memory/profile/consolidate", badgeActionRefresh(d.Memory != nil, "memory", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		p, err := d.Memory.ConsolidateProfile(r.Context(), model.ChannelID(formTrim(r, "channel")), formTrim(r, "member_id"), "distill", false)
		if err != nil {
			return "", err
		}
		if p == nil {
			return "Skipped", nil
		}
		return fmt.Sprintf("Consolidated (%d facts)", len(p.Facts)), nil
	}))
	p.HandleFunc("POST /api/memory/profile/prune", badgeActionRefresh(d.Memory != nil, "memory", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		ch := model.ChannelID(formTrim(r, "channel"))
		rep, err := d.Memory.PruneDirtyProfiles(r.Context(), ch)
		if err != nil {
			return "", err
		}
		loc := time.Local
		if d.Config != nil && d.Config.Get() != nil {
			loc = d.Config.Get().Location()
		}
		beh, _ := d.Memory.RefreshChannelBehaviorTags(r.Context(), ch, time.Now(), loc)
		return fmt.Sprintf("Pruned %d rows, %d facts, %d jokes; refreshed %d tags",
			rep.DeletedProfiles, rep.PrunedFacts, rep.PrunedJokes, beh), nil
	}))
	p.HandleFunc("GET /stickers", func(w http.ResponseWriter, r *http.Request) {
		var review []model.Sticker
		if d.Store != nil {
			review, _ = d.Store.ListStickersMeta(r.Context(), "needs_review")
			if len(review) > 100 {
				review = review[:100]
			}
		}
		s.render(w, r, "stickers", map[string]any{"ReviewStickers": review})
	})
	p.HandleFunc("GET /api/stickers/search", s.handleStickerSearch)
	p.HandleFunc("GET /api/stickers/image", s.handleStickerImage)
	p.HandleFunc("POST /api/stickers/approve", badgeAction(d.Store != nil, "store", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		id := formTrim(r, "id")
		if err := d.Store.UpdateStickerStatus(r.Context(), id, "ready", formTrim(r, "ocr"), formTrim(r, "intent"), formTrim(r, "content")); err != nil {
			return "", err
		}
		if d.Stickers != nil {
			_ = d.Stickers.ReindexOne(r.Context(), id)
		}
		return "Approved & Indexed", nil
	}))
	p.HandleFunc("POST /api/stickers/reject", require(d.Store != nil, "store", func(w http.ResponseWriter, r *http.Request) {
		id := formTrim(r, "id")
		row, _ := d.Store.GetStickerByID(r.Context(), id)
		if err := d.Store.UpdateStickerStatus(r.Context(), id, "disabled", "", "", ""); err != nil {
			setHTMXToast(w, "err", err.Error(), false)
			writeBadge(w, http.StatusInternalServerError, "err", err.Error())
			return
		}
		if row != nil && row.Sticker.RelPath != "" && d.Config != nil && d.Config.Get() != nil {
			if refs, err := d.Store.StickerRelPathRefs(r.Context(), row.Sticker.RelPath); err == nil && refs == 0 {
				sticker.DeleteStickerFile(d.Config.Get().Sticker.PackDir, row.Sticker.RelPath)
			}
		}
		setHTMXToast(w, "ok", "Sticker rejected", false)
		_, _ = w.Write([]byte(`<span class="muted">Rejected</span>`))
	}))
	p.HandleFunc("GET /travel", func(w http.ResponseWriter, r *http.Request) {
		data := map[string]any{"TravelReady": d.Travel != nil, "Cities": travel.AllCities(), "CacheBust": time.Now().Unix()}
		if d.Travel != nil {
			if ov, err := d.Travel.Overview(r.Context()); err == nil {
				data["Overview"] = ov
			} else {
				data["Error"] = err.Error()
			}
		}
		s.render(w, r, "travel", data)
	})
	p.HandleFunc("GET /api/travel/map.png", s.serveTravelPNG((*travel.Service).RenderMapPNG))
	p.HandleFunc("GET /api/travel/ticket.png", s.serveTravelPNG((*travel.Service).RenderBoardingPassPNG))
	p.HandleFunc("GET /api/travel/passport.png", s.serveTravelPNG((*travel.Service).RenderPassportPNG))
	p.HandleFunc("GET /api/travel/photo", func(w http.ResponseWriter, r *http.Request) {
		if d.Travel == nil {
			http.Error(w, "travel unavailable", http.StatusNotFound)
			return
		}
		raw, mime, _ := d.Travel.CachedStayPhotoBytes(r.Context())
		if len(raw) == 0 {
			http.Error(w, "no cached stay photo", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", mime)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(raw)
	})
	p.HandleFunc("POST /api/travel/go", badgeActionRefresh(d.Travel != nil, "travel", http.StatusBadRequest, "", func(r *http.Request) (string, error) {
		instant := r.FormValue("instant") == "1"
		if _, target, err := d.Travel.ForceTravel(r.Context(), formTrim(r, "city"), instant); err != nil {
			return "", err
		} else if instant {
			return fmt.Sprintf("Arrived at %s·%s (%s)", target.CountryZH, target.NameZH, target.AirportCode), nil
		} else {
			return fmt.Sprintf("Departed toward %s·%s (%s)", target.CountryZH, target.NameZH, target.AirportCode), nil
		}
	}))
	p.HandleFunc("POST /api/travel/diary", badgeActionRefresh(d.Travel != nil, "travel", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		if e, err := d.Travel.TriggerDiaryNow(r.Context()); err != nil {
			return "", err
		} else {
			return "New entry: " + e.Content, nil
		}
	}))
	p.HandleFunc("POST /api/travel/weather", badgeActionRefresh(d.Travel != nil, "travel", http.StatusBadGateway, "", func(r *http.Request) (string, error) {
		if info, err := d.Travel.RefreshWeatherNow(r.Context()); err != nil {
			return "", err
		} else {
			return "Weather updated: " + info.Summary, nil
		}
	}))
	p.HandleFunc("GET /trading", func(w http.ResponseWriter, r *http.Request) {
		data := map[string]any{"TradingReady": d.Trading != nil, "CacheBust": time.Now().Unix()}
		if d.Trading != nil {
			if ov, err := d.Trading.Overview(r.Context()); err == nil {
				data["Overview"] = ov
			} else {
				data["Error"] = err.Error()
			}
		}
		s.render(w, r, "trading", data)
	})
	p.HandleFunc("GET /api/trading/card.png", s.serveTradingPNG((*trading.Service).RenderPortfolioCardPNG))
	p.HandleFunc("GET /api/trading/curve.png", s.serveTradingPNG((*trading.Service).RenderEquityCurvePNG))
	p.HandleFunc("GET /api/trading/strategies.png", s.serveTradingPNG((*trading.Service).RenderQuantStrategiesPNG))
	p.HandleFunc("GET /api/trading/backtest.png", func(w http.ResponseWriter, r *http.Request) {
		if d.Trading == nil {
			http.NotFound(w, r)
			return
		}
		slug := strings.TrimSpace(r.URL.Query().Get("strategy"))
		if raw, err := d.Trading.RenderBacktestTearSheetPNG(r.Context(), slug); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		} else {
			writeAsset(w, "image/png", "no-store", raw)
		}
	})
	p.HandleFunc("POST /api/trading/quant/sync", badgeAction(d.Trading != nil, "trading", http.StatusBadGateway, "", func(r *http.Request) (string, error) {
		return d.Trading.TriggerQuantSync(r.Context())
	}))
	p.HandleFunc("POST /api/trading/quant/job", badgeActionRefresh(d.Trading != nil, "trading", http.StatusConflict, "", func(r *http.Request) (string, error) {
		return d.Trading.TriggerQuantAgentJob(r.Context(), formTrim(r, "owner_goal"))
	}))
	p.HandleFunc("POST /api/trading/quant/status", badgeActionRefresh(d.Trading != nil, "trading", http.StatusBadRequest, "", func(r *http.Request) (string, error) {
		slug, st := formTrim(r, "slug"), formTrim(r, "status")
		if err := d.Trading.SetQuantStrategyStatus(r.Context(), slug, st); err != nil {
			return "", err
		}
		return fmt.Sprintf("Strategy %s -> %s", slug, st), nil
	}))
	p.HandleFunc("GET /api/trading/receipt.png", func(w http.ResponseWriter, r *http.Request) {
		if d.Trading == nil {
			http.NotFound(w, r)
			return
		}
		id, _ := strconv.ParseInt(strings.TrimSpace(r.URL.Query().Get("id")), 10, 64)
		if raw, err := d.Trading.RenderTradeReceiptPNG(r.Context(), id); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		} else {
			writeAsset(w, "image/png", "no-store", raw)
		}
	})
	p.HandleFunc("POST /api/trading/refresh", badgeActionRefresh(d.Trading != nil, "trading", http.StatusBadGateway, "", func(r *http.Request) (string, error) {
		val, err := d.Trading.RefreshValuationNow(r.Context())
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("NAV refreshed: %s (%+.2f%%)", trading.FormatTokens(val.NavTokens), val.ReturnPct), nil
	}))
	p.HandleFunc("POST /api/trading/decide", badgeActionRefresh(d.Trading != nil, "trading", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		dryRun := r.FormValue("dry_run") == "1"
		res, err := d.Trading.TriggerDecisionNow(r.Context(), dryRun)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Done (dry=%v, exec=%d, blocked=%d): %s", res.DryRun, len(res.Executed), len(res.RiskBlocked), res.Diary), nil
	}))
	p.HandleFunc("POST /api/trading/pause", badgeActionRefresh(d.Trading != nil, "trading", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		paused := r.FormValue("paused") == "1"
		if err := d.Trading.SetPaused(r.Context(), paused); err != nil {
			return "", err
		}
		if paused {
			return "Autonomous trading paused", nil
		}
		return "Autonomous trading resumed (circuit cleared)", nil
	}))
	p.HandleFunc("POST /api/trading/reset", badgeActionRefresh(d.Trading != nil, "trading", http.StatusInternalServerError, "", func(r *http.Request) (string, error) {
		acct, err := d.Trading.ResetAccount(r.Context())
		if err != nil {
			return "", err
		}
		return "Account reset to " + trading.FormatTokens(acct.InitialTokens), nil
	}))
	p.HandleFunc("GET /logs", func(w http.ResponseWriter, r *http.Request) {
		var recent []string
		if d.Logs != nil {
			recent = d.Logs.Recent()
		}
		s.render(w, r, "logs", map[string]any{"RecentLogs": recent})
	})
	p.HandleFunc("GET /api/logs/stream", require(d.Logs != nil, "logs", s.handleLogsStream))
	capPprofSeconds := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if secStr := r.URL.Query().Get("seconds"); secStr != "" {
				if sec, err := strconv.Atoi(secStr); err != nil || sec < 1 || sec > 60 {
					http.Error(w, "pprof seconds must be between 1 and 60", http.StatusBadRequest)
					return
				}
			}
			next(w, r)
		}
	}
	p.HandleFunc("GET /debug/pprof/", pprof.Index)
	p.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	p.HandleFunc("GET /debug/pprof/profile", capPprofSeconds(pprof.Profile))
	p.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	p.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
	p.HandleFunc("GET /debug/pprof/trace", capPprofSeconds(pprof.Trace))

	csrf := http.NewCrossOriginProtection()
	bodyLimit := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
			}
			next.ServeHTTP(w, r)
		})
	}
	mux.Handle("/", s.auth(csrf.Handler(bodyLimit(p))))
	return mux
}

func (s *Server) currentToken() string {
	if s.deps.Config != nil {
		if cfg := s.deps.Config.Get(); cfg != nil && strings.TrimSpace(cfg.Console.Token) != "" {
			return cfg.Console.Token
		}
	}
	return s.deps.Token
}

func (s *Server) tokenMatch(cand string) bool {
	tok := s.currentToken()
	return tok != "" && cand != "" && subtle.ConstantTimeCompare([]byte(cand), []byte(tok)) == 1
}

func isTrustedProxyPeer(remoteAddr string) bool {
	host := strings.TrimSpace(remoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	addr, err := netip.ParseAddr(strings.Trim(host, "[]"))
	if err != nil {
		return false
	}
	u := addr.Unmap()
	return u.IsLoopback() || u.IsPrivate() || u.IsLinkLocalUnicast()
}

func (s *Server) proxyAuthOK(r *http.Request) bool {
	authHdr, roleHdr, roleVal := s.deps.TrustAuthHeader, s.deps.TrustRoleHeader, s.deps.TrustRoleValue
	if s.deps.Config != nil {
		if cfg := s.deps.Config.Get(); cfg != nil {
			authHdr, roleHdr, roleVal = cfg.Console.TrustAuthHeader, cfg.Console.TrustRoleHeader, cfg.Console.TrustRoleValue
		}
	}
	authHdr = strings.TrimSpace(authHdr)
	if authHdr == "" || !isTrustedProxyPeer(r.RemoteAddr) {
		return false
	}
	userVals := r.Header.Values(authHdr)
	if len(userVals) != 1 || strings.TrimSpace(userVals[0]) == "" {
		return false
	}
	if roleHdr = strings.TrimSpace(roleHdr); roleHdr != "" {
		want := strings.TrimSpace(roleVal)
		roleVals := r.Header.Values(roleHdr)
		if want == "" || len(roleVals) != 1 || !strings.EqualFold(strings.TrimSpace(roleVals[0]), want) {
			return false
		}
	}
	return true
}
func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.proxyAuthOK(r) {
			next.ServeHTTP(w, r)
			return
		}
		tok, hasBearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		ck, ckErr := r.Cookie(sessionCookieName)
		if !(hasBearer && s.tokenMatch(strings.TrimSpace(tok))) && !(ckErr == nil && s.tokenMatch(ck.Value)) {
			if strings.HasPrefix(r.URL.Path, "/api/") || strings.Contains(r.Header.Get("Accept"), "application/json") {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
			} else {
				http.Redirect(w, r, "/login", http.StatusSeeOther)
			}
			return
		}
		next.ServeHTTP(w, r)
	})
}
func clientRateKey(r *http.Request) string {
	if host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr)); err == nil && host != "" {
		return host
	}
	if s := strings.TrimSpace(r.RemoteAddr); s != "" {
		return s
	}
	return "local"
}

func (s *Server) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	key, now := clientRateKey(r), time.Now()
	s.loginMu.Lock()
	ent := s.loginFails[key]
	if now.Before(ent.lockedUntil) {
		s.loginMu.Unlock()
		w.Header().Set("Retry-After", strconv.Itoa(max(int(time.Until(ent.lockedUntil).Seconds()), 1)))
		w.WriteHeader(http.StatusTooManyRequests)
		s.render(w, r, "login", map[string]any{"Error": "Too many failed login attempts. Please wait and try again."})
		return
	}
	if !ent.lastAt.IsZero() && now.Sub(ent.lastAt) > 15*time.Minute {
		ent = loginFailEntry{}
	}
	s.loginMu.Unlock()

	if tok := formTrim(r, "token"); !s.tokenMatch(tok) {
		s.loginMu.Lock()
		ent.count++
		ent.lastAt = now
		if ent.count >= 5 {
			shift := min(ent.count-5, 4)
			ent.lockedUntil = now.Add(time.Duration(60<<shift) * time.Second)
		}
		if len(s.loginFails) >= 128 {
			maps.DeleteFunc(s.loginFails, func(_ string, v loginFailEntry) bool {
				return now.Sub(v.lastAt) > 15*time.Minute && now.After(v.lockedUntil)
			})
		}
		s.loginFails[key] = ent
		s.loginMu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		s.render(w, r, "login", map[string]any{"Error": "Invalid console token"})
		return
	}

	s.loginMu.Lock()
	delete(s.loginFails, key)
	s.loginMu.Unlock()
	http.SetCookie(w, &http.Cookie{Name: sessionCookieName, Value: formTrim(r, "token"), Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode})
	http.Redirect(w, r, "/", http.StatusSeeOther)
}
func (s *Server) dashboardData(r *http.Request) map[string]any {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
	}
	metrics.Read(samples)
	var heapBytes, totalBytes uint64
	if samples[0].Value.Kind() == metrics.KindUint64 {
		heapBytes = samples[0].Value.Uint64()
	}
	if samples[1].Value.Kind() == metrics.KindUint64 {
		totalBytes = samples[1].Value.Uint64()
	}
	rss := float64(totalBytes) / (1 << 20)
	if raw, err := os.ReadFile("/proc/self/statm"); err == nil {
		if fields := strings.Fields(string(raw)); len(fields) >= 2 {
			if pages, err := strconv.ParseInt(fields[1], 10, 64); err == nil && pages > 0 {
				rss = float64(pages*int64(os.Getpagesize())) / (1 << 20)
			}
		}
	}
	data := map[string]any{
		"RSSMiB":      rss,
		"HeapMiB":     float64(heapBytes) / (1 << 20),
		"Goroutines":  runtime.NumGoroutine(),
		"ActiveRooms": 0,
		"UpdatedAt":   time.Now().Format("15:04:05"),
	}
	if s.deps.Hub != nil {
		data["Breakers"] = s.deps.Hub.BreakerSnapshots()
		data["GeminiCache"] = s.deps.Hub.GeminiCacheStats()
		data["DecisionStats"] = s.deps.Hub.DecisionStats()
	}
	if s.deps.Registry != nil {
		data["ToolStats"] = s.deps.Registry.Stats()
	}
	if s.deps.Rooms != nil {
		data["ActiveRooms"] = len(s.deps.Rooms.ActiveChannels())
		data["PipelineStats"] = s.deps.Rooms.PipelineStats()
	}
	var sumPrompt, sumCached int
	if s.deps.Store != nil {
		kv, _ := s.deps.Store.RecentKVMetrics(r.Context(), 30)
		data["KVMetrics"] = kv
		for _, m := range kv {
			sumPrompt, sumCached = sumPrompt+m.PromptTokens, sumCached+m.CachedTokens
		}
	}
	data["KVHitRate"] = pct(sumCached, sumPrompt)
	return data
}
func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	s.render(w, r, "dashboard", s.dashboardData(r))
}
func (s *Server) handleDashboardPartial(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = s.tmpl.ExecuteTemplate(w, "dashboard_partial", s.dashboardData(r))
}
func (s *Server) validateConfig(r *http.Request) (string, error) {
	var baseDir string
	if s.deps.Config != nil {
		if cfg := s.deps.Config.Get(); cfg != nil && cfg.ConfigPath != "" {
			baseDir = filepath.Dir(cfg.ConfigPath)
		}
	}
	if cfg, err := config.ParseBytes([]byte(r.FormValue("yaml")), baseDir); err != nil {
		return "", fmt.Errorf("Dry-Run Failed: %w", err)
	} else if err := policy.ValidateConfig(cfg); err != nil {
		return "", fmt.Errorf("Expr Validation Failed: %w", err)
	}
	return "Dry-Run Validated (YAML + all expr rules OK)", nil
}
func (s *Server) handleMemoryPage(w http.ResponseWriter, r *http.Request) {
	ctx, selected := r.Context(), strings.TrimSpace(r.URL.Query().Get("channel"))
	var channels []store.ChannelState
	if s.deps.Store != nil {
		channels, _ = s.deps.Store.ListChannels(ctx)
		if selected == "" && len(channels) > 0 {
			selected = string(channels[0].ChannelID)
		}
	}
	data := map[string]any{"Channels": channels, "SelectedChannel": selected}
	if selected != "" && s.deps.Store != nil {
		ch := model.ChannelID(selected)
		data["Notes"], _ = s.deps.Store.ListNotes(ctx, ch, false)
		data["Episodes"], _ = s.deps.Store.ListEpisodesMeta(ctx, ch, 30)
		profiles, _ := s.deps.Store.ListProfiles(ctx, ch, 50)
		data["Profiles"] = profiles
		ids := make([]string, 0, len(profiles))
		for _, p := range profiles {
			ids = append(ids, p.MemberID)
		}
		if len(ids) > 0 {
			data["MemberNames"], _ = s.deps.Store.GetMemberNamesByIDs(ctx, ch, ids)
		} else {
			data["MemberNames"] = map[string]string{}
		}
		data["Lore"], _ = s.deps.Store.ListLore(ctx, ch, 50)
	}
	s.render(w, r, "memory", data)
}
func (s *Server) handleStickerSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if s.deps.Stickers == nil || q == "" {
		_, _ = w.Write([]byte(`<div class="empty-state">Enter a query to test dual-vector sticker retrieval.</div>`))
		return
	}
	hits, err := s.deps.Stickers.Search(r.Context(), sticker.SearchOptions{Query: q, ExplicitLookup: r.URL.Query().Get("explicit") == "1", TopK: 10})
	if err != nil {
		writeBadge(w, http.StatusOK, "err", err.Error())
		return
	}
	if len(hits) == 0 {
		_, _ = w.Write([]byte(`<div class="empty-state">No matching stickers found.</div>`))
		return
	}
	var b strings.Builder
	b.WriteString(`<div class="table-wrap"><table><thead><tr><th>Preview</th><th>ID / Pack</th><th>Final</th><th>v_intent</th><th>v_content</th><th>FTS</th><th>RRF</th><th>Rerank</th><th>Decay</th><th>Intent / Content</th></tr></thead><tbody>`)
	for _, h := range hits {
		idEsc := html.EscapeString(h.Sticker.StickerID)
		idURL := url.QueryEscape(h.Sticker.StickerID)
		scorePct := clampPct(h.FinalScore, 1.0)
		fmt.Fprintf(&b, `<tr><td><div class="sticker-thumb sticker-thumb-sm"><img src="/api/stickers/image?id=%s" alt="%s" data-lightbox loading="lazy" /></div></td><td><div class="mono" style="font-size:12px;">%s</div><span class="badge">%s</span></td><td class="num"><div class="score-bar-wrap"><div class="score-bar"><span style="width:%d%%;"></span></div><strong>%.3f</strong></div></td><td class="num">%.3f</td><td class="num">%.3f</td><td class="num">%.1f</td><td class="num">%.3f</td><td class="num">%.3f</td><td class="num">%.2f</td><td class="text-secondary">%s <span class="muted">|</span> %s</td></tr>`,
			idURL, idEsc, idEsc, html.EscapeString(h.Sticker.PackID),
			scorePct, h.FinalScore, h.IntentScore, h.ContentScore, h.FTSScore, h.RRFScore, h.RerankScore, h.DecayFactor,
			html.EscapeString(h.Sticker.IntentText), html.EscapeString(h.Sticker.ContentText))
	}
	_, _ = w.Write([]byte(b.String() + `</tbody></table></div>`))
}
func (s *Server) handleStickerImage(w http.ResponseWriter, r *http.Request) {
	if id := strings.TrimSpace(r.URL.Query().Get("id")); s.deps.Store != nil && s.deps.Stickers != nil && id != "" {
		if row, err := s.deps.Store.GetStickerByID(r.Context(), id); err == nil && row != nil && (row.Sticker.Status == "needs_review" || row.Sticker.Status == "ready") {
			if raw, err := s.deps.Stickers.ReadStickerFile(row.Sticker); err == nil {
				writeAsset(w, sticker.MimeTypeFor(row.Sticker), "private, max-age=300", raw)
				return
			}
		}
	}
	http.NotFound(w, r)
}
func (s *Server) handleLogsStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	ch, unsub := s.deps.Logs.Subscribe()
	if ch == nil {
		http.Error(w, "too many active log stream subscribers", http.StatusServiceUnavailable)
		return
	}
	defer unsub()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	heartbeat := time.NewTicker(25 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.shutdownCh:
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case line := <-ch:
			if _, err := fmt.Fprintf(w, "data: %s\n\n", line); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
