package console

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/room"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/trading"
)

func TestConsoleTokenAuthAndConfigRejection(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	initialYAML := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "mentioned"
`
	if err := os.WriteFile(cfgPath, []byte(initialYAML), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, err := config.NewManager(cfgPath, policy.ValidateConfig)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	const testTok = "unit-test-console-tok"
	srv, err := NewServer(Dependencies{
		Listen: "127.0.0.1:0",
		Token:  testTok,
		Config: cfgMgr,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Unauthenticated API request must return 401.
	req := httptest.NewRequest(http.MethodPost, "/api/config/save", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// Authenticated dashboard request with Bearer token must return 200.
	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	req2.Header.Set("Authorization", "Bearer "+testTok)
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "fatfish") {
		t.Fatalf("expected 200 dashboard with valid token, got code=%d", rec2.Code)
	}

	// Submitting invalid expr rule via /api/config/save must return 400 and preserve live config.
	badYAML := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "nonexistent_var == true"
`
	form := url.Values{"yaml": {badYAML}}
	req3 := httptest.NewRequest(http.MethodPost, "/api/config/save", strings.NewReader(form.Encode()))
	req3.Header.Set("Authorization", "Bearer "+testTok)
	req3.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec3 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid expr rule, got %d (%s)", rec3.Code, rec3.Body.String())
	}

	// Dry-run validate endpoint must accept valid YAML without mutating live config.
	req4 := httptest.NewRequest(http.MethodPost, "/api/config/validate", strings.NewReader(url.Values{"yaml": {initialYAML}}.Encode()))
	req4.Header.Set("Authorization", "Bearer "+testTok)
	req4.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec4 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusOK {
		t.Fatalf("expected 200 on valid dry-run, got %d (%s)", rec4.Code, rec4.Body.String())
	}
}

func TestConsoleTrustedProxyHeaderAuth(t *testing.T) {
	const testTok = "unit-test-console-tok"
	srv, err := NewServer(Dependencies{
		Listen:          "127.0.0.1:0",
		Token:           testTok,
		TrustAuthHeader: "X-Auth-User",
		TrustRoleHeader: "X-Auth-Role",
		TrustRoleValue:  "ADMIN",
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Missing headers -> redirect to /login for HTML, 401 for API.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("expected 303 /login without headers, got %d loc=%q", rec.Code, rec.Header().Get("Location"))
	}

	// Non-admin role -> denied even with user header.
	reqNormal := httptest.NewRequest(http.MethodGet, "/api/stickers/search?q=hi", nil)
	reqNormal.Header.Set("X-Auth-User", "alice")
	reqNormal.Header.Set("X-Auth-Role", "NORMAL")
	recNormal := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recNormal, reqNormal)
	if recNormal.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for non-admin role, got %d", recNormal.Code)
	}

	// Missing user header -> denied even with admin role.
	reqNoUser := httptest.NewRequest(http.MethodGet, "/api/stickers/search?q=hi", nil)
	reqNoUser.Header.Set("X-Auth-Role", "ADMIN")
	recNoUser := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recNoUser, reqNoUser)
	if recNoUser.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without user header, got %d", recNoUser.Code)
	}

	// Valid user + admin role from a PUBLIC IP -> denied (prevents header spoofing outside trusted local/private proxy).
	reqPub := httptest.NewRequest(http.MethodGet, "/", nil)
	reqPub.RemoteAddr = "8.8.8.8:12345"
	reqPub.Header.Set("X-Auth-User", "alice")
	reqPub.Header.Set("X-Auth-Role", "ADMIN")
	recPub := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recPub, reqPub)
	if recPub.Code != http.StatusSeeOther {
		t.Fatalf("expected public-IP spoofed proxy headers denied, got %d", recPub.Code)
	}

	// Valid user + admin role (case-insensitive) from trusted private/loopback proxy -> 200 dashboard without token.
	reqAdmin := httptest.NewRequest(http.MethodGet, "/", nil)
	reqAdmin.RemoteAddr = "127.0.0.1:45678"
	reqAdmin.Header.Set("X-Auth-User", "alice")
	reqAdmin.Header.Set("X-Auth-Role", "admin")
	recAdmin := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recAdmin, reqAdmin)
	if recAdmin.Code != http.StatusOK || !strings.Contains(recAdmin.Body.String(), "fatfish") {
		t.Fatalf("expected 200 dashboard for trusted admin proxy headers, got %d", recAdmin.Code)
	}

	// Cross-site POST with trusted proxy headers must be blocked by Go stdlib CSRF protection (403).
	reqCSRF := httptest.NewRequest(http.MethodPost, "/api/config/save", strings.NewReader("yaml=bad"))
	reqCSRF.RemoteAddr = "127.0.0.1:45678"
	reqCSRF.Header.Set("X-Auth-User", "alice")
	reqCSRF.Header.Set("X-Auth-Role", "ADMIN")
	reqCSRF.Header.Set("Sec-Fetch-Site", "cross-site")
	reqCSRF.Header.Set("Origin", "https://evil.example")
	recCSRF := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recCSRF, reqCSRF)
	if recCSRF.Code != http.StatusForbidden {
		t.Fatalf("expected 403 CSRF rejection for cross-site POST, got %d", recCSRF.Code)
	}

	// Visiting /login while trusted proxy headers are present redirects straight to /.
	reqLogin := httptest.NewRequest(http.MethodGet, "/login", nil)
	reqLogin.RemoteAddr = "172.18.0.1:45678"
	reqLogin.Header.Set("X-Auth-User", "alice")
	reqLogin.Header.Set("X-Auth-Role", "ADMIN")
	recLogin := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recLogin, reqLogin)
	if recLogin.Code != http.StatusSeeOther || recLogin.Header().Get("Location") != "/" {
		t.Fatalf("expected 303 / on /login with trusted headers, got %d loc=%q", recLogin.Code, recLogin.Header().Get("Location"))
	}

	// Bearer token still works without proxy headers (for scripts/API).
	reqTok := httptest.NewRequest(http.MethodGet, "/", nil)
	reqTok.Header.Set("Authorization", "Bearer "+testTok)
	recTok := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recTok, reqTok)
	if recTok.Code != http.StatusOK {
		t.Fatalf("expected 200 with bearer token, got %d", recTok.Code)
	}

	// Fail-closed when role header is configured with empty role value.
	srvFailClosed, err := NewServer(Dependencies{
		Listen:          "127.0.0.1:0",
		Token:           testTok,
		TrustAuthHeader: "X-Auth-User",
		TrustRoleHeader: "X-Auth-Role",
		TrustRoleValue:  "",
	})
	if err != nil {
		t.Fatalf("NewServer fail-closed: %v", err)
	}
	reqFC := httptest.NewRequest(http.MethodGet, "/api/stickers/search?q=hi", nil)
	reqFC.Header.Set("X-Auth-User", "alice")
	reqFC.Header.Set("X-Auth-Role", "ADMIN")
	recFC := httptest.NewRecorder()
	srvFailClosed.Handler().ServeHTTP(recFC, reqFC)
	if recFC.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when trust_role_value is empty, got %d", recFC.Code)
	}
}

func TestLogBroadcasterWithAttrsConcurrentSafe(t *testing.T) {
	lb := NewLogBroadcaster(io.Discard, slog.LevelInfo, 50)
	baseLogger := slog.New(lb)
	childLogger := baseLogger.With("component", "test")

	ch, unsub := lb.Subscribe()
	defer unsub()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				childLogger.Info("hello", "g", id, "n", j, "err", errors.New("boom-err"))
			}
		}(i)
	}
	wg.Wait()
	recent := lb.Recent()
	if len(recent) == 0 {
		t.Fatal("expected buffered logs from derived logger")
	}
	last := recent[len(recent)-1]
	if !strings.Contains(last, `"component":"test"`) {
		t.Fatalf("expected WithAttrs preserved in ring buffer, got %s", last)
	}
	if !strings.Contains(last, `"err":"boom-err"`) {
		t.Fatalf("expected error serialized as string instead of {}, got %s", last)
	}
	select {
	case <-ch:
	default:
		t.Fatal("expected subscriber to receive log from derived logger")
	}
}

func TestConsoleLoginRateLimitRejectStickerAndTelemetry(t *testing.T) {
	dir := t.TempDir()
	packDir := filepath.Join(dir, "stickers")
	if err := os.MkdirAll(filepath.Join(packDir, "default"), 0o755); err != nil {
		t.Fatalf("mkdir pack: %v", err)
	}
	stkPath := filepath.Join(packDir, "default", "rej.png")
	if err := os.WriteFile(stkPath, []byte("fake-png"), 0o644); err != nil {
		t.Fatalf("write sticker: %v", err)
	}

	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlBody := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
sticker:
  pack_dir: "` + filepath.ToSlash(packDir) + `"
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	cfgMgr, err := config.NewManager(cfgPath, policy.ValidateConfig)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	st, err := store.Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	if err := st.UpsertSticker(context.Background(), model.Sticker{
		StickerID: "stk_rej_1", PackID: "default", SHA256: "sha_rej_1",
		RelPath: "default/rej.png", Status: "needs_review", CreatedAt: time.Now(),
	}, nil, nil); err != nil {
		t.Fatalf("UpsertSticker: %v", err)
	}

	hub := infer.NewHub(config.ModelsConfig{})
	rooms := room.NewManager(room.Dependencies{Config: cfgMgr, Store: st, Hub: hub})
	const testTok = "unit-console-secret"
	srv, err := NewServer(Dependencies{
		Listen: "127.0.0.1:0", Token: testTok, Config: cfgMgr, Store: st, Hub: hub, Rooms: rooms,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. 5 failed logins from same client IP trigger HTTP 429 lockout on the 6th attempt.
	for i := range 6 {
		form := url.Values{"token": {"wrong-token"}}
		req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(form.Encode()))
		req.RemoteAddr = "127.0.0.1:54321"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		want := http.StatusUnauthorized
		if i == 5 {
			want = http.StatusTooManyRequests
		}
		if rec.Code != want {
			t.Fatalf("attempt %d: got HTTP %d, want %d", i+1, rec.Code, want)
		}
	}

	// 2. Rejecting a sticker disables it and unlinks its unreferenced file on disk.
	rejForm := url.Values{"id": {"stk_rej_1"}}
	rejReq := httptest.NewRequest(http.MethodPost, "/api/stickers/reject", strings.NewReader(rejForm.Encode()))
	rejReq.Header.Set("Authorization", "Bearer "+testTok)
	rejReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rejRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rejRec, rejReq)
	if rejRec.Code != http.StatusOK {
		t.Fatalf("reject sticker got %d (%s)", rejRec.Code, rejRec.Body.String())
	}
	if _, err := os.Stat(stkPath); !os.IsNotExist(err) {
		t.Fatalf("expected rejected sticker file unlinked from disk, stat err=%v", err)
	}

	// 3. Dashboard renders new runtime telemetry card.
	dashReq := httptest.NewRequest(http.MethodGet, "/", nil)
	dashReq.Header.Set("Authorization", "Bearer "+testTok)
	dashRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(dashRec, dashReq)
	body := dashRec.Body.String()
	for _, want := range []string{"Runtime Pipeline", "Gemini Explicit Cache", "Decisions API", "Room Pipeline"} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard missing %q", want)
		}
	}
}

func TestConsoleTradingPageAndControls(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	trSvc := trading.NewService(st, nil, nil, config.TradingConfig{
		Enabled: true, InitialTokens: 100_000_000, TokensPerCNY: 100, Style: "adaptive",
		AllowedMarkets: []string{"cn", "hk", "us", "crypto", "commodity", "fund"},
	}, time.UTC, "", fontPath, nil)
	defer trSvc.Close()

	const testTok = "unit-trading-secret"
	srv, err := NewServer(Dependencies{Listen: "127.0.0.1:0", Token: testTok, Store: st, Trading: trSvc})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/trading", nil)
	req.Header.Set("Authorization", "Bearer "+testTok)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "1.00亿 Token") || !strings.Contains(rec.Body.String(), "Autonomous Controls") {
		t.Fatalf("unexpected /trading response: code=%d body=%s", rec.Code, rec.Body.String())
	}

	for _, ep := range []string{"/api/trading/card.png", "/api/trading/curve.png", "/api/trading/receipt.png"} {
		pReq := httptest.NewRequest(http.MethodGet, ep, nil)
		pReq.Header.Set("Authorization", "Bearer "+testTok)
		pRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(pRec, pReq)
		if pRec.Code != http.StatusOK || pRec.Header().Get("Content-Type") != "image/png" || pRec.Body.Len() < 1000 {
			t.Fatalf("%s failed: code=%d ct=%q len=%d", ep, pRec.Code, pRec.Header().Get("Content-Type"), pRec.Body.Len())
		}
	}

	pauseForm := url.Values{"paused": {"1"}}
	pReq := httptest.NewRequest(http.MethodPost, "/api/trading/pause", strings.NewReader(pauseForm.Encode()))
	pReq.Header.Set("Authorization", "Bearer "+testTok)
	pReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	pRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(pRec, pReq)
	if pRec.Code != http.StatusOK || !strings.Contains(pRec.Body.String(), "paused") {
		t.Fatalf("pause endpoint failed: code=%d body=%s", pRec.Code, pRec.Body.String())
	}
	if trig := pRec.Header().Get("HX-Trigger"); !strings.Contains(trig, "consoleToast") || !strings.Contains(trig, "refreshPage") {
		t.Fatalf("expected HX-Trigger toast+refresh header, got %q", trig)
	}
}

func TestConsoleModernPagesPartialAssetsAndLogout(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	lb := NewLogBroadcaster(io.Discard, slog.LevelInfo, 32)
	slog.New(lb).Info("booted", "component", "console")

	const testTok = "unit-modern-secret"
	srv, err := NewServer(Dependencies{
		Listen: "127.0.0.1:0",
		Token:  testTok,
		Store:  st,
		Logs:   lb,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// All primary pages render cleanly with layout shell and asset version.
	for _, path := range []string{"/", "/config", "/memory", "/stickers", "/travel", "/trading", "/logs"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+testTok)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		body := rec.Body.String()
		if rec.Code != http.StatusOK || !strings.Contains(body, "/static/console.css?v=") || !strings.Contains(body, "/static/console.js?v=") {
			t.Fatalf("GET %s failed: code=%d len=%d", path, rec.Code, len(body))
		}
	}

	// Static CSS & JS assets are embedded and served.
	for _, asset := range []string{"/static/console.css", "/static/console.js", "/static/htmx.min.js"} {
		req := httptest.NewRequest(http.MethodGet, asset, nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.Len() < 500 {
			t.Fatalf("GET %s failed: code=%d len=%d", asset, rec.Code, rec.Body.Len())
		}
	}

	// Dashboard partial renders telemetry fragment without full HTML shell.
	pReq := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
	pReq.Header.Set("Authorization", "Bearer "+testTok)
	pRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(pRec, pReq)
	if pRec.Code != http.StatusOK || strings.Contains(pRec.Body.String(), "<!DOCTYPE html>") || !strings.Contains(pRec.Body.String(), "KV Prefix Cache Hit Rate") {
		t.Fatalf("GET /api/dashboard/partial unexpected: code=%d body=%s", pRec.Code, pRec.Body.String())
	}

	// POST /logout clears session cookie and redirects to /login.
	lReq := httptest.NewRequest(http.MethodPost, "/logout", nil)
	lReq.Header.Set("Authorization", "Bearer "+testTok)
	lRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(lRec, lReq)
	if lRec.Code != http.StatusSeeOther || lRec.Header().Get("Location") != "/login" {
		t.Fatalf("POST /logout unexpected: code=%d loc=%q", lRec.Code, lRec.Header().Get("Location"))
	}
	if ck := lRec.Header().Get("Set-Cookie"); !strings.Contains(ck, sessionCookieName+"=") || !strings.Contains(ck, "Max-Age=0") {
		t.Fatalf("POST /logout expected cleared cookie, got %q", ck)
	}

	// Template helper checks.
	if got := initials("小明", "123"); got != "小" {
		t.Fatalf("initials CJK: got %q", got)
	}
	if got := initials("", "alice"); got != "A" {
		t.Fatalf("initials fallback: got %q", got)
	}
	if got := clampPct(150, 100); got != 100 {
		t.Fatalf("clampPct cap: got %d", got)
	}
}
