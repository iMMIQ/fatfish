package console

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/room"
	"github.com/iMMIQ/fatfish/internal/sticker"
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

	// Visiting /login from a non-loopback private IP without explicit trusted_proxies MUST NOT trust proxy headers (fail-closed).
	reqPrivDenied := httptest.NewRequest(http.MethodGet, "/login", nil)
	reqPrivDenied.RemoteAddr = "172.18.0.1:45678"
	reqPrivDenied.Header.Set("X-Auth-User", "alice")
	reqPrivDenied.Header.Set("X-Auth-Role", "ADMIN")
	recPrivDenied := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recPrivDenied, reqPrivDenied)
	if recPrivDenied.Code != http.StatusOK {
		t.Fatalf("expected private IP without trusted_proxies to stay on /login (200), got %d loc=%q", recPrivDenied.Code, recPrivDenied.Header().Get("Location"))
	}

	// Visiting /login from loopback while trusted proxy headers are present redirects straight to /.
	reqLogin := httptest.NewRequest(http.MethodGet, "/login", nil)
	reqLogin.RemoteAddr = "127.0.0.1:45678"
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

func TestConsoleLoginInputHardeningAndContentType(t *testing.T) {
	const testTok = "unit-login-hardening-tok"
	srv, err := NewServer(Dependencies{Listen: "127.0.0.1:0", Token: testTok})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. Multipart form-data is rejected with 415 without calling ParseMultipartForm.
	mpReq := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader("--b\r\nContent-Disposition: form-data; name=\"token\"\r\n\r\n"+testTok+"\r\n--b--\r\n"))
	mpReq.RemoteAddr = "198.51.100.1:1234"
	mpReq.Header.Set("Content-Type", "multipart/form-data; boundary=b")
	mpRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(mpRec, mpReq)
	if mpRec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("multipart POST /login: got %d, want 415", mpRec.Code)
	}
	if ct := mpRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("multipart POST /login Content-Type = %q, want text/html", ct)
	}

	// 2. Oversized (>8 KiB) urlencoded login body is rejected with 413.
	bigBody := "token=" + strings.Repeat("a", 16<<10)
	bigReq := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(bigBody))
	bigReq.RemoteAddr = "198.51.100.2:1234"
	bigReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	bigRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(bigRec, bigReq)
	if bigRec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized POST /login: got %d, want 413", bigRec.Code)
	}

	// 3. URL query ?token=... must NOT be accepted on POST /login.
	qReq := httptest.NewRequest(http.MethodPost, "/login?token="+testTok, strings.NewReader(""))
	qReq.RemoteAddr = "198.51.100.3:1234"
	qReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	qRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(qRec, qReq)
	if qRec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /login?token= must fail with 401, got %d", qRec.Code)
	}
	if ct := qRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("401 POST /login Content-Type = %q, want text/html", ct)
	}

	// 4. 429 lockout preserves Content-Type: text/html; charset=utf-8 and Retry-After.
	for i := range 6 {
		req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader("token=wrong"))
		req.RemoteAddr = "198.51.100.4:1234"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if i == 5 {
			if rec.Code != http.StatusTooManyRequests {
				t.Fatalf("expected 429 on 6th failure, got %d", rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
				t.Fatalf("429 Content-Type = %q, want text/html", ct)
			}
			if rec.Header().Get("Retry-After") == "" {
				t.Fatal("expected Retry-After header on 429")
			}
		}
	}
}

func TestConsoleAuthRateLimitConcurrentAndBearerCookie(t *testing.T) {
	const testTok = "unit-ratelimit-secret"
	srv, err := NewServer(Dependencies{Listen: "127.0.0.1:0", Token: testTok})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. Concurrent recordAuthFail calls must not lose increments (no TOCTOU race).
	now := time.Now()
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			srv.recordAuthFail("198.51.100.50", now)
		}()
	}
	wg.Wait()
	srv.loginMu.Lock()
	gotCount := srv.loginFails["198.51.100.50"].count
	srv.loginMu.Unlock()
	if gotCount != 12 {
		t.Fatalf("concurrent recordAuthFail count = %d, want 12", gotCount)
	}
	if locked, retrySec := srv.checkRateLimit("198.51.100.50", now); !locked || retrySec < 1 {
		t.Fatalf("expected locked after 12 fails, got locked=%v retrySec=%d", locked, retrySec)
	}

	// 2. Unauthenticated requests with NO credentials never trigger lockout.
	for range 8 {
		req := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
		req.RemoteAddr = "198.51.100.51:1111"
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated request without creds got %d, want 401", rec.Code)
		}
	}

	// 3. Invalid Bearer token failures trigger 429 lockout on the 6th attempt.
	for i := range 6 {
		req := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
		req.RemoteAddr = "198.51.100.52:1111"
		req.Header.Set("Authorization", "Bearer bad-token")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		want := http.StatusUnauthorized
		if i == 5 {
			want = http.StatusTooManyRequests
		}
		if rec.Code != want {
			t.Fatalf("invalid bearer attempt %d: got %d, want %d", i+1, rec.Code, want)
		}
	}

	// 4. Invalid cookie failures trigger 429 lockout, and valid Bearer clears prior failures.
	for range 3 {
		req := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
		req.RemoteAddr = "198.51.100.53:1111"
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "forged"})
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("invalid cookie got %d, want 401", rec.Code)
		}
	}
	okReq := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
	okReq.RemoteAddr = "198.51.100.53:1111"
	okReq.Header.Set("Authorization", "Bearer "+testTok)
	okRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("valid bearer after 3 fails got %d, want 200", okRec.Code)
	}
	// After clear, 3 more failures still do not lock out.
	for range 3 {
		req := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
		req.RemoteAddr = "198.51.100.53:1111"
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "forged"})
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("post-clear invalid cookie got %d, want 401", rec.Code)
		}
	}
}

func TestSetHTMXToastASCIIEscapingAndTruncation(t *testing.T) {
	msg := "已保存配置：东京·羽田 ✈️🎉🚀 (OK)"
	rec := httptest.NewRecorder()
	setHTMXToast(rec, "ok", msg, true)
	hdr := rec.Header().Get("HX-Trigger")
	if hdr == "" {
		t.Fatal("expected non-empty HX-Trigger header")
	}
	for i := 0; i < len(hdr); i++ {
		if hdr[i] > 0x7f {
			t.Fatalf("HX-Trigger contains non-ASCII byte 0x%02x at %d: %q", hdr[i], i, hdr)
		}
	}
	var parsed struct {
		ConsoleToast struct {
			Message string `json:"message"`
			Level   string `json:"level"`
		} `json:"consoleToast"`
		RefreshPage struct {
			Delay int `json:"delay"`
		} `json:"refreshPage"`
	}
	if err := json.Unmarshal([]byte(hdr), &parsed); err != nil {
		t.Fatalf("json.Unmarshal HX-Trigger failed: %v (raw=%q)", err, hdr)
	}
	if parsed.ConsoleToast.Message != msg || parsed.ConsoleToast.Level != "ok" || parsed.RefreshPage.Delay != 650 {
		t.Fatalf("decoded toast mismatch: got %+v, want msg=%q", parsed, msg)
	}

	// Long message (>240 runes) must be truncated to <=240 runes and remain pure ASCII JSON.
	longMsg := strings.Repeat("猫🚀", 200)
	rec2 := httptest.NewRecorder()
	setHTMXToast(rec2, "warn", longMsg, false)
	hdr2 := rec2.Header().Get("HX-Trigger")
	for i := 0; i < len(hdr2); i++ {
		if hdr2[i] > 0x7f {
			t.Fatalf("truncated HX-Trigger contains non-ASCII byte 0x%02x", hdr2[i])
		}
	}
	var parsed2 struct {
		ConsoleToast struct {
			Message string `json:"message"`
		} `json:"consoleToast"`
	}
	if err := json.Unmarshal([]byte(hdr2), &parsed2); err != nil {
		t.Fatalf("json.Unmarshal truncated HX-Trigger: %v", err)
	}
	if rc := utf8.RuneCountInString(parsed2.ConsoleToast.Message); rc > 240 || !strings.HasSuffix(parsed2.ConsoleToast.Message, "...") {
		t.Fatalf("expected <=240 runes with ellipsis, got %d runes (%q)", rc, parsed2.ConsoleToast.Message)
	}
}

func TestConsoleTrustedProxiesCIDRAllowlist(t *testing.T) {
	// Invalid CIDR must fail NewServer.
	if _, err := NewServer(Dependencies{
		Listen:         "127.0.0.1:0",
		Token:          "tok",
		TrustedProxies: []string{"not-a-valid-cidr"},
	}); err == nil {
		t.Fatal("expected NewServer error for invalid trusted_proxies entry")
	}

	srv, err := NewServer(Dependencies{
		Listen:          "127.0.0.1:0",
		Token:           "tok",
		TrustAuthHeader: "X-Auth-User",
		TrustRoleHeader: "X-Auth-Role",
		TrustRoleValue:  "ADMIN",
		TrustedProxies:  []string{"127.0.0.1", "10.20.0.0/16"},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	cases := []struct {
		remote string
		want   int
	}{
		{"127.0.0.1:40001", http.StatusOK},
		{"10.20.5.9:40002", http.StatusOK},
		{"172.18.0.5:40003", http.StatusSeeOther}, // other private IP must be rejected
		{"10.21.0.1:40004", http.StatusSeeOther},  // outside 10.20.0.0/16
		{"198.51.100.9:40005", http.StatusSeeOther},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = tc.remote
		req.Header.Set("X-Auth-User", "alice")
		req.Header.Set("X-Auth-Role", "ADMIN")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("remote=%s: got %d, want %d", tc.remote, rec.Code, tc.want)
		}
	}
}

func TestConsoleSessionCookieHMACAndSecureFlag(t *testing.T) {
	const testTok = "unit-cookie-hmac-secret"
	srv, err := NewServer(Dependencies{
		Listen:         "127.0.0.1:0",
		Token:          testTok,
		TrustedProxies: []string{"127.0.0.1"},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. Login over plain HTTP from untrusted peer (spoofed X-Forwarded-Proto: https ignored).
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {testTok}}.Encode()))
	req.RemoteAddr = "198.51.100.10:5555"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Forwarded-Proto", "https")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("login failed: got %d", rec.Code)
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != sessionCookieName {
		t.Fatalf("expected 1 session cookie, got %+v", cookies)
	}
	ck := cookies[0]
	if ck.Value == testTok || len(ck.Value) != 64 {
		t.Fatalf("expected 64-char HMAC cookie value distinct from raw token, got %q", ck.Value)
	}
	if ck.Secure {
		t.Fatal("spoofed X-Forwarded-Proto from untrusted peer must not set Secure flag")
	}

	// 2. Derived cookie authenticates; raw static token in cookie is rejected.
	authReq := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
	authReq.RemoteAddr = "198.51.100.11:5555"
	authReq.AddCookie(ck)
	authRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK {
		t.Fatalf("HMAC session cookie auth failed: got %d", authRec.Code)
	}

	rawReq := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
	rawReq.RemoteAddr = "198.51.100.12:5555"
	rawReq.AddCookie(&http.Cookie{Name: sessionCookieName, Value: testTok})
	rawRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rawRec, rawReq)
	if rawRec.Code != http.StatusUnauthorized {
		t.Fatalf("raw static token in session cookie must be rejected, got %d", rawRec.Code)
	}

	// 3. Login from trusted proxy with X-Forwarded-Proto: https sets Secure flag.
	httpsProxyReq := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {testTok}}.Encode()))
	httpsProxyReq.RemoteAddr = "127.0.0.1:5555"
	httpsProxyReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpsProxyReq.Header.Set("X-Forwarded-Proto", "https")
	httpsProxyRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(httpsProxyRec, httpsProxyReq)
	if !httpsProxyRec.Result().Cookies()[0].Secure {
		t.Fatal("expected Secure cookie for trusted proxy X-Forwarded-Proto: https")
	}

	// 4. Logout over direct TLS sets Secure flag on clearing cookie AND revokes session server-side.
	logoutReq := httptest.NewRequest(http.MethodPost, "/logout", nil)
	logoutReq.TLS = &tls.ConnectionState{}
	logoutReq.AddCookie(ck)
	logoutRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(logoutRec, logoutReq)
	if !logoutRec.Result().Cookies()[0].Secure {
		t.Fatal("expected Secure flag on logout clearing cookie over TLS")
	}
	reusedReq := httptest.NewRequest(http.MethodGet, "/api/dashboard/partial", nil)
	reusedReq.RemoteAddr = "198.51.100.11:5555"
	reusedReq.AddCookie(ck)
	reusedRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(reusedRec, reusedReq)
	if reusedRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected revoked session cookie rejected with 401 after logout, got %d", reusedRec.Code)
	}

	// 5. Rate-limit behind a trusted proxy isolates clients by X-Forwarded-For so one attacker cannot lock out legitimate admins.
	for i := range 6 {
		bad := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {"wrong"}}.Encode()))
		bad.RemoteAddr = "127.0.0.1:4444"
		bad.Header.Set("X-Forwarded-For", "203.0.113.10")
		bad.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		recBad := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recBad, bad)
		want := http.StatusUnauthorized
		if i == 5 {
			want = http.StatusTooManyRequests
		}
		if recBad.Code != want {
			t.Fatalf("proxied bad login %d: got %d, want %d", i+1, recBad.Code, want)
		}
	}
	legit := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {testTok}}.Encode()))
	legit.RemoteAddr = "127.0.0.1:4444"
	legit.Header.Set("X-Forwarded-For", "203.0.113.20")
	legit.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recLegit := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recLegit, legit)
	if recLegit.Code != http.StatusSeeOther {
		t.Fatalf("legitimate client behind trusted proxy must not be locked out by another XFF IP, got %d", recLegit.Code)
	}
}

func TestConsoleLogsStreamHeadersAndInitialFlush(t *testing.T) {
	lb := NewLogBroadcaster(io.Discard, slog.LevelInfo, 16)
	const testTok = "unit-sse-tok"
	srv, err := NewServer(Dependencies{Listen: "127.0.0.1:0", Token: testTok, Logs: lb})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/api/logs/stream", nil).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testTok)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.Handler().ServeHTTP(rec, req)
	}()
	// Wait briefly for initial flush then cancel context.
	time.Sleep(30 * time.Millisecond)
	cancel()
	<-done

	if rec.Code != http.StatusOK {
		t.Fatalf("SSE stream got %d, want 200", rec.Code)
	}
	if rec.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatalf("X-Accel-Buffering = %q, want no", rec.Header().Get("X-Accel-Buffering"))
	}
	if !rec.Flushed {
		t.Fatal("expected initial Flusher.Flush() on SSE stream")
	}
	if !strings.HasPrefix(rec.Body.String(), ": connected\n\n") {
		t.Fatalf("expected initial ': connected\\n\\n' comment, got %q", rec.Body.String())
	}
}

func TestConsoleNoteDeleteStickerApproveValidationAndPprofCap(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 1024, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	// Closed separate store triggers ReindexOne failure deterministically.
	closedDir := t.TempDir()
	closedSt, err := store.Open(closedDir, 1024, 5)
	if err != nil {
		t.Fatalf("store.Open closed: %v", err)
	}
	_ = closedSt.Close()
	brokenStickers := sticker.NewEngine(closedSt, nil, config.StickerConfig{}, 16, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := st.SaveNote(context.Background(), model.Note{
		ChannelID: "g:test", Key: "rule1", Content: "be nice", AuthorID: "console", Pinned: true,
	}, 50); err != nil {
		t.Fatalf("SaveNote: %v", err)
	}
	if err := st.UpsertSticker(context.Background(), model.Sticker{
		StickerID: "stk_approve_1", PackID: "default", SHA256: "sha_app_1",
		RelPath: "default/a.png", Status: "needs_review", CreatedAt: time.Now(),
	}, nil, nil); err != nil {
		t.Fatalf("UpsertSticker: %v", err)
	}

	const testTok = "unit-m8-tok"
	srv, err := NewServer(Dependencies{
		Listen:   "127.0.0.1:0",
		Token:    testTok,
		Store:    st,
		Stickers: brokenStickers,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	postForm := func(path string, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(vals.Encode()))
		req.Header.Set("Authorization", "Bearer "+testTok)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Note delete: missing fields -> 400, not found -> 404, existing -> 200.
	if rec := postForm("/api/memory/note/delete", url.Values{"channel": {"g:test"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("note delete missing key: got %d, want 400", rec.Code)
	}
	if rec := postForm("/api/memory/note/delete", url.Values{"channel": {"g:test"}, "key": {"missing"}}); rec.Code != http.StatusNotFound {
		t.Fatalf("note delete nonexistent: got %d, want 404", rec.Code)
	}
	if rec := postForm("/api/memory/note/delete", url.Values{"channel": {"g:test"}, "key": {"rule1"}}); rec.Code != http.StatusOK {
		t.Fatalf("note delete existing: got %d, want 200", rec.Code)
	}

	// Sticker approve/reject: missing id -> 400.
	if rec := postForm("/api/stickers/approve", url.Values{}); rec.Code != http.StatusBadRequest {
		t.Fatalf("sticker approve missing id: got %d, want 400", rec.Code)
	}
	if rec := postForm("/api/stickers/reject", url.Values{}); rec.Code != http.StatusBadRequest {
		t.Fatalf("sticker reject missing id: got %d, want 400", rec.Code)
	}

	// Sticker approve when ReindexOne fails -> 200 with warn toast mentioning reindex failure.
	appRec := postForm("/api/stickers/approve", url.Values{"id": {"stk_approve_1"}, "intent": {"happy"}})
	if appRec.Code != http.StatusOK {
		t.Fatalf("sticker approve reindex failure: got %d, want 200", appRec.Code)
	}
	trig := appRec.Header().Get("HX-Trigger")
	if !strings.Contains(trig, `"level":"warn"`) || !strings.Contains(trig, "Approved (reindex failed:") {
		t.Fatalf("expected warning toast on reindex failure, got HX-Trigger=%q", trig)
	}

	// pprof.Index seconds query must be capped at 60.
	pReq := httptest.NewRequest(http.MethodGet, "/debug/pprof/goroutine?seconds=999", nil)
	pReq.Header.Set("Authorization", "Bearer "+testTok)
	pRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(pRec, pReq)
	if pRec.Code != http.StatusBadRequest {
		t.Fatalf("pprof index seconds=999: got %d, want 400", pRec.Code)
	}

	// Community POI note review panel & endpoint on /travel.
	ch := model.MakeChannelID("onebot", "1", model.ChannelGroup, "555")
	nid, err := st.AddTravelPOINote(context.Background(), store.TravelPOINote{
		ChannelID: ch, City: "东京", POIName: "筑地某店", Kind: "avoid", Note: "溢价严重排队1小时", AuthorID: "u1", Status: "pending",
	})
	if err != nil || nid <= 0 {
		t.Fatalf("AddTravelPOINote: id=%d err=%v", nid, err)
	}
	tReq := httptest.NewRequest(http.MethodGet, "/travel", nil)
	tReq.Header.Set("Authorization", "Bearer "+testTok)
	tRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(tRec, tReq)
	if tRec.Code != http.StatusOK || !strings.Contains(tRec.Body.String(), "筑地某店") {
		t.Fatalf("expected pending POI note on /travel, code=%d", tRec.Code)
	}
	revRec := postForm("/api/travel/poi/review", url.Values{
		"id": {strconv.FormatInt(nid, 10)}, "channel_id": {string(ch)}, "action": {"approve"},
	})
	if revRec.Code != http.StatusOK || !strings.Contains(revRec.Body.String(), "approved") {
		t.Fatalf("POI note approve failed: code=%d body=%s", revRec.Code, revRec.Body.String())
	}
	if sum := st.ApprovedPOINotesSummary(context.Background(), ch, "东京"); !strings.Contains(sum, "筑地某店") {
		t.Fatalf("expected approved POI note in summary, got %q", sum)
	}
}
