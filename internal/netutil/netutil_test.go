package netutil

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestIsBlockedAddr(t *testing.T) {
	blocked := []string{
		"127.0.0.1",
		"10.0.0.1",
		"172.16.5.4",
		"169.254.169.254",
		"100.64.0.1",
		"::1",
		"fc00::1",
		"fe80::1",
		"::ffff:127.0.0.1",
	}
	for _, s := range blocked {
		addr := netip.MustParseAddr(s)
		if !IsBlockedAddr(addr) {
			t.Errorf("expected %s to be blocked", s)
		}
	}
	if rfc1918 := netip.AddrFrom4([4]byte{192, 168, 0, 1}); !IsBlockedAddr(rfc1918) {
		t.Errorf("expected %s to be blocked", rfc1918)
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, s := range allowed {
		addr := netip.MustParseAddr(s)
		if IsBlockedAddr(addr) {
			t.Errorf("expected %s to be allowed", s)
		}
	}
}

func TestSSRFBlocked(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secret-internal-data"))
	}))
	defer srv.Close()

	// Default safe client must block 127.0.0.1 even via post-DNS Dialer.Control.
	client := NewSafeHTTPClient(SafeClientOptions{Timeout: 3 * time.Second})
	_, _, _, err := FetchLimited(context.Background(), client, srv.URL, 1024, nil)
	if err == nil {
		t.Fatalf("expected SSRF error when requesting %s, got nil", srv.URL)
	}
	if !errors.Is(err, ErrBlockedIP) {
		t.Fatalf("expected ErrBlockedIP, got %v", err)
	}

	// Explicitly allowlisting 127.0.0.1 permits configured local endpoints.
	allowClient := NewSafeHTTPClient(SafeClientOptions{
		Timeout:    3 * time.Second,
		AllowHosts: []string{"127.0.0.1"},
	})
	body, _, code, err := FetchLimited(context.Background(), allowClient, srv.URL, 1024, nil)
	if err != nil {
		t.Fatalf("expected allowlisted loopback to succeed, got %v", err)
	}
	if code != http.StatusOK || string(body) != "secret-internal-data" {
		t.Fatalf("unexpected response: code=%d body=%q", code, string(body))
	}

	// Explicitly allowlisting hostname "localhost" + custom UserAgent must work.
	hostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.Header.Get("User-Agent")))
	}))
	defer hostSrv.Close()
	localhostURL := "http://localhost" + hostSrv.URL[len("http://127.0.0.1"):]
	hostClient := NewSafeHTTPClient(SafeClientOptions{
		Timeout:    3 * time.Second,
		AllowHosts: []string{"localhost"},
		UserAgent:  "fatfish-test-ua/1.0",
	})
	uaBody, _, uaCode, err := FetchLimited(context.Background(), hostClient, localhostURL, 1024, nil)
	if err != nil || uaCode != http.StatusOK || string(uaBody) != "fatfish-test-ua/1.0" {
		t.Fatalf("expected localhost allowlist + custom UA to succeed, code=%d body=%q err=%v", uaCode, string(uaBody), err)
	}

	// Non-http schemes must be rejected.
	if err := ValidateURL("file:///etc/passwd"); !errors.Is(err, ErrInvalidScheme) {
		t.Fatalf("expected ErrInvalidScheme for file://, got %v", err)
	}
}

func TestRateLimiter(t *testing.T) {
	rl := NewRateLimiter(50, 2)
	if !rl.Allow() || !rl.Allow() {
		t.Fatalf("expected initial burst of 2 to pass")
	}
	if rl.Allow() {
		t.Fatalf("expected 3rd immediate token to be rejected")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := rl.Wait(ctx); err != nil {
		t.Fatalf("expected Wait to succeed after refill, got %v", err)
	}
}

func TestFetchLimitedContentLengthShortCircuit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("Content-Length", "99999999")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := NewSafeHTTPClient(SafeClientOptions{
		Timeout:    2 * time.Second,
		AllowHosts: []string{"127.0.0.1"},
	})
	_, _, code, err := FetchLimited(context.Background(), client, srv.URL, 1024, nil)
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge on Content-Length pre-check, got code=%d err=%v", code, err)
	}
}

func TestIsOverseasHostAndSelectiveProxyRouting(t *testing.T) {
	for _, host := range []string{"pbs.twimg.com", "x.com", "api.github.com", "data-api.binance.vision", "open.er-api.com", "api.open-meteo.com", "www.bing.com"} {
		if !IsOverseasHost(host) {
			t.Fatalf("expected %q to be classified as overseas host", host)
		}
	}
	for _, host := range []string{"127.0.0.1", "203.0.113.1", "localhost", "qt.gtimg.cn", "www.bilibili.com", "eastmoney.com", ""} {
		if IsOverseasHost(host) {
			t.Fatalf("expected %q NOT to be classified as overseas host", host)
		}
	}
	proxyHits := 0
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits++
		_, _ = w.Write([]byte("via-proxy:" + r.Host))
	}))
	defer proxySrv.Close()
	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("direct"))
	}))
	defer directSrv.Close()

	box := NewClientBox(SafeClientOptions{
		Timeout:          3 * time.Second,
		AllowHosts:       []string{"127.0.0.1"},
		OverseasProxyURL: proxySrv.URL,
	})
	// Direct allowlisted IP must bypass proxy.
	b, _, _, err := FetchLimited(context.Background(), box.Get(), directSrv.URL, 1024, nil)
	if err != nil || string(b) != "direct" || proxyHits != 0 {
		t.Fatalf("expected direct fetch bypassing proxy, got body=%q proxyHits=%d err=%v", string(b), proxyHits, err)
	}
	// Overseas domain must route through proxy.
	b2, _, _, err := FetchLimited(context.Background(), box.Get(), "http://x.com/test", 1024, nil)
	if err != nil || string(b2) != "via-proxy:x.com" || proxyHits != 1 {
		t.Fatalf("expected overseas fetch via proxy, got body=%q proxyHits=%d err=%v", string(b2), proxyHits, err)
	}
}
