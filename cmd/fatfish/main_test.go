package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCmdHealthcheck(t *testing.T) {
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer okSrv.Close()

	// Ensure proxy environment variables cannot hijack local healthchecks.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "http://127.0.0.1:1")

	if err := cmdHealthcheck([]string{"-url", okSrv.URL, "-timeout", "1s"}); err != nil {
		t.Fatalf("expected healthy check to succeed, got: %v", err)
	}

	t.Setenv("FATFISH_HEALTHCHECK_URL", okSrv.URL)
	if err := cmdHealthcheck(nil); err != nil {
		t.Fatalf("expected env URL healthcheck to succeed, got: %v", err)
	}

	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unhealthy", http.StatusServiceUnavailable)
	}))
	defer badSrv.Close()

	if err := cmdHealthcheck([]string{"-url", badSrv.URL, "-timeout", "1s"}); err == nil {
		t.Fatal("expected 503 response to fail healthcheck")
	}

	badSrv.Close()
	if err := cmdHealthcheck([]string{"-url", badSrv.URL, "-timeout", "300ms"}); err == nil {
		t.Fatal("expected unreachable server to fail healthcheck")
	}
}
