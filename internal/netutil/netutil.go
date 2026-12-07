package netutil

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/time/rate"
)

// RateLimiter wraps golang.org/x/time/rate.Limiter with nil-safety for outbound HTTP throttling.
type RateLimiter struct{ lim *rate.Limiter }

func NewRateLimiter(rps float64, burst int) *RateLimiter {
	if rps <= 0 {
		return nil
	}
	return &RateLimiter{lim: rate.NewLimiter(rate.Limit(rps), max(burst, 1))}
}

func (l *RateLimiter) Allow() bool { return l == nil || l.lim.Allow() }

func (l *RateLimiter) Wait(ctx context.Context) error {
	if l == nil {
		return nil
	}
	return l.lim.Wait(ctx)
}

var (
	ErrBlockedIP        = errors.New("netutil: destination IP is blocked by SSRF policy")
	ErrInvalidScheme    = errors.New("netutil: only http and https schemes are allowed")
	ErrResponseTooLarge = errors.New("netutil: response body exceeds maximum size")
)

var extraBlockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

// IsBlockedAddr returns true if the IP falls within a private, loopback, link-local, or reserved range.
func IsBlockedAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	u := addr.Unmap()
	if u.IsPrivate() || u.IsLoopback() || u.IsLinkLocalUnicast() || u.IsLinkLocalMulticast() || u.IsMulticast() || u.IsUnspecified() {
		return true
	}
	for _, p := range extraBlockedPrefixes {
		if p.Contains(u) {
			return true
		}
	}
	return false
}

// SafeClientOptions configures an SSRF-protected HTTP client.
type SafeClientOptions struct {
	Timeout         time.Duration
	AllowHosts      []string // Explicitly permitted IPs, CIDRs, or hostnames
	UserAgent       string
	ProxyURL        string  // Optional explicit HTTP/HTTPS proxy URL
	RateLimitPerSec float64 // Optional token-bucket requests/sec cap
	RateBurst       int     // Optional burst size (default 1 when RateLimitPerSec > 0)
}

type hostAllowlist struct {
	addrs    map[netip.Addr]struct{}
	prefixes []netip.Prefix
	hosts    map[string]struct{}
}

func parseAllowlist(entries []string) *hostAllowlist {
	al := &hostAllowlist{
		addrs: make(map[netip.Addr]struct{}),
		hosts: make(map[string]struct{}),
	}
	for _, raw := range entries {
		s := strings.TrimSpace(strings.ToLower(raw))
		if s == "" {
			continue
		}
		if p, err := netip.ParsePrefix(s); err == nil {
			al.prefixes = append(al.prefixes, p)
		} else if a, err := netip.ParseAddr(s); err == nil {
			al.addrs[a.Unmap()] = struct{}{}
		} else {
			al.hosts[s] = struct{}{}
		}
	}
	return al
}

func (a *hostAllowlist) allowsAddr(addr netip.Addr) bool {
	if a == nil {
		return false
	}
	u := addr.Unmap()
	if _, ok := a.addrs[u]; ok {
		return true
	}
	return slices.ContainsFunc(a.prefixes, func(p netip.Prefix) bool { return p.Contains(u) })
}

func (a *hostAllowlist) allowsHost(host string) bool {
	if a == nil {
		return false
	}
	_, ok := a.hosts[strings.ToLower(strings.TrimSpace(host))]
	return ok
}

// SafeDialer returns a net.Dialer whose Control hook validates the resolved IP before connect().
func SafeDialer(timeout time.Duration, allowHosts []string) *net.Dialer {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	al := parseAllowlist(allowHosts)
	return &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
		Control: func(network, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return fmt.Errorf("%w: invalid address %q", ErrBlockedIP, address)
			}
			addr, err := netip.ParseAddr(host)
			if err != nil {
				return fmt.Errorf("%w: unparseable IP %q", ErrBlockedIP, host)
			}
			if IsBlockedAddr(addr) && !al.allowsAddr(addr) {
				return fmt.Errorf("%w: %s", ErrBlockedIP, addr.String())
			}
			return nil
		},
	}
}

var (
	sharedTrMu sync.RWMutex
	sharedTrs  = make(map[string]*http.Transport)
)

func allowHostsKey(allowHosts []string) string {
	norm := make([]string, 0, len(allowHosts))
	for _, h := range allowHosts {
		if s := strings.ToLower(strings.TrimSpace(h)); s != "" {
			norm = append(norm, s)
		}
	}
	slices.Sort(norm)
	return strings.Join(norm, ",")
}

func baseTransport(dialContext func(context.Context, string, string) (net.Conn, error)) *http.Transport {
	return &http.Transport{
		Proxy:                 nil,
		DialContext:           dialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

func newSafeTransport(dialTimeout time.Duration, allowHosts []string) *http.Transport {
	al := parseAllowlist(allowHosts)
	safeDialer := SafeDialer(dialTimeout, allowHosts)
	plainDialer := &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
	return baseTransport(func(ctx context.Context, network, address string) (net.Conn, error) {
		if host, _, err := net.SplitHostPort(address); err == nil && al.allowsHost(host) {
			return plainDialer.DialContext(ctx, network, address)
		}
		return safeDialer.DialContext(ctx, network, address)
	})
}

// SharedSafeTransport returns a shared SSRF-safe *http.Transport for allowHosts (10s dial timeout).
func SharedSafeTransport(allowHosts []string) *http.Transport {
	key := allowHostsKey(allowHosts)
	sharedTrMu.RLock()
	tr, ok := sharedTrs[key]
	sharedTrMu.RUnlock()
	if ok {
		return tr
	}
	sharedTrMu.Lock()
	defer sharedTrMu.Unlock()
	if tr, ok := sharedTrs[key]; ok {
		return tr
	}
	if len(sharedTrs) >= 8 {
		for k, old := range sharedTrs {
			old.CloseIdleConnections()
			delete(sharedTrs, k)
		}
	}
	tr = newSafeTransport(10*time.Second, allowHosts)
	sharedTrs[key] = tr
	return tr
}

// NewSafeHTTPClient builds an http.Client with post-DNS SSRF blocking, pooling, optional UA & rate limit.
func NewSafeHTTPClient(opts SafeClientOptions) *http.Client {
	if opts.Timeout <= 0 {
		opts.Timeout = 20 * time.Second
	}
	dialTimeout := min(opts.Timeout, 10*time.Second)
	var tr *http.Transport
	if proxyRaw := strings.TrimSpace(opts.ProxyURL); proxyRaw != "" {
		if pu, err := url.Parse(proxyRaw); err == nil && (pu.Scheme == "http" || pu.Scheme == "https") && pu.Hostname() != "" {
			plain := &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
			tr = baseTransport(plain.DialContext)
			tr.Proxy = http.ProxyURL(pu)
		}
	}
	if tr == nil {
		if dialTimeout == 10*time.Second {
			tr = SharedSafeTransport(opts.AllowHosts)
		} else {
			tr = newSafeTransport(dialTimeout, opts.AllowHosts)
		}
	}
	var rt http.RoundTripper = tr
	ua := strings.TrimSpace(opts.UserAgent)
	lim := NewRateLimiter(opts.RateLimitPerSec, opts.RateBurst)
	if ua != "" || lim != nil {
		rt = &clientRoundTripper{base: tr, userAgent: ua, limiter: lim}
	}
	return &http.Client{
		Transport: rt,
		Timeout:   opts.Timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 6 {
				return errors.New("netutil: too many redirects")
			}
			return ValidateURL(req.URL.String())
		},
	}
}

type clientRoundTripper struct {
	base      http.RoundTripper
	userAgent string
	limiter   *RateLimiter
}

func (c *clientRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := c.limiter.Wait(req.Context()); err != nil {
		return nil, err
	}
	if c.userAgent != "" && req.Header.Get("User-Agent") == "" {
		req = req.Clone(req.Context())
		req.Header.Set("User-Agent", c.userAgent)
	}
	return c.base.RoundTrip(req)
}

// ClientBox holds a lock-free hot-reloadable SSRF-safe *http.Client.
type ClientBox struct {
	baseOpts SafeClientOptions
	cur      atomic.Pointer[http.Client]
}

func NewClientBox(opts SafeClientOptions) *ClientBox {
	b := &ClientBox{baseOpts: opts}
	b.cur.Store(NewSafeHTTPClient(opts))
	return b
}

func (b *ClientBox) Get() *http.Client { return b.cur.Load() }

func (b *ClientBox) UpdateAllowHosts(allowHosts []string) {
	opts := b.baseOpts
	opts.AllowHosts = slices.Clone(allowHosts)
	b.cur.Store(NewSafeHTTPClient(opts))
}

// ValidateURL performs pre-flight scheme validation.
func ValidateURL(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("netutil: invalid url: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: %q", ErrInvalidScheme, u.Scheme)
	}
	if u.Hostname() == "" {
		return errors.New("netutil: missing hostname")
	}
	return nil
}

const defaultBrowserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

// FetchLimited fetches a URL using client, enforcing scheme validation and maxBytes body cap.
func FetchLimited(ctx context.Context, client *http.Client, rawURL string, maxBytes int64, headers map[string]string) ([]byte, string, int, error) {
	if err := ValidateURL(rawURL); err != nil {
		return nil, "", 0, err
	}
	if maxBytes <= 0 {
		maxBytes = 10 << 20
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", 0, err
	}
	if rt, ok := client.Transport.(*clientRoundTripper); !ok || rt.userAgent == "" {
		req.Header.Set("User-Agent", defaultBrowserUA)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", 0, err
	}
	defer resp.Body.Close()

	ct := resp.Header.Get("Content-Type")
	if resp.ContentLength > maxBytes {
		return nil, ct, resp.StatusCode, fmt.Errorf("%w: Content-Length %d > %d bytes", ErrResponseTooLarge, resp.ContentLength, maxBytes)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, ct, resp.StatusCode, err
	}
	if int64(len(data)) > maxBytes {
		return nil, ct, resp.StatusCode, fmt.Errorf("%w: >%d bytes", ErrResponseTooLarge, maxBytes)
	}
	return data, ct, resp.StatusCode, nil
}

// FetchJSON fetches rawURL via FetchLimited, requires HTTP 2xx, and unmarshals JSON into T.
func FetchJSON[T any](ctx context.Context, client *http.Client, rawURL string, maxBytes int64, headers map[string]string) (T, error) {
	var out T
	body, _, code, err := FetchLimited(ctx, client, rawURL, maxBytes, headers)
	if err != nil {
		return out, err
	}
	if code < 200 || code >= 300 {
		return out, fmt.Errorf("http %d", code)
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return out, err
	}
	return out, nil
}

// WrapExternalData wraps untrusted external content with framing boundaries to mitigate prompt injection.
func WrapExternalData(source, content string) string {
	src := strings.ReplaceAll(source, `"`, "'")
	return fmt.Sprintf("<external_data source=%q>\n%s\n</external_data>", src, strings.TrimSpace(content))
}
