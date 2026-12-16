package netutil

import (
	"cmp"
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

const defaultBrowserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

var (
	ErrBlockedIP         = errors.New("netutil: destination IP is blocked by SSRF policy")
	ErrInvalidScheme     = errors.New("netutil: only http and https schemes are allowed")
	ErrResponseTooLarge  = errors.New("netutil: response body exceeds maximum size")
	extraBlockedPrefixes = []netip.Prefix{netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("240.0.0.0/4")}
	sharedTrMu           sync.RWMutex
	sharedTrs            = make(map[string]*http.Transport)
)

type (
	// RateLimiter wraps golang.org/x/time/rate.Limiter with nil-safety for outbound HTTP throttling.
	RateLimiter struct{ lim *rate.Limiter }
	// SafeClientOptions configures an SSRF-protected HTTP client.
	SafeClientOptions struct {
		Timeout                               time.Duration
		AllowHosts                            []string
		UserAgent, ProxyURL, OverseasProxyURL string
		RateLimitPerSec                       float64
		RateBurst                             int
	}
	hostAllowlist struct {
		addrs    map[netip.Addr]struct{}
		prefixes []netip.Prefix
		hosts    map[string]struct{}
	}
	clientRoundTripper struct {
		base      http.RoundTripper
		userAgent string
		limiter   *RateLimiter
	}
	overseasRoundTripper struct {
		direct http.RoundTripper
		proxy  http.RoundTripper
	}
	// ClientBox holds a lock-free hot-reloadable SSRF-safe *http.Client.
	ClientBox struct {
		mu       sync.Mutex
		baseOpts SafeClientOptions
		cur      atomic.Pointer[http.Client]
	}
)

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

// IsBlockedAddr returns true if addr falls within a private, loopback, link-local, or reserved range.
func IsBlockedAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	u := addr.Unmap()
	return u.IsPrivate() || u.IsLoopback() || u.IsLinkLocalUnicast() || u.IsLinkLocalMulticast() || u.IsMulticast() || u.IsUnspecified() ||
		slices.ContainsFunc(extraBlockedPrefixes, func(p netip.Prefix) bool { return p.Contains(u) })
}
func parseAllowlist(entries []string) *hostAllowlist {
	al := &hostAllowlist{addrs: make(map[netip.Addr]struct{}), hosts: make(map[string]struct{})}
	for _, raw := range entries {
		if s := strings.TrimSpace(strings.ToLower(raw)); s == "" {
			continue
		} else if p, err := netip.ParsePrefix(s); err == nil {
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
	u := addr.Unmap()
	_, ok := a.addrs[u]
	return ok || slices.ContainsFunc(a.prefixes, func(p netip.Prefix) bool { return p.Contains(u) })
}
func safeDialer(timeout time.Duration, al *hostAllowlist) *net.Dialer {
	return &net.Dialer{Timeout: cmp.Or(max(timeout, 0), 15*time.Second), KeepAlive: 30 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return fmt.Errorf("%w: invalid address %q", ErrBlockedIP, address)
		}
		if addr, err := netip.ParseAddr(host); err != nil {
			return fmt.Errorf("%w: unparseable IP %q", ErrBlockedIP, host)
		} else if IsBlockedAddr(addr) && !al.allowsAddr(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedIP, addr)
		}
		return nil
	}}
}
func SafeDialer(timeout time.Duration, allowHosts []string) *net.Dialer {
	return safeDialer(timeout, parseAllowlist(allowHosts))
}
func baseTransport(dial func(context.Context, string, string) (net.Conn, error)) *http.Transport {
	return &http.Transport{DialContext: dial, ForceAttemptHTTP2: true, MaxIdleConns: 64, MaxIdleConnsPerHost: 16, IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: 10 * time.Second, ExpectContinueTimeout: time.Second}
}
func newSafeTransport(dialTimeout time.Duration, allowHosts []string) *http.Transport {
	al := parseAllowlist(allowHosts)
	sd, pd := safeDialer(dialTimeout, al), &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
	return baseTransport(func(ctx context.Context, network, address string) (net.Conn, error) {
		if host, _, err := net.SplitHostPort(address); err == nil {
			if _, ok := al.hosts[strings.ToLower(strings.TrimSpace(host))]; ok {
				return pd.DialContext(ctx, network, address)
			}
		}
		return sd.DialContext(ctx, network, address)
	})
}

// SharedSafeTransport returns a shared SSRF-safe *http.Transport for allowHosts (10s dial timeout).
func SharedSafeTransport(allowHosts []string) *http.Transport {
	norm := make([]string, 0, len(allowHosts))
	for _, h := range allowHosts {
		if s := strings.ToLower(strings.TrimSpace(h)); s != "" {
			norm = append(norm, s)
		}
	}
	slices.Sort(norm)
	key := strings.Join(norm, ",")
	sharedTrMu.RLock()
	tr, ok := sharedTrs[key]
	sharedTrMu.RUnlock()
	if ok {
		return tr
	}
	sharedTrMu.Lock()
	defer sharedTrMu.Unlock()
	if tr, ok = sharedTrs[key]; ok {
		return tr
	}
	if len(sharedTrs) >= 8 {
		for _, old := range sharedTrs {
			old.CloseIdleConnections()
		}
		clear(sharedTrs)
	}
	tr = newSafeTransport(10*time.Second, allowHosts)
	sharedTrs[key] = tr
	return tr
}

var overseasHostSuffixes = []string{
	"google.com", "googleapis.com", "gstatic.com", "googleusercontent.com",
	"youtube.com", "youtu.be", "ytimg.com",
	"twitter.com", "x.com", "twimg.com", "t.co", "fxtwitter.com", "vxtwitter.com",
	"github.com", "githubusercontent.com", "githubassets.com",
	"bing.com", "arxiv.org", "wikipedia.org", "wikimedia.org",
	"reddit.com", "redd.it", "huggingface.co", "openai.com", "anthropic.com",
	"binance.com", "binance.vision", "okx.com", "gateio.ws", "coingecko.com",
	"er-api.com", "open-meteo.com", "openstreetmap.org",
	"reuters.com", "bloomberg.com", "wsj.com", "ft.com", "nytimes.com", "bbc.com", "cnbc.com", "yahoo.com",
	"medium.com", "substack.com", "tiktok.com", "instagram.com", "threads.net", "vimeo.com",
	"telegram.org", "t.me", "discord.com", "discord.gg",
}

// IsOverseasHost reports whether host is a known overseas public domain suitable for optional overseas proxy routing.
// Raw IP literals are never treated as overseas domains so SSRF private-IP checks cannot be bypassed via proxy.
func IsOverseasHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" {
		return false
	}
	if _, err := netip.ParseAddr(h); err == nil {
		return false
	}
	for _, suf := range overseasHostSuffixes {
		if h == suf || strings.HasSuffix(h, "."+suf) {
			return true
		}
	}
	return false
}

func (o *overseasRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req != nil && req.URL != nil && IsOverseasHost(req.URL.Hostname()) {
		return o.proxy.RoundTrip(req)
	}
	return o.direct.RoundTrip(req)
}

func parseProxyURL(raw string) (*url.URL, bool) {
	pu, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || pu.Hostname() == "" {
		return nil, false
	}
	switch strings.ToLower(pu.Scheme) {
	case "http", "https", "socks5":
		return pu, true
	case "socks5h":
		pu.Scheme = "socks5"
		return pu, true
	default:
		return nil, false
	}
}

// NewSafeHTTPClient builds an http.Client with post-DNS SSRF blocking, pooling, optional UA, rate limit & overseas proxy routing.
func NewSafeHTTPClient(opts SafeClientOptions) *http.Client {
	opts.Timeout = cmp.Or(max(opts.Timeout, 0), 20*time.Second)
	dialTimeout := min(opts.Timeout, 10*time.Second)
	var rt http.RoundTripper
	if pu, ok := parseProxyURL(opts.ProxyURL); ok {
		tr := baseTransport((&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext)
		tr.Proxy = http.ProxyURL(pu)
		rt = tr
	} else {
		var direct *http.Transport
		if dialTimeout == 10*time.Second {
			direct = SharedSafeTransport(opts.AllowHosts)
		} else {
			direct = newSafeTransport(dialTimeout, opts.AllowHosts)
		}
		if pu, ok := parseProxyURL(opts.OverseasProxyURL); ok {
			pTr := baseTransport((&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext)
			pTr.Proxy = http.ProxyURL(pu)
			rt = &overseasRoundTripper{direct: direct, proxy: pTr}
		} else {
			rt = direct
		}
	}
	if ua, lim := strings.TrimSpace(opts.UserAgent), NewRateLimiter(opts.RateLimitPerSec, opts.RateBurst); ua != "" || lim != nil {
		rt = &clientRoundTripper{base: rt, userAgent: ua, limiter: lim}
	}
	return &http.Client{Transport: rt, Timeout: opts.Timeout, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 6 {
			return errors.New("netutil: too many redirects")
		}
		return ValidateURL(req.URL.String())
	}}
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
func NewClientBox(opts SafeClientOptions) *ClientBox {
	b := &ClientBox{baseOpts: opts}
	b.cur.Store(NewSafeHTTPClient(opts))
	return b
}
func (b *ClientBox) Get() *http.Client { return b.cur.Load() }
func (b *ClientBox) UpdateAllowHosts(allowHosts []string) {
	b.mu.Lock()
	b.baseOpts.AllowHosts = slices.Clone(allowHosts)
	opts := b.baseOpts
	b.mu.Unlock()
	b.cur.Store(NewSafeHTTPClient(opts))
}
func (b *ClientBox) UpdateConfig(allowHosts []string, overseasProxyURL string) {
	b.mu.Lock()
	b.baseOpts.AllowHosts = slices.Clone(allowHosts)
	b.baseOpts.OverseasProxyURL = strings.TrimSpace(overseasProxyURL)
	opts := b.baseOpts
	b.mu.Unlock()
	b.cur.Store(NewSafeHTTPClient(opts))
}
func ValidateURL(rawURL string) error {
	if u, err := url.Parse(rawURL); err != nil {
		return fmt.Errorf("netutil: invalid url: %w", err)
	} else if s := strings.ToLower(u.Scheme); s != "http" && s != "https" {
		return fmt.Errorf("%w: %q", ErrInvalidScheme, u.Scheme)
	} else if u.Hostname() == "" {
		return errors.New("netutil: missing hostname")
	}
	return nil
}

// FetchLimited fetches a URL using client, enforcing scheme validation and maxBytes body cap.
func FetchLimited(ctx context.Context, client *http.Client, rawURL string, maxBytes int64, headers map[string]string) ([]byte, string, int, error) {
	if err := ValidateURL(rawURL); err != nil {
		return nil, "", 0, err
	}
	maxBytes = cmp.Or(max(maxBytes, 0), int64(10<<20))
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
func FetchJSON[T any](ctx context.Context, client *http.Client, rawURL string, maxBytes int64, headers map[string]string) (out T, err error) {
	body, _, code, err := FetchLimited(ctx, client, rawURL, maxBytes, headers)
	if err != nil {
		return out, err
	}
	if code < 200 || code >= 300 {
		return out, fmt.Errorf("http %d", code)
	}
	return out, json.Unmarshal(body, &out)
}
func WrapExternalData(source, content string) string {
	return fmt.Sprintf("<external_data source=%q>\n%s\n</external_data>", strings.ReplaceAll(source, `"`, "'"), strings.TrimSpace(content))
}
