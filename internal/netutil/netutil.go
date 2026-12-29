package netutil

import (
	"bytes"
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
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"golang.org/x/time/rate"
)

const defaultBrowserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

var (
	ErrBlockedIP         = errors.New("netutil: destination IP is blocked by SSRF policy")
	ErrInvalidScheme     = errors.New("netutil: only http and https schemes are allowed")
	ErrResponseTooLarge  = errors.New("netutil: response body exceeds maximum size")
	fakeIPPrefix         = netip.MustParsePrefix("198.18.0.0/15")
	extraBlockedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"),
		netip.MustParsePrefix("192.0.0.0/24"),
		fakeIPPrefix,
		netip.MustParsePrefix("240.0.0.0/4"),
		netip.MustParsePrefix("100::/64"),
		netip.MustParsePrefix("64:ff9b::/96"),
		netip.MustParsePrefix("64:ff9b:1::/48"),
		netip.MustParsePrefix("2002::/16"),
	}
	sharedTrMu      sync.RWMutex
	sharedTrs       = make(map[string]*http.Transport)
	sharedProxyTrMu sync.RWMutex
	sharedProxyTrs  = make(map[string]*http.Transport)
	overseasHostSet map[string]struct{}
)

func init() {
	overseasHostSet = make(map[string]struct{}, len(overseasHostSuffixes))
	for _, s := range overseasHostSuffixes {
		overseasHostSet[s] = struct{}{}
	}
}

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

// isValidPublicTLD reports whether tld is a valid alphabetic or punycode public top-level domain label.
func isValidPublicTLD(tld string) bool {
	if strings.HasPrefix(tld, "xn--") {
		if len(tld) <= 4 {
			return false
		}
		for i := 4; i < len(tld); i++ {
			c := tld[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
				return false
			}
		}
		return true
	}
	if len(tld) < 2 {
		return false
	}
	for i := 0; i < len(tld); i++ {
		if tld[i] < 'a' || tld[i] > 'z' {
			return false
		}
	}
	return true
}

// isPublicDomainForFakeIP reports whether host is a public FQDN (not a raw IP literal, non-canonical IPv4, or local suffix)
// that may legitimately resolve to RFC 2544 Clash/Mihomo TUN Fake-IPs (198.18.0.0/15) on transparent-proxy hosts.
func isPublicDomainForFakeIP(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" || !strings.Contains(h, ".") || strings.Contains(h, "..") || strings.HasPrefix(h, ".") {
		return false
	}
	if _, err := netip.ParseAddr(h); err == nil {
		return false
	}
	for _, suf := range []string{".local", ".localhost", ".internal", ".lan", ".home", ".arpa", ".lzcapp"} {
		if strings.HasSuffix(h, suf) {
			return false
		}
	}
	dot := strings.LastIndexByte(h, '.')
	if dot <= 0 {
		return false
	}
	return isValidPublicTLD(h[dot+1:])
}

func isBlockedAddrForHost(addr netip.Addr, allowFakeIP bool) bool {
	if !addr.IsValid() {
		return true
	}
	u := addr.Unmap()
	if allowFakeIP && fakeIPPrefix.Contains(u) {
		return false
	}
	return IsBlockedAddr(u)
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
	return safeDialerOpts(timeout, al, false)
}
func safeDialerOpts(timeout time.Duration, al *hostAllowlist, allowFakeIP bool) *net.Dialer {
	return &net.Dialer{Timeout: cmp.Or(max(timeout, 0), 15*time.Second), KeepAlive: 30 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return fmt.Errorf("%w: invalid address %q", ErrBlockedIP, address)
		}
		if addr, err := netip.ParseAddr(host); err != nil {
			return fmt.Errorf("%w: unparseable IP %q", ErrBlockedIP, host)
		} else if isBlockedAddrForHost(addr, allowFakeIP) && !al.allowsAddr(addr) {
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
	sd, fsd, pd := safeDialerOpts(dialTimeout, al, false), safeDialerOpts(dialTimeout, al, true), &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
	return baseTransport(func(ctx context.Context, network, address string) (net.Conn, error) {
		if host, _, err := net.SplitHostPort(address); err == nil {
			nh := strings.ToLower(strings.TrimSpace(host))
			if _, ok := al.hosts[nh]; ok {
				return pd.DialContext(ctx, network, address)
			}
			if isPublicDomainForFakeIP(nh) {
				return fsd.DialContext(ctx, network, address)
			}
		}
		return sd.DialContext(ctx, network, address)
	})
}

// ValidatePublicURL verifies scheme AND resolves the hostname to ensure every resolved IP is public (or allowlisted).
func ValidatePublicURL(ctx context.Context, rawURL string, allowHosts []string) error {
	if err := ValidateURL(rawURL); err != nil {
		return err
	}
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return err
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return fmt.Errorf("%w: missing host", ErrInvalidScheme)
	}
	al := parseAllowlist(allowHosts)
	if _, ok := al.hosts[host]; ok {
		return nil
	}
	if addr, perr := netip.ParseAddr(host); perr == nil {
		if IsBlockedAddr(addr) && !al.allowsAddr(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedIP, addr)
		}
		return nil
	}
	// Hardcoded well-known overseas domains may resolve to Clash/Mihomo fake-IPs (198.18.0.0/15)
	// or poisoned local DNS when routed through an overseas proxy; direct dials still enforce safeDialer.
	if IsOverseasHost(host) {
		return nil
	}
	rCtx, cancel := context.WithTimeout(cmp.Or(ctx, context.Background()), 5*time.Second)
	defer cancel()
	ips, derr := net.DefaultResolver.LookupNetIP(rCtx, "ip", host)
	if derr != nil || len(ips) == 0 {
		return fmt.Errorf("%w: resolve %q: %v", ErrBlockedIP, host, derr)
	}
	allowFakeIP := isPublicDomainForFakeIP(host)
	for _, ip := range ips {
		if isBlockedAddrForHost(ip, allowFakeIP) && !al.allowsAddr(ip) {
			return fmt.Errorf("%w: %s -> %s", ErrBlockedIP, host, ip)
		}
	}
	return nil
}

// SharedSafeTransport returns a shared SSRF-safe *http.Transport for allowHosts (10s dial timeout).
func SharedSafeTransport(allowHosts []string) *http.Transport {
	return sharedSafeTransportWithTimeout(10*time.Second, allowHosts)
}

func sharedSafeTransportWithTimeout(dialTimeout time.Duration, allowHosts []string) *http.Transport {
	dialTimeout = cmp.Or(max(dialTimeout, 0), 10*time.Second)
	norm := make([]string, 0, len(allowHosts))
	for _, h := range allowHosts {
		if s := strings.ToLower(strings.TrimSpace(h)); s != "" {
			norm = append(norm, s)
		}
	}
	slices.Sort(norm)
	key := strings.Join(norm, ",") + "|" + dialTimeout.String()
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
	if len(sharedTrs) >= 16 {
		for _, old := range sharedTrs {
			old.CloseIdleConnections()
		}
		clear(sharedTrs)
	}
	tr = newSafeTransport(dialTimeout, allowHosts)
	sharedTrs[key] = tr
	return tr
}

// SharedProxyTransport returns a shared pooled *http.Transport for proxyURL and dialTimeout.
func SharedProxyTransport(pu *url.URL, dialTimeout time.Duration) *http.Transport {
	if pu == nil {
		return nil
	}
	dialTimeout = cmp.Or(max(dialTimeout, 0), 10*time.Second)
	key := pu.String() + "|" + dialTimeout.String()
	sharedProxyTrMu.RLock()
	tr, ok := sharedProxyTrs[key]
	sharedProxyTrMu.RUnlock()
	if ok {
		return tr
	}
	sharedProxyTrMu.Lock()
	defer sharedProxyTrMu.Unlock()
	if tr, ok = sharedProxyTrs[key]; ok {
		return tr
	}
	if len(sharedProxyTrs) >= 8 {
		for _, old := range sharedProxyTrs {
			old.CloseIdleConnections()
		}
		clear(sharedProxyTrs)
	}
	tr = baseTransport((&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext)
	tr.Proxy = http.ProxyURL(pu)
	sharedProxyTrs[key] = tr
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
	"er-api.com", "open-meteo.com", "openstreetmap.org", "wttr.in", "noaa.gov",
	"googlevideo.com", "tiktokcdn.com",
	"reuters.com", "bloomberg.com", "wsj.com", "ft.com", "nytimes.com", "bbc.com", "cnbc.com", "yahoo.com",
	"medium.com", "substack.com", "tiktok.com", "instagram.com", "threads.net", "vimeo.com",
	"telegram.org", "t.me", "discord.com", "discord.gg",
	"steampowered.com", "steamstatic.com", "isthereanydeal.com", "augmentedsteam.com", "gg.deals", "cheapshark.com",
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
	for {
		if _, ok := overseasHostSet[h]; ok {
			return true
		}
		dot := strings.IndexByte(h, '.')
		if dot < 0 {
			return false
		}
		h = h[dot+1:]
	}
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

type safeProxyRoundTripper struct {
	base       http.RoundTripper
	allowHosts []string
}

func (s *safeProxyRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req != nil && req.URL != nil {
		if err := ValidatePublicURL(req.Context(), req.URL.String(), s.allowHosts); err != nil {
			return nil, err
		}
	}
	return s.base.RoundTrip(req)
}

// NewSafeHTTPClient builds an http.Client with post-DNS SSRF blocking, pooling, optional UA, rate limit & overseas proxy routing.
func NewSafeHTTPClient(opts SafeClientOptions) *http.Client {
	opts.Timeout = cmp.Or(max(opts.Timeout, 0), 20*time.Second)
	dialTimeout := min(opts.Timeout, 10*time.Second)
	var rt http.RoundTripper
	if pu, ok := parseProxyURL(opts.ProxyURL); ok {
		rt = &safeProxyRoundTripper{base: SharedProxyTransport(pu, dialTimeout), allowHosts: slices.Clone(opts.AllowHosts)}
	} else {
		direct := sharedSafeTransportWithTimeout(dialTimeout, opts.AllowHosts)
		if pu, ok := parseProxyURL(opts.OverseasProxyURL); ok {
			rt = &overseasRoundTripper{direct: direct, proxy: &safeProxyRoundTripper{base: SharedProxyTransport(pu, dialTimeout), allowHosts: slices.Clone(opts.AllowHosts)}}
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
func normalizeHostKey(hosts []string) string {
	if len(hosts) == 0 {
		return ""
	}
	norm := make([]string, 0, len(hosts))
	for _, h := range hosts {
		if s := strings.ToLower(strings.TrimSpace(h)); s != "" {
			norm = append(norm, s)
		}
	}
	slices.Sort(norm)
	return strings.Join(norm, ",")
}

func (b *ClientBox) UpdateAllowHosts(allowHosts []string) {
	b.mu.Lock()
	if normalizeHostKey(b.baseOpts.AllowHosts) == normalizeHostKey(allowHosts) {
		b.mu.Unlock()
		return
	}
	b.baseOpts.AllowHosts = slices.Clone(allowHosts)
	opts := b.baseOpts
	b.mu.Unlock()
	b.cur.Store(NewSafeHTTPClient(opts))
}
func (b *ClientBox) UpdateConfig(allowHosts []string, overseasProxyURL string) {
	overseasProxyURL = strings.TrimSpace(overseasProxyURL)
	b.mu.Lock()
	if normalizeHostKey(b.baseOpts.AllowHosts) == normalizeHostKey(allowHosts) &&
		strings.TrimSpace(b.baseOpts.OverseasProxyURL) == overseasProxyURL {
		b.mu.Unlock()
		return
	}
	b.baseOpts.AllowHosts = slices.Clone(allowHosts)
	b.baseOpts.OverseasProxyURL = overseasProxyURL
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
	data, ct, code, _, err := FetchLimitedWithFinalURL(ctx, client, rawURL, maxBytes, headers)
	return data, ct, code, err
}

// FetchLimitedWithFinalURL fetches a URL like FetchLimited and also returns the final URL after redirects.
func FetchLimitedWithFinalURL(ctx context.Context, client *http.Client, rawURL string, maxBytes int64, headers map[string]string) ([]byte, string, int, string, error) {
	if err := ValidateURL(rawURL); err != nil {
		return nil, "", 0, "", err
	}
	maxBytes = cmp.Or(max(maxBytes, 0), int64(10<<20))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", 0, "", err
	}
	if rt, ok := client.Transport.(*clientRoundTripper); !ok || rt.userAgent == "" {
		req.Header.Set("User-Agent", defaultBrowserUA)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", 0, "", err
	}
	defer resp.Body.Close()
	finalURL := rawURL
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}
	ct := resp.Header.Get("Content-Type")
	if resp.ContentLength > maxBytes {
		return nil, ct, resp.StatusCode, finalURL, fmt.Errorf("%w: Content-Length %d > %d bytes", ErrResponseTooLarge, resp.ContentLength, maxBytes)
	}
	data, err := ReadLimited(resp.Body, maxBytes, resp.ContentLength)
	if err != nil {
		return nil, ct, resp.StatusCode, finalURL, err
	}
	return data, ct, resp.StatusCode, finalURL, nil
}

// ReadLimited reads up to maxBytes from r, pre-sizing the buffer when contentLength is known
// to avoid repeated doubling reallocations on multi-MiB payloads.
func ReadLimited(r io.Reader, maxBytes, contentLength int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 10 << 20
	}
	if contentLength > maxBytes {
		return nil, fmt.Errorf("%w: Content-Length %d > %d bytes", ErrResponseTooLarge, contentLength, maxBytes)
	}
	var buf bytes.Buffer
	if contentLength > 0 {
		buf.Grow(int(min(contentLength, maxBytes, 256<<10)) + 1)
	}
	if _, err := io.Copy(&buf, io.LimitReader(r, maxBytes+1)); err != nil {
		return nil, err
	}
	if int64(buf.Len()) > maxBytes {
		return nil, fmt.Errorf("%w: >%d bytes", ErrResponseTooLarge, maxBytes)
	}
	return buf.Bytes(), nil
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

var externalDataTagRe = regexp.MustCompile(`(?i)<\s*(/?)\s*external_data\b`)

// SanitizeExternalDataContent neutralizes literal <external_data> / </external_data> tags
// inside untrusted payloads so external content can never break out of its wrapper boundary.
func SanitizeExternalDataContent(content string) string {
	if !strings.Contains(content, "<") {
		return content
	}
	return externalDataTagRe.ReplaceAllString(content, "&lt;${1}external_data")
}

// SanitizeExternalSource ensures the source attribute cannot break tag parsing or inject newlines.
func SanitizeExternalSource(source string) string {
	r := strings.NewReplacer("\r", " ", "\n", " ", `"`, "'", ">", "›", "<", "‹")
	return strings.TrimSpace(r.Replace(source))
}

func WrapExternalData(source, content string) string {
	return fmt.Sprintf("<external_data source=%q>\n%s\n</external_data>",
		SanitizeExternalSource(source),
		SanitizeExternalDataContent(strings.TrimSpace(content)),
	)
}

// ClipExternalData truncates an optionally <external_data>-wrapped payload to maxRunes
// while always preserving the closing </external_data> tag.
func ClipExternalData(s string, maxRunes int) string {
	total := utf8.RuneCountInString(s)
	if maxRunes <= 0 || total <= maxRunes {
		return s
	}
	const closeTag = "</external_data>"
	if trimmed := strings.TrimSpace(s); strings.HasSuffix(trimmed, closeTag) {
		keep := max(maxRunes-len(closeTag)-48, 200)
		inner := strings.TrimSpace(strings.TrimSuffix(trimmed, closeTag))
		if rs := []rune(inner); len(rs) > keep {
			if keep > 3 {
				inner = string(rs[:keep-3]) + "..."
			} else {
				inner = string(rs[:keep])
			}
		}
		return fmt.Sprintf("%s\n...(truncated, %d runes total)\n%s", inner, total, closeTag)
	}
	rs := []rune(strings.TrimSpace(s))
	if len(rs) > maxRunes {
		if maxRunes > 3 {
			s = string(rs[:maxRunes-3]) + "..."
		} else {
			s = string(rs[:maxRunes])
		}
	}
	return fmt.Sprintf("%s\n...(truncated, %d runes total)", s, total)
}
