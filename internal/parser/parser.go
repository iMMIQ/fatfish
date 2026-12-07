package parser

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"golang.org/x/sync/singleflight"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

var (
	ErrUnsupportedContent = errors.New("parser: unsupported content type")
	ErrBlockedBySite      = errors.New("parser: blocked by site challenge or captcha")
	ErrEmptyContent       = errors.New("parser: empty extracted content")
)

const defaultMobileUA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1"

type Options struct {
	AllowHosts, DisabledPlatforms, IgnoreDomains []string
	Timeout, CacheTTL                            time.Duration
	MaxCacheEntries                              int
	SidecarURL, TwitterAPIBase, ProxyURL         string
	GitHubToken, BilibiliCookie                  string
	PlatformCookies                              map[string]string
	Logger                                       *slog.Logger
}

// OptionsFromConfig constructs parser Options from the live application Config.
func OptionsFromConfig(cfg *config.Config, logger *slog.Logger) Options {
	if cfg == nil {
		return Options{Logger: logger}
	}
	lp := cfg.LinkParser
	return Options{
		AllowHosts: cfg.Tools.SSRFAllowHosts, Timeout: time.Duration(lp.TimeoutSec) * time.Second,
		CacheTTL: time.Duration(lp.CacheTTLSec) * time.Second, SidecarURL: lp.SidecarURL,
		TwitterAPIBase: lp.TwitterAPIBase, ProxyURL: lp.ProxyURL, GitHubToken: lp.GitHubToken,
		BilibiliCookie: lp.BilibiliCookie, PlatformCookies: lp.PlatformCookies,
		DisabledPlatforms: lp.DisabledPlatforms, IgnoreDomains: lp.IgnoreDomains, Logger: logger,
	}
}

type ParseOptions struct{ Deep bool }
type ExtractedLink struct {
	URL      string
	FromCard bool
}

type MediaKind string

const (
	MediaImage MediaKind = "image"
	MediaVideo MediaKind = "video"
	MediaAudio MediaKind = "audio"
)

type MediaAsset struct {
	Kind    MediaKind         `json:"kind"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
	Width   int               `json:"width,omitempty"`
	Height  int               `json:"height,omitempty"`
}

type Result struct {
	Platform      string            `json:"platform"`
	OriginalURL   string            `json:"original_url"`
	CanonicalURL  string            `json:"canonical_url"`
	Title         string            `json:"title,omitempty"`
	Author        string            `json:"author,omitempty"`
	PublishedAt   string            `json:"published_at,omitempty"`
	Stats         string            `json:"stats,omitempty"`
	Summary       string            `json:"summary,omitempty"`
	Extra         string            `json:"extra,omitempty"`
	RawText       string            `json:"raw_text,omitempty"`
	CoverURL      string            `json:"cover_url,omitempty"`
	CoverHeaders  map[string]string `json:"cover_headers,omitempty"`
	Images        []MediaAsset      `json:"images,omitempty"`
	Video         *MediaAsset       `json:"video,omitempty"`
	Audio         *MediaAsset       `json:"audio,omitempty"`
	Repost        *Result           `json:"repost,omitempty"`
	AISummary     string            `json:"ai_summary,omitempty"`
	PinnedComment string            `json:"pinned_comment,omitempty"`
	TopComments   string            `json:"top_comments,omitempty"`
	ArgueMsg      string            `json:"argue_msg,omitempty"`
	DurationSec   int               `json:"duration_sec,omitempty"`
	VideoBvid     string            `json:"video_bvid,omitempty"`
	VideoCid      int64             `json:"video_cid,omitempty"`
	HasTranscript bool              `json:"has_transcript,omitempty"`
	FetchedAt     time.Time         `json:"fetched_at"`
}

func cloneAsset(a *MediaAsset) *MediaAsset {
	if a == nil {
		return nil
	}
	cp := *a
	cp.Headers = maps.Clone(a.Headers)
	return &cp
}

func cloneResult(r *Result) *Result {
	if r == nil {
		return nil
	}
	cp := *r
	cp.CoverHeaders, cp.Video, cp.Audio, cp.Repost = maps.Clone(r.CoverHeaders), cloneAsset(r.Video), cloneAsset(r.Audio), cloneResult(r.Repost)
	if len(r.Images) > 0 {
		cp.Images = make([]MediaAsset, len(r.Images))
		for i := range r.Images {
			cp.Images[i] = *cloneAsset(&r.Images[i])
		}
	}
	return &cp
}

func joinNonEmpty(sep string, parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return strings.TrimSpace(s) == "" }), sep)
}

func prefixed(pfx, val string) string {
	if val == "" {
		return ""
	}
	return pfx + val
}

// CompactForContext formats a bounded plain-text summary for L0 persistence, FTS5, and LLM context.
func (r *Result) CompactForContext(maxRunes int) string {
	if r == nil {
		return ""
	}
	authorPfx := map[bool]string{true: "UP: ", false: "作者: "}[r.Platform == "bilibili"]
	head := joinNonEmpty(" | ", r.Title, prefixed(authorPfx, r.Author), r.Stats, r.PublishedAt)
	if r.Platform != "" && r.Platform != "generic" {
		head = "[" + r.Platform + "] " + head
	}
	body := prefixed("AI总结: ", r.AISummary)
	if body == "" && strings.TrimSpace(r.Summary) != "" {
		body = strings.TrimSpace(r.Summary)
		if head != "" {
			body = "摘要: " + body
		}
	}
	out := joinNonEmpty("\n", head, prefixed("官方提示: ", r.ArgueMsg), body)
	if r.PinnedComment != "" && !strings.Contains(out, "UP置顶:") {
		out = joinNonEmpty("\n", out, "UP置顶: "+util.ClipRunes(r.PinnedComment, 140))
	}
	if r.TopComments != "" && !strings.Contains(out, "热评(") {
		out = joinNonEmpty("\n", out, util.ClipRunes(r.TopComments, 180))
	}
	return util.ClipRunes(out, cmp.Or(max(maxRunes, 0), 450))
}

// FormatForGroupText renders a concise, risk-safe plain-text link summary without raw URLs.
func (r *Result) FormatForGroupText() string {
	if r == nil {
		return ""
	}
	tag := platformLabel(r.Platform)
	if r.Platform == "twitter" {
		head, meta := strings.TrimSpace(tag+" "+cmp.Or(r.Author, r.Title)), r.Stats
		if r.Title != "" && !strings.HasSuffix(r.Title, " 的推文") {
			head, meta = tag+" "+util.ClipRunes(r.Title, 90), joinNonEmpty(" | ", r.Author, r.Stats)
		}
		return joinNonEmpty("\n", head, meta, util.ClipRunes(r.Summary, 220))
	}
	author, pub := r.Author, r.PublishedAt
	switch r.Platform {
	case "bilibili":
		author = prefixed("UP: ", author)
	case "weixin":
		author = prefixed("公众号: ", author)
	case "github":
		pub = ""
	}
	lines := []string{strings.TrimSpace(tag + " " + util.ClipRunes(r.Title, 90)), joinNonEmpty(" | ", author, r.Stats, pub)}
	if r.Platform == "bilibili" {
		lines = append(lines, prefixed("提示: ", util.ClipRunes(r.ArgueMsg, 120)), cmp.Or(prefixed("要点: ", util.ClipRunes(r.AISummary, 200)), util.ClipRunes(r.Summary, 200)))
		if r.PinnedComment != "" && !strings.Contains(strings.Join(lines, "\n"), "UP置顶:") {
			lines = append(lines, "UP置顶: "+util.ClipRunes(r.PinnedComment, 110))
		} else if r.TopComments != "" && r.AISummary != "" {
			first, _, _ := strings.Cut(r.TopComments, "\n")
			lines = append(lines, util.ClipRunes(first, 110))
		}
		return joinNonEmpty("\n", lines...)
	}
	return joinNonEmpty("\n", append(lines, util.ClipRunes(r.Summary, 200))...)
}

// FormatForReadSource returns the detailed text view used by the read_source agent tool.
func (r *Result) FormatForReadSource() string {
	if r == nil {
		return ""
	}
	if s := strings.TrimSpace(r.RawText); s != "" {
		return s
	}
	return joinNonEmpty("\n",
		prefixed("Platform: ", r.Platform), prefixed("URL: ", r.CanonicalURL), prefixed("Title: ", r.Title),
		prefixed("Author: ", r.Author), prefixed("Published: ", r.PublishedAt), prefixed("Stats: ", r.Stats),
		prefixed("Summary:\n", r.Summary), prefixed("\n", r.Extra))
}

// --- Declarative Platform Registry ---

type platformSpec struct {
	name, label string
	sidecar     bool
	match       func(host, p string) bool
	extract     func(s *Service, ctx context.Context, cli *http.Client, u *url.URL, targetURL string, deep bool, opts Options) (*Result, error)
}

var (
	biliLiveRe      = regexp.MustCompile(`^/(?:blanc/|h5/)?(\d+)(?:/|$)`)
	douyinIDRe      = regexp.MustCompile(`/(?:video|note|slides|share/video|share/note)/(\d{10,25})`)
	xhsNoteIDRe     = regexp.MustCompile(`/(?:explore|discovery/item|user/profile/[^/]+)/([0-9a-zA-Z]{16,32})`)
	weiboStatusRe   = regexp.MustCompile(`^/(?:\d+/)?(?:detail|status|statuses)/([0-9A-Za-z]+)`)
	weiboUserBidRe  = regexp.MustCompile(`^/\d+/([0-9A-Za-z]{6,20})(?:/|$)`)
	ksPhotoIDRe     = regexp.MustCompile(`/(?:short-video|photo|fw/photo)/([0-9A-Za-z_-]+)`)
	tweetPathRe     = regexp.MustCompile(`^/([^/]+)/status/(\d+)`)
	githubSkipSet   = wordSet("search explore topics trending collections events sponsors settings notifications login signup features pricing about orgs marketplace")
	twitterHostSet  = wordSet("x.com www.x.com mobile.x.com twitter.com www.twitter.com mobile.twitter.com fxtwitter.com www.fxtwitter.com vxtwitter.com www.vxtwitter.com fixupx.com www.fixupx.com")
	hfHostSet       = wordSet("huggingface.co www.huggingface.co hf-mirror.com www.hf-mirror.com")
	overseasDomains = strings.Fields("twimg.com x.com twitter.com fxtwitter.com vxtwitter.com googlevideo.com ytimg.com youtube.com tiktokcdn.com tiktok.com")
)

var platformSpecs = []platformSpec{
	{"bilibili", "【B站】", true, func(h, p string) bool {
		return util.ContainsAny(h, "b23.tv", "bili2233.cn") || h == "t.bilibili.com" || (h == "live.bilibili.com" && biliLiveRe.MatchString(p)) ||
			(hostDomain(h, "bilibili.com") && (util.ContainsAny(strings.ToLower(p), "/video/", "/opus/", "/read/cv", "/bangumi/play/", "/festival/") || bvidRe.MatchString(p) || avidRe.MatchString(p)))
	}, nil},
	{"douyin", "【抖音】", true, func(h, p string) bool {
		return h == "v.douyin.com" || (hostDomain(h, "douyin.com", "iesdouyin.com") && (douyinIDRe.MatchString(p) || util.ContainsAny(p, "/video", "/note", "/user", "/discover")))
	}, nil},
	{"xiaohongshu", "【小红书】", true, func(h, p string) bool {
		return h == "xhslink.com" || h == "xhslink.cn" || (hostDomain(h, "xiaohongshu.com") && xhsNoteIDRe.MatchString(p))
	}, nil},
	{"weibo", "【微博】", true, func(h, p string) bool {
		return hostDomain(h, "weibo.com", "weibo.cn") && (weiboStatusRe.MatchString(p) || weiboUserBidRe.MatchString(p))
	}, nil},
	{"kuaishou", "【快手】", true, func(h, p string) bool {
		return h == "v.kuaishou.com" || (hostDomain(h, "kuaishou.com", "chenzhongtech.com") && (ksPhotoIDRe.MatchString(p) || strings.Contains(p, "photo")))
	}, nil},
	{"netease", "【网易云】", true, func(h, p string) bool {
		return (h == "music.163.com" || h == "y.music.163.com") && util.ContainsAny(p, "/song", "/m/song")
	}, nil},
	{"twitter", "【X】", true, func(h, p string) bool { _, ok := twitterHostSet[h]; return ok && tweetPathRe.MatchString(p) }, nil},
	{"github", "【GitHub】", false, func(h, p string) bool {
		parts := splitPathParts(p)
		if (h != "github.com" && h != "www.github.com") || len(parts) < 2 {
			return false
		}
		_, skip := githubSkipSet[strings.ToLower(parts[0])]
		return !skip
	}, func(s *Service, ctx context.Context, cli *http.Client, u *url.URL, _ string, deep bool, opts Options) (*Result, error) {
		return s.extractGitHub(ctx, cli, u, deep, opts.GitHubToken)
	}},
	{"arxiv", "【arXiv】", false, func(h, p string) bool { return hostDomain(h, "arxiv.org") && arxivIDRe.MatchString(p) },
		func(s *Service, ctx context.Context, cli *http.Client, _ *url.URL, targetURL string, deep bool, _ Options) (*Result, error) {
			return s.extractArxiv(ctx, cli, targetURL, deep)
		}},
	{"huggingface", "【HuggingFace】", false, func(h, p string) bool { _, ok := hfHostSet[h]; return ok && len(splitPathParts(p)) >= 2 },
		func(s *Service, ctx context.Context, cli *http.Client, u *url.URL, _ string, deep bool, _ Options) (*Result, error) {
			return s.extractHuggingFace(ctx, cli, u, deep)
		}},
	{"weixin", "【公众号】", false, func(h, _ string) bool { return h == "mp.weixin.qq.com" },
		func(s *Service, ctx context.Context, cli *http.Client, _ *url.URL, targetURL string, deep bool, _ Options) (*Result, error) {
			return s.extractWeixin(ctx, cli, targetURL, deep)
		}},
}

func matchPlatform(host, p string) *platformSpec {
	for i := range platformSpecs {
		if platformSpecs[i].match(host, p) {
			return &platformSpecs[i]
		}
	}
	return nil
}

func platformLabel(p string) string {
	p = strings.ToLower(strings.TrimSpace(p))
	for i := range platformSpecs {
		if platformSpecs[i].name == p {
			return platformSpecs[i].label
		}
	}
	return "【网页】"
}

func hostDomain(host string, domains ...string) bool {
	return slices.ContainsFunc(domains, func(d string) bool { return host == d || strings.HasSuffix(host, "."+d) })
}

// --- Service & Caching ---

type cacheEntry struct {
	res  *Result
	deep bool
}

type svcState struct {
	opts                                   Options
	fastClient, deepClient, overseasClient *http.Client
	ignoreHosts, disabledPlatforms         map[string]struct{}
	cache                                  *expirable.LRU[string, cacheEntry]
}

var defaultEndpoints = map[string]string{
	"github": "https://api.github.com", "arxiv": "https://export.arxiv.org", "arxivPDF": "https://arxiv.org",
	"hfMirror": "https://hf-mirror.com", "hfOrigin": "https://huggingface.co", "twitter": "https://api.fxtwitter.com",
}

type Service struct {
	st            atomic.Pointer[svcState]
	sidecarClient *http.Client
	epMu          sync.RWMutex
	endpoints     map[string]string
	sf            singleflight.Group
}

func NewService(opts Options) *Service {
	s := &Service{sidecarClient: newSidecarHTTPClient(), endpoints: maps.Clone(defaultEndpoints)}
	s.UpdateOptions(opts)
	return s
}

func (s *Service) SetEndpointForTest(name, baseURL string) {
	s.epMu.Lock()
	s.endpoints[name] = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	s.epMu.Unlock()
}

func (s *Service) endpoint(name string) string {
	s.epMu.RLock()
	defer s.epMu.RUnlock()
	return s.endpoints[name]
}

// UpdateOptions hot-reloads HTTP client allowlists, tokens, sidecar URL, timeouts, and ignored domains.
func (s *Service) UpdateOptions(opts Options) {
	opts.Timeout = cmp.Or(max(opts.Timeout, 0), 12*time.Second)
	opts.CacheTTL = cmp.Or(max(opts.CacheTTL, 0), 20*time.Minute)
	opts.MaxCacheEntries = cmp.Or(max(opts.MaxCacheEntries, 0), 256)
	if len(opts.PlatformCookies) > 0 {
		ck := make(map[string]string, len(opts.PlatformCookies))
		for k, v := range opts.PlatformCookies {
			if kl, vt := strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v); kl != "" && vt != "" {
				ck[kl] = vt
			}
		}
		opts.PlatformCookies = ck
	}
	ns := &svcState{
		opts:              opts,
		fastClient:        netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: opts.Timeout, AllowHosts: opts.AllowHosts, RateLimitPerSec: 6, RateBurst: 12}),
		deepClient:        netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: max(opts.Timeout*2, 25*time.Second), AllowHosts: opts.AllowHosts}),
		ignoreHosts:       normSet(opts.IgnoreDomains),
		disabledPlatforms: normSet(opts.DisabledPlatforms),
	}
	if proxyRaw := strings.TrimSpace(opts.ProxyURL); proxyRaw != "" {
		ns.overseasClient = netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: opts.Timeout, AllowHosts: opts.AllowHosts, ProxyURL: proxyRaw, RateLimitPerSec: 6, RateBurst: 12})
	}
	if prev := s.st.Load(); prev != nil && prev.cache != nil && prev.opts.CacheTTL == opts.CacheTTL && prev.opts.MaxCacheEntries == opts.MaxCacheEntries {
		ns.cache = prev.cache
	} else {
		ns.cache = expirable.NewLRU[string, cacheEntry](opts.MaxCacheEntries, nil, opts.CacheTTL)
	}
	s.st.Store(ns)
	s.SetEndpointForTest("twitter", cmp.Or(strings.TrimSpace(opts.TwitterAPIBase), defaultEndpoints["twitter"]))
}

func (s *Service) snapshotConfig() (Options, *http.Client, *http.Client, map[string]struct{}) {
	st := s.st.Load()
	return st.opts, st.fastClient, st.deepClient, st.ignoreHosts
}

func (s *Service) cacheGet(key string, needDeep bool) (*Result, bool) {
	if ent, ok := s.st.Load().cache.Get(key); ok && ent.res != nil && (!needDeep || ent.deep) {
		return cloneResult(ent.res), true
	}
	return nil, false
}

func (s *Service) cachePut(key string, res *Result, deep bool) {
	if key == "" || res == nil {
		return
	}
	c := s.st.Load().cache
	if prev, ok := c.Peek(key); ok && prev.deep && !deep {
		return
	}
	c.Add(key, cacheEntry{res: cloneResult(res), deep: deep})
}

func (s *Service) CacheDeepResult(res *Result) {
	if res == nil {
		return
	}
	s.cachePut(res.CanonicalURL, res, true)
	if orig := CanonicalizeURL(res.OriginalURL); orig != res.CanonicalURL {
		s.cachePut(orig, res, true)
	}
}

// FetchMedia downloads a MediaAsset with SSRF protection, Content-Length check, and strict maxBytes cap.
func (s *Service) FetchMedia(ctx context.Context, asset MediaAsset, maxBytes int64) ([]byte, error) {
	rawURL := strings.TrimSpace(asset.URL)
	if rawURL == "" {
		return nil, ErrEmptyContent
	}
	maxBytes = min(cmp.Or(max(maxBytes, 0), int64(20<<20)), int64(50<<20))
	st := s.st.Load()
	isAV := asset.Kind == MediaVideo || asset.Kind == MediaAudio
	if isAV && strings.TrimSpace(st.opts.SidecarURL) != "" && util.ContainsAny(strings.ToLower(rawURL), ".m3u8", ".mpd") {
		data, _, err := s.fetchSidecarMedia(ctx, sidecarMediaReq{Kind: string(asset.Kind), URL: rawURL, MaxBytes: maxBytes, Headers: asset.Headers})
		return data, err
	}
	cli := st.deepClient
	if u, err := url.Parse(rawURL); err == nil && hostDomain(strings.ToLower(u.Hostname()), overseasDomains...) {
		cli = cmp.Or(st.overseasClient, cli)
	}
	dlCli := &http.Client{Transport: cli.Transport, Timeout: 45 * time.Second, CheckRedirect: cli.CheckRedirect}
	headers := map[string]string{"User-Agent": defaultBrowserUA}
	for k, v := range asset.Headers {
		if strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			headers[k] = v
		}
	}
	data, _, code, err := netutil.FetchLimited(ctx, dlCli, rawURL, maxBytes, headers)
	if errors.Is(err, netutil.ErrResponseTooLarge) {
		return nil, ErrVideoTooLarge
	}
	if err == nil && (code < 200 || code >= 300) {
		err = fmt.Errorf("media HTTP %d", code)
	}
	if err != nil && isAV && strings.TrimSpace(st.opts.SidecarURL) != "" {
		if sdata, _, serr := s.fetchSidecarMedia(ctx, sidecarMediaReq{Kind: string(asset.Kind), URL: rawURL, MaxBytes: maxBytes, Headers: asset.Headers}); serr == nil {
			return sdata, nil
		}
	}
	return data, err
}

func (s *Service) ExtractMessageLinks(msg *model.Message, maxURLs int) []ExtractedLink {
	opts := s.st.Load().opts
	return ExtractURLs(msg, maxURLs, opts.IgnoreDomains, opts.AllowHosts)
}

func (s *Service) ParseMessageLinks(ctx context.Context, msg *model.Message, maxURLs int) []*Result {
	links := s.ExtractMessageLinks(msg, maxURLs)
	if len(links) == 0 {
		return nil
	}
	results := make([]*Result, len(links))
	var wg sync.WaitGroup
	for i, lk := range links {
		wg.Go(func() {
			if res, err := s.Parse(ctx, lk.URL, ParseOptions{}); err == nil && res != nil {
				results[i] = res
			}
		})
	}
	wg.Wait()
	out, seen := make([]*Result, 0, len(results)), make(map[string]struct{}, len(results))
	for _, r := range results {
		if r == nil {
			continue
		}
		if key := cmp.Or(r.CanonicalURL, r.OriginalURL); true {
			if _, dup := seen[key]; !dup {
				seen[key] = struct{}{}
				out = append(out, r)
			}
		}
	}
	return out
}

func (s *Service) ParseRawURLs(ctx context.Context, rawURLs []string, maxURLs int) []*Result {
	if len(rawURLs) == 0 {
		return nil
	}
	return s.ParseMessageLinks(ctx, &model.Message{Parts: []model.Part{{Kind: model.PartText, Text: strings.Join(rawURLs, " ")}}}, maxURLs)
}

// Parse resolves, extracts, and caches structured info for rawURL, coalescing duplicates via singleflight.
func (s *Service) Parse(ctx context.Context, rawURL string, popts ParseOptions) (*Result, error) {
	rawURL = strings.TrimSpace(rawURL)
	if err := netutil.ValidateURL(rawURL); err != nil {
		return nil, err
	}
	st := s.st.Load()
	normOrig, startSec := CanonicalizeURL(rawURL), parseStartTimeSeconds(rawURL)
	if cached, ok := s.cacheGet(normOrig, popts.Deep); ok {
		applyBilibiliTimestampFocus(cached, startSec)
		return cached, nil
	}
	sfKey := normOrig + map[bool]string{true: "|deep"}[popts.Deep]
	ch := s.sf.DoChan(sfKey, func() (any, error) {
		if cached, ok := s.cacheGet(normOrig, popts.Deep); ok {
			return cached, nil
		}
		to := st.opts.Timeout
		if popts.Deep {
			to = max(to*2, 25*time.Second)
		}
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(max(to, 0), 12*time.Second))
		defer cancel()
		return s.parseUncached(runCtx, rawURL, normOrig, popts, st)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		r, _ := res.Val.(*Result)
		if res.Err != nil || r == nil {
			return nil, cmp.Or(res.Err, ErrEmptyContent)
		}
		cp := cloneResult(r)
		if startSec <= 0 && cp.OriginalURL != "" && cp.OriginalURL != rawURL {
			startSec = parseStartTimeSeconds(cp.OriginalURL)
		}
		applyBilibiliTimestampFocus(cp, startSec)
		return cp, nil
	}
}

func (s *Service) parseUncached(ctx context.Context, rawURL, normOrig string, popts ParseOptions, st *svcState) (*Result, error) {
	targetURL := rawURL
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	cli := st.fastClient
	if popts.Deep {
		cli = st.deepClient
	}
	host := strings.ToLower(u.Hostname())
	if !popts.Deep && isIgnoredHost(host, st.ignoreHosts) {
		return nil, ErrUnsupportedContent
	}
	expandedStartSec := 0
	if _, isShort := shortenerHosts[host]; isShort {
		if expanded, eerr := s.expandShortURL(ctx, cli, rawURL); eerr == nil && expanded != "" {
			targetURL, expandedStartSec = expanded, parseStartTimeSeconds(expanded)
			if eu, perr := url.Parse(expanded); perr == nil {
				u, host = eu, strings.ToLower(eu.Hostname())
			}
		}
	}
	canon := CanonicalizeURL(targetURL)
	if canon != normOrig {
		if cached, ok := s.cacheGet(canon, popts.Deep); ok {
			s.cachePut(normOrig, cached, popts.Deep)
			applyBilibiliTimestampFocus(cached, expandedStartSec)
			return cached, nil
		}
	}
	var res *Result
	if spec := matchPlatform(host, u.Path); spec != nil {
		if _, dis := st.disabledPlatforms[spec.name]; !dis {
			if spec.sidecar {
				res, err = s.extractViaSidecarOrFallback(ctx, cli, spec.name, u, targetURL, popts.Deep, st)
			} else {
				res, err = spec.extract(s, ctx, cli, u, targetURL, popts.Deep, st.opts)
			}
		} else {
			res, err = s.extractGenericHTML(ctx, cli, targetURL, popts.Deep)
		}
	} else {
		res, err = s.extractGenericHTML(ctx, cli, targetURL, popts.Deep)
	}
	if err != nil || res == nil {
		return nil, cmp.Or(err, ErrEmptyContent)
	}
	res.OriginalURL, res.CanonicalURL, res.FetchedAt = rawURL, cmp.Or(res.CanonicalURL, canon), time.Now()
	s.cachePut(normOrig, res, popts.Deep)
	if res.CanonicalURL != normOrig {
		s.cachePut(res.CanonicalURL, res, popts.Deep)
	}
	if expandedStartSec > 0 && parseStartTimeSeconds(rawURL) == 0 {
		cp := cloneResult(res)
		applyBilibiliTimestampFocus(cp, expandedStartSec)
		return cp, nil
	}
	return res, nil
}

func (s *Service) expandShortURL(ctx context.Context, cli *http.Client, rawURL string) (string, error) {
	if u, err := url.Parse(rawURL); err == nil {
		if h := strings.ToLower(u.Hostname()); h == "b23.tv" || h == "bili2233.cn" {
			if bvid := bvidRe.FindString(u.Path); bvid != "" {
				keep := url.Values{}
				for _, k := range []string{"p", "t"} {
					if v := u.Query().Get(k); v != "" {
						keep.Set(k, v)
					}
				}
				return "https://www.bilibili.com/video/" + bvid + prefixed("?", keep.Encode()), nil
			}
		}
	}
	expandCli := &http.Client{
		Transport: cli.Transport, Timeout: cli.Timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 6 {
				return errors.New("netutil: too many redirects")
			}
			if err := netutil.ValidateURL(req.URL.String()); err != nil {
				return err
			}
			if _, ok := shortenerHosts[strings.ToLower(req.URL.Hostname())]; !ok {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	ua := defaultBrowserUA
	if u, err := url.Parse(rawURL); err == nil {
		if _, mob := mobileShortenerHosts[strings.ToLower(u.Hostname())]; mob {
			ua = defaultMobileUA
		}
	}
	req.Header.Set("User-Agent", ua)
	resp, err := expandCli.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	finalURL := resp.Request.URL.String()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		if loc := strings.TrimSpace(resp.Header.Get("Location")); loc != "" {
			if nextU, perr := resp.Request.URL.Parse(loc); perr == nil {
				finalURL = nextU.String()
			}
		}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if err := netutil.ValidateURL(finalURL); err != nil {
		return "", err
	}
	return finalURL, nil
}

// --- URL extraction, filtering & canonicalization ---

var (
	rawURLRe             = regexp.MustCompile(`https?://[^\s<>"'\x00-\x1f\p{Han}\p{Hiragana}\p{Katakana}\p{Hangul}]+`)
	bareShortLinkRe      = regexp.MustCompile(`(?:^|[^0-9A-Za-z./:@])((?:v\.douyin\.com|xhslink\.com|xhslink\.cn|v\.kuaishou\.com|b23\.tv|t\.cn|163cn\.tv)/[0-9A-Za-z._~/?#=&%-]+)`)
	bareBVRe             = regexp.MustCompile(`(?:^|[^0-9A-Za-z/])(BV1[0-9A-Za-z]{9})(?:$|[^0-9A-Za-z])`)
	bareAVRe             = regexp.MustCompile(`(?i)(?:^|[^0-9A-Za-z/])av(\d{5,12})(?:$|[^0-9A-Za-z])`)
	bvidRe               = regexp.MustCompile(`BV[0-9A-Za-z]{10}`)
	avidRe               = regexp.MustCompile(`(?i)/(?:video/)?av(\d+)`)
	arxivIDRe            = regexp.MustCompile(`(\d{4}\.\d{4,5})(v\d+)?`)
	biliTSLineRe         = regexp.MustCompile(`\[(\d{1,2}):(\d{2})(?::(\d{2}))?\]`)
	biliHMSTimeRe        = regexp.MustCompile(`(?i)^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s?)?$`)
	builtInIgnoreHosts   = wordSet("gchat.qpic.cn multimedia.nt.qq.com.cn c2cpicdw.qpic.cn p.qpic.cn qlogo.cn q1.qlogo.cn q2.qlogo.cn q4.qlogo.cn thirdqq.qlogo.cn vip.qq.com zb.vip.qq.com club.vip.qq.com gxh.vip.qq.com qun.qq.com ti.qq.com qm.qq.com jq.qq.com im.qq.com i0.hdslb.com i1.hdslb.com i2.hdslb.com mmbiz.qpic.cn wx.qlogo.cn pbs.twimg.com avatars.githubusercontent.com")
	staticFileExts       = wordSet(".jpg .jpeg .png .gif .webp .bmp .ico .svg .avif .mp4 .mov .webm .mkv .avi .flv .m3u8 .mp3 .wav .ogg .flac .amr .silk .m4a .zip .rar .7z .tar .gz .xz .bz2 .apk .exe .msi .dmg .deb .rpm .iso .css .js .woff .woff2 .ttf")
	shortenerHosts       = wordSet("b23.tv bili2233.cn t.co t.cn bit.ly tinyurl.com u.nu is.gd youtu.be dwz.cn 163cn.tv xhslink.com xhslink.cn v.douyin.com v.kuaishou.com")
	mobileShortenerHosts = wordSet("v.douyin.com xhslink.com xhslink.cn v.kuaishou.com")
	trackingQueryParams  = wordSet("spm_id_from vd_source buvid is_story_h5 mid p_id plat_id share_from share_medium share_plat share_session_id share_source share_tag spmid timestamp unique_k up_id bbid ts fbclid gclid si s feature from isappinstalled chksm mpshare scene srcid sharer_shareinfo sharer_shareinfo_first poc_token xsec_token xsec_source")
)

func wordSet(s string) map[string]struct{} { return normSet(strings.Fields(s)) }

func normSet(list []string) map[string]struct{} {
	m := make(map[string]struct{}, len(list))
	for _, s := range list {
		if v := strings.ToLower(strings.TrimSpace(s)); v != "" {
			m[v] = struct{}{}
		}
	}
	return m
}

func isIgnoredHost(host string, extra map[string]struct{}) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if _, ok := builtInIgnoreHosts[h]; ok || h == "" {
		return true
	}
	for dom := range extra {
		if h == dom || strings.HasSuffix(h, "."+dom) {
			return true
		}
	}
	return false
}

// ExtractURLs extracts bounded, deduplicated, parsable URLs from msg (cards + text + bare short/BV/AV IDs).
func ExtractURLs(msg *model.Message, maxURLs int, ignoreDomains, allowHosts []string) []ExtractedLink {
	if msg == nil {
		return nil
	}
	maxURLs = cmp.Or(max(maxURLs, 0), 2)
	extraIgn, allowSet, seen := normSet(ignoreDomains), normSet(allowHosts), make(map[string]struct{})
	var out []ExtractedLink
	add := func(raw string, fromCard bool) {
		cleaned := trimURLTrailingPunct(strings.TrimSpace(raw))
		if len(out) >= maxURLs || cleaned == "" || !isCandidateParsableURL(cleaned, extraIgn, allowSet) {
			return
		}
		if canon := CanonicalizeURL(cleaned); true {
			if _, dup := seen[canon]; !dup {
				seen[canon] = struct{}{}
				out = append(out, ExtractedLink{URL: cleaned, FromCard: fromCard})
			}
		}
	}
	for _, p := range msg.Parts {
		if p.Kind == model.PartCard && strings.TrimSpace(p.URL) != "" {
			add(p.URL, true)
		}
	}
	for _, p := range msg.Parts {
		if p.Kind != model.PartText || strings.TrimSpace(p.Text) == "" {
			continue
		}
		for _, m := range rawURLRe.FindAllString(p.Text, -1) {
			add(m, false)
		}
		for _, sp := range []struct {
			re  *regexp.Regexp
			pfx string
		}{{bareShortLinkRe, "https://"}, {bareBVRe, "https://www.bilibili.com/video/"}, {bareAVRe, "https://www.bilibili.com/video/av"}} {
			for _, sub := range sp.re.FindAllStringSubmatch(p.Text, -1) {
				if len(sub) >= 2 && len(out) < maxURLs {
					add(sp.pfx+sub[1], false)
				}
			}
		}
	}
	return out
}

func trimURLTrailingPunct(u string) string {
	for len(u) > 0 {
		switch u[len(u)-1] {
		case '.', ',', ';', ':', '!', '?', '"', '\'', '>', ']', '}':
			u = u[:len(u)-1]
		case ')':
			if strings.Count(u, "(") >= strings.Count(u, ")") {
				return u
			}
			u = u[:len(u)-1]
		default:
			return u
		}
	}
	return u
}

func isCandidateParsableURL(raw string, extraIgn, allowSet map[string]struct{}) bool {
	u, err := url.Parse(raw)
	if err != nil || netutil.ValidateURL(raw) != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if _, ok := allowSet[host]; !ok {
		if host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
			return false
		}
		if addr, err := netip.ParseAddr(host); err == nil && netutil.IsBlockedAddr(addr) {
			return false
		}
	}
	_, badExt := staticFileExts[strings.ToLower(path.Ext(u.Path))]
	return !isIgnoredHost(host, extraIgn) && !badExt && (strings.Trim(u.Path, "/") != "" || strings.TrimSpace(u.RawQuery) != "")
}

// CanonicalizeURL normalizes scheme/host and strips tracking query parameters for caching & dedup.
func CanonicalizeURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return strings.TrimSpace(raw)
	}
	u.Scheme, u.Host, u.Fragment = strings.ToLower(u.Scheme), strings.ToLower(u.Host), ""
	host := u.Hostname()
	if strings.Contains(host, "bilibili.com") {
		id := bvidRe.FindString(u.Path)
		if id == "" {
			if m := avidRe.FindStringSubmatch(u.Path); len(m) >= 2 {
				id = "av" + m[1]
			}
		}
		if id != "" {
			canon := "https://www.bilibili.com/video/" + id
			if p, err := strconv.Atoi(strings.TrimSpace(u.Query().Get("p"))); err == nil && p > 1 {
				canon += fmt.Sprintf("?p=%d", p)
			}
			return canon
		}
	}
	if strings.Contains(host, "arxiv.org") {
		if m := arxivIDRe.FindStringSubmatch(u.Path); len(m) >= 2 {
			return "https://arxiv.org/abs/" + m[1]
		}
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			kl := strings.ToLower(k)
			_, drop := trackingQueryParams[kl]
			if strings.HasPrefix(kl, "utm_") || (drop && !(kl == "mid" && strings.Contains(host, "weixin.qq.com"))) {
				q.Del(k)
			}
		}
		u.RawQuery = q.Encode()
	}
	if u.Path != "/" {
		u.Path = strings.TrimRight(u.Path, "/")
	}
	return u.String()
}

func parseStartTimeSeconds(rawURL string) int {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return 0
	}
	q := u.Query()
	if t := strings.TrimSpace(q.Get("t")); t != "" {
		if f, err := strconv.ParseFloat(t, 64); err == nil && f > 0 {
			return int(f)
		}
		if m := biliHMSTimeRe.FindStringSubmatch(t); len(m) == 4 && cmp.Or(m[1], m[2], m[3]) != "" {
			h, _ := strconv.Atoi(m[1])
			mn, _ := strconv.Atoi(m[2])
			sc, _ := strconv.Atoi(m[3])
			return h*3600 + mn*60 + sc
		}
	}
	if ms, err := strconv.Atoi(strings.TrimSpace(q.Get("start_progress"))); err == nil && ms >= 1000 {
		return ms / 1000
	}
	return 0
}

func applyBilibiliTimestampFocus(res *Result, startSec int) {
	if res == nil || res.Platform != "bilibili" || startSec <= 0 {
		return
	}
	tsTag, excerpt := formatDuration(startSec), ""
	if idx := strings.Index(res.RawText, "\nSubtitles"); idx >= 0 {
		lo, hi, closest, closestDiff := max(startSec-20, 0), startSec+90, "", 1<<30
		var matched []string
		for line := range strings.SplitSeq(res.RawText[idx:], "\n") {
			m := biliTSLineRe.FindStringSubmatch(line)
			if len(m) < 3 {
				continue
			}
			a, _ := strconv.Atoi(m[1])
			b, _ := strconv.Atoi(m[2])
			sec := a*60 + b
			if m[3] != "" {
				c, _ := strconv.Atoi(m[3])
				sec = a*3600 + b*60 + c
			}
			if diff := max(sec-startSec, startSec-sec); diff < closestDiff {
				closestDiff, closest = diff, strings.TrimSpace(line)
			}
			if sec >= lo && sec <= hi {
				matched = append(matched, strings.TrimSpace(line))
			}
		}
		if len(matched) > 0 {
			excerpt = strings.Join(matched, " ")
		} else if closest != "" && closestDiff <= 180 {
			excerpt = closest
		}
	}
	if excerpt != "" {
		res.Summary = joinNonEmpty(" | ", fmt.Sprintf("[空降定位 %s] %s", tsTag, util.ClipRunes(excerpt, 240)), res.Summary)
		res.RawText = fmt.Sprintf("Requested Timestamp Focus (%s):\n  %s\n\n%s", tsTag, util.ClipRunes(excerpt, 900), res.RawText)
	} else if note := fmt.Sprintf("[空降定位 %s]", tsTag); res.Summary != "" && !strings.Contains(res.Summary, note) {
		res.Summary = note + " " + res.Summary
	}
}
