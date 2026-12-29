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
	"unicode/utf8"

	"github.com/hashicorp/golang-lru/v2/simplelru"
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

type ParseOptions struct {
	Deep        bool
	CardTitle   string
	CardSummary string
}
type ExtractedLink struct {
	URL         string
	FromCard    bool
	CardTitle   string
	CardSummary string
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

func pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}
func hasKey[K comparable, V any](m map[K]V, k K) bool { _, ok := m[k]; return ok }
func atoi(s string) int                               { n, _ := strconv.Atoi(strings.TrimSpace(s)); return n }
func prefixed(pfx, val string) string                 { return pick(val == "", "", pfx+val) }
func joinNonEmpty(sep string, parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return strings.TrimSpace(s) == "" }), sep)
}
func markSeen(seen map[string]struct{}, k string) bool {
	if _, dup := seen[k]; dup {
		return false
	}
	seen[k] = struct{}{}
	return true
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
	cp.Images = slices.Clone(r.Images)
	for i := range cp.Images {
		cp.Images[i].Headers = maps.Clone(cp.Images[i].Headers)
	}
	return &cp
}

var (
	groupAuthorPfx = map[string]string{"bilibili": "UP: ", "weixin": "公众号: "}
	previewMDHead  = regexp.MustCompile(`(?m)^\s*#{1,6}\s+`)
	previewMDQuote = regexp.MustCompile(`(?m)^\s*>\s*`)
	previewMDBold  = regexp.MustCompile(`\*\*([^*\n]+?)\*\*`)
	previewMDCode  = regexp.MustCompile("`([^`\n]+?)`")
)

func cleanPreviewMarkdown(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = previewMDHead.ReplaceAllString(s, "")
	s = previewMDQuote.ReplaceAllString(s, "")
	s = previewMDBold.ReplaceAllString(s, "$1")
	s = previewMDCode.ReplaceAllString(s, "$1")
	// Also collapse inline "# Heading" / "## Heading" / "> Quote" that extractors flattened onto one line.
	s = strings.ReplaceAll(s, " ## ", " · ")
	s = strings.ReplaceAll(s, " ### ", " · ")
	s = strings.ReplaceAll(s, " > ", " · ")
	return strings.TrimSpace(s)
}

// CompactForContext formats a bounded plain-text summary for L0 persistence, FTS5, and LLM context.
func (r *Result) CompactForContext(maxRunes int) string {
	if r == nil {
		return ""
	}
	head := joinNonEmpty(" | ", r.Title, prefixed(pick(r.Platform == "bilibili", "UP: ", "作者: "), r.Author), r.Stats, r.PublishedAt)
	if r.Platform != "" && r.Platform != "generic" {
		head = "[" + r.Platform + "] " + head
	}
	out := joinNonEmpty("\n", head, prefixed("官方提示: ", r.ArgueMsg),
		cmp.Or(prefixed("AI总结: ", r.AISummary), prefixed(pick(head != "", "摘要: ", ""), strings.TrimSpace(r.Summary))))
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
	badge, _ := platformThemeOf(r.Platform)
	tag := "【" + strings.TrimSuffix(badge, "音乐") + "】"
	if r.Platform == "twitter" {
		head, meta := strings.TrimSpace(tag+" "+cmp.Or(r.Author, r.Title)), r.Stats
		if r.Title != "" && !strings.HasSuffix(r.Title, " 的推文") {
			head, meta = tag+" "+util.ClipRunes(r.Title, 90), joinNonEmpty(" | ", r.Author, r.Stats)
		}
		return joinNonEmpty("\n", head, meta, util.ClipRunes(r.Summary, 220))
	}
	head := strings.TrimSpace(tag + " " + util.ClipRunes(r.Title, 90))
	meta := joinNonEmpty(" | ", prefixed(groupAuthorPfx[r.Platform], r.Author), r.Stats, pick(r.Platform == "github", "", r.PublishedAt))
	if r.Platform != "bilibili" {
		sum := r.Summary
		if r.Platform == "github" || r.Platform == "huggingface" {
			sum = cleanPreviewMarkdown(sum)
		}
		out := joinNonEmpty("\n", head, meta, util.ClipRunes(sum, 200))
		if r.Platform == "xiaoheihe" && r.TopComments != "" {
			if first, _, _ := strings.Cut(r.TopComments, "\n"); first != "" {
				return joinNonEmpty("\n", out, util.ClipRunes(first, 110))
			}
		}
		return out
	}
	out := joinNonEmpty("\n", head, meta, prefixed("提示: ", util.ClipRunes(r.ArgueMsg, 120)),
		cmp.Or(prefixed("要点: ", util.ClipRunes(r.AISummary, 200)), util.ClipRunes(r.Summary, 200)))
	if r.PinnedComment != "" && !strings.Contains(out, "UP置顶:") {
		return joinNonEmpty("\n", out, "UP置顶: "+util.ClipRunes(r.PinnedComment, 110))
	}
	if first, _, _ := strings.Cut(r.TopComments, "\n"); first != "" && r.AISummary != "" {
		return joinNonEmpty("\n", out, util.ClipRunes(first, 110))
	}
	return out
}

// FormatForReadSource returns the detailed text view used by the read_source agent tool.
func (r *Result) FormatForReadSource() string {
	if r == nil {
		return ""
	}
	if s := strings.TrimSpace(r.RawText); s != "" {
		return s
	}
	return joinNonEmpty("\n", prefixed("Platform: ", r.Platform), prefixed("URL: ", r.CanonicalURL),
		prefixed("Title: ", r.Title), prefixed("Author: ", r.Author), prefixed("Published: ", r.PublishedAt),
		prefixed("Stats: ", r.Stats), prefixed("Summary:\n", r.Summary), prefixed("\n", r.Extra))
}

// --- Declarative Platform Registry ---

type platformSpec struct {
	name, badge, accent string
	sidecar             bool
	match               func(h, p, q string) bool
}

var platformSpecs = []platformSpec{
	{"bilibili", "B站", "#FB7299", true, func(h, p, _ string) bool {
		return util.ContainsAny(h, "b23.tv", "bili2233.cn") || h == "t.bilibili.com" || (h == "live.bilibili.com" && biliLiveRe.MatchString(p)) ||
			(hostDomain(h, "bilibili.com") && (util.ContainsAny(strings.ToLower(p), "/video/", "/opus/", "/dynamic/", "/read/cv", "/bangumi/play/", "/festival/") || bvidRe.MatchString(p) || avidRe.MatchString(p)))
	}},
	{"douyin", "抖音", "#161823", true, func(h, p, q string) bool {
		return h == "v.douyin.com" || (hostDomain(h, "douyin.com", "iesdouyin.com") && (util.ContainsAny(p, "/video", "/note", "/slides/", "/user", "/discover") || strings.Contains(q, "modal_id=")))
	}},
	{"xiaohongshu", "小红书", "#FF2442", true, func(h, p, _ string) bool {
		return h == "xhslink.com" || h == "xhslink.cn" || (hostDomain(h, "xiaohongshu.com") && xhsNoteIDRe.MatchString(p))
	}},
	{"weibo", "微博", "#FF8200", true, func(h, p, _ string) bool {
		return hostDomain(h, "weibo.com", "weibo.cn") && (weiboPathRe.MatchString(p) || strings.HasPrefix(p, "/tv/show/") || (h == "video.weibo.com" && strings.HasPrefix(p, "/show")))
	}},
	{"kuaishou", "快手", "#FF4906", true, func(h, p, _ string) bool {
		return h == "v.kuaishou.com" || (hostDomain(h, "kuaishou.com", "chenzhongtech.com") && util.ContainsAny(p, "/short-video/", "photo", "/f/"))
	}},
	{"netease", "网易云音乐", "#C20C0C", true, func(h, p, _ string) bool {
		return strings.TrimPrefix(h, "y.") == "music.163.com" && util.ContainsAny(p, "/song", "/m/song")
	}},
	{"twitter", "X", "#0F1419", true, func(h, p, _ string) bool {
		return hostDomain(h, "x.com", "twitter.com", "fxtwitter.com", "vxtwitter.com", "fixupx.com") && tweetPathRe.MatchString(p)
	}},
	{"youtube", "YouTube", "#FF0000", true, func(h, p, _ string) bool {
		lp := strings.ToLower(p)
		return (h == "youtu.be" && strings.Trim(p, "/") != "") ||
			(hostDomain(h, "youtube.com") && (strings.HasPrefix(lp, "/watch") || strings.HasPrefix(lp, "/shorts/") || strings.HasPrefix(lp, "/live/") || strings.HasPrefix(lp, "/embed/")))
	}},
	{"tiktok", "TikTok", "#111827", true, func(h, p, _ string) bool {
		return hostDomain(h, "tiktok.com") && (h == "vm.tiktok.com" || h == "vt.tiktok.com" || util.ContainsAny(strings.ToLower(p), "/video/", "/photo/", "/t/"))
	}},
	{"github", "GitHub", "#24292F", false, func(h, p, _ string) bool {
		parts := splitPathParts(p)
		return strings.TrimPrefix(h, "www.") == "github.com" && len(parts) >= 2 && !hasKey(githubSkipSet, strings.ToLower(parts[0]))
	}},
	{"arxiv", "arXiv", "#B31B1B", false, func(h, p, _ string) bool { return hostDomain(h, "arxiv.org") && arxivIDRe.MatchString(p) }},
	{"huggingface", "HuggingFace", "#D97706", false, func(h, p, _ string) bool {
		return (strings.TrimPrefix(h, "www.") == "huggingface.co" || strings.TrimPrefix(h, "www.") == "hf-mirror.com") && len(splitPathParts(p)) >= 2
	}},
	{"weixin", "公众号", "#07C160", false, func(h, _, _ string) bool { return h == "mp.weixin.qq.com" }},
	{"steam", "Steam", "#1B2838", false, func(h, p, _ string) bool {
		return strings.TrimPrefix(h, "www.") == "store.steampowered.com" && steamAppPathRe.MatchString(p)
	}},
	{"dianping", "大众点评", "#FF6633", false, func(h, p, _ string) bool {
		lp := strings.ToLower(p)
		return h == "dpurl.cn" ||
			(hostDomain(h, "dianping.com") && (strings.HasPrefix(lp, "/shop/") || strings.HasPrefix(lp, "/shopshare/") || strings.HasPrefix(lp, "/cube/evoke/"))) ||
			(hostDomain(h, "meituan.com") && (strings.HasPrefix(lp, "/i/poi/") || strings.HasPrefix(lp, "/meishi/poi/")))
	}},
	{"xiaoheihe", "小黑盒", "#18181B", false, func(h, p, q string) bool {
		lp := strings.ToLower(p)
		return (h == "api.xiaoheihe.cn" && (strings.HasPrefix(lp, "/s/") || strings.Contains(lp, "/web/share") || strings.Contains(strings.ToLower(q), "link_id="))) ||
			(hostDomain(h, "xiaoheihe.cn") && (strings.Contains(lp, "/app/bbs/link/") || strings.Contains(lp, "/bbs/post_share") || strings.HasPrefix(lp, "/a/")))
	}},
	{"amap", "高德地图", "#0091FF", true, func(h, _, _ string) bool {
		return hostDomain(h, "surl.amap.com", "uri.amap.com", "ditu.amap.com")
	}},
	{"google_maps", "Google Maps", "#34A853", true, func(h, p, _ string) bool {
		return h == "maps.app.goo.gl" || (hostDomain(h, "google.com") && strings.HasPrefix(strings.ToLower(p), "/maps"))
	}},
	{"travel_guide", "旅行攻略", "#0EA5E9", true, func(h, _, _ string) bool {
		return hostDomain(h, "mafengwo.cn", "ctrip.com", "trip.com", "dianping.com", "tabelog.com", "booking.com", "agoda.com")
	}},
}

func platformThemeOf(name string) (string, string) {
	name = strings.ToLower(strings.TrimSpace(name))
	if i := slices.IndexFunc(platformSpecs, func(s platformSpec) bool { return s.name == name }); i >= 0 {
		return platformSpecs[i].badge, platformSpecs[i].accent
	}
	return "网页", "#2563EB"
}

func hostDomain(host string, domains ...string) bool {
	return slices.ContainsFunc(domains, func(d string) bool { return host == d || strings.HasSuffix(host, "."+d) })
}

// --- Service & Caching ---

type cacheEntry struct {
	res       *Result
	deep      bool
	expiresAt time.Time
}

// ttlLRU is a goroutine-free bounded LRU with lazy per-entry TTL expiration (avoiding expirable.NewLRU's immortal goroutine leak).
type ttlLRU struct {
	mu  sync.Mutex
	ttl time.Duration
	lru *simplelru.LRU[string, cacheEntry]
}

func newTTLLRU(size int, ttl time.Duration) *ttlLRU {
	l, _ := simplelru.NewLRU[string, cacheEntry](max(size, 1), nil)
	return &ttlLRU{ttl: ttl, lru: l}
}

func (c *ttlLRU) Get(key string) (cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.lru.Get(key)
	if !ok {
		return cacheEntry{}, false
	}
	if !ent.expiresAt.IsZero() && time.Now().After(ent.expiresAt) {
		c.lru.Remove(key)
		return cacheEntry{}, false
	}
	return ent, true
}

func (c *ttlLRU) PutIfBetter(key string, res *Result, deep bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if prev, ok := c.lru.Peek(key); ok && (prev.expiresAt.IsZero() || now.Before(prev.expiresAt)) && prev.deep && !deep {
		return
	}
	var exp time.Time
	if c.ttl > 0 {
		exp = now.Add(c.ttl)
	}
	c.lru.Add(key, cacheEntry{res: cloneResult(res), deep: deep, expiresAt: exp})
}

type svcState struct {
	opts                                   Options
	fastClient, deepClient, overseasClient *http.Client
	cache                                  *ttlLRU
}
type SteamLookupFunc func(ctx context.Context, appID int64) (*Result, error)

type Service struct {
	st            atomic.Pointer[svcState]
	sidecarClient *http.Client
	endpoints     sync.Map
	sf            singleflight.Group
	blockedMu     sync.Mutex
	blockedCache  *simplelru.LRU[string, time.Time]
	steamLookup   atomic.Pointer[SteamLookupFunc]
	webFetch      atomic.Pointer[WebFetchFunc]
	amapPOILookup atomic.Pointer[AMapPOILookupFunc]
}

// SetSteamLookup attaches an optional Steam store lookup provider for enriching store.steampowered.com/app/<id> URLs.
func (s *Service) SetSteamLookup(fn SteamLookupFunc) {
	if s == nil {
		return
	}
	if fn == nil {
		s.steamLookup.Store(nil)
		return
	}
	s.steamLookup.Store(&fn)
}

func (s *Service) extractSteam(ctx context.Context, cli *http.Client, targetURL string, u *url.URL, deep bool) (*Result, error) {
	if m := steamAppPathRe.FindStringSubmatch(u.Path); len(m) == 2 {
		if appID, err := strconv.ParseInt(m[1], 10, 64); err == nil && appID > 0 {
			if fnPtr := s.steamLookup.Load(); fnPtr != nil && *fnPtr != nil {
				if res, lerr := (*fnPtr)(ctx, appID); lerr == nil && res != nil {
					res.Platform = "steam"
					res.CanonicalURL = fmt.Sprintf("https://store.steampowered.com/app/%d/", appID)
					return res, nil
				}
			}
		}
	}
	res, err := s.extractGenericHTML(ctx, cli, targetURL, deep)
	if err == nil && res != nil {
		res.Platform = "steam"
	}
	return res, err
}

var defaultEndpoints = map[string]string{
	"github": "https://api.github.com", "arxiv": "https://export.arxiv.org", "arxivPDF": "https://arxiv.org",
	"hfMirror": "https://hf-mirror.com", "hfOrigin": "https://huggingface.co", "twitter": "https://api.fxtwitter.com",
	"dianping": "https://m.dianping.com",
}

func NewService(opts Options) *Service {
	bc, _ := simplelru.NewLRU[string, time.Time](256, nil)
	s := &Service{
		sidecarClient: &http.Client{Timeout: 95 * time.Second, Transport: &http.Transport{MaxIdleConns: 16, MaxIdleConnsPerHost: 8, IdleConnTimeout: 60 * time.Second}},
		blockedCache:  bc,
	}
	s.UpdateOptions(opts)
	return s
}

func (s *Service) isRecentlyBlocked(key string) bool {
	if key == "" || s.blockedCache == nil {
		return false
	}
	s.blockedMu.Lock()
	defer s.blockedMu.Unlock()
	exp, ok := s.blockedCache.Get(key)
	if !ok {
		return false
	}
	if time.Now().After(exp) {
		s.blockedCache.Remove(key)
		return false
	}
	return true
}

func (s *Service) markBlocked(keys ...string) {
	if s.blockedCache == nil {
		return
	}
	exp := time.Now().Add(90 * time.Second)
	s.blockedMu.Lock()
	defer s.blockedMu.Unlock()
	for _, k := range keys {
		if k != "" {
			s.blockedCache.Add(k, exp)
		}
	}
}
func (s *Service) SetEndpointForTest(name, baseURL string) {
	s.endpoints.Store(name, strings.TrimRight(strings.TrimSpace(baseURL), "/"))
}
func (s *Service) endpoint(name string) string {
	if v, ok := s.endpoints.Load(name); ok {
		return v.(string)
	}
	return defaultEndpoints[name]
}
func effectiveTimeout(base time.Duration, deep bool) time.Duration {
	t := cmp.Or(max(base, 0), 12*time.Second)
	return pick(deep, max(t*2, 25*time.Second), t)
}

// UpdateOptions hot-reloads HTTP client allowlists, tokens, sidecar URL, timeouts, and ignored domains.
func (s *Service) UpdateOptions(opts Options) {
	opts.Timeout, opts.CacheTTL, opts.MaxCacheEntries = cmp.Or(max(opts.Timeout, 0), 12*time.Second), cmp.Or(max(opts.CacheTTL, 0), 20*time.Minute), cmp.Or(max(opts.MaxCacheEntries, 0), 256)
	if len(opts.PlatformCookies) > 0 {
		ck := make(map[string]string, len(opts.PlatformCookies))
		for k, v := range opts.PlatformCookies {
			if kl, vt := strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v); kl != "" && vt != "" {
				ck[kl] = vt
			}
		}
		opts.PlatformCookies = ck
	}
	prev := s.st.Load()
	sameHTTP := prev != nil &&
		prev.opts.Timeout == opts.Timeout &&
		strings.TrimSpace(prev.opts.ProxyURL) == strings.TrimSpace(opts.ProxyURL) &&
		slices.Equal(prev.opts.AllowHosts, opts.AllowHosts)
	ns := &svcState{opts: opts}
	if sameHTTP {
		ns.fastClient, ns.deepClient, ns.overseasClient = prev.fastClient, prev.deepClient, prev.overseasClient
	} else {
		p := strings.TrimSpace(opts.ProxyURL)
		ns.fastClient = netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: opts.Timeout, AllowHosts: opts.AllowHosts, OverseasProxyURL: p, RateLimitPerSec: 6, RateBurst: 12})
		ns.deepClient = netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: effectiveTimeout(opts.Timeout, true), AllowHosts: opts.AllowHosts, OverseasProxyURL: p})
		if p != "" {
			ns.overseasClient = netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: opts.Timeout, AllowHosts: opts.AllowHosts, ProxyURL: p, RateLimitPerSec: 6, RateBurst: 12})
		}
	}
	if prev != nil && prev.cache != nil && prev.opts.CacheTTL == opts.CacheTTL && prev.opts.MaxCacheEntries == opts.MaxCacheEntries {
		ns.cache = prev.cache
	} else {
		ns.cache = newTTLLRU(opts.MaxCacheEntries, opts.CacheTTL)
	}
	s.st.Store(ns)
	s.SetEndpointForTest("twitter", cmp.Or(strings.TrimSpace(opts.TwitterAPIBase), defaultEndpoints["twitter"]))
}

func (s *Service) snapshotConfig() (Options, *http.Client, *http.Client, []string) {
	st := s.st.Load()
	return st.opts, st.fastClient, st.deepClient, st.opts.IgnoreDomains
}
func (s *Service) cacheGet(key string, needDeep bool) (*Result, bool) {
	if ent, ok := s.st.Load().cache.Get(key); ok && ent.res != nil && (!needDeep || ent.deep) {
		return cloneResult(ent.res), true
	}
	return nil, false
}
func (s *Service) cachePut(res *Result, deep bool, keys ...string) {
	if res == nil {
		return
	}
	c := s.st.Load().cache
	for _, key := range keys {
		if key != "" {
			c.PutIfBetter(key, res, deep)
		}
	}
}
func (s *Service) CacheDeepResult(res *Result) {
	if res != nil {
		s.cachePut(res, true, res.CanonicalURL, CanonicalizeURL(res.OriginalURL))
	}
}

func isNonMediaPayload(kind MediaKind, ct string, data []byte) bool {
	lowCT := strings.ToLower(strings.TrimSpace(strings.Split(ct, ";")[0]))
	if kind == MediaImage {
		return strings.HasPrefix(lowCT, "text/html") || strings.HasPrefix(lowCT, "application/xhtml")
	}
	if util.ContainsAny(lowCT, "text/html", "text/xml", "application/xhtml", "application/json", "application/xml", "mpegurl", "dash+xml") {
		return true
	}
	head := strings.ToLower(strings.TrimSpace(string(data[:min(len(data), 512)])))
	return strings.HasPrefix(head, "#extm3u") || strings.HasPrefix(head, "<!doctype") ||
		strings.HasPrefix(head, "<html") || strings.HasPrefix(head, "<?xml") ||
		strings.HasPrefix(head, "<mpd") || strings.HasPrefix(head, `{"`)
}

// FetchMedia downloads a MediaAsset with SSRF protection, Content-Length check, and strict maxBytes cap.
func (s *Service) FetchMedia(ctx context.Context, asset MediaAsset, maxBytes int64) ([]byte, error) {
	rawURL := strings.TrimSpace(asset.URL)
	if rawURL == "" {
		return nil, ErrEmptyContent
	}
	maxBytes = min(cmp.Or(max(maxBytes, 0), int64(20<<20)), int64(50<<20))
	st := s.st.Load()
	canSidecar := (asset.Kind == MediaVideo || asset.Kind == MediaAudio) && strings.TrimSpace(st.opts.SidecarURL) != ""
	scReq := sidecarMediaReq{Kind: string(asset.Kind), URL: rawURL, MaxBytes: maxBytes, Headers: asset.Headers}
	wantsSidecar := false
	for k, v := range asset.Headers {
		if strings.EqualFold(strings.TrimSpace(k), "x-sidecar-fetch") && strings.TrimSpace(v) == "1" {
			wantsSidecar = true
			break
		}
	}
	if canSidecar && (wantsSidecar || util.ContainsAny(strings.ToLower(rawURL), ".m3u8", ".mpd")) {
		data, _, err := s.fetchSidecarMedia(ctx, scReq)
		return data, err
	}
	cli := st.deepClient
	if u, err := url.Parse(rawURL); err == nil && netutil.IsOverseasHost(u.Hostname()) {
		cli = cmp.Or(st.overseasClient, cli)
	}
	hdrs := map[string]string{"User-Agent": defaultBrowserUA}
	for k, v := range asset.Headers {
		if strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" && !strings.EqualFold(strings.TrimSpace(k), "x-sidecar-fetch") {
			hdrs[k] = v
		}
	}
	data, ct, code, err := netutil.FetchLimited(ctx, &http.Client{Transport: cli.Transport, Timeout: 45 * time.Second, CheckRedirect: cli.CheckRedirect}, rawURL, maxBytes, hdrs)
	if errors.Is(err, netutil.ErrResponseTooLarge) {
		return nil, ErrVideoTooLarge
	}
	if err == nil && (code < 200 || code >= 300) {
		err = fmt.Errorf("media HTTP %d", code)
	}
	if err == nil && isNonMediaPayload(asset.Kind, ct, data) {
		err = fmt.Errorf("non-media response (%s)", cmp.Or(ct, "invalid body"))
	}
	if err != nil && canSidecar {
		if sdata, _, serr := s.fetchSidecarMedia(ctx, scReq); serr == nil {
			return sdata, nil
		} else if errors.Is(serr, ErrVideoTooLarge) {
			return nil, ErrVideoTooLarge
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
	logger := s.st.Load().opts.Logger
	results := make([]*Result, len(links))
	var wg sync.WaitGroup
	for i, lk := range links {
		wg.Go(func() {
			if res, err := s.Parse(ctx, lk.URL, ParseOptions{CardTitle: lk.CardTitle, CardSummary: lk.CardSummary}); err == nil {
				results[i] = res
			} else if logger != nil && ctx.Err() == nil {
				host := ""
				if u, perr := url.Parse(lk.URL); perr == nil {
					host = u.Hostname()
				}
				if errors.Is(err, ErrBlockedBySite) || errors.Is(err, ErrUnsupportedContent) || errors.Is(err, ErrEmptyContent) {
					logger.Debug("link parse skipped", "host", host, "err", err)
				} else {
					logger.Warn("link parse failed", "host", host, "err", err)
				}
			}
		})
	}
	wg.Wait()
	out, seen := make([]*Result, 0, len(results)), make(map[string]struct{}, len(results))
	for _, r := range results {
		if r != nil && markSeen(seen, cmp.Or(r.CanonicalURL, r.OriginalURL)) {
			out = append(out, r)
		}
	}
	return out
}

func (s *Service) ParseRawURLs(ctx context.Context, rawURLs []string, maxURLs int) []*Result {
	return s.ParseMessageLinks(ctx, &model.Message{Parts: []model.Part{{Kind: model.PartText, Text: strings.Join(rawURLs, " ")}}}, maxURLs)
}

type parseVal struct {
	res      *Result
	startSec int
}

// Parse resolves, extracts, and caches structured info for rawURL, coalescing duplicates via singleflight.
func (s *Service) Parse(ctx context.Context, rawURL string, popts ParseOptions) (*Result, error) {
	rawURL = strings.TrimSpace(rawURL)
	if err := netutil.ValidateURL(rawURL); err != nil {
		return nil, err
	}
	st, normOrig, startSec := s.st.Load(), CanonicalizeURL(rawURL), parseStartTimeSeconds(rawURL)
	if cached, ok := s.cacheGet(normOrig, popts.Deep); ok {
		applyBilibiliTimestampFocus(cached, startSec)
		return cached, nil
	}
	if s.isRecentlyBlocked(normOrig) {
		return nil, ErrBlockedBySite
	}
	ch := s.sf.DoChan(normOrig+pick(popts.Deep, "|deep", ""), func() (any, error) {
		if cached, ok := s.cacheGet(normOrig, popts.Deep); ok {
			return parseVal{res: cached}, nil
		}
		timeout := effectiveTimeout(st.opts.Timeout, popts.Deep)
		if u, err := url.Parse(rawURL); err == nil && hostDomain(strings.ToLower(u.Hostname()), "xiaoheihe.cn") {
			timeout = max(timeout, 22*time.Second)
		}
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		return s.parseUncached(runCtx, rawURL, normOrig, popts, st)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		v, _ := res.Val.(parseVal)
		if res.Err != nil || v.res == nil {
			return nil, cmp.Or(res.Err, ErrEmptyContent)
		}
		cp := cloneResult(v.res)
		applyBilibiliTimestampFocus(cp, cmp.Or(startSec, v.startSec))
		return cp, nil
	}
}

func (s *Service) parseUncached(ctx context.Context, rawURL, normOrig string, popts ParseOptions, st *svcState) (parseVal, error) {
	u, _ := url.Parse(rawURL)
	targetURL, cli, host, expandedStartSec := rawURL, pick(popts.Deep, st.deepClient, st.fastClient), strings.ToLower(u.Hostname()), 0
	if !popts.Deep && isIgnoredHost(host, st.opts.IgnoreDomains) {
		return parseVal{}, ErrUnsupportedContent
	}
	if hasKey(shortenerHosts, host) {
		if expanded, err := s.expandShortURL(ctx, cli, rawURL); err == nil && expanded != "" {
			targetURL, expandedStartSec = expanded, parseStartTimeSeconds(expanded)
			if eu, err := url.Parse(expanded); err == nil {
				u, host = eu, strings.ToLower(eu.Hostname())
			}
		}
	}
	canon := CanonicalizeURL(targetURL)
	if canon != normOrig {
		if cached, ok := s.cacheGet(canon, popts.Deep); ok {
			s.cachePut(cached, popts.Deep, normOrig)
			return parseVal{res: cached, startSec: expandedStartSec}, nil
		}
	}
	var res *Result
	var err error
	usedSidecar, platName := false, ""
	i := slices.IndexFunc(platformSpecs, func(sp platformSpec) bool { return sp.match(host, u.Path, u.RawQuery) })
	if i >= 0 {
		platName = platformSpecs[i].name
	}
	switch {
	case i < 0 || slices.ContainsFunc(st.opts.DisabledPlatforms, func(d string) bool { return strings.EqualFold(strings.TrimSpace(d), platformSpecs[i].name) }):
		res, err = s.extractGenericHTML(ctx, cli, targetURL, popts.Deep)
	case platformSpecs[i].sidecar && strings.TrimSpace(st.opts.SidecarURL) != "":
		usedSidecar = true
		sidecarURL := targetURL
		if platformSpecs[i].name == "bilibili" {
			sidecarURL = stripBilibiliTimestampParams(targetURL)
		}
		res, err = s.extractViaSidecar(ctx, st.opts, platformSpecs[i].name, sidecarURL, popts.Deep)
	case platformSpecs[i].name == "twitter":
		res, err = s.extractTwitterFallback(ctx, cmp.Or(st.overseasClient, cli), u)
	case platformSpecs[i].sidecar:
		res, err = s.extractGenericHTML(ctx, cli, targetURL, popts.Deep)
	case platformSpecs[i].name == "github":
		res, err = s.extractGitHub(ctx, cli, u, popts.Deep, st.opts.GitHubToken)
	case platformSpecs[i].name == "arxiv":
		res, err = s.extractArxiv(ctx, cli, targetURL, popts.Deep)
	case platformSpecs[i].name == "huggingface":
		res, err = s.extractHuggingFace(ctx, cli, u, popts.Deep)
	case platformSpecs[i].name == "weixin":
		res, err = s.extractWeixin(ctx, cli, targetURL, popts.Deep)
	case platformSpecs[i].name == "steam":
		res, err = s.extractSteam(ctx, cli, targetURL, u, popts.Deep)
	case platformSpecs[i].name == "dianping":
		res, err = s.extractDianping(ctx, cli, targetURL, popts)
	case platformSpecs[i].name == "xiaoheihe":
		res, err = s.extractXiaoheihe(ctx, cli, targetURL, popts)
	}
	if err != nil || res == nil {
		if errors.Is(err, ErrBlockedBySite) {
			s.markBlocked(normOrig, canon)
		}
		return parseVal{}, cmp.Or(err, ErrEmptyContent)
	}
	res.OriginalURL, res.CanonicalURL, res.FetchedAt = rawURL, cmp.Or(res.CanonicalURL, canon), time.Now()
	// Non-Bilibili sidecar extractors (e.g. Xiaohongshu, Douyin, Weibo, Twitter, YouTube) and managed-fetch
	// platforms (Xiaoheihe, Dianping) already return complete output regardless of Deep; marking them deep
	// avoids re-fetching token-gated URLs (like XHS xsec_token) or double-billing Fetch/POI on read_source.
	cacheDeep := popts.Deep || (usedSidecar && platName != "bilibili") || platName == "xiaoheihe" || platName == "dianping"
	s.cachePut(res, cacheDeep, normOrig, res.CanonicalURL)
	return parseVal{res: res, startSec: expandedStartSec}, nil
}

func (s *Service) expandShortURL(ctx context.Context, cli *http.Client, rawURL string) (string, error) {
	host := ""
	if u, _ := url.Parse(rawURL); u != nil {
		host = strings.ToLower(u.Hostname())
		if bvid := bvidRe.FindString(u.Path); (host == "b23.tv" || host == "bili2233.cn") && bvid != "" {
			qs := joinNonEmpty("&", prefixed("p=", url.QueryEscape(u.Query().Get("p"))), prefixed("t=", url.QueryEscape(u.Query().Get("t"))))
			return "https://www.bilibili.com/video/" + bvid + prefixed("?", qs), nil
		}
		if host == "youtu.be" {
			if vid := strings.Trim(u.Path, "/"); vid != "" && !strings.Contains(vid, "/") {
				qs := joinNonEmpty("&", "v="+url.QueryEscape(vid), prefixed("t=", url.QueryEscape(u.Query().Get("t"))))
				return "https://www.youtube.com/watch?" + qs, nil
			}
		}
	}
	expandCli := &http.Client{Transport: cli.Transport, Timeout: cli.Timeout, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 6 {
			return errors.New("netutil: too many redirects")
		}
		if err := netutil.ValidateURL(req.URL.String()); err != nil {
			return err
		}
		return pick(hasKey(shortenerHosts, strings.ToLower(req.URL.Hostname())), nil, http.ErrUseLastResponse)
	}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", pick(hasKey(mobileShortenerHosts, host), defaultMobileUA, defaultBrowserUA))
	resp, err := expandCli.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	finalURL := resp.Request.URL.String()
	if loc := strings.TrimSpace(resp.Header.Get("Location")); resp.StatusCode >= 300 && resp.StatusCode < 400 && loc != "" {
		if nextU, perr := resp.Request.URL.Parse(loc); perr == nil {
			finalURL = nextU.String()
		}
	}
	if err := netutil.ValidateURL(finalURL); err != nil {
		return "", err
	}
	return finalURL, nil
}

// --- URL extraction, filtering & canonicalization ---

var (
	rawURLRe         = regexp.MustCompile(`https?://[^\s<>"'\x00-\x1f\p{Han}\p{Hiragana}\p{Katakana}\p{Hangul}\x{3000}-\x{303f}\x{ff00}-\x{ffef}\x{2018}-\x{2026}]+`)
	biliLiveRe       = regexp.MustCompile(`^/(?:blanc/|h5/)?(\d+)(?:/|$)`)
	xhsNoteIDRe      = regexp.MustCompile(`/(?:explore|discovery/item|item|notes|user/profile/[^/]+)/([0-9a-zA-Z]{16,32})`)
	weiboPathRe      = regexp.MustCompile(`^/(?:(?:\d+/)?(?:detail|status|statuses)/[0-9A-Za-z]+|\d+/[0-9A-Za-z]{6,20}(?:/|$))`)
	tweetPathRe      = regexp.MustCompile(`^/([^/]+)/status/(\d+)`)
	bvidRe           = regexp.MustCompile(`BV[0-9A-Za-z]{10}`)
	avidRe           = regexp.MustCompile(`(?i)/(?:video/)?av(\d+)`)
	arxivIDRe        = regexp.MustCompile(`(\d{4}\.\d{4,5})(v\d+)?`)
	steamAppPathRe   = regexp.MustCompile(`(?i)^/app/(\d+)(?:/|$)`)
	biliTSLineRe     = regexp.MustCompile(`\[(\d{1,2}):(\d{2})(?::(\d{2}))?\]`)
	biliHMSTimeRe    = regexp.MustCompile(`(?i)^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s?)?$`)
	bareLinkPatterns = []struct {
		re  *regexp.Regexp
		pfx string
	}{
		{regexp.MustCompile(`(?:^|[^0-9A-Za-z./:@])((?:v\.douyin\.com|xhslink\.com|xhslink\.cn|v\.kuaishou\.com|b23\.tv|t\.cn|163cn\.tv|youtu\.be)/[0-9A-Za-z._~/?#=&%-]+)`), "https://"},
		{regexp.MustCompile(`(?:^|[^0-9A-Za-z/])(BV1[0-9A-Za-z]{9})(?:$|[^0-9A-Za-z])`), "https://www.bilibili.com/video/"},
		{regexp.MustCompile(`(?i)(?:^|[^0-9A-Za-z/])av(\d{5,12})(?:$|[^0-9A-Za-z])`), "https://www.bilibili.com/video/av"},
	}
	githubSkipSet        = wordSet("search explore topics trending collections events sponsors settings notifications login signup features pricing about orgs marketplace")
	builtInIgnoreHosts   = wordSet("gchat.qpic.cn multimedia.nt.qq.com.cn c2cpicdw.qpic.cn p.qpic.cn qlogo.cn q1.qlogo.cn q2.qlogo.cn q4.qlogo.cn thirdqq.qlogo.cn vip.qq.com zb.vip.qq.com club.vip.qq.com gxh.vip.qq.com qun.qq.com ti.qq.com qm.qq.com jq.qq.com im.qq.com m.q.qq.com txz.qq.com sharechain.qq.com pan.baidu.com pan.quark.cn mypikpak.com yyds.co p.goofish.com verify.meituan.com i0.hdslb.com i1.hdslb.com i2.hdslb.com mmbiz.qpic.cn wx.qlogo.cn pbs.twimg.com avatars.githubusercontent.com")
	staticFileExts       = wordSet(".jpg .jpeg .png .gif .webp .bmp .ico .svg .avif .mp4 .mov .webm .mkv .avi .flv .m3u8 .mp3 .wav .ogg .flac .amr .silk .m4a .zip .rar .7z .tar .gz .xz .bz2 .apk .exe .msi .dmg .deb .rpm .iso .css .js .woff .woff2 .ttf")
	shortenerHosts       = wordSet("b23.tv bili2233.cn t.co t.cn bit.ly tinyurl.com u.nu is.gd youtu.be dwz.cn 163cn.tv xhslink.com xhslink.cn v.douyin.com v.kuaishou.com surl.amap.com maps.app.goo.gl vm.tiktok.com vt.tiktok.com")
	mobileShortenerHosts = wordSet("v.douyin.com xhslink.com xhslink.cn v.kuaishou.com vm.tiktok.com vt.tiktok.com")
	trackingQueryParams  = wordSet("spm_id_from vd_source buvid is_story_h5 mid p_id plat_id share_from share_medium share_plat share_session_id share_source share_tag spmid timestamp unique_k up_id bbid ts fbclid gclid si s feature from isappinstalled chksm mpshare scene srcid sharer_shareinfo sharer_shareinfo_first poc_token xsec_token xsec_source")
)

func wordSet(s string) map[string]struct{} {
	m := make(map[string]struct{})
	for f := range strings.FieldsSeq(s) {
		m[f] = struct{}{}
	}
	return m
}

func isIgnoredHost(host string, extra []string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return h == "" || hasKey(builtInIgnoreHosts, h) || slices.ContainsFunc(extra, func(d string) bool {
		d = strings.ToLower(strings.TrimSpace(d))
		return d != "" && (h == d || strings.HasSuffix(h, "."+d))
	})
}

func trimTrailingURLPunct(u string) string {
	for len(u) > 0 {
		r, sz := utf8.DecodeLastRuneInString(u)
		if r == ')' {
			if strings.Count(u, "(") < strings.Count(u, ")") {
				u = u[:len(u)-sz]
				continue
			}
			break
		}
		if strings.ContainsRune(".,;:!?\"'>]}，。！？；：、）】》」』”’…", r) {
			u = u[:len(u)-sz]
			continue
		}
		break
	}
	return u
}

// ExtractURLs extracts bounded, deduplicated, parsable URLs from msg (cards + text + bare short/BV/AV IDs).
func ExtractURLs(msg *model.Message, maxURLs int, ignoreDomains, allowHosts []string) []ExtractedLink {
	if msg == nil {
		return nil
	}
	maxURLs, seen := cmp.Or(max(maxURLs, 0), 2), make(map[string]struct{})
	var out []ExtractedLink
	add := func(raw string, fromCard bool, cardTitle, cardSummary string) {
		u := trimTrailingURLPunct(strings.TrimSpace(raw))
		if len(out) < maxURLs && u != "" && isCandidateParsableURL(u, ignoreDomains, allowHosts) && markSeen(seen, CanonicalizeURL(u)) {
			out = append(out, ExtractedLink{URL: u, FromCard: fromCard, CardTitle: cardTitle, CardSummary: cardSummary})
		}
	}
	for _, p := range msg.Parts {
		if p.Kind == model.PartCard && strings.TrimSpace(p.URL) != "" {
			add(p.URL, true, strings.TrimSpace(p.Title), strings.TrimSpace(p.Summary))
		}
	}
	for _, p := range msg.Parts {
		if p.Kind != model.PartText || strings.TrimSpace(p.Text) == "" {
			continue
		}
		for _, m := range rawURLRe.FindAllString(p.Text, -1) {
			add(m, false, "", "")
		}
		for _, sp := range bareLinkPatterns {
			for _, sub := range sp.re.FindAllStringSubmatch(p.Text, -1) {
				if len(sub) >= 2 && len(out) < maxURLs {
					add(sp.pfx+sub[1], false, "", "")
				}
			}
		}
	}
	return out
}

func isCandidateParsableURL(raw string, ignoreDomains, allowHosts []string) bool {
	u, err := url.Parse(raw)
	if err != nil || netutil.ValidateURL(raw) != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if !slices.ContainsFunc(allowHosts, func(a string) bool { return strings.EqualFold(strings.TrimSpace(a), host) }) {
		if host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
			return false
		}
		if addr, err := netip.ParseAddr(host); err == nil && netutil.IsBlockedAddr(addr) {
			return false
		}
	}
	return !isIgnoredHost(host, ignoreDomains) && !hasKey(staticFileExts, strings.ToLower(path.Ext(u.Path))) && (strings.Trim(u.Path, "/") != "" || strings.TrimSpace(u.RawQuery) != "")
}

// CanonicalizeURL normalizes scheme/host and strips tracking query parameters for caching & dedup.
func CanonicalizeURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return strings.TrimSpace(raw)
	}
	u.Scheme, u.Host, u.Fragment = strings.ToLower(u.Scheme), strings.ToLower(u.Host), ""
	host := u.Hostname()
	if host == "youtu.be" {
		if vid := strings.Trim(u.Path, "/"); vid != "" && !strings.Contains(vid, "/") {
			return "https://www.youtube.com/watch?v=" + url.QueryEscape(vid)
		}
	}
	if strings.Contains(host, "bilibili.com") {
		if id := cmp.Or(bvidRe.FindString(u.Path), prefixed("av", findSubmatch(avidRe, u.Path))); id != "" {
			if p := atoi(u.Query().Get("p")); p > 1 {
				return fmt.Sprintf("https://www.bilibili.com/video/%s?p=%d", id, p)
			}
			return "https://www.bilibili.com/video/" + id
		}
	}
	if strings.Contains(host, "arxiv.org") {
		if id := findSubmatch(arxivIDRe, u.Path); id != "" {
			return "https://arxiv.org/abs/" + id
		}
	}
	if strings.TrimPrefix(host, "www.") == "store.steampowered.com" {
		if id := findSubmatch(steamAppPathRe, u.Path); id != "" {
			return "https://store.steampowered.com/app/" + id + "/"
		}
	}
	if hostDomain(host, "xiaoheihe.cn") {
		if id := extractXiaoheiheLinkID(raw); id != "" {
			return "https://www.xiaoheihe.cn/app/bbs/link/" + id
		}
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			kl := strings.ToLower(k)
			if strings.HasPrefix(kl, "utm_") || (hasKey(trackingQueryParams, kl) && !(kl == "mid" && strings.Contains(host, "weixin.qq.com"))) {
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

func stripBilibiliTimestampParams(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.RawQuery == "" {
		return rawURL
	}
	q := u.Query()
	changed := false
	for k := range q {
		kl := strings.ToLower(k)
		if kl == "t" || kl == "start_progress" {
			q.Del(k)
			changed = true
		}
	}
	if !changed {
		return rawURL
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func parseStartTimeSeconds(rawURL string) int {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return 0
	}
	q := u.Query()
	if t := strings.TrimSpace(q.Get("t")); t != "" {
		if f, err := strconv.ParseFloat(t, 64); err == nil && f > 0 && f < 1e8 {
			return int(f)
		}
		if m := biliHMSTimeRe.FindStringSubmatch(t); len(m) == 4 && cmp.Or(m[1], m[2], m[3]) != "" {
			return atoi(m[1])*3600 + atoi(m[2])*60 + atoi(m[3])
		}
	}
	if ms := atoi(q.Get("start_progress")); ms >= 1000 {
		return ms / 1000
	}
	return 0
}

func applyBilibiliTimestampFocus(res *Result, startSec int) {
	if res == nil || res.Platform != "bilibili" || startSec <= 0 {
		return
	}
	tsTag, excerpt := formatDuration(startSec), ""
	note := fmt.Sprintf("[空降定位 %s]", tsTag)
	if strings.Contains(res.Summary, note) || strings.Contains(res.RawText, fmt.Sprintf("Requested Timestamp Focus (%s):", tsTag)) {
		return
	}
	if idx := strings.Index(res.RawText, "\nSubtitles"); idx >= 0 {
		lo, hi, closest, closestDiff := max(startSec-20, 0), startSec+90, "", 1<<30
		var matched []string
		for line := range strings.SplitSeq(res.RawText[idx:], "\n") {
			m := biliTSLineRe.FindStringSubmatch(line)
			if len(m) < 3 {
				continue
			}
			sec := atoi(m[1])*60 + atoi(m[2])
			if m[3] != "" {
				sec = sec*60 + atoi(m[3])
			}
			line = strings.TrimSpace(line)
			if diff := max(sec-startSec, startSec-sec); diff < closestDiff {
				closestDiff, closest = diff, line
			}
			if sec >= lo && sec <= hi {
				matched = append(matched, line)
			}
		}
		if len(matched) > 0 {
			excerpt = strings.Join(matched, " ")
		} else if closestDiff <= 180 {
			excerpt = closest
		}
	}
	if excerpt != "" {
		res.Summary = joinNonEmpty(" | ", fmt.Sprintf("%s %s", note, util.ClipRunes(excerpt, 240)), res.Summary)
		res.RawText = fmt.Sprintf("Requested Timestamp Focus (%s):\n  %s\n\n%s", tsTag, util.ClipRunes(excerpt, 900), res.RawText)
	} else if res.Summary != "" {
		res.Summary = note + " " + res.Summary
	}
}
