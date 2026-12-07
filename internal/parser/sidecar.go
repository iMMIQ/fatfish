package parser

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/util"
)

// ErrVideoTooLarge indicates the requested media exceeds the configured max_video_mib limit.
var ErrVideoTooLarge = errors.New("parser: video exceeds maximum size limit")

type sidecarExtractReq struct {
	URL            string            `json:"url"`
	Platform       string            `json:"platform"`
	Deep           bool              `json:"deep"`
	Cookies        map[string]string `json:"cookies,omitempty"`
	ProxyURL       string            `json:"proxy_url,omitempty"`
	TwitterAPIBase string            `json:"twitter_api_base,omitempty"`
	TimeoutSec     int               `json:"timeout_sec"`
}

type sidecarMediaReq struct {
	Kind     string            `json:"kind"`
	URL      string            `json:"url,omitempty"`
	BVID     string            `json:"bvid,omitempty"`
	CID      int64             `json:"cid,omitempty"`
	MaxBytes int64             `json:"max_bytes"`
	Cookies  map[string]string `json:"cookies,omitempty"`
	ProxyURL string            `json:"proxy_url,omitempty"`
	Headers  map[string]string `json:"headers,omitempty"`
}

func newSidecarHTTPClient() *http.Client {
	return &http.Client{
		Timeout:   60 * time.Second,
		Transport: &http.Transport{MaxIdleConns: 16, MaxIdleConnsPerHost: 8, IdleConnTimeout: 60 * time.Second},
	}
}

func sidecarCookies(opts Options) map[string]string {
	out := maps.Clone(opts.PlatformCookies)
	if ck := strings.TrimSpace(opts.BilibiliCookie); ck != "" {
		if out == nil {
			out = make(map[string]string, 1)
		}
		out["bilibili"] = cmp.Or(out["bilibili"], ck)
	}
	return out
}

func (s *Service) extractViaSidecarOrFallback(ctx context.Context, cli *http.Client, platform string, u *url.URL, targetURL string, deep bool, st *svcState) (*Result, error) {
	if strings.TrimSpace(st.opts.SidecarURL) != "" {
		return s.extractViaSidecar(ctx, st.opts, platform, targetURL, deep)
	}
	if platform == "twitter" {
		return s.extractTwitterFallback(ctx, cmp.Or(st.overseasClient, cli), u)
	}
	return s.extractGenericHTML(ctx, cli, targetURL, deep)
}

func (s *Service) postSidecarJSON(ctx context.Context, base, endpoint string, payload any) (*http.Response, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return s.sidecarClient.Do(req)
}

func (s *Service) extractViaSidecar(ctx context.Context, opts Options, platform, targetURL string, deep bool) (*Result, error) {
	toSec := max(int(opts.Timeout/time.Second), 12)
	if deep {
		toSec = max(toSec*2, 25)
	}
	resp, err := s.postSidecarJSON(ctx, strings.TrimSpace(opts.SidecarURL), "/extract", sidecarExtractReq{
		URL: targetURL, Platform: platform, Deep: deep, Cookies: sidecarCookies(opts),
		ProxyURL: strings.TrimSpace(opts.ProxyURL), TwitterAPIBase: s.endpoint("twitter"), TimeoutSec: toSec,
	})
	if err != nil {
		return nil, fmt.Errorf("parser: sidecar extract: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	j := gjson.ParseBytes(body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.StatusCode == http.StatusUnprocessableEntity && j.Get("unsupported").Bool() {
			return nil, ErrUnsupportedContent
		}
		return nil, fmt.Errorf("parser: sidecar HTTP %d: %s", resp.StatusCode, cmp.Or(j.Get("error").String(), util.ClipRunes(string(body), 200)))
	}
	if !j.IsObject() {
		return nil, errors.New("parser: invalid sidecar JSON response")
	}
	return decodeSidecarResult(j, platform, targetURL)
}

func decodeSidecarResult(j gjson.Result, platform, targetURL string) (*Result, error) {
	str := func(k string) string { return strings.TrimSpace(j.Get(k).String()) }
	plat := cmp.Or(strings.ToLower(str("platform")), platform)
	res := &Result{
		Platform: plat, OriginalURL: cmp.Or(str("url"), targetURL), CanonicalURL: str("canonical_url"),
		Title: str("title"), Author: str("author"), Summary: str("summary"), RawText: str("raw_text"),
		Stats: str("stats"), PublishedAt: str("published_at"), DurationSec: int(j.Get("duration_sec").Int()),
		CoverURL: normalizeHTTPS(str("cover_url")), CoverHeaders: gjsonStringMap(j.Get("cover_headers")),
		VideoBvid: str("bvid"), VideoCid: j.Get("cid").Int(), HasTranscript: j.Get("has_subtitles").Bool(),
		AISummary: str("ai_summary"), PinnedComment: str("pinned_comment"), TopComments: str("top_comments"), ArgueMsg: str("argue_msg"),
	}
	for _, img := range j.Get("images").Array() {
		if u := normalizeHTTPS(img.Get("url").String()); u != "" {
			res.Images = append(res.Images, MediaAsset{Kind: MediaImage, URL: u, Width: int(img.Get("width").Int()), Height: int(img.Get("height").Int()), Headers: gjsonStringMap(img.Get("headers"))})
		}
	}
	if res.CoverURL == "" && len(res.Images) > 0 {
		res.CoverURL = res.Images[0].URL
	}
	if v := j.Get("video"); v.IsObject() && strings.TrimSpace(v.Get("url").String()) != "" {
		res.Video = &MediaAsset{Kind: MediaVideo, URL: strings.TrimSpace(v.Get("url").String()), Width: int(v.Get("width").Int()), Height: int(v.Get("height").Int()), Headers: gjsonStringMap(v.Get("headers"))}
		res.DurationSec = cmp.Or(res.DurationSec, int(v.Get("duration_sec").Int()))
	}
	if a := j.Get("audio"); a.IsObject() && strings.TrimSpace(a.Get("url").String()) != "" {
		res.Audio = &MediaAsset{Kind: MediaAudio, URL: strings.TrimSpace(a.Get("url").String()), Headers: gjsonStringMap(a.Get("headers"))}
	}
	if ra, rt := str("repost_author"), str("repost_text"); ra != "" || rt != "" {
		res.Repost = &Result{Platform: plat, Author: ra, Summary: rt}
	}
	if res.Title == "" && res.Summary == "" && res.RawText == "" && len(res.Images) == 0 && res.Video == nil && res.CoverURL == "" {
		return nil, ErrEmptyContent
	}
	return res, nil
}

func gjsonStringMap(r gjson.Result) map[string]string {
	if !r.IsObject() {
		return nil
	}
	m := make(map[string]string)
	r.ForEach(func(k, v gjson.Result) bool {
		if ks, vs := strings.TrimSpace(k.String()), strings.TrimSpace(v.String()); ks != "" && vs != "" {
			m[ks] = vs
		}
		return true
	})
	return m
}

func (s *Service) fetchSidecarMedia(ctx context.Context, reqBody sidecarMediaReq) ([]byte, string, error) {
	opts := s.st.Load().opts
	if strings.TrimSpace(opts.SidecarURL) == "" {
		return nil, "", errors.New("parser: sidecar_url not configured")
	}
	reqBody.MaxBytes = min(cmp.Or(max(reqBody.MaxBytes, 0), int64(20<<20)), int64(50<<20))
	reqBody.Cookies, reqBody.ProxyURL = sidecarCookies(opts), strings.TrimSpace(opts.ProxyURL)

	resp, err := s.postSidecarJSON(ctx, strings.TrimSpace(opts.SidecarURL), "/media", reqBody)
	if err != nil {
		return nil, "", fmt.Errorf("parser: sidecar media: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusRequestEntityTooLarge || resp.ContentLength > reqBody.MaxBytes {
		return nil, "", ErrVideoTooLarge
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, "", fmt.Errorf("parser: sidecar media HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, reqBody.MaxBytes+1))
	if err != nil || int64(len(data)) > reqBody.MaxBytes {
		return nil, "", cmp.Or(err, ErrVideoTooLarge)
	}
	ext := map[bool]string{true: ".m4a", false: ".mp4"}[reqBody.Kind == "audio"]
	return data, cmp.Or(strings.TrimSpace(resp.Header.Get("X-Filename")), cmp.Or(reqBody.BVID, "media")+ext), nil
}

// FetchBilibiliVideoMP4 downloads a bounded Bilibili MP4 via the social sidecar /media endpoint.
func (s *Service) FetchBilibiliVideoMP4(ctx context.Context, bvid string, cid int64, maxBytes int64) ([]byte, error) {
	if bvid = strings.TrimSpace(bvid); bvid == "" {
		return nil, ErrEmptyContent
	}
	data, _, err := s.fetchSidecarMedia(ctx, sidecarMediaReq{Kind: "video", URL: "https://www.bilibili.com/video/" + bvid, BVID: bvid, CID: cid, MaxBytes: maxBytes})
	return data, err
}

// FetchBilibiliAudio downloads a bounded Bilibili audio stream via the social sidecar /media endpoint for local ASR.
func (s *Service) FetchBilibiliAudio(ctx context.Context, bvid string, cid int64, maxBytes int64) ([]byte, string, error) {
	if bvid = strings.TrimSpace(bvid); bvid == "" {
		return nil, "", ErrEmptyContent
	}
	return s.fetchSidecarMedia(ctx, sidecarMediaReq{Kind: "audio", URL: "https://www.bilibili.com/video/" + bvid, BVID: bvid, CID: cid, MaxBytes: cmp.Or(max(maxBytes, 0), int64(10<<20))})
}
