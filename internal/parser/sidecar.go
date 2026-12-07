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
	"slices"
	"strings"
	"time"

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

func sidecarCookies(opts Options) map[string]string {
	out := maps.Clone(opts.PlatformCookies)
	if ck := strings.TrimSpace(opts.BilibiliCookie); ck != "" && out["bilibili"] == "" {
		if out == nil {
			return map[string]string{"bilibili": ck}
		}
		out["bilibili"] = ck
	}
	return out
}

func (s *Service) postSidecar(ctx context.Context, base, endpoint string, payload any, maxBytes int64) ([]byte, http.Header, error) {
	if base = strings.TrimSpace(base); base == "" {
		return nil, nil, errors.New("parser: sidecar_url not configured")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.sidecarClient.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("parser: sidecar %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusRequestEntityTooLarge || (maxBytes > 0 && resp.ContentLength > maxBytes) {
		return nil, nil, ErrVideoTooLarge
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, cmp.Or(maxBytes, int64(4<<20))+1))
	if err != nil || (maxBytes > 0 && int64(len(body)) > maxBytes) {
		return nil, nil, cmp.Or(err, ErrVideoTooLarge)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var eb struct {
			Error       string `json:"error"`
			Unsupported bool   `json:"unsupported"`
		}
		if _ = json.Unmarshal(body, &eb); resp.StatusCode == http.StatusUnprocessableEntity && eb.Unsupported {
			return nil, nil, ErrUnsupportedContent
		}
		return nil, nil, fmt.Errorf("parser: sidecar HTTP %d: %s", resp.StatusCode, cmp.Or(eb.Error, util.ClipRunes(string(body), 200)))
	}
	return body, resp.Header, nil
}

func (s *Service) extractViaSidecar(ctx context.Context, opts Options, platform, targetURL string, deep bool) (*Result, error) {
	body, _, err := s.postSidecar(ctx, opts.SidecarURL, "/extract", sidecarExtractReq{
		URL: targetURL, Platform: platform, Deep: deep, Cookies: sidecarCookies(opts),
		ProxyURL: strings.TrimSpace(opts.ProxyURL), TwitterAPIBase: s.endpoint("twitter"),
		TimeoutSec: int(effectiveTimeout(opts.Timeout, deep) / time.Second),
	}, 0)
	if err != nil {
		return nil, err
	}
	var wire struct {
		Result
		URL, BVID    string
		CID          int64  `json:"cid"`
		HasSubtitles bool   `json:"has_subtitles"`
		RepostAuthor string `json:"repost_author"`
		RepostText   string `json:"repost_text"`
		Video        *struct {
			MediaAsset
			DurationSec int `json:"duration_sec"`
		} `json:"video"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, errors.New("parser: invalid sidecar JSON response")
	}
	res := &wire.Result
	res.Platform, res.OriginalURL = cmp.Or(strings.ToLower(strings.TrimSpace(res.Platform)), platform), cmp.Or(strings.TrimSpace(wire.URL), targetURL)
	res.VideoBvid, res.VideoCid, res.HasTranscript = strings.TrimSpace(wire.BVID), wire.CID, wire.HasSubtitles
	res.Images = slices.DeleteFunc(res.Images, func(m MediaAsset) bool { return normalizeHTTPS(m.URL) == "" })
	for i := range res.Images {
		res.Images[i].Kind, res.Images[i].URL = MediaImage, normalizeHTTPS(res.Images[i].URL)
	}
	res.CoverURL = cmp.Or(normalizeHTTPS(res.CoverURL), firstImgURL(res.Images))
	if wire.Video != nil && strings.TrimSpace(wire.Video.URL) != "" {
		v := wire.Video.MediaAsset
		v.Kind, v.URL = MediaVideo, strings.TrimSpace(v.URL)
		res.Video, res.DurationSec = &v, cmp.Or(res.DurationSec, wire.Video.DurationSec)
	}
	if res.Audio != nil {
		if res.Audio.Kind, res.Audio.URL = MediaAudio, strings.TrimSpace(res.Audio.URL); res.Audio.URL == "" {
			res.Audio = nil
		}
	}
	if ra, rt := strings.TrimSpace(wire.RepostAuthor), strings.TrimSpace(wire.RepostText); ra != "" || rt != "" {
		res.Repost = &Result{Platform: res.Platform, Author: ra, Summary: rt}
	}
	if res.Title == "" && res.Summary == "" && res.RawText == "" && len(res.Images) == 0 && res.Video == nil && res.CoverURL == "" {
		return nil, ErrEmptyContent
	}
	return res, nil
}

func (s *Service) fetchSidecarMedia(ctx context.Context, reqBody sidecarMediaReq) ([]byte, string, error) {
	if reqBody.URL == "" {
		if reqBody.BVID = strings.TrimSpace(reqBody.BVID); reqBody.BVID == "" {
			return nil, "", ErrEmptyContent
		}
		reqBody.URL = "https://www.bilibili.com/video/" + reqBody.BVID
	}
	opts := s.st.Load().opts
	reqBody.MaxBytes = min(cmp.Or(max(reqBody.MaxBytes, 0), int64(20<<20)), int64(50<<20))
	reqBody.Cookies, reqBody.ProxyURL = sidecarCookies(opts), strings.TrimSpace(opts.ProxyURL)
	data, hdr, err := s.postSidecar(ctx, opts.SidecarURL, "/media", reqBody, reqBody.MaxBytes)
	if err != nil {
		return nil, "", err
	}
	return data, cmp.Or(strings.TrimSpace(hdr.Get("X-Filename")), cmp.Or(reqBody.BVID, "media")+pick(reqBody.Kind == "audio", ".m4a", ".mp4")), nil
}

// FetchBilibiliVideoMP4 downloads a bounded Bilibili MP4 via the social sidecar /media endpoint.
func (s *Service) FetchBilibiliVideoMP4(ctx context.Context, bvid string, cid, maxBytes int64) ([]byte, error) {
	data, _, err := s.fetchSidecarMedia(ctx, sidecarMediaReq{Kind: "video", BVID: bvid, CID: cid, MaxBytes: maxBytes})
	return data, err
}

// FetchBilibiliAudio downloads a bounded Bilibili audio stream via the social sidecar /media endpoint for local ASR.
func (s *Service) FetchBilibiliAudio(ctx context.Context, bvid string, cid, maxBytes int64) ([]byte, string, error) {
	return s.fetchSidecarMedia(ctx, sidecarMediaReq{Kind: "audio", BVID: bvid, CID: cid, MaxBytes: cmp.Or(max(maxBytes, 0), int64(10<<20))})
}
