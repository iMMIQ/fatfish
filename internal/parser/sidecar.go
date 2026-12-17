package parser

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/netutil"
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
	limit := cmp.Or(maxBytes, int64(4<<20))
	body, err := netutil.ReadLimited(resp.Body, limit, resp.ContentLength)
	if err != nil {
		if errors.Is(err, netutil.ErrResponseTooLarge) {
			return nil, nil, ErrVideoTooLarge
		}
		return nil, nil, err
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

// VideoAnalyzeOptions configures keyframe storyboard & audio extraction on the sidecar.
type VideoAnalyzeOptions struct {
	MaxFrames              int
	MaxDim                 int
	StartSec               float64
	EndSec                 float64
	ExtractAudio           bool
	MaxAudioDurationSec    int
	ReturnIndividualFrames bool
	SkipStoryboard         bool
	AudioOnly              bool
	MaxBytes               int64
}

// VideoAnalysis holds the extracted storyboard JPEG, optional individual keyframes, and audio track.
type VideoAnalysis struct {
	Width, Height           int
	VideoWidth, VideoHeight int
	DurationMs              int
	HasAudio                bool
	FrameCount              int
	FrameTimestampsSec      []float64
	StoryboardJPEG          []byte
	FramesJPEG              [][]byte
	FramesB64               []string
	AudioBytes              []byte
	AudioFilename           string
}

type sidecarVideoAnalyzeWire struct {
	Width              int       `json:"width"`
	Height             int       `json:"height"`
	VideoWidth         int       `json:"video_width"`
	VideoHeight        int       `json:"video_height"`
	DurationMs         int       `json:"duration_ms"`
	HasAudio           bool      `json:"has_audio"`
	FrameCount         int       `json:"frame_count"`
	FrameTimestampsSec []float64 `json:"frame_timestamps_sec"`
	StoryboardB64      string    `json:"storyboard_b64"`
	FramesB64          []string  `json:"frames_b64"`
	AudioB64           string    `json:"audio_b64"`
	AudioFilename      string    `json:"audio_filename"`
}

func decodeVideoAnalysisWire(body []byte) (*VideoAnalysis, error) {
	var w sidecarVideoAnalyzeWire
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, fmt.Errorf("parser: decode sidecar analyze-video: %w", err)
	}
	res := &VideoAnalysis{
		Width: w.Width, Height: w.Height, VideoWidth: w.VideoWidth, VideoHeight: w.VideoHeight,
		DurationMs: w.DurationMs, HasAudio: w.HasAudio, FrameCount: w.FrameCount,
		FrameTimestampsSec: w.FrameTimestampsSec, AudioFilename: w.AudioFilename,
	}
	if w.StoryboardB64 != "" {
		b, err := base64.StdEncoding.DecodeString(w.StoryboardB64)
		if err != nil {
			return nil, fmt.Errorf("parser: decode storyboard_b64: %w", err)
		}
		res.StoryboardJPEG = b
	}
	if len(w.FramesB64) > 0 {
		res.FramesB64 = make([]string, 0, len(w.FramesB64))
		for _, fb := range w.FramesB64 {
			if fb == "" {
				continue
			}
			res.FramesB64 = append(res.FramesB64, fb)
			if b, err := base64.StdEncoding.DecodeString(fb); err == nil && len(b) > 0 {
				res.FramesJPEG = append(res.FramesJPEG, b)
			}
		}
	}
	if w.AudioB64 != "" {
		if b, err := base64.StdEncoding.DecodeString(w.AudioB64); err == nil && len(b) > 0 {
			res.AudioBytes = b
		}
	}
	return res, nil
}

func (s *Service) postSidecarRaw(ctx context.Context, endpoint, contentType string, raw []byte, maxRespBytes int64) ([]byte, error) {
	base := strings.TrimSpace(s.st.Load().opts.SidecarURL)
	if base == "" {
		return nil, errors.New("parser: sidecar_url not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", cmp.Or(contentType, "application/octet-stream"))
	resp, err := s.sidecarClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("parser: sidecar %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		return nil, ErrVideoTooLarge
	}
	body, err := netutil.ReadLimited(resp.Body, cmp.Or(maxRespBytes, int64(24<<20)), resp.ContentLength)
	if err != nil {
		if errors.Is(err, netutil.ErrResponseTooLarge) {
			return nil, ErrVideoTooLarge
		}
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var eb struct {
			Error       string `json:"error"`
			Unsupported bool   `json:"unsupported"`
		}
		if _ = json.Unmarshal(body, &eb); resp.StatusCode == http.StatusUnprocessableEntity && eb.Unsupported {
			return nil, ErrUnsupportedContent
		}
		return nil, fmt.Errorf("parser: sidecar HTTP %d: %s", resp.StatusCode, cmp.Or(eb.Error, util.ClipRunes(string(body), 200)))
	}
	return body, nil
}

// HasSidecar reports whether a sidecar_url is configured.
func (s *Service) HasSidecar() bool {
	return s != nil && strings.TrimSpace(s.st.Load().opts.SidecarURL) != ""
}

func remainingTimeoutSec(ctx context.Context, fallback int) int {
	if dl, ok := ctx.Deadline(); ok {
		rem := int(time.Until(dl).Seconds())
		if rem < 2 {
			return 2
		}
		return rem
	}
	return fallback
}

// AnalyzeVideoBytes uploads raw video bytes to the sidecar /analyze-video endpoint to extract
// a timestamped storyboard JPEG, optional individual keyframes, and optional 16kHz audio track.
func (s *Service) AnalyzeVideoBytes(ctx context.Context, raw []byte, opts VideoAnalyzeOptions) (*VideoAnalysis, error) {
	if len(raw) == 0 {
		return nil, ErrEmptyContent
	}
	q := url.Values{}
	if opts.AudioOnly {
		q.Set("max_frames", "0")
	} else if opts.MaxFrames > 0 {
		q.Set("max_frames", strconv.Itoa(opts.MaxFrames))
	}
	if opts.MaxDim > 0 {
		q.Set("max_dim", strconv.Itoa(opts.MaxDim))
	}
	if opts.StartSec > 0 {
		q.Set("start_sec", strconv.FormatFloat(opts.StartSec, 'f', 2, 64))
	}
	if opts.EndSec > 0 {
		q.Set("end_sec", strconv.FormatFloat(opts.EndSec, 'f', 2, 64))
	}
	q.Set("extract_audio", pick(opts.ExtractAudio, "1", "0"))
	if opts.MaxAudioDurationSec > 0 {
		q.Set("max_audio_duration_sec", strconv.Itoa(opts.MaxAudioDurationSec))
	}
	if opts.ReturnIndividualFrames {
		q.Set("return_individual_frames", "1")
	}
	if opts.SkipStoryboard {
		q.Set("skip_storyboard", "1")
	}
	q.Set("timeout_sec", strconv.Itoa(remainingTimeoutSec(ctx, 45)))
	body, err := s.postSidecarRaw(ctx, "/analyze-video?"+q.Encode(), "video/mp4", raw, 24<<20)
	if err != nil {
		return nil, err
	}
	return decodeVideoAnalysisWire(body)
}

// AnalyzeVideoRemote asks the sidecar to download and analyze a remote video URL or Bilibili BVID/CID directly.
func (s *Service) AnalyzeVideoRemote(ctx context.Context, targetURL, bvid string, cid int64, headers map[string]string, opts VideoAnalyzeOptions) (*VideoAnalysis, error) {
	st := s.st.Load().opts
	maxFrames := cmp.Or(max(opts.MaxFrames, 0), 6)
	if opts.AudioOnly {
		maxFrames = 0
	}
	payload := map[string]any{
		"url":                      strings.TrimSpace(targetURL),
		"bvid":                     strings.TrimSpace(bvid),
		"cid":                      cid,
		"headers":                  headers,
		"cookies":                  sidecarCookies(st),
		"proxy_url":                strings.TrimSpace(st.ProxyURL),
		"max_bytes":                min(cmp.Or(max(opts.MaxBytes, 0), int64(25<<20)), int64(50<<20)),
		"max_frames":               maxFrames,
		"max_dim":                  cmp.Or(max(opts.MaxDim, 0), 1280),
		"start_sec":                opts.StartSec,
		"end_sec":                  opts.EndSec,
		"extract_audio":            opts.ExtractAudio,
		"max_audio_duration_sec":   cmp.Or(max(opts.MaxAudioDurationSec, 0), 180),
		"return_individual_frames": opts.ReturnIndividualFrames,
		"skip_storyboard":          opts.SkipStoryboard,
		"timeout_sec":              remainingTimeoutSec(ctx, 45),
	}
	body, _, err := s.postSidecar(ctx, st.SidecarURL, "/analyze-video", payload, 24<<20)
	if err != nil {
		return nil, err
	}
	return decodeVideoAnalysisWire(body)
}

// AnalyzeAnimatedBytes asks the sidecar (Pillow) to render a storyboard JPEG from animated image bytes.
func (s *Service) AnalyzeAnimatedBytes(ctx context.Context, raw []byte, mimeType string, maxFrames, maxDim int) ([]byte, int, int, int, int, error) {
	if len(raw) == 0 {
		return nil, 0, 0, 0, 0, ErrEmptyContent
	}
	q := url.Values{}
	if maxFrames > 0 {
		q.Set("max_frames", strconv.Itoa(maxFrames))
	}
	if maxDim > 0 {
		q.Set("max_dim", strconv.Itoa(maxDim))
	}
	body, err := s.postSidecarRaw(ctx, "/analyze-animated?"+q.Encode(), cmp.Or(mimeType, "application/octet-stream"), raw, 8<<20)
	if err != nil {
		return nil, 0, 0, 0, 0, err
	}
	var w struct {
		Width         int    `json:"width"`
		Height        int    `json:"height"`
		FrameCount    int    `json:"frame_count"`
		DurationMs    int    `json:"duration_ms"`
		StoryboardB64 string `json:"storyboard_b64"`
	}
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, 0, 0, 0, 0, err
	}
	sb, err := base64.StdEncoding.DecodeString(w.StoryboardB64)
	if err != nil {
		return nil, 0, 0, 0, 0, err
	}
	return sb, w.Width, w.Height, w.FrameCount, w.DurationMs, nil
}
