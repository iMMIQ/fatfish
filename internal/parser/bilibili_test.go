package parser

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestBilibiliShortURLSkipsDestinationHTMLDownload(t *testing.T) {
	var destHTMLHits atomic.Int32
	destSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		destHTMLHits.Add(1)
		_, _ = w.Write([]byte("<html><body>heavy page that must not be fetched</body></html>"))
	}))
	defer destSrv.Close()

	shortSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destSrv.URL+"/video/BV1xx411c7mD?p=2&t=125", http.StatusFound)
	}))
	defer shortSrv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	_, fastCli, _, _ := svc.snapshotConfig()

	// Zero-RTT direct BV path on b23.tv
	direct, err := svc.expandShortURL(context.Background(), fastCli, "https://b23.tv/BV1xx411c7mD?p=3&t=60")
	if err != nil || direct != "https://www.bilibili.com/video/BV1xx411c7mD?p=3&t=60" {
		t.Fatalf("unexpected zero-RTT b23.tv expansion: %q err=%v", direct, err)
	}

	// Redirect expansion should stop at Location header without fetching destination HTML.
	got, err := svc.expandShortURL(context.Background(), fastCli, shortSrv.URL+"/abc")
	if err != nil {
		t.Fatalf("expandShortURL failed: %v", err)
	}
	if got != destSrv.URL+"/video/BV1xx411c7mD?p=2&t=125" {
		t.Fatalf("unexpected expanded URL: %q", got)
	}
	if destHTMLHits.Load() != 0 {
		t.Fatalf("expected 0 hits to destination HTML page, got %d", destHTMLHits.Load())
	}
}

func TestBilibiliBareAVAndCanonicalizePage(t *testing.T) {
	msg := &model.Message{
		Parts: []model.Part{{
			Kind: model.PartText,
			Text: "推荐看 av170001，画质支持 av1 和 av01 编码！",
		}},
	}
	links := ExtractURLs(msg, 4, nil, nil)
	if len(links) != 1 || links[0].URL != "https://www.bilibili.com/video/av170001" {
		t.Fatalf("expected only av170001 (ignoring av1/av01 codecs), got %+v", links)
	}

	if got := CanonicalizeURL("https://www.bilibili.com/video/BV1xx411c7mD?p=3&t=90&spm_id_from=333"); got != "https://www.bilibili.com/video/BV1xx411c7mD?p=3" {
		t.Fatalf("expected ?p=3 preserved and tracking/t stripped from cache key, got %q", got)
	}
	if got := CanonicalizeURL("https://www.bilibili.com/video/BV1xx411c7mD?p=1&t=90"); got != "https://www.bilibili.com/video/BV1xx411c7mD" {
		t.Fatalf("expected ?p=1 normalized away, got %q", got)
	}
}

func TestBilibiliSidecarExtractTimestampFocusAndUnsupported(t *testing.T) {
	var extractHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/extract" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req sidecarExtractReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Platform != "bilibili" {
			t.Errorf("unexpected platform: %q", req.Platform)
		}
		if req.Cookies["bilibili"] != "SESSDATA=demo" {
			t.Errorf("expected bilibili cookie forwarded, got %+v", req.Cookies)
		}
		if strings.Contains(req.URL, "unsupported") {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "unsupported page", "unsupported": true})
			return
		}
		extractHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"platform":       "bilibili",
			"url":            req.URL,
			"canonical_url":  "https://www.bilibili.com/video/BV1TestWbi999?p=2",
			"title":          "2026 显卡横评实测 (P2: 游戏功耗实测)",
			"author":         "硬件老哥 / 数据小哥",
			"summary":        "全网最详细的能耗比横评",
			"ai_summary":     "本期P2实测4K游戏功耗，新卡满载220W比上代低25%。",
			"pinned_comment": "勘误：表格第3行功耗应为218W，完整Excel见简介",
			"top_comments":   "热评(热心课代表): 省流：220W性能追平上代旗舰",
			"argue_msg":      "测试样本为工程样卡，零售版以正式发布为准",
			"stats":          "25.0万播放 · 3200弹幕 · 1.8万赞 · 1.2万藏",
			"published_at":   "2026-10-09",
			"duration_sec":   500,
			"cover_url":      "//i0.hdslb.com/bfs/archive/cover.jpg",
			"bvid":           "BV1TestWbi999",
			"cid":            1002,
			"has_subtitles":  true,
			"raw_text":       "Bilibili BV1TestWbi999\nTitle: 2026 显卡横评实测\n\nSubtitles (中文):\n[00:05] 欢迎回到P2游戏实测环节\n[02:05] 重点来了，这里测得满载功耗只有220瓦\n[07:40] 最终总结推荐等双十一降价入手",
		})
	}))
	defer srv.Close()

	svc := NewService(Options{
		SidecarURL:     srv.URL,
		BilibiliCookie: "SESSDATA=demo",
		Timeout:        5 * time.Second,
		CacheTTL:       5 * time.Minute,
	})

	ctx := context.Background()
	res, err := svc.Parse(ctx, "https://www.bilibili.com/video/BV1TestWbi999?p=2", ParseOptions{Deep: true})
	if err != nil {
		t.Fatalf("parse bilibili video via sidecar failed: %v", err)
	}
	if res.CanonicalURL != "https://www.bilibili.com/video/BV1TestWbi999?p=2" || res.VideoBvid != "BV1TestWbi999" || res.VideoCid != 1002 {
		t.Fatalf("unexpected canonical/ids: %+v", res)
	}
	if res.CoverURL != "https://i0.hdslb.com/bfs/archive/cover.jpg" || !res.HasTranscript {
		t.Fatalf("unexpected cover/transcript: cover=%q has=%v", res.CoverURL, res.HasTranscript)
	}
	groupCard := res.FormatForGroupText()
	if !strings.Contains(groupCard, "提示:") || !strings.Contains(groupCard, "要点:") || !strings.Contains(groupCard, "UP置顶:") {
		t.Fatalf("unexpected structured group card:\n%s", groupCard)
	}

	// Second request with ?t=2m10s hits cache (0 extra sidecar calls) and injects timestamp focus.
	resTS, err := svc.Parse(ctx, "https://www.bilibili.com/video/BV1TestWbi999?p=2&t=2m10s", ParseOptions{Deep: true})
	if err != nil {
		t.Fatalf("cached parse with ?t failed: %v", err)
	}
	if extractHits.Load() != 1 {
		t.Fatalf("expected 1 sidecar call (cached), got %d", extractHits.Load())
	}
	if !strings.Contains(resTS.Summary, "[空降定位 02:10]") || !strings.Contains(resTS.Summary, "220瓦") {
		t.Fatalf("expected timestamp focus in summary, got %q", resTS.Summary)
	}

	// 422 unsupported maps cleanly to ErrUnsupportedContent.
	if _, err := svc.Parse(ctx, "https://www.bilibili.com/video/unsupported", ParseOptions{}); !errors.Is(err, ErrUnsupportedContent) {
		t.Fatalf("expected ErrUnsupportedContent on 422 unsupported, got %v", err)
	}
}

func TestSidecarBilibiliMediaVideoAudioAndTooLarge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/media" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req sidecarMediaReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.MaxBytes <= 10 {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(`{"error":"exceeds max_bytes"}`))
			return
		}
		if req.Kind == "audio" {
			w.Header().Set("Content-Type", "audio/mp4")
			w.Header().Set("X-Filename", req.BVID+".m4a")
			_, _ = w.Write([]byte("FAKE_LOW_BITRATE_AUDIO_STREAM"))
			return
		}
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("X-Filename", req.BVID+".mp4")
		_, _ = w.Write([]byte("MP4_480P_OK_PAYLOAD"))
	}))
	defer srv.Close()

	svc := NewService(Options{SidecarURL: srv.URL, Timeout: 5 * time.Second})
	ctx := context.Background()

	// 1. Video download OK
	data, err := svc.FetchBilibiliVideoMP4(ctx, "BV1VidTest01", 888, 1<<20)
	if err != nil || string(data) != "MP4_480P_OK_PAYLOAD" {
		t.Fatalf("FetchBilibiliVideoMP4: data=%q err=%v", string(data), err)
	}

	// 2. 413 Request Entity Too Large -> ErrVideoTooLarge
	if _, err := svc.FetchBilibiliVideoMP4(ctx, "BV1VidTest01", 888, 10); !errors.Is(err, ErrVideoTooLarge) {
		t.Fatalf("expected ErrVideoTooLarge on 413, got %v", err)
	}

	// 3. Audio download OK with X-Filename
	audio, fname, err := svc.FetchBilibiliAudio(ctx, "BV1NoSub12345", 555, 1<<20)
	if err != nil || string(audio) != "FAKE_LOW_BITRATE_AUDIO_STREAM" || fname != "BV1NoSub12345.m4a" {
		t.Fatalf("FetchBilibiliAudio: fname=%q body=%q err=%v", fname, string(audio), err)
	}
}

func TestBilibiliTimestampStrippedBeforeSidecarAndNoCachePollution(t *testing.T) {
	var seenSidecarURLs []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req sidecarExtractReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		seenSidecarURLs = append(seenSidecarURLs, req.URL)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"platform":      "bilibili",
			"url":           req.URL,
			"canonical_url": "https://www.bilibili.com/video/BV1TsClean999?p=2",
			"title":         "时间戳测试视频",
			"summary":       "原视频摘要",
			"raw_text":      "Bilibili BV1TsClean999\n\nSubtitles (中文):\n[02:05] 关键段落内容在这里",
			"bvid":          "BV1TsClean999",
			"cid":           2002,
			"has_subtitles": true,
		})
	}))
	defer srv.Close()

	svc := NewService(Options{SidecarURL: srv.URL, Timeout: 5 * time.Second, CacheTTL: 5 * time.Minute})
	ctx := context.Background()

	// First request has ?t=125&start_progress=125000: sidecar must receive timestamp-free URL,
	// result must contain timestamp focus ONCE, and canonical cache must remain timestamp-neutral.
	resTS, err := svc.Parse(ctx, "https://www.bilibili.com/video/BV1TsClean999?p=2&t=125&start_progress=125000", ParseOptions{Deep: true})
	if err != nil {
		t.Fatalf("parse with ?t failed: %v", err)
	}
	if len(seenSidecarURLs) != 1 || strings.Contains(seenSidecarURLs[0], "t=") || strings.Contains(seenSidecarURLs[0], "start_progress=") {
		t.Fatalf("expected sidecar URL stripped of t/start_progress, got %v", seenSidecarURLs)
	}
	if strings.Count(resTS.Summary, "[空降定位 02:05]") != 1 {
		t.Fatalf("expected exactly one timestamp tag in summary, got %q", resTS.Summary)
	}
	if strings.Count(resTS.RawText, "Requested Timestamp Focus (02:05):") != 1 {
		t.Fatalf("expected exactly one timestamp focus block in raw_text, got %q", resTS.RawText)
	}

	// Second request without ?t= hits cache and must NOT be polluted by the earlier ?t=125 request.
	resPlain, err := svc.Parse(ctx, "https://www.bilibili.com/video/BV1TsClean999?p=2", ParseOptions{Deep: true})
	if err != nil {
		t.Fatalf("plain cached parse failed: %v", err)
	}
	if len(seenSidecarURLs) != 1 {
		t.Fatalf("expected cache hit (1 sidecar call), got %d", len(seenSidecarURLs))
	}
	if strings.Contains(resPlain.Summary, "[空降定位") || strings.Contains(resPlain.RawText, "Requested Timestamp Focus") {
		t.Fatalf("canonical cache was polluted by ?t=: summary=%q raw=%q", resPlain.Summary, resPlain.RawText)
	}

	// Calling applyBilibiliTimestampFocus twice must be idempotent.
	applyBilibiliTimestampFocus(resTS, 125)
	if strings.Count(resTS.Summary, "[空降定位 02:05]") != 1 || strings.Count(resTS.RawText, "Requested Timestamp Focus (02:05):") != 1 {
		t.Fatalf("expected idempotent applyBilibiliTimestampFocus, got summary=%q raw=%q", resTS.Summary, resTS.RawText)
	}
}
