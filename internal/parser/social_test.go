package parser

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestSidecarSocialPlatforms(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/extract" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req sidecarExtractReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch req.Platform {
		case "douyin":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":     "douyin",
				"url":          req.URL,
				"title":        "超绝实测无水印视频 #科技",
				"author":       "测试达人",
				"summary":      "超绝实测无水印视频 #科技",
				"stats":        "1.3万赞 · 430评",
				"duration_sec": 42,
				"cover_url":    "https://p3.douyinpic.com/cover.jpg",
				"video":        map[string]any{"url": "https://aweme.snssdk.com/aweme/v1/play/?video_id=v01", "duration_sec": 42, "width": 1080, "height": 1920},
			})
		case "xiaohongshu":
			if !strings.Contains(req.URL, "xsec_token=tok_abc123") {
				t.Errorf("expected raw xsec_token forwarded to sidecar, got %q", req.URL)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":      "xiaohongshu",
				"canonical_url": "https://www.xiaohongshu.com/explore/66a1b2c3d4e5f60708091011",
				"title":         "京都三天暴走攻略",
				"author":        "旅行喵",
				"summary":       "干货分享，记得收藏！",
				"stats":         "图文 2张 · 2345赞 · 1.5万藏",
				"images": []map[string]any{
					{"url": "http://sns-webpic-qc.xhscdn.com/img1.jpg", "width": 1080, "height": 1440},
					{"url": "https://sns-webpic-qc.xhscdn.com/img2.jpg", "width": 1080, "height": 1440},
				},
			})
		case "weibo":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":      "weibo",
				"title":         "科技博主A 的微博",
				"author":        "科技博主A",
				"summary":       "太强了！必须转发学习 | 原帖重磅发布",
				"stats":         "320赞 · 45评 · 67转",
				"repost_author": "官方号",
				"repost_text":   "原帖重磅发布 #AI#",
				"images": []map[string]any{
					{"url": "https://wx1.sinaimg.cn/large/p1.jpg"},
					{"url": "https://wx2.sinaimg.cn/large/p2.jpg"},
				},
			})
		case "kuaishou":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":     "kuaishou",
				"title":        "快手实测视频",
				"author":       "老铁A",
				"duration_sec": 18,
				"cover_url":    "https://ks.cdn/c.jpg",
				"video":        map[string]any{"url": "https://ks.cdn/v.mp4", "duration_sec": 18},
			})
		case "netease":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":  "netease",
				"title":     "晴天",
				"author":    "周杰伦",
				"summary":   "专辑：叶惠美",
				"cover_url": "http://p1.music.126.net/cover.jpg",
				"images":    []map[string]any{{"url": "http://p1.music.126.net/cover.jpg"}},
			})
		case "twitter":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform": "twitter",
				"author":   "Dev (@dev_x)",
				"title":    "Dev (@dev_x) 的推文",
				"summary":  "Sidecar tweet extraction works!",
				"stats":    "♥500 · 附1图",
				"images":   []map[string]any{{"url": "https://pbs.twimg.com/media/img1.jpg", "width": 1200, "height": 800}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	svc := NewService(Options{
		SidecarURL:      srv.URL,
		PlatformCookies: map[string]string{"weibo": "SUB=demo"},
		Timeout:         5 * time.Second,
	})
	ctx := context.Background()

	// 1. Douyin
	dy, err := svc.Parse(ctx, "https://www.douyin.com/video/7345678901234567890", ParseOptions{})
	if err != nil || dy.Platform != "douyin" || dy.Author != "测试达人" || dy.DurationSec != 42 || dy.Video == nil || strings.Contains(dy.Video.URL, "playwm") {
		t.Fatalf("unexpected douyin result: %+v err=%v", dy, err)
	}

	// 2. Xiaohongshu (xsec_token forwarded to sidecar, stripped in CanonicalizeURL)
	xhsURL := "https://www.xiaohongshu.com/explore/66a1b2c3d4e5f60708091011?xsec_token=tok_abc123&xsec_source=pc_feed"
	if canon := CanonicalizeURL(xhsURL); canon != "https://www.xiaohongshu.com/explore/66a1b2c3d4e5f60708091011" {
		t.Fatalf("expected xsec_token stripped in CanonicalizeURL, got %q", canon)
	}
	xhs, err := svc.Parse(ctx, xhsURL, ParseOptions{})
	if err != nil || xhs.Platform != "xiaohongshu" || len(xhs.Images) != 2 || xhs.Images[0].URL != "https://sns-webpic-qc.xhscdn.com/img1.jpg" {
		t.Fatalf("unexpected xhs result: %+v err=%v", xhs, err)
	}

	// 3. Weibo with repost + images
	wb, err := svc.Parse(ctx, "https://weibo.com/12345678/Oabc12345", ParseOptions{})
	if err != nil || wb.Platform != "weibo" || wb.Repost == nil || wb.Repost.Author != "官方号" || len(wb.Images) != 2 {
		t.Fatalf("unexpected weibo result: %+v err=%v", wb, err)
	}
	wb2, err := svc.Parse(ctx, "https://weibo.com/2/detail/5099887766554433", ParseOptions{})
	if err != nil || wb2.Platform != "weibo" {
		t.Fatalf("unexpected weibo /2/detail/ result: %+v err=%v", wb2, err)
	}

	// 4. Kuaishou
	ks, err := svc.Parse(ctx, "https://www.kuaishou.com/short-video/3xtest999", ParseOptions{})
	if err != nil || ks.Platform != "kuaishou" || ks.Video == nil || ks.Video.URL != "https://ks.cdn/v.mp4" || ks.DurationSec != 18 {
		t.Fatalf("unexpected kuaishou result: %+v err=%v", ks, err)
	}

	// 5. Netease
	ne, err := svc.Parse(ctx, "https://music.163.com/song?id=186016", ParseOptions{})
	if err != nil || ne.Platform != "netease" || ne.Title != "晴天" || ne.Author != "周杰伦" || len(ne.Images) != 1 {
		t.Fatalf("unexpected netease result: %+v err=%v", ne, err)
	}

	// 6. Twitter via sidecar
	tw, err := svc.Parse(ctx, "https://x.com/dev_x/status/1234567890", ParseOptions{})
	if err != nil || tw.Platform != "twitter" || len(tw.Images) != 1 || !strings.Contains(tw.Summary, "Sidecar tweet") {
		t.Fatalf("unexpected twitter sidecar result: %+v err=%v", tw, err)
	}
}

func TestExtractTwitterRichMediaAndBareShortLinks(t *testing.T) {
	// Tests native FxTwitter gjson fallback when SidecarURL is unset!
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 200,
			"tweet": map[string]any{
				"text":       "Check out these benchmarks!",
				"created_at": "2026-11-28",
				"likes":      500,
				"author":     map[string]any{"name": "Dev", "screen_name": "dev_x"},
				"media": map[string]any{
					"photos": []map[string]any{
						{"url": "https://pbs.twimg.com/media/img1.jpg", "width": 1200, "height": 800},
						{"url": "https://pbs.twimg.com/media/img2.jpg", "width": 1200, "height": 800},
					},
				},
			},
		})
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, TwitterAPIBase: srv.URL, Timeout: 5 * time.Second})
	res, err := svc.Parse(context.Background(), "https://x.com/dev_x/status/1234567890", ParseOptions{})
	if err != nil {
		t.Fatalf("Parse twitter fallback: %v", err)
	}
	if len(res.Images) != 2 || res.CoverURL != "https://pbs.twimg.com/media/img1.jpg" {
		t.Fatalf("expected 2 twitter images, got %+v", res.Images)
	}

	// Verify schemeless Douyin & Xiaohongshu share text extraction.
	msg := &model.Message{
		Parts: []model.Part{{
			Kind: model.PartText,
			Text: "7.82 复制打开抖音，看看【测试】 v.douyin.com/iRNBho6u/ 和小红书 xhslink.com/a/XyZ123 复制",
		}},
	}
	links := ExtractURLs(msg, 4, nil, nil)
	if len(links) != 2 {
		t.Fatalf("expected 2 schemeless short links, got %+v", links)
	}
	if links[0].URL != "https://v.douyin.com/iRNBho6u/" || links[1].URL != "https://xhslink.com/a/XyZ123" {
		t.Fatalf("unexpected extracted short links: %+v", links)
	}
}

func TestRenderLinkCardPNG(t *testing.T) {
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	if _, err := os.Stat(fontPath); err != nil {
		t.Skipf("font asset not found at %s: %v", fontPath, err)
	}

	img := image.NewRGBA(image.Rect(0, 0, 120, 80))
	for y := range 80 {
		for x := range 120 {
			img.SetRGBA(x, y, color.RGBA{40, 120, 220, 255})
		}
	}
	var coverBuf bytes.Buffer
	_ = png.Encode(&coverBuf, img)

	res := &Result{
		Platform:    "xiaohongshu",
		Title:       "京都红叶季 3 天 2 晚极速攻略（含避坑清单）",
		Author:      "旅行喵",
		Stats:       "图文 6张 · 2.3万赞 · 1.5万藏",
		PublishedAt: "2026-11-28",
		Summary:     "早上七点前到清水寺基本不用排队，下午转去永观堂看夜枫，记得穿防滑鞋。",
		Images:      make([]MediaAsset, 6),
		Repost: &Result{
			Author:  "原攻略作者",
			Summary: "补充：JR 关西广域周游券今年涨价了，短途直接刷西瓜卡更划算。",
		},
	}

	out, err := RenderLinkCard(res, coverBuf.Bytes(), fontPath)
	if err != nil {
		t.Fatalf("RenderLinkCard failed: %v", err)
	}
	dec, format, err := image.Decode(bytes.NewReader(out))
	if err != nil || format != "png" {
		t.Fatalf("expected valid PNG output, got format=%q err=%v", format, err)
	}
	if dec.Bounds().Dx() != 820 || dec.Bounds().Dy() < 300 {
		t.Fatalf("unexpected PNG dimensions: %v", dec.Bounds())
	}
}

func TestVideoPlatformRoutingCacheDeepAndFetchMediaGuards(t *testing.T) {
	var extractHits atomic.Int32
	var seenPlatforms []string
	var sawSidecarMedia atomic.Int32
	var leakedInternalHdr atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/extract":
			extractHits.Add(1)
			var req sidecarExtractReq
			_ = json.NewDecoder(r.Body).Decode(&req)
			seenPlatforms = append(seenPlatforms, req.Platform)
			switch req.Platform {
			case "xiaohongshu":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"platform":      "xiaohongshu",
					"canonical_url": "https://www.xiaohongshu.com/explore/6b2cc977000000001300b8dd",
					"title":         "小红书实测",
					"summary":       "带 token 的笔记",
					"raw_text":      "Full XHS Content",
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"platform":      req.Platform,
					"canonical_url": req.URL,
					"title":         req.Platform + " title",
					"summary":       req.Platform + " summary",
				})
			}
		case "/media":
			sawSidecarMedia.Add(1)
			w.Header().Set("Content-Type", "video/mp4")
			_, _ = w.Write([]byte("REMUXED_MP4_OK"))
		case "/html-as-video":
			if r.Header.Get("X-Sidecar-Fetch") != "" {
				leakedInternalHdr.Store(true)
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<!DOCTYPE html><html><body>Access Denied</body></html>"))
		case "/m3u8-body":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-TARGETDURATION:10\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	svc := NewService(Options{SidecarURL: srv.URL, AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	ctx := context.Background()

	// 1. youtu.be canonicalization + routing to youtube sidecar without hitting remote youtu.be.
	if got := CanonicalizeURL("https://youtu.be/dQw4w9WgXcQ?si=track"); got != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" {
		t.Fatalf("unexpected youtu.be canonical URL: %q", got)
	}
	for _, tc := range []struct {
		url      string
		wantPlat string
	}{
		{"https://youtu.be/dQw4w9WgXcQ", "youtube"},
		{"https://www.youtube.com/shorts/abc12345678", "youtube"},
		{"https://www.tiktok.com/@user/video/7123456789012345678", "tiktok"},
		{"https://m.bilibili.com/dynamic/1285347964994191382", "bilibili"},
		{"https://www.douyin.com/jingxuan?modal_id=7709259054933232932", "douyin"},
		{"https://weibo.com/tv/show/1034:5012345678901234", "weibo"},
	} {
		res, err := svc.Parse(ctx, tc.url, ParseOptions{})
		if err != nil || res == nil || res.Platform != tc.wantPlat {
			t.Fatalf("Parse(%s): got res=%+v err=%v, want platform=%s", tc.url, res, err, tc.wantPlat)
		}
	}

	// 2. Xiaohongshu shallow parse caches as deep so follow-up Deep read_source on token-less CanonicalURL hits cache!
	before := extractHits.Load()
	x1, err := svc.Parse(ctx, "https://www.xiaohongshu.com/discovery/item/6b2cc977000000001300b8dd?xsec_token=abc&xsec_source=pc", ParseOptions{Deep: false})
	if err != nil || x1.CanonicalURL != "https://www.xiaohongshu.com/explore/6b2cc977000000001300b8dd" {
		t.Fatalf("xhs shallow parse failed: res=%+v err=%v", x1, err)
	}
	x2, err := svc.Parse(ctx, x1.CanonicalURL, ParseOptions{Deep: true})
	if err != nil || x2.RawText != "Full XHS Content" {
		t.Fatalf("xhs deep cache hit failed: res=%+v err=%v", x2, err)
	}
	if extractHits.Load() != before+1 {
		t.Fatalf("expected XHS deep parse to reuse shallow cache without re-fetching token-less URL, hits=%d", extractHits.Load()-before)
	}

	// 3. FetchMedia rejects HTML / #EXTM3U payloads and falls back to sidecar /media;
	// X-Sidecar-Fetch routes directly to sidecar without hitting origin URL.
	for _, asset := range []MediaAsset{
		{Kind: MediaVideo, URL: srv.URL + "/html-as-video"},
		{Kind: MediaVideo, URL: srv.URL + "/m3u8-body"},
		{Kind: MediaVideo, URL: srv.URL + "/html-as-video", Headers: map[string]string{"X-Sidecar-Fetch": "1"}},
	} {
		data, ferr := svc.FetchMedia(ctx, asset, 1<<20)
		if ferr != nil || string(data) != "REMUXED_MP4_OK" {
			t.Fatalf("FetchMedia(%s): got data=%q err=%v", asset.URL, string(data), ferr)
		}
	}
	if sawSidecarMedia.Load() != 3 {
		t.Fatalf("expected 3 sidecar /media fallbacks, got %d", sawSidecarMedia.Load())
	}
	if leakedInternalHdr.Load() {
		t.Fatal("internal X-Sidecar-Fetch header must never leak to origin")
	}
}
