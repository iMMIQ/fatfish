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
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestExtractDouyinVideoAndWatermarkRemoval(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/share/video/7345678901234567890/" {
			html := `<html><head><script>window._ROUTER_DATA = {"loaderData":{"video_(id)/page":{"videoInfoRes":{"item_list":[{"aweme_id":"7345678901234567890","desc":"超绝实测无水印视频 #科技","create_time":1730000000,"duration":42000,"author":{"nickname":"测试达人"},"statistics":{"digg_count":12500,"comment_count":430,"collect_count":890,"share_count":210},"video":{"play_addr":{"url_list":["https://aweme.snssdk.com/aweme/v1/playwm/?video_id=v01"]},"cover":{"url_list":["https://p3.douyinpic.com/cover.jpg"]},"width":1080,"height":1920}}]}}}};</script></head><body></body></html>`
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(html))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetDouyinShareBaseForTest(srv.URL)

	res, err := svc.Parse(context.Background(), "https://www.douyin.com/video/7345678901234567890", ParseOptions{})
	if err != nil {
		t.Fatalf("Parse douyin video: %v", err)
	}
	if res.Platform != "douyin" {
		t.Fatalf("platform = %q, want douyin", res.Platform)
	}
	if res.Author != "测试达人" {
		t.Fatalf("author = %q", res.Author)
	}
	if res.DurationSec != 42 {
		t.Fatalf("duration = %d, want 42", res.DurationSec)
	}
	if res.Video == nil || !strings.Contains(res.Video.URL, "/play/") || strings.Contains(res.Video.URL, "playwm") {
		t.Fatalf("expected watermark-free /play/ video URL, got %+v", res.Video)
	}
	if res.CoverURL != "https://p3.douyinpic.com/cover.jpg" {
		t.Fatalf("cover = %q", res.CoverURL)
	}
	if !strings.Contains(res.Stats, "1.2万赞") && !strings.Contains(res.Stats, "1.3万赞") {
		t.Fatalf("stats = %q", res.Stats)
	}
}

func TestExtractXiaohongshuInitialStateWithUndefined(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("xsec_token") != "tok_abc123" {
			t.Errorf("expected xsec_token to be preserved, got query=%q", r.URL.RawQuery)
		}
		html := `<html><head><script>window.__INITIAL_STATE__={"note":{"noteDetailMap":{"66a1b2c3d4e5f60708091011":{"note":{"noteId":"66a1b2c3d4e5f60708091011","type":"normal","title":"京都三天暴走攻略","desc":"干货分享，记得收藏！","time":1730000000000,"ipLocation":"浙江","unused":undefined,"user":{"nickname":"旅行喵"},"interactInfo":{"likedCount":"2345","collectedCount":"1.5万","commentCount":88},"tagList":[{"name":"京都"},{"name":"自由行"}],"imageList":[{"urlDefault":"http://sns-webpic-qc.xhscdn.com/img1.jpg","width":1080,"height":1440},{"urlPre":"https://sns-webpic-qc.xhscdn.com/img2.jpg","width":1080,"height":1440}]}}}}}</script></head><body></body></html>`
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(html))
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	u, _ := url.Parse(srv.URL + "/explore/66a1b2c3d4e5f60708091011?xsec_token=tok_abc123&xsec_source=pc_feed")
	res, err := svc.extractXiaohongshu(context.Background(), svc.fastClient, u, u.String(), "")
	if err != nil {
		t.Fatalf("extractXiaohongshu: %v", err)
	}
	if res.Platform != "xiaohongshu" || res.Title != "京都三天暴走攻略" || res.Author != "旅行喵" {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.CanonicalURL != "https://www.xiaohongshu.com/explore/66a1b2c3d4e5f60708091011" {
		t.Fatalf("canonical URL should drop xsec_token for dedup, got %q", res.CanonicalURL)
	}
	if len(res.Images) != 2 || res.Images[0].URL != "https://sns-webpic-qc.xhscdn.com/img1.jpg" {
		t.Fatalf("unexpected images: %+v", res.Images)
	}
	if !strings.Contains(res.Stats, "图文 2张") || !strings.Contains(res.Stats, "1.5万藏") {
		t.Fatalf("unexpected stats: %q", res.Stats)
	}
}

func TestExtractWeiboWithRepostAndMedia(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/statuses/show" && r.URL.Query().Get("id") == "Oabc12345" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": 1,
				"data": map[string]any{
					"id":              "501234567890",
					"bid":             "Oabc12345",
					"mid":             "501234567890",
					"created_at":      "Sat Nov 28 12:00:00 +0800 2026",
					"text":            "太强了！<br/>必须转发学习",
					"region_name":     "发布于 上海",
					"user":            map[string]any{"screen_name": "科技博主A"},
					"attitudes_count": 320,
					"comments_count":  45,
					"reposts_count":   67,
					"retweeted_status": map[string]any{
						"id":   "501234560000",
						"text": "原帖重磅发布<a href='#'>#AI#</a>",
						"user": map[string]any{"screen_name": "官方号"},
						"pics": []map[string]any{
							{"url": "http://wx1.sinaimg.cn/orj360/p1.jpg", "large": map[string]any{"url": "https://wx1.sinaimg.cn/large/p1.jpg"}},
							{"url": "https://wx2.sinaimg.cn/large/p2.jpg"},
						},
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetWeiboMobileBaseForTest(srv.URL)

	res, err := svc.Parse(context.Background(), "https://weibo.com/12345678/Oabc12345", ParseOptions{})
	if err != nil {
		t.Fatalf("Parse weibo: %v", err)
	}
	if res.Platform != "weibo" || res.Author != "科技博主A" {
		t.Fatalf("unexpected header: %+v", res)
	}
	if res.Repost == nil || res.Repost.Author != "官方号" {
		t.Fatalf("expected repost from 官方号, got %+v", res.Repost)
	}
	if len(res.Images) != 2 || res.Images[0].URL != "https://wx1.sinaimg.cn/large/p1.jpg" {
		t.Fatalf("expected inherited repost images, got %+v", res.Images)
	}
	if !strings.Contains(res.Summary, "太强了") || !strings.Contains(res.Summary, "原帖重磅发布") {
		t.Fatalf("unexpected summary: %q", res.Summary)
	}
}

func TestExtractKuaishouAndNetease(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/short-video/3xtest999":
			html := `<html><script>window.INIT_STATE = {"page":{"photo":{"photoId":"3xtest999","caption":"快手实测视频","userName":"老铁A","duration":18000,"likeCount":666,"viewCount":12000,"coverUrl":"https://ks.cdn/c.jpg","photoUrl":"https://ks.cdn/v.mp4"}}};</script></html>`
			_, _ = w.Write([]byte(html))
		case "/api/song/detail/":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"songs": []map[string]any{{
					"name":     "晴天",
					"duration": 269000,
					"artists":  []map[string]any{{"name": "周杰伦"}},
					"album":    map[string]any{"name": "叶惠美", "picUrl": "http://p1.music.126.net/cover.jpg"},
				}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetNeteaseAPIBaseForTest(srv.URL)

	ku, _ := url.Parse(srv.URL + "/short-video/3xtest999")
	kres, err := svc.extractKuaishou(context.Background(), svc.fastClient, ku, ku.String(), "")
	if err != nil {
		t.Fatalf("extractKuaishou: %v", err)
	}
	if kres.Platform != "kuaishou" || kres.Video == nil || kres.Video.URL != "https://ks.cdn/v.mp4" || kres.DurationSec != 18 {
		t.Fatalf("unexpected kuaishou result: %+v", kres)
	}

	nres, err := svc.Parse(context.Background(), "https://music.163.com/song?id=186016", ParseOptions{})
	if err != nil {
		t.Fatalf("Parse netease: %v", err)
	}
	if nres.Platform != "netease" || nres.Title != "晴天" || nres.Author != "周杰伦" || len(nres.Images) != 1 {
		t.Fatalf("unexpected netease result: %+v", nres)
	}
}

func TestExtractTwitterRichMediaAndBareShortLinks(t *testing.T) {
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
		t.Fatalf("Parse twitter: %v", err)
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

	// Generate a tiny in-memory PNG cover to test cover decoding & scaling.
	img := image.NewRGBA(image.Rect(0, 0, 120, 80))
	for y := 0; y < 80; y++ {
		for x := 0; x < 120; x++ {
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

func TestExtractXiaohongshuMobileNoteDataAndVideo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("User-Agent"), "iPhone") {
			t.Errorf("expected mobile UA for Xiaohongshu SSR, got %q", r.Header.Get("User-Agent"))
		}
		switch r.URL.Path {
		case "/discovery/item/6b01234567890abcdef12345":
			html := `<html><head><title>小红书</title><script>window.__INITIAL_STATE__={"noteData":{"data":{"noteData":{"noteId":"6b01234567890abcdef12345","type":"normal","title":"高铁直达实测","desc":"周末出行体验 #高铁[话题]##旅行[话题]# 干货满满","time":1730000000000,"user":{"nickName":"旅行达人"},"interactInfo":{"likedCount":"350","collectedCount":"81","commentCount":"73"},"imageList":[{"url":"http://sns-webpic-qc.xhscdn.com/p1.jpg","width":1080,"height":1440},{"url":"http://sns-webpic-qc.xhscdn.com/p2.jpg","width":1080,"height":1440}]}}}}</script></head></html>`
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(html))
		case "/discovery/item/6b09999999999abcdef12345":
			html := `<html><head><script>window.__INITIAL_STATE__={"noteData":{"data":{"noteData":{"noteId":"6b09999999999abcdef12345","type":"video","title":"短视频实测","desc":"测试视频流","user":{"nickName":"视频博主"},"video":{"media":{"video":{"duration":74},"stream":{"h264":[{"width":720,"height":1280,"videoDuration":73800,"masterUrl":"http://sns-video-v6.xhscdn.com/demo.mp4"}]}}}}}}}</script></head></html>`
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(html))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	u1, _ := url.Parse(srv.URL + "/discovery/item/6b01234567890abcdef12345?xsec_token=tok1")
	res1, err := svc.extractXiaohongshu(context.Background(), svc.fastClient, u1, u1.String(), "")
	if err != nil {
		t.Fatalf("extractXiaohongshu mobile gallery: %v", err)
	}
	if res1.Author != "旅行达人" || len(res1.Images) != 2 || res1.Images[0].URL != "https://sns-webpic-qc.xhscdn.com/p1.jpg" {
		t.Fatalf("unexpected mobile gallery result: %+v", res1)
	}
	if strings.Contains(res1.Summary, "[话题]") || !strings.Contains(res1.Summary, "#高铁") {
		t.Fatalf("expected [话题] cleaned from summary, got %q", res1.Summary)
	}

	u2, _ := url.Parse(srv.URL + "/discovery/item/6b09999999999abcdef12345?xsec_token=tok2")
	res2, err := svc.extractXiaohongshu(context.Background(), svc.fastClient, u2, u2.String(), "")
	if err != nil {
		t.Fatalf("extractXiaohongshu mobile video: %v", err)
	}
	if res2.DurationSec != 74 || res2.Video == nil || res2.Video.URL != "https://sns-video-v6.xhscdn.com/demo.mp4" {
		t.Fatalf("unexpected mobile video result: %+v", res2)
	}
}

func TestExtractWeiboPrefixedDetailPath(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/statuses/show" && r.URL.Query().Get("id") == "5099887766554433" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": 1,
				"data": map[string]any{
					"id":              "5099887766554433",
					"mid":             "5099887766554433",
					"text":            "前缀路径详情页解析测试",
					"user":            map[string]any{"screen_name": "测试大V"},
					"attitudes_count": 42,
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetWeiboMobileBaseForTest(srv.URL)

	res, err := svc.Parse(context.Background(), "https://weibo.com/2/detail/5099887766554433", ParseOptions{})
	if err != nil {
		t.Fatalf("Parse weibo /2/detail/: %v", err)
	}
	if res.Platform != "weibo" || res.Author != "测试大V" || !strings.Contains(res.Summary, "前缀路径详情页解析测试") {
		t.Fatalf("unexpected weibo result: %+v", res)
	}
}

func TestExtractDouyinSSRFallbackWhenRouterDataMissingVideoInfo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/share/video/7712345678901234567/" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if strings.Contains(r.Header.Get("User-Agent"), "Googlebot") {
			_, _ = w.Write([]byte(`<html><head>
				<title>严苛训练实拍 #科幻测试 - 抖音</title>
				<meta name="description" content="严苛训练实拍 #科幻测试 - 测试官方号于20261201发布在抖音，已经收获了12.3万个喜欢，来抖音，记录美好生活！"/>
				<meta name="lark:url:video_title" content="严苛训练实拍 #科幻测试 - 抖音"/>
				<meta name="lark:url:video_cover_image_url" content="https://p3-pc-sign.douyinpic.com/cover_demo.jpg"/>
			</head><body></body></html>`))
			return
		}
		// Standard mobile UA now returns _ROUTER_DATA without videoInfoRes.
		_, _ = w.Write([]byte(`<html><head><title>在抖音记录美好生活 - 抖音</title><script>window._ROUTER_DATA = {"loaderData":{"video_layout":null,"video_(id)/page":{"itemId":"7712345678901234567","renderInSSR":1}}};</script></head><body></body></html>`))
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetDouyinShareBaseForTest(srv.URL)

	res, err := svc.Parse(context.Background(), "https://www.douyin.com/video/7712345678901234567", ParseOptions{})
	if err != nil {
		t.Fatalf("Parse douyin SSR fallback: %v", err)
	}
	if res.Platform != "douyin" || res.Title != "严苛训练实拍 #科幻测试" || res.Author != "测试官方号" {
		t.Fatalf("unexpected douyin fallback result: %+v", res)
	}
	if res.PublishedAt != "2026-12-01" || !strings.Contains(res.Stats, "12.3万赞") || res.CoverURL != "https://p3-pc-sign.douyinpic.com/cover_demo.jpg" {
		t.Fatalf("unexpected douyin fallback meta: pub=%q stats=%q cover=%q", res.PublishedAt, res.Stats, res.CoverURL)
	}
}
