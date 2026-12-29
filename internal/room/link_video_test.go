package room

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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
)

type orderedMediaTransport struct {
	mockTransport
	mu           sync.Mutex
	events       []string
	textDelay    time.Duration
	videoBytes   []byte
	forwardNodes []transport.ForwardNode
	reactions    []string
	sentImages   [][]byte
	doneCh       chan struct{}
	doneOnce     sync.Once
}

func (o *orderedMediaTransport) SendText(_ context.Context, _ model.ChannelID, text string, _ transport.SendOptions) (string, error) {
	if o.textDelay > 0 {
		time.Sleep(o.textDelay)
	}
	o.mu.Lock()
	o.events = append(o.events, "text:"+text)
	o.mu.Unlock()
	o.sentTexts.Add(1)
	return "txt1", nil
}

func (o *orderedMediaTransport) SendImage(_ context.Context, _ model.ChannelID, imgBytes []byte, _ string, _ transport.SendOptions) (string, error) {
	o.mu.Lock()
	o.events = append(o.events, "image")
	o.sentImages = append(o.sentImages, append([]byte(nil), imgBytes...))
	o.mu.Unlock()
	return "img1", nil
}

func (o *orderedMediaTransport) SendForward(_ context.Context, _ model.ChannelID, nodes []transport.ForwardNode, _ string) (string, error) {
	o.mu.Lock()
	o.events = append(o.events, "forward")
	o.forwardNodes = append([]transport.ForwardNode(nil), nodes...)
	o.mu.Unlock()
	o.doneOnce.Do(func() {
		if o.doneCh != nil {
			close(o.doneCh)
		}
	})
	return "fwd1", nil
}

func (o *orderedMediaTransport) SendReaction(_ context.Context, _ model.ChannelID, msgID, emojiID string) error {
	o.mu.Lock()
	o.reactions = append(o.reactions, msgID+":"+emojiID)
	o.mu.Unlock()
	return nil
}

func (o *orderedMediaTransport) SendVideo(_ context.Context, _ model.ChannelID, videoBytes []byte, _ transport.SendOptions) (string, error) {
	o.mu.Lock()
	o.events = append(o.events, "video")
	o.videoBytes = append([]byte(nil), videoBytes...)
	o.mu.Unlock()
	o.doneOnce.Do(func() {
		if o.doneCh != nil {
			close(o.doneCh)
		}
	})
	return "vid1", nil
}

func TestBilibiliLinkPreviewSendsVideoInParallelAfterText(t *testing.T) {
	var videoDownloadStarted atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/extract":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":      "bilibili",
				"canonical_url": "https://www.bilibili.com/video/BV1ParVid001",
				"title":         "并行视频发送实测",
				"author":        "测试UP",
				"summary":       "验证文字先发、视频并行下载后发",
				"stats":         "1000播放 · 80赞",
				"duration_sec":  45,
				"bvid":          "BV1ParVid001",
				"cid":           445566,
			})
		case "/media":
			videoDownloadStarted.Store(true)
			w.Header().Set("Content-Type", "video/mp4")
			_, _ = w.Write([]byte("MP4_TEST_CONTENT"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "false"
link_parser:
  enabled: true
  proactive_reply: false
  send_video: true
  max_video_mib: 20
  max_video_duration_sec: 300
  cooldown_sec: 0
  night_proactive: true
  sidecar_url: "` + srv.URL + `"
tools:
  ssrf_allow_hosts: ["127.0.0.1"]
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, err := config.NewManager(cfgPath, policy.ValidateConfig)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	st, err := store.Open(dir, 512, 5)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	pol, err := policy.NewEngine(cfgMgr.Get().Policy)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	psvc := parser.NewService(parser.OptionsFromConfig(cfgMgr.Get(), nil))

	tr := &orderedMediaTransport{
		textDelay: 80 * time.Millisecond, // Delay text send so video download finishes FIRST and must wait for text!
		doneCh:    make(chan struct{}),
	}
	mgr := NewManager(Dependencies{Config: cfgMgr, Store: st, Policy: pol, Parser: psvc, Transport: tr})
	defer mgr.Drain(3 * time.Second)

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "900001")
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "m1",
		SenderID:      "u1",
		SenderName:    "群友A",
		Parts:         []model.Part{{Kind: model.PartText, Text: "看这个 https://www.bilibili.com/video/BV1ParVid001"}},
		CreatedAt:     time.Now(),
	})

	select {
	case <-tr.doneCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for parallel bilibili video delivery")
	}

	tr.mu.Lock()
	events := append([]string(nil), tr.events...)
	gotBytes := string(tr.videoBytes)
	tr.mu.Unlock()

	if len(events) != 2 || events[0] == "video" || events[1] != "video" {
		t.Fatalf("expected text strictly before video, got order: %v", events)
	}
	if gotBytes != "MP4_TEST_CONTENT" {
		t.Fatalf("unexpected video bytes: %q", gotBytes)
	}
	if !videoDownloadStarted.Load() {
		t.Fatal("expected video download to be triggered")
	}
}

func TestWeiboMultiImageGalleryForwardAndReaction(t *testing.T) {
	tinyPNG := []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
		0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
		0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
		0x44, 0xae, 0x42, 0x60, 0x82,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/extract":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform": "weibo",
				"title":    "图集博主 的微博",
				"author":   "图集博主",
				"summary":  "三张测试图集来了",
				"stats":    "88赞",
				"images": []map[string]any{
					{"url": "http://" + r.Host + "/img/1.png"},
					{"url": "http://" + r.Host + "/img/2.png"},
					{"url": "http://" + r.Host + "/img/3.png"},
				},
			})
		case "/img/1.png", "/img/2.png", "/img/3.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(tinyPNG)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "false"
link_parser:
  enabled: true
  proactive_reply: false
  send_images: true
  max_gallery_images: 6
  reaction_emoji_id: "269"
  vision_images: 2
  cooldown_sec: 0
  night_proactive: true
  sidecar_url: "` + srv.URL + `"
tools:
  ssrf_allow_hosts: ["127.0.0.1"]
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, _ := config.NewManager(cfgPath, policy.ValidateConfig)
	st, _ := store.Open(dir, 512, 5)
	defer st.Close()
	pol, _ := policy.NewEngine(cfgMgr.Get().Policy)
	psvc := parser.NewService(parser.OptionsFromConfig(cfgMgr.Get(), nil))

	tr := &orderedMediaTransport{textDelay: 40 * time.Millisecond, doneCh: make(chan struct{})}
	mgr := NewManager(Dependencies{Config: cfgMgr, Store: st, Policy: pol, Parser: psvc, Transport: tr})
	defer mgr.Drain(3 * time.Second)

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "900002")
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "m_wb_1",
		SenderID:      "u1",
		SenderName:    "群友B",
		Parts:         []model.Part{{Kind: model.PartText, Text: "看看这个 https://weibo.com/123456/WbGal001"}},
		CreatedAt:     time.Now(),
	})

	select {
	case <-tr.doneCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for gallery merged-forward delivery")
	}

	tr.mu.Lock()
	events := append([]string(nil), tr.events...)
	fnodes := append([]transport.ForwardNode(nil), tr.forwardNodes...)
	reacts := append([]string(nil), tr.reactions...)
	tr.mu.Unlock()

	if len(events) != 2 || events[1] != "forward" {
		t.Fatalf("expected [text, forward], got %v", events)
	}
	if len(fnodes) != 4 {
		t.Fatalf("expected 4 forward nodes (1 text + 3 images), got %d", len(fnodes))
	}
	for i := 1; i <= 3; i++ {
		if len(fnodes[i].Images) != 1 || len(fnodes[i].Images[0]) == 0 {
			t.Fatalf("expected image bytes in forward node %d", i)
		}
	}
	if len(reacts) != 1 || reacts[0] != "m_wb_1:269" {
		t.Fatalf("expected instant reaction m_wb_1:269, got %v", reacts)
	}
}

func TestDouyinVideoParallelSendAndCardRenderMode(t *testing.T) {
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	if _, err := os.Stat(fontPath); err != nil {
		t.Skipf("font asset not found at %s", fontPath)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/extract":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform":     "douyin",
				"title":        "抖音卡片+无水印视频实测",
				"author":       "抖音UP",
				"summary":      "抖音卡片+无水印视频实测",
				"stats":        "999赞",
				"duration_sec": 15,
				"video":        map[string]any{"url": "http://" + r.Host + "/play/demo.mp4", "duration_sec": 15},
			})
		case "/play/demo.mp4":
			_, _ = w.Write([]byte("DOUYIN_CLEAN_MP4"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "false"
link_parser:
  enabled: true
  proactive_reply: false
  send_video: true
  render_mode: "card"
  max_video_mib: 20
  max_video_duration_sec: 300
  cooldown_sec: 0
  night_proactive: true
  sidecar_url: "` + srv.URL + `"
tools:
  chart_font_path: "` + filepath.ToSlash(fontPath) + `"
  ssrf_allow_hosts: ["127.0.0.1"]
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, _ := config.NewManager(cfgPath, policy.ValidateConfig)
	st, _ := store.Open(dir, 512, 5)
	defer st.Close()
	pol, _ := policy.NewEngine(cfgMgr.Get().Policy)
	psvc := parser.NewService(parser.OptionsFromConfig(cfgMgr.Get(), nil))

	tr := &orderedMediaTransport{doneCh: make(chan struct{})}
	mgr := NewManager(Dependencies{Config: cfgMgr, Store: st, Policy: pol, Parser: psvc, Transport: tr})
	defer mgr.Drain(3 * time.Second)

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "900003")
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "m_dy_1",
		SenderID:      "u1",
		SenderName:    "群友C",
		Parts:         []model.Part{{Kind: model.PartText, Text: "看这个抖音 https://www.douyin.com/video/7345678901234567891"}},
		CreatedAt:     time.Now(),
	})

	select {
	case <-tr.doneCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for douyin card + video delivery")
	}

	tr.mu.Lock()
	events := append([]string(nil), tr.events...)
	gotVid := string(tr.videoBytes)
	gotImgs := len(tr.sentImages)
	tr.mu.Unlock()

	if len(events) != 2 || events[0] != "image" || events[1] != "video" {
		t.Fatalf("expected [image(card), video], got %v", events)
	}
	if gotImgs != 1 || gotVid != "DOUYIN_CLEAN_MP4" {
		t.Fatalf("unexpected card/video payload: imgs=%d vid=%q", gotImgs, gotVid)
	}
}

func TestFailedLinkParseSkipsGhostReactionAndPortraitSingleImageSendsFull(t *testing.T) {
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	if _, err := os.Stat(fontPath); err != nil {
		t.Skipf("font asset not found at %s", fontPath)
	}
	pImg := image.NewRGBA(image.Rect(0, 0, 100, 240))
	for y := range 240 {
		for x := range 100 {
			pImg.SetRGBA(x, y, color.RGBA{30, 140, 210, 255})
		}
	}
	var portraitBuf bytes.Buffer
	_ = png.Encode(&portraitBuf, pImg)
	portraitBytes := portraitBuf.Bytes()

	var imgHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/blocked-page":
			w.WriteHeader(http.StatusForbidden)
		case "/extract":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"platform": "weibo",
				"title":    "竖图博主 的微博",
				"author":   "竖图博主",
				"summary":  "一张竖长信息图实测",
				"stats":    "66赞",
				"images":   []map[string]any{{"url": "http://" + r.Host + "/tall.png"}},
			})
		case "/tall.png":
			imgHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(portraitBytes)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "false"
link_parser:
  enabled: true
  proactive_reply: false
  send_images: true
  render_mode: "card"
  reaction_emoji_id: "269"
  vision_images: 1
  cooldown_sec: 0
  night_proactive: true
  sidecar_url: "` + srv.URL + `"
tools:
  chart_font_path: "` + filepath.ToSlash(fontPath) + `"
  ssrf_allow_hosts: ["127.0.0.1"]
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, _ := config.NewManager(cfgPath, policy.ValidateConfig)
	st, _ := store.Open(dir, 512, 5)
	defer st.Close()
	pol, _ := policy.NewEngine(cfgMgr.Get().Policy)
	psvc := parser.NewService(parser.OptionsFromConfig(cfgMgr.Get(), nil))

	tr := &orderedMediaTransport{}
	mgr := NewManager(Dependencies{Config: cfgMgr, Store: st, Policy: pol, Parser: psvc, Transport: tr})
	defer mgr.Drain(3 * time.Second)

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "900004")

	// 1. Failed link parse (HTTP 403) MUST NOT emit a ghost reaction emoji.
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "m_fail_1",
		SenderID:      "u1",
		SenderName:    "群友D",
		Parts:         []model.Part{{Kind: model.PartText, Text: "打不开的链接 " + srv.URL + "/blocked-page"}},
		CreatedAt:     time.Now(),
	})
	time.Sleep(250 * time.Millisecond)
	tr.mu.Lock()
	failReacts := append([]string(nil), tr.reactions...)
	tr.mu.Unlock()
	if len(failReacts) != 0 {
		t.Fatalf("expected 0 reactions on failed link parse, got %v", failReacts)
	}

	// 2. Single portrait image + card mode: sends BOTH card image AND full uncropped portrait image,
	// reusing the single pre-fetched image bytes without redundant HTTP downloads.
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "m_tall_1",
		SenderID:      "u1",
		SenderName:    "群友D",
		Parts:         []model.Part{{Kind: model.PartText, Text: "看这张竖图 https://weibo.com/12345/WbTall001"}},
		CreatedAt:     time.Now(),
	})

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		tr.mu.Lock()
		nImgs, nReacts := len(tr.sentImages), len(tr.reactions)
		tr.mu.Unlock()
		if nImgs >= 2 && nReacts >= 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	tr.mu.Lock()
	gotImgs := len(tr.sentImages)
	gotReacts := append([]string(nil), tr.reactions...)
	tr.mu.Unlock()

	if gotImgs != 2 {
		t.Fatalf("expected 2 images (preview card + uncropped portrait image), got %d", gotImgs)
	}
	if len(gotReacts) != 1 || gotReacts[0] != "m_tall_1:269" {
		t.Fatalf("expected reaction only for successful parse m_tall_1:269, got %v", gotReacts)
	}
	if imgHits.Load() != 1 {
		t.Fatalf("expected portrait image to be fetched only once (reused by vision + card + gallery), got %d HTTP hits", imgHits.Load())
	}
}

func TestGenericLinkDoesNotSendImageGallery(t *testing.T) {
	tinyPNG := []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
		0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
		0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
		0x44, 0xae, 0x42, 0x60, 0x82,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/wiki-page":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<html><head><title>标准数独技巧教程</title><meta property="og:description" content="详细介绍 XY-Wing 及推广推理技巧的完整指南与实例说明。"/></head><body><article><h1>标准数独技巧教程</h1><p>这是一篇详细的数独推理教程正文，包含多个单元格候选数分析步骤，确保作为正常网页顺利通过解析。</p><img src="http://` + r.Host + `/a.png" width="400" height="400"/><img src="http://` + r.Host + `/b.png" width="400" height="400"/></article></body></html>`))
		case "/a.png", "/b.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(tinyPNG)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
policy:
  rules:
    reply_gate: "false"
link_parser:
  enabled: true
  proactive_reply: false
  send_images: true
  render_mode: "text"
  cooldown_sec: 0
  night_proactive: true
tools:
  ssrf_allow_hosts: ["127.0.0.1"]
`
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfgMgr, _ := config.NewManager(cfgPath, policy.ValidateConfig)
	st, _ := store.Open(dir, 512, 5)
	defer st.Close()
	pol, _ := policy.NewEngine(cfgMgr.Get().Policy)
	psvc := parser.NewService(parser.OptionsFromConfig(cfgMgr.Get(), nil))

	tr := &orderedMediaTransport{}
	mgr := NewManager(Dependencies{Config: cfgMgr, Store: st, Policy: pol, Parser: psvc, Transport: tr})
	defer mgr.Drain(3 * time.Second)

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "900005")
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "m_gen_1",
		SenderID:      "u1",
		SenderName:    "群友E",
		Parts:         []model.Part{{Kind: model.PartText, Text: "看看这个教程 " + srv.URL + "/wiki-page"}},
		CreatedAt:     time.Now(),
	})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if tr.sentTexts.Load() >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)

	tr.mu.Lock()
	events := append([]string(nil), tr.events...)
	fnodes := len(tr.forwardNodes)
	imgs := len(tr.sentImages)
	tr.mu.Unlock()

	if len(events) != 1 || fnodes != 0 || imgs != 0 {
		t.Fatalf("expected only text preview and NO gallery for generic webpage, got events=%v forward=%d imgs=%d", events, fnodes, imgs)
	}
}
