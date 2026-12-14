package room

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/store"
)

type videoFetchTransport struct {
	mockTransport
	rawVideo []byte
	fetches  atomic.Int32
}

func (v *videoFetchTransport) FetchVideo(context.Context, string, string, int64) ([]byte, string, error) {
	v.fetches.Add(1)
	return v.rawVideo, "clip.mp4", nil
}

func sampleJPEGBytes(w, h int) []byte {
	im := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			im.SetRGBA(x, y, color.RGBA{40, 120, 200, 255})
		}
	}
	var b bytes.Buffer
	_ = jpeg.Encode(&b, im, &jpeg.Options{Quality: 80})
	return b.Bytes()
}

func TestInboundVideoPerceptionAndQuotedASRBackfill(t *testing.T) {
	sbB64 := base64.StdEncoding.EncodeToString(sampleJPEGBytes(320, 180))
	audB64 := base64.StdEncoding.EncodeToString([]byte("FAKE_M4A_AUDIO"))

	var analyzeCalls, asrCalls atomic.Int32
	var seenVideoPrompt atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/analyze-video":
			analyzeCalls.Add(1)
			wantAudio := r.URL.Query().Get("extract_audio") == "1"
			resp := map[string]any{
				"width": 320, "height": 180, "duration_ms": 15000, "has_audio": true,
				"frame_count": 6, "storyboard_b64": sbB64,
			}
			if wantAudio {
				resp["audio_b64"] = audB64
				resp["audio_filename"] = "audio.m4a"
			}
			_ = json.NewEncoder(w).Encode(resp)
		case "/audio/transcriptions":
			asrCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"text": "这只猫从桌子上跳下来了"})
		case "/chat/completions":
			var req struct {
				Messages []json.RawMessage `json:"messages"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			rawMsgs, _ := json.Marshal(req.Messages)
			seenVideoPrompt.Store(string(rawMsgs))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "猫跳下桌子挺搞笑的"}}},
				"usage":   map[string]any{"prompt_tokens": 100, "completion_tokens": 10},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fatfish.yaml")
	yamlCfg := `data_dir: "` + filepath.ToSlash(dir) + `"
timezone: "UTC"
models:
  primary:
    base_url: "` + srv.URL + `"
    api_key: "k"
    model: "test-vlm"
    multimodal: true
  asr:
    base_url: "` + srv.URL + `"
    api_key: "k"
    model: "test-asr"
frame:
  video_enabled: true
  video_bg_perception: "keyframes"
  video_asr_enabled: true
policy:
  explicit_debounce_sec: 0.05
  video_wait_sec: 3.0
  rules:
    reply_gate: "mentioned || replied_to_bot"
link_parser:
  enabled: true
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
	st, err := store.Open(dir, 640, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	pol, _ := policy.NewEngine(cfgMgr.Get().Policy)
	hub := infer.NewHub(cfgMgr.Get().Models)
	fb := frame.NewBuilder(st, cfgMgr.Get().Frame)
	runner := agent.NewRunner(hub, st, fb, nil, nil)
	psvc := parser.NewService(parser.OptionsFromConfig(cfgMgr.Get(), nil))
	tr := &videoFetchTransport{rawVideo: []byte("FAKE_QQ_MP4_BYTES")}

	mgr := NewManager(Dependencies{
		Config: cfgMgr, Store: st, Policy: pol, Hub: hub, Frames: fb, Runner: runner, Parser: psvc, Transport: tr,
	})
	defer mgr.Drain(3 * time.Second)

	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "910001")

	// 1. Background video without @mention: extracts storyboard keyframes + caches .raw.mp4, skips ASR.
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "vid_msg_1",
		SenderID:      "u1",
		SenderName:    "群友甲",
		Parts:         []model.Part{{Kind: model.PartVideo, FileID: "fid_1", MediaStatus: "pending"}},
		CreatedAt:     time.Now(),
	})

	deadline := time.Now().Add(4 * time.Second)
	var persisted *model.Message
	for time.Now().Before(deadline) {
		if m, err := st.GetMessageByPlatformID(context.Background(), ch, "vid_msg_1"); err == nil && m != nil && len(m.Parts) > 0 && m.Parts[0].SHA256 != "" {
			persisted = m
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if persisted == nil {
		t.Fatal("timed out waiting for background video storyboard persistence")
	}
	if persisted.Parts[0].FrameCount != 6 || persisted.Parts[0].DurationMs != 15000 || persisted.Parts[0].Transcript != "" {
		t.Fatalf("expected storyboard persisted without bg ASR, got %+v", persisted.Parts[0])
	}
	if asrCalls.Load() != 0 {
		t.Fatalf("expected 0 ASR calls in background keyframes mode, got %d", asrCalls.Load())
	}

	// 2. Follow-up message quotes the video and @mentions bot -> carries storyboard AND backfills ASR from companion MP4!
	mgr.Dispatch(&model.Message{
		ChannelID:     ch,
		PlatformMsgID: "ask_msg_2",
		SenderID:      "u2",
		SenderName:    "群友乙",
		MentionedBot:  true,
		ReplyToMsgID:  "vid_msg_1",
		Parts:         []model.Part{{Kind: model.PartQuote, RefMsgID: "vid_msg_1"}, {Kind: model.PartText, Text: "这个视频讲的啥"}},
		CreatedAt:     time.Now(),
	})

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && tr.sentTexts.Load() == 0 {
		time.Sleep(25 * time.Millisecond)
	}
	if tr.sentTexts.Load() == 0 {
		t.Fatal("expected bot reply to quoted video question")
	}
	if asrCalls.Load() != 1 {
		t.Fatalf("expected 1 backfilled ASR call on quoted video, got %d", asrCalls.Load())
	}
	promptStr, _ := seenVideoPrompt.Load().(string)
	if !strings.Contains(promptStr, "data:image/jpeg;base64,") || !strings.Contains(promptStr, "这只猫从桌子上跳下来了") || !strings.Contains(promptStr, "6帧时序拼图") {
		t.Fatalf("expected VLM prompt to include storyboard image + backfilled transcript, got: %.500s", promptStr)
	}
}
