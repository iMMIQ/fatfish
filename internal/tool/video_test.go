package tool

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/store"
)

func tinyTestJPEG() []byte {
	im := image.NewRGBA(image.Rect(0, 0, 64, 48))
	var b bytes.Buffer
	_ = jpeg.Encode(&b, im, &jpeg.Options{Quality: 75})
	return b.Bytes()
}

func TestInspectVideoByMediaIDURLAndNativeMode(t *testing.T) {
	frameB64 := base64.StdEncoding.EncodeToString(tinyTestJPEG())
	audB64 := base64.StdEncoding.EncodeToString([]byte("M4A_AUDIO"))

	var lastAnalyzeQuery atomic.Value
	var lastChatBody atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/analyze-video":
			lastAnalyzeQuery.Store(r.URL.RawQuery)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"width": 64, "height": 48, "duration_ms": 20000, "has_audio": true,
				"frame_count":          2,
				"frame_timestamps_sec": []float64{2.5, 7.5},
				"storyboard_b64":       frameB64,
				"frames_b64":           []string{frameB64, frameB64},
				"audio_b64":            audB64,
				"audio_filename":       "audio.m4a",
			})
		case "/audio/transcriptions":
			_ = json.NewEncoder(w).Encode(map[string]any{"text": "屏幕显示价格99元"})
		case "/chat/completions":
			var raw json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&raw)
			lastChatBody.Store(string(raw))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"finish_reason": "stop", "message": map[string]any{"content": "第3秒右下角标价99元"}}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	st, err := store.Open(t.TempDir(), 640, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	hub := infer.NewHub(config.ModelsConfig{
		Primary: config.ModelEndpointConfig{BaseURL: srv.URL, APIKey: "k", Model: "test-vlm", Multimodal: true},
		ASR:     config.ModelEndpointConfig{BaseURL: srv.URL, APIKey: "k", Model: "test-asr"},
	})
	psvc := parser.NewService(parser.Options{SidecarURL: srv.URL, AllowHosts: []string{"127.0.0.1"}})
	it := NewInspectVideoTool(st, hub, psvc, 25, false)

	ch1 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "100")
	ch2 := model.MakeChannelID("onebot", "1", model.ChannelGroup, "200")
	blob, err := st.Blobs().PutStoryboard(tinyTestJPEG(), ".raw.mp4", []byte("RAW_MP4_DATA"), 4, 20000)
	if err != nil {
		t.Fatalf("PutStoryboard: %v", err)
	}
	asset, err := st.RegisterMediaAsset(context.Background(), ch1, "u1", blob, time.Hour)
	if err != nil {
		t.Fatalf("RegisterMediaAsset: %v", err)
	}

	// 1. Zoomed-in inspection by channel-scoped media_id.
	res, err := it.Execute(context.Background(), ToolContext{ChannelID: ch1}, InspectVideoArgs{
		MediaID: asset.MediaID, StartSec: 2, EndSec: 8, Question: "右下角标价是多少？",
	})
	if err != nil {
		t.Fatalf("Execute media_id: %v", err)
	}
	if !strings.Contains(res.TextForLLM, "第3秒右下角标价99元") || !strings.Contains(res.TextForLLM, "屏幕显示价格99元") {
		t.Fatalf("unexpected inspect_video result: %s", res.TextForLLM)
	}
	qStr, _ := lastAnalyzeQuery.Load().(string)
	if !strings.Contains(qStr, "start_sec=2.00") || !strings.Contains(qStr, "end_sec=8.00") || !strings.Contains(qStr, "return_individual_frames=1") {
		t.Fatalf("expected zoomed individual frame query params, got %q", qStr)
	}

	// 2. Cross-channel media_id must be rejected.
	if _, err := it.Execute(context.Background(), ToolContext{ChannelID: ch2}, InspectVideoArgs{MediaID: asset.MediaID, Question: "看下"}); err == nil {
		t.Fatal("expected cross-channel media_id rejection")
	}

	// 3. Native video_url mode sends type=video_url when enabled for unzoomed small MP4.
	it.UpdateConfig(25, true)
	resNative, err := it.Execute(context.Background(), ToolContext{ChannelID: ch1}, InspectVideoArgs{
		MediaID: asset.MediaID, Question: "整体发生了什么？",
	})
	if err != nil || !strings.Contains(resNative.TextForLLM, "99元") {
		t.Fatalf("native video_url mode failed: res=%+v err=%v", resNative, err)
	}
	chatBody, _ := lastChatBody.Load().(string)
	if !strings.Contains(chatBody, `"type":"video_url"`) || !strings.Contains(chatBody, "data:video/mp4;base64,") {
		t.Fatalf("expected video_url payload in native mode, got: %s", chatBody)
	}
}
