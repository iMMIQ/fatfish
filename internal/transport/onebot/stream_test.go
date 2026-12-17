package onebot

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/transport"
)

func TestStreamingMediaWireFormat(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	type capturedFrame struct {
		Action string         `json:"action"`
		Echo   string         `json:"echo"`
		Params map[string]any `json:"params"`
	}
	framesCh := make(chan capturedFrame, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var cf capturedFrame
			if err := json.Unmarshal(raw, &cf); err != nil {
				t.Errorf("invalid streamed JSON: %v\nraw=%s", err, raw)
				return
			}
			framesCh <- cf
			_ = conn.WriteJSON(map[string]any{
				"status":  "ok",
				"retcode": 0,
				"echo":    cf.Echo,
				"data":    map[string]any{"message_id": 12345},
			})
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	cli := New(config.OneBotConfig{WSURL: wsURL, SelfID: "999", APITimeoutSec: 5}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cli.Start(ctx, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer cli.Stop()

	// Wait for connection.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cli.connMu.Lock()
		connected := cli.conn != nil
		cli.connMu.Unlock()
		if connected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	groupCh := model.MakeChannelID("onebot", "999", model.ChannelGroup, "10001")
	sampleImg := []byte{0x89, 'P', 'N', 'G', 1, 2, 3, 4, 5}
	sampleVid := []byte("fake-mp4-video-payload-1234567890")

	// 1. SendImage with replyTo
	pid, err := cli.SendImage(ctx, groupCh, sampleImg, "image/png", transport.SendOptions{ReplyToMsgID: "42"})
	if err != nil || pid != "12345" {
		t.Fatalf("SendImage: pid=%q err=%v", pid, err)
	}
	cf := <-framesCh
	if cf.Action != "send_group_msg" || cf.Params["group_id"] != float64(10001) {
		t.Fatalf("unexpected image frame header: %+v", cf)
	}
	msgs := cf.Params["message"].([]any)
	if len(msgs) != 2 || msgs[0].(map[string]any)["type"] != "reply" {
		t.Fatalf("expected reply+image segments, got %#v", msgs)
	}
	wantImgB64 := "base64://" + base64.StdEncoding.EncodeToString(sampleImg)
	if msgs[1].(map[string]any)["data"].(map[string]any)["file"] != wantImgB64 {
		t.Fatalf("unexpected image file data: %#v", msgs[1])
	}

	// 2. SendVideo
	pid, err = cli.SendVideo(ctx, groupCh, sampleVid, transport.SendOptions{})
	if err != nil || pid != "12345" {
		t.Fatalf("SendVideo: pid=%q err=%v", pid, err)
	}
	cf = <-framesCh
	msgs = cf.Params["message"].([]any)
	wantVidB64 := "base64://" + base64.StdEncoding.EncodeToString(sampleVid)
	if len(msgs) != 1 || msgs[0].(map[string]any)["type"] != "video" ||
		msgs[0].(map[string]any)["data"].(map[string]any)["file"] != wantVidB64 {
		t.Fatalf("unexpected video frame: %#v", cf)
	}

	// 3. SendForward with text + image + summary
	pid, err = cli.SendForward(ctx, groupCh, []transport.ForwardNode{
		{SenderID: "999", SenderName: "bot", Text: "hello \"world\"", Images: [][]byte{sampleImg}},
	}, "summary text")
	if err != nil || pid != "12345" {
		t.Fatalf("SendForward: pid=%q err=%v", pid, err)
	}
	cf = <-framesCh
	if cf.Action != "send_group_forward_msg" || cf.Params["summary"] != "summary text" {
		t.Fatalf("unexpected forward frame: %+v", cf)
	}
	nodes := cf.Params["messages"].([]any)
	content := nodes[0].(map[string]any)["data"].(map[string]any)["content"].([]any)
	if len(content) != 2 || content[0].(map[string]any)["data"].(map[string]any)["text"] != `hello "world"` ||
		content[1].(map[string]any)["data"].(map[string]any)["file"] != wantImgB64 {
		t.Fatalf("unexpected forward node content: %#v", content)
	}
}
