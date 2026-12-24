package onebot

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
)

func TestParseEventMultimodalAndPoke(t *testing.T) {
	raw := []byte(`{
		"post_type": "message",
		"message_type": "group",
		"self_id": 10001,
		"group_id": 99999,
		"user_id": 20001,
		"message_id": 888,
		"time": 1760000000,
		"sender": {"user_id": 20001, "nickname": "nick", "card": "Alice"},
		"message": [
			{"type": "at", "data": {"qq": "10001"}},
			{"type": "text", "data": {"text": " look at this"}},
			{"type": "image", "data": {"url": "https://example.com/a.jpg", "file": "a.jpg"}},
			{"type": "record", "data": {"file": "v.amr"}},
			{"type": "json", "data": {"data": "{\"prompt\":\"[B站]\",\"meta\":{\"detail_1\":{\"title\":\"Test Video\",\"desc\":\"Cool\",\"qqdocurl\":\"https://b23.tv/abc\"}}}"}}
		]
	}`)

	msg := ParseEvent(raw, "10001")
	if msg == nil {
		t.Fatal("expected parsed message")
	}
	if msg.ChannelID != "onebot:10001:group:99999" || !msg.MentionedBot || msg.SenderName != "Alice" {
		t.Fatalf("unexpected header: %+v", msg)
	}
	if len(msg.Parts) != 4 {
		t.Fatalf("expected 4 parts (text,image,audio,card), got %d: %+v", len(msg.Parts), msg.Parts)
	}
	if msg.Parts[2].Kind != model.PartAudio || msg.Parts[2].ASRStatus != "pending" {
		t.Fatalf("expected pending audio part, got %+v", msg.Parts[2])
	}
	if msg.Parts[3].Kind != model.PartCard || msg.Parts[3].URL != "https://b23.tv/abc" {
		t.Fatalf("expected parsed card, got %+v", msg.Parts[3])
	}

	pokeRaw := []byte(`{"post_type":"notice","notice_type":"notify","sub_type":"poke","self_id":10001,"group_id":99999,"user_id":20001,"target_id":10001}`)
	pMsg := ParseEvent(pokeRaw, "10001")
	if pMsg == nil || !pMsg.PokedBot {
		t.Fatalf("expected PokedBot=true, got %+v", pMsg)
	}

	// QQ native face, mface, and @other mention
	faceRaw := []byte(`{
		"post_type": "message",
		"message_type": "group",
		"self_id": 10001,
		"group_id": 99999,
		"user_id": 20001,
		"message_id": 889,
		"sender": {"user_id": 20001, "card": "Alice"},
		"message": [
			{"type": "at", "data": {"qq": "20002"}},
			{"type": "text", "data": {"text": " 真行"}},
			{"type": "face", "data": {"id": "179"}},
			{"type": "mface", "data": {"summary": "[捂脸哭]"}}
		]
	}`)
	fMsg := ParseEvent(faceRaw, "10001")
	if fMsg == nil || len(fMsg.Parts) != 4 {
		t.Fatalf("expected 4 parts for face/mface/mention, got %+v", fMsg)
	}
	if fMsg.Parts[0].Kind != model.PartMention || fMsg.Parts[0].TargetID != "20002" {
		t.Fatalf("expected PartMention for @other, got %+v", fMsg.Parts[0])
	}
	if fMsg.Parts[2].Text != "[表情:doge]" || fMsg.Parts[3].Text != "[捂脸哭]" {
		t.Fatalf("unexpected face/mface parts: %+v", fMsg.Parts)
	}

	// Silent group_recall and group_increase notices
	recallRaw := []byte(`{"post_type":"notice","notice_type":"group_recall","self_id":10001,"group_id":99999,"user_id":20001,"operator_id":20001,"message_id":888}`)
	rMsg := ParseEvent(recallRaw, "10001")
	if rMsg == nil || !rMsg.SilentNotice || len(rMsg.Parts) != 1 || rMsg.Parts[0].Kind != model.PartNotice || rMsg.Parts[0].RefMsgID != "888" {
		t.Fatalf("unexpected recall notice: %+v", rMsg)
	}
	joinRaw := []byte(`{"post_type":"notice","notice_type":"group_increase","self_id":10001,"group_id":99999,"user_id":20003}`)
	jMsg := ParseEvent(joinRaw, "10001")
	if jMsg == nil || !jMsg.SilentNotice || len(jMsg.Parts) != 1 || jMsg.Parts[0].Text != "[加入了本群]" {
		t.Fatalf("unexpected join notice: %+v", jMsg)
	}

	// QQ mini-program JSON card: must pick qqdocurl over cover preview image URL.
	cardPart := parseQQJSONCard(`{"app":"com.tencent.miniapp_01","prompt":"[QQ小程序]哔哩哔哩","meta":{"detail_1":{"title":"哔哩哔哩","desc":"实测视频标题","preview":"https://i0.hdslb.com/cover.jpg","qqdocurl":"https://b23.tv/real123"}}}`)
	if cardPart == nil || cardPart.URL != "https://b23.tv/real123" || cardPart.Summary != "实测视频标题" {
		t.Fatalf("expected qqdocurl over preview image, got %+v", cardPart)
	}
	// Card with only preview image and no jump URL must leave URL empty.
	previewOnly := parseQQJSONCard(`{"prompt":"[图片卡片]","meta":{"detail_1":{"preview":"https://i0.hdslb.com/only_cover.jpg"}}}`)
	if previewOnly == nil || previewOnly.URL != "" {
		t.Fatalf("preview image URL must not be treated as jump URL, got %+v", previewOnly)
	}
	// Deeply nested QQ music/miniapp card with escaped slashes and musicUrl.
	nestedCard := parseQQJSONCard(`{"prompt":"[分享]晴天","meta":{"music":{"wrapper":{"title":"晴天","desc":"周杰伦","icon":"https://cdn.example/icon.png","musicUrl":"https:\/\/music.163.com\/song?id=186016"}}}}`)
	if nestedCard == nil || nestedCard.URL != "https://music.163.com/song?id=186016" || nestedCard.Summary != "周杰伦" {
		t.Fatalf("expected nested musicUrl extraction, got %+v", nestedCard)
	}
	// HTML-escaped query ampersands inside QQ miniapp card URLs (e.g. XHS xsec_token) must be unescaped.
	xhsCard := parseQQJSONCard(`{"prompt":"[QQ小程序]小红书","meta":{"detail_1":{"title":"小红书","desc":"好物分享","qqdocurl":"https:\/\/www.xiaohongshu.com\/discovery\/item\/6b2cc977000000001300b8dd?xsec_token=tok123&amp;xsec_source=app_share"}}}`)
	if xhsCard == nil || xhsCard.URL != "https://www.xiaohongshu.com/discovery/item/6b2cc977000000001300b8dd?xsec_token=tok123&xsec_source=app_share" {
		t.Fatalf("expected HTML-unescaped qqdocurl, got %+v", xhsCard)
	}
}

func TestCallAPINearlyExpiredContextDoesNotPoisonConn(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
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
			var req struct {
				Echo string `json:"echo"`
			}
			_ = json.Unmarshal(raw, &req)
			resp, _ := json.Marshal(map[string]any{
				"status":  "ok",
				"retcode": 0,
				"echo":    req.Echo,
				"data":    map[string]any{"message_id": 42},
			})
			if err := conn.WriteMessage(websocket.TextMessage, resp); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	cli := New(config.OneBotConfig{
		WSURL:           wsURL,
		SelfID:          "10001",
		APITimeoutSec:   5,
		ReconnectMinSec: 1,
		ReconnectMaxSec: 2,
	}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cli.Start(ctx, nil); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer cli.Stop()

	// Wait until connected.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cli.connMu.Lock()
		ok := cli.conn != nil
		cli.connMu.Unlock()
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 1. Call with a context that has <100ms left must abort BEFORE touching WS write deadline.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shortCancel()
	if _, err := cli.callAPI(shortCtx, "send_group_msg", map[string]any{"group_id": 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for nearly-expired ctx, got %v", err)
	}

	// 2. Subsequent healthy call on the exact same connection must succeed immediately.
	resp, err := cli.callAPI(context.Background(), "send_group_msg", map[string]any{"group_id": 1})
	if err != nil || resp.RetCode != 0 {
		t.Fatalf("expected healthy call after short-ctx rejection, got resp=%+v err=%v", resp, err)
	}
}

func TestWriteErrorClosesBrokenConnAndAllowsReconnect(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}

	cli := New(config.OneBotConfig{SelfID: "10001", APITimeoutSec: 5}, nil)
	cli.conn = conn

	// Register an unrelated pending caller on this conn to verify failPendingFor unblocks it.
	pendingCh := make(chan apiResponse, 1)
	cli.pending["existing_echo"] = pendingEntry{ch: pendingCh, conn: conn}

	// Close underlying net.Conn so conn.WriteMessage fails with an error.
	_ = conn.UnderlyingConn().Close()
	if _, err := cli.callAPI(context.Background(), "send_group_msg", map[string]any{"group_id": 1}); err == nil {
		t.Fatal("expected write error on closed underlying conn")
	}

	cli.connMu.Lock()
	remaining := cli.conn
	cli.connMu.Unlock()
	if remaining != nil {
		t.Fatal("expected broken conn to be cleared from client after write error")
	}
	select {
	case _, ok := <-pendingCh:
		if ok {
			t.Fatal("expected pending channel to be closed on broken conn teardown")
		}
	case <-time.After(time.Second):
		t.Fatal("pending caller was not unblocked on broken conn teardown")
	}
}

func TestIsForwardPackagingFailure(t *testing.T) {
	if !isForwardPackagingFailure("send_group_forward_msg", "发送转发消息（res_id：abc123）失败") {
		t.Fatal("expected res_id forward upload error to be classified as forward packaging failure")
	}
	if isForwardPackagingFailure("send_group_forward_msg", "发送转发消息失败：账号已被禁言") {
		t.Fatal("expected explicit mute wording on forward send to remain ErrRiskMuted")
	}
	if isForwardPackagingFailure("send_group_msg", "发送转发消息（res_id：abc123）失败") {
		t.Fatal("expected non-forward action not to match forward packaging failure")
	}
}

func TestParseVideoMFaceURLAndFetchVideoFallback(t *testing.T) {
	raw := []byte(`{
		"post_type": "message",
		"message_type": "group",
		"self_id": 10001,
		"group_id": 99999,
		"user_id": 20001,
		"message_id": 990,
		"sender": {"user_id": 20001, "card": "Bob"},
		"message": [
			{"type": "video", "data": {"file": "clip.mp4", "file_id": "vid_ticket_123", "url": "https://cdn.example/clip.mp4", "file_size": "204800", "duration": "18"}},
			{"type": "mface", "data": {"summary": "[冲鸭]", "url": "https://gchat.qpic.cn/mface/1.webp"}}
		]
	}`)
	msg := ParseEvent(raw, "10001")
	if msg == nil || len(msg.Parts) != 2 {
		t.Fatalf("expected 2 parts, got %+v", msg)
	}
	v := msg.Parts[0]
	if v.Kind != model.PartVideo || v.FileID != "vid_ticket_123" || v.FileSize != 204800 || v.DurationMs != 18000 || v.MediaStatus != "pending" {
		t.Fatalf("unexpected video part: %+v", v)
	}
	mf := msg.Parts[1]
	if mf.Kind != model.PartImage || mf.URL != "https://gchat.qpic.cn/mface/1.webp" || mf.Text != "[冲鸭]" {
		t.Fatalf("unexpected mface image part: %+v", mf)
	}

	// Verify FetchVideo falls back to OneBot get_file when direct URL fails.
	fileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/expired.mp4":
			w.WriteHeader(http.StatusForbidden)
		case "/fresh.mp4":
			_, _ = w.Write([]byte("FRESH_MP4_PAYLOAD"))
		}
	}))
	defer fileSrv.Close()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, reqBytes, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var req struct {
			Action string         `json:"action"`
			Params map[string]any `json:"params"`
			Echo   string         `json:"echo"`
		}
		_ = json.Unmarshal(reqBytes, &req)
		resp, _ := json.Marshal(map[string]any{
			"status":  "ok",
			"retcode": 0,
			"echo":    req.Echo,
			"data": map[string]any{
				"file_name": "fresh.mp4",
				"url":       fileSrv.URL + "/fresh.mp4",
			},
		})
		_ = conn.WriteMessage(websocket.TextMessage, resp)
	}))
	defer wsSrv.Close()

	cli := New(config.OneBotConfig{WSURL: "ws" + strings.TrimPrefix(wsSrv.URL, "http"), SelfID: "10001", APITimeoutSec: 5}, nil)
	// Confirm LFI local path & private-IP SSRF are blocked by default before allowlisting loopback for this test.
	if _, _, lfiErr := cli.FetchVideo(context.Background(), "", "/etc/hosts", 1<<20); lfiErr == nil {
		t.Fatal("expected arbitrary local filesystem path in file_id to be blocked")
	}
	cli.UpdateHTTPConfig([]string{"127.0.0.1"}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cli.Start(ctx, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer cli.Stop()
	for range 50 {
		cli.connMu.Lock()
		connected := cli.conn != nil
		cli.connMu.Unlock()
		if connected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	got, fname, err := cli.FetchVideo(ctx, fileSrv.URL+"/expired.mp4", "vid_ticket_123", 1<<20)
	if err != nil || string(got) != "FRESH_MP4_PAYLOAD" || fname != "fresh.mp4" {
		t.Fatalf("FetchVideo fallback failed: got=%q fname=%q err=%v", string(got), fname, err)
	}
}

func TestParseOutboundFaceSegments(t *testing.T) {
	segs := ParseOutboundFaceSegments("行吧 [face:doge] 别闹 [face:捂脸] [face:吃瓜] [face:不存在]")
	faceCount := 0
	var ids []string
	var textJoined strings.Builder
	for _, s := range segs {
		switch s["type"] {
		case "face":
			faceCount++
			ids = append(ids, s["data"].(map[string]any)["id"].(string))
		case "text":
			textJoined.WriteString(s["data"].(map[string]any)["text"].(string))
		}
	}
	if faceCount != 2 || ids[0] != "179" || ids[1] != "264" {
		t.Fatalf("expected max 2 curated faces [179 264], got count=%d ids=%v", faceCount, ids)
	}
	if strings.Contains(textJoined.String(), "[face:") {
		t.Fatalf("raw [face:...] tag leaked into text segments: %q", textJoined.String())
	}
}

func TestReverseServerListenErrorReturnedSynchronously(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen occupied port: %v", err)
	}
	defer ln.Close()

	cli := New(config.OneBotConfig{WSListen: ln.Addr().String(), SelfID: "10001"}, nil)
	if err := cli.Start(context.Background(), nil); err == nil {
		_ = cli.Stop()
		t.Fatal("expected Start to synchronously return error when ws_listen port is already in use")
	}
}

func TestParsePrivateMessageSentUsesTargetID(t *testing.T) {
	raw := []byte(`{
		"post_type": "message_sent",
		"message_type": "private",
		"self_id": 10001,
		"user_id": 10001,
		"target_id": 20002,
		"message_id": 555,
		"time": 1760000000,
		"message": [{"type": "text", "data": {"text": "hello dm"}}]
	}`)
	msg := ParseEvent(raw, "10001")
	if msg == nil {
		t.Fatal("expected parsed private message_sent")
	}
	wantCh := model.MakeChannelID("onebot", "10001", model.ChannelDM, "20002")
	if msg.ChannelID != wantCh {
		t.Fatalf("expected ChannelID %q using target_id, got %q", wantCh, msg.ChannelID)
	}
	if !msg.FromBot || msg.SenderID != "10001" {
		t.Fatalf("expected FromBot=true SenderID=10001, got FromBot=%v SenderID=%q", msg.FromBot, msg.SenderID)
	}

	rawNoTarget := []byte(`{
		"post_type": "message_sent",
		"message_type": "private",
		"self_id": 10001,
		"user_id": 30003,
		"target_id": 0,
		"message_id": 556,
		"message": [{"type": "text", "data": {"text": "fallback"}}]
	}`)
	msg2 := ParseEvent(rawNoTarget, "10001")
	if msg2 == nil || msg2.ChannelID != model.MakeChannelID("onebot", "10001", model.ChannelDM, "30003") {
		t.Fatalf("expected fallback to user_id when target_id==0, got %+v", msg2)
	}
}
