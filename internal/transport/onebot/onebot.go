package onebot

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	wsPingInterval = 30 * time.Second
	wsPongTimeout  = 90 * time.Second
)

// Client implements transport.Transport over OneBot v11 WebSocket (NapCat compatible).
// The WS reader goroutine strictly decodes and dispatches without performing heavy I/O.
type Client struct {
	cfg            config.OneBotConfig
	log            *slog.Logger
	selfID         atomic.Value
	echoSeq        atomic.Int64
	connMu         sync.Mutex
	conn           *websocket.Conn
	writeMu        sync.Mutex
	revSrv         *http.Server
	httpCli        *http.Client
	pendingMu      sync.Mutex
	pending        map[string]chan apiResponse
	inboundStopped atomic.Bool
	stopOnce       sync.Once
	stopCh         chan struct{}
}

type apiResponse struct {
	Status  string          `json:"status"`
	RetCode int             `json:"retcode"`
	Data    json.RawMessage `json:"data"`
	Message string          `json:"message"`
	Wording string          `json:"wording"`
	Echo    string          `json:"echo"`
}

// flexStr unmarshals a JSON string, number, boolean, or null into a string without float64 precision loss.
type flexStr string

func (f *flexStr) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		*f = ""
		return nil
	}
	if b[0] == '"' {
		return json.Unmarshal(b, (*string)(f))
	}
	*f = flexStr(b)
	return nil
}

func (f flexStr) int64() int64 { n, _ := strconv.ParseInt(string(f), 10, 64); return n }

func New(cfg config.OneBotConfig, logger *slog.Logger) *Client {
	c := &Client{
		cfg: cfg, log: cmp.Or(logger, slog.Default()),
		httpCli: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConns: 16, MaxIdleConnsPerHost: 8, IdleConnTimeout: 60 * time.Second}},
		pending: make(map[string]chan apiResponse), stopCh: make(chan struct{}),
	}
	c.selfID.Store(cfg.SelfID)
	return c
}

func (c *Client) SelfID() string { s, _ := c.selfID.Load().(string); return cmp.Or(s, c.cfg.SelfID) }

func (c *Client) Start(ctx context.Context, onMessage func(*model.Message)) error {
	if strings.TrimSpace(c.cfg.WSListen) != "" {
		return c.startReverseServer(ctx, onMessage)
	}
	if strings.TrimSpace(c.cfg.WSURL) == "" {
		return errors.New("onebot: neither ws_listen nor ws_url is configured")
	}
	go c.runLoop(ctx, onMessage)
	return nil
}

func (c *Client) startReverseServer(ctx context.Context, onMessage func(*model.Message)) error {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if c.cfg.Token != "" && strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ") != c.cfg.Token && r.URL.Query().Get("access_token") != c.cfg.Token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			c.log.Warn("onebot reverse ws upgrade failed", "err", err)
			return
		}
		if sid := r.Header.Get("X-Self-ID"); sid != "" {
			c.selfID.Store(sid)
		}
		c.log.Info("onebot reverse ws client connected", "remote", r.RemoteAddr, "self_id", c.SelfID())
		c.attachAndReadLoop(ctx, conn, onMessage)
	})
	srv := &http.Server{Addr: c.cfg.WSListen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	c.connMu.Lock()
	c.revSrv = srv
	c.connMu.Unlock()
	go func() {
		c.log.Info("onebot reverse ws listening", "addr", c.cfg.WSListen)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.log.Error("onebot reverse ws server error", "err", err)
		}
	}()
	return nil
}

// StopInbound stops dispatching new inbound events while keeping WS open for graceful drain replies.
func (c *Client) StopInbound() error { c.inboundStopped.Store(true); return nil }

func (c *Client) Stop() error {
	c.inboundStopped.Store(true)
	c.stopOnce.Do(func() {
		close(c.stopCh)
		c.connMu.Lock()
		if c.revSrv != nil {
			sdCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = c.revSrv.Shutdown(sdCtx)
			cancel()
		}
		if c.conn != nil {
			_ = c.conn.Close()
		}
		c.connMu.Unlock()
		if c.httpCli != nil {
			c.httpCli.CloseIdleConnections()
		}
	})
	return nil
}

func (c *Client) dialWS(ctx context.Context, timeout time.Duration) (*websocket.Conn, error) {
	hdr := http.Header{}
	if c.cfg.Token != "" {
		hdr.Set("Authorization", "Bearer "+c.cfg.Token)
	}
	conn, _, err := (&websocket.Dialer{HandshakeTimeout: timeout}).DialContext(ctx, c.cfg.WSURL, hdr)
	return conn, err
}

func (c *Client) Probe(ctx context.Context) error {
	if strings.TrimSpace(c.cfg.WSListen) != "" {
		return nil
	}
	if strings.TrimSpace(c.cfg.WSURL) == "" {
		return errors.New("onebot: neither ws_listen nor ws_url is configured")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := c.dialWS(probeCtx, 5*time.Second)
	if err == nil {
		_ = conn.Close()
	}
	return err
}

func (c *Client) runLoop(ctx context.Context, onMessage func(*model.Message)) {
	minB, maxB := time.Duration(max(c.cfg.ReconnectMinSec, 1))*time.Second, time.Duration(max(c.cfg.ReconnectMaxSec, 30))*time.Second
	for backoff := minB; ; {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		default:
		}
		conn, err := c.dialWS(ctx, 10*time.Second)
		if err != nil {
			c.log.Warn("onebot ws dial failed", "err", err, "retry_in", backoff)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			case <-c.stopCh:
				return
			}
			backoff = min(backoff*2, maxB)
			continue
		}
		backoff = minB
		c.log.Info("onebot ws connected", "url", c.cfg.WSURL)
		c.attachAndReadLoop(ctx, conn, onMessage)
	}
}

func (c *Client) attachAndReadLoop(ctx context.Context, conn *websocket.Conn, onMessage func(*model.Message)) {
	c.connMu.Lock()
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.conn = conn
	c.connMu.Unlock()
	defer c.detachConn(conn, nil)

	_ = conn.SetReadDeadline(time.Now().Add(wsPongTimeout))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(wsPongTimeout)) })
	pingDone := make(chan struct{})
	defer close(pingDone)
	go func() {
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-pingDone:
				return
			case <-ctx.Done():
				return
			case <-c.stopCh:
				return
			case <-ticker.C:
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
					c.detachConn(conn, err)
					return
				}
			}
		}
	}()
	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() == nil {
				c.log.Warn("onebot ws read closed", "err", err)
			}
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(wsPongTimeout))
		c.handleFrame(payload, onMessage)
	}
}

func (c *Client) detachConn(conn *websocket.Conn, cause error) {
	if conn == nil {
		return
	}
	c.connMu.Lock()
	isCurrent := c.conn == conn
	if isCurrent {
		c.conn = nil
	}
	c.connMu.Unlock()
	_ = conn.Close()
	if isCurrent {
		if cause != nil {
			c.log.Warn("onebot ws write failed, closed broken connection for reconnect", "err", cause)
		}
		c.failAllPending()
	}
}

type onebotSender struct {
	UserID   flexStr `json:"user_id"`
	Nickname string  `json:"nickname"`
	Card     string  `json:"card"`
	Role     string  `json:"role"`
}

type onebotRawFrame struct {
	Echo        string          `json:"echo"`
	Status      string          `json:"status"`
	RetCode     int             `json:"retcode"`
	Data        json.RawMessage `json:"data"`
	RespMsg     string          `json:"wording"`
	PostType    string          `json:"post_type"`
	MessageType string          `json:"message_type"`
	NoticeType  string          `json:"notice_type"`
	SubType     string          `json:"sub_type"`
	SelfID      flexStr         `json:"self_id"`
	GroupID     flexStr         `json:"group_id"`
	UserID      flexStr         `json:"user_id"`
	OperatorID  flexStr         `json:"operator_id"`
	TargetID    flexStr         `json:"target_id"`
	MessageID   flexStr         `json:"message_id"`
	Time        int64           `json:"time"`
	RawMessage  string          `json:"raw_message"`
	Message     json.RawMessage `json:"message"`
	Sender      onebotSender    `json:"sender"`
}

type onebotSegment struct {
	Type string `json:"type"`
	Data struct {
		Text     flexStr `json:"text"`
		QQ       flexStr `json:"qq"`
		ID       flexStr `json:"id"`
		Summary  flexStr `json:"summary"`
		URL      flexStr `json:"url"`
		File     flexStr `json:"file"`
		FileID   flexStr `json:"file_id"`
		FileSize flexStr `json:"file_size"`
		Duration flexStr `json:"duration"`
		Time     flexStr `json:"time"`
		Data     flexStr `json:"data"`
		Raw      *struct {
			FaceText flexStr `json:"faceText"`
		} `json:"raw"`
	} `json:"data"`
}

func (c *Client) handleFrame(raw []byte, onMessage func(*model.Message)) {
	var frame onebotRawFrame
	if json.Unmarshal(raw, &frame) != nil {
		return
	}
	if sid := string(frame.SelfID); sid != "" && c.SelfID() == "" {
		c.selfID.Store(sid)
	}
	if frame.Echo != "" && frame.PostType == "" {
		var apiMsg string
		_ = json.Unmarshal(frame.Message, &apiMsg)
		c.pendingMu.Lock()
		ch := c.pending[frame.Echo]
		delete(c.pending, frame.Echo)
		c.pendingMu.Unlock()
		if ch != nil {
			ch <- apiResponse{Status: frame.Status, RetCode: frame.RetCode, Data: frame.Data, Message: apiMsg, Wording: frame.RespMsg, Echo: frame.Echo}
		}
		return
	}
	if !c.inboundStopped.Load() && onMessage != nil {
		if msg := parseEventFrame(&frame, c.SelfID()); msg != nil {
			onMessage(msg)
		}
	}
}

func ParseEvent(raw []byte, fallbackSelfID string) *model.Message {
	var ev onebotRawFrame
	if json.Unmarshal(raw, &ev) != nil {
		return nil
	}
	return parseEventFrame(&ev, fallbackSelfID)
}

func makeChannelID(selfID, groupID, userID string, forceGroup bool) model.ChannelID {
	if forceGroup || groupID != "" {
		return model.MakeChannelID("onebot", selfID, model.ChannelGroup, groupID)
	}
	return model.MakeChannelID("onebot", selfID, model.ChannelDM, userID)
}

func isHTTPURL(s string) bool {
	return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")
}

func parseEventFrame(ev *onebotRawFrame, fallbackSelfID string) *model.Message {
	selfID, userID, groupID := cmp.Or(string(ev.SelfID), fallbackSelfID), string(ev.UserID), string(ev.GroupID)
	ts := time.Now()
	if ev.Time > 0 {
		ts = time.Unix(ev.Time, 0)
	}
	if ev.PostType == "notice" {
		if userID == "" || userID == selfID {
			return nil
		}
		msg := &model.Message{ChannelID: makeChannelID(selfID, groupID, userID, false), SenderID: userID, SenderName: userID, CreatedAt: ts}
		switch {
		case ev.NoticeType == "notify" && ev.SubType == "poke":
			targetID := string(ev.TargetID)
			msg.PokedBot = targetID == selfID
			msg.Parts = []model.Part{{Kind: model.PartPoke, TargetID: targetID, Text: "[戳一戳]"}}
		case ev.NoticeType == "group_recall" && groupID != "":
			msg.SilentNotice = true
			msg.Parts = []model.Part{{Kind: model.PartNotice, RefMsgID: string(ev.MessageID), TargetID: string(ev.OperatorID), Text: "[撤回了一条消息]"}}
		case ev.NoticeType == "group_increase" && groupID != "":
			msg.SilentNotice = true
			msg.Parts = []model.Part{{Kind: model.PartNotice, Text: "[加入了本群]"}}
		default:
			return nil
		}
		return msg
	}
	if ev.PostType != "message" && ev.PostType != "message_sent" {
		return nil
	}
	msg := &model.Message{
		ChannelID: makeChannelID(selfID, groupID, userID, ev.MessageType == "group"), PlatformMsgID: string(ev.MessageID),
		SenderID: userID, SenderName: cmp.Or(strings.TrimSpace(ev.Sender.Card), strings.TrimSpace(ev.Sender.Nickname), userID),
		SenderRole: strings.TrimSpace(ev.Sender.Role), FromBot: userID == selfID || ev.PostType == "message_sent", CreatedAt: ts,
	}
	var segs []onebotSegment
	if json.Unmarshal(ev.Message, &segs) == nil && len(segs) > 0 {
		msg.Parts = make([]model.Part, 0, len(segs))
		for i := range segs {
			d := &segs[i].Data
			switch segs[i].Type {
			case "text":
				if txt := string(d.Text); txt != "" {
					msg.Parts = append(msg.Parts, model.Part{Kind: model.PartText, Text: txt})
				}
			case "at":
				switch qq := string(d.QQ); qq {
				case "":
				case selfID:
					msg.MentionedBot = true
				case "all":
					msg.Parts = append(msg.Parts, model.Part{Kind: model.PartText, Text: "@全体成员"})
				default:
					msg.Parts = append(msg.Parts, model.Part{Kind: model.PartMention, TargetID: qq, Text: "@" + qq})
				}
			case "face":
				ft := ""
				if d.Raw != nil {
					ft = string(d.Raw.FaceText)
				}
				if ftxt := formatQQFace(string(d.ID), ft); ftxt != "" {
					msg.Parts = append(msg.Parts, model.Part{Kind: model.PartText, Text: ftxt})
				}
			case "mface":
				msg.Parts = append(msg.Parts, model.Part{Kind: model.PartText, Text: cmp.Or(strings.TrimSpace(string(d.Summary)), "[大表情]")})
			case "reply":
				if rid := string(d.ID); rid != "" {
					msg.ReplyToMsgID = rid
					msg.Parts = append(msg.Parts, model.Part{Kind: model.PartQuote, RefMsgID: rid})
				}
			case "image":
				msg.Parts = append(msg.Parts, model.Part{Kind: model.PartImage, URL: cmp.Or(string(d.URL), string(d.File)), FileID: string(d.File)})
			case "record":
				dur := cmp.Or(max(int(d.Duration.int64()), 0), max(int(d.Time.int64()), 0))
				msg.Parts = append(msg.Parts, model.Part{Kind: model.PartAudio, URL: string(d.URL), FileID: string(d.File), DurationMs: dur * 1000, ASRStatus: "pending"})
			case "video":
				msg.Parts = append(msg.Parts, model.Part{Kind: model.PartVideo, URL: string(d.URL), FileID: string(d.File)})
			case "file":
				msg.Parts = append(msg.Parts, model.Part{Kind: model.PartFile, Title: string(d.File), URL: string(d.URL), FileID: string(d.FileID), FileSize: d.FileSize.int64()})
			case "json":
				if card := parseQQJSONCard(string(d.Data)); card != nil {
					msg.Parts = append(msg.Parts, *card)
				}
			case "forward":
				msg.Parts = append(msg.Parts, model.Part{Kind: model.PartForward, FileID: string(d.ID)})
			}
		}
	} else if ev.RawMessage != "" {
		msg.Parts = append(msg.Parts, model.Part{Kind: model.PartText, Text: ev.RawMessage})
	}
	if len(msg.Parts) == 0 && !msg.MentionedBot {
		return nil
	}
	return msg
}

var (
	qqCardURLKeys  = [...]string{"qqdocurl", "jumpUrl", "jump_url", "musicUrl", "music_url", "url"}
	qqCardSkipKeys = []string{"preview", "icon", "avatar", "cover", "pic", "image"}
)

func jsonStr(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	return ""
}

func parseQQJSONCard(raw string) *model.Part {
	var m map[string]any
	if json.Unmarshal([]byte(raw), &m) != nil {
		return nil
	}
	prompt, metaTitle, summary, jumpURL, urlPrio := strings.TrimSpace(jsonStr(m["prompt"])), "", "", "", 99
	var walk func(any, int)
	walk = func(node any, depth int) {
		if depth > 6 || node == nil {
			return
		}
		switch x := node.(type) {
		case map[string]any:
			metaTitle, summary = cmp.Or(metaTitle, strings.TrimSpace(jsonStr(x["title"]))), cmp.Or(summary, strings.TrimSpace(jsonStr(x["desc"])))
			for prio, key := range qqCardURLKeys {
				if c := strings.TrimSpace(strings.ReplaceAll(jsonStr(x[key]), `\/`, "/")); isHTTPURL(c) && prio < urlPrio {
					jumpURL, urlPrio = c, prio
				}
			}
			for k, v := range x {
				if !slices.Contains(qqCardSkipKeys, k) {
					walk(v, depth+1)
				}
			}
		case []any:
			for _, item := range x {
				walk(item, depth+1)
			}
		}
	}
	walk(m["meta"], 0)
	title := cmp.Or(prompt, metaTitle)
	if prompt != "" && metaTitle != "" && !strings.Contains(title, metaTitle) && strings.HasPrefix(title, "[") && strings.HasSuffix(title, "]") {
		title += " " + metaTitle
	}
	if title == "" && summary == "" && jumpURL == "" {
		return nil
	}
	return &model.Part{Kind: model.PartCard, Title: title, Summary: summary, URL: jumpURL}
}

// --- Outbound OneBot v11 Actions ---

func (c *Client) callAPI(ctx context.Context, action string, params map[string]any) (apiResponse, error) {
	return c.callAPIWithTimeout(ctx, action, params, 0)
}

func (c *Client) callAPIWithTimeout(ctx context.Context, action string, params map[string]any, timeout time.Duration) (apiResponse, error) {
	c.connMu.Lock()
	conn := c.conn
	c.connMu.Unlock()
	if conn == nil {
		return apiResponse{}, errors.New("onebot: not connected")
	}
	echo, ch := fmt.Sprintf("ff_%d_%d", time.Now().UnixNano(), c.echoSeq.Add(1)), make(chan apiResponse, 1)
	c.pendingMu.Lock()
	c.pending[echo] = ch
	c.pendingMu.Unlock()
	defer func() { c.pendingMu.Lock(); delete(c.pending, echo); c.pendingMu.Unlock() }()

	reqPayload, err := json.Marshal(map[string]any{"action": action, "params": params, "echo": echo})
	if err != nil {
		return apiResponse{}, err
	}
	if timeout <= 0 {
		timeout = time.Duration(max(c.cfg.APITimeoutSec, 10)) * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// Abort before writing if caller deadline is nearly expired (<500ms) so gorilla/websocket never poisons Conn.
	if err := reqCtx.Err(); err != nil {
		return apiResponse{}, err
	}
	if dl, ok := reqCtx.Deadline(); ok && time.Until(dl) < 500*time.Millisecond {
		return apiResponse{}, context.DeadlineExceeded
	}
	c.writeMu.Lock()
	_ = conn.SetWriteDeadline(time.Now().Add(min(max(timeout, 5*time.Second), 60*time.Second)))
	err = conn.WriteMessage(websocket.TextMessage, reqPayload)
	c.writeMu.Unlock()
	if err != nil {
		c.detachConn(conn, err)
		return apiResponse{}, err
	}
	select {
	case resp, ok := <-ch:
		switch {
		case !ok:
			return apiResponse{}, errors.New("onebot: connection closed while awaiting response")
		case resp.RetCode == 0:
			return resp, nil
		case resp.RetCode == 1200 && !isForwardPackagingFailure(action, resp.Wording):
			return resp, fmt.Errorf("%w: %s", transport.ErrRiskMuted, resp.Wording)
		default:
			return resp, fmt.Errorf("onebot api %s failed: retcode=%d msg=%s %s", action, resp.RetCode, resp.Message, resp.Wording)
		}
	case <-reqCtx.Done():
		return apiResponse{}, reqCtx.Err()
	}
}

func isForwardPackagingFailure(action, wording string) bool {
	if action != "send_group_forward_msg" && action != "send_private_forward_msg" {
		return false
	}
	low := strings.ToLower(strings.TrimSpace(wording))
	return !util.ContainsAny(low, "禁言", "mute", "banned", "风控", "安全限制", "频繁", "被踢", "不在群") &&
		util.ContainsAny(low, "转发消息", "res_id", "multimsg", "forward")
}

func (c *Client) failAllPending() {
	c.pendingMu.Lock()
	for _, ch := range c.pending {
		close(ch)
	}
	clear(c.pending)
	c.pendingMu.Unlock()
}

func seg(typ string, data map[string]any) map[string]any {
	return map[string]any{"type": typ, "data": data}
}
func base64Seg(typ string, raw []byte) map[string]any {
	return seg(typ, map[string]any{"file": "base64://" + base64.StdEncoding.EncodeToString(raw)})
}
func parseIDOrString(s string) any {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n
	}
	return s
}

func (c *Client) callChannelAPI(ctx context.Context, ch model.ChannelID, groupAction, privAction string, params map[string]any, timeout time.Duration) (apiResponse, error) {
	_, _, kind, nativeID, ok := model.ParseChannelID(ch)
	if !ok {
		return apiResponse{}, fmt.Errorf("onebot: invalid channel id %q", ch)
	}
	action := privAction
	if kind == model.ChannelGroup {
		action, params["group_id"] = groupAction, parseIDOrString(nativeID)
	} else if _, hasUser := params["user_id"]; !hasUser {
		params["user_id"] = parseIDOrString(nativeID)
	}
	return c.callAPIWithTimeout(ctx, action, params, timeout)
}

func (c *Client) callChannelMsgID(ctx context.Context, ch model.ChannelID, groupAction, privAction string, params map[string]any, timeout time.Duration) (string, error) {
	resp, err := c.callChannelAPI(ctx, ch, groupAction, privAction, params, timeout)
	if err != nil {
		return "", err
	}
	var data struct {
		MessageID flexStr `json:"message_id"`
	}
	_ = json.Unmarshal(resp.Data, &data)
	return string(data.MessageID), nil
}

func (c *Client) sendSegments(ctx context.Context, ch model.ChannelID, replyTo string, timeout time.Duration, segs ...map[string]any) (string, error) {
	if replyTo != "" {
		segs = append([]map[string]any{seg("reply", map[string]any{"id": replyTo})}, segs...)
	}
	return c.callChannelMsgID(ctx, ch, "send_group_msg", "send_private_msg", map[string]any{"message": segs}, timeout)
}

func (c *Client) SendText(ctx context.Context, ch model.ChannelID, text string, opts transport.SendOptions) (string, error) {
	if opts.MentionUserID != "" && ch.IsGroup() {
		return c.sendSegments(ctx, ch, opts.ReplyToMsgID, 0, seg("at", map[string]any{"qq": opts.MentionUserID}), seg("text", map[string]any{"text": " " + text}))
	}
	return c.sendSegments(ctx, ch, opts.ReplyToMsgID, 0, seg("text", map[string]any{"text": text}))
}
func (c *Client) SendImage(ctx context.Context, ch model.ChannelID, imgBytes []byte, _ string, opts transport.SendOptions) (string, error) {
	return c.sendSegments(ctx, ch, opts.ReplyToMsgID, 0, base64Seg("image", imgBytes))
}
func (c *Client) SendVideo(ctx context.Context, ch model.ChannelID, videoBytes []byte, _ transport.SendOptions) (string, error) {
	if len(videoBytes) == 0 {
		return "", errors.New("onebot: empty video bytes")
	}
	return c.sendSegments(ctx, ch, "", time.Duration(max(c.cfg.APITimeoutSec, 60))*time.Second, base64Seg("video", videoBytes))
}

func (c *Client) SendForward(ctx context.Context, ch model.ChannelID, nodes []transport.ForwardNode, summary string) (string, error) {
	selfID, msgNodes, hasImages := c.SelfID(), make([]map[string]any, 0, len(nodes)), false
	for _, n := range nodes {
		content := make([]map[string]any, 0, 1+len(n.Images))
		if txt := strings.TrimSpace(n.Text); txt != "" {
			content = append(content, seg("text", map[string]any{"text": txt}))
		}
		for _, img := range n.Images {
			if len(img) > 0 {
				hasImages, content = true, append(content, base64Seg("image", img))
			}
		}
		if len(content) > 0 {
			msgNodes = append(msgNodes, seg("node", map[string]any{"uin": cmp.Or(strings.TrimSpace(n.SenderID), selfID), "name": cmp.Or(strings.TrimSpace(n.SenderName), "fatfish"), "content": content}))
		}
	}
	if len(msgNodes) == 0 {
		return "", errors.New("onebot: empty forward nodes")
	}
	params := map[string]any{"messages": msgNodes}
	if s := strings.TrimSpace(summary); s != "" {
		params["summary"] = s
	}
	var timeout time.Duration
	if hasImages {
		timeout = time.Duration(max(c.cfg.APITimeoutSec, 45)) * time.Second
	}
	return c.callChannelMsgID(ctx, ch, "send_group_forward_msg", "send_private_forward_msg", params, timeout)
}

func (c *Client) SendPoke(ctx context.Context, ch model.ChannelID, targetUserID string) error {
	_, err := c.callChannelAPI(ctx, ch, "group_poke", "friend_poke", map[string]any{"user_id": flexStr(targetUserID).int64()}, 0)
	return err
}
func (c *Client) SendReaction(ctx context.Context, _ model.ChannelID, platformMsgID, emojiID string) error {
	_, err := c.callAPI(ctx, "set_msg_emoji_like", map[string]any{"message_id": flexStr(platformMsgID).int64(), "emoji_id": emojiID})
	return err
}

func (c *Client) FetchAudio(ctx context.Context, fileID, outFormat string) ([]byte, string, error) {
	outFormat = cmp.Or(outFormat, "wav")
	resp, err := c.callAPI(ctx, "get_record", map[string]any{"file": fileID, "out_format": outFormat})
	if err != nil {
		return nil, "", err
	}
	var data struct {
		File   string `json:"file"`
		URL    string `json:"url"`
		Base64 string `json:"base64"`
	}
	if err := json.Unmarshal(resp.Data, &data); err != nil {
		return nil, "", err
	}
	fname := "voice." + outFormat
	if data.Base64 != "" {
		raw, err := base64.StdEncoding.DecodeString(data.Base64)
		return raw, fname, err
	}
	if data.File != "" {
		if raw, err := os.ReadFile(data.File); err == nil {
			return raw, fname, nil
		}
	}
	if isHTTPURL(data.URL) {
		raw, _, code, err := netutil.FetchLimited(ctx, cmp.Or(c.httpCli, http.DefaultClient), data.URL, 16<<20, nil)
		if err != nil {
			return nil, "", err
		}
		if code < 200 || code >= 300 {
			return nil, "", fmt.Errorf("onebot: fetch audio HTTP %d", code)
		}
		return raw, fname, nil
	}
	return nil, "", errors.New("onebot: get_record returned no readable audio data")
}

func (c *Client) GetForward(ctx context.Context, forwardID string, maxNodes int) ([]model.Part, error) {
	if strings.TrimSpace(forwardID) == "" {
		return nil, nil
	}
	if maxNodes <= 0 || maxNodes > 20 {
		maxNodes = 20
	}
	resp, err := c.callAPI(ctx, "get_forward_msg", map[string]any{"id": forwardID})
	if err != nil {
		return nil, err
	}
	var data struct {
		Messages []struct {
			Sender  onebotSender    `json:"sender"`
			Content json.RawMessage `json:"content"`
			Message json.RawMessage `json:"message"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(resp.Data, &data); err != nil {
		return nil, err
	}
	const maxForwardImages = 3
	fwdImgCount, nodes := 0, make([]model.Part, 0, min(len(data.Messages), maxNodes))
	for _, m := range data.Messages {
		if len(nodes) >= maxNodes {
			break
		}
		rawMsg := m.Message
		if len(rawMsg) == 0 {
			rawMsg = m.Content
		}
		sender := cmp.Or(strings.TrimSpace(m.Sender.Nickname), string(m.Sender.UserID))
		var txt string
		var imgParts []model.Part
		var segs []onebotSegment
		if json.Unmarshal(rawMsg, &segs) == nil && len(segs) > 0 {
			var parts []string
			for i := range segs {
				d := &segs[i].Data
				switch segs[i].Type {
				case "text":
					if t := strings.TrimSpace(string(d.Text)); t != "" {
						parts = append(parts, t)
					}
				case "image":
					imgURL := strings.TrimSpace(string(d.URL))
					if cand := strings.TrimSpace(string(d.File)); imgURL == "" && isHTTPURL(cand) {
						imgURL = cand
					}
					if imgURL != "" && fwdImgCount < maxForwardImages {
						fwdImgCount++
						imgParts, parts = append(imgParts, model.Part{Kind: model.PartImage, URL: imgURL, Text: sender}), append(parts, "[转发内图片]")
					} else {
						parts = append(parts, "[转发内图片，当前不可见]")
					}
				case "json":
					if card := parseQQJSONCard(string(d.Data)); card != nil {
						parts = append(parts, strings.TrimSpace(fmt.Sprintf("[卡片: %s %s %s]", card.Title, card.Summary, card.URL)))
					}
				}
			}
			txt = strings.Join(parts, " ")
		} else {
			_ = json.Unmarshal(rawMsg, &txt)
		}
		if txt = strings.TrimSpace(txt); txt != "" {
			nodes = append(nodes, model.Part{Kind: model.PartText, Text: fmt.Sprintf("%s: %s", sender, txt)})
		}
		if rem := maxNodes + maxForwardImages - len(nodes); rem > 0 && len(imgParts) > 0 {
			nodes = append(nodes, imgParts[:min(len(imgParts), rem)]...)
		}
	}
	return nodes, nil
}

func (c *Client) GetMessage(ctx context.Context, ch model.ChannelID, platformMsgID string) (*model.Message, error) {
	resp, err := c.callAPI(ctx, "get_msg", map[string]any{"message_id": flexStr(platformMsgID).int64()})
	if err != nil {
		return nil, err
	}
	var ev onebotRawFrame
	if err := json.Unmarshal(resp.Data, &ev); err != nil {
		return nil, err
	}
	ev.PostType, ev.SelfID, ev.MessageType = "message", flexStr(c.SelfID()), "private"
	if ch.IsGroup() {
		ev.MessageType, ev.GroupID = "group", flexStr(ch.NativeID())
	}
	if msg := parseEventFrame(&ev, c.SelfID()); msg != nil {
		return msg, nil
	}
	return nil, errors.New("onebot: failed to parse get_msg payload")
}
