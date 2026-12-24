package onebot

import (
	"bufio"
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net"
	"net/http"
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

const wsPingInterval, wsPongTimeout = 30 * time.Second, 90 * time.Second

type (
	pendingEntry struct {
		ch   chan apiResponse
		conn *websocket.Conn
	}
	// Client implements transport.Transport over OneBot v11 WebSocket (NapCat compatible).
	// The WS reader goroutine strictly decodes and dispatches without performing heavy I/O.
	Client struct {
		cfg               config.OneBotConfig
		log               *slog.Logger
		selfID            atomic.Value
		echoSeq           atomic.Int64
		connMu, pendingMu sync.Mutex
		writeSem          chan struct{}
		conn              *websocket.Conn
		hadConn           bool
		disconnectedAt    time.Time
		revSrv            *http.Server
		httpBox           *netutil.ClientBox
		httpCli           *http.Client // kept for internal test compatibility
		pending           map[string]pendingEntry
		inboundStopped    atomic.Bool
		stopOnce          sync.Once
		stopCh            chan struct{}
	}
	apiResponse struct {
		Status  string          `json:"status"`
		RetCode int             `json:"retcode"`
		Data    json.RawMessage `json:"data"`
		Message string          `json:"message"`
		Wording string          `json:"wording"`
		Echo    string          `json:"echo"`
	}
	// flexStr unmarshals a JSON string, number, boolean, or null into a string without float64 precision loss.
	flexStr string
)

func (f *flexStr) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		*f = ""
	} else if b[0] == '"' {
		return json.Unmarshal(b, (*string)(f))
	} else {
		*f = flexStr(b)
	}
	return nil
}
func (f flexStr) int64() int64 { n, _ := strconv.ParseInt(string(f), 10, 64); return n }

var streamBufPool = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, 32<<10) }}

func New(cfg config.OneBotConfig, logger *slog.Logger) *Client {
	box := netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 30 * time.Second})
	c := &Client{
		cfg: cfg, log: cmp.Or(logger, slog.Default()),
		writeSem: make(chan struct{}, 1),
		httpBox:  box,
		httpCli:  box.Get(),
		pending:  make(map[string]pendingEntry), stopCh: make(chan struct{}),
	}
	c.selfID.Store(cfg.SelfID)
	return c
}

// UpdateHTTPConfig updates SSRF allowlists and optional proxy settings for media downloads.
func (c *Client) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	if c != nil && c.httpBox != nil {
		c.httpBox.UpdateConfig(allowHosts, overseasProxyURL)
	}
}

func (c *Client) mediaHTTPClient(timeout time.Duration) *http.Client {
	var base *http.Client
	if c.httpBox != nil {
		base = c.httpBox.Get()
	} else if c.httpCli != nil {
		base = c.httpCli
	} else {
		base = netutil.NewSafeHTTPClient(netutil.SafeClientOptions{Timeout: timeout})
	}
	if timeout <= 0 || base.Timeout == timeout {
		return base
	}
	cp := *base
	cp.Timeout = timeout
	return &cp
}

func tokenMatchesConstTime(want, got string) bool {
	if want == "" {
		return true
	}
	return got != "" && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}
func (c *Client) SelfID() string     { s, _ := c.selfID.Load().(string); return cmp.Or(s, c.cfg.SelfID) }
func (c *Client) StopInbound() error { c.inboundStopped.Store(true); return nil }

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
	srv := &http.Server{
		Addr: c.cfg.WSListen, ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if c.cfg.Token != "" {
				auth := strings.TrimSpace(r.Header.Get("Authorization"))
				if len(auth) >= 7 && strings.EqualFold(auth[:7], "Bearer ") {
					auth = strings.TrimSpace(auth[7:])
				}
				qTok := strings.TrimSpace(r.URL.Query().Get("access_token"))
				if !tokenMatchesConstTime(c.cfg.Token, auth) && !tokenMatchesConstTime(c.cfg.Token, qTok) {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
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
		}),
	}
	ln, err := net.Listen("tcp", c.cfg.WSListen)
	if err != nil {
		return fmt.Errorf("onebot: listen %s: %w", c.cfg.WSListen, err)
	}
	c.connMu.Lock()
	c.revSrv = srv
	c.connMu.Unlock()
	go func() {
		c.log.Info("onebot reverse ws listening", "addr", ln.Addr().String())
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.log.Error("onebot reverse ws server error", "err", err)
		}
	}()
	return nil
}
func (c *Client) Stop() error {
	c.inboundStopped.Store(true)
	c.stopOnce.Do(func() {
		close(c.stopCh)
		c.connMu.Lock()
		srv, conn := c.revSrv, c.conn
		c.revSrv, c.conn = nil, nil
		c.connMu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		c.failPendingFor(nil)
		if srv != nil {
			sdCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = srv.Shutdown(sdCtx)
		}
		if c.httpBox != nil {
			if hc := c.httpBox.Get(); hc != nil {
				hc.CloseIdleConnections()
			}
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
	for backoff := minB; ctx.Err() == nil; {
		select {
		case <-c.stopCh:
			return
		default:
		}
		conn, err := c.dialWS(ctx, 10*time.Second)
		if err != nil {
			c.log.Warn("onebot ws dial failed", "err", err, "retry_in", backoff)
			select {
			case <-time.After(backoff):
				backoff = min(backoff*2, maxB)
			case <-ctx.Done():
				return
			case <-c.stopCh:
				return
			}
			continue
		}
		backoff = minB
		c.log.Info("onebot ws connected", "url", c.cfg.WSURL)
		c.attachAndReadLoop(ctx, conn, onMessage)
	}
}
func (c *Client) IsConnected() bool {
	c.connMu.Lock()
	ok := c.conn != nil
	c.connMu.Unlock()
	return ok
}

func (c *Client) attachAndReadLoop(ctx context.Context, conn *websocket.Conn, onMessage func(*model.Message)) {
	c.connMu.Lock()
	oldConn := c.conn
	wasDisconnected := c.hadConn && oldConn == nil && !c.disconnectedAt.IsZero()
	downtime := time.Duration(0)
	if wasDisconnected {
		downtime = time.Since(c.disconnectedAt).Round(time.Second)
	}
	c.conn = conn
	c.hadConn = true
	c.disconnectedAt = time.Time{}
	c.connMu.Unlock()
	if wasDisconnected && downtime >= 30*time.Second {
		c.log.Info("onebot ws reconnected after outage", "downtime_sec", int64(downtime.Seconds()))
	}
	if oldConn != nil && oldConn != conn {
		_ = oldConn.Close()
		c.failPendingFor(oldConn)
	}
	defer c.detachConn(conn, nil)
	conn.SetReadLimit(32 << 20)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongTimeout))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(wsPongTimeout)) })
	pingCtx, stopPing := context.WithCancel(ctx)
	defer stopPing()
	go func() {
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-pingCtx.Done():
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
		if c.disconnectedAt.IsZero() {
			c.disconnectedAt = time.Now()
		}
	}
	c.connMu.Unlock()
	_ = conn.Close()
	if isCurrent && cause != nil {
		c.log.Warn("onebot ws write failed, closed broken connection for reconnect", "err", cause)
	}
	c.failPendingFor(conn)
}

type (
	onebotSender struct {
		UserID   flexStr `json:"user_id"`
		Nickname string  `json:"nickname"`
		Card     string  `json:"card"`
		Role     string  `json:"role"`
	}
	onebotRawFrame struct {
		apiResponse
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
	onebotSegment struct {
		Type string `json:"type"`
		Data struct {
			Text     flexStr `json:"text"`
			QQ       flexStr `json:"qq"`
			ID       flexStr `json:"id"`
			Summary  flexStr `json:"summary"`
			URL      flexStr `json:"url"`
			File     flexStr `json:"file"`
			FileID   flexStr `json:"file_id"`
			Path     flexStr `json:"path"`
			FileSize flexStr `json:"file_size"`
			Duration flexStr `json:"duration"`
			Time     flexStr `json:"time"`
			Data     flexStr `json:"data"`
			Raw      *struct {
				FaceText flexStr `json:"faceText"`
			} `json:"raw"`
		} `json:"data"`
	}
)

func (c *Client) handleFrame(raw []byte, onMessage func(*model.Message)) {
	var frame onebotRawFrame
	if json.Unmarshal(raw, &frame) != nil {
		return
	}
	if sid := string(frame.SelfID); sid != "" && c.SelfID() == "" {
		c.selfID.Store(sid)
	}
	if frame.Echo != "" && frame.PostType == "" {
		resp := frame.apiResponse
		_ = json.Unmarshal(frame.Message, &resp.Message)
		c.pendingMu.Lock()
		pe, ok := c.pending[frame.Echo]
		delete(c.pending, frame.Echo)
		c.pendingMu.Unlock()
		if ok && pe.ch != nil {
			pe.ch <- resp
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
	selfID, userID, groupID, ts := cmp.Or(string(ev.SelfID), fallbackSelfID), string(ev.UserID), string(ev.GroupID), time.Now()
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
			msg.PokedBot, msg.Parts = string(ev.TargetID) == selfID, []model.Part{{Kind: model.PartPoke, TargetID: string(ev.TargetID), Text: "[戳一戳]"}}
		case ev.NoticeType == "group_recall" && groupID != "":
			msg.SilentNotice, msg.Parts = true, []model.Part{{Kind: model.PartNotice, RefMsgID: string(ev.MessageID), TargetID: string(ev.OperatorID), Text: "[撤回了一条消息]"}}
		case ev.NoticeType == "group_increase" && groupID != "":
			msg.SilentNotice, msg.Parts = true, []model.Part{{Kind: model.PartNotice, Text: "[加入了本群]"}}
		default:
			return nil
		}
		return msg
	}
	if ev.PostType != "message" && ev.PostType != "message_sent" {
		return nil
	}
	chanUserID := userID
	if ev.PostType == "message_sent" && ev.MessageType != "group" && groupID == "" {
		if tid := string(ev.TargetID); tid != "" && tid != "0" {
			chanUserID = tid
		}
	}
	msg := &model.Message{
		ChannelID: makeChannelID(selfID, groupID, chanUserID, ev.MessageType == "group"), PlatformMsgID: string(ev.MessageID),
		SenderID: userID, SenderName: cmp.Or(strings.TrimSpace(ev.Sender.Card), strings.TrimSpace(ev.Sender.Nickname), userID),
		SenderRole: strings.TrimSpace(ev.Sender.Role), FromBot: userID == selfID || ev.PostType == "message_sent", CreatedAt: ts,
	}
	add := func(p model.Part) { msg.Parts = append(msg.Parts, p) }
	var segs []onebotSegment
	if json.Unmarshal(ev.Message, &segs) == nil && len(segs) > 0 {
		msg.Parts = make([]model.Part, 0, len(segs))
		for i := range segs {
			d := &segs[i].Data
			switch segs[i].Type {
			case "text":
				if txt := string(d.Text); txt != "" {
					add(model.Part{Kind: model.PartText, Text: txt})
				}
			case "at":
				if qq := string(d.QQ); qq == selfID {
					msg.MentionedBot = true
				} else if qq == "all" {
					add(model.Part{Kind: model.PartText, Text: "@全体成员"})
				} else if qq != "" {
					add(model.Part{Kind: model.PartMention, TargetID: qq, Text: "@" + qq})
				}
			case "face":
				ft := ""
				if d.Raw != nil {
					ft = string(d.Raw.FaceText)
				}
				if ftxt := formatQQFace(string(d.ID), ft); ftxt != "" {
					add(model.Part{Kind: model.PartText, Text: ftxt})
				}
			case "mface":
				lbl := cmp.Or(strings.TrimSpace(string(d.Summary)), "[大表情]")
				if u := strings.TrimSpace(string(d.URL)); isHTTPURL(u) {
					add(model.Part{Kind: model.PartImage, URL: u, Text: lbl})
				} else {
					add(model.Part{Kind: model.PartText, Text: lbl})
				}
			case "reply":
				if rid := string(d.ID); rid != "" {
					msg.ReplyToMsgID = rid
					add(model.Part{Kind: model.PartQuote, RefMsgID: rid})
				}
			case "image":
				add(model.Part{Kind: model.PartImage, URL: cmp.Or(string(d.URL), string(d.File)), FileID: string(d.File), Text: strings.TrimSpace(string(d.Summary))})
			case "record":
				add(model.Part{Kind: model.PartAudio, URL: string(d.URL), FileID: string(d.File), DurationMs: cmp.Or(max(int(d.Duration.int64()), 0), max(int(d.Time.int64()), 0)) * 1000, ASRStatus: "pending"})
			case "video":
				add(model.Part{
					Kind:        model.PartVideo,
					URL:         string(d.URL),
					FileID:      cmp.Or(string(d.FileID), string(d.File)),
					Title:       cmp.Or(string(d.File), string(d.Path)),
					FileSize:    d.FileSize.int64(),
					DurationMs:  max(int(d.Duration.int64()), 0) * 1000,
					MediaStatus: "pending",
				})
			case "file":
				add(model.Part{Kind: model.PartFile, Title: string(d.File), URL: string(d.URL), FileID: string(d.FileID), FileSize: d.FileSize.int64()})
			case "json":
				if card := parseQQJSONCard(string(d.Data)); card != nil {
					add(*card)
				}
			case "forward":
				add(model.Part{Kind: model.PartForward, FileID: string(d.ID)})
			}
		}
	} else if ev.RawMessage != "" {
		add(model.Part{Kind: model.PartText, Text: ev.RawMessage})
	}
	if len(msg.Parts) == 0 && !msg.MentionedBot {
		return nil
	}
	return msg
}

var qqCardURLKeys, qqCardSkipKeys = [...]string{"qqdocurl", "jumpUrl", "jump_url", "musicUrl", "music_url", "url"}, []string{"preview", "icon", "avatar", "cover", "pic", "image"}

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
				if c := strings.TrimSpace(html.UnescapeString(strings.ReplaceAll(jsonStr(x[key]), `\/`, "/"))); isHTTPURL(c) && prio < urlPrio {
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
func (c *Client) acquireWriteSlot(ctx context.Context) error {
	if c.writeSem == nil {
		return nil
	}
	select {
	case c.writeSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.stopCh:
		return errors.New("onebot: client stopped")
	}
}

func (c *Client) releaseWriteSlot() {
	if c.writeSem != nil {
		<-c.writeSem
	}
}

func (c *Client) callAPIWithTimeout(ctx context.Context, action string, params map[string]any, timeout time.Duration) (apiResponse, error) {
	return c.callAPIExec(ctx, action, timeout, func(conn *websocket.Conn, echo string) error {
		reqPayload, err := json.Marshal(map[string]any{"action": action, "params": params, "echo": echo})
		if err != nil {
			return err
		}
		return conn.WriteMessage(websocket.TextMessage, reqPayload)
	})
}

// callAPIStreaming writes a OneBot v11 action JSON frame directly into the WebSocket writer
// so multi-megabyte media base64 payloads stream with O(1) ~32 KiB buffer RAM instead of 4-5x copies.
func (c *Client) callAPIStreaming(ctx context.Context, action string, timeout time.Duration, writeParams func(w *bufio.Writer) error) (apiResponse, error) {
	actionJSON, _ := json.Marshal(action)
	return c.callAPIExec(ctx, action, timeout, func(conn *websocket.Conn, echo string) error {
		echoJSON, _ := json.Marshal(echo)
		wc, err := conn.NextWriter(websocket.TextMessage)
		if err != nil {
			return err
		}
		bw := streamBufPool.Get().(*bufio.Writer)
		bw.Reset(wc)
		defer func() {
			bw.Reset(nil)
			streamBufPool.Put(bw)
		}()
		_, err = bw.WriteString(`{"action":`)
		if err == nil {
			_, err = bw.Write(actionJSON)
		}
		if err == nil {
			_, err = bw.WriteString(`,"echo":`)
		}
		if err == nil {
			_, err = bw.Write(echoJSON)
		}
		if err == nil {
			_, err = bw.WriteString(`,"params":{`)
		}
		if err == nil {
			err = writeParams(bw)
		}
		if err == nil {
			_, err = bw.WriteString(`}}`)
		}
		if err == nil {
			err = bw.Flush()
		}
		if cerr := wc.Close(); err == nil {
			err = cerr
		}
		return err
	})
}

func (c *Client) callAPIExec(ctx context.Context, action string, timeout time.Duration, writeFrame func(conn *websocket.Conn, echo string) error) (apiResponse, error) {
	timeout = cmp.Or(max(timeout, 0), time.Duration(max(c.cfg.APITimeoutSec, 10))*time.Second)
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if reqCtx.Err() != nil {
		return apiResponse{}, reqCtx.Err()
	}
	if dl, ok := reqCtx.Deadline(); ok && time.Until(dl) < 500*time.Millisecond {
		return apiResponse{}, context.DeadlineExceeded
	}
	if err := c.acquireWriteSlot(reqCtx); err != nil {
		return apiResponse{}, err
	}
	// Re-read active connection AFTER acquiring write slot so reconnects while waiting never write to a stale conn.
	c.connMu.Lock()
	conn := c.conn
	c.connMu.Unlock()
	if conn == nil {
		c.releaseWriteSlot()
		return apiResponse{}, errors.New("onebot: not connected")
	}
	if reqCtx.Err() != nil {
		c.releaseWriteSlot()
		return apiResponse{}, reqCtx.Err()
	}
	writeDL := time.Now().Add(min(max(timeout, 5*time.Second), 60*time.Second))
	if dl, ok := reqCtx.Deadline(); ok {
		if time.Until(dl) < 500*time.Millisecond {
			c.releaseWriteSlot()
			return apiResponse{}, context.DeadlineExceeded
		}
		if dl.Before(writeDL) {
			writeDL = dl
		}
	}
	echo, ch := fmt.Sprintf("ff_%d_%d", time.Now().UnixNano(), c.echoSeq.Add(1)), make(chan apiResponse, 1)
	c.pendingMu.Lock()
	c.pending[echo] = pendingEntry{ch: ch, conn: conn}
	c.pendingMu.Unlock()
	defer func() { c.pendingMu.Lock(); delete(c.pending, echo); c.pendingMu.Unlock() }()

	_ = conn.SetWriteDeadline(writeDL)
	err := writeFrame(conn, echo)
	c.releaseWriteSlot()
	if err != nil {
		c.detachConn(conn, err)
		return apiResponse{}, err
	}
	select {
	case resp, ok := <-ch:
		if !ok {
			return apiResponse{}, errors.New("onebot: connection closed while awaiting response")
		}
		if resp.RetCode == 0 {
			return resp, nil
		}
		if resp.RetCode == 1200 && !isForwardPackagingFailure(action, resp.Wording) {
			return resp, fmt.Errorf("%w: %s", transport.ErrRiskMuted, resp.Wording)
		}
		return resp, fmt.Errorf("onebot api %s failed: retcode=%d msg=%s %s", action, resp.RetCode, resp.Message, resp.Wording)
	case <-reqCtx.Done():
		return apiResponse{}, reqCtx.Err()
	case <-c.stopCh:
		return apiResponse{}, errors.New("onebot: client stopped")
	}
}

func writeStreamTargetField(bw *bufio.Writer, kind model.ChannelKind, nativeID string) error {
	key := `"user_id":`
	if kind == model.ChannelGroup {
		key = `"group_id":`
	}
	if _, err := bw.WriteString(key); err != nil {
		return err
	}
	val, err := json.Marshal(parseIDOrString(nativeID))
	if err != nil {
		return err
	}
	_, err = bw.Write(val)
	return err
}

func writeStreamBase64Seg(bw *bufio.Writer, segType string, raw []byte) error {
	if _, err := bw.WriteString(`{"type":"` + segType + `","data":{"file":"base64://`); err != nil {
		return err
	}
	enc := base64.NewEncoder(base64.StdEncoding, bw)
	if _, err := enc.Write(raw); err != nil {
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	_, err := bw.WriteString(`"}}`)
	return err
}

func (c *Client) sendMediaStreaming(ctx context.Context, ch model.ChannelID, replyTo, segType string, raw []byte, timeout time.Duration) (string, error) {
	_, _, kind, nativeID, ok := model.ParseChannelID(ch)
	if !ok {
		return "", fmt.Errorf("onebot: invalid channel id %q", ch)
	}
	action := "send_private_msg"
	if kind == model.ChannelGroup {
		action = "send_group_msg"
	}
	resp, err := c.callAPIStreaming(ctx, action, timeout, func(bw *bufio.Writer) error {
		if err := writeStreamTargetField(bw, kind, nativeID); err != nil {
			return err
		}
		if _, err := bw.WriteString(`,"message":[`); err != nil {
			return err
		}
		if replyTo != "" {
			rid, _ := json.Marshal(replyTo)
			if _, err := bw.WriteString(`{"type":"reply","data":{"id":`); err != nil {
				return err
			}
			if _, err := bw.Write(rid); err != nil {
				return err
			}
			if _, err := bw.WriteString(`}},`); err != nil {
				return err
			}
		}
		if err := writeStreamBase64Seg(bw, segType, raw); err != nil {
			return err
		}
		_, err := bw.WriteString(`]`)
		return err
	})
	if err != nil {
		return "", err
	}
	var data struct {
		MessageID flexStr `json:"message_id"`
	}
	_ = json.Unmarshal(resp.Data, &data)
	return string(data.MessageID), nil
}
func isForwardPackagingFailure(action, wording string) bool {
	low := strings.ToLower(strings.TrimSpace(wording))
	return (action == "send_group_forward_msg" || action == "send_private_forward_msg") &&
		!util.ContainsAny(low, "禁言", "mute", "banned", "风控", "安全限制", "频繁", "被踢", "不在群") && util.ContainsAny(low, "转发消息", "res_id", "multimsg", "forward")
}
func (c *Client) failPendingFor(target *websocket.Conn) {
	c.pendingMu.Lock()
	for echo, pe := range c.pending {
		if target == nil || pe.conn == target {
			close(pe.ch)
			delete(c.pending, echo)
		}
	}
	c.pendingMu.Unlock()
}
func seg(typ string, data map[string]any) map[string]any {
	return map[string]any{"type": typ, "data": data}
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
	segs := ParseOutboundFaceSegments(text)
	if opts.MentionUserID != "" && ch.IsGroup() {
		if len(segs) > 0 && segs[0]["type"] == "text" {
			data := segs[0]["data"].(map[string]any)
			data["text"] = " " + data["text"].(string)
			segs = append([]map[string]any{seg("at", map[string]any{"qq": opts.MentionUserID})}, segs...)
		} else {
			segs = append([]map[string]any{seg("at", map[string]any{"qq": opts.MentionUserID}), seg("text", map[string]any{"text": " "})}, segs...)
		}
	}
	return c.sendSegments(ctx, ch, opts.ReplyToMsgID, 0, segs...)
}
func (c *Client) SendImage(ctx context.Context, ch model.ChannelID, imgBytes []byte, _ string, opts transport.SendOptions) (string, error) {
	return c.sendMediaStreaming(ctx, ch, opts.ReplyToMsgID, "image", imgBytes, time.Duration(max(c.cfg.APITimeoutSec, 45))*time.Second)
}
func (c *Client) SendVideo(ctx context.Context, ch model.ChannelID, videoBytes []byte, _ transport.SendOptions) (string, error) {
	if len(videoBytes) == 0 {
		return "", errors.New("onebot: empty video bytes")
	}
	return c.sendMediaStreaming(ctx, ch, "", "video", videoBytes, time.Duration(max(c.cfg.APITimeoutSec, 90))*time.Second)
}
func (c *Client) SendForward(ctx context.Context, ch model.ChannelID, nodes []transport.ForwardNode, summary string) (string, error) {
	_, _, kind, nativeID, ok := model.ParseChannelID(ch)
	if !ok {
		return "", fmt.Errorf("onebot: invalid channel id %q", ch)
	}
	selfID := c.SelfID()
	type validNode struct {
		uin, name, text string
		images          [][]byte
	}
	valid := make([]validNode, 0, len(nodes))
	hasImages := false
	for _, n := range nodes {
		txt := strings.TrimSpace(n.Text)
		var imgs [][]byte
		for _, img := range n.Images {
			if len(img) > 0 {
				hasImages = true
				imgs = append(imgs, img)
			}
		}
		if txt == "" && len(imgs) == 0 {
			continue
		}
		valid = append(valid, validNode{
			uin:    cmp.Or(strings.TrimSpace(n.SenderID), selfID),
			name:   cmp.Or(strings.TrimSpace(n.SenderName), "fatfish"),
			text:   txt,
			images: imgs,
		})
	}
	if len(valid) == 0 {
		return "", errors.New("onebot: empty forward nodes")
	}
	timeout := time.Duration(0)
	if hasImages {
		timeout = time.Duration(max(c.cfg.APITimeoutSec, 45)) * time.Second
	}
	action := "send_private_forward_msg"
	if kind == model.ChannelGroup {
		action = "send_group_forward_msg"
	}
	sumTrim := strings.TrimSpace(summary)
	resp, err := c.callAPIStreaming(ctx, action, timeout, func(bw *bufio.Writer) error {
		if err := writeStreamTargetField(bw, kind, nativeID); err != nil {
			return err
		}
		if sumTrim != "" {
			sb, _ := json.Marshal(sumTrim)
			if _, err := bw.WriteString(`,"summary":`); err != nil {
				return err
			}
			if _, err := bw.Write(sb); err != nil {
				return err
			}
		}
		if _, err := bw.WriteString(`,"messages":[`); err != nil {
			return err
		}
		for i, n := range valid {
			if i > 0 {
				if err := bw.WriteByte(','); err != nil {
					return err
				}
			}
			uinB, _ := json.Marshal(n.uin)
			nameB, _ := json.Marshal(n.name)
			if _, err := bw.WriteString(`{"type":"node","data":{"uin":`); err != nil {
				return err
			}
			if _, err := bw.Write(uinB); err != nil {
				return err
			}
			if _, err := bw.WriteString(`,"name":`); err != nil {
				return err
			}
			if _, err := bw.Write(nameB); err != nil {
				return err
			}
			if _, err := bw.WriteString(`,"content":[`); err != nil {
				return err
			}
			wroteSeg := false
			if n.text != "" {
				txtB, _ := json.Marshal(n.text)
				if _, err := bw.WriteString(`{"type":"text","data":{"text":`); err != nil {
					return err
				}
				if _, err := bw.Write(txtB); err != nil {
					return err
				}
				if _, err := bw.WriteString(`}}`); err != nil {
					return err
				}
				wroteSeg = true
			}
			for _, img := range n.images {
				if wroteSeg {
					if err := bw.WriteByte(','); err != nil {
						return err
					}
				}
				if err := writeStreamBase64Seg(bw, "image", img); err != nil {
					return err
				}
				wroteSeg = true
			}
			if _, err := bw.WriteString(`]}}`); err != nil {
				return err
			}
		}
		_, err := bw.WriteString(`]`)
		return err
	})
	if err != nil {
		return "", err
	}
	var data struct {
		MessageID flexStr `json:"message_id"`
	}
	_ = json.Unmarshal(resp.Data, &data)
	return string(data.MessageID), nil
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
	var data struct{ File, URL, Base64 string }
	if err := json.Unmarshal(resp.Data, &data); err != nil {
		return nil, "", err
	}
	fname := "voice." + outFormat
	if data.Base64 != "" {
		if int64(len(data.Base64)*3/4) > 16<<20 {
			return nil, "", netutil.ErrResponseTooLarge
		}
		raw, err := base64.StdEncoding.DecodeString(data.Base64)
		return raw, fname, err
	}
	if !isHTTPURL(data.URL) {
		return nil, "", errors.New("onebot: get_record returned no readable audio data")
	}
	raw, _, code, err := netutil.FetchLimited(ctx, c.mediaHTTPClient(15*time.Second), data.URL, 16<<20, nil)
	if err != nil {
		return nil, "", err
	}
	if code < 200 || code >= 300 {
		return nil, "", fmt.Errorf("onebot: fetch audio HTTP %d", code)
	}
	return raw, fname, nil
}
func (c *Client) FetchVideo(ctx context.Context, rawURL, fileID string, maxBytes int64) ([]byte, string, error) {
	if maxBytes <= 0 {
		maxBytes = 25 << 20
	}
	vidCli := c.mediaHTTPClient(45 * time.Second)
	fetchURL := func(u string) ([]byte, error) {
		raw, ct, code, err := netutil.FetchLimited(ctx, vidCli, u, maxBytes, nil)
		if err != nil {
			return nil, err
		}
		if code < 200 || code >= 300 || len(raw) == 0 {
			return nil, fmt.Errorf("onebot: fetch video HTTP %d", code)
		}
		lowCT := strings.ToLower(strings.TrimSpace(strings.Split(ct, ";")[0]))
		if strings.HasPrefix(lowCT, "text/html") || strings.HasPrefix(lowCT, "application/xhtml") || strings.HasPrefix(lowCT, "application/json") {
			return nil, fmt.Errorf("onebot: fetch video non-media content-type %q", ct)
		}
		return raw, nil
	}

	if u := strings.TrimSpace(rawURL); isHTTPURL(u) {
		if raw, err := fetchURL(u); err == nil {
			return raw, "video.mp4", nil
		} else if errors.Is(err, netutil.ErrResponseTooLarge) {
			return nil, "", err
		}
	}
	fid := strings.TrimSpace(fileID)
	if fid == "" {
		return nil, "", errors.New("onebot: missing video url and file_id")
	}
	resp, err := c.callAPIWithTimeout(ctx, "get_file", map[string]any{"file_id": fid}, 25*time.Second)
	if err != nil && ctx.Err() == nil && strings.Contains(err.Error(), "retcode=") {
		resp, err = c.callAPIWithTimeout(ctx, "get_file", map[string]any{"file": fid}, 25*time.Second)
	}
	if err != nil {
		return nil, "", err
	}
	var data struct {
		File     string  `json:"file"`
		FilePath string  `json:"file_path"`
		FileName string  `json:"file_name"`
		FileSize flexStr `json:"file_size"`
		URL      string  `json:"url"`
		Base64   string  `json:"base64"`
	}
	if err := json.Unmarshal(resp.Data, &data); err != nil {
		return nil, "", err
	}
	if sz := data.FileSize.int64(); sz > 0 && sz > maxBytes {
		return nil, "", netutil.ErrResponseTooLarge
	}
	fname := cmp.Or(strings.TrimSpace(data.FileName), "video.mp4")
	dlURL := strings.TrimSpace(data.URL)
	if !isHTTPURL(dlURL) && isHTTPURL(strings.TrimSpace(data.File)) {
		dlURL = strings.TrimSpace(data.File)
	}
	if isHTTPURL(dlURL) {
		raw, uerr := fetchURL(dlURL)
		return raw, fname, uerr
	}
	if data.Base64 != "" {
		if int64(len(data.Base64)*3/4) > maxBytes {
			return nil, "", netutil.ErrResponseTooLarge
		}
		raw, derr := base64.StdEncoding.DecodeString(data.Base64)
		return raw, fname, derr
	}
	return nil, "", errors.New("onebot: get_file returned no readable video data")
}

// FetchFile downloads an uploaded group or private file via direct URL, OneBot get_group_file_url /
// get_private_file_url, or get_file fallback, enforcing maxBytes.
func (c *Client) FetchFile(ctx context.Context, ch model.ChannelID, rawURL, fileID string, maxBytes int64) ([]byte, string, error) {
	if maxBytes <= 0 {
		maxBytes = 10 << 20
	}
	fileCli := c.mediaHTTPClient(30 * time.Second)
	if u := strings.TrimSpace(rawURL); isHTTPURL(u) {
		raw, _, code, err := netutil.FetchLimited(ctx, fileCli, u, maxBytes, nil)
		if err == nil && code >= 200 && code < 300 && len(raw) > 0 {
			return raw, "", nil
		}
		if errors.Is(err, netutil.ErrResponseTooLarge) {
			return nil, "", err
		}
	}
	fid := strings.TrimSpace(fileID)
	if fid == "" {
		return nil, "", errors.New("onebot: missing file url and file_id")
	}
	if _, _, kind, targetID, ok := model.ParseChannelID(ch); ok && targetID != "" {
		action, params := "get_private_file_url", map[string]any{"user_id": parseIDOrString(targetID), "file_id": fid}
		if kind == model.ChannelGroup {
			action, params = "get_group_file_url", map[string]any{"group_id": parseIDOrString(targetID), "file_id": fid}
		}
		if resp, err := c.callAPIWithTimeout(ctx, action, params, 15*time.Second); err == nil {
			var d struct {
				URL string `json:"url"`
			}
			if json.Unmarshal(resp.Data, &d) == nil && isHTTPURL(strings.TrimSpace(d.URL)) {
				raw, _, code, ferr := netutil.FetchLimited(ctx, fileCli, strings.TrimSpace(d.URL), maxBytes, nil)
				if ferr == nil && code >= 200 && code < 300 && len(raw) > 0 {
					return raw, "", nil
				}
				if errors.Is(ferr, netutil.ErrResponseTooLarge) {
					return nil, "", ferr
				}
			}
		}
	}
	return c.FetchVideo(ctx, "", fid, maxBytes)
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
			Sender           onebotSender `json:"sender"`
			Content, Message json.RawMessage
		} `json:"messages"`
	}
	if err := json.Unmarshal(resp.Data, &data); err != nil {
		return nil, err
	}
	const maxFwdImgs, maxFwdVids = 3, 1
	fwdImgs, fwdVids, nodes := 0, 0, make([]model.Part, 0, min(len(data.Messages), maxNodes))
	for _, m := range data.Messages {
		if len(nodes) >= maxNodes {
			break
		}
		rawMsg := m.Message
		if len(rawMsg) == 0 {
			rawMsg = m.Content
		}
		sender, txt := cmp.Or(strings.TrimSpace(m.Sender.Nickname), string(m.Sender.UserID)), ""
		var mediaParts []model.Part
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
				case "mface":
					lbl := cmp.Or(strings.TrimSpace(string(d.Summary)), "[大表情]")
					if u := strings.TrimSpace(string(d.URL)); isHTTPURL(u) && fwdImgs < maxFwdImgs {
						fwdImgs, mediaParts, parts = fwdImgs+1, append(mediaParts, model.Part{Kind: model.PartImage, URL: u, Text: sender + " " + lbl}), append(parts, lbl)
					} else {
						parts = append(parts, lbl)
					}
				case "image":
					imgURL := strings.TrimSpace(string(d.URL))
					if cand := strings.TrimSpace(string(d.File)); imgURL == "" && isHTTPURL(cand) {
						imgURL = cand
					}
					if imgURL != "" && fwdImgs < maxFwdImgs {
						fwdImgs, mediaParts, parts = fwdImgs+1, append(mediaParts, model.Part{Kind: model.PartImage, URL: imgURL, Text: sender}), append(parts, "[转发内图片]")
					} else {
						parts = append(parts, "[转发内图片，当前不可见]")
					}
				case "video":
					vidURL, vidFID := strings.TrimSpace(string(d.URL)), cmp.Or(strings.TrimSpace(string(d.FileID)), strings.TrimSpace(string(d.File)))
					if (isHTTPURL(vidURL) || vidFID != "") && fwdVids < maxFwdVids {
						fwdVids++
						mediaParts = append(mediaParts, model.Part{Kind: model.PartVideo, URL: vidURL, FileID: vidFID, Text: sender, DurationMs: max(int(d.Duration.int64()), 0) * 1000, MediaStatus: "pending"})
						parts = append(parts, "[转发内视频]")
					} else {
						parts = append(parts, "[转发内视频，当前不可见]")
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
			nodes = append(nodes, model.Part{Kind: model.PartText, Text: sender + ": " + txt})
		}
		if rem := maxNodes + maxFwdImgs + maxFwdVids - len(nodes); rem > 0 && len(mediaParts) > 0 {
			nodes = append(nodes, mediaParts[:min(len(mediaParts), rem)]...)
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
