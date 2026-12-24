package tool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

const defaultMCPMaxOutputRunes = 8000

type (
	// CachedMCPTool persists MCP tool schemas in SQLite so outages never flap OpenAI tool declarations.
	CachedMCPTool struct {
		RemoteName  string          `json:"remote_name"`
		FullName    string          `json:"full_name"`
		Description string          `json:"description"`
		ReadOnly    bool            `json:"read_only,omitempty"`
		Parameters  json.RawMessage `json:"parameters"`
	}
	mcpSession struct {
		sess      *mcp.ClientSession
		active    int
		detached  bool
		closeOnce sync.Once
	}
	mcpServerConn struct {
		cfg       config.MCPServerConfig
		mu        sync.Mutex
		session   *mcpSession
		closed    bool
		connectSF singleflight.Group
	}
	// MCPBridge connects Streamable HTTP and stdio MCP servers with SQLite cached manifest fallback.
	MCPBridge struct {
		store     *store.Store
		hub       *infer.Hub
		log       *slog.Logger
		transport *http.Transport
		bgCtx     context.Context
		bgCancel  context.CancelFunc
		bgWG      sync.WaitGroup
		mu        sync.Mutex
		closed    bool
		servers   map[string]*mcpServerConn
		cached    map[string][]CachedMCPTool
	}
	rtFunc func(*http.Request) (*http.Response, error)
)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func mcpTimeout(sec int) time.Duration                             { return time.Duration(cmp.Or(max(sec, 0), 30)) * time.Second }
func (ms *mcpSession) close() {
	if ms != nil && ms.sess != nil {
		ms.closeOnce.Do(func() {
			_ = ms.sess.Close()
		})
	}
}
func (c *mcpServerConn) acquire(target *mcpSession) *mcpSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if ms := cmp.Or(target, c.session); ms != nil && !ms.detached {
		ms.active++
		return ms
	}
	return nil
}
func (c *mcpServerConn) release(ms *mcpSession, invalidate bool) {
	c.mu.Lock()
	var toClose *mcpSession
	if target := cmp.Or(ms, c.session); target != nil {
		if invalidate && c.session == target {
			c.session, target.detached = nil, true
		}
		if ms != nil {
			target.active--
		}
		if target.detached && target.active == 0 {
			toClose = target
		}
	}
	c.mu.Unlock()
	if toClose != nil {
		go toClose.close()
	}
}
func NewMCPBridge(st *store.Store, logger *slog.Logger) *MCPBridge {
	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &MCPBridge{
		store: st, log: cmp.Or(logger, slog.Default()),
		bgCtx: bgCtx, bgCancel: bgCancel,
		servers: make(map[string]*mcpServerConn), cached: make(map[string][]CachedMCPTool),
		transport: &http.Transport{ForceAttemptHTTP2: true, MaxIdleConns: 64, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second},
	}
}
func (b *MCPBridge) SetHub(hub *infer.Hub) { b.mu.Lock(); b.hub = hub; b.mu.Unlock() }
func (b *MCPBridge) Close() {
	if b.bgCancel != nil {
		b.bgCancel()
	}
	b.mu.Lock()
	b.closed = true
	conns := make([]*mcpServerConn, 0, len(b.servers))
	for _, conn := range b.servers {
		conns = append(conns, conn)
	}
	b.mu.Unlock()
	var wg sync.WaitGroup
	for _, conn := range conns {
		conn.mu.Lock()
		conn.closed = true
		ms := conn.session
		if ms != nil {
			conn.session, ms.detached = nil, true
		}
		conn.mu.Unlock()
		if ms != nil {
			wg.Go(func() { ms.close() })
		}
	}
	_ = util.WaitGroupTimeout(&b.bgWG, 2*time.Second)
	_ = util.WaitGroupTimeout(&wg, 2*time.Second)
	if b.transport != nil {
		b.transport.CloseIdleConnections()
	}
}
func forEachServer(ctx context.Context, servers []config.MCPServerConfig, fn func(context.Context, int, config.MCPServerConfig)) {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	for i, scfg := range servers {
		if strings.TrimSpace(scfg.Name) != "" {
			g.Go(func() error { fn(gctx, i, scfg); return nil })
		}
	}
	_ = g.Wait()
}

// InitAndRegister discovers configured MCP servers in parallel, refreshes `mcp_tool_cache`,
// or serves warm cached manifests immediately at boot while refreshing sessions asynchronously
// so slow remote MCP endpoints never delay startup or flap OpenAI `tools` declarations.
func (b *MCPBridge) InitAndRegister(ctx context.Context, servers []config.MCPServerConfig, reg *Registry) {
	discovered := make([][]CachedMCPTool, len(servers))
	forEachServer(ctx, servers, func(gctx context.Context, i int, scfg config.MCPServerConfig) {
		conn := &mcpServerConn{cfg: scfg}
		b.mu.Lock()
		conn.closed = b.closed
		b.servers[scfg.Name] = conn
		b.mu.Unlock()
		var cachedTools []CachedMCPTool
		if b.store != nil {
			if raw, lerr := b.store.LoadMCPToolCache(gctx, scfg.Name); lerr == nil && raw != "" {
				_ = json.Unmarshal([]byte(raw), &cachedTools)
			}
		}
		if len(cachedTools) > 0 {
			// Warm SQLite manifest exists: register immediately (<1ms) and refresh/prewarm asynchronously.
			discovered[i] = cachedTools
			b.mu.Lock()
			b.cached[scfg.Name] = slices.Clone(cachedTools)
			b.mu.Unlock()
			b.bgWG.Go(func() {
				rctx, cancel := context.WithTimeout(b.bgCtx, min(mcpTimeout(scfg.TimeoutSec), 12*time.Second))
				defer cancel()
				tools, err := b.discoverServer(rctx, conn, min(mcpTimeout(scfg.TimeoutSec), 12*time.Second))
				if err != nil {
					if b.bgCtx.Err() == nil {
						b.log.Warn("mcp background refresh failed, keeping cached manifest", "server", scfg.Name, "err", err)
					}
					return
				}
				if len(tools) > 0 {
					b.mu.Lock()
					b.cached[scfg.Name] = slices.Clone(tools)
					b.mu.Unlock()
					if b.store != nil {
						oldNorm := canonicalizeCachedMCPTools(cachedTools)
						newNorm := canonicalizeCachedMCPTools(tools)
						oldRaw, _ := json.Marshal(oldNorm)
						newRaw, merr := json.Marshal(newNorm)
						if merr == nil && !bytes.Equal(oldRaw, newRaw) {
							b.log.Warn("mcp tool manifest changed on background refresh; will take effect on next restart",
								"server", scfg.Name, "old_count", len(oldNorm), "new_count", len(newNorm))
							_ = b.store.SaveMCPToolCache(rctx, scfg.Name, string(newRaw))
						}
					}
				}
			})
			return
		}
		discoverTO := mcpTimeout(scfg.TimeoutSec)
		dctx, dcancel := context.WithTimeout(gctx, discoverTO)
		tools, err := b.discoverServer(dctx, conn, discoverTO)
		dcancel()
		if err != nil {
			b.log.Warn("mcp server unavailable at boot and no cached manifest", "server", scfg.Name, "err", err)
			return
		}
		if len(tools) > 0 {
			tools = canonicalizeCachedMCPTools(tools)
			b.mu.Lock()
			b.cached[scfg.Name] = slices.Clone(tools)
			b.mu.Unlock()
			if b.store != nil {
				if raw, merr := json.Marshal(tools); merr == nil {
					_ = b.store.SaveMCPToolCache(gctx, scfg.Name, string(raw))
				}
			}
		}
		discovered[i] = tools
	})
	for i, scfg := range servers {
		if scfg.InternalOnly {
			continue
		}
		timeout, maxRunes := mcpTimeout(scfg.TimeoutSec), cmp.Or(max(scfg.MaxOutputRunes, 0), defaultMCPMaxOutputRunes)
		for _, ct := range discovered[i] {
			_ = reg.RegisterRaw(Entry{
				Name: ct.FullName, Description: ct.Description, Parameters: ct.Parameters,
				ReadOnly: ct.ReadOnly || scfg.ReadOnly || isKnownReadOnlyMCP(scfg.Name, ct.RemoteName),
				Timeout:  timeout,
				Invoke: func(callCtx context.Context, _ ToolContext, rawArgs json.RawMessage) (ToolResult, error) {
					return b.invoke(callCtx, scfg.Name, ct.RemoteName, rawArgs, timeout, maxRunes)
				},
			})
		}
	}
}

// HasWebReader reports whether any configured MCP server (public or internal_only) provides web_reader.
func (b *MCPBridge) HasWebReader() bool {
	if b == nil {
		return false
	}
	srv, _ := b.findWebReaderTarget()
	return srv != ""
}

func (b *MCPBridge) findWebReaderTarget() (serverName, remoteName string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for name, tools := range b.cached {
		lowName := strings.ToLower(name)
		for _, ct := range tools {
			lowRemote := strings.ToLower(ct.RemoteName)
			if strings.Contains(lowName, "web_reader") || strings.Contains(lowRemote, "webreader") || strings.Contains(lowRemote, "web_reader") {
				return name, ct.RemoteName
			}
		}
	}
	for name := range b.servers {
		if strings.Contains(strings.ToLower(name), "web_reader") {
			return name, "webReader"
		}
	}
	return "", ""
}

// InvokeWebReader calls a configured web_reader MCP server internally as a fallback for ReadSourceTool.
func (b *MCPBridge) InvokeWebReader(ctx context.Context, rawURL string) (string, error) {
	if b == nil {
		return "", fmt.Errorf("mcp bridge unavailable")
	}
	serverName, remoteName := b.findWebReaderTarget()
	if serverName == "" || remoteName == "" {
		return "", fmt.Errorf("web_reader mcp server not configured")
	}
	b.mu.Lock()
	conn := b.servers[serverName]
	b.mu.Unlock()
	if conn == nil {
		return "", fmt.Errorf("web_reader mcp server unavailable")
	}
	argsJSON, _ := json.Marshal(map[string]any{"url": rawURL})
	timeout := mcpTimeout(conn.cfg.TimeoutSec)
	maxRunes := cmp.Or(max(conn.cfg.MaxOutputRunes, 0), defaultMCPMaxOutputRunes)
	res, err := b.invokeRaw(ctx, serverName, remoteName, argsJSON, timeout, maxRunes, false)
	if err != nil {
		return "", err
	}
	if res.SoftError != "" {
		return "", fmt.Errorf("web_reader mcp error: %s", res.SoftError)
	}
	txt := strings.TrimSpace(res.TextForLLM)
	if txt == "" || strings.Contains(txt, "temporarily unavailable") {
		return "", fmt.Errorf("web_reader returned empty/unavailable")
	}
	return txt, nil
}

func (b *MCPBridge) discoverServer(ctx context.Context, conn *mcpServerConn, timeout time.Duration) ([]CachedMCPTool, error) {
	ms, err := b.acquireSession(ctx, conn, timeout)
	if err != nil {
		return nil, err
	}
	res, err := ms.sess.ListTools(ctx, &mcp.ListToolsParams{})
	conn.release(ms, err != nil)
	if err != nil {
		return nil, err
	}
	out := make([]CachedMCPTool, 0, len(res.Tools))
	for _, t := range res.Tools {
		params := emptyObjectSchema
		if raw, _ := json.Marshal(t.InputSchema); len(raw) > 0 && string(raw) != "null" {
			if cleaned, cerr := StripSchemaMeta(raw); cerr == nil {
				params = cleaned
			}
		}
		out = append(out, CachedMCPTool{
			RemoteName: t.Name, Description: sanitizeMCPDescription(t.Description, 500), Parameters: sanitizeMCPSchemaDescriptions(params),
			FullName: fmt.Sprintf("mcp_%s_%s", sanitizeToolPart(conn.cfg.Name), sanitizeToolPart(t.Name)),
			ReadOnly: t.Annotations != nil && t.Annotations.ReadOnlyHint,
		})
	}
	return canonicalizeCachedMCPTools(out), nil
}

func canonicalizeCachedMCPTools(in []CachedMCPTool) []CachedMCPTool {
	if len(in) == 0 {
		return nil
	}
	out := make([]CachedMCPTool, len(in))
	for i, ct := range in {
		params := ct.Parameters
		if len(params) == 0 || string(params) == "null" {
			params = emptyObjectSchema
		} else if cleaned, err := StripSchemaMeta(params); err == nil {
			params = cleaned
		}
		out[i] = CachedMCPTool{
			RemoteName:  strings.TrimSpace(ct.RemoteName),
			FullName:    strings.TrimSpace(ct.FullName),
			Description: sanitizeMCPDescription(ct.Description, 500),
			ReadOnly:    ct.ReadOnly,
			Parameters:  sanitizeMCPSchemaDescriptions(params),
		}
	}
	slices.SortFunc(out, func(a, b CachedMCPTool) int {
		return cmp.Or(cmp.Compare(a.FullName, b.FullName), cmp.Compare(a.RemoteName, b.RemoteName))
	})
	return out
}

func (b *MCPBridge) acquireSession(ctx context.Context, conn *mcpServerConn, timeout time.Duration) (*mcpSession, error) {
	for range 2 {
		conn.mu.Lock()
		if conn.closed {
			conn.mu.Unlock()
			return nil, fmt.Errorf("mcp bridge closed")
		}
		if ms := conn.session; ms != nil && !ms.detached {
			ms.active++
			conn.mu.Unlock()
			return ms, nil
		}
		conn.mu.Unlock()
		ch := conn.connectSF.DoChan("connect", func() (any, error) {
			cctx, cancel := context.WithTimeout(cmp.Or(b.bgCtx, context.Background()), timeout)
			defer cancel()
			sess, err := b.connect(cctx, conn.cfg)
			if err != nil {
				return nil, err
			}
			conn.mu.Lock()
			defer conn.mu.Unlock()
			if conn.closed {
				_ = sess.Close()
				return nil, fmt.Errorf("mcp bridge closed")
			}
			if conn.session != nil && !conn.session.detached {
				_ = sess.Close()
				return conn.session, nil
			}
			conn.session = &mcpSession{sess: sess}
			return conn.session, nil
		})
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case res := <-ch:
			if res.Err != nil {
				return nil, res.Err
			}
			if ms := conn.acquire(res.Val.(*mcpSession)); ms != nil {
				return ms, nil
			}
		}
	}
	return nil, fmt.Errorf("mcp session rotated concurrently")
}

func (b *MCPBridge) invoke(ctx context.Context, serverName, remoteName string, rawArgs json.RawMessage, timeout time.Duration, maxRunes int) (ToolResult, error) {
	return b.invokeRaw(ctx, serverName, remoteName, rawArgs, timeout, maxRunes, true)
}

func (b *MCPBridge) invokeRaw(ctx context.Context, serverName, remoteName string, rawArgs json.RawMessage, timeout time.Duration, maxRunes int, wrapExternal bool) (ToolResult, error) {
	b.mu.Lock()
	conn, hub := b.servers[serverName], b.hub
	b.mu.Unlock()
	if conn == nil {
		return ToolResult{}, fmt.Errorf("mcp server %q temporarily unavailable", serverName)
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	argMap := map[string]any{}
	if len(rawArgs) > 0 && string(rawArgs) != "null" {
		_ = json.Unmarshal(rawArgs, &argMap)
	}
	if util.ContainsAny(strings.ToLower(serverName+" "+remoteName), "web_reader", "webreader") {
		if rawURL, ok := argMap["url"].(string); ok {
			u := strings.Trim(strings.TrimSpace(rawURL), "<>")
			if strings.Contains(u, " ") {
				u = strings.ReplaceAll(u, " ", "%20")
			}
			argMap["url"] = u
		}
	}
	var last ToolResult
	for attempt := range 2 {
		if attempt > 0 {
			select {
			case <-time.After(300 * time.Millisecond):
			case <-callCtx.Done():
				return last, nil
			}
		}
		ms, err := b.acquireSession(callCtx, conn, timeout)
		if err != nil {
			last = ToolResult{TextForLLM: fmt.Sprintf("MCP server %q is temporarily unavailable (%v). Continue without this tool.", serverName, err), SoftError: fmt.Sprintf("connect %s: %v", serverName, err)}
			continue
		}
		res, err := ms.sess.CallTool(callCtx, &mcp.CallToolParams{Name: remoteName, Arguments: argMap})
		// Do not tear down the shared session for peers on caller cancel or a single slow per-call deadline.
		shouldInvalidate := err != nil && callCtx.Err() == nil
		conn.release(ms, shouldInvalidate)
		if err != nil {
			last = ToolResult{TextForLLM: fmt.Sprintf("MCP tool %s.%s temporarily failed: %v", serverName, remoteName, err), SoftError: fmt.Sprintf("call %s.%s: %v", serverName, remoteName, err)}
			if callCtx.Err() != nil {
				return last, nil
			}
			continue
		}
		var texts []string
		for _, c := range res.Content {
			if tc, ok := c.(*mcp.TextContent); ok && tc.Text != "" {
				texts = append(texts, tc.Text)
			} else if raw, merr := c.MarshalJSON(); merr == nil {
				texts = append(texts, string(raw))
			}
		}
		joined := strings.Join(texts, "\n")
		if res.IsError {
			clipped := util.ClipRunes(joined, 2000)
			errText := clipped
			if wrapExternal {
				errText = netutil.WrapExternalData("mcp_error:"+serverName+":"+remoteName, clipped)
			}
			last = ToolResult{TextForLLM: "MCP tool error:\n" + errText, SoftError: util.ClipRunes(joined, 500)}
			if attempt == 0 && callCtx.Err() == nil && util.ContainsAny(strings.ToLower(joined),
				"-500", "500 internal server error", "unexpected system error", "temporarily unavailable", "网络错误", "请稍后重试") {
				continue
			}
			return last, nil
		}
		joined = trimMCPOutput(ctx, hub, compactMCPSearchOutput(serverName, remoteName, joined), argMap, maxRunes)
		if wrapExternal {
			joined = netutil.WrapExternalData("mcp:"+serverName+":"+remoteName, joined)
		}
		return ToolResult{TextForLLM: joined}, nil
	}
	return last, nil
}

func isKnownReadOnlyMCP(serverName, remoteName string) bool {
	s, r := strings.ToLower(strings.TrimSpace(serverName)), strings.ToLower(strings.TrimSpace(remoteName))
	return slices.Contains([]string{"web_search_prime", "web_reader", "zread", "web_search"}, s) ||
		strings.HasPrefix(s, "web_search") || strings.HasPrefix(s, "web_reader") ||
		slices.ContainsFunc([]string{"web_search", "web_reader", "search_", "read_", "get_", "fetch_"}, func(p string) bool { return strings.HasPrefix(r, p) })
}

func trimMCPOutput(ctx context.Context, hub *infer.Hub, content string, argMap map[string]any, maxRunes int) string {
	if maxRunes = cmp.Or(max(maxRunes, 0), defaultMCPMaxOutputRunes); utf8.RuneCountInString(content) <= maxRunes {
		return content
	}
	if hub != nil {
		for _, k := range []string{"query", "search_query", "q", "keyword", "keywords", "topic"} {
			if s, _ := argMap[k].(string); strings.TrimSpace(s) != "" {
				return selectRelevantChunksWithHub(ctx, hub, content, strings.TrimSpace(s), 6, maxRunes)
			}
		}
	}
	return clipRunes(content, maxRunes)
}

// compactMCPSearchOutput unwraps double-encoded JSON search arrays into a compact numbered list
// with deterministic source-authority tiering, content-farm/promo flags, and staleness warnings.
func compactMCPSearchOutput(serverName, remoteName, raw string) string {
	if !strings.Contains(strings.ToLower(serverName+" "+remoteName), "search") {
		return raw
	}
	trimmed := strings.TrimSpace(raw)
	if unwrapped := ""; strings.HasPrefix(trimmed, `"`) && json.Unmarshal([]byte(trimmed), &unwrapped) == nil {
		trimmed = strings.TrimSpace(unwrapped)
	}
	var items []struct {
		Title, Link, URL, Content, Snippet, Media, Source, Date string
		PublishDate                                             string `json:"publish_date"`
	}
	if !strings.HasPrefix(trimmed, "[") || json.Unmarshal([]byte(trimmed), &items) != nil || len(items) == 0 {
		return raw
	}
	trimOr := func(a, b string) string { return cmp.Or(strings.TrimSpace(a), strings.TrimSpace(b)) }
	now := time.Now()
	scored := make([]scoredSearchItem, 0, len(items))
	hasSignal := false
	for idx, it := range items {
		title, body := strings.Join(strings.Fields(it.Title), " "), util.ClipSingleLine(trimOr(it.Content, it.Snippet), 280)
		if title == "" && body == "" {
			continue
		}
		media := trimOr(it.Media, it.Source)
		pub := trimOr(it.PublishDate, it.Date)
		link := trimOr(it.Link, it.URL)
		rank, tierTag, _ := classifySearchSource(link, cmp.Or(media, title), title+" "+body)
		staleTag, staleMonths := detectSearchStaleness(pub, title, body, now)
		if tierTag != "" || staleTag != "" {
			hasSignal = true
		}
		meta := slices.DeleteFunc([]string{media, pub}, func(s string) bool { return s == "" })
		cleanLink := ""
		if link != "" && len(link) <= 180 &&
			!util.ContainsAny(strings.ToLower(link), "google.com/goto?", "google.com/url?", "baidu.com/link?url=", "bing.com/ck/a?") {
			cleanLink = link
		}
		scored = append(scored, scoredSearchItem{
			origIdx: idx, title: title, body: body, meta: meta, link: cleanLink,
			rank: rank, tierTag: tierTag, staleTag: staleTag, staleMonths: staleMonths,
		})
	}
	if len(scored) == 0 {
		return raw
	}
	sortScoredSearchItems(scored)
	var b strings.Builder
	if hasSignal {
		b.WriteString("[信源分级提示: 优先采信 T1官方/T2社区实测；T3商业攻略/社媒UGC含导流或滤镜倾向，T4内容农场/软广与旧闻务必交叉核验]\n")
	}
	for i, it := range scored {
		fmt.Fprintf(&b, "%d. %s", i+1, it.title)
		if len(it.meta) > 0 {
			fmt.Fprintf(&b, " (%s)", strings.Join(it.meta, " | "))
		}
		if it.tierTag != "" {
			b.WriteString(" " + it.tierTag)
		}
		if it.staleTag != "" {
			b.WriteString(" " + it.staleTag)
		}
		b.WriteByte('\n')
		if it.body != "" {
			b.WriteString(it.body + "\n")
		}
		if it.link != "" {
			b.WriteString(it.link + "\n")
		}
	}
	return cmp.Or(strings.TrimSpace(b.String()), raw)
}

func (b *MCPBridge) connect(ctx context.Context, scfg config.MCPServerConfig) (*mcp.ClientSession, error) {
	cli := mcp.NewClient(&mcp.Implementation{Name: "fatfish", Version: "1.0.0"}, nil)
	switch strings.ToLower(strings.TrimSpace(scfg.Transport)) {
	case "stdio":
		if strings.TrimSpace(scfg.Command) == "" {
			return nil, fmt.Errorf("mcp: stdio server %q missing command", scfg.Name)
		}
		cmd := exec.Command(scfg.Command, scfg.Args...)
		// Pass minimal safe environment variables instead of full os.Environ() to avoid leaking app secrets.
		for _, k := range []string{"PATH", "HOME", "TMPDIR", "TZ", "LANG", "LC_ALL", "XDG_CACHE_HOME"} {
			if v, ok := os.LookupEnv(k); ok {
				cmd.Env = append(cmd.Env, k+"="+v)
			}
		}
		for k, v := range scfg.Env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		return cli.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	case "streamable_http", "http", "":
		if strings.TrimSpace(scfg.URL) == "" {
			return nil, fmt.Errorf("mcp: http server %q missing url", scfg.Name)
		}
		base := cmp.Or[http.RoundTripper](b.transport, http.DefaultTransport)
		httpCli := &http.Client{
			Timeout: mcpTimeout(scfg.TimeoutSec),
			Transport: rtFunc(func(req *http.Request) (*http.Response, error) {
				clone := req.Clone(req.Context())
				for k, v := range scfg.Headers {
					clone.Header.Set(k, v)
				}
				return base.RoundTrip(clone)
			}),
		}
		return cli.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: scfg.URL, HTTPClient: httpCli, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
	default:
		return nil, fmt.Errorf("mcp: unsupported transport %q", scfg.Transport)
	}
}

// Probe tests connectivity and tool listing for each configured MCP server concurrently.
func (b *MCPBridge) Probe(ctx context.Context, servers []config.MCPServerConfig) map[string]error {
	results := make(map[string]error, len(servers))
	var resMu sync.Mutex
	forEachServer(ctx, servers, func(gctx context.Context, _ int, scfg config.MCPServerConfig) {
		pctx, cancel := context.WithTimeout(gctx, 8*time.Second)
		defer cancel()
		sess, err := b.connect(pctx, scfg)
		if err == nil {
			_, err = sess.ListTools(pctx, &mcp.ListToolsParams{})
			_ = sess.Close()
		}
		resMu.Lock()
		results[scfg.Name] = err
		resMu.Unlock()
	})
	return results
}

func sanitizeToolPart(s string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, s)
}

func sanitizeMCPDescription(desc string, maxRunes int) string {
	s := strings.TrimSpace(desc)
	if s == "" {
		return ""
	}
	s = util.SanitizePromptControlTags(netutil.SanitizeExternalDataContent(s))
	return util.ClipRunes(s, maxRunes)
}

// sanitizeMCPSchemaDescriptions bounds and neutralizes description strings inside remote MCP tool schemas
// so a compromised or verbose remote server cannot inject oversized or spoofed prompt directives into frozen tools.
func sanitizeMCPSchemaDescriptions(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || string(raw) == "null" {
		return emptyObjectSchema
	}
	var root any
	if err := json.Unmarshal(raw, &root); err != nil {
		return raw
	}
	var walk func(v any, inProps bool)
	walk = func(v any, inProps bool) {
		switch m := v.(type) {
		case map[string]any:
			for k, val := range m {
				if !inProps && k == "description" {
					if s, ok := val.(string); ok {
						m[k] = sanitizeMCPDescription(s, 240)
					}
					continue
				}
				walk(val, !inProps && (k == "properties" || k == "patternProperties"))
			}
		case []any:
			for _, elem := range m {
				walk(elem, false)
			}
		}
	}
	walk(root, false)
	if cleaned, err := json.Marshal(root); err == nil {
		return cleaned
	}
	return raw
}
