package tool

import (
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

// CachedMCPTool is persisted in SQLite `mcp_tool_cache` so transient MCP outages
// never cause declared OpenAI tool schemas to flap (preserving KV Prefix Cache).
type CachedMCPTool struct {
	RemoteName  string          `json:"remote_name"`
	FullName    string          `json:"full_name"`
	Description string          `json:"description"`
	ReadOnly    bool            `json:"read_only,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
}

// mcpManagedSession ref-counts active CallTool users so detaching a broken session
// never closes it underneath sibling concurrent calls.
type mcpManagedSession struct {
	sess     *mcp.ClientSession
	mu       sync.Mutex
	active   int
	detached bool
}

func (m *mcpManagedSession) acquire() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.detached {
		return false
	}
	m.active++
	return true
}

func (m *mcpManagedSession) releaseOrDetach(detach bool) {
	m.mu.Lock()
	if detach {
		m.detached = true
	} else {
		m.active--
	}
	closeNow := m.detached && m.active == 0
	m.mu.Unlock()
	if closeNow && m.sess != nil {
		_ = m.sess.Close()
	}
}

type mcpServerConn struct {
	cfg       config.MCPServerConfig
	mu        sync.Mutex
	session   *mcpManagedSession
	connectSF singleflight.Group
}

// MCPBridge connects Streamable HTTP and stdio MCP servers and registers namespaced
// tools (`mcp_<server>_<tool>`) with SQLite cached manifest fallback.
type MCPBridge struct {
	store     *store.Store
	hub       *infer.Hub
	log       *slog.Logger
	transport *http.Transport
	mu        sync.Mutex
	servers   map[string]*mcpServerConn
}

func NewMCPBridge(st *store.Store, logger *slog.Logger) *MCPBridge {
	return &MCPBridge{
		store: st, log: cmp.Or(logger, slog.Default()),
		transport: &http.Transport{
			Proxy: nil, ForceAttemptHTTP2: true, MaxIdleConns: 64, MaxIdleConnsPerHost: 16,
			IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
		},
		servers: make(map[string]*mcpServerConn),
	}
}

// SetHub attaches an optional inference hub for semantic chunk reranking of oversized MCP outputs.
func (b *MCPBridge) SetHub(hub *infer.Hub) {
	b.mu.Lock()
	b.hub = hub
	b.mu.Unlock()
}

// InitAndRegister discovers configured MCP servers in parallel, refreshes `mcp_tool_cache`,
// or falls back to cached tool declarations on outage so `tools` never flaps.
func (b *MCPBridge) InitAndRegister(ctx context.Context, servers []config.MCPServerConfig, reg *Registry) {
	discovered := make([][]CachedMCPTool, len(servers))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)

	for i, scfg := range servers {
		if strings.TrimSpace(scfg.Name) == "" {
			continue
		}
		conn := &mcpServerConn{cfg: scfg}
		b.mu.Lock()
		b.servers[scfg.Name] = conn
		b.mu.Unlock()

		g.Go(func() error {
			tools, err := b.discoverServer(gctx, conn)
			if err != nil {
				b.log.Warn("mcp server unavailable at boot, loading cached manifest", "server", scfg.Name, "err", err)
				tools = b.loadCached(gctx, scfg.Name)
			} else if len(tools) > 0 && b.store != nil {
				if raw, merr := json.Marshal(tools); merr == nil {
					_ = b.store.SaveMCPToolCache(gctx, scfg.Name, string(raw))
				}
			}
			discovered[i] = tools
			return nil
		})
	}
	_ = g.Wait()

	for i, scfg := range servers {
		if strings.TrimSpace(scfg.Name) == "" {
			continue
		}
		timeout := time.Duration(cmp.Or(max(scfg.TimeoutSec, 0), 30)) * time.Second
		maxRunes := cmp.Or(max(scfg.MaxOutputRunes, 0), defaultMCPMaxOutputRunes)
		for _, ct := range discovered[i] {
			_ = reg.RegisterRaw(Entry{
				Name: ct.FullName, Description: ct.Description, Parameters: ct.Parameters,
				ReadOnly: ct.ReadOnly || scfg.ReadOnly || isKnownReadOnlyMCP(scfg.Name, ct.RemoteName),
				Invoke: func(callCtx context.Context, _ ToolContext, rawArgs json.RawMessage) (ToolResult, error) {
					return b.invoke(callCtx, scfg.Name, ct.RemoteName, rawArgs, timeout, maxRunes)
				},
			})
		}
	}
}

func (b *MCPBridge) discoverServer(ctx context.Context, conn *mcpServerConn) ([]CachedMCPTool, error) {
	sess, err := b.connect(ctx, conn.cfg)
	if err != nil {
		return nil, err
	}
	ms := &mcpManagedSession{sess: sess}
	ms.acquire()
	defer ms.releaseOrDetach(false)

	conn.mu.Lock()
	old := conn.session
	conn.session = ms
	conn.mu.Unlock()
	if old != nil {
		old.releaseOrDetach(true)
	}

	res, err := sess.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		return nil, err
	}
	out := make([]CachedMCPTool, 0, len(res.Tools))
	for _, t := range res.Tools {
		params, _ := json.Marshal(t.InputSchema)
		if len(params) == 0 || string(params) == "null" {
			params = emptyObjectSchema
		}
		cleaned, err := StripSchemaMeta(params)
		if err != nil {
			cleaned = emptyObjectSchema
		}
		out = append(out, CachedMCPTool{
			RemoteName: t.Name, Description: t.Description, Parameters: cleaned,
			FullName: fmt.Sprintf("mcp_%s_%s", sanitizeToolPart(conn.cfg.Name), sanitizeToolPart(t.Name)),
			ReadOnly: t.Annotations != nil && t.Annotations.ReadOnlyHint,
		})
	}
	return out, nil
}

func (b *MCPBridge) loadCached(ctx context.Context, serverName string) []CachedMCPTool {
	if b.store == nil {
		return nil
	}
	var tools []CachedMCPTool
	if raw, err := b.store.LoadMCPToolCache(ctx, serverName); err == nil && raw != "" && json.Unmarshal([]byte(raw), &tools) == nil {
		return tools
	}
	return nil
}

func (b *MCPBridge) acquireSession(ctx context.Context, conn *mcpServerConn, timeout time.Duration) (*mcpManagedSession, error) {
	current := func() *mcpManagedSession {
		conn.mu.Lock()
		defer conn.mu.Unlock()
		return conn.session
	}
	for range 2 {
		if ms := current(); ms != nil && ms.acquire() {
			return ms, nil
		}
		ch := conn.connectSF.DoChan("connect", func() (any, error) {
			if ms := current(); ms != nil {
				return ms, nil
			}
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
			defer cancel()
			sess, err := b.connect(cctx, conn.cfg)
			if err != nil {
				return nil, err
			}
			ms := &mcpManagedSession{sess: sess}
			conn.mu.Lock()
			defer conn.mu.Unlock()
			if conn.session != nil {
				_ = sess.Close()
				return conn.session, nil
			}
			conn.session = ms
			return ms, nil
		})
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case res := <-ch:
			if res.Err != nil {
				return nil, res.Err
			}
			if ms := res.Val.(*mcpManagedSession); ms.acquire() {
				return ms, nil
			}
		}
	}
	return nil, fmt.Errorf("mcp session rotated concurrently")
}

func (b *MCPBridge) invoke(ctx context.Context, serverName, remoteName string, rawArgs json.RawMessage, timeout time.Duration, maxRunes int) (ToolResult, error) {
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

	var lastResult ToolResult
	for attempt := range 2 {
		if attempt > 0 {
			select {
			case <-time.After(300 * time.Millisecond):
			case <-callCtx.Done():
				return lastResult, nil
			}
		}
		ms, err := b.acquireSession(callCtx, conn, timeout)
		if err != nil {
			lastResult = ToolResult{
				TextForLLM: fmt.Sprintf("MCP server %q is temporarily unavailable (%v). Continue without this tool.", serverName, err),
				SoftError:  fmt.Sprintf("connect %s: %v", serverName, err),
			}
			continue
		}
		res, err := ms.sess.CallTool(callCtx, &mcp.CallToolParams{Name: remoteName, Arguments: argMap})
		if err != nil {
			conn.mu.Lock()
			if conn.session == ms {
				conn.session = nil
				ms.releaseOrDetach(true)
			}
			conn.mu.Unlock()
			ms.releaseOrDetach(false)
			lastResult = ToolResult{
				TextForLLM: fmt.Sprintf("MCP tool %s.%s temporarily failed: %v", serverName, remoteName, err),
				SoftError:  fmt.Sprintf("call %s.%s: %v", serverName, remoteName, err),
			}
			if callCtx.Err() != nil {
				return lastResult, nil
			}
			continue
		}
		ms.releaseOrDetach(false)

		texts := make([]string, 0, len(res.Content))
		for _, c := range res.Content {
			if tc, ok := c.(*mcp.TextContent); ok && tc.Text != "" {
				texts = append(texts, tc.Text)
			} else if raw, err := c.MarshalJSON(); err == nil {
				texts = append(texts, string(raw))
			}
		}
		joined := strings.Join(texts, "\n")
		if res.IsError {
			lastResult = ToolResult{TextForLLM: "MCP tool error: " + util.ClipRunes(joined, 2000), SoftError: util.ClipRunes(joined, 500)}
			if attempt == 0 && isTransientMCPError(joined) && callCtx.Err() == nil {
				continue
			}
			return lastResult, nil
		}
		joined = trimMCPOutput(ctx, hub, compactMCPSearchOutput(serverName, remoteName, joined), argMap, maxRunes)
		return ToolResult{TextForLLM: netutil.WrapExternalData("mcp:"+serverName+":"+remoteName, joined)}, nil
	}
	return lastResult, nil
}

func isTransientMCPError(msg string) bool {
	return util.ContainsAny(strings.ToLower(msg),
		"-500", "500 internal server error", "unexpected system error", "temporarily unavailable", "网络错误", "请稍后重试")
}

func isKnownReadOnlyMCP(serverName, remoteName string) bool {
	s, r := strings.ToLower(strings.TrimSpace(serverName)), strings.ToLower(strings.TrimSpace(remoteName))
	return slices.Contains([]string{"web_search_prime", "web_reader", "zread", "web_search"}, s) ||
		strings.HasPrefix(s, "web_search") || strings.HasPrefix(s, "web_reader") ||
		slices.ContainsFunc([]string{"web_search", "web_reader", "search_", "read_", "get_", "fetch_"}, func(p string) bool { return strings.HasPrefix(r, p) })
}

func trimMCPOutput(ctx context.Context, hub *infer.Hub, content string, argMap map[string]any, maxRunes int) string {
	maxRunes = cmp.Or(max(maxRunes, 0), defaultMCPMaxOutputRunes)
	if len([]rune(content)) <= maxRunes {
		return content
	}
	for _, k := range []string{"query", "search_query", "q", "keyword", "keywords", "topic"} {
		if s, ok := argMap[k].(string); ok && strings.TrimSpace(s) != "" && hub != nil {
			return selectRelevantChunksWithHub(ctx, hub, content, strings.TrimSpace(s), 6, maxRunes)
		}
	}
	return clipRunes(content, maxRunes)
}

// compactMCPSearchOutput unwraps double-encoded JSON search arrays into a compact numbered list,
// stripping opaque tracking redirects and redundant metadata.
func compactMCPSearchOutput(serverName, remoteName, raw string) string {
	if !strings.Contains(strings.ToLower(serverName+" "+remoteName), "search") {
		return raw
	}
	trimmed := strings.TrimSpace(raw)
	var unwrapped string
	if strings.HasPrefix(trimmed, `"`) && json.Unmarshal([]byte(trimmed), &unwrapped) == nil {
		trimmed = strings.TrimSpace(unwrapped)
	}
	type searchItem struct {
		Title, Link, URL, Content, Snippet, Media, Source, Date string
		PublishDate                                             string `json:"publish_date"`
	}
	var items []searchItem
	if !strings.HasPrefix(trimmed, "[") || json.Unmarshal([]byte(trimmed), &items) != nil || len(items) == 0 {
		return raw
	}

	var b strings.Builder
	written := 0
	for _, it := range items {
		title := strings.Join(strings.Fields(it.Title), " ")
		body := strings.Join(strings.Fields(cmp.Or(strings.TrimSpace(it.Content), strings.TrimSpace(it.Snippet))), " ")
		link := cmp.Or(strings.TrimSpace(it.Link), strings.TrimSpace(it.URL))
		if title == "" && body == "" {
			continue
		}
		written++
		meta := slices.DeleteFunc([]string{
			cmp.Or(strings.TrimSpace(it.Media), strings.TrimSpace(it.Source)),
			cmp.Or(strings.TrimSpace(it.PublishDate), strings.TrimSpace(it.Date)),
		}, func(s string) bool { return s == "" })
		fmt.Fprintf(&b, "%d. %s", written, title)
		if len(meta) > 0 {
			fmt.Fprintf(&b, " (%s)", strings.Join(meta, " | "))
		}
		b.WriteByte('\n')
		if body != "" {
			b.WriteString(util.ClipRunes(body, 280) + "\n")
		}
		if link != "" && !isOpaqueSearchRedirect(link) && len(link) <= 180 {
			b.WriteString(link + "\n")
		}
	}
	if written == 0 {
		return raw
	}
	return strings.TrimSpace(b.String())
}

func isOpaqueSearchRedirect(u string) bool {
	return util.ContainsAny(strings.ToLower(strings.TrimSpace(u)),
		"google.com/goto?", "google.com/url?", "baidu.com/link?url=", "bing.com/ck/a?")
}

func (b *MCPBridge) connect(ctx context.Context, scfg config.MCPServerConfig) (*mcp.ClientSession, error) {
	cli := mcp.NewClient(&mcp.Implementation{Name: "fatfish", Version: "1.0.0"}, nil)
	switch strings.ToLower(strings.TrimSpace(scfg.Transport)) {
	case "stdio":
		if strings.TrimSpace(scfg.Command) == "" {
			return nil, fmt.Errorf("mcp: stdio server %q missing command", scfg.Name)
		}
		cmd := exec.Command(scfg.Command, scfg.Args...)
		cmd.Env = os.Environ()
		for k, v := range scfg.Env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		return cli.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)

	case "streamable_http", "http", "":
		if strings.TrimSpace(scfg.URL) == "" {
			return nil, fmt.Errorf("mcp: http server %q missing url", scfg.Name)
		}
		var baseRT http.RoundTripper = http.DefaultTransport
		if b.transport != nil {
			baseRT = b.transport
		}
		httpCli := &http.Client{
			Transport: &headerRoundTripper{base: baseRT, headers: scfg.Headers},
			Timeout:   time.Duration(max(scfg.TimeoutSec, 30)) * time.Second,
		}
		return cli.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: scfg.URL, HTTPClient: httpCli, DisableStandaloneSSE: true}, nil)

	default:
		return nil, fmt.Errorf("mcp: unsupported transport %q", scfg.Transport)
	}
}

// Probe tests connectivity and tool listing for each configured MCP server concurrently.
func (b *MCPBridge) Probe(ctx context.Context, servers []config.MCPServerConfig) map[string]error {
	results := make(map[string]error, len(servers))
	var resMu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	for _, scfg := range servers {
		if strings.TrimSpace(scfg.Name) == "" {
			continue
		}
		g.Go(func() error {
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
			return nil
		})
	}
	_ = g.Wait()
	return results
}

// Close cleanly closes all active MCP client sessions.
func (b *MCPBridge) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, conn := range b.servers {
		conn.mu.Lock()
		if conn.session != nil {
			conn.session.releaseOrDetach(true)
			conn.session = nil
		}
		conn.mu.Unlock()
	}
}

type headerRoundTripper struct {
	base    http.RoundTripper
	headers map[string]string
}

func (h *headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for k, v := range h.headers {
		clone.Header.Set(k, v)
	}
	return h.base.RoundTrip(clone)
}

func sanitizeToolPart(s string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, s)
}
