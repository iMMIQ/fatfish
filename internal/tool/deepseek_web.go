package tool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	defaultDeepSeekBaseURL = "https://api.deepseek.com"
	deepSeekSearchCacheMax = 64
	deepSeekSearchCacheTTL = 20 * time.Minute
	deepSeekImageCacheMax  = 64
	deepSeekImageCacheTTL  = 30 * time.Minute
	deepSeekSearchMaxItems = 10
	deepSeekMaxRespBytes   = 8 << 20
)

type deepSeekSearchReq struct {
	Query       string `json:"query"`
	Count       int    `json:"count,omitempty"`
	OriQuestion string `json:"ori_question,omitempty"`
	NeedContent bool   `json:"need_content,omitempty"`
}

type deepSeekSearchItem struct {
	RerankScore float64 `json:"rerank_score"`
	Title       string  `json:"title"`
	URL         string  `json:"url"`
	Snippet     string  `json:"snippet"`
	Summary     string  `json:"summary"`
	Content     string  `json:"content"`
	SiteName    string  `json:"site_name"`
	Date        string  `json:"date"`
	Authority   int     `json:"authority"`
}

type deepSeekSearchResp struct {
	Results []deepSeekSearchItem `json:"results"`
	Error   *deepSeekAPIError    `json:"error,omitempty"`
}

type deepSeekFetchReq struct {
	URL string `json:"url"`
}

type deepSeekFetchResp struct {
	Title   string            `json:"title"`
	Content string            `json:"content"`
	Error   *deepSeekAPIError `json:"error,omitempty"`
}

type deepSeekAPIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

type deepSeekImageSearchResult struct {
	Answer  string
	Sources []deepSeekImageSource
}

type deepSeekImageSource struct {
	Title string
	URL   string
}

type deepSeekChatResp struct {
	Choices []struct {
		FinishReason string `json:"finish_reason"`
		Message      struct {
			Content     string `json:"content"`
			Annotations []struct {
				Type        string `json:"type"`
				URLCitation *struct {
					URL   string `json:"url"`
					Title string `json:"title"`
				} `json:"url_citation"`
			} `json:"annotations"`
			ServerToolCalls []struct {
				Calls []struct {
					Type    string `json:"type"`
					Kind    string `json:"kind"`
					Status  string `json:"status"`
					Sources []struct {
						URL   string `json:"url"`
						Title string `json:"title"`
					} `json:"sources"`
				} `json:"calls"`
			} `json:"server_tool_calls"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptCacheHitTok   int `json:"prompt_cache_hit_tokens"`
		PromptTokensDetails struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
	Error *deepSeekAPIError `json:"error,omitempty"`
}

// DeepSeekWebClient calls DeepSeek's standalone Search/Fetch REST APIs and server-side image search.
type DeepSeekWebClient struct {
	hub     *infer.Hub
	httpCli *http.Client
	mu      sync.RWMutex
	apiKey  string
	baseURL string
}

func NewDeepSeekWebClient(hub *infer.Hub, apiKey, baseURL string) *DeepSeekWebClient {
	c := &DeepSeekWebClient{
		hub:     hub,
		httpCli: &http.Client{Timeout: 60 * time.Second},
	}
	c.UpdateConfig(apiKey, baseURL)
	return c
}

func (c *DeepSeekWebClient) UpdateConfig(apiKey, baseURL string) {
	if c == nil {
		return
	}
	b := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if b == "" {
		b = defaultDeepSeekBaseURL
	}
	// Strip trailing /v1 so callers can pass either https://api.deepseek.com or https://api.deepseek.com/v1.
	b = strings.TrimSuffix(b, "/v1")
	c.mu.Lock()
	c.apiKey = strings.TrimSpace(apiKey)
	c.baseURL = b
	c.mu.Unlock()
}

func (c *DeepSeekWebClient) IsConfigured() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	ok := c.apiKey != ""
	c.mu.RUnlock()
	return ok
}

func (c *DeepSeekWebClient) creds() (apiKey, baseURL string, err error) {
	if c == nil {
		return "", "", errors.New("deepseek web client unavailable")
	}
	c.mu.RLock()
	apiKey, baseURL = c.apiKey, c.baseURL
	c.mu.RUnlock()
	if apiKey == "" {
		return "", "", errors.New("deepseek_api_key is not configured")
	}
	return apiKey, cmp.Or(baseURL, defaultDeepSeekBaseURL), nil
}

func redactDeepSeekErr(err error, secret string) error {
	if err == nil || len(secret) < 6 {
		return err
	}
	s := err.Error()
	if !strings.Contains(s, secret) {
		return err
	}
	return errors.New(strings.ReplaceAll(s, secret, "[REDACTED]"))
}

func (c *DeepSeekWebClient) doJSON(ctx context.Context, path string, payload any, timeout time.Duration) ([]byte, int, error) {
	apiKey, baseURL, err := c.creds()
	if err != nil {
		return nil, 0, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return nil, 0, redactDeepSeekErr(err, apiKey)
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpCli.Do(req)
	if err != nil {
		return nil, 0, redactDeepSeekErr(err, apiKey)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, deepSeekMaxRespBytes))
	if err != nil {
		return nil, resp.StatusCode, redactDeepSeekErr(err, apiKey)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := util.ClipSingleLine(string(body), 240)
		var apiErr struct {
			Error *deepSeekAPIError `json:"error"`
		}
		if json.Unmarshal(body, &apiErr) == nil && apiErr.Error != nil && apiErr.Error.Message != "" {
			msg = apiErr.Error.Message
		}
		if len(apiKey) >= 6 {
			msg = strings.ReplaceAll(msg, apiKey, "[REDACTED]")
		}
		return body, resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, msg)
	}
	return body, resp.StatusCode, nil
}

func (c *DeepSeekWebClient) Search(ctx context.Context, query string, count int, oriQuestion string) ([]deepSeekSearchItem, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, errors.New("deepseek_search: query is required")
	}
	if count <= 0 {
		count = 6
	}
	count = min(count, deepSeekSearchMaxItems)
	start := time.Now()
	body, _, err := c.doJSON(ctx, "/v1/tools/search", deepSeekSearchReq{
		Query:       q,
		Count:       count,
		OriQuestion: strings.TrimSpace(oriQuestion),
	}, 20*time.Second)
	lat := time.Since(start).Milliseconds()
	if err != nil {
		c.emitUsage("deepseek_search", "deepseek-search", "deepseek_search", 0, 0, 0, lat, true)
		return nil, fmt.Errorf("deepseek_search: %w", err)
	}
	var out deepSeekSearchResp
	if uerr := json.Unmarshal(body, &out); uerr != nil {
		c.emitUsage("deepseek_search", "deepseek-search", "deepseek_search", 0, 0, 0, lat, true)
		return nil, fmt.Errorf("deepseek_search: decode response: %w", uerr)
	}
	if out.Error != nil && out.Error.Message != "" {
		c.emitUsage("deepseek_search", "deepseek-search", "deepseek_search", 0, 0, 0, lat, true)
		return nil, fmt.Errorf("deepseek_search: %s", out.Error.Message)
	}
	// DeepSeek bills Search API only when results is non-empty; reflect empty results as non-billed error.
	c.emitUsage("deepseek_search", "deepseek-search", "deepseek_search", 0, 0, 0, lat, len(out.Results) == 0)
	return out.Results, nil
}

var fetchChallengeCues = []string{
	"javascript is disabled",
	"verify that you're not a robot",
	"verify you are human",
	"enable javascript and cookies to continue",
	"attention required! | cloudflare",
	"just a moment...",
	"checking your browser before accessing",
}

func isAntiBotChallengePage(title, content string) bool {
	combined := strings.ToLower(strings.TrimSpace(title + "\n" + content))
	if combined == "" {
		return true
	}
	// Only treat as a challenge stub when body is short; legitimate articles discussing Cloudflare/JS are much longer.
	if len([]rune(strings.TrimSpace(content))) > 1500 {
		return false
	}
	return util.ContainsAny(combined, fetchChallengeCues...)
}

// FetchStructured retrieves a single web page's raw title and Markdown content via DeepSeek's Fetch API.
func (c *DeepSeekWebClient) FetchStructured(ctx context.Context, rawURL string) (string, string, error) {
	u := strings.Trim(strings.TrimSpace(rawURL), "<>")
	if u == "" {
		return "", "", errors.New("deepseek_fetch: url is required")
	}
	if strings.Contains(u, " ") {
		u = strings.ReplaceAll(u, " ", "%20")
	}
	start := time.Now()
	body, _, err := c.doJSON(ctx, "/v1/tools/fetch", deepSeekFetchReq{URL: u}, 25*time.Second)
	lat := time.Since(start).Milliseconds()
	if err != nil {
		c.emitUsage("deepseek_fetch", "deepseek-fetch", "deepseek_fetch", 0, 0, 0, lat, true)
		return "", "", fmt.Errorf("deepseek_fetch: %w", err)
	}
	var out deepSeekFetchResp
	if uerr := json.Unmarshal(body, &out); uerr != nil {
		c.emitUsage("deepseek_fetch", "deepseek-fetch", "deepseek_fetch", 0, 0, 0, lat, true)
		return "", "", fmt.Errorf("deepseek_fetch: decode response: %w", uerr)
	}
	if out.Error != nil && out.Error.Message != "" {
		c.emitUsage("deepseek_fetch", "deepseek-fetch", "deepseek_fetch", 0, 0, 0, lat, true)
		return "", "", fmt.Errorf("deepseek_fetch: %s", out.Error.Message)
	}
	title := strings.TrimSpace(out.Title)
	content := strings.TrimSpace(out.Content)
	if content == "" || isAntiBotChallengePage(title, content) {
		// Note: DeepSeek still bills HTTP 200 non-empty challenge responses, so record as a call (non-error) only when content existed.
		c.emitUsage("deepseek_fetch", "deepseek-fetch", "deepseek_fetch", 0, 0, 0, lat, content == "")
		return "", "", errors.New("deepseek_fetch: target page returned empty or anti-bot JS challenge")
	}
	c.emitUsage("deepseek_fetch", "deepseek-fetch", "deepseek_fetch", 0, 0, 0, lat, false)
	return title, util.ClipRunes(content, 8000), nil
}

// Fetch retrieves a single web page as clean Markdown via DeepSeek's Fetch API.
func (c *DeepSeekWebClient) Fetch(ctx context.Context, rawURL string) (string, error) {
	title, content, err := c.FetchStructured(ctx, rawURL)
	if err != nil {
		return "", err
	}
	if title != "" && !strings.HasPrefix(content, "# "+title) && !strings.HasPrefix(content, title) {
		content = "# " + title + "\n\n" + content
	}
	return util.ClipRunes(content, 8000), nil
}

func normalizeImageMIME(data []byte, hinted string) (string, error) {
	m := strings.ToLower(strings.TrimSpace(strings.Split(hinted, ";")[0]))
	switch m {
	case "image/jpeg", "image/jpg":
		return "image/jpeg", nil
	case "image/png", "image/webp":
		return m, nil
	}
	detected := strings.ToLower(strings.TrimSpace(strings.Split(http.DetectContentType(data), ";")[0]))
	switch detected {
	case "image/jpeg":
		return "image/jpeg", nil
	case "image/png", "image/webp":
		return detected, nil
	default:
		return "", fmt.Errorf("image_search: unsupported image format %q (need jpeg/png/webp)", cmp.Or(m, detected))
	}
}

// ImageSearch performs reverse image search using DeepSeek's server-side deepseek_web_search tool.
func (c *DeepSeekWebClient) ImageSearch(ctx context.Context, imgBytes []byte, mimeType, question string, deep bool) (*deepSeekImageSearchResult, error) {
	if len(imgBytes) == 0 {
		return nil, errors.New("image_search: empty image data")
	}
	normMIME, err := normalizeImageMIME(imgBytes, mimeType)
	if err != nil {
		return nil, err
	}
	dataURI := "data:" + normMIME + ";base64," + base64.StdEncoding.EncodeToString(imgBytes)
	prompt := strings.TrimSpace(question)
	if prompt == "" {
		prompt = "请以图搜图识别这张图片的主体、出处/来源（作品、角色、地点、品牌或型号等），给出简洁准确结论和关键信息。"
	}
	thinkType := "disabled"
	maxTok := 1024
	timeout := 35 * time.Second
	if deep {
		thinkType = "enabled"
		maxTok = 2048
		timeout = 50 * time.Second
	}
	payload := map[string]any{
		"model":    "deepseek-flash",
		"thinking": map[string]any{"type": thinkType},
		"tools":    []map[string]any{{"type": "deepseek_web_search"}},
		"messages": []map[string]any{
			{
				"role":    "system",
				"content": "你是以图搜图助手。必须优先使用联网图片搜索识别用户图片中的主体、作品/番剧/游戏/地点/商品/标志与原始出处。用紧凑简体中文纯文本输出：1) 识别结论与关键细节；2) 不确定时诚实说明候选可能，绝不编造出处。",
			},
			{
				"role": "user",
				"content": []map[string]any{
					{"type": "text", "text": prompt},
					{"type": "image_url", "image_url": map[string]any{"url": dataURI}},
				},
			},
		},
		"max_tokens": maxTok,
	}

	start := time.Now()
	body, _, err := c.doJSON(ctx, "/chat/completions", payload, timeout)
	lat := time.Since(start).Milliseconds()
	if err != nil {
		c.emitUsage("image_search", "deepseek-flash", "image_search", 0, 0, 0, lat, true)
		return nil, fmt.Errorf("image_search: %w", err)
	}
	var out deepSeekChatResp
	if uerr := json.Unmarshal(body, &out); uerr != nil {
		c.emitUsage("image_search", "deepseek-flash", "image_search", 0, 0, 0, lat, true)
		return nil, fmt.Errorf("image_search: decode response: %w", uerr)
	}
	cachedTok := cmp.Or(out.Usage.PromptTokensDetails.CachedTokens, max(0, out.Usage.PromptCacheHitTok))
	if out.Error != nil && out.Error.Message != "" {
		c.emitUsage("image_search", "deepseek-flash", "image_search", int64(out.Usage.PromptTokens), int64(cachedTok), int64(out.Usage.CompletionTokens), lat, true)
		return nil, fmt.Errorf("image_search: %s", out.Error.Message)
	}
	if len(out.Choices) == 0 {
		c.emitUsage("image_search", "deepseek-flash", "image_search", int64(out.Usage.PromptTokens), int64(cachedTok), int64(out.Usage.CompletionTokens), lat, true)
		return nil, errors.New("image_search: empty response from upstream")
	}
	c.emitUsage("image_search", "deepseek-flash", "image_search", int64(out.Usage.PromptTokens), int64(cachedTok), int64(out.Usage.CompletionTokens), lat, false)

	msg := out.Choices[0].Message
	answer := strings.TrimSpace(msg.Content)
	if answer == "" && out.Choices[0].FinishReason == "content_filter" {
		return nil, errors.New("image_search: image blocked by upstream content filter")
	}

	seenURL := make(map[string]bool)
	var sources []deepSeekImageSource
	addSource := func(u, title string) {
		u = strings.TrimSpace(u)
		if u == "" || seenURL[u] || len(sources) >= 6 {
			return
		}
		seenURL[u] = true
		sources = append(sources, deepSeekImageSource{
			Title: util.ClipSingleLine(strings.TrimSpace(title), 100),
			URL:   u,
		})
	}
	for _, ann := range msg.Annotations {
		if ann.URLCitation != nil {
			addSource(ann.URLCitation.URL, ann.URLCitation.Title)
		}
	}
	for _, step := range msg.ServerToolCalls {
		for _, call := range step.Calls {
			for _, src := range call.Sources {
				addSource(src.URL, src.Title)
			}
		}
	}
	return &deepSeekImageSearchResult{Answer: answer, Sources: sources}, nil
}

func (c *DeepSeekWebClient) emitUsage(role, modelID, sku string, promptTok, cachedTok, compTok, latMs int64, isErr bool) {
	if c == nil || c.hub == nil {
		return
	}
	c.hub.EmitUsage(infer.UsageEvent{
		Provider:         "deepseek",
		Role:             role,
		ModelID:          modelID,
		SKU:              sku,
		PromptTokens:     promptTok,
		CachedTokens:     cachedTok,
		CompletionTokens: compTok,
		LatencyMs:        latMs,
		IsError:          isErr,
	})
}

// --- Built-in tool: deepseek_search ---

type cachedDeepSeekText struct {
	text      string
	expiresAt time.Time
}

// DeepSeekSearchArgs defines flat, $ref-free parameters for DeepSeek standalone web search.
type DeepSeekSearchArgs struct {
	Query       string `json:"query" jsonschema:"required" jsonschema_description:"Search query (supports site:, -site:, lang:, after:, before:)"`
	Count       int    `json:"count,omitempty" jsonschema_description:"Max results (default 6, max 10)"`
	OriQuestion string `json:"ori_question,omitempty" jsonschema_description:"Optional original user question for intent ranking"`
}

// DeepSeekSearchTool provides fast, low-cost general web search (CN & overseas/JP/EN) with source hygiene scoring.
type DeepSeekSearchTool struct {
	client  *DeepSeekWebClient
	cacheMu sync.Mutex
	cache   *simplelru.LRU[string, cachedDeepSeekText]
}

func NewDeepSeekSearchTool(client *DeepSeekWebClient) *DeepSeekSearchTool {
	c, _ := simplelru.NewLRU[string, cachedDeepSeekText](deepSeekSearchCacheMax, nil)
	return &DeepSeekSearchTool{client: client, cache: c}
}

func (t *DeepSeekSearchTool) Name() string           { return "deepseek_search" }
func (t *DeepSeekSearchTool) ReadOnly() bool         { return true }
func (t *DeepSeekSearchTool) Timeout() time.Duration { return 25 * time.Second }
func (t *DeepSeekSearchTool) Description() string {
	return "Fast web search (CN & overseas/JP/EN) returning ranked summaries and URLs; primary search tool before google_search."
}

func normalizeDeepSeekSearchCacheKey(query string, count int) string {
	return fmt.Sprintf("%d\x00%s", count, strings.ToLower(strings.Join(strings.Fields(query), " ")))
}

func formatDeepSeekSearchResults(query string, items []deepSeekSearchItem, now time.Time) string {
	if len(items) == 0 {
		return "(no results)"
	}
	scored := make([]scoredSearchItem, 0, len(items))
	hasSignal := false
	for idx, it := range items {
		title := strings.Join(strings.Fields(it.Title), " ")
		rawBody := cmp.Or(strings.TrimSpace(it.Summary), strings.TrimSpace(it.Snippet))
		body := util.ClipSingleLine(rawBody, 360)
		if title == "" && body == "" {
			continue
		}
		media := strings.TrimSpace(it.SiteName)
		pub := strings.TrimSpace(it.Date)
		if len(pub) >= 10 && pub[4] == '-' && pub[7] == '-' {
			pub = pub[:10]
		}
		link := strings.TrimSpace(it.URL)
		rank, tierTag, _ := classifySearchSource(link, cmp.Or(media, title), title+" "+body)
		// Respect DeepSeek's high-authority score (4 = top official/authoritative source) when domain list is neutral,
		// unless the result uses an unrelated foreign script (e.g. Cyrillic agency site on a Chinese query).
		if rank == sourceRankNeutral && it.Authority >= 4 && !hasForeignScriptMismatch(query, media+" "+title, link) {
			rank = sourceRankOfficial
			tierTag = "[T1-权威]"
		}
		staleTag, staleMonths := detectSearchStaleness(pub, title, body, now)
		if tierTag != "" || staleTag != "" {
			hasSignal = true
		}
		meta := slices.DeleteFunc([]string{media, pub}, func(s string) bool { return s == "" })
		cleanLink := ""
		if link != "" && len(link) <= 220 &&
			!util.ContainsAny(strings.ToLower(link), "google.com/goto?", "google.com/url?", "baidu.com/link?url=", "bing.com/ck/a?") {
			cleanLink = link
		}
		scored = append(scored, scoredSearchItem{
			origIdx: idx, title: title, body: body, meta: meta, link: cleanLink,
			rank: rank, tierTag: tierTag, staleTag: staleTag, staleMonths: staleMonths,
		})
	}
	if len(scored) == 0 {
		return "(no results)"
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
	return strings.TrimSpace(b.String())
}

func (t *DeepSeekSearchTool) Execute(ctx context.Context, _ ToolContext, args DeepSeekSearchArgs) (ToolResult, error) {
	q := strings.TrimSpace(args.Query)
	if q == "" {
		return ToolResult{}, errors.New("deepseek_search: query is required")
	}
	if t.client == nil || !t.client.IsConfigured() {
		return ToolResult{}, errors.New("deepseek_search: deepseek_api_key is not configured")
	}
	count := args.Count
	if count <= 0 {
		count = 6
	}
	count = min(count, deepSeekSearchMaxItems)

	cacheKey := normalizeDeepSeekSearchCacheKey(q, count)
	if t.cache != nil {
		t.cacheMu.Lock()
		ent, ok := t.cache.Get(cacheKey)
		t.cacheMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ToolResult{TextForLLM: ent.text}, nil
		}
	}

	items, err := t.client.Search(ctx, q, count, args.OriQuestion)
	if err != nil {
		return ToolResult{}, err
	}
	formatted := formatDeepSeekSearchResults(q, items, time.Now())
	wrapped := netutil.WrapExternalData("deepseek_search", util.ClipRunes(formatted, 4500))
	if t.cache != nil && len(items) > 0 {
		t.cacheMu.Lock()
		t.cache.Add(cacheKey, cachedDeepSeekText{text: wrapped, expiresAt: time.Now().Add(deepSeekSearchCacheTTL)})
		t.cacheMu.Unlock()
	}
	return ToolResult{TextForLLM: wrapped}, nil
}

// --- Built-in tool: image_search (reverse image search via DeepSeek server-side web search) ---

// ImageSearchArgs defines flat, $ref-free parameters for reverse image search by channel media_id.
type ImageSearchArgs struct {
	MediaID  string `json:"media_id" jsonschema:"required" jsonschema_description:"Channel media_id (e.g. 'm_0042') to reverse-search"`
	Question string `json:"question,omitempty" jsonschema_description:"Optional focus (e.g. anime/game source, landmark, brand/model)"`
	Deep     bool   `json:"deep,omitempty" jsonschema_description:"Set true for multi-step deep image search on tricky screenshots"`
}

// ImageSearchTool identifies image origins, landmarks, anime/game screenshots, logos, or products
// using DeepSeek's server-side deepseek_web_search image search capability.
type ImageSearchTool struct {
	client  *DeepSeekWebClient
	store   *store.Store
	cacheMu sync.Mutex
	cache   *simplelru.LRU[string, cachedDeepSeekText]
}

func NewImageSearchTool(client *DeepSeekWebClient, st *store.Store) *ImageSearchTool {
	c, _ := simplelru.NewLRU[string, cachedDeepSeekText](deepSeekImageCacheMax, nil)
	return &ImageSearchTool{client: client, store: st, cache: c}
}

func (t *ImageSearchTool) Name() string           { return "image_search" }
func (t *ImageSearchTool) ReadOnly() bool         { return true }
func (t *ImageSearchTool) Timeout() time.Duration { return 55 * time.Second }
func (t *ImageSearchTool) Description() string {
	return "Reverse image search via media_id to identify anime/screenshots, landmarks, products, logos, or original sources."
}

func (t *ImageSearchTool) Execute(ctx context.Context, tc ToolContext, args ImageSearchArgs) (ToolResult, error) {
	mid := strings.TrimSpace(args.MediaID)
	if mid == "" {
		return ToolResult{}, errors.New("image_search: media_id is required")
	}
	if t.client == nil || !t.client.IsConfigured() {
		return ToolResult{}, errors.New("image_search: deepseek_api_key is not configured")
	}
	if t.store == nil {
		return ToolResult{}, errors.New("image_search: media store unavailable")
	}
	asset, err := t.store.GetMediaAsset(ctx, tc.ChannelID, mid)
	if err != nil || asset.SHA256 == "" {
		return ToolResult{}, fmt.Errorf("image_search: media_id %q not found in current channel", mid)
	}
	cacheKey := fmt.Sprintf("%s\x00%t\x00%s", asset.SHA256, args.Deep, strings.ToLower(strings.Join(strings.Fields(args.Question), " ")))
	if t.cache != nil {
		t.cacheMu.Lock()
		ent, ok := t.cache.Get(cacheKey)
		t.cacheMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ToolResult{TextForLLM: ent.text}, nil
		}
	}

	raw, mimeType, err := t.store.Blobs().ReadMediaBytes(asset.SHA256, asset.MimeType)
	if err != nil || len(raw) == 0 {
		return ToolResult{}, fmt.Errorf("image_search: failed to load media_id %q: %w", mid, err)
	}
	res, err := t.client.ImageSearch(ctx, raw, mimeType, args.Question, args.Deep)
	if err != nil {
		return ToolResult{}, err
	}
	var b strings.Builder
	if res.Answer != "" {
		b.WriteString(res.Answer)
	}
	if len(res.Sources) > 0 {
		if b.Len() > 0 {
			b.WriteString("\n\nSources:\n")
		}
		for _, src := range res.Sources {
			title := cmp.Or(src.Title, "source")
			tierTag := formatSearchSourceTier(src.URL, title, "")
			if tierTag != "" {
				tierTag = " " + tierTag
			}
			fmt.Fprintf(&b, "- %s%s (%s)\n", title, tierTag, src.URL)
		}
	}
	text := cmp.Or(strings.TrimSpace(b.String()), "(no visual match found)")
	wrapped := netutil.WrapExternalData("image_search", util.ClipRunes(text, 3500))
	if t.cache != nil && res.Answer != "" {
		t.cacheMu.Lock()
		t.cache.Add(cacheKey, cachedDeepSeekText{text: wrapped, expiresAt: time.Now().Add(deepSeekImageCacheTTL)})
		t.cacheMu.Unlock()
	}
	return ToolResult{TextForLLM: wrapped}, nil
}

// hasForeignScriptMismatch detects unrelated Cyrillic/Arabic/Thai/Hebrew/Devanagari sites that DeepSeek
// occasionally scores with high authority on Chinese/English queries.
func hasForeignScriptMismatch(query, titleAndSite, rawURL string) bool {
	hasForeign := func(s string) bool {
		for _, r := range s {
			if (r >= 0x0400 && r <= 0x052F) || // Cyrillic
				(r >= 0x0600 && r <= 0x06FF) || // Arabic
				(r >= 0x0590 && r <= 0x05FF) || // Hebrew
				(r >= 0x0900 && r <= 0x097F) || // Devanagari
				(r >= 0x0E00 && r <= 0x0E7F) { // Thai
				return true
			}
		}
		return false
	}
	if hasForeign(query) {
		return false
	}
	if hasForeign(titleAndSite) {
		return true
	}
	if u, err := url.Parse(strings.TrimSpace(rawURL)); err == nil {
		host := strings.ToLower(u.Hostname())
		for _, tld := range []string{".ru", ".by", ".kz", ".ua", ".ir"} {
			if strings.HasSuffix(host, tld) {
				return true
			}
		}
	}
	return false
}
