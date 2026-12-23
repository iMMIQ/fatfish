package infer

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/util"
)

// GoogleSearchSource is one verified web citation returned by Gemini Google Search grounding.
type GoogleSearchSource struct {
	Title string
	URI   string
}

// GoogleSearchResult holds grounded synthesis and verified web sources from Gemini native google_search.
type GoogleSearchResult struct {
	Answer    string
	Queries   []string
	Sources   []GoogleSearchSource
	ModelUsed string
	LatencyMs int64
}

// ImageInput supplies a reference image for multimodal image editing via Gemini image models.
type ImageInput struct {
	MimeType string
	Data     []byte
}

// GeneratedImage holds a generated or edited image returned by Gemini native image generation.
type GeneratedImage struct {
	Data      []byte
	MimeType  string
	Caption   string
	ModelUsed string
	LatencyMs int64
}

// GeminiCacheStats exposes lock-free observability counters for Gemini explicit context caching.
type GeminiCacheStats struct {
	Creates       int64
	Hits          int64
	Failures      int64
	Invalidations int64
	ActiveEntries int
	BackedOff     int
	LastError     string
}

type geminiCacheEntry struct {
	name          string
	refreshAt     time.Time
	hardExpiresAt time.Time
}

type geminiCacheManager struct {
	mu            sync.Mutex
	entries       map[string]geminiCacheEntry
	unsupported   map[string]time.Time
	tooSmallKeys  map[string]time.Time
	consecInvalid map[string]int
	inflight      map[string]chan struct{}
	refreshing    map[string]bool
	declCache     map[string][]map[string]any
	lastError     string
	creates       atomic.Int64
	hits          atomic.Int64
	failures      atomic.Int64
	invalidations atomic.Int64
}

func newGeminiCacheManager() *geminiCacheManager {
	return &geminiCacheManager{
		entries:       make(map[string]geminiCacheEntry),
		unsupported:   make(map[string]time.Time),
		tooSmallKeys:  make(map[string]time.Time),
		consecInvalid: make(map[string]int),
		inflight:      make(map[string]chan struct{}),
		refreshing:    make(map[string]bool),
		declCache:     make(map[string][]map[string]any),
	}
}

func (cm *geminiCacheManager) resetNegativeState() {
	if cm == nil {
		return
	}
	cm.mu.Lock()
	clear(cm.unsupported)
	clear(cm.tooSmallKeys)
	clear(cm.consecInvalid)
	cm.mu.Unlock()
}

// GeminiCacheStats returns a point-in-time snapshot of Gemini explicit context cache metrics.
func (h *Hub) GeminiCacheStats() GeminiCacheStats {
	if h == nil || h.gemCache == nil {
		return GeminiCacheStats{}
	}
	cm := h.gemCache
	now := time.Now()
	cm.mu.Lock()
	active := 0
	for _, ent := range cm.entries {
		if now.Before(ent.hardExpiresAt) {
			active++
		}
	}
	backedOff := 0
	for _, until := range cm.unsupported {
		if now.Before(until) {
			backedOff++
		}
	}
	lastErr := cm.lastError
	cm.mu.Unlock()
	return GeminiCacheStats{
		Creates:       cm.creates.Load(),
		Hits:          cm.hits.Load(),
		Failures:      cm.failures.Load(),
		Invalidations: cm.invalidations.Load(),
		ActiveEntries: active,
		BackedOff:     backedOff,
		LastError:     lastErr,
	}
}

func geminiNativeBaseURL(baseURL string) string {
	u := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if u == "" {
		return "https://generativelanguage.googleapis.com/v1beta"
	}
	if cut, ok := strings.CutSuffix(u, "/openai"); ok {
		return cut
	}
	if cut, ok := strings.CutSuffix(u, "/openai/v1"); ok {
		return cut
	}
	return u
}

func (h *Hub) geminiEndpoint(preferredRoles ...string) (config.ModelEndpointConfig, bool) {
	h.mu.RLock()
	cfg := h.cfg
	h.mu.RUnlock()
	byRole := map[string]config.ModelEndpointConfig{
		"primary":          cfg.Primary,
		"fast":             cfg.Fast,
		"primary_fallback": cfg.PrimaryFallback,
		"image":            cfg.Image,
	}
	roles := append(preferredRoles, "primary", "fast", "primary_fallback")
	seen := make(map[string]bool, len(roles))
	for _, r := range roles {
		if seen[r] {
			continue
		}
		seen[r] = true
		ep, ok := byRole[r]
		if !ok {
			continue
		}
		if r == "image" || r == "primary_fallback" {
			if strings.TrimSpace(ep.BaseURL) == "" {
				ep.BaseURL = cfg.Primary.BaseURL
				ep.ProxyURL = cmp.Or(strings.TrimSpace(ep.ProxyURL), cfg.Primary.ProxyURL)
			}
			ep.APIKey = cmp.Or(strings.TrimSpace(ep.APIKey), cfg.Primary.APIKey)
		}
		if ep.IsEnabled() && isGeminiOpenAICompat(ep.BaseURL, ep.Model) && strings.TrimSpace(ep.APIKey) != "" {
			return ep, true
		}
	}
	return config.ModelEndpointConfig{}, false
}

// HasGemini reports whether any configured inference endpoint targets the Gemini API.
func (h *Hub) HasGemini() bool {
	if h == nil {
		return false
	}
	_, ok := h.geminiEndpoint("primary", "fast")
	return ok
}

// HasImageGen reports whether models.image is enabled and configured.
func (h *Hub) HasImageGen() bool {
	if h == nil {
		return false
	}
	_, _, err := h.endpoint("image")
	return err == nil
}

func (h *Hub) doGeminiNativeMethod(ctx context.Context, ep config.ModelEndpointConfig, method, path string, reqBody any, timeout time.Duration, maxRespBytes int64) (int, []byte, error) {
	hc, err := h.httpClientFor(ep.ProxyURL)
	if err != nil {
		return 0, nil, err
	}
	var bodyReader io.Reader
	if reqBody != nil {
		payload, merr := json.Marshal(reqBody)
		if merr != nil {
			return 0, nil, merr
		}
		bodyReader = bytes.NewReader(payload)
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	fullURL := geminiNativeBaseURL(ep.BaseURL) + path
	req, err := http.NewRequestWithContext(reqCtx, method, fullURL, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if ep.APIKey != "" {
		req.Header.Set("x-goog-api-key", ep.APIKey)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, nil, redactSecretError(err, ep.APIKey)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxRespBytes))
	return resp.StatusCode, b, err
}

func (h *Hub) doGeminiNativePOST(ctx context.Context, ep config.ModelEndpointConfig, path string, reqBody any, timeout time.Duration, maxRespBytes int64) (int, []byte, error) {
	return h.doGeminiNativeMethod(ctx, ep, http.MethodPost, path, reqBody, timeout, maxRespBytes)
}

func geminiSearchThinkingConfig(model string) map[string]any {
	m := strings.ToLower(strings.TrimSpace(model))
	switch {
	case isGemini4Model(m) || isGeminiHeliumModel(m) || strings.HasPrefix(m, "gemini-3") || strings.HasPrefix(m, "google/gemini-3"):
		return map[string]any{"thinkingLevel": "LOW"}
	case strings.HasPrefix(m, "gemini-2.5") || strings.HasPrefix(m, "google/gemini-2.5"):
		return map[string]any{"thinkingBudget": 0}
	default:
		return nil
	}
}

// GoogleSearch queries Gemini native generateContent with built-in google_search grounding.
func (h *Hub) GoogleSearch(ctx context.Context, modelOverride, query string) (*GoogleSearchResult, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, errors.New("infer: google_search query is required")
	}
	ep, ok := h.geminiEndpoint("primary", "fast")
	if !ok {
		return nil, errors.New("infer: no Gemini endpoint configured for google_search")
	}
	modelName := cmp.Or(strings.TrimSpace(modelOverride), "gemini-3.8-flash")
	genCfg := map[string]any{
		"temperature":     0.2,
		"maxOutputTokens": 1536,
	}
	if tc := geminiSearchThinkingConfig(modelName); tc != nil {
		genCfg["thinkingConfig"] = tc
	}
	today := time.Now().Format("2006-01-02")
	body := map[string]any{
		"systemInstruction": map[string]any{
			"parts": []map[string]any{{
				"text": "你是精准的实时联网检索助手（当前日期：" + today + "）。必须结合 Google Search 搜索到的最新公开事实回答问题：" +
					"1) 信源优先级：官网/政府/场馆/航司铁路公告 > 本地真实评价与硬核社区（Google Maps、Tabelog、Reddit、Seat61、FlyerTalk、官方文档/Issue）> 商业攻略/分销博客/自媒体营销号；" +
					"2) 关键事实、价格、营业/闭馆、预约窗口、政策变动或版本号尽量紧跟 [来源域名, 年月]；若找到的信息早于 18 个月前或未查到当前有效版本，务必注明年份并提醒可能已过时；" +
					"3) 遇到冲突信息或反面差评/避雷/关停/涨价，如实并列汇报，绝不照抄软广口吻或编造。简洁分条用中文输出。",
			}},
		},
		"contents": []map[string]any{{
			"role":  "user",
			"parts": []map[string]any{{"text": q}},
		}},
		"tools":            []map[string]any{{"google_search": map[string]any{}}},
		"generationConfig": genCfg,
	}
	start := time.Now()
	status, raw, err := h.doGeminiNativePOST(ctx, ep, "/models/"+url.PathEscape(modelName)+":generateContent", body, 25*time.Second, 4<<20)
	if err != nil {
		h.emitUsage(UsageEvent{Provider: "google", Role: "google_search", ModelID: modelName, SKU: "search_grounding", LatencyMs: time.Since(start).Milliseconds(), IsError: true})
		return nil, fmt.Errorf("infer: google_search: %w", err)
	}
	if status < 200 || status >= 300 {
		h.emitUsage(UsageEvent{Provider: "google", Role: "google_search", ModelID: modelName, SKU: "search_grounding", LatencyMs: time.Since(start).Milliseconds(), IsError: true})
		return nil, fmt.Errorf("infer: google_search HTTP %d: %s", status, util.ClipRunes(string(raw), 320))
	}
	var parsed struct {
		UsageMetadata struct {
			PromptTokenCount        int64 `json:"promptTokenCount"`
			CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
			CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
		} `json:"usageMetadata"`
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
			GroundingMetadata struct {
				WebSearchQueries []string `json:"webSearchQueries"`
				GroundingChunks  []struct {
					Web struct {
						URI   string `json:"uri"`
						Title string `json:"title"`
					} `json:"web"`
				} `json:"groundingChunks"`
			} `json:"groundingMetadata"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("infer: decode google_search response: %w", err)
	}
	if len(parsed.Candidates) == 0 {
		return nil, errors.New("infer: google_search returned no candidates")
	}
	cand := parsed.Candidates[0]
	var texts []string
	for _, p := range cand.Content.Parts {
		if t := strings.TrimSpace(p.Text); t != "" {
			texts = append(texts, t)
		}
	}
	out := &GoogleSearchResult{
		Answer:    strings.TrimSpace(strings.Join(texts, "\n")),
		Queries:   cand.GroundingMetadata.WebSearchQueries,
		ModelUsed: modelName,
		LatencyMs: time.Since(start).Milliseconds(),
	}
	seenURI := make(map[string]bool)
	for _, ch := range cand.GroundingMetadata.GroundingChunks {
		uri := strings.TrimSpace(ch.Web.URI)
		if uri == "" || seenURI[uri] {
			continue
		}
		seenURI[uri] = true
		out.Sources = append(out.Sources, GoogleSearchSource{
			Title: strings.TrimSpace(ch.Web.Title),
			URI:   uri,
		})
	}
	if out.Answer == "" && len(out.Sources) == 0 {
		h.emitUsage(UsageEvent{Provider: "google", Role: "google_search", ModelID: modelName, SKU: "search_grounding",
			PromptTokens: parsed.UsageMetadata.PromptTokenCount, CachedTokens: parsed.UsageMetadata.CachedContentTokenCount,
			CompletionTokens: parsed.UsageMetadata.CandidatesTokenCount, LatencyMs: out.LatencyMs, IsError: true})
		return nil, errors.New("infer: google_search returned empty result")
	}
	h.emitUsage(UsageEvent{Provider: "google", Role: "google_search", ModelID: modelName, SKU: "search_grounding",
		PromptTokens: parsed.UsageMetadata.PromptTokenCount, CachedTokens: parsed.UsageMetadata.CachedContentTokenCount,
		CompletionTokens: parsed.UsageMetadata.CandidatesTokenCount, LatencyMs: out.LatencyMs})
	return out, nil
}

// GenerateImage invokes the configured Gemini image generation/editing model (models.image) via native generateContent.
func (h *Hub) GenerateImage(ctx context.Context, prompt string, inputs []ImageInput, aspectRatio string) (*GeneratedImage, error) {
	p := strings.TrimSpace(prompt)
	if p == "" {
		return nil, errors.New("infer: image prompt is required")
	}
	ep, cb, err := h.endpoint("image")
	if err != nil {
		return nil, err
	}
	recorded := false
	if cb != nil {
		if err := cb.Allow(); err != nil {
			return nil, err
		}
		defer func() {
			if !recorded {
				cb.AbortProbe()
			}
		}()
	}
	parts := make([]map[string]any, 0, len(inputs)+1)
	for _, in := range inputs {
		if len(in.Data) == 0 {
			continue
		}
		parts = append(parts, map[string]any{
			"inlineData": map[string]any{
				"mimeType": cmp.Or(strings.TrimSpace(in.MimeType), "image/jpeg"),
				"data":     base64.StdEncoding.EncodeToString(in.Data),
			},
		})
	}
	parts = append(parts, map[string]any{"text": p})
	genCfg := map[string]any{
		"responseModalities": []string{"IMAGE", "TEXT"},
	}
	if ar := strings.TrimSpace(aspectRatio); ar != "" {
		genCfg["imageConfig"] = map[string]any{"aspectRatio": ar}
	}
	body := map[string]any{
		"contents":         []map[string]any{{"role": "user", "parts": parts}},
		"generationConfig": genCfg,
	}
	start := time.Now()
	timeout := endpointTimeout(ep, 45*time.Second)
	status, raw, err := h.doGeminiNativePOST(ctx, ep, "/models/"+url.PathEscape(ep.Model)+":generateContent", body, timeout, 24<<20)
	if err != nil {
		if cb != nil {
			recorded = true
			if ctx.Err() != nil {
				cb.AbortProbe()
			} else {
				cb.Record(err)
			}
		}
		h.emitUsage(UsageEvent{Provider: InferProviderFromURL(ep.BaseURL), Role: "image", ModelID: ep.Model, SKU: "image_gen", LatencyMs: time.Since(start).Milliseconds(), IsError: true})
		return nil, fmt.Errorf("infer: generate_image: %w", err)
	}
	if status < 200 || status >= 300 {
		apiErr := fmt.Errorf("infer: generate_image HTTP %d: %s", status, util.ClipRunes(string(raw), 360))
		if cb != nil {
			recorded = true
			if status == http.StatusBadRequest {
				cb.AbortProbe()
			} else {
				cb.Record(apiErr)
			}
		}
		h.emitUsage(UsageEvent{Provider: InferProviderFromURL(ep.BaseURL), Role: "image", ModelID: ep.Model, SKU: "image_gen", LatencyMs: time.Since(start).Milliseconds(), IsError: true})
		return nil, apiErr
	}
	var parsed struct {
		UsageMetadata struct {
			PromptTokenCount        int64 `json:"promptTokenCount"`
			CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
			CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
		} `json:"usageMetadata"`
		Candidates []struct {
			FinishReason string `json:"finishReason"`
			Content      struct {
				Parts []struct {
					Text       string `json:"text"`
					InlineData *struct {
						MimeType string `json:"mimeType"`
						Data     string `json:"data"`
					} `json:"inlineData"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		if cb != nil {
			recorded = true
			cb.Record(err)
		}
		return nil, fmt.Errorf("infer: decode generate_image response: %w", err)
	}
	if len(parsed.Candidates) == 0 {
		return nil, errors.New("infer: generate_image returned no candidates")
	}
	var imgBytes []byte
	var imgMime string
	var captions []string
	for _, part := range parsed.Candidates[0].Content.Parts {
		if part.InlineData != nil && part.InlineData.Data != "" && len(imgBytes) == 0 {
			decoded, derr := base64.StdEncoding.DecodeString(part.InlineData.Data)
			if derr == nil && len(decoded) > 0 {
				imgBytes = decoded
				imgMime = cmp.Or(strings.TrimSpace(part.InlineData.MimeType), "image/png")
			}
		}
		if t := strings.TrimSpace(part.Text); t != "" {
			captions = append(captions, t)
		}
	}
	if len(imgBytes) == 0 {
		reason := cmp.Or(parsed.Candidates[0].FinishReason, strings.Join(captions, " "))
		return nil, fmt.Errorf("infer: generate_image returned no image data (%s)", util.ClipRunes(reason, 200))
	}
	if cb != nil {
		recorded = true
		cb.Record(nil)
	}
	latMs := time.Since(start).Milliseconds()
	h.emitUsage(UsageEvent{Provider: InferProviderFromURL(ep.BaseURL), Role: "image", ModelID: ep.Model, SKU: "image_gen",
		PromptTokens: parsed.UsageMetadata.PromptTokenCount, CachedTokens: parsed.UsageMetadata.CachedContentTokenCount,
		CompletionTokens: parsed.UsageMetadata.CandidatesTokenCount, LatencyMs: latMs})
	return &GeneratedImage{
		Data:      imgBytes,
		MimeType:  imgMime,
		Caption:   strings.TrimSpace(strings.Join(captions, "\n")),
		ModelUsed: ep.Model,
		LatencyMs: time.Since(start).Milliseconds(),
	}, nil
}

// InspectVideoNative sends an MP4 clip natively to Gemini generateContent via inlineData video/mp4.
func (h *Hub) InspectVideoNative(ctx context.Context, mp4 []byte, question string) (string, error) {
	if len(mp4) == 0 {
		return "", errors.New("infer: empty video bytes")
	}
	ep, ok := h.geminiEndpoint("primary", "fast")
	if !ok {
		return "", errors.New("infer: no Gemini endpoint configured for native video inspection")
	}
	genCfg := map[string]any{
		"temperature":     0.2,
		"maxOutputTokens": 1536,
	}
	if isGeminiHeliumModel(ep.Model) || isGemini4Model(ep.Model) {
		genCfg["thinkingConfig"] = map[string]any{"thinkingLevel": "LOW"}
	}
	body := map[string]any{
		"systemInstruction": map[string]any{
			"parts": []map[string]any{{
				"text": "你是精准的视频画面与音频分析助手。严格依据视频实际画面和声音回答问题，忠实描述主体动作、变化与屏幕文字细节，看不清或未出现的内容如实说明，绝不脑补。输出简洁中文纯文本。",
			}},
		},
		"contents": []map[string]any{{
			"role": "user",
			"parts": []map[string]any{
				{
					"inlineData": map[string]any{
						"mimeType": "video/mp4",
						"data":     base64.StdEncoding.EncodeToString(mp4),
					},
				},
				{"text": "请分析这段视频并回答：" + strings.TrimSpace(question)},
			},
		}},
		"generationConfig": genCfg,
	}
	status, raw, err := h.doGeminiNativePOST(ctx, ep, "/models/"+url.PathEscape(ep.Model)+":generateContent", body, 45*time.Second, 4<<20)
	if err != nil {
		return "", fmt.Errorf("infer: native video inspect: %w", err)
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("infer: native video inspect HTTP %d: %s", status, util.ClipRunes(string(raw), 320))
	}
	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("infer: decode native video response: %w", err)
	}
	if len(parsed.Candidates) == 0 {
		return "", errors.New("infer: native video returned no candidates")
	}
	var texts []string
	for _, p := range parsed.Candidates[0].Content.Parts {
		if t := strings.TrimSpace(p.Text); t != "" {
			texts = append(texts, t)
		}
	}
	out := strings.TrimSpace(strings.Join(texts, "\n"))
	if out == "" {
		return "", errors.New("infer: native video returned empty content")
	}
	return out, nil
}

// --- Gemini Explicit Context Caching (for OpenAI-compat requests) ---

func extractSystemText(msg ChatMessage) (string, bool) {
	if msg.Role != "system" {
		return "", false
	}
	if s, ok := msg.Content.(string); ok && strings.TrimSpace(s) != "" {
		return s, true
	}
	return "", false
}

func convertToolsToGeminiDeclarations(defs []ToolDefinition) []map[string]any {
	if len(defs) == 0 {
		return nil
	}
	decls := make([]map[string]any, 0, len(defs))
	for _, d := range defs {
		decl := map[string]any{
			"name":        d.Function.Name,
			"description": d.Function.Description,
		}
		if len(d.Function.Parameters) > 0 {
			var raw map[string]any
			if json.Unmarshal(d.Function.Parameters, &raw) == nil && len(raw) > 0 {
				if cleaned := sanitizeGeminiSchema(raw); len(cleaned) > 0 {
					decl["parameters"] = cleaned
				}
			}
		}
		decls = append(decls, decl)
	}
	return []map[string]any{{"functionDeclarations": decls}}
}

func sanitizeGeminiSchema(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		switch k {
		case "$schema", "$id", "$defs", "definitions", "additionalProperties", "title", "default",
			"examples", "$comment", "exclusiveMinimum", "exclusiveMaximum", "const",
			"patternProperties", "propertyNames", "minProperties", "maxProperties":
			continue
		case "properties":
			if pm, ok := v.(map[string]any); ok && len(pm) > 0 {
				cleanProps := make(map[string]any, len(pm))
				for pk, pv := range pm {
					if sub, ok := pv.(map[string]any); ok {
						cleanProps[pk] = sanitizeGeminiSchema(sub)
					}
				}
				if len(cleanProps) > 0 {
					out[k] = cleanProps
				}
			}
		case "items":
			if sub, ok := v.(map[string]any); ok {
				out[k] = sanitizeGeminiSchema(sub)
			}
		case "anyOf", "oneOf", "allOf":
			if arr, ok := v.([]any); ok {
				cleanArr := make([]any, 0, len(arr))
				for _, item := range arr {
					if sub, ok := item.(map[string]any); ok {
						cleanArr = append(cleanArr, sanitizeGeminiSchema(sub))
					}
				}
				if len(cleanArr) > 0 {
					out[k] = cleanArr
				}
			}
		default:
			if sub, ok := v.(map[string]any); ok {
				out[k] = sanitizeGeminiSchema(sub)
			} else {
				out[k] = v
			}
		}
	}
	return out
}

func (h *Hub) attachGeminiExplicitCache(ctx context.Context, ep config.ModelEndpointConfig, req ChatRequest) (ChatRequest, string, string, bool) {
	if h.gemCache == nil || !ep.ExplicitCache || !isGeminiOpenAICompat(ep.BaseURL, req.Model) {
		return req, "", "", false
	}
	if len(req.Messages) < 2 || req.ToolChoice != nil {
		return req, "", "", false
	}
	sysText, ok := extractSystemText(req.Messages[0])
	if !ok {
		return req, "", "", false
	}
	// Gemini forbids sending any system message alongside cached_content.
	for _, m := range req.Messages[1:] {
		if m.Role == "system" {
			return req, "", "", false
		}
	}
	var toolsBytes []byte
	if len(req.PreencodedTools) > 0 {
		toolsBytes = req.PreencodedTools
	} else if len(req.Tools) > 0 {
		toolsBytes, _ = json.Marshal(req.Tools)
	}
	// Skip tiny utility prompts below Gemini's minimum cache threshold (~2048 tokens);
	// any secondary caller still rejected with min_total_token_count is backed off per-cacheKey only.
	if len(sysText)+len(toolsBytes) < 2500 {
		return req, "", "", false
	}
	modelKey := geminiNativeBaseURL(ep.BaseURL) + "|" + req.Model
	sum := sha256.New()
	sum.Write([]byte(modelKey))
	sum.Write([]byte{0})
	sum.Write([]byte(sysText))
	sum.Write([]byte{0})
	if req.ToolsHash != "" {
		sum.Write([]byte(req.ToolsHash))
	} else {
		sum.Write(toolsBytes)
	}
	cacheKey := hex.EncodeToString(sum.Sum(nil))
	declKey := req.ToolsHash
	if declKey == "" && len(toolsBytes) > 0 {
		ds := sha256.Sum256(toolsBytes)
		declKey = hex.EncodeToString(ds[:8])
	}

	cacheName := h.getOrCreateGeminiCache(ctx, ep, req.Model, modelKey, cacheKey, declKey, sysText, req.Tools)
	if cacheName == "" {
		return req, "", "", false
	}
	cached := req
	cached.Messages = req.Messages[1:]
	cached.Tools = nil
	cached.PreencodedTools = nil
	eb := make(map[string]any, len(req.ExtraBody)+1)
	for k, v := range req.ExtraBody {
		eb[k] = v
	}
	googleMap := map[string]any{"cached_content": cacheName}
	if prev, ok := eb["google"].(map[string]any); ok {
		for k, v := range prev {
			googleMap[k] = v
		}
		googleMap["cached_content"] = cacheName
	}
	eb["google"] = googleMap
	cached.ExtraBody = eb
	return cached, modelKey, cacheKey, true
}

func (h *Hub) recordGeminiCacheSuccess(modelKey string) {
	if h.gemCache == nil || modelKey == "" {
		return
	}
	h.gemCache.mu.Lock()
	delete(h.gemCache.consecInvalid, modelKey)
	h.gemCache.mu.Unlock()
}

func (h *Hub) recordGeminiCacheInvalidation(modelKey, cacheKey string, err error) {
	if h.gemCache == nil {
		return
	}
	cm := h.gemCache
	cm.invalidations.Add(1)
	errText := ""
	if err != nil {
		errText = util.ClipRunes(err.Error(), 240)
	}
	var tripped bool
	cm.mu.Lock()
	if cacheKey != "" {
		delete(cm.entries, cacheKey)
	}
	if errText != "" {
		cm.lastError = errText
	}
	if modelKey != "" {
		cm.consecInvalid[modelKey]++
		if cm.consecInvalid[modelKey] >= 2 {
			cm.unsupported[modelKey] = time.Now().Add(1 * time.Hour)
			cm.consecInvalid[modelKey] = 0
			tripped = true
		}
	}
	cm.mu.Unlock()
	if tripped {
		h.logger().Warn("gemini explicit cache repeatedly rejected; pausing explicit cache for 1h",
			"model_key", modelKey, "err", errText)
	} else {
		h.logger().Warn("gemini explicit cache rejected by upstream; falling back to inline prompt",
			"model_key", modelKey, "err", errText)
	}
}

func (h *Hub) cachedGeminiDeclarations(declKey string, tools []ToolDefinition) []map[string]any {
	if len(tools) == 0 {
		return nil
	}
	cm := h.gemCache
	if cm != nil && declKey != "" {
		cm.mu.Lock()
		if cached, ok := cm.declCache[declKey]; ok {
			cm.mu.Unlock()
			return cached
		}
		cm.mu.Unlock()
	}
	decls := convertToolsToGeminiDeclarations(tools)
	if cm != nil && declKey != "" && len(decls) > 0 {
		cm.mu.Lock()
		if len(cm.declCache) >= 32 {
			clear(cm.declCache)
		}
		cm.declCache[declKey] = decls
		cm.mu.Unlock()
	}
	return decls
}

func (h *Hub) extendGeminiCacheTTL(ctx context.Context, ep config.ModelEndpointConfig, cacheName string, ttlSec int) bool {
	if strings.TrimSpace(cacheName) == "" {
		return false
	}
	ttlSec = max(cmp.Or(max(ep.ExplicitCacheTTLSec, 0), 3600), 300)
	path := "/" + strings.TrimLeft(cacheName, "/") + "?updateMask=ttl"
	status, _, err := h.doGeminiNativeMethod(ctx, ep, http.MethodPatch, path, map[string]any{"ttl": fmt.Sprintf("%ds", ttlSec)}, 8*time.Second, 64<<10)
	return err == nil && status >= 200 && status < 300
}

func (h *Hub) createGeminiCacheEntry(ctx context.Context, ep config.ModelEndpointConfig, modelName, declKey, sysText string, tools []ToolDefinition) (createdName string, ttlSec int, backoff time.Duration, tooSmall bool, errMsg string) {
	ttlSec = cmp.Or(max(ep.ExplicitCacheTTLSec, 0), 3600)
	if ttlSec < 300 {
		ttlSec = 300
	}
	payload := map[string]any{
		"model": "models/" + strings.TrimPrefix(modelName, "models/"),
		"systemInstruction": map[string]any{
			"parts": []map[string]any{{"text": sysText}},
		},
		"ttl": fmt.Sprintf("%ds", ttlSec),
	}
	if gTools := h.cachedGeminiDeclarations(declKey, tools); len(gTools) > 0 {
		payload["tools"] = gTools
	}
	status, raw, err := h.doGeminiNativePOST(ctx, ep, "/cachedContents", payload, 10*time.Second, 256<<10)
	if err == nil && status >= 200 && status < 300 {
		var resp struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(raw, &resp) == nil && strings.TrimSpace(resp.Name) != "" {
			createdName = strings.TrimSpace(resp.Name)
			h.gemCache.creates.Add(1)
			h.logger().Info("gemini explicit cache created",
				"model", modelName, "cache_name", createdName, "ttl_sec", ttlSec,
				"sys_bytes", len(sysText), "tools", len(tools))
			return createdName, ttlSec, 0, false, ""
		}
		h.gemCache.failures.Add(1)
		errMsg = fmt.Sprintf("HTTP %d: missing cachedContents name", status)
		backoff = 5 * time.Minute
		h.logger().Warn("gemini explicit cache creation failed", "model", modelName, "status", status, "backoff", backoff, "err", errMsg)
		return "", ttlSec, backoff, false, errMsg
	}
	if err != nil {
		if ctx.Err() != nil {
			return "", ttlSec, 0, false, ""
		}
		h.gemCache.failures.Add(1)
		errMsg = util.ClipRunes(err.Error(), 240)
		backoff = 2 * time.Minute
		h.logger().Warn("gemini explicit cache creation failed", "model", modelName, "backoff", backoff, "err", errMsg)
		return "", ttlSec, backoff, false, errMsg
	}
	h.gemCache.failures.Add(1)
	clipped := redactBody(raw, ep.APIKey, 280)
	errMsg = fmt.Sprintf("HTTP %d: %s", status, clipped)
	low := strings.ToLower(clipped)
	switch {
	case status == http.StatusBadRequest && util.ContainsAny(low, "cached content is too small", "min_total_token_count"):
		// Scope too-small rejection to this specific cacheKey so secondary callers never disable main chat caching.
		tooSmall = true
		backoff = 12 * time.Hour
	case status == http.StatusBadRequest && util.ContainsAny(low, "explicit caching is not supported", "not supported for models/"):
		backoff = 12 * time.Hour
	case status >= 400 && status < 500 && status != http.StatusTooManyRequests:
		backoff = 15 * time.Minute
	default:
		backoff = 2 * time.Minute
	}
	h.logger().Warn("gemini explicit cache creation failed", "model", modelName, "status", status, "backoff", backoff, "err", clipped)
	return "", ttlSec, backoff, tooSmall, errMsg
}

func newGeminiCacheEntry(name string, ttlSec int) geminiCacheEntry {
	ttl := time.Duration(ttlSec) * time.Second
	refreshMargin := min(ttl/6, 5*time.Minute)
	hardMargin := min(30*time.Second, refreshMargin/2)
	now := time.Now()
	return geminiCacheEntry{
		name:          name,
		refreshAt:     now.Add(ttl - refreshMargin),
		hardExpiresAt: now.Add(ttl - hardMargin),
	}
}

func (h *Hub) getOrCreateGeminiCache(ctx context.Context, ep config.ModelEndpointConfig, modelName, modelKey, cacheKey, declKey, sysText string, tools []ToolDefinition) string {
	cm := h.gemCache
	now := time.Now()
	for {
		cm.mu.Lock()
		if until, bad := cm.unsupported[modelKey]; bad && now.Before(until) {
			cm.mu.Unlock()
			return ""
		}
		if until, small := cm.tooSmallKeys[cacheKey]; small && now.Before(until) {
			cm.mu.Unlock()
			return ""
		}
		// Opportunistically prune expired entries so map stays bounded across persona edits.
		if len(cm.entries) > 16 {
			for k, ent := range cm.entries {
				if !now.Before(ent.hardExpiresAt) {
					delete(cm.entries, k)
				}
			}
		}
		if ent, ok := cm.entries[cacheKey]; ok && now.Before(ent.hardExpiresAt) {
			needBgRefresh := !now.Before(ent.refreshAt) && !cm.refreshing[cacheKey]
			if needBgRefresh {
				cm.refreshing[cacheKey] = true
			}
			cm.mu.Unlock()
			cm.hits.Add(1)
			if needBgRefresh {
				curName := ent.name
				go func() {
					defer func() {
						cm.mu.Lock()
						delete(cm.refreshing, cacheKey)
						cm.mu.Unlock()
					}()
					bgCtx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
					defer cancel()
					ttlSec := max(cmp.Or(max(ep.ExplicitCacheTTLSec, 0), 3600), 300)
					if h.extendGeminiCacheTTL(bgCtx, ep, curName, ttlSec) {
						cm.mu.Lock()
						cm.entries[cacheKey] = newGeminiCacheEntry(curName, ttlSec)
						cm.mu.Unlock()
						return
					}
					name, ttlSec, backoff, tooSmall, errMsg := h.createGeminiCacheEntry(bgCtx, ep, modelName, declKey, sysText, tools)
					cm.mu.Lock()
					if name != "" {
						cm.entries[cacheKey] = newGeminiCacheEntry(name, ttlSec)
					} else {
						if errMsg != "" {
							cm.lastError = errMsg
						}
						if backoff >= time.Hour {
							if tooSmall {
								cm.tooSmallKeys[cacheKey] = time.Now().Add(backoff)
							} else {
								cm.unsupported[modelKey] = time.Now().Add(backoff)
							}
						}
					}
					cm.mu.Unlock()
				}()
			}
			return ent.name
		}
		if waitCh, busy := cm.inflight[cacheKey]; busy {
			cm.mu.Unlock()
			select {
			case <-waitCh:
				now = time.Now()
				continue
			case <-ctx.Done():
				return ""
			}
		}
		waitCh := make(chan struct{})
		cm.inflight[cacheKey] = waitCh
		cm.mu.Unlock()

		createdName, ttlSec, backoff, tooSmall, errMsg := h.createGeminiCacheEntry(ctx, ep, modelName, declKey, sysText, tools)

		cm.mu.Lock()
		if createdName != "" {
			cm.entries[cacheKey] = newGeminiCacheEntry(createdName, ttlSec)
		} else {
			if errMsg != "" {
				cm.lastError = errMsg
			}
			if backoff > 0 {
				if tooSmall {
					cm.tooSmallKeys[cacheKey] = time.Now().Add(backoff)
				} else {
					cm.unsupported[modelKey] = time.Now().Add(backoff)
				}
			}
		}
		delete(cm.inflight, cacheKey)
		close(waitCh)
		cm.mu.Unlock()
		return createdName
	}
}
