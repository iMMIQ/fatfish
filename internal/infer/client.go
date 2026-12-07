package infer

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/util"
)

var (
	// ErrContentFiltered indicates upstream rejected the prompt/response due to safety filtering (e.g. HTTP 400 code 1301).
	ErrContentFiltered = errors.New("infer: content filtered")
	// ErrCapacityUnavailable indicates upstream refused the request due to memory/capacity exhaustion (e.g. HTTP 503).
	ErrCapacityUnavailable = errors.New("infer: upstream capacity unavailable")
	// ErrDeviceMemoryExceeded indicates a single oversized prompt exceeded local GPU memory (caller should shrink/split).
	ErrDeviceMemoryExceeded = errors.New("infer: request exceeds available device memory")
)

func IsCapacityUnavailable(err error) bool  { return errors.Is(err, ErrCapacityUnavailable) }
func IsDeviceMemoryExceeded(err error) bool { return errors.Is(err, ErrDeviceMemoryExceeded) }

func hasContentFilterMarker(s string) bool {
	return util.ContainsAny(s, "contentFilter", `"code":"1301"`, "content_filter")
}

// IsContentFiltered reports whether err represents an upstream safety/content-filter rejection.
func IsContentFiltered(err error) bool {
	return err != nil && (errors.Is(err, ErrContentFiltered) || hasContentFilterMarker(err.Error()))
}

// IsAssistantContentFiltered reports whether a content-filter error was triggered exclusively
// on the generated assistant output (not user input), making a conservative-temperature retry viable.
func IsAssistantContentFiltered(err error) bool {
	if !IsContentFiltered(err) {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, `"role":"assistant"`) && !strings.Contains(s, `"role":"user"`)
}

// ChatMessage represents a wire-level OpenAI Chat Completions message.
// Content is either string or []ContentPart. Optional PreencodedJSON caches marshaled wire JSON
// of immutable multimodal frames so multi-iteration tool loops never re-marshal multi-MB payloads.
type ChatMessage struct {
	Role             string          `json:"role"`
	Content          any             `json:"content,omitempty"`
	ReasoningContent string          `json:"reasoning_content,omitempty"`
	ToolCalls        []ToolCall      `json:"tool_calls,omitempty"`
	ToolCallID       string          `json:"tool_call_id,omitempty"`
	Name             string          `json:"name,omitempty"`
	PreencodedJSON   json.RawMessage `json:"-"`
}

// MarshalJSON returns PreencodedJSON verbatim when populated, otherwise standard JSON encoding.
func (m ChatMessage) MarshalJSON() ([]byte, error) {
	if len(m.PreencodedJSON) > 0 {
		return m.PreencodedJSON, nil
	}
	type alias ChatMessage
	return json.Marshal(alias(m))
}

// ContentPart represents a multimodal element inside ChatMessage.Content.
type ContentPart struct {
	Type     string    `json:"type"` // "text" | "image_url"
	Text     string    `json:"text,omitempty"`
	ImageURL *ImageURL `json:"image_url,omitempty"`
}

type ImageURL struct {
	URL    string `json:"url"`
	Detail string `json:"detail,omitempty"`
}

type ToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"` // "function"
	Function ToolCallFunction `json:"function"`
}

type ToolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ToolDefinition is a wire-level OpenAI function tool declaration.
type ToolDefinition struct {
	Type     string                 `json:"type"` // "function"
	Function ToolFunctionDefinition `json:"function"`
}

type ToolFunctionDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

type ChatRequest struct {
	Model              string           `json:"model"`
	Messages           []ChatMessage    `json:"messages"`
	Tools              []ToolDefinition `json:"tools,omitempty"`
	ToolChoice         any              `json:"tool_choice,omitempty"`
	Temperature        *float64         `json:"temperature,omitempty"`
	TopP               *float64         `json:"top_p,omitempty"`
	PresencePenalty    *float64         `json:"presence_penalty,omitempty"`
	FrequencyPenalty   *float64         `json:"frequency_penalty,omitempty"`
	MaxTokens          int              `json:"max_tokens,omitempty"`
	ReasoningEffort    string           `json:"reasoning_effort,omitempty"`
	Thinking           map[string]any   `json:"thinking,omitempty"`
	ResponseFormat     map[string]any   `json:"response_format,omitempty"`
	ChatTemplateKwargs map[string]any   `json:"chat_template_kwargs,omitempty"`
}

type ChatUsage struct {
	PromptTokens     int
	CachedTokens     int
	CompletionTokens int
	TotalTokens      int
}

type ChatResponse struct {
	Content          string
	ReasoningContent string
	ToolCalls        []ToolCall
	FinishReason     string
	ModelUsed        string
	FallbackUsed     bool
	Usage            ChatUsage
	LatencyMs        int64
}

type RerankResult struct {
	Index int     `json:"index"`
	Score float64 `json:"relevance_score"`
}

const (
	defaultEmbedCacheEntries = 512     // ~4 MiB bounded RAM LRU (~512 x 2048d float32 vectors)
	maxCachedEmbedFloats     = 1 << 18 // Skip caching anomalously large vectors (>1 MiB)
)

var allRoles = []string{"primary", "primary_fallback", "fast", "distill", "embed", "rerank", "asr", "translate"}

// Hub manages all OpenAI-compatible & local inference clients, circuit breakers, and GPU concurrency limits.
type Hub struct {
	mu       sync.RWMutex
	cfg      config.ModelsConfig
	client   *http.Client
	heavySem chan struct{}
	fgActive atomic.Int32 // Active foreground local GPU requests (embed/rerank/asr/translate)
	breakers map[string]*CircuitBreaker
	embCache *lru.Cache[string, []float32]
}

// NewHub builds an inference Hub with dedicated circuit breakers per capability.
func NewHub(cfg config.ModelsConfig) *Hub {
	tr := &http.Transport{
		Proxy:               nil, // Direct LAN/API calls without dead local proxy interference
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
	breakers := make(map[string]*CircuitBreaker, len(allRoles))
	for _, r := range allRoles {
		breakers[r] = NewCircuitBreaker(r, 3, 30*time.Second)
	}
	embCache, _ := lru.New[string, []float32](defaultEmbedCacheEntries)
	return &Hub{
		cfg:      cfg,
		client:   &http.Client{Transport: tr},
		heavySem: make(chan struct{}, max(cfg.Distill.MaxConcurrent, 1)),
		breakers: breakers,
		embCache: embCache,
	}
}

// UpdateConfig hot-swaps model endpoints without dropping live breaker telemetry.
func (h *Hub) UpdateConfig(cfg config.ModelsConfig) {
	h.mu.Lock()
	h.cfg = cfg
	h.mu.Unlock()
}

func (h *Hub) breaker(role string) *CircuitBreaker {
	if h == nil {
		return nil
	}
	return h.breakers[role]
}

// BreakerSnapshots returns live status for all capability circuit breakers.
func (h *Hub) BreakerSnapshots() []BreakerSnapshot {
	out := make([]BreakerSnapshot, 0, len(allRoles))
	for _, n := range allRoles {
		if cb := h.breakers[n]; cb != nil {
			out = append(out, cb.Snapshot())
		}
	}
	return out
}

// IsCircuitOpen reports whether role's circuit breaker is open without consuming a probe slot.
func (h *Hub) IsCircuitOpen(role string) bool {
	cb := h.breaker(role)
	return cb != nil && cb.Snapshot().State == StateOpen
}

// CircuitRemaining returns the remaining open cooldown duration for role's circuit breaker.
func (h *Hub) CircuitRemaining(role string) time.Duration {
	if cb := h.breaker(role); cb != nil {
		return cb.RemainingCooldown()
	}
	return 0
}

func (h *Hub) endpoint(role string) (config.ModelEndpointConfig, *CircuitBreaker, error) {
	h.mu.RLock()
	cfg := h.cfg
	h.mu.RUnlock()

	var ep config.ModelEndpointConfig
	switch role {
	case "primary":
		ep = cfg.Primary
	case "primary_fallback":
		ep = cfg.PrimaryFallback
		if ep.Model != "" {
			ep.BaseURL = cmp.Or(strings.TrimSpace(ep.BaseURL), cfg.Primary.BaseURL)
			ep.APIKey = cmp.Or(strings.TrimSpace(ep.APIKey), cfg.Primary.APIKey)
			if ep.TimeoutSec <= 0 {
				ep.TimeoutSec = cfg.Primary.TimeoutSec
			}
		}
	case "fast":
		if ep = cfg.Fast; !ep.IsEnabled() {
			ep = cfg.Primary
		}
	case "distill":
		ep = cfg.Distill
	case "embed":
		ep = cfg.Embed
	case "rerank":
		ep = cfg.Rerank
	case "asr":
		ep = cfg.ASR
	case "translate":
		ep = cfg.Translate
	default:
		return ep, nil, fmt.Errorf("infer: unknown role %q", role)
	}
	if !ep.IsEnabled() {
		return ep, h.breakers[role], fmt.Errorf("infer: %s endpoint is not configured", role)
	}
	return ep, h.breakers[role], nil
}

// ModelKey returns the canonical calibrator key "role|base_url|model".
func (h *Hub) ModelKey(role string) string {
	ep, _, _ := h.endpoint(role)
	return role + "|" + strings.TrimRight(ep.BaseURL, "/") + "|" + ep.Model
}

func clampBatch(n int) int {
	if n <= 0 || n > 128 {
		return 64
	}
	return n
}

func (h *Hub) doHTTP(ctx context.Context, ep config.ModelEndpointConfig, method, path, contentType string, body io.Reader, timeout time.Duration, maxRespBytes int64) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, method, strings.TrimRight(ep.BaseURL, "/")+path, body)
	if err != nil {
		return 0, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if ep.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+ep.APIKey)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	if maxRespBytes <= 0 {
		return resp.StatusCode, nil, nil
	}
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxRespBytes))
	return resp.StatusCode, respBytes, err
}

func (h *Hub) doPost(ctx context.Context, ep config.ModelEndpointConfig, cb *CircuitBreaker, fg bool, label, path, contentType string, body io.Reader, timeout time.Duration, maxRespBytes int64, onStatus func(int, []byte) error) ([]byte, error) {
	if cb != nil {
		if err := cb.Allow(); err != nil {
			return nil, err
		}
	}
	if fg {
		h.fgActive.Add(1)
		defer h.fgActive.Add(-1)
	}
	status, respBytes, err := h.doHTTP(ctx, ep, http.MethodPost, path, contentType, body, timeout, maxRespBytes)
	if err != nil {
		if cb != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				cb.AbortProbe()
			} else {
				cb.Record(err)
			}
		}
		return nil, fmt.Errorf("infer: %s: %w", label, err)
	}
	if status < 200 || status >= 300 {
		if onStatus != nil {
			if customErr := onStatus(status, respBytes); customErr != nil {
				return nil, customErr
			}
		}
		apiErr := fmt.Errorf("infer: %s HTTP %d: %s", label, status, util.ClipRunes(string(respBytes), 400))
		if cb != nil {
			cb.Record(apiErr)
		}
		return nil, apiErr
	}
	return respBytes, nil
}

func doJSON[Resp any](ctx context.Context, h *Hub, ep config.ModelEndpointConfig, cb *CircuitBreaker, fg bool, label, path string, reqBody any, defaultTimeout time.Duration, maxRespBytes int64, onStatus func(int, []byte) error) (Resp, error) {
	var zero Resp
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return zero, err
	}
	timeout := cmp.Or(max(time.Duration(ep.TimeoutSec)*time.Second, 0), defaultTimeout)
	respBytes, err := h.doPost(ctx, ep, cb, fg, label, path, "application/json", bytes.NewReader(payload), timeout, maxRespBytes, onStatus)
	if err != nil {
		return zero, err
	}
	var out Resp
	if err := json.Unmarshal(respBytes, &out); err != nil {
		if cb != nil {
			cb.Record(err)
		}
		return zero, fmt.Errorf("infer: decode %s response: %w", label, err)
	}
	return out, nil
}

// Chat sends a Chat Completions request to role ("primary" | "primary_fallback" | "fast" | "distill").
// When role == "primary" fails (upstream error or open circuit) and primary_fallback is configured,
// it transparently falls back to primary_fallback. Never silently strips images on error.
func (h *Hub) Chat(ctx context.Context, role string, req ChatRequest) (*ChatResponse, error) {
	resp, err := h.chatOnce(ctx, role, req)
	if err != nil && role == "primary" && ctx.Err() == nil && !IsContentFiltered(err) {
		if _, _, fbErr := h.endpoint("primary_fallback"); fbErr == nil {
			fbReq := req
			fbReq.Model = "" // Use primary_fallback's configured model ID
			fbResp, err2 := h.chatOnce(ctx, "primary_fallback", fbReq)
			if err2 == nil {
				fbResp.FallbackUsed = true
				return fbResp, nil
			}
			return nil, fmt.Errorf("primary failed (%v); fallback failed: %w", err, err2)
		}
	}
	return resp, err
}

// ChatJSON sends a JSON-object Chat Completions request and unmarshals the response into T.
// If req.ResponseFormat is nil, it defaults to {"type": "json_object"}.
func ChatJSON[T any](ctx context.Context, h *Hub, role string, req ChatRequest) (T, error) {
	var out T
	if h == nil {
		return out, errors.New("infer: nil hub")
	}
	if req.ResponseFormat == nil {
		req.ResponseFormat = map[string]any{"type": "json_object"}
	}
	resp, err := h.Chat(ctx, role, req)
	if err != nil {
		return out, err
	}
	raw := util.ExtractJSONObject(strings.TrimSpace(resp.Content))
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return out, fmt.Errorf("infer: decode json output: %w", err)
	}
	return out, nil
}

func (h *Hub) chatOnce(ctx context.Context, role string, req ChatRequest) (*ChatResponse, error) {
	ep, cb, err := h.endpoint(role)
	if err != nil {
		return nil, err
	}
	if role == "distill" {
		if err := h.yieldForForeground(ctx); err != nil {
			return nil, err
		}
		select {
		case h.heavySem <- struct{}{}:
			defer func() { <-h.heavySem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	req.Model = cmp.Or(req.Model, ep.Model)
	req.Temperature = cmp.Or(req.Temperature, ep.Temperature)
	req.TopP = cmp.Or(req.TopP, ep.TopP)
	req.PresencePenalty = cmp.Or(req.PresencePenalty, ep.PresencePenalty)
	req.FrequencyPenalty = cmp.Or(req.FrequencyPenalty, ep.FrequencyPenalty)
	req.ReasoningEffort = cmp.Or(req.ReasoningEffort, strings.TrimSpace(ep.ReasoningEffort))
	if req.Thinking == nil {
		if tt := strings.TrimSpace(ep.ThinkingType); tt != "" {
			req.Thinking = map[string]any{"type": tt}
		}
	}

	type wireResp struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content          string     `json:"content"`
				ReasoningContent string     `json:"reasoning_content"`
				ToolCalls        []ToolCall `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens        int `json:"prompt_tokens"`
			CompletionTokens    int `json:"completion_tokens"`
			TotalTokens         int `json:"total_tokens"`
			PromptCacheHitTok   int `json:"prompt_cache_hit_tokens"`
			PromptTokensDetails struct {
				CachedTokens int `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
		} `json:"usage"`
	}

	onStatus := func(code int, body []byte) error {
		s := string(body)
		wrap := func(sentinel error) error {
			return fmt.Errorf("%w: chat %s HTTP %d: %s", sentinel, role, code, util.ClipRunes(s, 400))
		}
		if code == http.StatusBadRequest && hasContentFilterMarker(s) {
			cb.AbortProbe()
			return wrap(ErrContentFiltered)
		}
		if code != http.StatusServiceUnavailable {
			return nil
		}
		low := strings.ToLower(s)
		if util.ContainsAny(low, "exceeds available device memory", "exceeds device memory") {
			cb.AbortProbe()
			return wrap(ErrDeviceMemoryExceeded)
		}
		if util.ContainsAny(low, "service_unavailable", "insufficient unified memory", "loaded-model capacity", "resource lock is busy", "overloaded") {
			apiErr := wrap(ErrCapacityUnavailable)
			if role == "distill" {
				cb.Trip(apiErr, 3*time.Minute)
			} else {
				cb.Record(apiErr)
			}
			return apiErr
		}
		return nil
	}

	start := time.Now()
	parsed, err := doJSON[wireResp](ctx, h, ep, cb, role == "translate", "chat "+role, "/chat/completions", req, 60*time.Second, 16<<20, onStatus)
	if err != nil {
		return nil, err
	}
	if len(parsed.Choices) == 0 {
		err := errors.New("infer: empty choices in chat response")
		cb.Record(err)
		return nil, err
	}

	cb.Record(nil)
	ch := parsed.Choices[0]
	return &ChatResponse{
		Content:          ch.Message.Content,
		ReasoningContent: ch.Message.ReasoningContent,
		ToolCalls:        ch.Message.ToolCalls,
		FinishReason:     ch.FinishReason,
		ModelUsed:        req.Model,
		Usage: ChatUsage{
			PromptTokens:     parsed.Usage.PromptTokens,
			CachedTokens:     cmp.Or(parsed.Usage.PromptTokensDetails.CachedTokens, max(0, parsed.Usage.PromptCacheHitTok)),
			CompletionTokens: parsed.Usage.CompletionTokens,
			TotalTokens:      parsed.Usage.TotalTokens,
		},
		LatencyMs: time.Since(start).Milliseconds(),
	}, nil
}

func (h *Hub) yieldForForeground(ctx context.Context) error {
	for deadline := time.Now().Add(1500 * time.Millisecond); h.fgActive.Load() > 0 && time.Now().Before(deadline); {
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Embed embeds texts using POST /v1/embeddings with strict max_batch chunking (1..128)
// and a bounded LRU cache (deduplicating repeated hot sticker intents and profile facts).
func (h *Hub) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	ep, cb, err := h.endpoint("embed")
	if err != nil {
		return nil, err
	}
	keyPrefix := strings.TrimRight(ep.BaseURL, "/") + "|" + ep.Model + "\x00"
	results := make([][]float32, len(texts))
	missPos := make(map[string][]int)
	var missTexts []string

	for i, txt := range texts {
		if h.embCache != nil {
			if cached, ok := h.embCache.Get(keyPrefix + txt); ok {
				results[i] = slices.Clone(cached)
				continue
			}
		}
		if _, seen := missPos[txt]; !seen {
			missTexts = append(missTexts, txt)
		}
		missPos[txt] = append(missPos[txt], i)
	}
	if len(missTexts) == 0 {
		return results, nil
	}

	type wireResp struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	for batch := range slices.Chunk(missTexts, clampBatch(ep.MaxBatch)) {
		parsed, err := doJSON[wireResp](ctx, h, ep, cb, true, "embed", "/embeddings", map[string]any{
			"model": ep.Model, "input": batch,
		}, 15*time.Second, 32<<20, nil)
		if err != nil {
			return nil, err
		}
		chunk := make([][]float32, len(batch))
		filled := 0
		for _, d := range parsed.Data {
			if d.Index >= 0 && d.Index < len(chunk) && len(d.Embedding) > 0 {
				if chunk[d.Index] == nil {
					filled++
				}
				chunk[d.Index] = d.Embedding
			}
		}
		if filled != len(batch) {
			err := fmt.Errorf("infer: embed returned %d/%d embeddings", filled, len(batch))
			cb.Record(err)
			return nil, err
		}
		cb.Record(nil)
		for j, v := range chunk {
			txt := batch[j]
			if h.embCache != nil && len(v) > 0 && len(v) <= maxCachedEmbedFloats {
				h.embCache.Add(keyPrefix+txt, slices.Clone(v))
			}
			for pi, origIdx := range missPos[txt] {
				results[origIdx] = v
				if pi > 0 {
					results[origIdx] = slices.Clone(v)
				}
			}
		}
	}
	return results, nil
}

// Rerank scores documents against query via POST /v1/rerank, respecting max_batch <= 128.
func (h *Hub) Rerank(ctx context.Context, query string, docs []string) ([]RerankResult, error) {
	if len(docs) == 0 {
		return nil, nil
	}
	ep, cb, err := h.endpoint("rerank")
	if err != nil {
		return nil, err
	}
	type wireResp struct {
		Results []struct {
			Index          int     `json:"index"`
			RelevanceScore float64 `json:"relevance_score"`
			Score          float64 `json:"score"`
		} `json:"results"`
	}
	var all []RerankResult
	offset := 0
	for batch := range slices.Chunk(docs, clampBatch(ep.MaxBatch)) {
		parsed, err := doJSON[wireResp](ctx, h, ep, cb, true, "rerank", "/rerank", map[string]any{
			"model": ep.Model, "query": query, "documents": batch,
		}, 15*time.Second, 8<<20, nil)
		if err != nil {
			return nil, err
		}
		part := make([]RerankResult, 0, len(parsed.Results))
		needsSigmoid := false
		for _, r := range parsed.Results {
			sc := cmp.Or(r.RelevanceScore, r.Score)
			needsSigmoid = needsSigmoid || sc < 0 || sc > 1
			part = append(part, RerankResult{Index: offset + r.Index, Score: sc})
		}
		if needsSigmoid {
			for i := range part {
				part[i].Score = 1.0 / (1.0 + math.Exp(-part[i].Score))
			}
		}
		cb.Record(nil)
		all = append(all, part...)
		offset += len(batch)
	}
	return all, nil
}

// Transcribe calls OpenAI-compatible POST /v1/audio/transcriptions (multipart/form-data).
func (h *Hub) Transcribe(ctx context.Context, filename string, audioBytes []byte) (string, error) {
	return h.TranscribeWithTimeout(ctx, filename, audioBytes, 0)
}

// TranscribeWithTimeout calls OpenAI-compatible POST /v1/audio/transcriptions with an optional timeout override.
func (h *Hub) TranscribeWithTimeout(ctx context.Context, filename string, audioBytes []byte, timeoutOverride time.Duration) (string, error) {
	if len(audioBytes) == 0 {
		return "", errors.New("infer: empty audio bytes")
	}
	ep, cb, err := h.endpoint("asr")
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", cmp.Or(filename, "voice.wav"))
	if err == nil {
		_, err = fw.Write(audioBytes)
	}
	if err == nil {
		_ = mw.WriteField("model", ep.Model)
		err = mw.Close()
	}
	if err != nil {
		return "", err
	}
	if timeoutOverride <= 0 {
		timeoutOverride = max(time.Duration(ep.TimeoutSec)*time.Second, 0)
	}
	body, err := h.doPost(ctx, ep, cb, true, "asr", "/audio/transcriptions", mw.FormDataContentType(), &buf, cmp.Or(timeoutOverride, 15*time.Second), 4<<20, nil)
	if err != nil {
		return "", err
	}
	var parsed struct {
		Text string `json:"text"`
	}
	cb.Record(nil)
	if err := json.Unmarshal(body, &parsed); err != nil {
		return strings.TrimSpace(string(body)), nil // Plain-text fallback
	}
	return strings.TrimSpace(parsed.Text), nil
}

// Translate translates text into targetLang using the optional local translate model,
// falling back to the primary LLM when translate is disabled, fails, or its circuit is open.
func (h *Hub) Translate(ctx context.Context, text, targetLang string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	req := ChatRequest{
		Messages: []ChatMessage{
			{Role: "system", Content: "Translate the following content accurately into " + cmp.Or(targetLang, "Simplified Chinese") + ". Output only the translation."},
			{Role: "user", Content: text},
		},
	}
	if _, _, err := h.endpoint("translate"); err == nil {
		if resp, err := h.Chat(ctx, "translate", req); err == nil {
			return strings.TrimSpace(resp.Content), nil
		}
	}
	resp, err := h.Chat(ctx, "primary", req)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(resp.Content), nil
}

// ProbeEndpoint checks GET /models on a configured role endpoint for `fatfish check`.
func (h *Hub) ProbeEndpoint(ctx context.Context, role string) error {
	ep, _, err := h.endpoint(role)
	if err != nil {
		return err
	}
	status, _, err := h.doHTTP(ctx, ep, http.MethodGet, "/models", "", nil, 5*time.Second, 0)
	if err != nil {
		return err
	}
	if status >= 500 {
		return fmt.Errorf("HTTP %d", status)
	}
	return nil
}
