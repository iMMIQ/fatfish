package infer

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
)

// APIError represents an upstream inference API error (including mid-stream SSE error chunks).
type APIError struct {
	Label      string
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("infer: %s HTTP %d: %s", e.Label, e.StatusCode, e.Body)
}

func sseErrorStatusCode(errRaw []byte, fullData string) int {
	if hasContentFilterMarker(fullData) {
		return http.StatusBadRequest
	}
	var obj struct {
		Code   any    `json:"code"`
		Status string `json:"status"`
	}
	if json.Unmarshal(errRaw, &obj) == nil {
		switch v := obj.Code.(type) {
		case float64:
			if c := int(v); c >= 400 && c <= 599 {
				return c
			}
		case string:
			if c, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && c >= 400 && c <= 599 {
				return c
			}
		}
		switch strings.ToUpper(strings.TrimSpace(obj.Status)) {
		case "INVALID_ARGUMENT":
			return http.StatusBadRequest
		case "NOT_FOUND":
			return http.StatusNotFound
		case "RESOURCE_EXHAUSTED":
			return http.StatusTooManyRequests
		case "UNAVAILABLE":
			return http.StatusServiceUnavailable
		}
	}
	low := strings.ToLower(fullData)
	if strings.Contains(low, "exceeds available device memory") || strings.Contains(low, "exceeds device memory") ||
		strings.Contains(low, "service_unavailable") || strings.Contains(low, "insufficient unified memory") ||
		strings.Contains(low, "loaded-model capacity") || strings.Contains(low, "resource lock is busy") ||
		strings.Contains(low, "overloaded") {
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

type wireChatRequest struct {
	Model              string         `json:"model"`
	Messages           []ChatMessage  `json:"messages"`
	Tools              any            `json:"tools,omitempty"`
	ToolChoice         any            `json:"tool_choice,omitempty"`
	Temperature        *float64       `json:"temperature,omitempty"`
	TopP               *float64       `json:"top_p,omitempty"`
	PresencePenalty    *float64       `json:"presence_penalty,omitempty"`
	FrequencyPenalty   *float64       `json:"frequency_penalty,omitempty"`
	MaxTokens          int            `json:"max_tokens,omitempty"`
	ReasoningEffort    string         `json:"reasoning_effort,omitempty"`
	Thinking           map[string]any `json:"thinking,omitempty"`
	ExtraBody          map[string]any `json:"extra_body,omitempty"`
	ResponseFormat     map[string]any `json:"response_format,omitempty"`
	ChatTemplateKwargs map[string]any `json:"chat_template_kwargs,omitempty"`
	Stream             bool           `json:"stream,omitempty"`
	StreamOptions      map[string]any `json:"stream_options,omitempty"`
}

func marshalChatRequest(req ChatRequest, streaming bool) ([]byte, error) {
	w := wireChatRequest{
		Model:              req.Model,
		Messages:           req.Messages,
		ToolChoice:         req.ToolChoice,
		Temperature:        req.Temperature,
		TopP:               req.TopP,
		PresencePenalty:    req.PresencePenalty,
		FrequencyPenalty:   req.FrequencyPenalty,
		MaxTokens:          req.MaxTokens,
		ReasoningEffort:    req.ReasoningEffort,
		Thinking:           req.Thinking,
		ExtraBody:          req.ExtraBody,
		ResponseFormat:     req.ResponseFormat,
		ChatTemplateKwargs: req.ChatTemplateKwargs,
	}
	if len(req.PreencodedTools) > 0 {
		trimmed := bytes.TrimSpace(req.PreencodedTools)
		if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) && !bytes.Equal(trimmed, []byte("[]")) {
			w.Tools = json.RawMessage(trimmed)
		}
	} else if len(req.Tools) > 0 {
		w.Tools = req.Tools
	}
	if streaming {
		w.Stream = true
		if req.StreamOptions != nil {
			w.StreamOptions = req.StreamOptions
		} else {
			w.StreamOptions = map[string]any{"include_usage": true}
		}
	}
	return json.Marshal(w)
}

func requestHasImageContent(msgs []ChatMessage) bool {
	for _, m := range msgs {
		if len(m.PreencodedJSON) > 0 && bytes.Contains(m.PreencodedJSON, []byte(`"image_url"`)) {
			return true
		}
		if parts, ok := m.Content.([]ContentPart); ok {
			for _, p := range parts {
				if p.Type == "image_url" || p.ImageURL != nil {
					return true
				}
			}
		}
	}
	return false
}

func (h *Hub) doChatStream(
	ctx context.Context,
	ep config.ModelEndpointConfig,
	cb *CircuitBreaker,
	fg bool,
	label string,
	req ChatRequest,
	timeout time.Duration,
	onStatus func(int, []byte) error,
) (wireChatResp, error) {
	var out wireChatResp
	payload, err := marshalChatRequest(req, true)
	if err != nil {
		return out, err
	}
	if cb != nil {
		if err := cb.Allow(); err != nil {
			return out, err
		}
	}
	hc, err := h.httpClientFor(ep.ProxyURL)
	if err != nil {
		if cb != nil {
			cb.AbortProbe()
		}
		return out, err
	}
	if fg {
		h.fgActive.Add(1)
		defer h.fgActive.Add(-1)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// TTFT + idle-chunk watchdog cuts silent upstream hangs while avoiding false-positive kills on
	// cold-cache or multimodal turns (e.g. 12-18k prompt + images often take 12-20s to first token).
	ttftBudget := req.TTFTTimeout
	if ttftBudget <= 0 {
		hasImg := requestHasImageContent(req.Messages)
		if timeout <= 45*time.Second {
			ttftBudget = min(timeout, 22*time.Second)
			if hasImg {
				ttftBudget = min(timeout, 28*time.Second)
			}
		} else {
			ttftBudget = min(timeout, 32*time.Second)
		}
	}
	idleBudget := req.IdleTimeout
	if idleBudget <= 0 {
		eff := strings.ToLower(strings.TrimSpace(req.ReasoningEffort))
		if eff == "medium" || eff == "high" || eff == "xhigh" {
			idleBudget = min(timeout, 25*time.Second)
		} else {
			idleBudget = min(timeout, 12*time.Second)
		}
	}

	var (
		watchdogMu   sync.Mutex
		watchdog     *time.Timer
		watchdogKind atomic.Int32 // 1 = ttft, 2 = idle
		phase        atomic.Int32 // 1 = waiting first token, 2 = streaming
	)
	phase.Store(1)
	watchdog = time.AfterFunc(ttftBudget, func() {
		watchdogKind.CompareAndSwap(0, phase.Load())
		cancel()
	})
	resetWatchdog := func(d time.Duration, nextPhase int32) {
		phase.Store(nextPhase)
		watchdogMu.Lock()
		if watchdog != nil {
			watchdog.Reset(d)
		}
		watchdogMu.Unlock()
	}
	stopWatchdog := func() {
		watchdogMu.Lock()
		if watchdog != nil {
			watchdog.Stop()
			watchdog = nil
		}
		watchdogMu.Unlock()
	}
	defer stopWatchdog()

	var resp *http.Response
	for attempt := range 2 {
		httpReq, reqErr := http.NewRequestWithContext(reqCtx, http.MethodPost, strings.TrimRight(ep.BaseURL, "/")+"/chat/completions", bytes.NewReader(payload))
		if reqErr != nil {
			if cb != nil {
				cb.AbortProbe()
			}
			return out, reqErr
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Accept", "text/event-stream, application/json")
		if ep.APIKey != "" {
			httpReq.Header.Set("Authorization", "Bearer "+ep.APIKey)
		}
		resp, err = hc.Do(httpReq)
		if err == nil || attempt == 1 || ctx.Err() != nil || watchdogKind.Load() != 0 || !isRetryableIdleConnErr(err) {
			break
		}
	}
	// Drop references to the marshaled multimodal request body immediately after headers/error return.
	payload = nil
	if err != nil {
		err = redactSecretError(err, ep.APIKey)
		stopWatchdog()
		if kind := watchdogKind.Load(); kind == 1 {
			err = fmt.Errorf("ttft timeout after %s: %w", ttftBudget, err)
		} else if kind == 2 {
			err = fmt.Errorf("stream idle timeout after %s: %w", idleBudget, err)
		}
		if cb != nil {
			if ctx.Err() != nil {
				cb.AbortProbe()
			} else {
				cb.Record(err)
			}
		}
		return out, fmt.Errorf("infer: %s: %w", label, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		stopWatchdog()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		if onStatus != nil {
			if customErr := onStatus(resp.StatusCode, body); customErr != nil {
				return out, customErr
			}
		}
		apiErr := fmt.Errorf("infer: %s HTTP %d: %s", label, resp.StatusCode, redactBody(body, ep.APIKey, 400))
		if cb != nil {
			if resp.StatusCode == http.StatusBadRequest {
				cb.AbortProbe()
			} else {
				cb.Record(apiErr)
			}
		}
		return out, apiErr
	}

	// Graceful fallback if upstream ignores stream=true and returns a standard JSON completion response.
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if !strings.Contains(ct, "text/event-stream") {
		stopWatchdog()
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		if rerr != nil {
			if cb != nil {
				if ctx.Err() != nil {
					cb.AbortProbe()
				} else {
					cb.Record(rerr)
				}
			}
			return out, fmt.Errorf("infer: %s read: %w", label, rerr)
		}
		if uerr := json.Unmarshal(body, &out); uerr != nil {
			if cb != nil {
				cb.Record(uerr)
			}
			return out, fmt.Errorf("infer: decode %s response: %w", label, uerr)
		}
		if req.OnTextDelta != nil && len(out.Choices) > 0 && len(out.Choices[0].Message.ToolCalls) == 0 && out.Choices[0].Message.Content != "" {
			req.OnTextDelta(out.Choices[0].Message.Content)
		}
		return out, nil
	}

	// Headers arrived; switch watchdog to idle-chunk budget (keeping remaining TTFT if first token hasn't arrived yet).
	type wireStreamChunk struct {
		Error   json.RawMessage `json:"error"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Delta        struct {
				Content          string          `json:"content"`
				ReasoningContent string          `json:"reasoning_content"`
				ExtraContent     json.RawMessage `json:"extra_content"`
				ToolCalls        []struct {
					Index        *int            `json:"index"`
					ID           string          `json:"id"`
					Type         string          `json:"type"`
					ExtraContent json.RawMessage `json:"extra_content"`
					Function     struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
		Usage *wireChatUsage `json:"usage"`
	}

	type accToolCall struct {
		id, typ, name string
		args          strings.Builder
		extraContent  json.RawMessage
	}

	var (
		contentBuf   strings.Builder
		reasoningBuf strings.Builder
		extraContent json.RawMessage
		toolCalls    []accToolCall
		finishReason string
		usage        wireChatUsage
		sawChoice    bool
		gotFirstData bool
	)

	sc := bufio.NewScanner(io.LimitReader(resp.Body, 16<<20))
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)

	for sc.Scan() {
		line := strings.TrimRight(sc.Text(), "\r")
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, ":") {
			// SSE keepalive comment refreshes idle timer once streaming has started.
			if gotFirstData {
				resetWatchdog(idleBudget, 2)
			}
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(line[len("data:"):])
		if data == "" {
			continue
		}
		if data == "[DONE]" {
			break
		}

		var chunk wireStreamChunk
		if uerr := json.Unmarshal([]byte(data), &chunk); uerr != nil {
			continue
		}
		if errRaw := bytes.TrimSpace(chunk.Error); len(errRaw) > 0 && !bytes.Equal(errRaw, []byte("null")) {
			stopWatchdog()
			rawBytes := []byte(data)
			statusCode := sseErrorStatusCode(errRaw, data)
			if onStatus != nil {
				if customErr := onStatus(statusCode, rawBytes); customErr != nil {
					return wireChatResp{}, customErr
				}
			}
			apiErr := &APIError{
				Label:      label,
				StatusCode: statusCode,
				Body:       redactBody(rawBytes, ep.APIKey, 400),
			}
			if cb != nil {
				if statusCode == http.StatusBadRequest {
					cb.AbortProbe()
				} else {
					cb.Record(apiErr)
				}
			}
			return wireChatResp{}, apiErr
		}
		if chunk.Usage != nil && (chunk.Usage.PromptTokens > 0 || chunk.Usage.CompletionTokens > 0 || chunk.Usage.TotalTokens > 0 || chunk.Usage.PromptTokensDetails.CachedTokens > 0 || chunk.Usage.PromptCacheHitTok > 0) {
			usage = *chunk.Usage
		}
		if len(chunk.Choices) == 0 {
			if gotFirstData {
				resetWatchdog(idleBudget, 2)
			}
			continue
		}
		sawChoice = true
		c0 := chunk.Choices[0]
		if c0.FinishReason != "" {
			finishReason = c0.FinishReason
		}
		d := c0.Delta
		// Only transition from TTFT watchdog to shorter idle watchdog once real output/reasoning/tool tokens begin,
		// so empty role-only opening SSE frames don't cut short medium/high thinking turns.
		if d.Content != "" || d.ReasoningContent != "" || len(d.ToolCalls) > 0 || c0.FinishReason != "" {
			gotFirstData = true
			resetWatchdog(idleBudget, 2)
		} else if gotFirstData {
			resetWatchdog(idleBudget, 2)
		}
		if d.ReasoningContent != "" {
			reasoningBuf.WriteString(d.ReasoningContent)
		}
		if len(d.ExtraContent) > 0 && !bytes.Equal(bytes.TrimSpace(d.ExtraContent), []byte("null")) {
			extraContent = slices.Clone(d.ExtraContent)
		}
		if len(d.ToolCalls) > 0 {
			for _, tc := range d.ToolCalls {
				idx := -1
				if tc.Index != nil && *tc.Index >= 0 {
					idx = *tc.Index
				} else if tc.ID != "" {
					for i := range toolCalls {
						if toolCalls[i].id == tc.ID {
							idx = i
							break
						}
					}
					if idx < 0 {
						idx = len(toolCalls)
					}
				} else if len(toolCalls) > 0 {
					idx = len(toolCalls) - 1
				} else {
					idx = 0
				}
				for len(toolCalls) <= idx {
					toolCalls = append(toolCalls, accToolCall{typ: "function"})
				}
				slot := &toolCalls[idx]
				if tc.ID != "" {
					slot.id = tc.ID
				}
				if tc.Type != "" {
					slot.typ = tc.Type
				}
				if tc.Function.Name != "" {
					slot.name += tc.Function.Name
				}
				if tc.Function.Arguments != "" {
					slot.args.WriteString(tc.Function.Arguments)
				}
				if len(tc.ExtraContent) > 0 && !bytes.Equal(bytes.TrimSpace(tc.ExtraContent), []byte("null")) {
					slot.extraContent = slices.Clone(tc.ExtraContent)
				}
			}
		}
		if d.Content != "" {
			contentBuf.WriteString(d.Content)
			if req.OnTextDelta != nil && len(toolCalls) == 0 {
				req.OnTextDelta(d.Content)
			}
		}
	}
	stopWatchdog()

	if serr := sc.Err(); serr != nil {
		if kind := watchdogKind.Load(); kind == 1 {
			serr = fmt.Errorf("ttft timeout after %s: %w", ttftBudget, serr)
		} else if kind == 2 {
			serr = fmt.Errorf("stream idle timeout after %s: %w", idleBudget, serr)
		}
		if cb != nil {
			if ctx.Err() != nil {
				cb.AbortProbe()
			} else {
				cb.Record(serr)
			}
		}
		return out, fmt.Errorf("infer: %s stream: %w", label, serr)
	}
	if kind := watchdogKind.Load(); kind != 0 {
		werr := errors.New("stream watchdog timeout")
		if kind == 1 {
			werr = fmt.Errorf("ttft timeout after %s", ttftBudget)
		} else {
			werr = fmt.Errorf("stream idle timeout after %s", idleBudget)
		}
		if cb != nil {
			if ctx.Err() != nil {
				cb.AbortProbe()
			} else {
				cb.Record(werr)
			}
		}
		return out, fmt.Errorf("infer: %s: %w", label, werr)
	}
	if !sawChoice && contentBuf.Len() == 0 && len(toolCalls) == 0 {
		return out, nil // let caller record empty choices error uniformly
	}

	var finalTools []ToolCall
	if len(toolCalls) > 0 {
		finalTools = make([]ToolCall, len(toolCalls))
		for i := range toolCalls {
			finalTools[i] = ToolCall{
				ID:           toolCalls[i].id,
				Type:         cmp.Or(toolCalls[i].typ, "function"),
				ExtraContent: toolCalls[i].extraContent,
				Function: ToolCallFunction{
					Name:      toolCalls[i].name,
					Arguments: toolCalls[i].args.String(),
				},
			}
		}
	}
	out.Usage = usage
	out.Choices = make([]struct {
		FinishReason string `json:"finish_reason"`
		Message      struct {
			Content          string          `json:"content"`
			ReasoningContent string          `json:"reasoning_content"`
			ExtraContent     json.RawMessage `json:"extra_content"`
			ToolCalls        []ToolCall      `json:"tool_calls"`
		} `json:"message"`
	}, 1)
	out.Choices[0].FinishReason = finishReason
	out.Choices[0].Message.Content = contentBuf.String()
	out.Choices[0].Message.ReasoningContent = reasoningBuf.String()
	out.Choices[0].Message.ExtraContent = extraContent
	out.Choices[0].Message.ToolCalls = finalTools
	return out, nil
}
