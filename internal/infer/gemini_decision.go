package infer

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
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/util"
)

const defaultDecisionModel = "gemini-decision-2"

// DecisionInputPart represents one text or inline media block in a Gemini Decisions API input array.
type DecisionInputPart struct {
	Type     string `json:"type"` // "text" | "image"
	Text     string `json:"text,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	Data     string `json:"data,omitempty"` // Base64-encoded media bytes
}

// DecisionQuestion defines a single closed-set evaluation question ("noul", "choice", or "score").
type DecisionQuestion struct {
	Type         string `json:"type"` // "noul" | "choice" | "score"
	Instructions string `json:"instructions"`
	Criteria     any    `json:"criteria,omitempty"` // map[string]string for choice/noul; []string for score
}

// DecisionRequest configures a single-pass Gemini Decisions API evaluation.
type DecisionRequest struct {
	InputText  string
	InputParts []DecisionInputPart
	Questions  map[string]DecisionQuestion
	Timeout    time.Duration
}

// DecisionAnswer holds the calibrated probability, chosen option, or weighted rubric score for one question.
type DecisionAnswer struct {
	Type          string             `json:"type"`
	Noul          float64            `json:"noul"`
	Choice        string             `json:"choice"`
	Score         float64            `json:"score"`
	Probabilities map[string]float64 `json:"probabilities"`
	Legend        map[string]string  `json:"legend"`
	Confidence    float64            `json:"confidence"`
}

// DecisionUsage tracks input token usage returned by the Gemini Decisions API (output is always 0).
type DecisionUsage struct {
	TotalTokens       int `json:"total_tokens"`
	TotalInputTokens  int `json:"total_input_tokens"`
	TotalOutputTokens int `json:"total_output_tokens"`
}

// DecisionResponse holds all evaluated answers, usage stats, and latency telemetry.
type DecisionResponse struct {
	Answers   map[string]DecisionAnswer `json:"answers"`
	Usage     DecisionUsage             `json:"usage"`
	ModelUsed string                    `json:"-"`
	LatencyMs int64                     `json:"-"`
}

// TextPart creates a text input part for DecisionRequest.InputParts.
func TextPart(text string) DecisionInputPart {
	return DecisionInputPart{Type: "text", Text: text}
}

// ImagePart creates a base64-encoded image input part for DecisionRequest.InputParts.
func ImagePart(mimeType string, raw []byte) DecisionInputPart {
	return DecisionInputPart{
		Type:     "image",
		MimeType: cmp.Or(strings.TrimSpace(mimeType), "image/jpeg"),
		Data:     base64.StdEncoding.EncodeToString(raw),
	}
}

// NoulQ creates a binary Yes/No ("noul") decision question.
func NoulQ(instructions string) DecisionQuestion {
	return DecisionQuestion{Type: "noul", Instructions: instructions}
}

// ChoiceQ creates a mutually exclusive single-select ("choice") decision question.
func ChoiceQ(instructions string, criteria map[string]string) DecisionQuestion {
	return DecisionQuestion{Type: "choice", Instructions: instructions, Criteria: criteria}
}

// ScoreQ creates an ordered rubric ("score") decision question with 0-based discrete levels.
func ScoreQ(instructions string, criteria []string) DecisionQuestion {
	return DecisionQuestion{Type: "score", Instructions: instructions, Criteria: criteria}
}

// Noul returns P(yes), confidence, and presence for a "noul" answer.
func (r *DecisionResponse) Noul(key string) (prob, conf float64, ok bool) {
	if r == nil {
		return 0, 0, false
	}
	ans, exists := r.Answers[key]
	if !exists {
		return 0, 0, false
	}
	return ans.Noul, ans.Confidence, true
}

// Choice returns winning option key, full option probability map, confidence, and presence.
func (r *DecisionResponse) Choice(key string) (choice string, probs map[string]float64, conf float64, ok bool) {
	if r == nil {
		return "", nil, 0, false
	}
	ans, exists := r.Answers[key]
	if !exists {
		return "", nil, 0, false
	}
	return ans.Choice, ans.Probabilities, ans.Confidence, true
}

// ChoiceProb returns the calibrated probability of a specific choice option (0 if absent).
func (r *DecisionResponse) ChoiceProb(key, option string) float64 {
	if r == nil {
		return 0
	}
	if ans, ok := r.Answers[key]; ok {
		return ans.Probabilities[option]
	}
	return 0
}

// Score returns the continuous probability-weighted score, level probabilities, confidence, and presence.
func (r *DecisionResponse) Score(key string) (score float64, probs map[string]float64, conf float64, ok bool) {
	if r == nil {
		return 0, nil, 0, false
	}
	ans, exists := r.Answers[key]
	if !exists {
		return 0, nil, 0, false
	}
	return ans.Score, ans.Probabilities, ans.Confidence, true
}

// HasDecision reports whether models.decision is enabled and configured.
func (h *Hub) HasDecision() bool {
	if h == nil {
		return false
	}
	_, _, err := h.endpoint("decision")
	return err == nil
}

// CanDecide reports whether models.decision is configured and its circuit breaker is closed/half-open.
func (h *Hub) CanDecide() bool {
	return h.HasDecision() && !h.IsCircuitOpen("decision")
}

// Decide evaluates 1..1000 closed-set questions over a shared text/multimodal input via POST /v1beta/decisions.
func (h *Hub) Decide(ctx context.Context, req DecisionRequest) (*DecisionResponse, error) {
	if len(req.Questions) == 0 {
		return nil, errors.New("infer: decision requires at least one question")
	}
	if len(req.InputParts) == 0 && strings.TrimSpace(req.InputText) == "" {
		return nil, errors.New("infer: decision input is required")
	}
	ep, cb, err := h.endpoint("decision")
	if err != nil {
		return nil, err
	}
	if cb != nil {
		if err := cb.Allow(); err != nil {
			return nil, err
		}
	}
	hc, err := h.httpClientFor(ep.ProxyURL)
	if err != nil {
		if cb != nil {
			cb.AbortProbe()
		}
		return nil, err
	}

	modelName := cmp.Or(strings.TrimSpace(ep.Model), defaultDecisionModel)
	var inputPayload any = req.InputText
	if len(req.InputParts) > 0 {
		inputPayload = req.InputParts
	}
	body := map[string]any{
		"model":     modelName,
		"input":     inputPayload,
		"questions": req.Questions,
	}
	payload, err := json.Marshal(body)
	if err != nil {
		if cb != nil {
			cb.AbortProbe()
		}
		return nil, err
	}

	timeout := cmp.Or(max(req.Timeout, 0), endpointTimeout(ep, 5*time.Second))
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	fullURL := geminiNativeBaseURL(ep.BaseURL) + "/decisions"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, fullURL, bytes.NewReader(payload))
	if err != nil {
		if cb != nil {
			cb.AbortProbe()
		}
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if ep.APIKey != "" {
		httpReq.Header.Set("x-goog-api-key", ep.APIKey)
	}

	start := time.Now()
	resp, err := hc.Do(httpReq)
	if err != nil {
		if cb != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				cb.AbortProbe()
			} else {
				cb.Record(err)
			}
		}
		return nil, fmt.Errorf("infer: decision: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		if cb != nil {
			cb.Record(err)
		}
		return nil, fmt.Errorf("infer: decision read: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := fmt.Errorf("infer: decision HTTP %d: %s", resp.StatusCode, util.ClipRunes(string(raw), 320))
		if cb != nil {
			if resp.StatusCode == http.StatusBadRequest {
				cb.AbortProbe()
			} else {
				cb.Record(apiErr)
			}
		}
		return nil, apiErr
	}

	var out DecisionResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		if cb != nil {
			cb.Record(err)
		}
		return nil, fmt.Errorf("infer: decode decision response: %w", err)
	}
	if len(out.Answers) == 0 {
		emptyErr := errors.New("infer: decision returned no answers")
		if cb != nil {
			cb.Record(emptyErr)
		}
		return nil, emptyErr
	}
	if cb != nil {
		cb.Record(nil)
	}
	out.ModelUsed = modelName
	out.LatencyMs = time.Since(start).Milliseconds()
	return &out, nil
}

// rerankWithDecision scores <=32 candidate documents against query in one Decisions API pass
// as a cloud resilience fallback when the local reranker is unavailable or circuit-open.
func (h *Hub) rerankWithDecision(ctx context.Context, query string, docs []string) ([]RerankResult, error) {
	if len(docs) == 0 || len(docs) > 32 {
		return nil, errors.New("infer: decision rerank requires 1..32 docs")
	}
	var b strings.Builder
	b.WriteString("Query: ")
	b.WriteString(util.ClipRunes(strings.TrimSpace(query), 300))
	b.WriteString("\n\nCandidates:\n")
	qs := make(map[string]DecisionQuestion, len(docs))
	rubric := []string{
		"Irrelevant or unrelated to the query.",
		"Weakly or tangentially related.",
		"Moderately relevant with partial useful match.",
		"Highly relevant and directly answers or matches the query.",
	}
	for i, doc := range docs {
		idx := strconv.Itoa(i)
		fmt.Fprintf(&b, "[%s] %s\n", idx, util.ClipRunes(strings.TrimSpace(doc), 500))
		qs["d"+idx] = ScoreQ("Rate how relevant candidate ["+idx+"] is to the Query.", rubric)
	}
	resp, err := h.Decide(ctx, DecisionRequest{
		InputText: b.String(),
		Questions: qs,
		Timeout:   6 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	out := make([]RerankResult, 0, len(docs))
	for i := range docs {
		if sc, _, _, ok := resp.Score("d" + strconv.Itoa(i)); ok {
			out = append(out, RerankResult{Index: i, Score: min(max(sc/3.0, 0), 1)})
		}
	}
	return out, nil
}
