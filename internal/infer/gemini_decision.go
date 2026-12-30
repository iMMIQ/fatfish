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
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/util"
)

const defaultDecisionModel = "gemini-decision-2"

// DecisionInputPart represents one text or inline media block in a Decisions API input array.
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

// DecisionRequest configures a single-pass Decisions API evaluation.
type DecisionRequest struct {
	InputText       string
	InputParts      []DecisionInputPart
	Questions       map[string]DecisionQuestion
	Timeout         time.Duration
	FallbackTimeout time.Duration
	PreferLocal     bool // When true, try healthy local systemone decision_fallback before remote decision.
	Background      bool // When true, do not count toward foreground GPU contention.
	skipHost        string
}

// DecisionStats exposes lock-free observability counters for Decisions API traffic.
type DecisionStats struct {
	Calls        int64
	Fallbacks    int64
	Errors       int64
	AvgLatencyMs int64
}

// DecisionStats returns a point-in-time snapshot of Decisions API metrics.
func (h *Hub) DecisionStats() DecisionStats {
	if h == nil {
		return DecisionStats{}
	}
	calls := h.decisionCalls.Load()
	errs := h.decisionErrs.Load()
	okCalls := max(calls-errs, 0)
	var avg int64
	if okCalls > 0 {
		avg = h.decisionLatMs.Load() / okCalls
	}
	return DecisionStats{
		Calls:        calls,
		Fallbacks:    h.decisionFBs.Load(),
		Errors:       errs,
		AvgLatencyMs: avg,
	}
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

// DecisionUsage tracks input token usage returned by Gemini Decisions or System One (output is always 0).
type DecisionUsage struct {
	TotalTokens       int `json:"total_tokens"`
	TotalInputTokens  int `json:"total_input_tokens"`
	TotalOutputTokens int `json:"total_output_tokens"`
	InputTokens       int `json:"input_tokens,omitempty"`
	OutputTokens      int `json:"output_tokens,omitempty"`
}

// DecisionResponse holds all evaluated answers, usage stats, and latency telemetry.
type DecisionResponse struct {
	Answers      map[string]DecisionAnswer `json:"answers"`
	Usage        DecisionUsage             `json:"usage"`
	ModelUsed    string                    `json:"-"`
	FallbackUsed bool                      `json:"-"`
	LatencyMs    int64                     `json:"-"`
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

// HasDecisionPrimary reports whether models.decision is enabled and configured.
func (h *Hub) HasDecisionPrimary() bool {
	if h == nil {
		return false
	}
	_, _, err := h.endpoint("decision")
	return err == nil
}

// HasDecisionFallback reports whether models.decision_fallback is enabled and configured.
func (h *Hub) HasDecisionFallback() bool {
	if h == nil {
		return false
	}
	_, _, err := h.endpoint("decision_fallback")
	return err == nil
}

// HasDecision reports whether either models.decision or models.decision_fallback is configured.
func (h *Hub) HasDecision() bool {
	return h.HasDecisionPrimary() || h.HasDecisionFallback()
}

// CanDecide reports whether at least one decision endpoint is configured and not circuit-open.
func (h *Hub) CanDecide() bool {
	return h.canDecideExcludingHost("")
}

func (h *Hub) canDecideExcludingHost(skipHost string) bool {
	if h == nil {
		return false
	}
	for _, role := range []string{"decision", "decision_fallback"} {
		ep, _, err := h.endpoint(role)
		if err != nil || h.IsCircuitOpen(role) {
			continue
		}
		if skipHost != "" && decisionProtocol(ep) == "systemone" && endpointHost(ep.BaseURL) == skipHost {
			continue
		}
		return true
	}
	return false
}

func endpointHost(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Host)
}

func decisionProtocol(ep config.ModelEndpointConfig) string {
	switch strings.ToLower(strings.TrimSpace(ep.Protocol)) {
	case "systemone":
		return "systemone"
	case "gemini":
		return "gemini"
	}
	u := strings.ToLower(strings.TrimSpace(ep.BaseURL))
	if isGeminiOpenAICompat(ep.BaseURL, ep.Model) || strings.Contains(u, "/v1beta") {
		return "gemini"
	}
	return "systemone"
}

func systemOneEndpointURL(baseURL string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if strings.HasSuffix(strings.ToLower(trimmed), "/systemone") {
		return trimmed
	}
	return trimmed + "/systemone"
}

// Decide evaluates 1..1000 closed-set questions over a shared text/multimodal input.
// When primary models.decision fails or is circuit-open, it transparently fails over to models.decision_fallback.
// When req.PreferLocal is true and a healthy local systemone fallback is configured, it runs local-first and falls back to primary.
func (h *Hub) Decide(ctx context.Context, req DecisionRequest) (*DecisionResponse, error) {
	if len(req.Questions) == 0 {
		return nil, errors.New("infer: decision requires at least one question")
	}
	if len(req.InputParts) == 0 && strings.TrimSpace(req.InputText) == "" {
		return nil, errors.New("infer: decision input is required")
	}
	h.decisionCalls.Add(1)

	roles := [2]string{"decision", "decision_fallback"}
	if req.PreferLocal {
		if ep, _, err := h.endpoint("decision_fallback"); err == nil &&
			!h.IsCircuitOpen("decision_fallback") &&
			decisionProtocol(ep) == "systemone" &&
			(req.skipHost == "" || endpointHost(ep.BaseURL) != req.skipHost) {
			roles = [2]string{"decision_fallback", "decision"}
		}
	}

	var firstErr error
	triedFirst := false
	for i, role := range roles {
		if i > 0 && ctx.Err() != nil {
			break
		}
		ep, _, err := h.endpoint(role)
		if err != nil {
			continue
		}
		if req.skipHost != "" && decisionProtocol(ep) == "systemone" && endpointHost(ep.BaseURL) == req.skipHost {
			continue
		}
		resp, callErr := h.decideOnce(ctx, role, req)
		if callErr == nil {
			resp.FallbackUsed = triedFirst
			if triedFirst {
				h.decisionFBs.Add(1)
				h.logger().Warn("decision primary failed, served by fallback",
					"primary_role", roles[0], "fallback_role", role, "fallback_model", resp.ModelUsed,
					"primary_err", util.ClipRunes(firstErr.Error(), 220), "fallback_latency_ms", resp.LatencyMs)
			}
			h.decisionLatMs.Add(resp.LatencyMs)
			return resp, nil
		}
		if !triedFirst {
			triedFirst = true
			firstErr = callErr
		} else {
			h.decisionErrs.Add(1)
			return nil, fmt.Errorf("infer: decision %s failed (%v); %s failed: %w", roles[0], firstErr, role, callErr)
		}
	}

	h.decisionErrs.Add(1)
	if firstErr != nil {
		return nil, firstErr
	}
	return nil, errors.New("infer: no decision endpoint available")
}

func (h *Hub) decideOnce(ctx context.Context, role string, req DecisionRequest) (*DecisionResponse, error) {
	ep, cb, err := h.endpoint(role)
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

	proto := decisionProtocol(ep)
	modelName := strings.TrimSpace(ep.Model)
	if proto == "gemini" {
		modelName = cmp.Or(modelName, defaultDecisionModel)
	}

	var payload []byte
	var fullURL string
	if proto == "systemone" {
		stateText := req.InputText
		var images []string
		if len(req.InputParts) > 0 {
			var texts []string
			for _, p := range req.InputParts {
				switch p.Type {
				case "text":
					if t := strings.TrimSpace(p.Text); t != "" {
						texts = append(texts, t)
					}
				case "image":
					if p.Data != "" {
						mime := cmp.Or(strings.TrimSpace(p.MimeType), "image/jpeg")
						images = append(images, "data:"+mime+";base64,"+p.Data)
					}
				}
			}
			if len(texts) > 0 {
				stateText = strings.Join(texts, "\n")
			}
		}
		body := map[string]any{
			"state":     stateText,
			"questions": req.Questions,
		}
		if modelName != "" {
			body["model"] = modelName
		}
		if len(images) > 0 {
			body["images"] = images
		}
		payload, err = json.Marshal(body)
		fullURL = systemOneEndpointURL(ep.BaseURL)
	} else {
		var inputPayload any = req.InputText
		if len(req.InputParts) > 0 {
			inputPayload = req.InputParts
		}
		body := map[string]any{
			"model":     modelName,
			"input":     inputPayload,
			"questions": req.Questions,
		}
		payload, err = json.Marshal(body)
		fullURL = geminiNativeBaseURL(ep.BaseURL) + "/decisions"
	}
	if err != nil {
		if cb != nil {
			cb.AbortProbe()
		}
		return nil, err
	}

	var timeout time.Duration
	if role == "decision_fallback" {
		timeout = cmp.Or(max(req.FallbackTimeout, 0), endpointTimeout(ep, 10*time.Second))
	} else {
		timeout = cmp.Or(max(req.Timeout, 0), endpointTimeout(ep, 5*time.Second))
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, fullURL, bytes.NewReader(payload))
	if err != nil {
		if cb != nil {
			cb.AbortProbe()
		}
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if ep.APIKey != "" {
		if proto == "systemone" {
			httpReq.Header.Set("Authorization", "Bearer "+ep.APIKey)
		} else {
			httpReq.Header.Set("x-goog-api-key", ep.APIKey)
		}
	}

	// Mark local System One foreground calls so background distill yields the local GPU.
	if !req.Background && (proto == "systemone" || role == "decision_fallback") {
		h.fgActive.Add(1)
		defer h.fgActive.Add(-1)
	}

	start := time.Now()
	recordDecisionErr := func(callErr error) {
		if callErr == nil || errors.Is(callErr, context.Canceled) || errors.Is(callErr, ErrCircuitOpen) {
			return
		}
		lat := time.Since(start).Milliseconds()
		h.emitUsage(UsageEvent{
			Provider: InferProviderFromURL(ep.BaseURL), Role: role, ModelID: modelName, SKU: "decision",
			LatencyMs: lat, IsError: true,
		})
		h.emitError(role, modelName, callErr, false, lat)
	}
	resp, err := hc.Do(httpReq)
	if err != nil {
		err = redactSecretError(err, ep.APIKey)
		if cb != nil {
			if ctx.Err() != nil {
				cb.AbortProbe()
			} else {
				cb.Record(err)
			}
		}
		callErr := fmt.Errorf("infer: %s: %w", role, err)
		recordDecisionErr(callErr)
		return nil, callErr
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		if cb != nil {
			cb.Record(err)
		}
		callErr := fmt.Errorf("infer: %s read: %w", role, err)
		recordDecisionErr(callErr)
		return nil, callErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bodyText := redactBody(raw, ep.APIKey, 320)
		apiErr := fmt.Errorf("infer: %s HTTP %d: %s", role, resp.StatusCode, bodyText)
		missingLocalModel := false
		if resp.StatusCode == http.StatusServiceUnavailable {
			low := strings.ToLower(bodyText)
			missingLocalModel = strings.Contains(low, "no such file or directory")
			if missingLocalModel || util.ContainsAny(low, "service_unavailable", "insufficient unified memory", "loaded-model capacity", "resource lock is busy", "overloaded") {
				apiErr = fmt.Errorf("%w: %v", ErrCapacityUnavailable, apiErr)
			}
		}
		if cb != nil {
			switch {
			case resp.StatusCode == http.StatusBadRequest:
				cb.AbortProbe()
			case missingLocalModel:
				cb.Trip(apiErr, 60*time.Second)
			default:
				cb.Record(apiErr)
			}
		}
		recordDecisionErr(apiErr)
		return nil, apiErr
	}

	var out DecisionResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		if cb != nil {
			cb.Record(err)
		}
		callErr := fmt.Errorf("infer: decode %s response: %w", role, err)
		recordDecisionErr(callErr)
		return nil, callErr
	}
	if len(out.Answers) == 0 {
		emptyErr := fmt.Errorf("infer: %s returned no answers", role)
		if cb != nil {
			cb.Record(emptyErr)
		}
		recordDecisionErr(emptyErr)
		return nil, emptyErr
	}
	normalizeDecisionResponse(&out)
	if cb != nil {
		cb.Record(nil)
	}
	out.ModelUsed = modelName
	out.LatencyMs = time.Since(start).Milliseconds()
	h.emitUsage(UsageEvent{
		Provider: InferProviderFromURL(ep.BaseURL), Role: role, ModelID: modelName, SKU: "decision",
		PromptTokens: int64(out.Usage.TotalInputTokens), CompletionTokens: int64(out.Usage.TotalOutputTokens),
		LatencyMs: out.LatencyMs,
	})
	return &out, nil
}

func normalizeDecisionResponse(out *DecisionResponse) {
	if out.Usage.TotalInputTokens == 0 && out.Usage.InputTokens > 0 {
		out.Usage.TotalInputTokens = out.Usage.InputTokens
	}
	if out.Usage.TotalOutputTokens == 0 && out.Usage.OutputTokens > 0 {
		out.Usage.TotalOutputTokens = out.Usage.OutputTokens
	}
	if out.Usage.TotalTokens == 0 && out.Usage.TotalInputTokens > 0 {
		out.Usage.TotalTokens = out.Usage.TotalInputTokens + out.Usage.TotalOutputTokens
	}
	for k, ans := range out.Answers {
		if ans.Type == "noul" && ans.Confidence == 0 {
			ans.Confidence = max(ans.Noul, 1-ans.Noul)
			out.Answers[k] = ans
		}
	}
}

// rerankViaDecisionRole scores candidate documents against query on a specific decision/rerank role.
// For local System One endpoints, it runs bounded-concurrency (4x) per-document ScoreQ calls so
// every candidate receives an independent [0,1]-calibrated relevance score without single-choice
// softmax collapse (which crushes ranks #2..#K). For Gemini Decisions API endpoints, it uses
// parallel per-doc 0..3 ScoreQ questions in one cloud pass.
func (h *Hub) rerankViaDecisionRole(ctx context.Context, role string, ep config.ModelEndpointConfig, query string, docs []string) ([]RerankResult, error) {
	if len(docs) == 0 {
		return nil, nil
	}
	batchSize := min(clampBatch(ep.MaxBatch), 32)
	proto := decisionProtocol(ep)
	all := make([]RerankResult, 0, len(docs))
	for offset := 0; offset < len(docs); offset += batchSize {
		end := min(offset+batchSize, len(docs))
		batch := docs[offset:end]
		var part []RerankResult
		var err error
		if proto == "systemone" {
			part, err = h.rerankBatchSystemOneScore(ctx, role, ep, query, batch, offset)
		} else {
			part, err = h.rerankBatchDecisionScore(ctx, role, ep, query, batch, offset)
		}
		if err != nil {
			return nil, err
		}
		all = append(all, part...)
	}
	return all, nil
}

func (h *Hub) rerankBatchSystemOneScore(ctx context.Context, role string, ep config.ModelEndpointConfig, query string, docs []string, offset int) ([]RerankResult, error) {
	rubric := []string{
		"Irrelevant or unrelated to the query.",
		"Weakly or tangentially related.",
		"Moderately relevant with partial useful match.",
		"Highly relevant and directly answers or matches the query.",
	}
	clippedQ := util.ClipRunes(strings.TrimSpace(query), 300)
	to := endpointTimeout(ep, 10*time.Second)
	out := make([]RerankResult, len(docs))
	scoreOne := func(callCtx context.Context, i int, doc string) error {
		state := "Query: " + clippedQ + "\n\nDocument:\n" + util.ClipRunes(strings.TrimSpace(doc), 550)
		resp, err := h.decideOnce(callCtx, role, DecisionRequest{
			InputText: state,
			Questions: map[string]DecisionQuestion{
				"rel": ScoreQ("Rate how directly and usefully this Document answers the Query.", rubric),
			},
			Timeout:         to,
			FallbackTimeout: to,
		})
		if err != nil {
			return err
		}
		sc, _, _, ok := resp.Score("rel")
		if !ok {
			return fmt.Errorf("infer: %s score rerank returned missing score", role)
		}
		out[i] = RerankResult{Index: offset + i, Score: min(max(sc/3.0, 0.0), 1.0)}
		return nil
	}
	// Score doc[0] first so an unavailable local endpoint fails over after 1 HTTP call instead of fanning out 4x.
	if err := scoreOne(ctx, 0, docs[0]); err != nil {
		return nil, err
	}
	if len(docs) == 1 {
		return out, nil
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	for i := 1; i < len(docs); i++ {
		doc := docs[i]
		g.Go(func() error { return scoreOne(gctx, i, doc) })
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

func (h *Hub) rerankBatchDecisionScore(ctx context.Context, role string, ep config.ModelEndpointConfig, query string, docs []string, offset int) ([]RerankResult, error) {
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
	to := endpointTimeout(ep, 6*time.Second)
	resp, err := h.decideOnce(ctx, role, DecisionRequest{
		InputText:       b.String(),
		Questions:       qs,
		Timeout:         to,
		FallbackTimeout: max(to, 10*time.Second),
	})
	if err != nil {
		return nil, err
	}
	out := make([]RerankResult, len(docs))
	for i := range docs {
		sc, _, _, _ := resp.Score("d" + strconv.Itoa(i))
		out[i] = RerankResult{Index: offset + i, Score: sc / 3.0}
	}
	return out, nil
}

// rerankWithDecision scores <=32 candidate documents against query via decision endpoints
// (trying primary decision first, then decision_fallback, skipping skipHost for systemone).
func (h *Hub) rerankWithDecision(ctx context.Context, query string, docs []string, skipHost string) ([]RerankResult, error) {
	if len(docs) == 0 || len(docs) > 32 {
		return nil, errors.New("infer: decision rerank requires 1..32 docs")
	}
	var firstErr error
	for _, role := range []string{"decision", "decision_fallback"} {
		if firstErr != nil && ctx.Err() != nil {
			break
		}
		ep, _, err := h.endpoint(role)
		if err != nil {
			continue
		}
		if skipHost != "" && decisionProtocol(ep) == "systemone" && endpointHost(ep.BaseURL) == skipHost {
			continue
		}
		res, callErr := h.rerankViaDecisionRole(ctx, role, ep, query, docs)
		if callErr == nil {
			return res, nil
		}
		if firstErr == nil {
			firstErr = callErr
		} else {
			return nil, fmt.Errorf("infer: decision rerank failed (%v); %s failed: %w", firstErr, role, callErr)
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return nil, errors.New("infer: no decision endpoint available for rerank")
}
