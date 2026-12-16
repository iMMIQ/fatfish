package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/netutil"
)

// GoogleSearchArgs configures live Google Search grounding via Gemini native google_search.
type GoogleSearchArgs struct {
	Query string `json:"query" jsonschema:"required,description=Concrete search question or keywords in Chinese or English (best for overseas/global facts, latest hardware/software releases, English docs, international travel/hotel/visa rules, and live news verification)"`
}

// GoogleSearchTool provides high-reliability real-time Google Search grounding with verified URLs.
type GoogleSearchTool struct {
	hub   *infer.Hub
	mu    sync.RWMutex
	model string
}

func NewGoogleSearchTool(hub *infer.Hub, modelName string) *GoogleSearchTool {
	return &GoogleSearchTool{hub: hub, model: strings.TrimSpace(modelName)}
}

func (t *GoogleSearchTool) UpdateModel(modelName string) {
	t.mu.Lock()
	t.model = strings.TrimSpace(modelName)
	t.mu.Unlock()
}

func (t *GoogleSearchTool) Name() string   { return "google_search" }
func (t *GoogleSearchTool) ReadOnly() bool { return true }
func (t *GoogleSearchTool) Description() string {
	return "Real-time Google Search grounding with verified source URLs. Preferred for global/overseas queries, international travel/hotel/visa policies, English technical docs, hardware/AI release dates & pricing, and as a high-reliability complement/fallback to web_search_prime."
}

func (t *GoogleSearchTool) Execute(ctx context.Context, _ ToolContext, args GoogleSearchArgs) (ToolResult, error) {
	q := strings.TrimSpace(args.Query)
	if q == "" {
		return ToolResult{}, errors.New("google_search: query is required")
	}
	if t.hub == nil {
		return ToolResult{}, errors.New("google_search: inference hub unavailable")
	}
	t.mu.RLock()
	modelName := t.model
	t.mu.RUnlock()
	res, err := t.hub.GoogleSearch(ctx, cmp.Or(modelName, "gemini-3.8-flash"), q)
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
		for i, src := range res.Sources {
			if i >= 8 {
				break
			}
			title := cmp.Or(src.Title, "source")
			fmt.Fprintf(&b, "- %s (%s)\n", title, src.URI)
		}
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData("google_search", strings.TrimSpace(b.String()))}, nil
}
