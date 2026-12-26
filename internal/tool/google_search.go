package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/netutil"
)

const (
	googleSearchCacheSize = 64
	googleSearchCacheTTL  = 20 * time.Minute
)

type cachedGoogleSearch struct {
	text      string
	expiresAt time.Time
}

// GoogleSearchArgs configures live Google Search grounding via Gemini native google_search.
type GoogleSearchArgs struct {
	Query string `json:"query" jsonschema:"required,description=Search question/keywords (prefer EN/overseas or fallback)"`
}

// GoogleSearchTool provides high-reliability real-time Google Search grounding with verified URLs.
type GoogleSearchTool struct {
	hub     *infer.Hub
	mu      sync.RWMutex
	model   string
	cacheMu sync.Mutex
	cache   *simplelru.LRU[string, cachedGoogleSearch]
}

func NewGoogleSearchTool(hub *infer.Hub, modelName string) *GoogleSearchTool {
	c, _ := simplelru.NewLRU[string, cachedGoogleSearch](googleSearchCacheSize, nil)
	return &GoogleSearchTool{hub: hub, model: strings.TrimSpace(modelName), cache: c}
}

func (t *GoogleSearchTool) UpdateModel(modelName string) {
	t.mu.Lock()
	t.model = strings.TrimSpace(modelName)
	t.mu.Unlock()
}

func (t *GoogleSearchTool) Name() string   { return "google_search" }
func (t *GoogleSearchTool) ReadOnly() bool { return true }
func (t *GoogleSearchTool) Description() string {
	return "Live Google Search grounding with verified URLs; use as fallback when deepseek_search/web_search_prime lacks results, or for Reddit/Google-specific queries."
}

func normalizeGoogleSearchCacheKey(modelName, query string) string {
	return strings.ToLower(strings.TrimSpace(modelName)) + "\x00" + strings.ToLower(strings.Join(strings.Fields(query), " "))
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
	modelName := cmp.Or(t.model, "gemini-3.8-flash")
	t.mu.RUnlock()

	cacheKey := normalizeGoogleSearchCacheKey(modelName, q)
	if t.cache != nil {
		t.cacheMu.Lock()
		ent, ok := t.cache.Get(cacheKey)
		t.cacheMu.Unlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ToolResult{TextForLLM: ent.text}, nil
		}
	}

	res, err := t.hub.GoogleSearch(ctx, modelName, q)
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
			tierTag := formatSearchSourceTier(src.URI, title, "")
			if tierTag != "" {
				tierTag = " " + tierTag
			}
			fmt.Fprintf(&b, "- %s%s (%s)\n", title, tierTag, src.URI)
		}
	}
	wrapped := netutil.WrapExternalData("google_search", strings.TrimSpace(b.String()))
	if t.cache != nil && strings.TrimSpace(res.Answer) != "" {
		t.cacheMu.Lock()
		t.cache.Add(cacheKey, cachedGoogleSearch{text: wrapped, expiresAt: time.Now().Add(googleSearchCacheTTL)})
		t.cacheMu.Unlock()
	}
	return ToolResult{TextForLLM: wrapped}, nil
}
