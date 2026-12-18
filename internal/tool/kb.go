package tool

import (
	"cmp"
	"context"
	"errors"
	"strings"

	"github.com/iMMIQ/fatfish/internal/kb"
	"github.com/iMMIQ/fatfish/internal/netutil"
)

// KBSearchArgs defines the flat, $ref-free schema for the local read-only knowledge base search tool.
type KBSearchArgs struct {
	Query    string `json:"query" jsonschema:"required" jsonschema_description:"Keywords or question"`
	Entity   string `json:"entity,omitempty" jsonschema_description:"Destination, city, country, or topic filter"`
	Category string `json:"category,omitempty" jsonschema:"enum=all,enum=overview,enum=itinerary,enum=neighborhood,enum=sights,enum=transport,enum=food,enum=tips,enum=culture,enum=loyalty,enum=hardware,enum=finance,enum=tech,enum=guide" jsonschema_description:"default all"`
	Limit    int    `json:"limit,omitempty" jsonschema_description:"Max chunks (default 4, max 6)"`
}

// KBSearchTool queries the optional local read-only curated knowledge base (SQLite FTS5 + Rerank, zero RAM vectors).
type KBSearchTool struct{ funcTool[KBSearchArgs] }

func NewKBSearchTool(svc *kb.Service, defaultMax int) *KBSearchTool {
	defaultMax = cmp.Or(max(defaultMax, 0), 4)
	return &KBSearchTool{newTool("kb_search",
		"Search local curated guides (route structure, neighborhoods, transport, culture, notes); pair with web search for live prices/hours/policies.",
		true,
		func(ctx context.Context, _ ToolContext, args KBSearchArgs) (ToolResult, error) {
			if svc == nil || !svc.Enabled() {
				return ToolResult{TextForLLM: "Local reference knowledge base is not currently configured or available."}, nil
			}
			q, ent := strings.TrimSpace(args.Query), strings.TrimSpace(args.Entity)
			if q == "" && ent == "" {
				return ToolResult{}, errors.New("kb_search: query is required")
			}
			chunks, err := svc.Search(ctx, kb.SearchOptions{
				Query: q, Entity: ent, Category: args.Category, Limit: min(cmp.Or(max(args.Limit, 0), defaultMax), 6),
			})
			if err != nil {
				return ToolResult{TextForLLM: "Local knowledge base lookup failed: " + err.Error(), SoftError: err.Error()}, nil
			}
			return ToolResult{TextForLLM: netutil.WrapExternalData("kb_search"+optPrefixed(ent, ":"), kb.FormatResults(chunks))}, nil
		},
	)}
}
