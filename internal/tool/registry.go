package tool

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/invopop/jsonschema"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
)

var emptyObjectSchema = json.RawMessage(`{"type":"object","properties":{}}`)

type (
	// ToolContext carries strictly verified execution metadata (never trusting LLM args for auth/scope).
	ToolContext struct {
		ChannelID            model.ChannelID
		SenderID, SenderName string
		IsAdmin              bool
		TaintedByExternal    bool
		TriggerMsgID         string
		TriggerKind          string
		Epoch, SegmentID     int64
		PokedThisTurn        *atomic.Bool
	}
	// ToolResult separates text digested by the LLM from binary media delivered directly to the channel.
	ToolResult struct {
		TextForLLM            string
		DirectMedia           []model.DirectMedia
		SideEffect, SoftError string
	}
	// Tool is the strongly-typed generic interface implemented by all built-in tools.
	Tool[Args any] interface {
		Name() string
		Description() string
		ReadOnly() bool
		Execute(ctx context.Context, tc ToolContext, args Args) (ToolResult, error)
	}
	// DynamicReadOnlyTool may be implemented by tools whose read-only status depends on call arguments.
	DynamicReadOnlyTool[Args any] interface{ ReadOnlyArgs(args Args) bool }
	// TimeoutTool may be implemented by tools needing a custom execution timeout (e.g. deep_research, inspect_video).
	TimeoutTool        interface{ Timeout() time.Duration }
	funcTool[Args any] struct {
		name, desc string
		readOnly   bool
		exec       func(context.Context, ToolContext, Args) (ToolResult, error)
	}
	dynFuncTool[Args any] struct {
		funcTool[Args]
		roArgs func(Args) bool
	}
	// Entry is the type-erased runtime representation stored in Registry.
	Entry struct {
		Name, Description string
		ReadOnly          bool
		ReadOnlyCheck     func(rawArgs json.RawMessage) bool
		Timeout           time.Duration
		Parameters        json.RawMessage
		Invoke            func(ctx context.Context, tc ToolContext, rawArgs json.RawMessage) (ToolResult, error)
	}
	// Stat tracks per-tool latency and error counts for the console dashboard.
	Stat struct {
		Name       string `json:"name"`
		Calls      int64  `json:"calls"`
		Errors     int64  `json:"errors"`
		TotalMs    int64  `json:"total_ms"`
		AvgMs      int64  `json:"avg_ms"`
		LastErrStr string `json:"last_error,omitempty"`
	}
	frozenState struct {
		defs  []infer.ToolDefinition
		bytes []byte
		hash  string
	}
	// Registry maintains a lexicographically sorted, frozen set of OpenAI function tool declarations.
	Registry struct {
		mu        sync.RWMutex
		entries   map[string]Entry
		frozen    atomic.Pointer[frozenState]
		defaultTO time.Duration
		stats     map[string]*Stat
	}
)

func newTool[Args any](name, desc string, ro bool, exec func(context.Context, ToolContext, Args) (ToolResult, error)) funcTool[Args] {
	return funcTool[Args]{name: name, desc: desc, readOnly: ro, exec: exec}
}
func (f funcTool[Args]) Name() string        { return f.name }
func (f funcTool[Args]) Description() string { return f.desc }
func (f funcTool[Args]) ReadOnly() bool      { return f.readOnly }
func (f funcTool[Args]) Execute(ctx context.Context, tc ToolContext, args Args) (ToolResult, error) {
	return f.exec(ctx, tc, args)
}
func newDynTool[Args any](name, desc string, roArgs func(Args) bool, exec func(context.Context, ToolContext, Args) (ToolResult, error)) dynFuncTool[Args] {
	return dynFuncTool[Args]{funcTool: funcTool[Args]{name: name, desc: desc, exec: exec}, roArgs: roArgs}
}
func (d dynFuncTool[Args]) ReadOnlyArgs(args Args) bool { return d.roArgs(args) }
func NewRegistry(defaultTimeout time.Duration) *Registry {
	return &Registry{entries: make(map[string]Entry), defaultTO: cmp.Or(max(defaultTimeout, 0), 30*time.Second), stats: make(map[string]*Stat)}
}
func unmarshalArgs[Args any](rawArgs json.RawMessage) (args Args, err error) {
	if len(rawArgs) > 0 && string(rawArgs) != "null" && string(rawArgs) != "{}" {
		err = json.Unmarshal(rawArgs, &args)
	}
	return args, err
}

// Register reflects a flattened, $ref-free JSON Schema for Args and registers the tool.
func Register[Args any](r *Registry, t Tool[Args]) error {
	var zero Args
	schemaBytes, err := FlattenedSchema(zero)
	if err != nil {
		return fmt.Errorf("tool: schema for %s: %w", t.Name(), err)
	}
	var roCheck func(json.RawMessage) bool
	if dt, ok := any(t).(DynamicReadOnlyTool[Args]); ok {
		roCheck = func(rawArgs json.RawMessage) bool {
			args, err := unmarshalArgs[Args](rawArgs)
			return err == nil && dt.ReadOnlyArgs(args)
		}
	}
	var customTO time.Duration
	if tt, ok := any(t).(TimeoutTool); ok {
		customTO = tt.Timeout()
	}
	return r.RegisterRaw(Entry{
		Name: t.Name(), Description: t.Description(), ReadOnly: t.ReadOnly(), ReadOnlyCheck: roCheck, Timeout: customTO, Parameters: schemaBytes,
		Invoke: func(ctx context.Context, tc ToolContext, rawArgs json.RawMessage) (ToolResult, error) {
			args, err := unmarshalArgs[Args](rawArgs)
			if err != nil {
				return ToolResult{}, fmt.Errorf("invalid arguments for %s: %w", t.Name(), err)
			}
			return t.Execute(ctx, tc, args)
		},
	})
}
func RegisterFunc[Args any](r *Registry, name, desc string, readOnly bool, exec func(context.Context, ToolContext, Args) (ToolResult, error)) error {
	return Register[Args](r, newTool(name, desc, readOnly, exec))
}
func (r *Registry) RegisterRaw(e Entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return errors.New("tool: registry is already frozen")
	}
	if strings.TrimSpace(e.Name) == "" {
		return errors.New("tool: empty tool name")
	}
	if len(e.Parameters) == 0 {
		e.Parameters = emptyObjectSchema
	}
	if cleaned, err := StripSchemaMeta(e.Parameters); err != nil {
		return fmt.Errorf("tool: normalize schema for %s: %w", e.Name, err)
	} else {
		e.Parameters = cleaned
	}
	r.entries[e.Name], r.stats[e.Name] = e, &Stat{Name: e.Name}
	return nil
}
func (r *Registry) HasToolContaining(sub string) bool {
	if sub = strings.ToLower(strings.TrimSpace(sub)); sub == "" {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for name := range r.entries {
		if strings.Contains(strings.ToLower(name), sub) {
			return true
		}
	}
	return false
}

// Freeze sorts tools lexicographically and caches the canonical wire JSON and SHA-256 hash.
func (r *Registry) Freeze() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return
	}
	names := slices.Sorted(maps.Keys(r.entries))
	defs := make([]infer.ToolDefinition, len(names))
	for i, name := range names {
		e := r.entries[name]
		defs[i] = infer.ToolDefinition{Type: "function", Function: infer.ToolFunctionDefinition{Name: e.Name, Description: e.Description, Parameters: e.Parameters}}
	}
	raw, _ := json.Marshal(defs)
	sum := sha256.Sum256(raw)
	r.frozen.Store(&frozenState{defs: defs, bytes: raw, hash: hex.EncodeToString(sum[:])})
}
func (r *Registry) ensureFrozen() *frozenState {
	if fs := r.frozen.Load(); fs != nil {
		return fs
	}
	r.Freeze()
	return r.frozen.Load()
}
func (r *Registry) Definitions() []infer.ToolDefinition { return r.ensureFrozen().defs }
func (r *Registry) FrozenJSON() []byte                  { return r.ensureFrozen().bytes }
func (r *Registry) Hash() string                        { return r.ensureFrozen().hash }
func (r *Registry) Lookup(name string) (Entry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.entries[name]
	return e, ok
}
func normalizeRawArgs(rawArgs string) json.RawMessage {
	return json.RawMessage(cmp.Or(strings.TrimSpace(rawArgs), "{}"))
}
func (r *Registry) IsReadOnlyCall(name, rawArgs string) bool {
	e, ok := r.Lookup(name)
	return ok && (e.ReadOnly || (e.ReadOnlyCheck != nil && e.ReadOnlyCheck(normalizeRawArgs(rawArgs))))
}
func (r *Registry) UpdateDefaultTimeout(d time.Duration) {
	if d > 0 {
		r.mu.Lock()
		r.defaultTO = d
		r.mu.Unlock()
	}
}

// Execute invokes a tool with timeout enforcement and records latency/error metrics.
func (r *Registry) Execute(ctx context.Context, tc ToolContext, name, rawArgs string) (ToolResult, error) {
	r.mu.RLock()
	entry, ok := r.entries[name]
	timeout := r.defaultTO
	r.mu.RUnlock()
	if !ok {
		return ToolResult{}, fmt.Errorf("unknown tool %q", name)
	}
	timeout = cmp.Or(max(entry.Timeout, 0), timeout)
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	res, err := entry.Invoke(runCtx, tc, normalizeRawArgs(rawArgs))
	elapsed := time.Since(start).Milliseconds()
	r.mu.Lock()
	if st := r.stats[name]; st != nil {
		st.Calls++
		st.TotalMs += elapsed
		st.AvgMs = st.TotalMs / st.Calls
		if err != nil {
			st.Errors, st.LastErrStr = st.Errors+1, err.Error()
		} else if res.SoftError != "" {
			st.Errors, st.LastErrStr = st.Errors+1, res.SoftError
		}
	}
	r.mu.Unlock()
	return res, err
}
func (r *Registry) Stats() []Stat {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Stat, 0, len(r.stats))
	for _, st := range r.stats {
		out = append(out, *st)
	}
	slices.SortFunc(out, func(a, b Stat) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// FlattenedSchema generates a completely inlined JSON Schema with zero $ref/$defs and no $schema/$id.
func FlattenedSchema(v any) (json.RawMessage, error) {
	if raw, err := json.Marshal((&jsonschema.Reflector{DoNotReference: true, ExpandedStruct: true, AllowAdditionalProperties: true}).Reflect(v)); err != nil {
		return nil, err
	} else {
		return StripSchemaMeta(raw)
	}
}

// StripSchemaMeta inlines local $defs/definitions references and removes redundant metadata keys
// ($schema, $id, $defs, definitions, additionalProperties, title, $comment, examples, default)
// to minimize tool declaration token footprint across both built-in and MCP tools.
func StripSchemaMeta(raw json.RawMessage) (json.RawMessage, error) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	defs := make(map[string]any)
	for _, key := range []string{"$defs", "definitions"} {
		if d, ok := m[key].(map[string]any); ok {
			maps.Copy(defs, d)
		}
		delete(m, key)
	}
	delete(m, "$schema")
	delete(m, "$id")
	m, _ = cleanSchemaNode(m, defs, 0).(map[string]any)
	if m == nil {
		m = map[string]any{}
	}
	if m["type"] == nil {
		m["type"] = "object"
	}
	if m["properties"] == nil {
		m["properties"] = map[string]any{}
	}
	out, err := json.Marshal(m)
	return json.RawMessage(out), err
}
func cleanSchemaNode(v any, defs map[string]any, depth int) any {
	if depth > 8 {
		return map[string]any{"type": "object"}
	}
	switch x := v.(type) {
	case map[string]any:
		if len(defs) > 0 {
			if ref, ok := x["$ref"].(string); ok {
				if name := strings.TrimPrefix(strings.TrimPrefix(ref, "#/$defs/"), "#/definitions/"); name != ref && defs[name] != nil {
					return cleanSchemaNode(defs[name], defs, depth+1)
				}
			}
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			switch k {
			case "$ref", "$schema", "$id", "$defs", "definitions", "additionalProperties", "title", "$comment", "examples", "default":
				continue
			case "properties", "patternProperties":
				if pm, ok := val.(map[string]any); ok {
					cleanProps := make(map[string]any, len(pm))
					for propName, propSchema := range pm {
						cleanProps[propName] = cleanSchemaNode(propSchema, defs, depth+1)
					}
					out[k] = cleanProps
					continue
				}
			}
			out[k] = cleanSchemaNode(val, defs, depth+1)
		}
		if _, hadRef := x["$ref"]; hadRef && out["type"] == nil {
			out["type"] = "object"
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cleanSchemaNode(item, defs, depth+1)
		}
		return out
	}
	return v
}
