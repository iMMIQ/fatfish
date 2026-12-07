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

// ToolContext carries strictly verified execution metadata (never trusting LLM args for auth/scope).
type ToolContext struct {
	ChannelID            model.ChannelID
	SenderID, SenderName string
	IsAdmin              bool
	TriggerMsgID         string
	Epoch, SegmentID     int64
	PokedThisTurn        *atomic.Bool // Enforces SPEC §10.2 interact.poke max once/turn
}

// ToolResult separates text digested by the LLM from binary media delivered directly to the channel.
type ToolResult struct {
	TextForLLM            string
	DirectMedia           []model.DirectMedia
	SideEffect, SoftError string
}

// Tool is the strongly-typed generic interface implemented by all built-in tools.
type Tool[Args any] interface {
	Name() string
	Description() string
	ReadOnly() bool
	Execute(ctx context.Context, tc ToolContext, args Args) (ToolResult, error)
}

// DynamicReadOnlyTool may be implemented by tools whose read-only status depends on call arguments.
type DynamicReadOnlyTool[Args any] interface {
	ReadOnlyArgs(args Args) bool
}

type funcTool[Args any] struct {
	name, desc string
	readOnly   bool
	exec       func(context.Context, ToolContext, Args) (ToolResult, error)
}

func newTool[Args any](name, desc string, ro bool, exec func(context.Context, ToolContext, Args) (ToolResult, error)) funcTool[Args] {
	return funcTool[Args]{name: name, desc: desc, readOnly: ro, exec: exec}
}

func (f funcTool[Args]) Name() string        { return f.name }
func (f funcTool[Args]) Description() string { return f.desc }
func (f funcTool[Args]) ReadOnly() bool      { return f.readOnly }
func (f funcTool[Args]) Execute(ctx context.Context, tc ToolContext, args Args) (ToolResult, error) {
	return f.exec(ctx, tc, args)
}

type dynFuncTool[Args any] struct {
	funcTool[Args]
	roArgs func(Args) bool
}

func newDynTool[Args any](name, desc string, roArgs func(Args) bool, exec func(context.Context, ToolContext, Args) (ToolResult, error)) dynFuncTool[Args] {
	return dynFuncTool[Args]{funcTool: funcTool[Args]{name: name, desc: desc, exec: exec}, roArgs: roArgs}
}

func (d dynFuncTool[Args]) ReadOnlyArgs(args Args) bool { return d.roArgs(args) }

// Entry is the type-erased runtime representation stored in Registry.
type Entry struct {
	Name, Description string
	ReadOnly          bool
	ReadOnlyCheck     func(rawArgs json.RawMessage) bool
	Parameters        json.RawMessage
	Invoke            func(ctx context.Context, tc ToolContext, rawArgs json.RawMessage) (ToolResult, error)
}

// Stat tracks per-tool latency and error counts for the console dashboard.
type Stat struct {
	Name       string `json:"name"`
	Calls      int64  `json:"calls"`
	Errors     int64  `json:"errors"`
	TotalMs    int64  `json:"total_ms"`
	AvgMs      int64  `json:"avg_ms"`
	LastErrStr string `json:"last_error,omitempty"`
}

type frozenState struct {
	defs  []infer.ToolDefinition
	bytes []byte
	hash  string
}

// Registry maintains a lexicographically sorted, frozen set of OpenAI function tool declarations
// so the serialized [tools] prefix remains 100% byte-identical across turns.
type Registry struct {
	mu        sync.RWMutex
	entries   map[string]Entry
	frozen    atomic.Pointer[frozenState]
	defaultTO time.Duration
	stats     map[string]*Stat
}

func NewRegistry(defaultTimeout time.Duration) *Registry {
	return &Registry{
		entries:   make(map[string]Entry),
		defaultTO: cmp.Or(max(defaultTimeout, 0), 30*time.Second),
		stats:     make(map[string]*Stat),
	}
}

func unmarshalArgs[Args any](rawArgs json.RawMessage) (Args, error) {
	var args Args
	if len(rawArgs) > 0 && string(rawArgs) != "null" && string(rawArgs) != "{}" {
		return args, json.Unmarshal(rawArgs, &args)
	}
	return args, nil
}

// Register reflects a flattened, $ref-free JSON Schema for Args and registers the tool.
func Register[Args any](r *Registry, t Tool[Args]) error {
	var zero Args
	schemaBytes, err := FlattenedSchema(zero)
	if err != nil {
		return fmt.Errorf("tool: schema for %s: %w", t.Name(), err)
	}
	var roCheck func(rawArgs json.RawMessage) bool
	if dt, ok := any(t).(DynamicReadOnlyTool[Args]); ok {
		roCheck = func(rawArgs json.RawMessage) bool {
			args, err := unmarshalArgs[Args](rawArgs)
			return err == nil && dt.ReadOnlyArgs(args)
		}
	}
	return r.RegisterRaw(Entry{
		Name: t.Name(), Description: t.Description(), ReadOnly: t.ReadOnly(),
		ReadOnlyCheck: roCheck, Parameters: schemaBytes,
		Invoke: func(ctx context.Context, tc ToolContext, rawArgs json.RawMessage) (ToolResult, error) {
			args, err := unmarshalArgs[Args](rawArgs)
			if err != nil {
				return ToolResult{}, fmt.Errorf("invalid arguments for %s: %w", t.Name(), err)
			}
			return t.Execute(ctx, tc, args)
		},
	})
}

// RegisterFunc registers a closure-backed Tool[Args] directly into r.
func RegisterFunc[Args any](r *Registry, name, desc string, readOnly bool, exec func(context.Context, ToolContext, Args) (ToolResult, error)) error {
	return Register[Args](r, newTool(name, desc, readOnly, exec))
}

// RegisterRaw registers a pre-built Entry (used by built-ins and cached MCP bridge tools).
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
	cleaned, err := StripSchemaMeta(e.Parameters)
	if err != nil {
		return fmt.Errorf("tool: normalize schema for %s: %w", e.Name, err)
	}
	e.Parameters = cleaned
	r.entries[e.Name] = e
	r.stats[e.Name] = &Stat{Name: e.Name}
	return nil
}

// HasToolContaining reports whether any registered tool name contains sub (case-insensitive).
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
		defs[i] = infer.ToolDefinition{
			Type:     "function",
			Function: infer.ToolFunctionDefinition{Name: e.Name, Description: e.Description, Parameters: e.Parameters},
		}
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

// Lookup returns a registered Entry by name.
func (r *Registry) Lookup(name string) (Entry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.entries[name]
	return e, ok
}

func normalizeRawArgs(rawArgs string) json.RawMessage {
	if s := strings.TrimSpace(rawArgs); s != "" {
		return json.RawMessage(s)
	}
	return json.RawMessage(`{}`)
}

// IsReadOnlyCall reports whether a tool invocation is safe to execute concurrently with sibling read-only calls.
func (r *Registry) IsReadOnlyCall(name, rawArgs string) bool {
	e, ok := r.Lookup(name)
	return ok && (e.ReadOnly || (e.ReadOnlyCheck != nil && e.ReadOnlyCheck(normalizeRawArgs(rawArgs))))
}

// UpdateDefaultTimeout hot-reloads the default per-tool execution timeout.
func (r *Registry) UpdateDefaultTimeout(d time.Duration) {
	if d > 0 {
		r.mu.Lock()
		r.defaultTO = d
		r.mu.Unlock()
	}
}

// Execute invokes a tool with timeout enforcement and records latency/error metrics.
func (r *Registry) Execute(ctx context.Context, tc ToolContext, name string, rawArgs string) (ToolResult, error) {
	entry, ok := r.Lookup(name)
	if !ok {
		return ToolResult{}, fmt.Errorf("unknown tool %q", name)
	}
	r.mu.RLock()
	timeout := r.defaultTO
	r.mu.RUnlock()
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
		if errMsg := res.SoftError; err != nil {
			st.Errors++
			st.LastErrStr = err.Error()
		} else if errMsg != "" {
			st.Errors++
			st.LastErrStr = errMsg
		}
	}
	r.mu.Unlock()
	return res, err
}

// Stats returns a sorted snapshot of tool execution telemetry for the console.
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
	ref := &jsonschema.Reflector{DoNotReference: true, ExpandedStruct: true, AllowAdditionalProperties: false}
	raw, err := json.Marshal(ref.Reflect(v))
	if err != nil {
		return nil, err
	}
	return StripSchemaMeta(raw)
}

// StripSchemaMeta inlines local $defs/definitions references and removes $schema, $id, $defs, and definitions keys.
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
	if len(defs) > 0 {
		m, _ = inlineSchemaRefs(m, defs, 0).(map[string]any)
	}
	if _, ok := m["type"]; !ok {
		m["type"] = "object"
	}
	if _, ok := m["properties"]; !ok {
		m["properties"] = map[string]any{}
	}
	out, err := json.Marshal(m)
	return json.RawMessage(out), err
}

func inlineSchemaRefs(v any, defs map[string]any, depth int) any {
	if depth > 8 {
		return map[string]any{"type": "object"}
	}
	switch x := v.(type) {
	case map[string]any:
		if ref, ok := x["$ref"].(string); ok {
			for _, prefix := range []string{"#/$defs/", "#/definitions/"} {
				if name, found := strings.CutPrefix(ref, prefix); found {
					if target, exists := defs[name]; exists {
						return inlineSchemaRefs(target, defs, depth+1)
					}
				}
			}
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			if k != "$ref" {
				out[k] = inlineSchemaRefs(val, defs, depth+1)
			}
		}
		if _, hadRef := x["$ref"]; hadRef {
			if _, hasType := out["type"]; !hasType {
				out["type"] = "object"
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = inlineSchemaRefs(item, defs, depth+1)
		}
		return out
	}
	return v
}
