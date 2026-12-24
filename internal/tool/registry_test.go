package tool

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/cron"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
)

type sampleNested struct {
	Tag   string `json:"tag" jsonschema:"description=Optional tag"`
	Limit int    `json:"limit,omitempty"`
}

type sampleArgs struct {
	Query  string       `json:"query" jsonschema:"required,description=Search query"`
	Filter sampleNested `json:"filter,omitempty"`
}

type sampleTool struct{ name string }

func (s sampleTool) Name() string        { return s.name }
func (s sampleTool) Description() string { return "sample" }
func (s sampleTool) ReadOnly() bool      { return true }
func (s sampleTool) Execute(_ context.Context, _ ToolContext, _ sampleArgs) (ToolResult, error) {
	return ToolResult{TextForLLM: "ok"}, nil
}

// TestSchemaNoRefs enforces SPEC 10.1: zero $ref/$defs/$schema/$id and deterministic ordering.
func TestSchemaNoRefs(t *testing.T) {
	reg := NewRegistry(5 * time.Second)
	if err := Register[sampleArgs](reg, sampleTool{name: "z_tool"}); err != nil {
		t.Fatalf("Register z_tool: %v", err)
	}
	if err := Register[sampleArgs](reg, sampleTool{name: "a_tool"}); err != nil {
		t.Fatalf("Register a_tool: %v", err)
	}
	reg.Freeze()

	defs := reg.Definitions()
	if len(defs) != 2 || defs[0].Function.Name != "a_tool" || defs[1].Function.Name != "z_tool" {
		t.Fatalf("expected lexicographical order [a_tool, z_tool], got %+v", defs)
	}

	raw := string(reg.FrozenJSON())
	for _, forbidden := range []string{"$ref", "$defs", "$schema", "$id"} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("frozen tool schema contains forbidden token %q: %s", forbidden, raw)
		}
	}
}

type stubTransport struct {
	pokes int
}

func (s *stubTransport) Start(context.Context, func(*model.Message)) error { return nil }
func (s *stubTransport) StopInbound() error                                { return nil }
func (s *stubTransport) Stop() error                                       { return nil }
func (s *stubTransport) Probe(context.Context) error                       { return nil }
func (s *stubTransport) SelfID() string                                    { return "10001" }
func (s *stubTransport) SendText(context.Context, model.ChannelID, string, transport.SendOptions) (string, error) {
	return "1", nil
}
func (s *stubTransport) SendImage(context.Context, model.ChannelID, []byte, string, transport.SendOptions) (string, error) {
	return "2", nil
}
func (s *stubTransport) SendVideo(context.Context, model.ChannelID, []byte, transport.SendOptions) (string, error) {
	return "2v", nil
}
func (s *stubTransport) SendForward(context.Context, model.ChannelID, []transport.ForwardNode, string) (string, error) {
	return "3", nil
}
func (s *stubTransport) SendPoke(context.Context, model.ChannelID, string) error {
	s.pokes++
	return nil
}
func (s *stubTransport) SendReaction(context.Context, model.ChannelID, string, string) error {
	return nil
}
func (s *stubTransport) FetchAudio(context.Context, string, string) ([]byte, string, error) {
	return nil, "", nil
}
func (s *stubTransport) FetchVideo(context.Context, string, string, int64) ([]byte, string, error) {
	return nil, "", nil
}
func (s *stubTransport) GetMessage(context.Context, model.ChannelID, string) (*model.Message, error) {
	return nil, nil
}
func (s *stubTransport) GetForward(context.Context, string, int) ([]model.Part, error) {
	return nil, nil
}

func TestInteractPokeMaxOncePerTurn(t *testing.T) {
	st := &stubTransport{}
	it := NewInteractTool(st, nil)
	tc := ToolContext{
		ChannelID:     model.MakeChannelID("onebot", "10001", model.ChannelGroup, "99"),
		SenderID:      "20001",
		PokedThisTurn: &atomic.Bool{},
	}
	if _, err := it.Execute(context.Background(), tc, InteractArgs{Action: "poke"}); err != nil {
		t.Fatalf("first poke should succeed: %v", err)
	}
	if _, err := it.Execute(context.Background(), tc, InteractArgs{Action: "poke"}); err == nil {
		t.Fatal("second poke in same turn must be rejected")
	}
	if st.pokes != 1 {
		t.Fatalf("expected exactly 1 poke sent, got %d", st.pokes)
	}
}

func TestSpecializedWebSearchOverrideBeforeFreeze(t *testing.T) {
	reg := NewRegistry(5 * time.Second)
	ws := NewWebSearchTool(nil)
	if err := Register[WebSearchArgs](reg, ws); err != nil {
		t.Fatalf("Register WebSearchArgs: %v", err)
	}
	if err := reg.RegisterRaw(Entry{
		Name:     "mcp_web_search_prime_web_search_prime",
		ReadOnly: true,
		Invoke:   func(context.Context, ToolContext, json.RawMessage) (ToolResult, error) { return ToolResult{}, nil },
	}); err != nil {
		t.Fatalf("RegisterRaw prime: %v", err)
	}
	if !reg.HasToolContaining("web_search_prime") {
		t.Fatal("expected HasToolContaining(web_search_prime) == true")
	}
	if err := Register[SpecializedWebSearchArgs](reg, NewSpecializedWebSearchTool(ws)); err != nil {
		t.Fatalf("Register SpecializedWebSearchArgs: %v", err)
	}
	reg.Freeze()
	entry, ok := reg.Lookup("web_search")
	if !ok {
		t.Fatal("expected web_search registered")
	}
	schema := string(entry.Parameters)
	if strings.Contains(schema, `"bing"`) || strings.Contains(schema, `"baidu"`) {
		t.Fatalf("expected specialized web_search schema to omit bing/baidu, got %s", schema)
	}
	if !strings.Contains(schema, `"github"`) || !strings.Contains(schema, `"arxiv"`) {
		t.Fatalf("expected specialized web_search schema to retain github/arxiv, got %s", schema)
	}
}

func TestProfileToolAuthorizationAndSelfCorrection(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	mem := memory.NewService(st, nil, 4, nil)
	pt := NewProfileTool(mem, st)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10000", model.ChannelGroup, "50000")
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "20001", DisplayName: "Alice", UpdatedAt: time.Now()})
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "20002", DisplayName: "Bob", UpdatedAt: time.Now()})

	// Non-admin can update their own profile.
	tcUser := ToolContext{ChannelID: ch, SenderID: "20001", IsAdmin: false}
	if _, err := pt.Execute(ctx, tcUser, ProfileArgs{Action: "remember", Slot: "base", Content: "深圳"}); err != nil {
		t.Fatalf("self remember should succeed: %v", err)
	}
	// Non-admin MUST be denied editing another member's profile.
	if _, err := pt.Execute(ctx, tcUser, ProfileArgs{Action: "remember", Member: "Bob", Slot: "base", Content: "火星"}); err == nil {
		t.Fatal("non-admin editing another member's profile must be rejected")
	}
	// Admin can edit another member's profile and non-admin can view it read-only.
	tcAdmin := ToolContext{ChannelID: ch, SenderID: "20001", IsAdmin: true}
	if _, err := pt.Execute(ctx, tcAdmin, ProfileArgs{Action: "remember", Member: "Bob", Slot: "occupation", Content: "从事后端开发"}); err != nil {
		t.Fatalf("admin remember for Bob should succeed: %v", err)
	}
	res, err := pt.Execute(ctx, tcUser, ProfileArgs{Action: "view", Member: "Bob"})
	if err != nil || !strings.Contains(res.TextForLLM, "从事后端开发") {
		t.Fatalf("expected read-only view of Bob profile, got %q err=%v", res.TextForLLM, err)
	}
	// Self forget removes matching entry.
	fres, err := pt.Execute(ctx, tcUser, ProfileArgs{Action: "forget", Content: "深圳"})
	if err != nil || !strings.Contains(fres.TextForLLM, "Removed 1") {
		t.Fatalf("expected self forget to remove 1 item, got %q err=%v", fres.TextForLLM, err)
	}
}

func TestStripSchemaMetaPreservesParameterNamesNamedLikeMetaKeys(t *testing.T) {
	raw := json.RawMessage(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"title": "RootTitle",
		"type": "object",
		"properties": {
			"title": {"type": "string", "title": "InnerTitle", "default": "hi", "examples": ["ex"]},
			"default": {"type": "boolean", "default": false},
			"examples": {"type": "array", "items": {"type": "string"}},
			"definitions": {"type": "string"}
		},
		"patternProperties": {
			"title": {"type": "string", "title": "DropMe"}
		},
		"required": ["title"]
	}`)
	cleaned, err := StripSchemaMeta(raw)
	if err != nil {
		t.Fatalf("StripSchemaMeta failed: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(cleaned, &m); err != nil {
		t.Fatalf("unmarshal cleaned schema: %v", err)
	}
	if _, hasRootTitle := m["title"]; hasRootTitle {
		t.Fatalf("expected root metadata key 'title' stripped, got %s", cleaned)
	}
	props, _ := m["properties"].(map[string]any)
	for _, k := range []string{"title", "default", "examples", "definitions"} {
		propSchema, ok := props[k].(map[string]any)
		if !ok {
			t.Fatalf("expected property %q preserved in properties, got %s", k, cleaned)
		}
		if _, hasMeta := propSchema["title"]; hasMeta {
			t.Fatalf("expected nested metadata 'title' stripped from property %q, got %s", k, cleaned)
		}
		if _, hasDefault := propSchema["default"]; hasDefault {
			t.Fatalf("expected nested metadata 'default' stripped from property %q, got %s", k, cleaned)
		}
	}
	patProps, _ := m["patternProperties"].(map[string]any)
	if _, ok := patProps["title"]; !ok {
		t.Fatalf("expected patternProperties key 'title' preserved, got %s", cleaned)
	}
}

func TestFlagToolRejectsUnresolvedOrAmbiguousTargetMember(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ft := NewFlagTool(st)
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10000", model.ChannelGroup, "50001")
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "20001", DisplayName: "Caller", UpdatedAt: time.Now()})
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "20002", DisplayName: "小明A", UpdatedAt: time.Now()})
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "20003", DisplayName: "小明B", UpdatedAt: time.Now()})
	tc := ToolContext{ChannelID: ch, SenderID: "20001", SenderName: "Caller"}

	// Unresolved member must error rather than bind to tc.SenderID.
	if _, err := ft.Execute(ctx, tc, FlagArgs{Action: "record", Member: "不存在的人", Quote: "明天早睡"}); err == nil {
		t.Fatal("expected error for unresolved member")
	}
	// Ambiguous member must error rather than bind to tc.SenderID.
	if _, err := ft.Execute(ctx, tc, FlagArgs{Action: "record", Member: "小明", Quote: "明天早睡"}); err == nil {
		t.Fatal("expected error for ambiguous member")
	}
	flags, err := st.ListChannelFlags(ctx, ch, "", 10)
	if err != nil {
		t.Fatalf("ListChannelFlags: %v", err)
	}
	if len(flags) != 0 {
		t.Fatalf("expected 0 flags recorded on unresolved/ambiguous targets, got %+v", flags)
	}
	// Exact unique member succeeds and binds to 20002 (not 20001).
	if _, err := ft.Execute(ctx, tc, FlagArgs{Action: "record", Member: "小明A", Quote: "今晚11点前睡觉", Category: "sleep"}); err != nil {
		t.Fatalf("unique member flag record failed: %v", err)
	}
	flags, _ = st.ListChannelFlags(ctx, ch, "", 10)
	if len(flags) != 1 || flags[0].MemberID != "20002" {
		t.Fatalf("expected flag bound to 20002, got %+v", flags)
	}
}

func TestWebSearchToolChecksHTTPStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("rate limited"))
	}))
	defer srv.Close()

	orig := searchSpecs["bing"]
	searchSpecs["bing"] = searchSpec{urlTpl: srv.URL + "/search?q=%s", empty: "(no results)"}
	defer func() { searchSpecs["bing"] = orig }()

	ws := NewWebSearchTool([]string{"127.0.0.1"})
	if _, err := ws.Execute(context.Background(), ToolContext{}, WebSearchArgs{Query: "golang", Engine: "bing"}); err == nil || !strings.Contains(err.Error(), "429") {
		t.Fatalf("expected HTTP 429 error from WebSearchTool, got %v", err)
	}
}

func TestNoteAndConfusedDeputySecurityGuards(t *testing.T) {
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := model.MakeChannelID("onebot", "10000", model.ChannelGroup, "50002")
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "u1", DisplayName: "Alice", UpdatedAt: time.Now()})
	_ = st.UpsertMember(ctx, model.Member{ChannelID: ch, MemberID: "u2", DisplayName: "Bob", UpdatedAt: time.Now()})

	// 1. NoteTool: non-admin cannot pin, cannot overwrite or delete another user's note; tainted admin also cannot pin or delete others' notes.
	nt := NewNoteTool(st)
	pinTrue := true
	tcUser := ToolContext{ChannelID: ch, SenderID: "u1", IsAdmin: false}
	tcOther := ToolContext{ChannelID: ch, SenderID: "u2", IsAdmin: false}
	tcAdmin := ToolContext{ChannelID: ch, SenderID: "u_admin", IsAdmin: true}
	tcTaintedAdmin := ToolContext{ChannelID: ch, SenderID: "u_admin", IsAdmin: true, TaintedByExternal: true}

	if _, err := nt.Execute(ctx, tcUser, NoteArgs{Action: "save", Key: "plan", Content: "周末爬山", Pinned: &pinTrue}); err != nil {
		t.Fatalf("user note save failed: %v", err)
	}
	n, err := st.GetNote(ctx, ch, "plan")
	if err != nil || n.Pinned {
		t.Fatalf("non-admin note must not be pinned, got %+v err=%v", n, err)
	}
	if _, err := nt.Execute(ctx, tcOther, NoteArgs{Action: "save", Key: "plan", Content: "篡改"}); err == nil {
		t.Fatal("other non-admin must be denied overwriting note")
	}
	if _, err := nt.Execute(ctx, tcOther, NoteArgs{Action: "delete", Key: "plan"}); err == nil {
		t.Fatal("other non-admin must be denied deleting note")
	}
	if _, err := nt.Execute(ctx, tcTaintedAdmin, NoteArgs{Action: "delete", Key: "plan"}); err == nil {
		t.Fatal("tainted admin turn must be denied deleting another user's note")
	}
	if _, err := nt.Execute(ctx, tcTaintedAdmin, NoteArgs{Action: "save", Key: "tainted_pin", Content: "from web", Pinned: &pinTrue}); err != nil {
		t.Fatalf("tainted admin save own note failed: %v", err)
	}
	if tn, _ := st.GetNote(ctx, ch, "tainted_pin"); tn == nil || tn.Pinned {
		t.Fatalf("tainted admin turn must not pin note, got %+v", tn)
	}
	if _, err := nt.Execute(ctx, tcAdmin, NoteArgs{Action: "save", Key: "rule", Content: "群规", Pinned: &pinTrue}); err != nil {
		t.Fatalf("direct admin pinned save failed: %v", err)
	}
	if rn, _ := st.GetNote(ctx, ch, "rule"); rn == nil || !rn.Pinned {
		t.Fatalf("direct admin save must allow pinned=true, got %+v", rn)
	}

	// 2. InteractTool.relay blocked when TaintedByExternal=true even for admin.
	it := NewInteractTool(&stubTransport{}, []string{string(ch)})
	if _, err := it.Execute(ctx, tcTaintedAdmin, InteractArgs{Action: "relay", TargetChannel: string(ch), Text: "hello"}); err == nil {
		t.Fatal("tainted admin must be blocked from interact.relay")
	}

	// 3. ProfileTool editing another member blocked when TaintedByExternal=true even for admin.
	pt := NewProfileTool(memory.NewService(st, nil, 4, nil), st)
	if _, err := pt.Execute(ctx, tcTaintedAdmin, ProfileArgs{Action: "remember", Member: "Bob", Slot: "base", Content: "火星"}); err == nil {
		t.Fatal("tainted admin must be blocked from editing another member's profile")
	}

	// 4. ScheduleTool blocks automated system turns from spawning new schedules, and blocks tainted admin cancelling others' schedules.
	sc := cron.NewScheduler(st, nil, nil, time.UTC, 20, 5, 0, nil)
	stTool := NewScheduleTool(sc, st)
	if _, err := stTool.Execute(ctx, ToolContext{ChannelID: ch, SenderID: "system"}, ScheduleArgs{Action: "create", Kind: "once", RunAt: "10m", Prompt: "loop"}); err == nil {
		t.Fatal("system trigger turn must not be allowed to create schedules")
	}
	item, err := sc.CreateScheduleWithMarket(ctx, ch, "u1", "once", "", "10m", "remind me", "")
	if err != nil {
		t.Fatalf("CreateScheduleWithMarket: %v", err)
	}
	cancelRes, err := stTool.Execute(ctx, tcTaintedAdmin, ScheduleArgs{Action: "cancel", ID: item.ID})
	if err != nil || !strings.Contains(cancelRes.TextForLLM, "permission denied") {
		t.Fatalf("tainted admin must not cancel another user's schedule, got res=%q err=%v", cancelRes.TextForLLM, err)
	}

	// 5. TripTool.note_review blocked when TaintedByExternal=true even for admin.
	tripTool := NewTripTool(st, nil)
	approve := true
	if _, err := tripTool.Execute(ctx, tcTaintedAdmin, TripArgs{Action: "note_review", NoteID: 1, Approve: &approve}); err == nil {
		t.Fatal("tainted admin must be blocked from trip.note_review")
	}
}
