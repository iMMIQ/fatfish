package tool

import (
	"context"
	"strings"
	"testing"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/steam"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestSteamToolRegistrationAndReadOnlySplit(t *testing.T) {
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	enabled := true
	svc := steam.NewService(st, config.SteamConfig{Enabled: &enabled, Country: "CN", Lang: "schinese"}, nil, "", nil, "", nil)
	defer svc.Close()

	reg := NewRegistry(0)
	if err := Register[SteamArgs](reg, NewSteamTool(svc)); err != nil {
		t.Fatalf("register steam tool: %v", err)
	}
	reg.Freeze()

	// Ensure flattened schema has zero $ref
	defs := reg.Definitions()
	if len(defs) != 1 || defs[0].Function.Name != "steam" {
		t.Fatalf("unexpected definitions: %+v", defs)
	}
	if strings.Contains(string(defs[0].Function.Parameters), "$ref") {
		t.Fatalf("schema must not contain $ref: %s", string(defs[0].Function.Parameters))
	}

	// Verify DynamicReadOnlyTool split
	if !reg.IsReadOnlyCall("steam", `{"action":"lookup","query":"1245620"}`) {
		t.Fatal("steam lookup should be read-only")
	}
	if !reg.IsReadOnlyCall("steam", `{"action":"deals"}`) {
		t.Fatal("steam deals should be read-only")
	}
	if !reg.IsReadOnlyCall("steam", `{"action":"watchlist"}`) {
		t.Fatal("steam watchlist should be read-only")
	}
	if reg.IsReadOnlyCall("steam", `{"action":"watch","query":"1245620"}`) {
		t.Fatal("steam watch must NOT be read-only")
	}
	if reg.IsReadOnlyCall("steam", `{"action":"unwatch","id":1}`) {
		t.Fatal("steam unwatch must NOT be read-only")
	}

	// Verify empty watchlist returns clean response
	tc := ToolContext{ChannelID: model.ChannelID("onebot:10001:group:3001"), SenderID: "u1", SenderName: "测试"}
	res, err := reg.Execute(context.Background(), tc, "steam", `{"action":"watchlist"}`)
	if err != nil || !strings.Contains(res.TextForLLM, "还没有") {
		t.Fatalf("unexpected empty watchlist response: res=%+v err=%v", res, err)
	}
}
