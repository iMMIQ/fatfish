package tool

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPortfolioToolSchemaAndDynamicReadOnly(t *testing.T) {
	reg := NewRegistry(0)
	pt := NewPortfolioTool(nil)
	if err := Register[PortfolioArgs](reg, pt); err != nil {
		t.Fatalf("register portfolio tool: %v", err)
	}
	reg.Freeze()
	defs := reg.Definitions()
	if len(defs) != 1 || defs[0].Function.Name != "portfolio" {
		t.Fatalf("unexpected definitions: %+v", defs)
	}
	schemaStr := string(defs[0].Function.Parameters)
	if strings.Contains(schemaStr, "$ref") {
		t.Fatalf("portfolio schema must be $ref-free, got: %s", schemaStr)
	}
	// Ensure no buy/sell actions are exposed to chat tool schema.
	if strings.Contains(schemaStr, `"buy"`) || strings.Contains(schemaStr, `"sell"`) {
		t.Fatalf("portfolio chat tool must NOT expose direct buy/sell actions: %s", schemaStr)
	}
	// Verify dynamic ReadOnlyArgs classification.
	for _, ro := range []string{"status", "history", "card", "curve", "receipt"} {
		raw, _ := json.Marshal(PortfolioArgs{Action: ro})
		if !reg.IsReadOnlyCall("portfolio", string(raw)) {
			t.Errorf("expected action=%q to be read-only", ro)
		}
	}
	for _, rw := range []string{"pitch", "watch"} {
		raw, _ := json.Marshal(PortfolioArgs{Action: rw, Symbol: "usNVDA"})
		if reg.IsReadOnlyCall("portfolio", string(raw)) {
			t.Errorf("expected action=%q to be mutating (non-read-only)", rw)
		}
	}
}
