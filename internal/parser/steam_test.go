package parser

import (
	"context"
	"testing"
)

func TestSteamURLCanonicalizeAndLookupHook(t *testing.T) {
	raw := "https://store.steampowered.com/app/1245620/ELDEN_RING/?snr=1_5_1100__1100"
	if got := CanonicalizeURL(raw); got != "https://store.steampowered.com/app/1245620/" {
		t.Fatalf("CanonicalizeURL(%q) = %q", raw, got)
	}

	svc := NewService(Options{})
	var gotID int64
	svc.SetSteamLookup(func(_ context.Context, appID int64) (*Result, error) {
		gotID = appID
		return &Result{
			Title:   "艾尔登法环",
			Stats:   "平史低 ¥178.8 (原¥298 -40%) | 史低 ¥178.8 | 好评 93% (740000篇)",
			Summary: "褪色者，踏上交界地。",
		}, nil
	})

	res, err := svc.Parse(context.Background(), raw, ParseOptions{})
	if err != nil {
		t.Fatalf("Parse steam url failed: %v", err)
	}
	if gotID != 1245620 || res.Platform != "steam" || res.Title != "艾尔登法环" || res.CanonicalURL != "https://store.steampowered.com/app/1245620/" {
		t.Fatalf("unexpected steam parse result: id=%d res=%+v", gotID, res)
	}
}
