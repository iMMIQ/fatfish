package room

import (
	"strings"
	"testing"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestTravelSubIntentVerifyAndForwardLead(t *testing.T) {
	if got := DetectTravelSubIntent("凯悦环球客C4房券怎么用划算", false); got != TravelSubLoyalty {
		t.Fatalf("expected loyalty sub-intent, got %q", got)
	}
	if got := DetectTravelSubIntent("帮我改顺路并去掉雷店", true); got != TravelSubAdaptLink {
		t.Fatalf("expected adapt_link sub-intent, got %q", got)
	}
	if got := DetectTravelSubIntent("这条小红书攻略靠谱吗 有没有坑帮我看看", true); got != TravelSubAdaptLink {
		t.Fatalf("expected audit/adapt_link sub-intent for link credibility check, got %q", got)
	}
	auditTag := buildTurnModeTagWithVerify(triggerState{
		kind: "mention",
		msg: model.Message{Parts: []model.Part{
			{Kind: model.PartLink, URL: "https://xhslink.com/abc"},
			{Kind: model.PartText, Text: "这条京都攻略靠谱吗 帮看看"},
		}},
	}, AdvisoryDomainTravel, false)
	if !strings.Contains(auditTag, "攻略链接审计与重排") || !strings.Contains(auditTag, "反向搜索打假") {
		t.Fatalf("expected audit mode tag, got:\n%s", auditTag)
	}
	if got := DetectTravelSubIntent("把第2天换掉加一家拉面", false); got != TravelSubRevise {
		t.Fatalf("expected revise_trip sub-intent, got %q", got)
	}
	if got := DetectTravelSubIntent("日本5天自由行攻略怎么排", false); got != TravelSubItinerary {
		t.Fatalf("expected itinerary sub-intent, got %q", got)
	}
	if !NeedsLiveTravelVerify("JR Pass现在多少钱需要预约吗") {
		t.Fatal("expected NeedsLiveTravelVerify=true for price/booking query")
	}

	tag := buildTurnModeTagWithVerify(triggerState{
		kind: "mention",
		msg:  model.Message{Parts: []model.Part{{Kind: model.PartText, Text: "下周去东京玩4天攻略，门票多少钱"}}},
	}, AdvisoryDomainTravel, false)
	for _, want := range []string{"deep_research", "map_route", "month=1..12", "trip(", "chart.itinerary", "核验要求"} {
		if !strings.Contains(tag, want) {
			t.Fatalf("expected %q in travel mode tag, got:\n%s", want, tag)
		}
	}

	lead, nodes := BuildForwardGuideWithMedia("【Day 1】清水寺\n早起逛东山\n\n【Day 2】岚山\n下午回四条", "fatfish", "1", true)
	if len(nodes) != 2 || !strings.Contains(lead, "图发了") || !strings.Contains(lead, "卡片") {
		t.Fatalf("unexpected media-aware forward guide: lead=%q nodes=%d", lead, len(nodes))
	}
}
