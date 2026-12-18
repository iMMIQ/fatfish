package eval

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestBuildComedyReportScoring(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir(), 512, 5)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	ch := model.ChannelID("onebot:100001:group:701")
	_, _ = st.EnsureChannel(ctx, ch)
	now := time.Now()

	// Seed a viral delivery followed by human +1 echo & laugh.
	hitPlan := model.TurnPlan{
		ChannelID: ch, Epoch: 1, SegmentID: 1, TriggerKind: "proactive",
		RawText: "考研书没翻开 股票先卖飞了", Bubbles: []string{"考研书没翻开 股票先卖飞了"},
	}
	if _, err := st.CreateDeliveryWithStatus(ctx, hitPlan, model.DeliverySent); err != nil {
		t.Fatalf("CreateDelivery hit: %v", err)
	}
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: ch, SenderID: "u1", SenderName: "Alice",
		Parts: []model.Part{{Kind: model.PartText, Text: "考研书没翻开 股票先卖飞了"}}, CreatedAt: now.Add(5 * time.Second),
	})
	_ = st.AppendMessage(ctx, &model.Message{
		ChannelID: ch, SenderID: "u2", SenderName: "Bob",
		Parts: []model.Part{{Kind: model.PartText, Text: "草 笑死"}}, CreatedAt: now.Add(10 * time.Second),
	})

	rep, err := BuildComedyReport(ctx, st, ch, 7, 5)
	if err != nil {
		t.Fatalf("BuildComedyReport: %v", err)
	}
	if rep.TotalDeliveries != 1 || len(rep.TopHits) != 1 || rep.TopHits[0].Score < 5 {
		t.Fatalf("expected 1 high-scoring hit (>=5), got %+v", rep)
	}
	out := rep.Format()
	if !strings.Contains(out, "Top Comedy Hits") || !strings.Contains(out, "+1复读") {
		t.Fatalf("unexpected report output:\n%s", out)
	}
}
