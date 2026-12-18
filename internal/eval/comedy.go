package eval

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

// ComedySample represents one scored bot reply with surrounding human reactions.
type ComedySample struct {
	ChannelID   model.ChannelID
	TriggerKind string
	Score       int
	BotText     string
	BeforeText  string
	AfterHits   []string
	CreatedAt   time.Time
}

// ComedyReport summarizes engagement, comedy hits, flops, and cliché diagnostics over a time window.
type ComedyReport struct {
	Days            int
	TotalDeliveries int
	TriggerCounts   map[string]int
	StickerCount    int
	ReactCount      int
	StealCount      int
	MediaCount      int
	TopOpeners      []KeyCount
	TopStickers     []KeyCount
	TopHits         []ComedySample
	TopFlops        []ComedySample
}

type KeyCount struct {
	Key   string
	Count int
}

var (
	comedyPosKWs = []string{"草", "笑死", "难绷", "逆天", "典", "偷了", "哈哈", "绝了", "神回复", "好活", "爆杀", "人才", "绷不住", "牛逼", "离谱"}
	comedyNegKWs = []string{"闭嘴", "滚", "口臭", "烦死了", "别插话", "谁问你", "屏蔽", "禁言", "讨厌", "猪鼻", "傻逼", "吵死了"}
)

// BuildComedyReport analyzes recent deliveries and 90-second post-reply human reactions from SQLite.
func BuildComedyReport(ctx context.Context, st *store.Store, ch model.ChannelID, days, topN int) (*ComedyReport, error) {
	if st == nil {
		return nil, fmt.Errorf("eval: store unavailable")
	}
	days = min(max(days, 1), 60)
	topN = min(max(topN, 3), 30)
	since := time.Now().Add(-time.Duration(days) * 24 * time.Hour)
	deliveries, err := st.ListDeliveriesSince(ctx, ch, since, 3000)
	if err != nil {
		return nil, err
	}
	rep := &ComedyReport{
		Days:            days,
		TotalDeliveries: len(deliveries),
		TriggerCounts:   make(map[string]int),
	}
	if len(deliveries) == 0 {
		return rep, nil
	}

	// Group deliveries by channel so we load and discard one channel's messages at a time (5-10x lower RAM).
	type scoredDelivery struct {
		d   store.DeliveryRow
		raw string
		tk  string
	}
	byChan := make(map[model.ChannelID][]scoredDelivery)
	var chanOrder []model.ChannelID
	openerCnt := make(map[string]int)
	stickerCnt := make(map[string]int)

	for _, d := range deliveries {
		var plan model.TurnPlan
		if json.Unmarshal([]byte(d.PlanJSON), &plan) != nil {
			continue
		}
		rep.TriggerCounts[plan.TriggerKind]++
		if plan.StickerIntent != "" {
			rep.StickerCount++
			stickerCnt[plan.StickerIntent]++
		}
		if plan.ReactEmoji != "" {
			rep.ReactCount++
		}
		if plan.StealMediaID != "" {
			rep.StealCount++
		}
		if len(plan.DirectMedia) > 0 {
			rep.MediaCount++
		}
		raw := strings.TrimSpace(plan.RawText)
		if raw == "" || plan.Advisory {
			continue
		}
		if fields := strings.Fields(raw); len(fields) > 0 {
			openerCnt[util.ClipRunes(fields[0], 8)]++
		}
		if _, exists := byChan[d.ChannelID]; !exists {
			chanOrder = append(chanOrder, d.ChannelID)
		}
		byChan[d.ChannelID] = append(byChan[d.ChannelID], scoredDelivery{d: d, raw: raw, tk: plan.TriggerKind})
	}

	var samples []ComedySample
	for _, cid := range chanOrder {
		msgs, _ := st.ListMessagesRange(ctx, cid, since.Add(-5*time.Minute), 12000)
		for _, item := range byChan[cid] {
			score, before, afterHits := scoreReplyWindow(item.raw, item.d.CreatedAt, msgs)
			samples = append(samples, ComedySample{
				ChannelID:   item.d.ChannelID,
				TriggerKind: item.tk,
				Score:       score,
				BotText:     util.ClipSingleLine(item.raw, 90),
				BeforeText:  before,
				AfterHits:   afterHits,
				CreatedAt:   time.UnixMilli(item.d.CreatedAt),
			})
		}
	}

	rep.TopOpeners = sortKeyCounts(openerCnt, 12)
	rep.TopStickers = sortKeyCounts(stickerCnt, 12)

	// Single sort: descending by score (and newest first within ties). TopHits come from the front;
	// TopFlops come from the negative tail (most negative first, newest first within ties).
	slices.SortFunc(samples, func(a, b ComedySample) int {
		return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(b.CreatedAt.UnixMilli(), a.CreatedAt.UnixMilli()))
	})
	for _, s := range samples {
		if s.Score <= 0 || len(rep.TopHits) >= topN {
			break
		}
		rep.TopHits = append(rep.TopHits, s)
	}
	var negs []ComedySample
	for i := len(samples) - 1; i >= 0 && samples[i].Score < 0; i-- {
		negs = append(negs, samples[i])
	}
	slices.SortFunc(negs, func(a, b ComedySample) int {
		return cmp.Or(cmp.Compare(a.Score, b.Score), cmp.Compare(b.CreatedAt.UnixMilli(), a.CreatedAt.UnixMilli()))
	})
	if len(negs) > topN {
		negs = negs[:topN]
	}
	rep.TopFlops = negs
	return rep, nil
}

func scoreReplyWindow(botText string, sentMs int64, msgs []store.GazetteMessageRow) (score int, before string, afterHits []string) {
	if len(msgs) == 0 {
		return 0, "", nil
	}
	normBot := strings.ToLower(strings.TrimSpace(botText))
	botRunes := []rune(normBot)
	echoPrefix := ""
	if len(botRunes) >= 6 {
		echoPrefix = string(botRunes[:min(len(botRunes), 10)])
	}
	// Binary search first message >= sentMs - 60s
	lo, _ := slices.BinarySearchFunc(msgs, sentMs-60_000, func(m store.GazetteMessageRow, target int64) int {
		return cmp.Compare(m.CreatedAt, target)
	})
	var seenPos, seenNeg, seenEcho map[string]bool
	for i := lo; i < len(msgs); i++ {
		m := msgs[i]
		if m.CreatedAt > sentMs+90_000 {
			break
		}
		if m.FromBot || m.SenderID == "system" {
			continue
		}
		txt := strings.TrimSpace(m.PlainText)
		if txt == "" {
			continue
		}
		if m.CreatedAt <= sentMs {
			before = util.ClipSingleLine(m.SenderName+": "+txt, 80)
			continue
		}
		low := strings.ToLower(txt)
		if echoPrefix != "" && strings.Contains(low, echoPrefix) && !seenEcho[m.SenderID] {
			if seenEcho == nil {
				seenEcho = make(map[string]bool, 4)
			}
			seenEcho[m.SenderID] = true
			score += 3
			afterHits = append(afterHits, "+1复读: "+util.ClipSingleLine(txt, 40))
			continue
		}
		if util.ContainsAny(low, comedyNegKWs...) && !seenNeg[m.SenderID] {
			if seenNeg == nil {
				seenNeg = make(map[string]bool, 4)
			}
			seenNeg[m.SenderID] = true
			score -= 3
			afterHits = append(afterHits, "负面: "+util.ClipSingleLine(txt, 40))
			continue
		}
		if (low == "6" || low == "666" || util.ContainsAny(low, comedyPosKWs...)) && !seenPos[m.SenderID] {
			if seenPos == nil {
				seenPos = make(map[string]bool, 4)
			}
			seenPos[m.SenderID] = true
			score += 2
			afterHits = append(afterHits, "爆笑: "+util.ClipSingleLine(txt, 40))
		}
	}
	return score, before, afterHits
}

func sortKeyCounts(m map[string]int, limit int) []KeyCount {
	out := make([]KeyCount, 0, len(m))
	for k, c := range m {
		if k != "" && c > 0 {
			out = append(out, KeyCount{Key: k, Count: c})
		}
	}
	slices.SortFunc(out, func(a, b KeyCount) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Key, b.Key))
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Format renders a concise human-readable comedy feedback report for CLI inspection.
func (r *ComedyReport) Format() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "=== Fatfish Comedy Report (last %d days, %d deliveries) ===\n", r.Days, r.TotalDeliveries)
	n := max(r.TotalDeliveries, 1)
	fmt.Fprintf(&sb, "Stickers: %d (%.1f%%) | Reacts: %d | Steals: %d | DirectMedia: %d\n",
		r.StickerCount, float64(r.StickerCount)*100/float64(n), r.ReactCount, r.StealCount, r.MediaCount)
	if len(r.TriggerCounts) > 0 {
		tcs := sortKeyCounts(r.TriggerCounts, 16)
		parts := make([]string, len(tcs))
		for i, kv := range tcs {
			parts[i] = fmt.Sprintf("%s=%d", kv.Key, kv.Count)
		}
		sb.WriteString("Triggers: " + strings.Join(parts, ", ") + "\n")
	}
	if len(r.TopOpeners) > 0 {
		parts := make([]string, len(r.TopOpeners))
		for i, kv := range r.TopOpeners {
			parts[i] = fmt.Sprintf("%s(%d)", kv.Key, kv.Count)
		}
		sb.WriteString("Top Openers: " + strings.Join(parts, "  ") + "\n")
	}
	if len(r.TopStickers) > 0 {
		parts := make([]string, len(r.TopStickers))
		for i, kv := range r.TopStickers {
			parts[i] = fmt.Sprintf("%s(%d)", kv.Key, kv.Count)
		}
		sb.WriteString("Top Stickers: " + strings.Join(parts, "  ") + "\n")
	}
	if len(r.TopHits) > 0 {
		sb.WriteString("\n--- Top Comedy Hits ---\n")
		for i, s := range r.TopHits {
			fmt.Fprintf(&sb, "%2d. [+%d | %s] %s\n", i+1, s.Score, s.TriggerKind, s.BotText)
			if s.BeforeText != "" {
				fmt.Fprintf(&sb, "    before: %s\n", s.BeforeText)
			}
			if len(s.AfterHits) > 0 {
				fmt.Fprintf(&sb, "    after : %s\n", strings.Join(s.AfterHits, " | "))
			}
		}
	}
	if len(r.TopFlops) > 0 {
		sb.WriteString("\n--- Top Flops / Annoyance ---\n")
		for i, s := range r.TopFlops {
			fmt.Fprintf(&sb, "%2d. [%d | %s] %s\n", i+1, s.Score, s.TriggerKind, s.BotText)
			if len(s.AfterHits) > 0 {
				fmt.Fprintf(&sb, "    after : %s\n", strings.Join(s.AfterHits, " | "))
			}
		}
	}
	return sb.String()
}
