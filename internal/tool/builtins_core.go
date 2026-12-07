package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/iMMIQ/fatfish/internal/cron"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
)

func textf(format string, a ...any) (ToolResult, error) {
	return ToolResult{TextForLLM: fmt.Sprintf(format, a...)}, nil
}

func isListAction(a string) bool { return strings.EqualFold(strings.TrimSpace(a), "list") }

func optPrefixed(v, prefix string) string {
	if v == "" {
		return ""
	}
	return prefix + v
}

func cooldownLabel(cd int, zero, prefix string) string {
	if cd > 0 {
		return fmt.Sprintf("%s=%dm", prefix, cd)
	}
	return zero
}

// --- 1. recall ---

type RecallArgs struct {
	Mode   string `json:"mode" jsonschema:"required,enum=recent,enum=raw,enum=memory,description=Retrieval mode: recent (latest raw messages), raw (FTS5 keyword/sender/date search), memory (L1 episodes + L2 profiles/lore/notes/digests)"`
	Query  string `json:"query,omitempty" jsonschema:"description=Search keywords or semantic question"`
	Sender string `json:"sender,omitempty" jsonschema:"description=Optional member nickname, historical alias, or member ID"`
	Since  string `json:"since,omitempty" jsonschema:"description=Optional inclusive start date/time filter (YYYY-MM-DD, YYYY-MM-DD HH:MM, or RFC3339)"`
	Until  string `json:"until,omitempty" jsonschema:"description=Optional inclusive end date/time filter (YYYY-MM-DD, YYYY-MM-DD HH:MM, or RFC3339)"`
	Limit  int    `json:"limit,omitempty" jsonschema:"description=Max items to return (default 15, max 50)"`
}

type RecallTool struct{ funcTool[RecallArgs] }

func NewRecallTool(mem *memory.Service) *RecallTool {
	return &RecallTool{newTool("recall",
		"Search current channel history, member aliases, date ranges, episodic memories, profiles, lore, notes, and daily digests.",
		true,
		func(ctx context.Context, tc ToolContext, args RecallArgs) (ToolResult, error) {
			res, err := mem.Recall(ctx, memory.RecallOptions{
				ChannelID: tc.ChannelID, Mode: args.Mode, Query: args.Query, Sender: args.Sender,
				SinceMs: parseOptionalTimeMs(args.Since, false), UntilMs: parseOptionalTimeMs(args.Until, true), Limit: args.Limit,
			})
			if err != nil {
				return ToolResult{}, err
			}
			return ToolResult{TextForLLM: res.Summary}, nil
		},
	)}
}

func parseOptionalTimeMs(raw string, endOfDay bool) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UnixMilli()
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			if layout == "2006-01-02" && endOfDay {
				t = t.Add(24*time.Hour - time.Millisecond)
			}
			return t.UnixMilli()
		}
	}
	return 0
}

// --- 2. note ---

type NoteArgs struct {
	Action  string `json:"action" jsonschema:"required,enum=save,enum=list,enum=delete,description=Operation to perform"`
	Key     string `json:"key,omitempty" jsonschema:"description=Short unique key for save/delete"`
	Content string `json:"content,omitempty" jsonschema:"description=Note content for save"`
	Pinned  *bool  `json:"pinned,omitempty" jsonschema:"description=Pin into segment memory snapshot (default true)"`
}

type NoteTool struct{ dynFuncTool[NoteArgs] }

func NewNoteTool(st *store.Store) *NoteTool {
	return &NoteTool{newDynTool("note",
		"Save, list, or delete explicit channel-scoped facts and pinned notes (max 50 per channel).",
		func(a NoteArgs) bool { return isListAction(a.Action) },
		func(ctx context.Context, tc ToolContext, args NoteArgs) (ToolResult, error) {
			switch strings.ToLower(strings.TrimSpace(args.Action)) {
			case "save":
				key, content := strings.TrimSpace(args.Key), strings.TrimSpace(args.Content)
				if key == "" || content == "" {
					return ToolResult{}, errors.New("note.save requires key and content")
				}
				pinned := args.Pinned == nil || *args.Pinned
				if err := st.SaveNote(ctx, model.Note{
					ChannelID: tc.ChannelID, Key: key, Content: content, AuthorID: tc.SenderID, Pinned: pinned,
				}, 50); err != nil {
					return ToolResult{}, err
				}
				return textf("Saved note %q (pinned=%v).", args.Key, pinned)

			case "list":
				notes, err := st.ListNotes(ctx, tc.ChannelID, false)
				if err != nil {
					return ToolResult{}, err
				}
				if len(notes) == 0 {
					return ToolResult{TextForLLM: "(no notes saved in this channel)"}, nil
				}
				lines := make([]string, len(notes))
				for i, n := range notes {
					tag := ""
					if n.Pinned {
						tag = "[pinned] "
					}
					lines[i] = fmt.Sprintf("- %s%s: %s", tag, n.Key, n.Content)
				}
				return ToolResult{TextForLLM: strings.Join(lines, "\n")}, nil

			case "delete":
				key := strings.TrimSpace(args.Key)
				if key == "" {
					return ToolResult{}, errors.New("note.delete requires key")
				}
				deleted, err := st.DeleteNote(ctx, tc.ChannelID, key)
				if err != nil {
					return ToolResult{}, err
				}
				if !deleted {
					return textf("Note %q not found.", args.Key)
				}
				return textf("Deleted note %q.", args.Key)

			default:
				return ToolResult{}, fmt.Errorf("unsupported note action %q", args.Action)
			}
		},
	)}
}

// --- 7. schedule ---

type ScheduleArgs struct {
	Action         string  `json:"action" jsonschema:"required,enum=create,enum=list,enum=cancel,description=Action to perform"`
	Kind           string  `json:"kind,omitempty" jsonschema:"enum=once,enum=cron,enum=price_alert,description=Task kind: once (one-shot reminder), cron (recurring schedule), or price_alert (zero-LLM market price/change trigger)"`
	RunAt          string  `json:"run_at,omitempty" jsonschema:"description=Time for once schedule (RFC3339, YYYY-MM-DD HH:MM, or duration like 30m)"`
	CronExpr       string  `json:"cron_expr,omitempty" jsonschema:"description=Standard 5-field cron expression (minimum interval 5m)"`
	MarketDaysOnly string  `json:"market_days_only,omitempty" jsonschema:"enum=none,enum=cn,enum=hk,enum=us,description=Optional trading-day filter for cron market briefings (skips weekends and market holidays)"`
	Symbol         string  `json:"symbol,omitempty" jsonschema:"description=Ticker or name for kind=price_alert e.g. usNVDA, sh600519, BTC, 黄金, 茅台"`
	Condition      string  `json:"condition,omitempty" jsonschema:"enum=above,enum=below,enum=pct_up,enum=pct_down,enum=pct_abs,description=Trigger condition for kind=price_alert: above/below price, or pct_up/pct_down/pct_abs daily % move"`
	Threshold      float64 `json:"threshold,omitempty" jsonschema:"description=Target price (for above/below) or % magnitude e.g. 3.0 for 3% move (for pct_*)"`
	CooldownMin    int     `json:"cooldown_min,omitempty" jsonschema:"description=For kind=price_alert: 0 (default) auto-disables after one trigger; >0 repeats with cooldown minutes"`
	Prompt         string  `json:"prompt,omitempty" jsonschema:"description=Reminder prompt or alert note to trigger in this channel"`
	ID             int64   `json:"id,omitempty" jsonschema:"description=Schedule or price_alert ID for cancel (set kind=price_alert to cancel a price alert)"`
}

type ScheduleTool struct{ dynFuncTool[ScheduleArgs] }

func NewScheduleTool(sc *cron.Scheduler, st *store.Store) *ScheduleTool {
	return &ScheduleTool{newDynTool("schedule",
		"Create, list, or cancel channel-scoped one-shot/cron reminders (with optional CN/HK/US trading-day filter) and zero-LLM market price/change alerts.",
		func(a ScheduleArgs) bool { return isListAction(a.Action) },
		func(ctx context.Context, tc ToolContext, args ScheduleArgs) (ToolResult, error) {
			isPriceAlert := strings.EqualFold(strings.TrimSpace(args.Kind), "price_alert")
			switch strings.ToLower(strings.TrimSpace(args.Action)) {
			case "create":
				if isPriceAlert {
					a, err := sc.CreatePriceAlert(ctx, tc.ChannelID, tc.SenderID, args.Symbol, args.Condition, args.Threshold, args.CooldownMin, args.Prompt)
					if err != nil {
						return ToolResult{}, err
					}
					return textf("Created price alert #%d: %s (%s, market=%s) %s %g (%s)",
						a.ID, a.DisplayName, a.Symbol, a.Market, a.Condition, a.Threshold, cooldownLabel(a.CooldownMin, "one-shot", "cooldown"))
				}
				item, err := sc.CreateScheduleWithMarket(ctx, tc.ChannelID, tc.SenderID, args.Kind, args.CronExpr, args.RunAt, args.Prompt, args.MarketDaysOnly)
				if err != nil {
					return ToolResult{}, err
				}
				return textf("Created schedule #%d (%s%s), next run: %s",
					item.ID, item.Kind, optPrefixed(item.MarketDaysOnly, ", market_days_only="), item.NextRunAt.Format(time.RFC3339))

			case "list":
				list, err := st.ListSchedules(ctx, tc.ChannelID, true)
				if err != nil {
					return ToolResult{}, err
				}
				alerts, _ := st.ListPriceAlerts(ctx, tc.ChannelID, true)
				if len(list) == 0 && len(alerts) == 0 {
					return ToolResult{TextForLLM: "(no active schedules or price alerts in this channel)"}, nil
				}
				lines := make([]string, 0, len(list)+len(alerts))
				for _, item := range list {
					lines = append(lines, fmt.Sprintf("schedule #%d [%s %s%s] next=%s creator=%s prompt=%q",
						item.ID, item.Kind, item.CronExpr, optPrefixed(item.MarketDaysOnly, " mkt="), item.NextRunAt.Format("2006-01-02 15:04"), item.CreatorID, item.Prompt))
				}
				for _, a := range alerts {
					lines = append(lines, fmt.Sprintf("price_alert #%d [%s (%s) %s %g %s] creator=%s prompt=%q",
						a.ID, a.DisplayName, a.Symbol, a.Condition, a.Threshold, cooldownLabel(a.CooldownMin, "once", "cd"), a.CreatorID, a.Prompt))
				}
				return ToolResult{TextForLLM: strings.Join(lines, "\n")}, nil

			case "cancel":
				if args.ID <= 0 {
					return ToolResult{}, errors.New("schedule.cancel requires positive id")
				}
				label, cancelFn := "schedule", st.CancelSchedule
				if isPriceAlert {
					label, cancelFn = "price alert", st.CancelPriceAlert
				}
				ok, err := cancelFn(ctx, tc.ChannelID, args.ID, tc.SenderID, tc.IsAdmin)
				if err != nil {
					return ToolResult{}, err
				}
				if !ok {
					return textf("%s%s #%d not found or permission denied.", strings.ToUpper(label[:1]), label[1:], args.ID)
				}
				return textf("Cancelled %s #%d.", label, args.ID)

			default:
				return ToolResult{}, fmt.Errorf("unsupported schedule action %q", args.Action)
			}
		},
	)}
}

// --- 8. send_sticker ---

type SendStickerArgs struct {
	Query  string `json:"query" jsonschema:"required,description=Desired sticker mood, caption, or visual description"`
	PackID string `json:"pack_id,omitempty" jsonschema:"description=Optional sticker pack filter"`
}

type SendStickerTool struct{ funcTool[SendStickerArgs] }

func NewSendStickerTool(eng *sticker.Engine, st *store.Store) *SendStickerTool {
	return &SendStickerTool{newTool("send_sticker",
		"Explicitly search and send a matching sticker image from the indexed sticker pack.",
		false,
		func(ctx context.Context, tc ToolContext, args SendStickerArgs) (ToolResult, error) {
			if eng == nil {
				return ToolResult{}, errors.New("sticker engine is disabled")
			}
			hit, err := eng.PickOne(ctx, sticker.SearchOptions{
				ChannelID: tc.ChannelID, Query: args.Query, PackID: args.PackID, ExplicitLookup: true,
			})
			if err != nil {
				return ToolResult{}, err
			}
			if hit == nil {
				return ToolResult{TextForLLM: "No matching sticker found."}, nil
			}
			raw, err := eng.ReadStickerFile(hit.Sticker)
			if err != nil {
				return ToolResult{}, err
			}
			_ = st.RecordStickerUse(ctx, tc.ChannelID, hit.Sticker.StickerID)
			return ToolResult{
				TextForLLM: fmt.Sprintf("Selected sticker %s (%s).", hit.Sticker.StickerID, hit.Sticker.ContentText),
				DirectMedia: []model.DirectMedia{{
					Data: raw, MimeType: sticker.MimeTypeFor(hit.Sticker),
					Filename: hit.Sticker.StickerID + cmp.Or(filepath.Ext(hit.Sticker.RelPath), ".png"),
				}},
			}, nil
		},
	)}
}

// --- 9. send_media ---

type SendMediaArgs struct {
	MediaID string `json:"media_id" jsonschema:"required,description=Short channel-scoped media_id (e.g. m_0042) from this channel's history"`
}

type SendMediaTool struct{ funcTool[SendMediaArgs] }

func NewSendMediaTool(st *store.Store) *SendMediaTool {
	return &SendMediaTool{newTool("send_media",
		"Re-send a previously visible image from the current channel using its short media_id.",
		false,
		func(ctx context.Context, tc ToolContext, args SendMediaArgs) (ToolResult, error) {
			asset, err := st.GetMediaAsset(ctx, tc.ChannelID, strings.TrimSpace(args.MediaID))
			if err != nil {
				return ToolResult{}, fmt.Errorf("media_id %q not found in current channel", args.MediaID)
			}
			raw, mimeType, err := st.Blobs().ReadMediaBytes(asset.SHA256, asset.MimeType)
			if err != nil {
				return ToolResult{}, err
			}
			return ToolResult{
				TextForLLM:  fmt.Sprintf("Queued image %s for direct delivery.", asset.MediaID),
				DirectMedia: []model.DirectMedia{{Data: raw, MimeType: mimeType, MediaID: asset.MediaID, SHA256: asset.SHA256}},
			}, nil
		},
	)}
}

// --- 10. interact ---

type InteractArgs struct {
	Action        string `json:"action" jsonschema:"required,enum=poke,enum=react,enum=relay,description=Social interaction action"`
	EmojiID       string `json:"emoji_id,omitempty" jsonschema:"description=Platform emoji ID for react"`
	TargetChannel string `json:"target_channel,omitempty" jsonschema:"description=Target canonical channel_id for relay (admin + allowlist only)"`
	Text          string `json:"text,omitempty" jsonschema:"description=Message text for relay"`
}

type InteractTool struct {
	funcTool[InteractArgs]
	allowRelays atomic.Pointer[map[string]struct{}]
}

func (t *InteractTool) canRelay(target string) bool {
	if allow := t.allowRelays.Load(); allow != nil {
		_, ok := (*allow)[target]
		return ok
	}
	return false
}

func NewInteractTool(tr transport.Transport, allowRelayChannels []string) *InteractTool {
	t := &InteractTool{}
	t.UpdateAllowRelayChannels(allowRelayChannels)
	t.funcTool = newTool("interact",
		"Perform social interactions: poke the triggering sender (optional, max once per turn; do not call on every inbound poke since reverse-poke is automatic), react with an emoji on the trigger message, or relay (admin + allowlist only).",
		false,
		func(ctx context.Context, tc ToolContext, args InteractArgs) (ToolResult, error) {
			if tr == nil {
				return ToolResult{}, errors.New("transport unavailable")
			}
			switch strings.ToLower(strings.TrimSpace(args.Action)) {
			case "poke":
				if tc.PokedThisTurn != nil && !tc.PokedThisTurn.CompareAndSwap(false, true) {
					return ToolResult{}, errors.New("interact.poke is limited to at most once per turn")
				}
				pokeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				if err := tr.SendPoke(pokeCtx, tc.ChannelID, tc.SenderID); err != nil {
					return ToolResult{}, err
				}
				return ToolResult{TextForLLM: "Poked user.", SideEffect: "poke"}, nil

			case "react":
				emoji := strings.TrimSpace(args.EmojiID)
				if tc.TriggerMsgID == "" || emoji == "" {
					return ToolResult{}, errors.New("interact.react requires emoji_id and a trigger message")
				}
				if err := tr.SendReaction(ctx, tc.ChannelID, tc.TriggerMsgID, emoji); err != nil {
					return ToolResult{}, err
				}
				return ToolResult{TextForLLM: "Reacted with emoji " + args.EmojiID, SideEffect: "react"}, nil

			case "relay":
				target := strings.TrimSpace(args.TargetChannel)
				if !tc.IsAdmin {
					return ToolResult{}, errors.New("interact.relay is restricted to administrators")
				}
				if !t.canRelay(target) {
					return ToolResult{}, fmt.Errorf("interact.relay target %q is not in allow_relay_channels", target)
				}
				if strings.TrimSpace(args.Text) == "" {
					return ToolResult{}, errors.New("interact.relay requires text")
				}
				if _, err := tr.SendText(ctx, model.ChannelID(target), args.Text, transport.SendOptions{}); err != nil {
					return ToolResult{}, err
				}
				return ToolResult{TextForLLM: "Relayed message to " + target, SideEffect: "relay"}, nil

			default:
				return ToolResult{}, fmt.Errorf("unsupported interact action %q", args.Action)
			}
		},
	)
	return t
}

// UpdateAllowRelayChannels hot-reloads the allowed relay channel allowlist.
func (t *InteractTool) UpdateAllowRelayChannels(channels []string) {
	allow := make(map[string]struct{}, len(channels))
	for _, c := range channels {
		if s := strings.TrimSpace(c); s != "" {
			allow[s] = struct{}{}
		}
	}
	t.allowRelays.Store(&allow)
}
