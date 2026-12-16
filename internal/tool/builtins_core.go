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

type (
	RecallArgs struct {
		Mode   string `json:"mode" jsonschema:"required,enum=recent,enum=raw,enum=memory,description=Retrieval mode: recent (latest raw messages), raw (FTS5 keyword/sender/date search), memory (L1 episodes + L2 profiles/lore/notes/digests)"`
		Query  string `json:"query,omitempty" jsonschema:"description=Search keywords or semantic question"`
		Sender string `json:"sender,omitempty" jsonschema:"description=Optional member nickname, historical alias, or member ID"`
		Since  string `json:"since,omitempty" jsonschema:"description=Optional inclusive start date/time filter (YYYY-MM-DD, YYYY-MM-DD HH:MM, or RFC3339)"`
		Until  string `json:"until,omitempty" jsonschema:"description=Optional inclusive end date/time filter (YYYY-MM-DD, YYYY-MM-DD HH:MM, or RFC3339)"`
		Limit  int    `json:"limit,omitempty" jsonschema:"description=Max items to return (default 15, max 50)"`
	}
	RecallTool struct {
		funcTool[RecallArgs]
		loc atomic.Pointer[time.Location]
	}
	NoteArgs   struct {
		Action  string `json:"action" jsonschema:"required,enum=save,enum=list,enum=delete,description=Operation to perform"`
		Key     string `json:"key,omitempty" jsonschema:"description=Short unique key for save/delete"`
		Content string `json:"content,omitempty" jsonschema:"description=Note content for save"`
		Pinned  *bool  `json:"pinned,omitempty" jsonschema:"description=Pin into segment memory snapshot (default true)"`
	}
	NoteTool    struct{ dynFuncTool[NoteArgs] }
	ProfileArgs struct {
		Action  string `json:"action" jsonschema:"required,enum=view,enum=remember,enum=forget,enum=clear_boundary,description=Profile action: view (inspect member profile), remember (save/correct a durable trait or recent event), forget (remove matching facts/events/jokes), clear_boundary (clear quiet/dismissal flag)"`
		Member  string `json:"member,omitempty" jsonschema:"description=Optional member nickname or ID (defaults to current sender; non-admins can only edit their own profile)"`
		Slot    string `json:"slot,omitempty" jsonschema:"enum=base,enum=occupation,enum=expertise,enum=interest,enum=gear,enum=preference,enum=event,description=Fact slot for remember (use event for 1~2 week short-term plans)"`
		Content string `json:"content,omitempty" jsonschema:"description=Concise trait text for remember (<=20 chars) or keyword to remove for forget"`
	}
	ProfileTool struct{ dynFuncTool[ProfileArgs] }
	ScheduleArgs struct {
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
	ScheduleTool    struct{ dynFuncTool[ScheduleArgs] }
	SendStickerArgs struct {
		Query  string `json:"query" jsonschema:"required,description=Desired sticker mood, caption, or visual description"`
		PackID string `json:"pack_id,omitempty" jsonschema:"description=Optional sticker pack filter"`
	}
	SendStickerTool struct{ funcTool[SendStickerArgs] }
	SendMediaArgs   struct {
		MediaID string `json:"media_id" jsonschema:"required,description=Short channel-scoped media_id (e.g. m_0042) from this channel's history"`
	}
	SendMediaTool struct{ funcTool[SendMediaArgs] }
	InteractArgs  struct {
		Action        string `json:"action" jsonschema:"required,enum=poke,enum=react,enum=relay,description=Social interaction action"`
		EmojiID       string `json:"emoji_id,omitempty" jsonschema:"description=Platform emoji ID for react"`
		TargetChannel string `json:"target_channel,omitempty" jsonschema:"description=Target canonical channel_id for relay (admin + allowlist only)"`
		Text          string `json:"text,omitempty" jsonschema:"description=Message text for relay"`
	}
	InteractTool struct {
		funcTool[InteractArgs]
		allowRelays atomic.Pointer[map[string]struct{}]
	}
)

func textf(format string, a ...any) (ToolResult, error) {
	return ToolResult{TextForLLM: fmt.Sprintf(format, a...)}, nil
}
func normAction(a string) string     { return strings.ToLower(strings.TrimSpace(a)) }
func isListAction(a string) bool     { return normAction(a) == "list" }
func optPrefixed(v, p string) string { return condStr(v != "", p+v, "") }
func cooldownLabel(cd int, zero, prefix string) string {
	return condStr(cd > 0, fmt.Sprintf("%s=%dm", prefix, cd), zero)
}
func condStr(ok bool, t, f string) string {
	if ok {
		return t
	}
	return f
}
func sideEffectRes(text, effect string, err error) (ToolResult, error) {
	if err != nil {
		return ToolResult{}, err
	}
	return ToolResult{TextForLLM: text, SideEffect: effect}, nil
}

func NewRecallTool(mem *memory.Service) *RecallTool {
	t := &RecallTool{}
	t.funcTool = newTool("recall",
		"Search current channel history, member aliases, date ranges, episodic memories, profiles, lore, notes, and daily digests.", true,
		func(ctx context.Context, tc ToolContext, a RecallArgs) (ToolResult, error) {
			loc := cmp.Or(t.loc.Load(), time.Local)
			res, err := mem.Recall(ctx, memory.RecallOptions{
				ChannelID: tc.ChannelID, Mode: a.Mode, Query: a.Query, Sender: a.Sender,
				SinceMs: parseOptionalTimeMsLoc(a.Since, false, loc), UntilMs: parseOptionalTimeMsLoc(a.Until, true, loc), Limit: a.Limit,
			})
			return ToolResult{TextForLLM: res.Summary}, err
		})
	return t
}
func (t *RecallTool) SetLocation(loc *time.Location) {
	if t != nil && loc != nil {
		t.loc.Store(loc)
	}
}
func parseOptionalTimeMs(raw string, endOfDay bool) int64 {
	return parseOptionalTimeMsLoc(raw, endOfDay, time.Local)
}
func parseOptionalTimeMsLoc(raw string, endOfDay bool, loc *time.Location) int64 {
	loc = cmp.Or(loc, time.Local)
	if s := strings.TrimSpace(raw); s != "" {
		for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02"} {
			if t, err := time.ParseInLocation(layout, s, loc); err == nil {
				if layout == "2006-01-02" && endOfDay {
					t = t.Add(24*time.Hour - time.Millisecond)
				}
				return t.UnixMilli()
			}
		}
	}
	return 0
}
func NewNoteTool(st *store.Store) *NoteTool {
	return &NoteTool{newDynTool("note",
		"Save, list, or delete durable channel-scoped facts, checklists, watchlists, trip plans, and pinned red/black lists (max 50 per channel). Proactively save when members explicitly ask you to remember a group consensus, itinerary, or list.",
		func(a NoteArgs) bool { return isListAction(a.Action) },
		func(ctx context.Context, tc ToolContext, a NoteArgs) (ToolResult, error) {
			switch normAction(a.Action) {
			case "save":
				key, content := strings.TrimSpace(a.Key), strings.TrimSpace(a.Content)
				if key == "" || content == "" {
					return ToolResult{}, errors.New("note.save requires key and content")
				}
				pinned := a.Pinned == nil || *a.Pinned
				if err := st.SaveNote(ctx, model.Note{ChannelID: tc.ChannelID, Key: key, Content: content, AuthorID: tc.SenderID, Pinned: pinned}, 50); err != nil {
					return ToolResult{}, err
				}
				return textf("Saved note %q (pinned=%v).", a.Key, pinned)
			case "list":
				notes, err := st.ListNotes(ctx, tc.ChannelID, false)
				if err != nil || len(notes) == 0 {
					return ToolResult{TextForLLM: condStr(err == nil, "(no notes saved in this channel)", "")}, err
				}
				lines := make([]string, len(notes))
				for i, n := range notes {
					lines[i] = fmt.Sprintf("- %s%s: %s", condStr(n.Pinned, "[pinned] ", ""), n.Key, n.Content)
				}
				return ToolResult{TextForLLM: strings.Join(lines, "\n")}, nil
			case "delete":
				key := strings.TrimSpace(a.Key)
				if key == "" {
					return ToolResult{}, errors.New("note.delete requires key")
				}
				deleted, err := st.DeleteNote(ctx, tc.ChannelID, key)
				if err != nil {
					return ToolResult{}, err
				}
				return textf(condStr(deleted, "Deleted note %q.", "Note %q not found."), a.Key)
			default:
				return ToolResult{}, fmt.Errorf("unsupported note action %q", a.Action)
			}
		})}
}
func NewProfileTool(mem *memory.Service, st *store.Store) *ProfileTool {
	return &ProfileTool{newDynTool("profile",
		"View, explicitly correct, or forget channel-scoped member profile traits (base, occupation, expertise, interest, gear, preference, or short-term event). Non-admins may only edit their own profile; use when a member explicitly corrects a fact about themselves or asks you to forget something.",
		func(a ProfileArgs) bool { return normAction(a.Action) == "view" },
		func(ctx context.Context, tc ToolContext, a ProfileArgs) (ToolResult, error) {
			if mem == nil || st == nil {
				return ToolResult{}, errors.New("profile service unavailable")
			}
			act := normAction(a.Action)
			targetID := tc.SenderID
			if raw := strings.TrimSpace(a.Member); raw != "" && raw != tc.SenderID {
				ids, _ := st.ResolveMembersByAlias(ctx, tc.ChannelID, raw)
				if len(ids) == 1 {
					targetID = ids[0]
				} else if len(ids) > 1 {
					return textf("Ambiguous member %q matched %d members; specify exact ID.", raw, len(ids))
				} else {
					targetID = raw
				}
			}
			if strings.TrimSpace(targetID) == "" {
				return ToolResult{}, errors.New("profile requires a valid target member")
			}
			if act != "view" && targetID != tc.SenderID && !tc.IsAdmin {
				return ToolResult{}, errors.New("permission denied: non-admin members can only update or forget their own profile")
			}
			switch act {
			case "view":
				p, err := st.GetProfile(ctx, tc.ChannelID, targetID)
				if err != nil {
					return ToolResult{}, err
				}
				name, _ := st.GetMemberName(ctx, tc.ChannelID, targetID)
				card := memory.FormatMemberCard(*p, name)
				if card == "" {
					return textf("(no profile recorded yet for %s in this channel)", cmp.Or(name, targetID))
				}
				return ToolResult{TextForLLM: card}, nil
			case "remember":
				content := strings.TrimSpace(a.Content)
				if content == "" {
					return ToolResult{}, errors.New("profile.remember requires content")
				}
				if normAction(a.Slot) == "event" {
					if err := mem.AddProfileEvent(ctx, tc.ChannelID, targetID, content, 0, 14); err != nil {
						return ToolResult{}, err
					}
					return textf("Recorded recent event for %s: %s", targetID, content)
				}
				saved, err := mem.CorrectProfileFact(ctx, tc.ChannelID, targetID, a.Slot, content)
				if err != nil {
					return ToolResult{}, err
				}
				return textf("Updated profile for %s: %s", targetID, saved)
			case "forget":
				content := strings.TrimSpace(a.Content)
				if content == "" {
					return ToolResult{}, errors.New("profile.forget requires content keyword")
				}
				n, err := mem.ForgetProfileItem(ctx, tc.ChannelID, targetID, content)
				if err != nil {
					return ToolResult{}, err
				}
				return textf("Removed %d matching profile item(s) for %s.", n, targetID)
			case "clear_boundary":
				if err := mem.ClearMemberBoundary(ctx, tc.ChannelID, targetID); err != nil {
					return ToolResult{}, err
				}
				return textf("Cleared quiet boundary for %s.", targetID)
			default:
				return ToolResult{}, fmt.Errorf("unsupported profile action %q", a.Action)
			}
		})}
}
func NewScheduleTool(sc *cron.Scheduler, st *store.Store) *ScheduleTool {
	return &ScheduleTool{newDynTool("schedule",
		"Create, list, or cancel channel-scoped one-shot/cron reminders (with optional CN/HK/US trading-day filter) and zero-LLM market price/change alerts.",
		func(a ScheduleArgs) bool { return isListAction(a.Action) },
		func(ctx context.Context, tc ToolContext, a ScheduleArgs) (ToolResult, error) {
			isAlert := normAction(a.Kind) == "price_alert"
			switch normAction(a.Action) {
			case "create":
				if isAlert {
					al, err := sc.CreatePriceAlert(ctx, tc.ChannelID, tc.SenderID, a.Symbol, a.Condition, a.Threshold, a.CooldownMin, a.Prompt)
					if err != nil {
						return ToolResult{}, err
					}
					return textf("Created price alert #%d: %s (%s, market=%s) %s %g (%s)", al.ID, al.DisplayName, al.Symbol, al.Market, al.Condition, al.Threshold, cooldownLabel(al.CooldownMin, "one-shot", "cooldown"))
				}
				item, err := sc.CreateScheduleWithMarket(ctx, tc.ChannelID, tc.SenderID, a.Kind, a.CronExpr, a.RunAt, a.Prompt, a.MarketDaysOnly)
				if err != nil {
					return ToolResult{}, err
				}
				return textf("Created schedule #%d (%s%s), next run: %s", item.ID, item.Kind, optPrefixed(item.MarketDaysOnly, ", market_days_only="), item.NextRunAt.Format(time.RFC3339))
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
					lines = append(lines, fmt.Sprintf("schedule #%d [%s %s%s] next=%s creator=%s prompt=%q", item.ID, item.Kind, item.CronExpr, optPrefixed(item.MarketDaysOnly, " mkt="), item.NextRunAt.Format("2006-01-02 15:04"), item.CreatorID, item.Prompt))
				}
				for _, al := range alerts {
					lines = append(lines, fmt.Sprintf("price_alert #%d [%s (%s) %s %g %s] creator=%s prompt=%q", al.ID, al.DisplayName, al.Symbol, al.Condition, al.Threshold, cooldownLabel(al.CooldownMin, "once", "cd"), al.CreatorID, al.Prompt))
				}
				return ToolResult{TextForLLM: strings.Join(lines, "\n")}, nil
			case "cancel":
				if a.ID <= 0 {
					return ToolResult{}, errors.New("schedule.cancel requires positive id")
				}
				label, cancelFn := "schedule", st.CancelSchedule
				if isAlert {
					label, cancelFn = "price alert", st.CancelPriceAlert
				}
				ok, err := cancelFn(ctx, tc.ChannelID, a.ID, tc.SenderID, tc.IsAdmin)
				if err != nil {
					return ToolResult{}, err
				}
				if !ok {
					return textf("%s%s #%d not found or permission denied.", strings.ToUpper(label[:1]), label[1:], a.ID)
				}
				return textf("Cancelled %s #%d.", label, a.ID)
			default:
				return ToolResult{}, fmt.Errorf("unsupported schedule action %q", a.Action)
			}
		})}
}
func NewSendStickerTool(eng *sticker.Engine, st *store.Store) *SendStickerTool {
	return &SendStickerTool{newTool("send_sticker",
		"Explicitly search and send a matching sticker image from the indexed sticker pack.", false,
		func(ctx context.Context, tc ToolContext, a SendStickerArgs) (ToolResult, error) {
			if eng == nil {
				return ToolResult{}, errors.New("sticker engine is disabled")
			}
			hit, err := eng.PickOne(ctx, sticker.SearchOptions{ChannelID: tc.ChannelID, Query: a.Query, PackID: a.PackID, ExplicitLookup: true})
			if err != nil || hit == nil {
				return ToolResult{TextForLLM: condStr(err == nil, "No matching sticker found.", "")}, err
			}
			raw, err := eng.ReadStickerFile(hit.Sticker)
			if err != nil {
				return ToolResult{}, err
			}
			_ = st.RecordStickerUse(ctx, tc.ChannelID, hit.Sticker.StickerID)
			return ToolResult{
				TextForLLM:  fmt.Sprintf("Selected sticker %s (%s).", hit.Sticker.StickerID, hit.Sticker.ContentText),
				DirectMedia: []model.DirectMedia{{Data: raw, MimeType: sticker.MimeTypeFor(hit.Sticker), Filename: hit.Sticker.StickerID + cmp.Or(filepath.Ext(hit.Sticker.RelPath), ".png")}},
			}, nil
		})}
}
func NewSendMediaTool(st *store.Store) *SendMediaTool {
	return &SendMediaTool{newTool("send_media",
		"Re-send a previously visible image from the current channel using its short media_id.", false,
		func(ctx context.Context, tc ToolContext, a SendMediaArgs) (ToolResult, error) {
			asset, err := st.GetMediaAsset(ctx, tc.ChannelID, strings.TrimSpace(a.MediaID))
			if err != nil {
				return ToolResult{}, fmt.Errorf("media_id %q not found in current channel", a.MediaID)
			}
			raw, mimeType, err := st.Blobs().ReadMediaBytes(asset.SHA256, asset.MimeType)
			if err != nil {
				return ToolResult{}, err
			}
			return ToolResult{
				TextForLLM:  fmt.Sprintf("Queued image %s for direct delivery.", asset.MediaID),
				DirectMedia: []model.DirectMedia{{Data: raw, MimeType: mimeType, MediaID: asset.MediaID, SHA256: asset.SHA256}},
			}, nil
		})}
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
		"Perform social interactions: poke the triggering sender (optional, max once per turn; do not call on every inbound poke since reverse-poke is automatic), react with an emoji on the trigger message, or relay (admin + allowlist only).", false,
		func(ctx context.Context, tc ToolContext, a InteractArgs) (ToolResult, error) {
			if tr == nil {
				return ToolResult{}, errors.New("transport unavailable")
			}
			switch normAction(a.Action) {
			case "poke":
				if tc.PokedThisTurn != nil && !tc.PokedThisTurn.CompareAndSwap(false, true) {
					return ToolResult{}, errors.New("interact.poke is limited to at most once per turn")
				}
				pokeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				return sideEffectRes("Poked user.", "poke", tr.SendPoke(pokeCtx, tc.ChannelID, tc.SenderID))
			case "react":
				emoji := strings.TrimSpace(a.EmojiID)
				if tc.TriggerMsgID == "" || emoji == "" {
					return ToolResult{}, errors.New("interact.react requires emoji_id and a trigger message")
				}
				return sideEffectRes("Reacted with emoji "+a.EmojiID, "react", tr.SendReaction(ctx, tc.ChannelID, tc.TriggerMsgID, emoji))
			case "relay":
				target := strings.TrimSpace(a.TargetChannel)
				if !tc.IsAdmin {
					return ToolResult{}, errors.New("interact.relay is restricted to administrators")
				}
				if !t.canRelay(target) {
					return ToolResult{}, fmt.Errorf("interact.relay target %q is not in allow_relay_channels", target)
				}
				if strings.TrimSpace(a.Text) == "" {
					return ToolResult{}, errors.New("interact.relay requires text")
				}
				_, err := tr.SendText(ctx, model.ChannelID(target), a.Text, transport.SendOptions{})
				return sideEffectRes("Relayed message to "+target, "relay", err)
			default:
				return ToolResult{}, fmt.Errorf("unsupported interact action %q", a.Action)
			}
		})
	return t
}
func (t *InteractTool) UpdateAllowRelayChannels(channels []string) {
	allow := make(map[string]struct{}, len(channels))
	for _, c := range channels {
		if s := strings.TrimSpace(c); s != "" {
			allow[s] = struct{}{}
		}
	}
	t.allowRelays.Store(&allow)
}
