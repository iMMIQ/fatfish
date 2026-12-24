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
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

type (
	RecallArgs struct {
		Mode   string `json:"mode" jsonschema:"required,enum=recent,enum=raw,enum=memory" jsonschema_description:"recent|raw(FTS5)|memory(episodes/profiles/lore/notes/digests)"`
		Query  string `json:"query,omitempty" jsonschema_description:"Keywords or question"`
		Sender string `json:"sender,omitempty" jsonschema_description:"Member name, alias, or ID"`
		Since  string `json:"since,omitempty" jsonschema_description:"Start time (YYYY-MM-DD[ HH:MM] or RFC3339)"`
		Until  string `json:"until,omitempty" jsonschema_description:"End time (YYYY-MM-DD[ HH:MM] or RFC3339)"`
		Limit  int    `json:"limit,omitempty" jsonschema_description:"Max items (default 15, max 50)"`
	}
	RecallTool struct {
		funcTool[RecallArgs]
		loc atomic.Pointer[time.Location]
	}
	NoteArgs struct {
		Action  string `json:"action" jsonschema:"required,enum=save,enum=list,enum=delete"`
		Key     string `json:"key,omitempty" jsonschema_description:"Note key (save/delete)"`
		Content string `json:"content,omitempty" jsonschema_description:"Note content (save)"`
		Pinned  *bool  `json:"pinned,omitempty" jsonschema_description:"Pin in snapshot (default true)"`
	}
	NoteTool    struct{ dynFuncTool[NoteArgs] }
	ProfileArgs struct {
		Action  string `json:"action" jsonschema:"required,enum=view,enum=remember,enum=forget,enum=clear_boundary"`
		Member  string `json:"member,omitempty" jsonschema_description:"Member name/ID (default self; non-admins edit self only)"`
		Slot    string `json:"slot,omitempty" jsonschema:"enum=base,enum=occupation,enum=expertise,enum=interest,enum=gear,enum=preference,enum=event" jsonschema_description:"Slot for remember (event=1-2w)"`
		Content string `json:"content,omitempty" jsonschema_description:"Trait text (<=20 chars) or forget keyword"`
	}
	ProfileTool  struct{ dynFuncTool[ProfileArgs] }
	ScheduleArgs struct {
		Action         string  `json:"action" jsonschema:"required,enum=create,enum=list,enum=cancel"`
		Kind           string  `json:"kind,omitempty" jsonschema:"enum=once,enum=cron,enum=price_alert"`
		RunAt          string  `json:"run_at,omitempty" jsonschema_description:"Once time (RFC3339, YYYY-MM-DD HH:MM, or 30m)"`
		CronExpr       string  `json:"cron_expr,omitempty" jsonschema_description:"5-field cron (min 5m)"`
		MarketDaysOnly string  `json:"market_days_only,omitempty" jsonschema:"enum=none,enum=cn,enum=hk,enum=us" jsonschema_description:"Trading-day filter"`
		Symbol         string  `json:"symbol,omitempty" jsonschema_description:"Ticker/name for price_alert (e.g. usNVDA, sh600519, BTC, 黄金)"`
		Condition      string  `json:"condition,omitempty" jsonschema:"enum=above,enum=below,enum=pct_up,enum=pct_down,enum=pct_abs"`
		Threshold      float64 `json:"threshold,omitempty" jsonschema_description:"Target price or daily % move"`
		CooldownMin    int     `json:"cooldown_min,omitempty" jsonschema_description:"Cooldown minutes (0=one-shot)"`
		Prompt         string  `json:"prompt,omitempty" jsonschema_description:"Reminder/alert note"`
		ID             int64   `json:"id,omitempty" jsonschema_description:"Cancel ID (set kind=price_alert for alerts)"`
	}
	ScheduleTool    struct{ dynFuncTool[ScheduleArgs] }
	SendStickerArgs struct {
		Query  string `json:"query" jsonschema:"required" jsonschema_description:"Sticker mood, caption, or visual cue"`
		PackID string `json:"pack_id,omitempty" jsonschema_description:"Sticker pack filter"`
	}
	SendStickerTool struct{ funcTool[SendStickerArgs] }
	SendMediaArgs   struct {
		MediaID string `json:"media_id" jsonschema:"required" jsonschema_description:"Channel media_id (e.g. m_0042)"`
	}
	SendMediaTool struct{ funcTool[SendMediaArgs] }
	InteractArgs  struct {
		Action        string `json:"action" jsonschema:"required,enum=poke,enum=react,enum=relay"`
		EmojiID       string `json:"emoji_id,omitempty" jsonschema_description:"Emoji ID for react"`
		TargetChannel string `json:"target_channel,omitempty" jsonschema_description:"Target channel_id for relay (admin only)"`
		Text          string `json:"text,omitempty" jsonschema_description:"Message text for relay"`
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
		"Search channel history, aliases, date ranges, episodes, profiles, lore, notes, and digests.", true,
		func(ctx context.Context, tc ToolContext, a RecallArgs) (ToolResult, error) {
			loc := cmp.Or(t.loc.Load(), time.Local)
			res, err := mem.Recall(ctx, memory.RecallOptions{
				ChannelID: tc.ChannelID, Mode: a.Mode, Query: a.Query, Sender: a.Sender,
				SinceMs: parseOptionalTimeMsLoc(a.Since, false, loc), UntilMs: parseOptionalTimeMsLoc(a.Until, true, loc), Limit: a.Limit,
			})
			if err != nil {
				return ToolResult{}, err
			}
			if strings.TrimSpace(res.Summary) == "" {
				return ToolResult{TextForLLM: "(no matching history)"}, nil
			}
			return ToolResult{TextForLLM: netutil.WrapExternalData("channel_recall", res.Summary)}, nil
		})
	return t
}
func (t *RecallTool) SetLocation(loc *time.Location) {
	if t != nil && loc != nil {
		t.loc.Store(loc)
	}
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
		"Save/list/delete channel notes, checklists, trip plans, and pinned lists (max 50/channel).",
		func(a NoteArgs) bool { return isListAction(a.Action) },
		func(ctx context.Context, tc ToolContext, a NoteArgs) (ToolResult, error) {
			switch normAction(a.Action) {
			case "save":
				key := util.ClipRunes(util.SanitizePromptControlTags(netutil.SanitizeExternalDataContent(strings.TrimSpace(a.Key))), 64)
				content := util.ClipRunes(util.SanitizePromptControlTags(netutil.SanitizeExternalDataContent(strings.TrimSpace(a.Content))), 500)
				if key == "" || content == "" {
					return ToolResult{}, errors.New("note.save requires key and content")
				}
				if existing, err := st.GetNote(ctx, tc.ChannelID, key); err == nil && existing != nil && existing.AuthorID != "" && existing.AuthorID != tc.SenderID {
					if !tc.IsAdmin {
						return ToolResult{}, fmt.Errorf("permission denied: only the author or an admin can overwrite note %q", key)
					}
					if tc.TaintedByExternal {
						return ToolResult{}, fmt.Errorf("permission denied: cannot overwrite another member's note %q during a turn with external data", key)
					}
				}
				wantPinned := a.Pinned == nil || *a.Pinned
				pinned := wantPinned && tc.IsAdmin && !tc.TaintedByExternal && tc.SenderID != "system"
				if err := st.SaveNote(ctx, model.Note{ChannelID: tc.ChannelID, Key: key, Content: content, AuthorID: tc.SenderID, Pinned: pinned}, 50); err != nil {
					return ToolResult{}, err
				}
				if wantPinned && !pinned {
					return textf("Saved note %q (pinned=false; only direct admin turns can pin notes to the channel snapshot).", key)
				}
				return textf("Saved note %q (pinned=%v).", key, pinned)
			case "list":
				notes, err := st.ListNotes(ctx, tc.ChannelID, false)
				if err != nil || len(notes) == 0 {
					return ToolResult{TextForLLM: condStr(err == nil, "(no notes saved in this channel)", "")}, err
				}
				lines := make([]string, len(notes))
				for i, n := range notes {
					lines[i] = fmt.Sprintf("- %s%s: %s", condStr(n.Pinned, "[pinned] ", ""), n.Key, n.Content)
				}
				return ToolResult{TextForLLM: netutil.WrapExternalData("channel_notes", strings.Join(lines, "\n"))}, nil
			case "delete":
				key := strings.TrimSpace(a.Key)
				if key == "" {
					return ToolResult{}, errors.New("note.delete requires key")
				}
				existing, err := st.GetNote(ctx, tc.ChannelID, key)
				if err != nil || existing == nil {
					return textf("Note %q not found.", a.Key)
				}
				if existing.AuthorID != "" && existing.AuthorID != tc.SenderID {
					if !tc.IsAdmin {
						return ToolResult{}, fmt.Errorf("permission denied: only the author or an admin can delete note %q", key)
					}
					if tc.TaintedByExternal {
						return ToolResult{}, fmt.Errorf("permission denied: cannot delete another member's note %q during a turn with external data", key)
					}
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
		"View, correct, or forget channel member profile traits/events (non-admins edit self only).",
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
			if act != "view" && targetID != tc.SenderID {
				if !tc.IsAdmin {
					return ToolResult{}, errors.New("permission denied: non-admin members can only update or forget their own profile")
				}
				if tc.TaintedByExternal {
					return ToolResult{}, errors.New("permission denied: cannot modify another member's profile during a turn with external data; ask an admin to confirm directly")
				}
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
		"Create/list/cancel channel reminders (once/cron with optional CN/HK/US trading-day filter) and zero-LLM market price alerts.",
		func(a ScheduleArgs) bool { return isListAction(a.Action) },
		func(ctx context.Context, tc ToolContext, a ScheduleArgs) (ToolResult, error) {
			isAlert := normAction(a.Kind) == "price_alert"
			switch normAction(a.Action) {
			case "create":
				if tc.SenderID == "system" {
					return ToolResult{}, errors.New("schedule.create is not permitted from automated system/scheduled trigger turns")
				}
				cleanPrompt := util.ClipRunes(util.SanitizePromptControlTags(netutil.SanitizeExternalDataContent(strings.TrimSpace(a.Prompt))), 300)
				if isAlert {
					al, err := sc.CreatePriceAlert(ctx, tc.ChannelID, tc.SenderID, a.Symbol, a.Condition, a.Threshold, a.CooldownMin, cleanPrompt)
					if err != nil {
						return ToolResult{}, err
					}
					return textf("Created price alert #%d: %s (%s, market=%s) %s %g (%s)", al.ID, al.DisplayName, al.Symbol, al.Market, al.Condition, al.Threshold, cooldownLabel(al.CooldownMin, "one-shot", "cooldown"))
				}
				item, err := sc.CreateScheduleWithMarket(ctx, tc.ChannelID, tc.SenderID, a.Kind, a.CronExpr, a.RunAt, cleanPrompt, a.MarketDaysOnly)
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
				ok, err := cancelFn(ctx, tc.ChannelID, a.ID, tc.SenderID, tc.IsAdmin && !tc.TaintedByExternal)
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
		"Social actions: poke trigger sender (max 1/turn; auto reverse-poke already runs), react emoji, or admin relay.", false,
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
				if tc.TaintedByExternal {
					return ToolResult{}, errors.New("interact.relay is blocked in turns containing external/untrusted data; ask an admin to issue relay directly")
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
