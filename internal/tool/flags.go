package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

// FlagArgs defines flat, $ref-free parameters for recording or inspecting channel-scoped member flags.
type FlagArgs struct {
	Action     string `json:"action" jsonschema:"required,enum=record,enum=list,enum=bust"`
	Member     string `json:"member,omitempty" jsonschema_description:"Member name/ID (default sender)"`
	Quote      string `json:"quote,omitempty" jsonschema_description:"Vow/flag quote (for record)"`
	Category   string `json:"category,omitempty" jsonschema:"enum=sleep,enum=spend,enum=trade,enum=quit,enum=goal,enum=general"`
	Keyword    string `json:"keyword,omitempty" jsonschema_description:"Bust keyword (item/game/stock)"`
	CheckHours int    `json:"check_hours,omitempty" jsonschema_description:"Check delay hours (default 72; 0=sleep)"`
	ID         int64  `json:"id,omitempty" jsonschema_description:"Flag ID (for bust)"`
}

// FlagTool manages strictly channel-scoped member flags & boomerangs.
type FlagTool struct {
	store *store.Store
}

func NewFlagTool(st *store.Store) *FlagTool { return &FlagTool{store: st} }
func (t *FlagTool) Name() string            { return "flag" }
func (t *FlagTool) ReadOnly() bool          { return false }
func (t *FlagTool) Description() string {
	return "Record, list, or bust channel-scoped member vows/flags (sleep/spend/trade/quit/goal)."
}
func (t *FlagTool) ReadOnlyArgs(args FlagArgs) bool { return normAction(args.Action) == "list" }

func (t *FlagTool) Execute(ctx context.Context, tc ToolContext, args FlagArgs) (ToolResult, error) {
	if t.store == nil {
		return ToolResult{}, errors.New("flag: store unavailable")
	}
	now := time.Now()
	switch normAction(args.Action) {
	case "list", "":
		flags, err := t.store.ListChannelFlags(ctx, tc.ChannelID, "", 15)
		if err != nil {
			return ToolResult{}, err
		}
		if len(flags) == 0 {
			return ToolResult{TextForLLM: "(本群目前还没有记录过立 Flag 小本本)"}, nil
		}
		lines := make([]string, 0, len(flags))
		for _, f := range flags {
			lines = append(lines, fmt.Sprintf("- #%d [%s/%s] %s (%s): 「%s」",
				f.ID, f.Status, f.Category, f.MemberName, f.CreatedAt.Format("01-02 15:04"), util.ClipRunes(f.Quote, 48)))
		}
		return ToolResult{TextForLLM: "本群 Flag 小本本：\n" + strings.Join(lines, "\n")}, nil
	case "record":
		quote := strings.TrimSpace(args.Quote)
		if quote == "" {
			return ToolResult{}, errors.New("flag.record requires quote")
		}
		memberID, memberName := tc.SenderID, cmp.Or(tc.SenderName, tc.SenderID)
		if raw := strings.TrimSpace(args.Member); raw != "" && raw != tc.SenderID && raw != tc.SenderName {
			ids, err := t.store.ResolveMembersByAlias(ctx, tc.ChannelID, raw)
			if err != nil {
				return ToolResult{}, err
			}
			if len(ids) == 0 {
				return ToolResult{}, fmt.Errorf("flag.record: 本群未找到成员 %q，请提供准确的群昵称或成员 ID", raw)
			}
			if len(ids) > 1 {
				names := make([]string, 0, min(len(ids), 5))
				for _, id := range ids[:min(len(ids), 5)] {
					if n, nerr := t.store.GetMemberName(ctx, tc.ChannelID, id); nerr == nil && n != "" {
						names = append(names, fmt.Sprintf("%s(%s)", n, id))
					} else {
						names = append(names, id)
					}
				}
				return ToolResult{}, fmt.Errorf("flag.record: 成员 %q 匹配到多位群友（%s），请指定更精确的昵称或 ID", raw, strings.Join(names, "、"))
			}
			memberID = ids[0]
			if n, nerr := t.store.GetMemberName(ctx, tc.ChannelID, memberID); nerr == nil && n != "" {
				memberName = n
			} else {
				memberName = raw
			}
		}
		cat := cmp.Or(normAction(args.Category), "general")
		var checkAfter time.Time
		expires := now.Add(10 * 24 * time.Hour)
		if cat == "sleep" {
			expires = now.Add(48 * time.Hour)
		} else {
			hrs := cmp.Or(max(args.CheckHours, 0), 72)
			hrs = min(hrs, 24*14)
			checkAfter = now.Add(time.Duration(hrs) * time.Hour)
			expires = now.Add(14 * 24 * time.Hour)
		}
		rec := &model.MemberFlag{
			ChannelID:    tc.ChannelID,
			MemberID:     memberID,
			MemberName:   memberName,
			Quote:        util.ClipRunes(quote, 80),
			Category:     cat,
			Keyword:      strings.TrimSpace(args.Keyword),
			Status:       "active",
			CheckAfterAt: checkAfter,
			ExpiresAt:    expires,
			CreatedAt:    now,
		}
		added, err := t.store.AddMemberFlag(ctx, rec, 30)
		if err != nil {
			return ToolResult{}, err
		}
		if !added {
			return textf("%s 近期同类型 Flag 已记在小本本里了。", memberName)
		}
		return ToolResult{
			TextForLLM: fmt.Sprintf("已把本群 %s 的 Flag #%d（%s）记进小本本：「%s」。仅本群可见。", memberName, rec.ID, cat, rec.Quote),
			SideEffect: fmt.Sprintf("flag.record(#%d,%s)", rec.ID, cat),
		}, nil
	case "bust":
		if args.ID <= 0 {
			return ToolResult{}, errors.New("flag.bust requires id")
		}
		n, err := t.store.MarkChannelFlagStatus(ctx, tc.ChannelID, args.ID, "busted", now)
		if err != nil {
			return ToolResult{}, err
		}
		if n == 0 {
			return ToolResult{TextForLLM: fmt.Sprintf("本群未找到编号为 #%d 的 Flag。", args.ID)}, nil
		}
		return ToolResult{
			TextForLLM: fmt.Sprintf("已将 Flag #%d 标记为当场破功（busted）。", args.ID),
			SideEffect: fmt.Sprintf("flag.bust(#%d)", args.ID),
		}, nil
	default:
		return ToolResult{}, fmt.Errorf("unsupported flag action %q", args.Action)
	}
}
