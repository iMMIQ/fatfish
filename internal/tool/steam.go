package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/steam"
)

// SteamArgs defines flat, $ref-free parameters for the consolidated Steam historical-low & watchlist tool.
type SteamArgs struct {
	Action         string  `json:"action" jsonschema:"required,enum=lookup,enum=deals,enum=watch,enum=unwatch,enum=watchlist"`
	Query          string  `json:"query,omitempty" jsonschema_description:"Game name (CN/EN), Steam AppID, or store URL (for lookup/watch/unwatch)"`
	Mode           string  `json:"mode,omitempty" jsonschema:"enum=match_low,enum=new_low,enum=target_price,enum=discount_pct" jsonschema_description:"Watch alert mode (default match_low)"`
	TargetYuan     float64 `json:"target_yuan,omitempty" jsonschema_description:"Target price in CNY Yuan when mode=target_price"`
	MinDiscountPct int     `json:"min_discount_pct,omitempty" jsonschema_description:"Minimum discount percent (1-99) for watch(mode=discount_pct) or deals filter"`
	Note           string  `json:"note,omitempty" jsonschema_description:"Optional note for watch"`
	ID             int64   `json:"id,omitempty" jsonschema_description:"Watchlist ID (for unwatch)"`
	Limit          int     `json:"limit,omitempty" jsonschema_description:"Max deals to return (1-15, default 8)"`
}

// SteamTool provides Steam CN live pricing, historical-low queries, popular deals boards, and channel-scoped watchlists.
type SteamTool struct {
	svc *steam.Service
}

func NewSteamTool(svc *steam.Service) *SteamTool { return &SteamTool{svc: svc} }
func (t *SteamTool) Name() string                { return "steam" }
func (t *SteamTool) ReadOnly() bool              { return false }
func (t *SteamTool) Description() string {
	return "Query Steam CN live price & historical low (lookup), popular historical-low deals board (deals), or manage this channel's Steam price watchlist (watch/unwatch/watchlist). Sends Steam PNG cards automatically."
}
func (t *SteamTool) ReadOnlyArgs(args SteamArgs) bool {
	switch normAction(args.Action) {
	case "lookup", "deals", "watchlist", "":
		return true
	default:
		return false
	}
}

func (t *SteamTool) Execute(ctx context.Context, tc ToolContext, args SteamArgs) (ToolResult, error) {
	if t.svc == nil {
		return ToolResult{}, errors.New("steam service unavailable")
	}
	switch normAction(args.Action) {
	case "lookup":
		if strings.TrimSpace(args.Query) == "" {
			return ToolResult{}, errors.New("steam.lookup requires query (game name, AppID, or store URL)")
		}
		ev, cands, err := t.svc.Lookup(ctx, args.Query)
		if err != nil {
			return ToolResult{}, err
		}
		var b strings.Builder
		b.WriteString(ev.TextSummary())
		if ev.Game.ShortDesc != "" {
			b.WriteString("\n简介：" + ev.Game.ShortDesc)
		}
		if len(cands) > 1 {
			var alts []string
			for _, c := range cands {
				if c.AppID == ev.Game.AppID {
					continue
				}
				alts = append(alts, fmt.Sprintf("%s(%d)", c.Name, c.AppID))
				if len(alts) >= 3 {
					break
				}
			}
			if len(alts) > 0 {
				b.WriteString("\n其他候选：" + strings.Join(alts, " / "))
			}
		}
		wrapped := netutil.WrapExternalData("steam_store", b.String())
		res := ToolResult{TextForLLM: wrapped}
		if png, perr := t.svc.RenderGameCardPNG(ctx, *ev); perr == nil && len(png) > 0 {
			res.DirectMedia = []model.DirectMedia{{
				Data:     png,
				MimeType: "image/png",
				Filename: fmt.Sprintf("steam_%d.png", ev.Game.AppID),
				Caption:  ev.Game.NameCN,
			}}
			res.TextForLLM = "已生成并附带发送 Steam 价格与史低卡片 PNG，简短自然点评 1~2 句即可，不要复读图里所有数字。\n" + wrapped
		}
		return res, nil

	case "deals":
		deals, err := t.svc.FetchPopularDeals(ctx, args.Limit, -1, 0, args.MinDiscountPct, true)
		if err != nil {
			return ToolResult{}, err
		}
		if len(deals) == 0 {
			return ToolResult{TextForLLM: "当前未筛到符合口碑与折扣门槛的 Steam 热门史低游戏，可以稍后再试或放宽折扣条件。"}, nil
		}
		var lines []string
		strictCount := 0
		for _, d := range deals {
			if d.Status == steam.StatusNewLow || d.Status == steam.StatusMatchLow {
				strictCount++
			}
			lines = append(lines, "- "+d.TextSummary())
		}
		wrapped := netutil.WrapExternalData("steam_deals", strings.Join(lines, "\n"))
		res := ToolResult{TextForLLM: wrapped}
		sub := fmt.Sprintf("共 %d 款热门精选（其中 %d 款新/平史低）", len(deals), strictCount)
		if png, perr := t.svc.RenderDealsBoardPNG(ctx, "STEAM 国区热门史低速报", sub, deals); perr == nil && len(png) > 0 {
			res.DirectMedia = []model.DirectMedia{{
				Data:     png,
				MimeType: "image/png",
				Filename: "steam_deals.png",
				Caption:  "Steam 国区热门史低速报",
			}}
			res.TextForLLM = "已生成并附带发送《Steam 国区热门史低速报》PNG 卡片，挑 1~2 款亮点自然点评即可，不要复读整张表。\n" + wrapped
		}
		return res, nil

	case "watch":
		if strings.TrimSpace(args.Query) == "" {
			return ToolResult{}, errors.New("steam.watch requires query (game name, AppID, or store URL)")
		}
		w, ev, updated, err := t.svc.Watch(ctx, tc.ChannelID, tc.SenderID, cmp.Or(tc.SenderName, tc.SenderID),
			args.Query, args.Mode, args.TargetYuan, args.MinDiscountPct, args.Note)
		if err != nil {
			return ToolResult{}, err
		}
		verb := "已加入本群 Steam 史低蹲守清单"
		if updated {
			verb = "已更新本群 Steam 史低蹲守规则"
		}
		ruleDesc := formatWatchRule(w)
		msg := fmt.Sprintf("%s：#%d 《%s》(AppID %d)，条件：%s。后台将纯 Go 静默轮询，命中条件自动提醒（同一促销周期不重复刷屏）。\n当前行情：%s",
			verb, w.ID, w.GameName, w.AppID, ruleDesc, ev.TextSummary())
		return ToolResult{
			TextForLLM: netutil.WrapExternalData("steam_watch", msg),
			SideEffect: fmt.Sprintf("steam.watch(#%d,app=%d,%s)", w.ID, w.AppID, w.Mode),
		}, nil

	case "unwatch":
		n, err := t.svc.Unwatch(ctx, tc.ChannelID, args.ID, args.Query)
		if err != nil {
			return ToolResult{}, err
		}
		if n == 0 {
			return ToolResult{TextForLLM: "本群 Steam 蹲守清单里未找到匹配项（可用 watchlist 查看订阅 ID）。"}, nil
		}
		return ToolResult{
			TextForLLM: fmt.Sprintf("已从本群 Steam 蹲守清单移除 %d 条记录。", n),
			SideEffect: fmt.Sprintf("steam.unwatch(n=%d)", n),
		}, nil

	case "watchlist", "":
		watches, evals, err := t.svc.ListChannelWatches(ctx, tc.ChannelID)
		if err != nil {
			return ToolResult{}, err
		}
		if len(watches) == 0 {
			return ToolResult{TextForLLM: "本群目前还没有 Steam 史低蹲守游戏。群友可以说「帮我盯一下 XXX」随时添加。"}, nil
		}
		lines := make([]string, 0, len(watches))
		for _, w := range watches {
			line := fmt.Sprintf("- #%d 《%s》(AppID %d) | 条件：%s", w.ID, w.GameName, w.AppID, formatWatchRule(&w))
			if ev, ok := evals[w.AppID]; ok && ev.Game.FinalFen > 0 {
				line += fmt.Sprintf(" | 现价 %s (-%d%%, %s)", steam.FormatYuan(ev.Game.FinalFen), ev.Game.DiscountPct, ev.StatusLabel)
				if ev.EffLowFen > 0 {
					line += " / 史低 " + steam.FormatYuan(ev.EffLowFen)
				}
			}
			if w.CreatorName != "" {
				line += " | 蹲守人：" + w.CreatorName
			}
			lines = append(lines, line)
		}
		wrapped := netutil.WrapExternalData("steam_watchlist", strings.Join(lines, "\n"))
		res := ToolResult{TextForLLM: wrapped}
		if png, perr := t.svc.RenderWatchlistPNG(ctx, watches, evals); perr == nil && len(png) > 0 {
			res.DirectMedia = []model.DirectMedia{{
				Data:     png,
				MimeType: "image/png",
				Filename: "steam_watchlist.png",
				Caption:  "本群 Steam 史低蹲守清单",
			}}
			res.TextForLLM = "已生成并附带发送本群 Steam 蹲守清单 PNG 卡片，简短说明重点即可，不要逐条复读。\n" + wrapped
		}
		return res, nil

	default:
		return ToolResult{}, fmt.Errorf("steam: unknown action %q (use lookup|deals|watch|unwatch|watchlist)", args.Action)
	}
}

func formatWatchRule(w *model.SteamWatch) string {
	switch w.Mode {
	case steam.ModeNewLow:
		return "仅新史低提醒"
	case steam.ModeTargetPrice:
		return fmt.Sprintf("跌破 %s 提醒", steam.FormatYuan(w.TargetPriceFen))
	case steam.ModeDiscountPct:
		return fmt.Sprintf("折扣 ≥ -%d%% 提醒", w.MinDiscountPct)
	default:
		return "平史低或新史低提醒"
	}
}
