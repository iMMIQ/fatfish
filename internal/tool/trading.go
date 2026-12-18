package tool

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/trading"
)

// PortfolioArgs defines the flat, $ref-free schema for the bot's autonomous paper-trading portfolio tool.
// Direct buy/sell execution is intentionally NOT exposed to chat; all trades are decided autonomously by the background engine.
type PortfolioArgs struct {
	Action   string `json:"action" jsonschema:"required,enum=status,enum=history,enum=card,enum=curve,enum=receipt,enum=strategies,enum=backtest,enum=leaderboard,enum=pitch,enum=watch,description=status|history|card(holdings PNG)|curve(NAV vs benchmark PNG)|receipt(trade slip PNG)|strategies(quant strategy matrix PNG)|backtest(strategy backtest tear-sheet PNG)|leaderboard(channel member pitch red/black leaderboard PNG)|pitch(record member stock pitch)|watch(add to watchlist)"`
	Symbol   string `json:"symbol,omitempty" jsonschema:"description=Ticker or stock name for pitch/watch (e.g. usNVDA, sh600519, hk00700, BTC, 黄金)"`
	Strategy string `json:"strategy,omitempty" jsonschema:"description=Optional strategy slug for action=backtest (e.g. dual_momentum, turtle_atr, all_weather_rp; defaults to top active)"`
	Note     string `json:"note,omitempty" jsonschema:"description=Short reason/note for pitch or watch"`
	OrderID  int64  `json:"order_id,omitempty" jsonschema:"description=Optional filled order ID for action=receipt (defaults to latest)"`
	Limit    int    `json:"limit,omitempty" jsonschema:"description=Max filled orders for history (default 12, max 30)"`
}

// PortfolioTool exposes the bot's Token-denominated autonomous paper-trading status, charts, and channel-scoped member pitches.
type PortfolioTool struct{ svc *trading.Service }

func NewPortfolioTool(svc *trading.Service) *PortfolioTool { return &PortfolioTool{svc: svc} }
func (t *PortfolioTool) Name() string                      { return "portfolio" }
func (t *PortfolioTool) ReadOnly() bool                    { return false }
func (t *PortfolioTool) Description() string {
	return "Query the bot's autonomous Token-denominated simulated stock/crypto/commodity portfolio, send holdings card / equity curve / trade receipt PNGs, or record a member's stock pitch (never executes trades directly from chat)."
}
func (t *PortfolioTool) ReadOnlyArgs(args PortfolioArgs) bool {
	a := strings.ToLower(strings.TrimSpace(args.Action))
	return a == "" || a == "status" || a == "history" || a == "card" || a == "curve" || a == "receipt" || a == "strategies" || a == "backtest" || a == "leaderboard"
}

func (t *PortfolioTool) Execute(ctx context.Context, tc ToolContext, args PortfolioArgs) (ToolResult, error) {
	if t.svc == nil || !t.svc.Enabled() {
		return ToolResult{TextForLLM: "Autonomous paper-trading mode is currently disabled."}, nil
	}
	switch action := strings.ToLower(strings.TrimSpace(args.Action)); action {
	case "status", "":
		txt, err := t.svc.DetailedStatus(ctx, tc.ChannelID, time.Now())
		return ToolResult{TextForLLM: txt}, err
	case "history":
		txt, err := t.svc.HistorySummary(ctx, args.Limit)
		return ToolResult{TextForLLM: txt}, err
	case "pitch":
		sym := strings.TrimSpace(args.Symbol)
		if sym == "" {
			return ToolResult{}, errors.New("portfolio.pitch requires symbol")
		}
		p, err := t.svc.RecordPitch(ctx, tc.ChannelID, tc.SenderID, tc.SenderName, sym, args.Note)
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		return ToolResult{
			TextForLLM: fmt.Sprintf("已记下本群成员 %s 推荐的 %s (%s，当前参考价 %.4g，编号 #%d)。仅本群可见；买不买会在下次自主决策窗口结合财报、走势和风控独立拍板。",
				p.MemberName, p.Name, p.Symbol, p.PitchPrice, p.ID),
			SideEffect: fmt.Sprintf("portfolio.pitch(%s,#%d)", p.Symbol, p.ID),
		}, nil
	case "watch":
		sym := strings.TrimSpace(args.Symbol)
		if sym == "" {
			return ToolResult{}, errors.New("portfolio.watch requires symbol")
		}
		w, err := t.svc.AddWatch(ctx, sym, args.Note, "chat")
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		return ToolResult{
			TextForLLM: fmt.Sprintf("已将 %s (%s) 加入自主观察池，下次决策窗口会一并扫描评估。", w.Name, w.Symbol),
			SideEffect: fmt.Sprintf("portfolio.watch(%s)", w.Symbol),
		}, nil
	case "strategies":
		txt, err := t.svc.QuantStrategiesSummary(ctx)
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		png, perr := t.svc.RenderQuantStrategiesPNG(ctx)
		if perr != nil || len(png) == 0 {
			return ToolResult{TextForLLM: txt}, nil
		}
		return ToolResult{
			TextForLLM:  "已生成并附带发送多策略量化引擎矩阵卡。\n" + txt,
			DirectMedia: []model.DirectMedia{{Data: png, MimeType: "image/png", Filename: "quant_strategies.png", Caption: "多策略量化矩阵"}},
		}, nil
	case "backtest":
		slug := strings.TrimSpace(args.Strategy)
		if slug == "" {
			slug = strings.TrimSpace(args.Symbol)
		}
		txt, info, err := t.svc.QuantBacktestSummary(ctx, slug)
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		targetSlug := slug
		if info != nil && info.ID != "" {
			targetSlug = info.ID
		}
		png, perr := t.svc.RenderBacktestTearSheetPNG(ctx, targetSlug)
		if perr != nil || len(png) == 0 {
			return ToolResult{TextForLLM: txt}, nil
		}
		return ToolResult{
			TextForLLM:  "已生成并附带发送量化策略回测战报卡。\n" + txt,
			DirectMedia: []model.DirectMedia{{Data: png, MimeType: "image/png", Filename: "quant_backtest.png", Caption: "量化策略回测战报"}},
		}, nil
	case "leaderboard":
		png, summary, err := t.svc.RenderPitchLeaderboardPNG(ctx, tc.ChannelID)
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		if len(png) == 0 {
			return ToolResult{TextForLLM: summary}, nil
		}
		return ToolResult{
			TextForLLM:  "已生成并附带发送本群野生股神红黑榜。\n" + summary,
			DirectMedia: []model.DirectMedia{{Data: png, MimeType: "image/png", Filename: "pitch_leaderboard.png", Caption: "本群野生股神红黑榜"}},
		}, nil
	case "card", "curve", "receipt":
		var (
			png                []byte
			err                error
			prefix, file, capt string
			summary            string
		)
		switch action {
		case "card":
			png, err = t.svc.RenderPortfolioCardPNG(ctx)
			prefix, file, capt = "已生成并附带发送模拟实盘持仓总览卡。", "portfolio_card.png", "Token模拟实盘持仓总览"
			summary, _ = t.svc.DetailedStatus(ctx, tc.ChannelID, time.Now())
		case "curve":
			png, err = t.svc.RenderEquityCurvePNG(ctx)
			prefix, file, capt = "已生成并附带发送账户收益净值对比曲线图。", "portfolio_curve.png", "Token模拟实盘净值曲线"
			summary, _ = t.svc.DetailedStatus(ctx, tc.ChannelID, time.Now())
		case "receipt":
			png, err = t.svc.RenderTradeReceiptPNG(ctx, args.OrderID)
			prefix, file, capt = "已生成并附带发送模拟盘交割单战报。", "portfolio_receipt.png", "Token模拟盘交割单"
			summary, _ = t.svc.HistorySummary(ctx, 5)
		}
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{
			TextForLLM:  prefix + "\n" + summary,
			DirectMedia: []model.DirectMedia{{Data: png, MimeType: "image/png", Filename: file, Caption: capt}},
		}, nil
	default:
		return ToolResult{}, fmt.Errorf("unsupported portfolio action %q", args.Action)
	}
}
