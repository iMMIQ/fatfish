package tool

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/travel"
)

// TravelArgs defines the flat, $ref-free schema for the continuous world-travel tool.
type TravelArgs struct {
	Action string `json:"action" jsonschema:"required,enum=status,enum=history,enum=suggest_next,enum=errand,enum=map,enum=ticket,enum=passport,description=Operation: status (current city/weather/local time/stay arc/recent diary), history (visited cities with highlights), suggest_next (record member suggestion for next stop), errand (record a channel-scoped local thing to try/check in the current city), map (send world footprint map PNG with day/night line), ticket (send flight boarding pass / rail ticket / stay postcard PNG), passport (send passport entry stamp book PNG)"`
	City   string `json:"city,omitempty" jsonschema:"description=Target city or country name for action=suggest_next (e.g. 东京, 里斯本, 冰岛, New York)"`
	Note   string `json:"note,omitempty" jsonschema:"description=Short reason/note for suggest_next, or what to try/check locally for action=errand"`
	Limit  int    `json:"limit,omitempty" jsonschema:"description=Max visited cities to list for action=history (default 15, max 30)"`
}

// TravelTool exposes the bot's continuous world-travel state, history, suggestions, errands, and visual artifacts.
type TravelTool struct{ svc *travel.Service }

func NewTravelTool(svc *travel.Service) *TravelTool { return &TravelTool{svc: svc} }
func (t *TravelTool) Name() string                  { return "travel" }
func (t *TravelTool) ReadOnly() bool                { return false }
func (t *TravelTool) Description() string {
	return "Check your ongoing world-travel location/weather/stay-arc/diary, view visited city history with impressions, record a member's next-stop suggestion or current-city errand, or send a world footprint map / ticket-postcard / passport stamp book image."
}
func (t *TravelTool) ReadOnlyArgs(args TravelArgs) bool {
	a := strings.ToLower(strings.TrimSpace(args.Action))
	return a == "" || a == "status" || a == "history" || a == "map" || a == "ticket" || a == "passport"
}

func (t *TravelTool) Execute(ctx context.Context, tc ToolContext, args TravelArgs) (ToolResult, error) {
	if t.svc == nil || !t.svc.Enabled() {
		return ToolResult{TextForLLM: "World travel mode is currently disabled."}, nil
	}
	switch action := strings.ToLower(strings.TrimSpace(args.Action)); action {
	case "status", "":
		txt, err := t.svc.DetailedStatus(ctx, tc.ChannelID, time.Now())
		return ToolResult{TextForLLM: txt}, err
	case "history":
		txt, err := t.svc.HistorySummary(ctx, args.Limit)
		return ToolResult{TextForLLM: txt}, err
	case "suggest_next":
		cityQuery := strings.TrimSpace(args.City)
		if cityQuery == "" {
			return ToolResult{}, errors.New("travel.suggest_next requires city")
		}
		sg, city, err := t.svc.SuggestNext(ctx, tc.ChannelID, tc.SenderID, tc.SenderName, cityQuery, args.Note)
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		if sg.Kind == "errand" {
			return ToolResult{TextForLLM: fmt.Sprintf("已记下本群成员 %s 的本地顺路小托付（%s·%s）：「%s」，仅本群可见。",
				sg.MemberName, city.CountryZH, city.NameZH, sg.Note)}, nil
		}
		return ToolResult{TextForLLM: fmt.Sprintf("已记下本群成员 %s 的下一站提名：%s·%s (%s)，编号 #%d（下次换城市时会优先考虑）。",
			sg.MemberName, city.CountryZH, city.NameZH, city.AirportCode, sg.ID)}, nil
	case "errand":
		note := strings.TrimSpace(args.Note)
		if note == "" {
			note = strings.TrimSpace(args.City)
		}
		if note == "" {
			return ToolResult{}, errors.New("travel.errand requires note")
		}
		sg, city, err := t.svc.AddErrand(ctx, tc.ChannelID, tc.SenderID, tc.SenderName, note)
		if err != nil {
			return ToolResult{TextForLLM: err.Error()}, nil
		}
		return ToolResult{TextForLLM: fmt.Sprintf("已记下本群成员 %s 在 %s·%s 的小托付：「%s」，编号 #%d（仅本群可见）。",
			sg.MemberName, city.CountryZH, city.NameZH, sg.Note, sg.ID)}, nil
	case "map", "ticket", "passport":
		render, sum := t.svc.RenderBoardingPassPNG, func() (string, error) { return t.svc.DetailedStatus(ctx, tc.ChannelID, time.Now()) }
		prefix, filename, caption := "已生成并附带发送当前行程票据/明信片。", "travel_ticket.png", "环球旅行票据"
		switch action {
		case "map":
			render, sum = t.svc.RenderMapPNG, func() (string, error) { return t.svc.HistorySummary(ctx, 5) }
			prefix, filename, caption = "已生成并附带发送环球旅行足迹图。", "travel_map.png", "环球旅行足迹图"
		case "passport":
			render, sum = t.svc.RenderPassportPNG, func() (string, error) { return t.svc.HistorySummary(ctx, 12) }
			prefix, filename, caption = "已生成并附带发送环球旅行护照印章页。", "travel_passport.png", "环球旅行护照印章页"
		}
		png, err := render(ctx)
		if err != nil {
			return ToolResult{}, err
		}
		summary, _ := sum()
		return ToolResult{
			TextForLLM:  prefix + "\n" + summary,
			DirectMedia: []model.DirectMedia{{Data: png, MimeType: "image/png", Filename: filename, Caption: caption}},
		}, nil
	default:
		return ToolResult{}, fmt.Errorf("unsupported travel action %q", args.Action)
	}
}
