package tool

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/iMMIQ/fatfish/internal/gazette"
	"github.com/iMMIQ/fatfish/internal/model"
)

// GazetteArgs defines flat, $ref-free parameters for the weekly channel tabloid tool.
type GazetteArgs struct {
	Days int `json:"days,omitempty" jsonschema:"description=Number of past days to summarize (default 7, range 1..30)"`
}

// GazetteTool renders a strictly channel-scoped weekly tabloid PNG summarizing highlights, night owls, echoes, and flags.
type GazetteTool struct {
	svc *gazette.Service
}

func NewGazetteTool(svc *gazette.Service) *GazetteTool { return &GazetteTool{svc: svc} }
func (t *GazetteTool) Name() string                    { return "gazette" }
func (t *GazetteTool) ReadOnly() bool                  { return true }
func (t *GazetteTool) Description() string {
	return "Generate and send the channel's weekly abstract tabloid PNG (top talkers, night owl champion, recall king, top repeated phrase, highlights, busted flags, and bot's travel/trading bill)."
}

func (t *GazetteTool) Execute(ctx context.Context, tc ToolContext, args GazetteArgs) (ToolResult, error) {
	if t.svc == nil {
		return ToolResult{}, errors.New("gazette service unavailable")
	}
	days := cmp.Or(max(args.Days, 0), 7)
	rep, err := t.svc.BuildReport(ctx, tc.ChannelID, days, time.Now())
	if err != nil {
		return ToolResult{}, err
	}
	png, err := t.svc.RenderPNG(ctx, rep)
	if err != nil {
		return ToolResult{TextForLLM: rep.TextSummary()}, nil
	}
	return ToolResult{
		TextForLLM:  "已生成并附带发送《本群抽象周刊》PNG，简短俏皮点评一两句即可，不要复读图里全部内容。\n" + rep.TextSummary(),
		DirectMedia: []model.DirectMedia{{Data: png, MimeType: "image/png", Filename: "weekly_gazette.png", Caption: "本群抽象周刊"}},
	}, nil
}
