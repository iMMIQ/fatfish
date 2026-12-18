package policy

import (
	"cmp"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/vm"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

var policyVMPool = sync.Pool{
	New: func() any { return &vm.VM{} },
}

// PolicyEnv is the strongly-typed evaluation environment exposed to expr rules.
type PolicyEnv struct {
	IsGroup           bool    `expr:"is_group"`
	FromBot           bool    `expr:"from_bot"`
	IsAdmin           bool    `expr:"is_admin"`
	Mentioned         bool    `expr:"mentioned"`
	MentionedOther    bool    `expr:"mentioned_other"`
	RepliedToBot      bool    `expr:"replied_to_bot"`
	RepliedToOther    bool    `expr:"replied_to_other"`
	Poked             bool    `expr:"poked"`
	HitNickname       bool    `expr:"hit_nickname"`
	InThread          bool    `expr:"in_thread"`
	ThreadTurns       int     `expr:"thread_turns"`
	CooldownOK        bool    `expr:"cooldown_ok"`
	IsNight           bool    `expr:"is_night"`
	Hour              int     `expr:"hour"`
	BotLocalHour      int     `expr:"bot_local_hour"`
	BotSleeping       bool    `expr:"bot_sleeping"`
	BotInTransit      bool    `expr:"bot_in_transit"`
	BotInFlight       bool    `expr:"bot_in_flight"`
	BurstUsers        int     `expr:"burst_users"`
	NewMsgs           int     `expr:"new_msgs"`
	WaitSec           float64 `expr:"wait_sec"`
	Proactive         bool    `expr:"proactive"`
	HasLink           bool    `expr:"has_link"`
	HasImage          bool    `expr:"has_image"`
	HasFile           bool    `expr:"has_file"`
	HasQuestion       bool    `expr:"has_question"`
	HitLore           bool    `expr:"hit_lore"`
	HitTravelCity     bool    `expr:"hit_travel_city"`
	HitHoldingStock   bool    `expr:"hit_holding_stock"`
	RecentBotReplySec float64 `expr:"recent_bot_reply_sec"`
	BystanderFollowup bool    `expr:"bystander_followup"`
	TextLen           int     `expr:"text_len"`
	ImageKB           int     `expr:"image_kb"`
	Rand              float64 `expr:"rand"`
}

// CompiledRules holds precompiled expr programs for one policy scope.
type CompiledRules struct{ ReplyGate, DropStale, AutoCollectSticker *vm.Program }

type policySnapshot struct {
	cfg                                                config.PolicyConfig
	base                                               *CompiledRules
	overrides                                          map[string]*CompiledRules
	enabledSet, disabledSet, mentionOnlySet, ignoredBy map[string]struct{}
	lowerNicks                                         []string
}

// Engine holds compiled base rules and per-channel overrides with lock-free atomic swapping.
type Engine struct {
	snap atomic.Pointer[policySnapshot]
}

// NewEngine compiles all base and per-channel policy expressions.
func NewEngine(cfg config.PolicyConfig) (*Engine, error) {
	e := &Engine{}
	if err := e.Update(cfg); err != nil {
		return nil, err
	}
	return e, nil
}

// ValidateConfig compiles all policy rules in cfg without mutating any live state.
func ValidateConfig(cfg *config.Config) error { _, _, err := compileAll(cfg.Policy); return err }

// Update recompiles rules from cfg and swaps them atomically, skipping work when cfg is unchanged.
func (e *Engine) Update(cfg config.PolicyConfig) error {
	if prev := e.snap.Load(); prev != nil && reflect.DeepEqual(prev.cfg, cfg) {
		return nil
	}
	base, ov, err := compileAll(cfg)
	if err != nil {
		return err
	}
	var lowerNicks []string
	for _, n := range cfg.Nicknames {
		if n != "" {
			lowerNicks = append(lowerNicks, strings.ToLower(n))
		}
	}
	e.snap.Store(&policySnapshot{
		cfg: cfg, base: base, overrides: ov,
		enabledSet: toSet(cfg.EnabledChannels), disabledSet: toSet(cfg.DisabledChannels),
		mentionOnlySet: toSet(cfg.MentionOnlyChannels), ignoredBy: toSet(cfg.IgnoredBots),
		lowerNicks: lowerNicks,
	})
	return nil
}

func toSet(items []string) map[string]struct{} {
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		if s := strings.TrimSpace(item); s != "" {
			out[s] = struct{}{}
		}
	}
	return out
}

func compileAll(cfg config.PolicyConfig) (*CompiledRules, map[string]*CompiledRules, error) {
	base, err := compileRuleSet("base", cfg.Rules, nil)
	if err != nil {
		return nil, nil, err
	}
	overrides := make(map[string]*CompiledRules, len(cfg.Overrides))
	for chKey, block := range cfg.Overrides {
		if overrides[chKey], err = compileRuleSet("override["+chKey+"]", block.Rules, base); err != nil {
			return nil, nil, err
		}
	}
	return base, overrides, nil
}

func compileRuleSet(scope string, rules config.PolicyRulesConfig, fb *CompiledRules) (*CompiledRules, error) {
	if fb == nil {
		fb = &CompiledRules{}
	}
	var out CompiledRules
	var err error
	compile := func(name, src string, fallback *vm.Program, def string, dst **vm.Program) {
		if err != nil {
			return
		}
		if s := strings.TrimSpace(src); s == "" && fallback != nil {
			*dst = fallback
			return
		}
		exprSrc := cmp.Or(strings.TrimSpace(src), def)
		if *dst, err = expr.Compile(exprSrc, expr.Env(&PolicyEnv{}), expr.AsBool()); err != nil {
			err = fmt.Errorf("policy: compile %s.%s (%q): %w", scope, name, exprSrc, err)
		}
	}
	compile("reply_gate", rules.ReplyGate, fb.ReplyGate, "mentioned || replied_to_bot || poked", &out.ReplyGate)
	compile("drop_stale", rules.DropStale, fb.DropStale, "proactive && (new_msgs >= 4 || wait_sec >= 20)", &out.DropStale)
	compile("auto_collect_sticker", rules.AutoCollectSticker, fb.AutoCollectSticker, "false", &out.AutoCollectSticker)
	return &out, err
}

func lookupChannel[V any](m map[string]V, ch model.ChannelID) (v V, ok bool) {
	if v, ok = m[string(ch)]; ok {
		return v, true
	}
	if sk := ch.ShortKey(); sk != "" {
		if v, ok = m[sk]; ok {
			return v, true
		}
	}
	if nid := ch.NativeID(); nid != "" {
		v, ok = m[nid]
	}
	return v, ok
}

// ProactiveCooldownSec returns the effective proactive cooldown for ch (honoring per-channel overrides).
func (e *Engine) ProactiveCooldownSec(ch model.ChannelID) int {
	s := e.snap.Load()
	if blk, ok := lookupChannel(s.cfg.Overrides, ch); ok && blk.ProactiveCooldownSec != nil {
		return *blk.ProactiveCooldownSec
	}
	return s.cfg.ProactiveCooldownSec
}

// ThreadMaxTurns returns the effective thread_max_turns for ch (honoring per-channel overrides).
func (e *Engine) ThreadMaxTurns(ch model.ChannelID) int {
	s := e.snap.Load()
	if blk, ok := lookupChannel(s.cfg.Overrides, ch); ok && blk.ThreadMaxTurns != nil {
		return *blk.ThreadMaxTurns
	}
	return cmp.Or(max(s.cfg.ThreadMaxTurns, 0), 3)
}

// DecisionReplyThresh returns the effective proactive decision reply probability threshold for ch.
func (e *Engine) DecisionReplyThresh(ch model.ChannelID) float64 {
	s := e.snap.Load()
	if blk, ok := lookupChannel(s.cfg.Overrides, ch); ok && blk.DecisionReplyThresh != nil && *blk.DecisionReplyThresh > 0 {
		return *blk.DecisionReplyThresh
	}
	return cmp.Or(max(s.cfg.Decision.ProactiveReplyThresh, 0), 0.62)
}

// DecisionReactThresh returns the effective proactive decision react probability threshold for ch.
func (e *Engine) DecisionReactThresh(ch model.ChannelID) float64 {
	s := e.snap.Load()
	if blk, ok := lookupChannel(s.cfg.Overrides, ch); ok && blk.DecisionReactThresh != nil && *blk.DecisionReactThresh > 0 {
		return *blk.DecisionReactThresh
	}
	return cmp.Or(max(s.cfg.Decision.ProactiveReactThresh, 0), 0.55)
}

func (e *Engine) rulesFor(ch model.ChannelID) *CompiledRules {
	s := e.snap.Load()
	if cr, ok := lookupChannel(s.overrides, ch); ok {
		return cr
	}
	return s.base
}

// ChannelAllowed checks enabled_channels / disabled_channels allow/deny lists in O(1).
func (e *Engine) ChannelAllowed(ch model.ChannelID) bool {
	s := e.snap.Load()
	return !ch.MatchesAny(s.disabledSet) && (len(s.enabledSet) == 0 || ch.MatchesAny(s.enabledSet))
}

// IsMentionOnly returns true if ch is a group channel listed in policy.mention_only_channels.
func (e *Engine) IsMentionOnly(ch model.ChannelID) bool {
	if e == nil || !ch.IsGroup() {
		return false
	}
	s := e.snap.Load()
	return s != nil && ch.MatchesAny(s.mentionOnlySet)
}

// IsIgnoredBot returns true if senderID is listed in policy.ignored_bots in O(1).
func (e *Engine) IsIgnoredBot(id string) bool { _, ok := e.snap.Load().ignoredBy[id]; return ok }

// HitNickname returns true if text contains any configured bot nickname (case-insensitive).
func (e *Engine) HitNickname(text string) bool {
	nicks := e.snap.Load().lowerNicks
	return len(nicks) > 0 && strings.TrimSpace(text) != "" && util.ContainsAny(strings.ToLower(text), nicks...)
}

// EvalReplyGate evaluates the reply_gate rule for a channel.
func (e *Engine) EvalReplyGate(ch model.ChannelID, env PolicyEnv) (bool, error) {
	return runBool(e.rulesFor(ch).ReplyGate, &env)
}

// EvalDropStale evaluates the drop_stale rule for a channel.
func (e *Engine) EvalDropStale(ch model.ChannelID, env PolicyEnv) (bool, error) {
	return runBool(e.rulesFor(ch).DropStale, &env)
}

// EvalAutoCollectSticker evaluates the auto_collect_sticker rule for a channel.
func (e *Engine) EvalAutoCollectSticker(ch model.ChannelID, env PolicyEnv) (bool, error) {
	return runBool(e.rulesFor(ch).AutoCollectSticker, &env)
}

func runBool(prog *vm.Program, env *PolicyEnv) (bool, error) {
	if prog == nil {
		return false, fmt.Errorf("policy: nil expr program")
	}
	v := policyVMPool.Get().(*vm.VM)
	out, err := v.Run(prog, env)
	policyVMPool.Put(v)
	if err != nil {
		return false, err
	}
	b, ok := out.(bool)
	if !ok {
		return false, fmt.Errorf("policy: expected bool result, got %T", out)
	}
	return b, nil
}
