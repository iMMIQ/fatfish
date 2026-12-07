package config

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"go.yaml.in/yaml/v4"

	"github.com/iMMIQ/fatfish/internal/util"
)

// Config is the root configuration matching configs/fatfish.example.yaml.
type Config struct {
	DataDir    string           `yaml:"data_dir" default:"./data" pos:"1"`
	Timezone   string           `yaml:"timezone" default:"Asia/Shanghai"`
	Transport  TransportConfig  `yaml:"transport"`
	Models     ModelsConfig     `yaml:"models"`
	Persona    PersonaConfig    `yaml:"persona"`
	Frame      FrameConfig      `yaml:"frame"`
	Policy     PolicyConfig     `yaml:"policy"`
	LinkParser LinkParserConfig `yaml:"link_parser"`
	Sticker    StickerConfig    `yaml:"sticker"`
	Travel     TravelConfig     `yaml:"travel"`
	KB         KBConfig         `yaml:"kb"`
	Tools      ToolsConfig      `yaml:"tools"`
	MCP        MCPConfig        `yaml:"mcp"`
	Console    ConsoleConfig    `yaml:"console"`

	// Runtime-populated metadata (not serialized to YAML).
	ConfigPath  string         `yaml:"-"`
	PersonaPath string         `yaml:"-"`
	PersonaText string         `yaml:"-"`
	PersonaHash string         `yaml:"-"`
	loc         *time.Location `yaml:"-"`
}

type TransportConfig struct {
	OneBot OneBotConfig `yaml:"onebot"`
}

type OneBotConfig struct {
	WSURL           string   `yaml:"ws_url"`
	WSListen        string   `yaml:"ws_listen"` // Optional Reverse WS listen address e.g. "0.0.0.0:6199"
	Token           string   `yaml:"token"`
	SelfID          string   `yaml:"self_id"`
	AdminIDs        []string `yaml:"admin_ids"`
	ReconnectMinSec int      `yaml:"reconnect_min_sec" default:"1"`
	ReconnectMaxSec int      `yaml:"reconnect_max_sec" default:"30"`
	APITimeoutSec   int      `yaml:"api_timeout_sec" default:"10"`
}

type ModelsConfig struct {
	Primary         ModelEndpointConfig `yaml:"primary"`
	PrimaryFallback ModelEndpointConfig `yaml:"primary_fallback"`
	Fast            ModelEndpointConfig `yaml:"fast"`
	Distill         ModelEndpointConfig `yaml:"distill"`
	Embed           ModelEndpointConfig `yaml:"embed"`
	Rerank          ModelEndpointConfig `yaml:"rerank"`
	ASR             ModelEndpointConfig `yaml:"asr"`
	Translate       ModelEndpointConfig `yaml:"translate"`
}

type ModelEndpointConfig struct {
	Enabled          *bool    `yaml:"enabled,omitempty"`
	BaseURL          string   `yaml:"base_url"`
	APIKey           string   `yaml:"api_key"`
	Model            string   `yaml:"model"`
	Multimodal       bool     `yaml:"multimodal"`
	Temperature      *float64 `yaml:"temperature,omitempty"`
	TopP             *float64 `yaml:"top_p,omitempty"`
	PresencePenalty  *float64 `yaml:"presence_penalty,omitempty"`
	FrequencyPenalty *float64 `yaml:"frequency_penalty,omitempty"`
	ReasoningEffort  string   `yaml:"reasoning_effort,omitempty"` // "low" | "medium" | "high"
	ThinkingType     string   `yaml:"thinking_type,omitempty"`    // "enabled" | "disabled"
	Dim              int      `yaml:"dim"`
	MaxBatch         int      `yaml:"max_batch"`
	TimeoutSec       int      `yaml:"timeout_sec"`
	MaxConcurrent    int      `yaml:"max_concurrent"`
}

func boolOr(p *bool, def bool) bool {
	if p != nil {
		return *p
	}
	return def
}

func (m ModelEndpointConfig) IsEnabled() bool {
	return boolOr(m.Enabled, strings.TrimSpace(m.BaseURL) != "" && strings.TrimSpace(m.Model) != "")
}

type PersonaConfig struct {
	File string `yaml:"file"`
}

type FrameConfig struct {
	InputTokenBudget      int                   `yaml:"input_token_budget" default:"32768" pos:"1"`
	TrimHighWater         float64               `yaml:"trim_high_water" default:"0.80" pos:"1"`
	TrimLowWater          float64               `yaml:"trim_low_water" default:"0.50" pos:"1"`
	SegmentIdleMinutes    int                   `yaml:"segment_idle_minutes" default:"30"`
	SummaryTokenBudget    int                   `yaml:"summary_token_budget" default:"512"`
	PinnedSnapshotBudgets PinnedSnapshotBudgets `yaml:"pinned_snapshot_budgets"`
	MaxImagesPerRequest   int                   `yaml:"max_images_per_request" default:"6"`
	MaxBackgroundImages   int                   `yaml:"max_background_images" default:"2"`
	ImageTokenReserve     int                   `yaml:"image_token_reserve" default:"1600"`
	ImageMaxDim           int                   `yaml:"image_max_dim" default:"1280" pos:"1"`
	MaxImageMiB           int                   `yaml:"max_image_mib" default:"10" pos:"1"`
	MediaRetentionHours   int                   `yaml:"media_retention_hours" default:"24" pos:"1"`
	RoomMediaMiB          int                   `yaml:"room_media_mib" default:"256" pos:"1"`
	TotalMediaMiB         int                   `yaml:"total_media_mib" default:"1024" pos:"1"`
}

type PinnedSnapshotBudgets struct {
	Lore       int `yaml:"lore" default:"120"`
	Notes      int `yaml:"notes" default:"140"`
	Profiles   int `yaml:"profiles" default:"220"`
	Highlights int `yaml:"highlights" default:"220"`
	Travel     int `yaml:"travel" default:"140" pos:"1"`
}

type PolicyConfig struct {
	EnabledChannels         []string                       `yaml:"enabled_channels"`
	DisabledChannels        []string                       `yaml:"disabled_channels"`
	MentionOnlyChannels     []string                       `yaml:"mention_only_channels"`
	IgnoredBots             []string                       `yaml:"ignored_bots"`
	Nicknames               []string                       `yaml:"nicknames"`
	MentionWaitSec          float64                        `yaml:"mention_wait_sec" default:"1.0"`
	ExplicitDebounceSec     float64                        `yaml:"explicit_debounce_sec"`
	MediaWaitSec            float64                        `yaml:"media_wait_sec" default:"3.0"`
	ASRWaitSec              float64                        `yaml:"asr_wait_sec" default:"4.0"`
	InputDebounceSec        float64                        `yaml:"input_debounce_sec" default:"1.2"`
	ProactiveCooldownSec    int                            `yaml:"proactive_cooldown_sec" default:"60"`
	GateTokenBudget         int                            `yaml:"gate_token_budget" default:"4096"`
	GateIncludeImages       bool                           `yaml:"gate_include_images"`
	ThreadContinuationSec   int                            `yaml:"thread_continuation_sec" default:"90"`
	ThreadMaxTurns          int                            `yaml:"thread_max_turns" default:"3"`
	ThreadMinIntervalSec    float64                        `yaml:"thread_min_interval_sec" default:"4.0"`
	MuteBackoffSec          int                            `yaml:"mute_backoff_sec" default:"1800"`
	RateLimitBackoffSec     int                            `yaml:"rate_limit_backoff_sec" default:"75" pos:"1"`
	MaxMsgsPerMin           int                            `yaml:"max_msgs_per_min" default:"8" nonneg:"1"`
	SmartReplyDecoration    bool                           `yaml:"smart_reply_decoration" default:"true"`
	SplitNewlineBubbles     bool                           `yaml:"split_newline_bubbles" default:"true"`
	MaxReplyBubbles         int                            `yaml:"max_reply_bubbles" default:"4" pos:"1"`
	BubbleTypingDelayMax    float64                        `yaml:"bubble_typing_delay_max_sec" default:"1.0"`
	StripTrailingPeriod     bool                           `yaml:"strip_trailing_period" default:"true"`
	SoftenCasualPunctuation bool                           `yaml:"soften_casual_punctuation" default:"true"`
	RecallGossipProb        float64                        `yaml:"recall_gossip_prob" default:"0.15"`
	RecallGossipCooldownSec int                            `yaml:"recall_gossip_cooldown_sec" default:"300" pos:"1"`
	PlusOne                 PlusOneConfig                  `yaml:"plus_one"`
	Poke                    PokeConfig                     `yaml:"poke"`
	Advisory                AdvisoryConfig                 `yaml:"advisory"`
	Rules                   PolicyRulesConfig              `yaml:"rules"`
	Overrides               map[string]PolicyOverrideBlock `yaml:"overrides"`
}

// AdvisoryConfig tunes dynamic reasoning, sampling, tool depth, thread continuation, and guide forwarding.
type AdvisoryConfig struct {
	Enabled               *bool    `yaml:"enabled,omitempty"`
	ReasoningEffort       string   `yaml:"reasoning_effort,omitempty" default:"medium" pos:"1"`
	ThinkingType          string   `yaml:"thinking_type,omitempty"`
	Temperature           *float64 `yaml:"temperature,omitempty" default:"0.55"`
	TopP                  *float64 `yaml:"top_p,omitempty"`
	PresencePenalty       *float64 `yaml:"presence_penalty,omitempty" default:"0.0"`
	FrequencyPenalty      *float64 `yaml:"frequency_penalty,omitempty" default:"0.0"`
	MaxToolIterations     int      `yaml:"max_tool_iterations,omitempty" default:"8" pos:"1"`
	ThreadContinuationSec int      `yaml:"thread_continuation_sec,omitempty" default:"150" pos:"1"`
	ThreadMaxTurns        int      `yaml:"thread_max_turns,omitempty" default:"5" pos:"1"`
	ForwardMinChars       int      `yaml:"forward_min_chars,omitempty" default:"380" nonneg:"1"`
}

func (a AdvisoryConfig) IsEnabled() bool { return boolOr(a.Enabled, true) }

type PlusOneConfig struct {
	Enabled     bool    `yaml:"enabled" default:"true"`
	MinUsers    int     `yaml:"min_users" default:"3"`
	RepeatProb  float64 `yaml:"repeat_prob" default:"0.32"`
	BreakProb   float64 `yaml:"break_prob" default:"0.06"`
	CooldownSec int     `yaml:"cooldown_sec" default:"180"`
}

type PokeConfig struct {
	Mode               string  `yaml:"mode" default:"bot_only"` // bot_only | all | ignore
	CooldownSec        int     `yaml:"cooldown_sec" default:"15" nonneg:"1"`
	ReverseProb        float64 `yaml:"reverse_prob"`
	OtherPokeReplyProb float64 `yaml:"other_poke_reply_prob" default:"0.15"`
	AfterReplyProb     float64 `yaml:"after_reply_prob" default:"0.15"`
	AfterReplyMaxChars int     `yaml:"after_reply_max_chars" default:"35"`
	AfterReplyDelaySec float64 `yaml:"after_reply_delay_sec" default:"0.5"`
}

type PolicyRulesConfig struct {
	ReplyGate          string `yaml:"reply_gate" default:"mentioned || replied_to_bot || poked || in_thread || (!is_night && cooldown_ok && (hit_nickname ? rand < 0.70 : rand < 0.03))"`
	DropStale          string `yaml:"drop_stale" default:"proactive && (new_msgs >= 4 || wait_sec >= 20)"`
	AutoCollectSticker string `yaml:"auto_collect_sticker" default:"is_group && !from_bot && image_kb > 0 && image_kb < 2048"`
}

type PolicyOverrideBlock struct {
	ProactiveCooldownSec *int              `yaml:"proactive_cooldown_sec,omitempty"`
	ThreadMaxTurns       *int              `yaml:"thread_max_turns,omitempty"`
	Rules                PolicyRulesConfig `yaml:"rules"`
}

type LinkParserConfig struct {
	Enabled             bool              `yaml:"enabled" default:"true"`
	ProactiveReply      bool              `yaml:"proactive_reply" default:"true"`
	SendVideo           *bool             `yaml:"send_video,omitempty"`  // Default true
	SendImages          *bool             `yaml:"send_images,omitempty"` // Default true
	MaxGalleryImages    int               `yaml:"max_gallery_images" default:"6" pos:"1" clamp:"1,9"`
	RenderMode          string            `yaml:"render_mode"` // "text" (default) | "card" | "auto"
	ReactionEmojiID     string            `yaml:"reaction_emoji_id"`
	VisionImages        int               `yaml:"vision_images"` // Default 2, max 4; -1 disables
	MaxVideoMiB         int               `yaml:"max_video_mib" default:"20" pos:"1" clamp:"1,50"`
	MaxVideoDurationSec int               `yaml:"max_video_duration_sec" default:"300" pos:"1"`
	CooldownSec         int               `yaml:"cooldown_sec" default:"15" nonneg:"1"`
	DedupTTLSec         int               `yaml:"dedup_ttl_sec" default:"1800" pos:"1"`
	MaxURLsPerMsg       int               `yaml:"max_urls_per_msg" default:"2" pos:"1"`
	WaitSec             float64           `yaml:"wait_sec" default:"4.0" pos:"1"`
	TimeoutSec          int               `yaml:"timeout_sec" default:"12" pos:"1"`
	CacheTTLSec         int               `yaml:"cache_ttl_sec" default:"1200" pos:"1"`
	NightProactive      bool              `yaml:"night_proactive" default:"true"`
	SidecarURL          string            `yaml:"sidecar_url"`
	TwitterAPIBase      string            `yaml:"twitter_api_base" default:"https://api.fxtwitter.com" pos:"1"`
	ProxyURL            string            `yaml:"proxy_url"`
	GitHubToken         string            `yaml:"github_token"`
	BilibiliCookie      string            `yaml:"bilibili_cookie"`
	PlatformCookies     map[string]string `yaml:"platform_cookies"`
	DisabledPlatforms   []string          `yaml:"disabled_platforms"`
	IgnoreDomains       []string          `yaml:"ignore_domains"`
	QuietChannels       []string          `yaml:"quiet_channels"`
	DisabledChannels    []string          `yaml:"disabled_channels"`
}

func (c LinkParserConfig) IsSendVideoEnabled() bool  { return boolOr(c.SendVideo, true) }
func (c LinkParserConfig) IsSendImagesEnabled() bool { return boolOr(c.SendImages, true) }

type StickerConfig struct {
	Enabled              bool    `yaml:"enabled" default:"true"`
	PackDir              string  `yaml:"pack_dir" default:"./data/stickers"`
	DefaultPack          string  `yaml:"default_pack" default:"default"`
	DocCenteringAlpha    float64 `yaml:"doc_centering_alpha" default:"0.7"`
	ReactionIntentWeight float64 `yaml:"reaction_intent_weight" default:"0.75"`
	ExplicitIntentWeight float64 `yaml:"explicit_intent_weight" default:"0.25"`
	RecentWindow         int     `yaml:"recent_window" default:"30" pos:"1"`
	MMRLambda            float64 `yaml:"mmr_lambda" default:"0.7"`
	AsyncSendTimeoutSec  int     `yaml:"async_send_timeout_sec" default:"15" pos:"1"`
	MaxSendMiB           int     `yaml:"max_send_mib" default:"5" pos:"1"`
	AutoCollect          bool    `yaml:"auto_collect"`
}

type TravelConfig struct {
	Enabled                 bool     `yaml:"enabled"`
	HomeCity                string   `yaml:"home_city" default:"hangzhou" pos:"1"`
	RouteStyle              string   `yaml:"route_style" default:"realistic" pos:"1"` // "realistic" | "wander"
	StayMinDays             int      `yaml:"stay_min_days" default:"3" pos:"1"`
	StayMaxDays             int      `yaml:"stay_max_days" default:"6"`
	JournalIntervalHours    float64  `yaml:"journal_interval_hours" default:"5.0" pos:"1"`
	WeatherIntervalHours    float64  `yaml:"weather_interval_hours" default:"3.0" pos:"1"`
	JournalModel            string   `yaml:"journal_model" default:"primary" pos:"1"` // "primary" | "fast" | "distill"
	AllowSuggestions        bool     `yaml:"allow_suggestions" default:"true"`
	ProactiveEnabled        bool     `yaml:"proactive_enabled"`
	ProactiveChannels       []string `yaml:"proactive_channels"`
	ProactiveQuietStartHour int      `yaml:"proactive_quiet_start_hour" default:"23"`
	ProactiveQuietEndHour   int      `yaml:"proactive_quiet_end_hour" default:"9"`
	ProactiveMinGapHours    float64  `yaml:"proactive_min_gap_hours" default:"36" pos:"1"`
}

type KBConfig struct {
	Enabled    bool   `yaml:"enabled"`
	Path       string `yaml:"path"`
	MaxResults int    `yaml:"max_results" default:"4"`
}

type ToolsConfig struct {
	DefaultTimeoutSec      int      `yaml:"default_timeout_sec" default:"30" pos:"1"`
	AllowRelayChannels     []string `yaml:"allow_relay_channels"`
	MaxSchedulesPerChannel int      `yaml:"max_schedules_per_channel" default:"10" pos:"1"`
	MinCronIntervalMinutes int      `yaml:"min_cron_interval_minutes" default:"5" pos:"1"`
	ChartFontPath          string   `yaml:"chart_font_path" default:"./assets/fonts/NotoSansSC-Regular.ttf"`
	StarlarkMaxSteps       int      `yaml:"starlark_max_steps" default:"500000" pos:"1"`
	StarlarkTimeoutSec     int      `yaml:"starlark_timeout_sec" default:"3" pos:"1"`
	SSRFAllowHosts         []string `yaml:"ssrf_allow_hosts"`
}

type MCPConfig struct {
	Servers []MCPServerConfig `yaml:"servers"`
}

type MCPServerConfig struct {
	Name           string            `yaml:"name"`
	Transport      string            `yaml:"transport"` // "streamable_http" | "stdio"
	URL            string            `yaml:"url"`
	Command        string            `yaml:"command"`
	Args           []string          `yaml:"args"`
	Headers        map[string]string `yaml:"headers"`
	Env            map[string]string `yaml:"env"`
	TimeoutSec     int               `yaml:"timeout_sec"`
	ReadOnly       bool              `yaml:"read_only,omitempty"`
	MaxOutputRunes int               `yaml:"max_output_runes,omitempty"`
}

type ConsoleConfig struct {
	Enabled bool   `yaml:"enabled" default:"true"`
	Listen  string `yaml:"listen" default:"127.0.0.1:6185" pos:"1"`
	Token   string `yaml:"token"`
}

var envVarRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// ExpandEnv expands ${VAR} references using os.LookupEnv while leaving literal text intact.
func ExpandEnv(raw []byte) []byte {
	return envVarRe.ReplaceAllFunc(raw, func(match []byte) []byte {
		if val, ok := os.LookupEnv(string(match[2 : len(match)-1])); ok {
			return []byte(val)
		}
		return nil
	})
}

func absOrSelf(p string) string {
	if abs, err := filepath.Abs(p); err == nil {
		return abs
	}
	return p
}

// Load parses a YAML file from disk, applies defaults, expands ${ENV}, and loads persona markdown.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	cfg, err := ParseBytes(raw, filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	cfg.ConfigPath = absOrSelf(path)
	return cfg, nil
}

// ParseBytes parses YAML configuration bytes using baseDir to resolve relative paths.
func ParseBytes(raw []byte, baseDir string) (*Config, error) {
	cfg := &Config{}
	applyStructDefaults(reflect.ValueOf(cfg).Elem(), false)
	if err := yaml.NewDecoder(bytes.NewReader(ExpandEnv(raw))).Decode(cfg); err != nil {
		return nil, fmt.Errorf("config: parse yaml: %w", err)
	}
	applyStructDefaults(reflect.ValueOf(cfg).Elem(), true)
	applyCustomDefaults(cfg)
	if err := loadPersona(cfg, baseDir); err != nil {
		return nil, err
	}
	if err := validateBasic(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// applyStructDefaults walks struct fields via default/pos/nonneg/clamp tags.
// Pre-decode (post=false) populates defaults so explicit false/values in YAML override them;
// post-decode (post=true) fills nil *float64 defaults, enforces pos/nonneg fallbacks, and clamps ints.
func applyStructDefaults(v reflect.Value, post bool) {
	t := v.Type()
	for i := range v.NumField() {
		fv := v.Field(i)
		if !fv.CanSet() {
			continue
		}
		if fv.Kind() == reflect.Struct {
			applyStructDefaults(fv, post)
			continue
		}
		tag := t.Field(i).Tag
		def, pos, nonneg := tag.Get("default"), tag.Get("pos") != "", tag.Get("nonneg") != ""
		switch fv.Kind() {
		case reflect.String:
			if def != "" && (!post || (pos && strings.TrimSpace(fv.String()) == "")) {
				fv.SetString(def)
			}
		case reflect.Bool:
			if !post && def != "" {
				if b, err := strconv.ParseBool(def); err == nil {
					fv.SetBool(b)
				}
			}
		case reflect.Int:
			cur := fv.Int()
			if def != "" && (!post || (pos && cur <= 0) || (nonneg && cur < 0)) {
				if n, err := strconv.ParseInt(def, 10, 64); err == nil {
					cur = n
				}
			}
			if post {
				if loS, hiS, ok := strings.Cut(tag.Get("clamp"), ","); ok {
					lo, e1 := strconv.ParseInt(loS, 10, 64)
					hi, e2 := strconv.ParseInt(hiS, 10, 64)
					if e1 == nil && e2 == nil {
						cur = min(max(cur, lo), hi)
					}
				}
			}
			fv.SetInt(cur)
		case reflect.Float64:
			if def != "" && (!post || (pos && fv.Float() <= 0) || (nonneg && fv.Float() < 0)) {
				if f, err := strconv.ParseFloat(def, 64); err == nil {
					fv.SetFloat(f)
				}
			}
		case reflect.Ptr:
			if post && def != "" && fv.IsNil() && fv.Type().Elem().Kind() == reflect.Float64 {
				if f, err := strconv.ParseFloat(def, 64); err == nil {
					fv.Set(reflect.ValueOf(&f))
				}
			}
		}
	}
}

func applyCustomDefaults(cfg *Config) {
	if cfg.Timezone == "" {
		cfg.Timezone = "UTC"
	}
	m := &cfg.Models
	for _, p := range []struct {
		dst *int
		def int
	}{
		{&m.Primary.TimeoutSec, 90}, {&m.Fast.TimeoutSec, 20}, {&m.Distill.TimeoutSec, 120},
		{&m.Distill.MaxConcurrent, 1}, {&m.Embed.Dim, 2048}, {&m.Embed.TimeoutSec, 15},
		{&m.Rerank.TimeoutSec, 15}, {&m.ASR.TimeoutSec, 15}, {&m.Translate.TimeoutSec, 30},
	} {
		if *p.dst <= 0 {
			*p.dst = p.def
		}
	}
	if m.PrimaryFallback.TimeoutSec <= 0 {
		m.PrimaryFallback.TimeoutSec = m.Primary.TimeoutSec
	}
	for _, mb := range []*int{&m.Embed.MaxBatch, &m.Rerank.MaxBatch} {
		if *mb <= 0 || *mb > 128 {
			*mb = 64
		}
	}
	if rm := strings.ToLower(strings.TrimSpace(cfg.LinkParser.RenderMode)); rm == "card" || rm == "auto" {
		cfg.LinkParser.RenderMode = rm
	} else {
		cfg.LinkParser.RenderMode = "text"
	}
	if cfg.LinkParser.VisionImages == 0 {
		cfg.LinkParser.VisionImages = 2
	} else if cfg.LinkParser.VisionImages > 4 {
		cfg.LinkParser.VisionImages = 4
	}
	if cfg.Travel.StayMaxDays < cfg.Travel.StayMinDays {
		cfg.Travel.StayMaxDays = cfg.Travel.StayMinDays + 2
	}
	if cfg.Travel.ProactiveQuietStartHour < 0 || cfg.Travel.ProactiveQuietStartHour > 23 {
		cfg.Travel.ProactiveQuietStartHour = 23
	}
	if cfg.Travel.ProactiveQuietEndHour < 0 || cfg.Travel.ProactiveQuietEndHour > 23 {
		cfg.Travel.ProactiveQuietEndHour = 9
	}
}

func loadPersona(cfg *Config, baseDir string) error {
	if p := strings.TrimSpace(cfg.Persona.File); p == "" {
		cfg.PersonaText = "You are fatfish, a concise, helpful multimodal assistant."
	} else {
		if !filepath.IsAbs(p) && baseDir != "" {
			if _, err := os.Stat(p); err != nil {
				cand := filepath.Join(baseDir, p)
				if _, err := os.Stat(cand); err == nil {
					p = cand
				}
			}
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("config: read persona %s: %w", cfg.Persona.File, err)
		}
		cfg.PersonaPath = absOrSelf(p)
		cfg.PersonaText = strings.TrimSpace(string(data))
	}
	sum := sha256.Sum256([]byte(cfg.PersonaText))
	cfg.PersonaHash = hex.EncodeToString(sum[:])
	return nil
}

func validateBasic(cfg *Config) error {
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		return fmt.Errorf("config: invalid timezone %q: %w", cfg.Timezone, err)
	}
	cfg.loc = loc
	if cfg.Frame.TrimHighWater <= 0 || cfg.Frame.TrimHighWater >= 1 {
		return errors.New("config: frame.trim_high_water must be in (0, 1)")
	}
	if cfg.Frame.TrimLowWater >= cfg.Frame.TrimHighWater {
		return errors.New("config: frame.trim_low_water must be less than trim_high_water")
	}
	if cfg.Sticker.DocCenteringAlpha < 0 || cfg.Sticker.DocCenteringAlpha > 1 {
		return errors.New("config: sticker.doc_centering_alpha must be in [0, 1]")
	}
	if s := strings.ToLower(strings.TrimSpace(cfg.Travel.RouteStyle)); s != "" && !slices.Contains([]string{"realistic", "wander"}, s) {
		return fmt.Errorf("config: invalid travel.route_style %q (use realistic|wander)", cfg.Travel.RouteStyle)
	}
	if s := strings.ToLower(strings.TrimSpace(cfg.Travel.JournalModel)); s != "" && !slices.Contains([]string{"primary", "fast", "distill"}, s) {
		return fmt.Errorf("config: invalid travel.journal_model %q (use primary|fast|distill)", cfg.Travel.JournalModel)
	}
	return nil
}

// EnsureConsoleToken guarantees a 32-byte random hex token persisted in data_dir if none was configured.
func EnsureConsoleToken(cfg *Config) (string, bool, error) {
	if tok := strings.TrimSpace(cfg.Console.Token); tok != "" {
		return tok, false, nil
	}
	tokenPath := filepath.Join(cfg.DataDir, ".console_token")
	if b, err := os.ReadFile(tokenPath); err == nil {
		if tok := strings.TrimSpace(string(b)); len(tok) >= 32 {
			cfg.Console.Token = tok
			return tok, false, nil
		}
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return "", false, err
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", false, err
	}
	tok := hex.EncodeToString(buf)
	if err := os.WriteFile(tokenPath, []byte(tok+"\n"), 0o600); err != nil {
		return "", false, err
	}
	cfg.Console.Token = tok
	return tok, true, nil
}

// Location returns the cached parsed time.Location for cfg.Timezone (falling back to UTC).
func (c *Config) Location() *time.Location {
	if c != nil && c.loc != nil {
		return c.loc
	}
	if c != nil {
		if loc, err := time.LoadLocation(c.Timezone); err == nil {
			return loc
		}
	}
	return time.UTC
}

// IsAdmin reports whether userID is in transport.onebot.admin_ids.
func (c *Config) IsAdmin(userID string) bool {
	return slices.Contains(c.Transport.OneBot.AdminIDs, userID)
}

// Validator validates a candidate Config before an atomic hot-reload swap.
type Validator func(*Config) error

// Manager provides lock-free atomic reads and safe hot-reloading via fsnotify.
type Manager struct {
	path      string
	cur       atomic.Pointer[Config]
	validator Validator
	reloadMu  sync.Mutex // Serializes Reload / SaveAndReload / SavePersona
	mu        sync.Mutex
	listeners []func(*Config)
}

// NewManager loads the initial config, validates it, and prepares hot-reloading.
func NewManager(path string, validator Validator) (*Manager, error) {
	cfg, err := Load(path)
	if err != nil {
		return nil, err
	}
	m := &Manager{path: path, validator: validator}
	if _, err := m.commitLocked(cfg, nil); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Manager) Get() *Config { return m.cur.Load() }

// OnReload registers a callback invoked after every successful atomic reload.
func (m *Manager) OnReload(fn func(*Config)) {
	m.mu.Lock()
	m.listeners = append(m.listeners, fn)
	m.mu.Unlock()
}

// Reload parses, validates, and atomically swaps the live configuration.
func (m *Manager) Reload() (*Config, error) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	return m.reloadLocked()
}

func (m *Manager) reloadLocked() (*Config, error) {
	cfg, err := Load(m.path)
	if err != nil {
		return nil, err
	}
	return m.commitLocked(cfg, nil)
}

func (m *Manager) commitLocked(cfg *Config, writeFn func() error) (*Config, error) {
	if prev := m.cur.Load(); strings.TrimSpace(cfg.Console.Token) == "" && prev != nil && prev.Console.Token != "" {
		cfg.Console.Token = prev.Console.Token
	}
	if m.validator != nil {
		if err := m.validator(cfg); err != nil {
			return nil, err
		}
	}
	if writeFn != nil {
		if err := writeFn(); err != nil {
			return nil, err
		}
	}
	m.cur.Store(cfg)

	m.mu.Lock()
	ls := slices.Clone(m.listeners)
	m.mu.Unlock()
	for _, fn := range ls {
		fn(cfg)
	}
	return cfg, nil
}

// SaveAndReload validates raw YAML bytes, atomically writes to disk, and swaps live config.
func (m *Manager) SaveAndReload(raw []byte) (*Config, error) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	cfg, err := ParseBytes(raw, filepath.Dir(m.path))
	if err != nil {
		return nil, err
	}
	cfg.ConfigPath = m.path
	return m.commitLocked(cfg, func() error {
		if err := util.WriteFileAtomic(m.path, raw, 0o600); err != nil {
			return fmt.Errorf("config: write config: %w", err)
		}
		return nil
	})
}

// SavePersona atomically updates the active persona markdown file and hot-reloads config.
func (m *Manager) SavePersona(text string) (*Config, error) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	cur := m.cur.Load()
	if cur == nil || strings.TrimSpace(cur.PersonaPath) == "" {
		return nil, errors.New("config: persona.file is not configured")
	}
	if err := util.WriteFileAtomic(cur.PersonaPath, []byte(text), 0o600); err != nil {
		return nil, fmt.Errorf("config: write persona: %w", err)
	}
	return m.reloadLocked()
}

// Watch monitors the config (and persona) directories via fsnotify and reloads on edits.
func (m *Manager) Watch(ctx context.Context, onErr func(error)) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	absPath := absOrSelf(m.path)
	dir := filepath.Dir(absPath)
	if err := watcher.Add(dir); err != nil {
		_ = watcher.Close()
		return err
	}
	watched := map[string]bool{filepath.Base(absPath): true}
	if cur := m.cur.Load(); cur != nil && cur.PersonaPath != "" {
		if pDir := filepath.Dir(cur.PersonaPath); pDir != dir {
			_ = watcher.Add(pDir)
		}
		watched[filepath.Base(cur.PersonaPath)] = true
	}
	go func() {
		defer watcher.Close()
		var debounce *time.Timer
		defer func() {
			if debounce != nil {
				debounce.Stop()
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-watcher.Events:
				if !ok {
					return
				}
				if !watched[filepath.Base(ev.Name)] || ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
					continue
				}
				if debounce != nil {
					debounce.Stop()
				}
				debounce = time.AfterFunc(200*time.Millisecond, func() {
					if _, err := m.Reload(); err != nil && onErr != nil {
						onErr(err)
					}
				})
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				if onErr != nil {
					onErr(err)
				}
			}
		}
	}()
	return nil
}
