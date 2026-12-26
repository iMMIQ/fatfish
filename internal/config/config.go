package config

import (
	"bytes"
	"cmp"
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

type (
	// Config is the root configuration matching configs/fatfish.example.yaml.
	Config struct {
		DataDir                                           string            `yaml:"data_dir" default:"./data" pos:"1"`
		Timezone                                          string            `yaml:"timezone" default:"Asia/Shanghai"`
		Transport                                         TransportConfig   `yaml:"transport"`
		Models                                            ModelsConfig      `yaml:"models"`
		Persona                                           PersonaConfig     `yaml:"persona"`
		Frame                                             FrameConfig       `yaml:"frame"`
		Policy                                            PolicyConfig      `yaml:"policy"`
		LinkParser                                        LinkParserConfig  `yaml:"link_parser"`
		Sticker                                           StickerConfig     `yaml:"sticker"`
		Travel                                            TravelConfig      `yaml:"travel"`
		Trading                                           TradingConfig     `yaml:"trading"`
		FlagCatcher                                       FlagCatcherConfig `yaml:"flag_catcher"`
		Gazette                                           GazetteConfig     `yaml:"gazette"`
		Steam                                             SteamConfig       `yaml:"steam"`
		KB                                                KBConfig          `yaml:"kb"`
		Billing                                           BillingConfig     `yaml:"billing"`
		Tools                                             ToolsConfig       `yaml:"tools"`
		MCP                                               MCPConfig         `yaml:"mcp"`
		Console                                           ConsoleConfig     `yaml:"console"`
		ConfigPath, PersonaPath, PersonaText, PersonaHash string            `yaml:"-"`
		loc                                               *time.Location    `yaml:"-"`
	}
	TransportConfig struct {
		OneBot OneBotConfig `yaml:"onebot"`
	}
	OneBotConfig struct {
		WSURL           string   `yaml:"ws_url"`
		WSListen        string   `yaml:"ws_listen"` // Optional Reverse WS listen address e.g. "0.0.0.0:6199"
		Token           string   `yaml:"token"`
		SelfID          string   `yaml:"self_id"`
		AdminIDs        []string `yaml:"admin_ids"`
		ReconnectMinSec int      `yaml:"reconnect_min_sec" default:"1"`
		ReconnectMaxSec int      `yaml:"reconnect_max_sec" default:"30"`
		APITimeoutSec   int      `yaml:"api_timeout_sec" default:"10"`
	}
	ModelsConfig struct {
		Primary          ModelEndpointConfig `yaml:"primary"`
		PrimaryFallback  ModelEndpointConfig `yaml:"primary_fallback"`
		Fast             ModelEndpointConfig `yaml:"fast"`
		Distill          ModelEndpointConfig `yaml:"distill"`
		Embed            ModelEndpointConfig `yaml:"embed"`
		Rerank           ModelEndpointConfig `yaml:"rerank"`
		ASR              ModelEndpointConfig `yaml:"asr"`
		Translate        ModelEndpointConfig `yaml:"translate"`
		Image            ModelEndpointConfig `yaml:"image"`
		Decision         ModelEndpointConfig `yaml:"decision"`
		DecisionFallback ModelEndpointConfig `yaml:"decision_fallback"`
	}
	ModelEndpointConfig struct {
		Enabled             *bool    `yaml:"enabled,omitempty"`
		Protocol            string   `yaml:"protocol,omitempty"` // Optional protocol selector for decision/rerank endpoints: "auto" | "gemini" | "systemone"
		BaseURL             string   `yaml:"base_url"`
		ProxyURL            string   `yaml:"proxy_url,omitempty"`
		APIKey              string   `yaml:"api_key"`
		Model               string   `yaml:"model"`
		Multimodal          bool     `yaml:"multimodal"`
		QueryPrefix         string   `yaml:"query_prefix,omitempty"`    // Optional query-only instruction prefix for asymmetric memory embed models
		KBQueryPrefix       string   `yaml:"kb_query_prefix,omitempty"` // Optional query-only instruction prefix for KB retrieval (empty = no prefix, never falls back to memory prefix)
		Temperature         *float64 `yaml:"temperature,omitempty"`
		TopP                *float64 `yaml:"top_p,omitempty"`
		PresencePenalty     *float64 `yaml:"presence_penalty,omitempty"`
		FrequencyPenalty    *float64 `yaml:"frequency_penalty,omitempty"`
		ReasoningEffort     string   `yaml:"reasoning_effort,omitempty"` // "none" | "minimal" | "low" | "medium" | "high" | "xhigh"
		ThinkingType        string   `yaml:"thinking_type,omitempty"`    // "enabled" | "disabled"
		ExplicitCache       bool     `yaml:"explicit_cache,omitempty"`   // Optional Gemini explicit context caching
		ExplicitCacheTTLSec int      `yaml:"explicit_cache_ttl_sec,omitempty"`
		Dim                 int      `yaml:"dim"`
		MaxBatch            int      `yaml:"max_batch"`
		TimeoutSec          int      `yaml:"timeout_sec"`
		MaxConcurrent       int      `yaml:"max_concurrent"`
	}
	PersonaConfig struct {
		File string `yaml:"file"`
	}
	FrameConfig struct {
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
		ImageDetail           string                `yaml:"image_detail,omitempty"` // Optional uniform vision detail: "" | "auto" | "low" | "medium" | "high"
		MaxImageMiB           int                   `yaml:"max_image_mib" default:"10" pos:"1"`
		AnimatedMaxFrames     int                   `yaml:"animated_max_frames" default:"6" pos:"1" clamp:"1,9"`
		VideoEnabled          *bool                 `yaml:"video_enabled,omitempty"` // Default true
		MaxInboundVideoMiB    int                   `yaml:"max_inbound_video_mib" default:"25" pos:"1" clamp:"1,50"`
		MaxVideoDurationSec   int                   `yaml:"max_video_duration_sec" default:"180" pos:"1"`
		VideoGridFrames       int                   `yaml:"video_grid_frames" default:"6" pos:"1" clamp:"1,9"`
		VideoASREnabled       *bool                 `yaml:"video_asr_enabled,omitempty"` // Default true
		VideoBGPerception     string                `yaml:"video_bg_perception"`         // "keyframes" (default) | "full" | "off"
		VideoNativeURL        bool                  `yaml:"video_native_url"`            // Optional native video_url in inspect_video
		MediaRetentionHours   int                   `yaml:"media_retention_hours" default:"24" pos:"1"`
		RoomMediaMiB          int                   `yaml:"room_media_mib" default:"256" pos:"1"`
		TotalMediaMiB         int                   `yaml:"total_media_mib" default:"1024" pos:"1"`
		FTSRetentionDays      int                   `yaml:"fts_retention_days" nonneg:"1"`
		EpisodeCenterAlpha    float64               `yaml:"episode_center_alpha" default:"0.70"`
	}
	PinnedSnapshotBudgets struct {
		Lore       int `yaml:"lore" default:"120"`
		Notes      int `yaml:"notes" default:"140"`
		Profiles   int `yaml:"profiles" default:"220"`
		Highlights int `yaml:"highlights" default:"220"`
		Travel     int `yaml:"travel" default:"260" pos:"1"`
		Trading    int `yaml:"trading" default:"240" pos:"1"`
	}
	PolicyConfig struct {
		EnabledChannels         []string                       `yaml:"enabled_channels"`
		DisabledChannels        []string                       `yaml:"disabled_channels"`
		MentionOnlyChannels     []string                       `yaml:"mention_only_channels"`
		IgnoredBots             []string                       `yaml:"ignored_bots"`
		Nicknames               []string                       `yaml:"nicknames"`
		MentionWaitSec          float64                        `yaml:"mention_wait_sec" default:"1.0"`
		ExplicitDebounceSec     float64                        `yaml:"explicit_debounce_sec"`
		MediaWaitSec            float64                        `yaml:"media_wait_sec" default:"3.0"`
		ASRWaitSec              float64                        `yaml:"asr_wait_sec" default:"4.0"`
		VideoWaitSec            float64                        `yaml:"video_wait_sec" default:"8.0" pos:"1"`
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
		CasualReasoningEffort   string                         `yaml:"casual_reasoning_effort,omitempty"`
		PlusOne                 PlusOneConfig                  `yaml:"plus_one"`
		Poke                    PokeConfig                     `yaml:"poke"`
		Advisory                AdvisoryConfig                 `yaml:"advisory"`
		Decision                DecisionPolicyConfig           `yaml:"decision"`
		Rules                   PolicyRulesConfig              `yaml:"rules"`
		Overrides               map[string]PolicyOverrideBlock `yaml:"overrides"`
	}
	AdvisoryConfig struct {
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
	DecisionPolicyConfig struct {
		Enabled              *bool   `yaml:"enabled,omitempty"`
		ProactiveReplyThresh float64 `yaml:"proactive_reply_threshold" default:"0.62" pos:"1"`
		ProactiveReactThresh float64 `yaml:"proactive_react_threshold" default:"0.55" pos:"1"`
		NightReplyThresh     float64 `yaml:"night_reply_threshold" default:"0.80" pos:"1"`
		LinkReplyThresh      float64 `yaml:"link_reply_threshold" default:"0.72" pos:"1"`
		BystanderReplyThresh float64 `yaml:"bystander_reply_threshold" default:"0.58" pos:"1"`
		AnnoyedThresh        float64 `yaml:"annoyed_threshold" default:"0.70" pos:"1"`
		RoutingTimeoutMs     int     `yaml:"routing_timeout_ms" default:"1800" pos:"1"`
	}
	PlusOneConfig struct {
		Enabled     bool    `yaml:"enabled" default:"true"`
		MinUsers    int     `yaml:"min_users" default:"3"`
		RepeatProb  float64 `yaml:"repeat_prob" default:"0.32"`
		BreakProb   float64 `yaml:"break_prob" default:"0.06"`
		TwistProb   float64 `yaml:"twist_prob" default:"0.06"`
		CooldownSec int     `yaml:"cooldown_sec" default:"180"`
	}
	PokeConfig struct {
		Mode               string  `yaml:"mode" default:"bot_only"` // bot_only | all | ignore
		CooldownSec        int     `yaml:"cooldown_sec" default:"15" nonneg:"1"`
		ReverseProb        float64 `yaml:"reverse_prob"`
		OtherPokeReplyProb float64 `yaml:"other_poke_reply_prob" default:"0.15"`
		AfterReplyProb     float64 `yaml:"after_reply_prob" default:"0.15"`
		AfterReplyMaxChars int     `yaml:"after_reply_max_chars" default:"35"`
		AfterReplyDelaySec float64 `yaml:"after_reply_delay_sec" default:"0.5"`
	}
	PolicyRulesConfig struct {
		ReplyGate          string `yaml:"reply_gate" default:"mentioned || replied_to_bot || poked || in_thread || (!is_night && cooldown_ok && (hit_nickname ? rand < 0.70 : rand < 0.03))"`
		DropStale          string `yaml:"drop_stale" default:"proactive && (new_msgs >= 4 || wait_sec >= 20)"`
		AutoCollectSticker string `yaml:"auto_collect_sticker" default:"is_group && !from_bot && image_kb > 0 && image_kb < 2048"`
	}
	PolicyOverrideBlock struct {
		ProactiveCooldownSec *int              `yaml:"proactive_cooldown_sec,omitempty"`
		ThreadMaxTurns       *int              `yaml:"thread_max_turns,omitempty"`
		DecisionReplyThresh  *float64          `yaml:"decision_reply_threshold,omitempty"`
		DecisionReactThresh  *float64          `yaml:"decision_react_threshold,omitempty"`
		Rules                PolicyRulesConfig `yaml:"rules"`
	}
	LinkParserConfig struct {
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
	StickerConfig struct {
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
	TravelConfig struct {
		Enabled                 bool     `yaml:"enabled"`
		HomeCity                string   `yaml:"home_city" default:"hangzhou" pos:"1"`
		RouteStyle              string   `yaml:"route_style" default:"realistic" pos:"1"` // "realistic" | "wander"
		StayMinDays             int      `yaml:"stay_min_days" default:"3" pos:"1"`
		StayMaxDays             int      `yaml:"stay_max_days" default:"6"`
		JournalIntervalHours    float64  `yaml:"journal_interval_hours" default:"5.0" pos:"1"`
		WeatherIntervalHours    float64  `yaml:"weather_interval_hours" default:"3.0" pos:"1"`
		JournalModel            string   `yaml:"journal_model" default:"primary" pos:"1"` // "primary" | "primary_fallback" | "fast" | "distill"
		LiveBuzz                *bool    `yaml:"live_buzz,omitempty"`                     // Default true; set false to skip arrival google_search buzz lookup
		AllowSuggestions        bool     `yaml:"allow_suggestions" default:"true"`
		ProactiveEnabled        bool     `yaml:"proactive_enabled"`
		ProactiveChannels       []string `yaml:"proactive_channels"`
		ProactiveQuietStartHour int      `yaml:"proactive_quiet_start_hour" default:"23"`
		ProactiveQuietEndHour   int      `yaml:"proactive_quiet_end_hour" default:"9"`
		ProactiveMinGapHours    float64  `yaml:"proactive_min_gap_hours" default:"36" pos:"1"`
	}
	TradingConfig struct {
		Enabled                 bool     `yaml:"enabled"`
		DryRun                  bool     `yaml:"dry_run"`
		InitialTokens           float64  `yaml:"initial_tokens" default:"100000000" pos:"1"`
		TokensPerCNY            float64  `yaml:"tokens_per_cny" default:"100" pos:"1"`
		Style                   string   `yaml:"style" default:"adaptive" pos:"1"`         // "adaptive" | "balanced" | "momentum" | "value"
		DecisionModel           string   `yaml:"decision_model" default:"primary" pos:"1"` // "primary" | "primary_fallback" | "fast" | "distill"
		AllowedMarkets          []string `yaml:"allowed_markets"`                          // defaults to all: cn, hk, us, crypto, commodity, fund
		MaxPositions            int      `yaml:"max_positions" default:"6" pos:"1" clamp:"1,20"`
		MaxSinglePosPct         float64  `yaml:"max_single_pos_pct" default:"0.25" pos:"1"`
		MaxOrderPct             float64  `yaml:"max_order_pct" default:"0.20" pos:"1"`
		MinCashPct              float64  `yaml:"min_cash_pct" default:"0.15" nonneg:"1"`
		MaxCryptoPct            float64  `yaml:"max_crypto_pct" default:"0.25" nonneg:"1"`
		MaxDailyTrades          int      `yaml:"max_daily_trades" default:"3" pos:"1" clamp:"1,20"`
		MinHoldHours            float64  `yaml:"min_hold_hours" default:"24" nonneg:"1"`
		DefaultStopLossPct      float64  `yaml:"default_stop_loss_pct" default:"0.08" pos:"1"`
		DefaultTakeProfitPct    float64  `yaml:"default_take_profit_pct" default:"0.18" pos:"1"`
		TrailingStopActivatePct float64  `yaml:"trailing_stop_activate_pct" default:"0.12" pos:"1"`
		TrailingStopDrawdownPct float64  `yaml:"trailing_stop_drawdown_pct" default:"0.06" pos:"1"`
		MaxDrawdownCircuitPct   float64  `yaml:"max_drawdown_circuit_pct" default:"0.10" pos:"1"`
		WeeklyLossCircuitPct    float64  `yaml:"weekly_loss_circuit_pct" default:"0.06" pos:"1"`
		DecisionCooldownHours   float64  `yaml:"decision_cooldown_hours" default:"4.0" pos:"1"`
		AllowPitches            bool     `yaml:"allow_pitches" default:"true"`
		QuantEngineURL          string   `yaml:"quant_engine_url,omitempty"`
		QuantEngineToken        string   `yaml:"quant_engine_token,omitempty"`
		QuantWeightPct          float64  `yaml:"quant_weight_pct" default:"0.80" pos:"1"`
		QuantTargetVolPct       float64  `yaml:"quant_target_vol_pct" default:"0.16" pos:"1"`
		ProactiveEnabled        bool     `yaml:"proactive_enabled"`
		ProactiveChannels       []string `yaml:"proactive_channels"`
		ProactiveQuietStartHour int      `yaml:"proactive_quiet_start_hour" default:"23"`
		ProactiveQuietEndHour   int      `yaml:"proactive_quiet_end_hour" default:"9"`
		ProactiveMinGapHours    float64  `yaml:"proactive_min_gap_hours" default:"24" pos:"1"`
	}
	FlagCatcherConfig struct {
		Enabled         *bool `yaml:"enabled,omitempty"` // Default true
		BustCooldownSec int   `yaml:"bust_cooldown_sec" default:"300" pos:"1"`
		MaxPerChannel   int   `yaml:"max_per_channel" default:"30" pos:"1"`
	}
	GazetteConfig struct {
		Enabled           *bool    `yaml:"enabled,omitempty"` // Default true for on-demand tool
		ProactiveEnabled  bool     `yaml:"proactive_enabled"`
		ProactiveChannels []string `yaml:"proactive_channels"`
		Weekday           int      `yaml:"weekday" default:"0"` // 0=Sunday .. 6=Saturday
		Hour              int      `yaml:"hour" default:"20"`
		Minute            int      `yaml:"minute" default:"30"`
	}
	SteamConfig struct {
		Enabled             *bool    `yaml:"enabled,omitempty"` // Default true for on-demand tool & link enrichment
		Country             string   `yaml:"country" default:"CN" pos:"1"`
		Lang                string   `yaml:"lang" default:"schinese" pos:"1"`
		ITADAPIKey          string   `yaml:"itad_api_key,omitempty"`
		GGDealsAPIKey       string   `yaml:"ggdeals_api_key,omitempty"`
		CheckIntervalMin    int      `yaml:"check_interval_min" default:"30" pos:"1" clamp:"5,360"`
		MaxWatchesPerChan   int      `yaml:"max_watches_per_channel" default:"30" pos:"1" clamp:"1,100"`
		ProactiveEnabled    bool     `yaml:"proactive_enabled"`  // Enable scheduled popular historical-low digests
		ProactiveChannels   []string `yaml:"proactive_channels"` // Explicit channel whitelist (or ["*"])
		DealsHour           int      `yaml:"deals_hour" default:"20"`
		DealsMinute         int      `yaml:"deals_minute" default:"0"`
		QuietStartHour      int      `yaml:"quiet_start_hour" default:"23"`
		QuietEndHour        int      `yaml:"quiet_end_hour" default:"9"`
		DealsMinReviews     int      `yaml:"deals_min_reviews" default:"1000" nonneg:"1"`
		DealsMinRatingPct   int      `yaml:"deals_min_rating_pct" default:"80" clamp:"0,100"`
		DealsMinDiscountPct int      `yaml:"deals_min_discount_pct" default:"30" clamp:"1,99"`
		DealsMaxItems       int      `yaml:"deals_max_items" default:"8" pos:"1" clamp:"1,15"`
		SaleDedupDays       int      `yaml:"sale_dedup_days" default:"14" pos:"1" clamp:"1,60"`
	}
	KBConfig struct {
		Enabled    bool   `yaml:"enabled"`
		Path       string `yaml:"path"`
		MaxResults int    `yaml:"max_results" default:"4"`
	}
	BillingConfig struct {
		Enabled             *bool                 `yaml:"enabled,omitempty"`
		USDCNYRate          float64               `yaml:"usd_cny_rate" default:"7.20" pos:"1"`
		Prices              []ModelPriceConfig    `yaml:"prices,omitempty"`
		MapsLimits          MapsQuotaConfig       `yaml:"maps_limits,omitempty"`
		ZhipuMonitorEnabled *bool                 `yaml:"zhipu_monitor_enabled,omitempty"`
		ZhipuMonitorURL     string                `yaml:"zhipu_monitor_url,omitempty"`
		ZhipuAPIKey         string                `yaml:"zhipu_api_key,omitempty"`
		BigQuery            BigQueryBillingConfig `yaml:"bigquery,omitempty"`
	}
	ModelPriceConfig struct {
		Model       string  `yaml:"model"`
		InputPer1M  float64 `yaml:"input_per_1m,omitempty"`
		CachedPer1M float64 `yaml:"cached_per_1m,omitempty"`
		OutputPer1M float64 `yaml:"output_per_1m,omitempty"`
		PerCallUSD  float64 `yaml:"per_call_usd,omitempty"`
		Currency    string  `yaml:"currency,omitempty"` // "USD" (default) | "CNY"
	}
	MapsQuotaConfig struct {
		AMapSearchMonthly   int   `yaml:"amap_search_monthly" default:"4800" nonneg:"1"`
		AMapRouteMonthly    int   `yaml:"amap_route_monthly" default:"140000" nonneg:"1"`
		GooglePlacesMonthly int   `yaml:"google_places_monthly" default:"950" nonneg:"1"`
		GoogleRoutesMonthly int   `yaml:"google_routes_monthly" default:"9000" nonneg:"1"`
		EnforceHardCap      *bool `yaml:"enforce_hard_cap,omitempty"`
	}
	BigQueryBillingConfig struct {
		Enabled             bool   `yaml:"enabled"`
		CredentialsFile     string `yaml:"credentials_file,omitempty"`
		ProjectID           string `yaml:"project_id,omitempty"`
		Table               string `yaml:"table,omitempty"` // project.dataset.gcp_billing_export_v1_XXXXXX
		Location            string `yaml:"location,omitempty"`
		SyncIntervalMinutes int    `yaml:"sync_interval_minutes" default:"180" pos:"1" clamp:"15,1440"`
	}
	ToolsConfig struct {
		DefaultTimeoutSec          int      `yaml:"default_timeout_sec" default:"30" pos:"1"`
		AllowRelayChannels         []string `yaml:"allow_relay_channels"`
		MaxSchedulesPerChannel     int      `yaml:"max_schedules_per_channel" default:"10" pos:"1"`
		MinCronIntervalMinutes     int      `yaml:"min_cron_interval_minutes" default:"5" pos:"1"`
		ChartFontPath              string   `yaml:"chart_font_path" default:"./assets/fonts/NotoSansSC-Regular.ttf"`
		StarlarkMaxSteps           int      `yaml:"starlark_max_steps" default:"500000" pos:"1"`
		StarlarkTimeoutSec         int      `yaml:"starlark_timeout_sec" default:"3" pos:"1"`
		SSRFAllowHosts             []string `yaml:"ssrf_allow_hosts"`
		OverseasProxyURL           string   `yaml:"overseas_proxy_url,omitempty"`
		GoogleSearchModel          string   `yaml:"google_search_model,omitempty"`
		DeepSeekAPIKey             string   `yaml:"deepseek_api_key,omitempty"`
		DeepSeekBaseURL            string   `yaml:"deepseek_base_url,omitempty" default:"https://api.deepseek.com"`
		DeepSeekImageSearchEnabled *bool    `yaml:"deepseek_image_search_enabled,omitempty"`
		AMapAPIKey                 string   `yaml:"amap_api_key,omitempty"`
		GooglePlacesAPIKey         string   `yaml:"google_places_api_key,omitempty"`
		OSRMBaseURL                string   `yaml:"osrm_base_url,omitempty"`
		OverpassBaseURL            string   `yaml:"overpass_base_url,omitempty"`
		HolidaysBaseURL            string   `yaml:"holidays_base_url,omitempty"`
		ImageGenCooldownUserSec    int      `yaml:"image_gen_cooldown_user_sec,omitempty" default:"60" nonneg:"1"`
		ImageGenCooldownChanSec    int      `yaml:"image_gen_cooldown_chan_sec,omitempty" default:"15" nonneg:"1"`
		DeepResearchEnabled        *bool    `yaml:"deep_research_enabled,omitempty"`
		DeepResearchModel          string   `yaml:"deep_research_model,omitempty"` // Optional role override: "primary" (default) | "primary_fallback" | "fast" | "distill"
	}
	MCPConfig struct {
		Servers []MCPServerConfig `yaml:"servers"`
	}
	MCPServerConfig struct {
		Name           string            `yaml:"name"`
		Transport      string            `yaml:"transport"` // "streamable_http" | "stdio"
		URL            string            `yaml:"url"`
		Command        string            `yaml:"command"`
		Args           []string          `yaml:"args"`
		Headers        map[string]string `yaml:"headers"`
		Env            map[string]string `yaml:"env"`
		TimeoutSec     int               `yaml:"timeout_sec"`
		ReadOnly       bool              `yaml:"read_only,omitempty"`
		InternalOnly   bool              `yaml:"internal_only,omitempty"`
		MaxOutputRunes int               `yaml:"max_output_runes,omitempty"`
	}
	ConsoleConfig struct {
		Enabled         bool     `yaml:"enabled" default:"true"`
		Listen          string   `yaml:"listen" default:"127.0.0.1:6185" pos:"1"`
		Token           string   `yaml:"token"`
		TrustAuthHeader string   `yaml:"trust_auth_header"`
		TrustRoleHeader string   `yaml:"trust_role_header"`
		TrustRoleValue  string   `yaml:"trust_role_value"`
		TrustedProxies  []string `yaml:"trusted_proxies,omitempty"`
	}
	Validator func(*Config) error
	// Manager provides lock-free atomic reads and safe hot-reloading via fsnotify.
	Manager struct {
		path        string
		cur         atomic.Pointer[Config]
		validator   Validator
		reloadMu    sync.Mutex // Serializes Reload / SaveAndReload / SavePersona
		lastRawHash string     // SHA-256 of (config YAML bytes, persona hash) to suppress self-triggered fsnotify double reloads
		mu          sync.Mutex
		listeners   []func(*Config)
	}
)

var envVarRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func boolOr(p *bool, def bool) bool {
	if p != nil {
		return *p
	}
	return def
}
func (m ModelEndpointConfig) IsEnabled() bool {
	return boolOr(m.Enabled, strings.TrimSpace(m.BaseURL) != "" && strings.TrimSpace(m.Model) != "")
}
func (f FrameConfig) IsVideoEnabled() bool           { return boolOr(f.VideoEnabled, true) }
func (f FrameConfig) IsVideoASREnabled() bool        { return boolOr(f.VideoASREnabled, true) }
func (a AdvisoryConfig) IsEnabled() bool             { return boolOr(a.Enabled, true) }
func (d DecisionPolicyConfig) IsEnabled() bool       { return boolOr(d.Enabled, true) }
func (c LinkParserConfig) IsSendVideoEnabled() bool  { return boolOr(c.SendVideo, true) }
func (c LinkParserConfig) IsSendImagesEnabled() bool { return boolOr(c.SendImages, true) }
func (t ToolsConfig) IsDeepResearchEnabled() bool    { return boolOr(t.DeepResearchEnabled, true) }
func (t ToolsConfig) HasDeepSeekTools() bool         { return strings.TrimSpace(t.DeepSeekAPIKey) != "" }
func (t ToolsConfig) IsDeepSeekImageSearchEnabled() bool {
	return t.HasDeepSeekTools() && boolOr(t.DeepSeekImageSearchEnabled, true)
}
func (t TravelConfig) IsLiveBuzzEnabled() bool      { return boolOr(t.LiveBuzz, true) }
func (f FlagCatcherConfig) IsEnabled() bool         { return boolOr(f.Enabled, true) }
func (g GazetteConfig) IsEnabled() bool             { return boolOr(g.Enabled, true) }
func (s SteamConfig) IsEnabled() bool               { return boolOr(s.Enabled, true) }
func (b BillingConfig) IsEnabled() bool             { return boolOr(b.Enabled, true) }
func (b BillingConfig) IsZhipuMonitorEnabled() bool { return boolOr(b.ZhipuMonitorEnabled, true) }
func (m MapsQuotaConfig) IsEnforceHardCap() bool    { return boolOr(m.EnforceHardCap, true) }
func (c *Config) IsAdmin(userID string) bool {
	return slices.Contains(c.Transport.OneBot.AdminIDs, userID)
}
func ExpandEnv(raw []byte) []byte {
	return envVarRe.ReplaceAllFunc(raw, func(m []byte) []byte { return []byte(os.Getenv(string(m[2 : len(m)-1]))) })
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
	if err == nil {
		cfg.ConfigPath = absOrSelf(path)
	}
	return cfg, err
}

// ParseBytes parses YAML configuration bytes using baseDir to resolve relative paths.
func ParseBytes(raw []byte, baseDir string) (*Config, error) {
	return parseBytes(raw, baseDir, nil, "")
}

func parseBytes(raw []byte, baseDir string, personaOverride *string, personaPath string) (*Config, error) {
	cfg := &Config{}
	rv := reflect.ValueOf(cfg).Elem()
	applyStructDefaults(rv, false)
	if err := yaml.NewDecoder(bytes.NewReader(ExpandEnv(raw))).Decode(cfg); err != nil {
		return nil, fmt.Errorf("config: parse yaml: %w", err)
	}
	applyStructDefaults(rv, true)
	applyCustomDefaults(cfg)
	if personaOverride != nil {
		cfg.PersonaPath = personaPath
		cfg.PersonaText = strings.TrimSpace(*personaOverride)
		sum := sha256.Sum256([]byte(cfg.PersonaText))
		cfg.PersonaHash = hex.EncodeToString(sum[:])
	} else if err := loadPersona(cfg, baseDir); err != nil {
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
		need := func(val float64) bool { return def != "" && (!post || (pos && val <= 0) || (nonneg && val < 0)) }
		switch fv.Kind() {
		case reflect.String:
			if def != "" && (!post || (pos && strings.TrimSpace(fv.String()) == "")) {
				fv.SetString(def)
			}
		case reflect.Bool:
			if b, err := strconv.ParseBool(def); !post && err == nil {
				fv.SetBool(b)
			}
		case reflect.Int:
			cur := fv.Int()
			if n, err := strconv.ParseInt(def, 10, 64); need(float64(cur)) && err == nil {
				cur = n
			}
			if loS, hiS, ok := strings.Cut(tag.Get("clamp"), ","); post && ok {
				lo, e1 := strconv.ParseInt(loS, 10, 64)
				if hi, e2 := strconv.ParseInt(hiS, 10, 64); e1 == nil && e2 == nil {
					cur = min(max(cur, lo), hi)
				}
			}
			fv.SetInt(cur)
		case reflect.Float64:
			if f, err := strconv.ParseFloat(def, 64); need(fv.Float()) && err == nil {
				fv.SetFloat(f)
			}
		case reflect.Ptr:
			if f, err := strconv.ParseFloat(def, 64); post && fv.IsNil() && fv.Type().Elem().Kind() == reflect.Float64 && err == nil {
				fv.Set(reflect.ValueOf(&f))
			}
		}
	}
}

func applyCustomDefaults(cfg *Config) {
	cfg.Timezone = cmp.Or(cfg.Timezone, "UTC")
	m := &cfg.Models
	m.Primary.TimeoutSec = cmp.Or(max(m.Primary.TimeoutSec, 0), 90)
	m.PrimaryFallback.TimeoutSec = cmp.Or(max(m.PrimaryFallback.TimeoutSec, 0), m.Primary.TimeoutSec)
	m.Fast.TimeoutSec, m.Distill.TimeoutSec = cmp.Or(max(m.Fast.TimeoutSec, 0), 20), cmp.Or(max(m.Distill.TimeoutSec, 0), 120)
	m.Distill.MaxConcurrent, m.Embed.Dim = cmp.Or(max(m.Distill.MaxConcurrent, 0), 1), cmp.Or(max(m.Embed.Dim, 0), 2048)
	m.Embed.TimeoutSec, m.Rerank.TimeoutSec = cmp.Or(max(m.Embed.TimeoutSec, 0), 15), cmp.Or(max(m.Rerank.TimeoutSec, 0), 15)
	m.ASR.TimeoutSec, m.Translate.TimeoutSec = cmp.Or(max(m.ASR.TimeoutSec, 0), 15), cmp.Or(max(m.Translate.TimeoutSec, 0), 30)
	m.Image.TimeoutSec = cmp.Or(max(m.Image.TimeoutSec, 0), 45)
	m.Decision.TimeoutSec = cmp.Or(max(m.Decision.TimeoutSec, 0), 5)
	m.DecisionFallback.TimeoutSec = cmp.Or(max(m.DecisionFallback.TimeoutSec, 0), 10)
	inRange := func(dst *int, lo, hi, def int) {
		if *dst < lo || *dst > hi {
			*dst = def
		}
	}
	inRange(&m.Embed.MaxBatch, 1, 128, 64)
	inRange(&m.Rerank.MaxBatch, 1, 128, 64)
	inRange(&cfg.Travel.ProactiveQuietStartHour, 0, 23, 23)
	inRange(&cfg.Travel.ProactiveQuietEndHour, 0, 23, 9)
	inRange(&cfg.Trading.ProactiveQuietStartHour, 0, 23, 23)
	inRange(&cfg.Trading.ProactiveQuietEndHour, 0, 23, 9)
	if len(cfg.Trading.AllowedMarkets) == 0 {
		cfg.Trading.AllowedMarkets = []string{"cn", "hk", "us", "crypto", "commodity", "fund"}
	}
	if rm := strings.ToLower(strings.TrimSpace(cfg.LinkParser.RenderMode)); rm == "card" || rm == "auto" {
		cfg.LinkParser.RenderMode = rm
	} else {
		cfg.LinkParser.RenderMode = "text"
	}
	cfg.LinkParser.VisionImages = min(cmp.Or(cfg.LinkParser.VisionImages, 2), 4)
	if bg := strings.ToLower(strings.TrimSpace(cfg.Frame.VideoBGPerception)); bg == "off" || bg == "full" {
		cfg.Frame.VideoBGPerception = bg
	} else {
		cfg.Frame.VideoBGPerception = "keyframes"
	}
	if cfg.Travel.StayMaxDays < cfg.Travel.StayMinDays {
		cfg.Travel.StayMaxDays = cfg.Travel.StayMinDays + 2
	}
}

func loadPersona(cfg *Config, baseDir string) error {
	if p := strings.TrimSpace(cfg.Persona.File); p == "" {
		cfg.PersonaText = "You are fatfish, a concise, helpful multimodal assistant."
	} else {
		data, err := os.ReadFile(p)
		if err != nil && !filepath.IsAbs(p) && baseDir != "" {
			cand := filepath.Join(baseDir, p)
			if d2, e2 := os.ReadFile(cand); e2 == nil {
				p, data, err = cand, d2, nil
			}
		}
		if err != nil {
			return fmt.Errorf("config: read persona %s: %w", cfg.Persona.File, err)
		}
		cfg.PersonaPath, cfg.PersonaText = absOrSelf(p), strings.TrimSpace(string(data))
	}
	sum := sha256.Sum256([]byte(cfg.PersonaText))
	cfg.PersonaHash = hex.EncodeToString(sum[:])
	return nil
}

func validOpt(v string, allowed ...string) bool {
	s := strings.ToLower(strings.TrimSpace(v))
	return s == "" || slices.Contains(allowed, s)
}

func validateBasic(cfg *Config) error {
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		return fmt.Errorf("config: invalid timezone %q: %w", cfg.Timezone, err)
	}
	cfg.loc = loc
	switch {
	case cfg.Frame.TrimHighWater <= 0 || cfg.Frame.TrimHighWater >= 1:
		return errors.New("config: frame.trim_high_water must be in (0, 1)")
	case cfg.Frame.TrimLowWater >= cfg.Frame.TrimHighWater:
		return errors.New("config: frame.trim_low_water must be less than trim_high_water")
	case !validOpt(cfg.Frame.ImageDetail, "auto", "low", "medium", "high"):
		return fmt.Errorf("config: invalid frame.image_detail %q (use auto|low|medium|high)", cfg.Frame.ImageDetail)
	case cfg.Sticker.DocCenteringAlpha < 0 || cfg.Sticker.DocCenteringAlpha > 1:
		return errors.New("config: sticker.doc_centering_alpha must be in [0, 1]")
	case !validOpt(cfg.Travel.RouteStyle, "realistic", "wander"):
		return fmt.Errorf("config: invalid travel.route_style %q (use realistic|wander)", cfg.Travel.RouteStyle)
	case !validOpt(cfg.Travel.JournalModel, "primary", "primary_fallback", "fast", "distill"):
		return fmt.Errorf("config: invalid travel.journal_model %q (use primary|primary_fallback|fast|distill)", cfg.Travel.JournalModel)
	case !validOpt(cfg.Tools.DeepResearchModel, "primary", "primary_fallback", "fast", "distill"):
		return fmt.Errorf("config: invalid tools.deep_research_model %q (use primary|primary_fallback|fast|distill)", cfg.Tools.DeepResearchModel)
	case !validOpt(cfg.Trading.Style, "adaptive", "balanced", "momentum", "value"):
		return fmt.Errorf("config: invalid trading.style %q (use adaptive|balanced|momentum|value)", cfg.Trading.Style)
	case !validOpt(cfg.Trading.DecisionModel, "primary", "primary_fallback", "fast", "distill"):
		return fmt.Errorf("config: invalid trading.decision_model %q (use primary|primary_fallback|fast|distill)", cfg.Trading.DecisionModel)
	case cfg.Trading.MaxSinglePosPct <= 0 || cfg.Trading.MaxSinglePosPct > 1:
		return errors.New("config: trading.max_single_pos_pct must be in (0, 1]")
	case cfg.Trading.MaxOrderPct <= 0 || cfg.Trading.MaxOrderPct > 1:
		return errors.New("config: trading.max_order_pct must be in (0, 1]")
	case cfg.Trading.MinCashPct < 0 || cfg.Trading.MinCashPct >= 1:
		return errors.New("config: trading.min_cash_pct must be in [0, 1)")
	case cfg.Trading.MaxCryptoPct < 0 || cfg.Trading.MaxCryptoPct > 1:
		return errors.New("config: trading.max_crypto_pct must be in [0, 1]")
	case cfg.Trading.DefaultStopLossPct <= 0 || cfg.Trading.DefaultStopLossPct >= 1:
		return errors.New("config: trading.default_stop_loss_pct must be in (0, 1)")
	case cfg.Trading.DefaultTakeProfitPct <= 0 || cfg.Trading.DefaultTakeProfitPct > 5:
		return errors.New("config: trading.default_take_profit_pct must be in (0, 5]")
	case cfg.Trading.MaxDrawdownCircuitPct <= 0 || cfg.Trading.MaxDrawdownCircuitPct >= 1:
		return errors.New("config: trading.max_drawdown_circuit_pct must be in (0, 1)")
	case cfg.Trading.WeeklyLossCircuitPct <= 0 || cfg.Trading.WeeklyLossCircuitPct >= 1:
		return errors.New("config: trading.weekly_loss_circuit_pct must be in (0, 1)")
	case cfg.Gazette.Weekday < 0 || cfg.Gazette.Weekday > 6:
		return errors.New("config: gazette.weekday must be in [0, 6]")
	case cfg.Gazette.Hour < 0 || cfg.Gazette.Hour > 23:
		return errors.New("config: gazette.hour must be in [0, 23]")
	case cfg.Gazette.Minute < 0 || cfg.Gazette.Minute > 59:
		return errors.New("config: gazette.minute must be in [0, 59]")
	case cfg.Steam.DealsHour < 0 || cfg.Steam.DealsHour > 23:
		return errors.New("config: steam.deals_hour must be in [0, 23]")
	case cfg.Steam.DealsMinute < 0 || cfg.Steam.DealsMinute > 59:
		return errors.New("config: steam.deals_minute must be in [0, 59]")
	case cfg.Steam.QuietStartHour < 0 || cfg.Steam.QuietStartHour > 23:
		return errors.New("config: steam.quiet_start_hour must be in [0, 23]")
	case cfg.Steam.QuietEndHour < 0 || cfg.Steam.QuietEndHour > 23:
		return errors.New("config: steam.quiet_end_hour must be in [0, 23]")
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
	if c != nil {
		if c.loc != nil {
			return c.loc
		}
		if loc, err := time.LoadLocation(c.Timezone); err == nil {
			return loc
		}
	}
	return time.UTC
}

func configRawFingerprint(rawYAML []byte, personaHash string) string {
	h := sha256.New()
	_, _ = h.Write(rawYAML)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(personaHash))
	return hex.EncodeToString(h.Sum(nil))
}

// NewManager loads the initial config, validates it, and prepares hot-reloading.
func NewManager(path string, validator Validator) (*Manager, error) {
	m := &Manager{path: path, validator: validator}
	raw, err := os.ReadFile(path)
	var cfg *Config
	if err == nil {
		cfg, err = ParseBytes(raw, filepath.Dir(path))
		if err == nil {
			cfg.ConfigPath = absOrSelf(path)
		}
	} else {
		err = fmt.Errorf("config: read %s: %w", path, err)
	}
	if _, err = m.commitLocked(cfg, err, raw, nil); err != nil {
		return nil, err
	}
	return m, nil
}
func (m *Manager) Get() *Config { return m.cur.Load() }
func (m *Manager) OnReload(fn func(*Config)) {
	m.mu.Lock()
	m.listeners = append(m.listeners, fn)
	m.mu.Unlock()
}
func (m *Manager) Reload() (*Config, error) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	raw, err := os.ReadFile(m.path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", m.path, err)
	}
	cfg, err := ParseBytes(raw, filepath.Dir(m.path))
	if err == nil {
		cfg.ConfigPath = absOrSelf(m.path)
	}
	return m.commitLocked(cfg, err, raw, nil)
}

func (m *Manager) reloadIfChanged() (*Config, error) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	raw, err := os.ReadFile(m.path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", m.path, err)
	}
	if cur := m.cur.Load(); cur != nil && m.lastRawHash != "" {
		pHash := cur.PersonaHash
		if cur.PersonaPath != "" {
			if pb, perr := os.ReadFile(cur.PersonaPath); perr == nil {
				sum := sha256.Sum256([]byte(strings.TrimSpace(string(pb))))
				pHash = hex.EncodeToString(sum[:])
			}
		}
		if configRawFingerprint(raw, pHash) == m.lastRawHash {
			return cur, nil
		}
	}
	cfg, err := ParseBytes(raw, filepath.Dir(m.path))
	if err == nil {
		cfg.ConfigPath = absOrSelf(m.path)
	}
	return m.commitLocked(cfg, err, raw, nil)
}

func (m *Manager) commitLocked(cfg *Config, loadErr error, rawYAML []byte, writeFn func() error) (*Config, error) {
	if loadErr != nil {
		return nil, loadErr
	}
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
	if len(rawYAML) > 0 {
		m.lastRawHash = configRawFingerprint(rawYAML, cfg.PersonaHash)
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
	if err == nil {
		cfg.ConfigPath = absOrSelf(m.path)
	}
	return m.commitLocked(cfg, err, raw, func() error {
		if werr := util.WriteFileAtomic(m.path, raw, 0o600); werr != nil {
			return fmt.Errorf("config: write config: %w", werr)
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
	if strings.TrimSpace(text) == "" {
		return nil, errors.New("config: persona text cannot be empty")
	}
	if len(text) > 256<<10 {
		return nil, errors.New("config: persona text exceeds 256 KiB limit")
	}
	raw, err := os.ReadFile(m.path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", m.path, err)
	}
	personaPath := cur.PersonaPath
	cfg, err := parseBytes(raw, filepath.Dir(m.path), &text, personaPath)
	if err == nil {
		cfg.ConfigPath = absOrSelf(m.path)
	}
	return m.commitLocked(cfg, err, raw, func() error {
		if werr := util.WriteFileAtomic(personaPath, []byte(text), 0o600); werr != nil {
			return fmt.Errorf("config: write persona: %w", werr)
		}
		return nil
	})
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
	watchedDirs := map[string]bool{dir: true}
	var watched map[string]bool
	var personaPath string
	syncPersonaWatch := func() {
		newPath := ""
		if cur := m.cur.Load(); cur != nil {
			newPath = cur.PersonaPath
		}
		if watched != nil && newPath == personaPath {
			return
		}
		personaPath = newPath
		watched = map[string]bool{filepath.Base(absPath): true}
		if newPath != "" {
			if pDir := filepath.Dir(newPath); !watchedDirs[pDir] {
				if aerr := watcher.Add(pDir); aerr == nil {
					watchedDirs[pDir] = true
				}
			}
			watched[filepath.Base(newPath)] = true
		}
	}
	syncPersonaWatch()
	go func() {
		defer watcher.Close()
		debounce := time.NewTimer(time.Hour)
		debounce.Stop()
		defer debounce.Stop()
		report := func(err error) {
			if err != nil && onErr != nil {
				onErr(err)
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-debounce.C:
				_, err := m.reloadIfChanged()
				if err == nil {
					syncPersonaWatch()
				}
				report(err)
			case ev, ok := <-watcher.Events:
				if !ok {
					return
				}
				evAbs := absOrSelf(ev.Name)
				matchesTarget := evAbs == absPath || (personaPath != "" && evAbs == personaPath) || watched[filepath.Base(ev.Name)]
				if matchesTarget && ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) != 0 {
					debounce.Reset(200 * time.Millisecond)
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				report(err)
			}
		}
	}()
	return nil
}
