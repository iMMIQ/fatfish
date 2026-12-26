package model

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"
)

// ChannelKind distinguishes group chats from direct messages.
type ChannelKind string

const (
	ChannelGroup ChannelKind = "group"
	ChannelDM    ChannelKind = "dm"
)

// ChannelID is canonical: "<platform>:<bot_id>:<kind>:<native_id>"
// e.g. "onebot:100000001:group:123456789"
type ChannelID string

// ParseChannelID parses a canonical channel ID into its components with zero allocations.
func ParseChannelID(id ChannelID) (platform, botID string, kind ChannelKind, nativeID string, ok bool) {
	s := string(id)
	var rest string
	platform, rest, ok = strings.Cut(s, ":")
	if !ok {
		return "", "", "", "", false
	}
	botID, rest, ok = strings.Cut(rest, ":")
	if !ok {
		return "", "", "", "", false
	}
	kindStr, native, ok := strings.Cut(rest, ":")
	if !ok {
		return "", "", "", "", false
	}
	return platform, botID, ChannelKind(kindStr), native, true
}

// MakeChannelID builds a canonical ChannelID.
func MakeChannelID(platform, botID string, kind ChannelKind, nativeID string) ChannelID {
	return ChannelID(platform + ":" + botID + ":" + string(kind) + ":" + nativeID)
}

// IsGroup returns true when the channel represents a group conversation.
func (c ChannelID) IsGroup() bool {
	_, _, kind, _, ok := ParseChannelID(c)
	return ok && kind == ChannelGroup
}

// NativeID returns the underlying platform group or user ID.
func (c ChannelID) NativeID() string {
	_, _, _, nativeID, _ := ParseChannelID(c)
	return nativeID
}

// ShortKey returns "<kind>:<native_id>" (e.g. "group:123456789") if valid, or "" with zero allocations.
func (c ChannelID) ShortKey() string {
	s := string(c)
	i1 := strings.IndexByte(s, ':')
	if i1 < 0 {
		return ""
	}
	rest := s[i1+1:]
	i2 := strings.IndexByte(rest, ':')
	if i2 < 0 {
		return ""
	}
	short := rest[i2+1:]
	if strings.IndexByte(short, ':') < 0 {
		return ""
	}
	return short
}

// MatchesAny reports whether c matches any entry in set by full ID, native ID, or short key.
func (c ChannelID) MatchesAny(set map[string]struct{}) bool {
	if len(set) == 0 {
		return false
	}
	if _, ok := set[string(c)]; ok {
		return true
	}
	if _, ok := set[c.NativeID()]; ok {
		return true
	}
	if sk := c.ShortKey(); sk != "" {
		_, ok := set[sk]
		return ok
	}
	return false
}

// Member represents a channel-scoped immutable participant identity.
type Member struct {
	ChannelID   ChannelID `json:"channel_id"`
	MemberID    string    `json:"member_id"`
	DisplayName string    `json:"display_name"`
	Role        string    `json:"role"` // "member" | "admin" | "owner" | "bot"
	UpdatedAt   time.Time `json:"updated_at"`
}

// PartKind identifies the normalized content part type.
type PartKind string

const (
	PartText    PartKind = "text"
	PartImage   PartKind = "image"
	PartAudio   PartKind = "audio"
	PartCard    PartKind = "card"
	PartFile    PartKind = "file"
	PartVideo   PartKind = "video"
	PartPoke    PartKind = "poke"
	PartQuote   PartKind = "quote"
	PartForward PartKind = "forward"
	PartMention PartKind = "mention"
	PartNotice  PartKind = "notice"
	PartLink    PartKind = "link"
)

// Part represents a single normalized content segment in a Message.
type Part struct {
	Kind        PartKind `json:"kind"`
	Text        string   `json:"text,omitempty"`
	MediaID     string   `json:"media_id,omitempty"`
	SHA256      string   `json:"sha256,omitempty"`
	MimeType    string   `json:"mime_type,omitempty"`
	Width       int      `json:"width,omitempty"`
	Height      int      `json:"height,omitempty"`
	FrameCount  int      `json:"frame_count,omitempty"` // >1 when SHA256 holds a multi-frame storyboard grid
	DurationMs  int      `json:"duration_ms,omitempty"`
	Transcript  string   `json:"transcript,omitempty"`
	ASRStatus   string   `json:"asr_status,omitempty"`   // "" | "pending" | "ok" | "failed"
	MediaStatus string   `json:"media_status,omitempty"` // "" | "pending" | "ok" | "too_large" | "failed" | "skipped"
	Title       string   `json:"title,omitempty"`
	Summary     string   `json:"summary,omitempty"`
	URL         string   `json:"url,omitempty"`
	FileID      string   `json:"file_id,omitempty"` // Platform file handle (e.g. OneBot record/file)
	FileSize    int64    `json:"file_size,omitempty"`
	RefMsgID    string   `json:"ref_msg_id,omitempty"`
	TargetID    string   `json:"target_id,omitempty"`
	Nodes       []Part   `json:"nodes,omitempty"`
}

// Message is the immutable normalized event persisted in L0 and passed to Rooms.
type Message struct {
	ID            int64     `json:"id,omitempty"`
	Seq           int64     `json:"seq"`
	ChannelID     ChannelID `json:"channel_id"`
	PlatformMsgID string    `json:"platform_msg_id,omitempty"`
	SenderID      string    `json:"sender_id"`
	SenderName    string    `json:"sender_name"`
	SenderRole    string    `json:"sender_role,omitempty"`
	FromBot       bool      `json:"from_bot"`
	MentionedBot  bool      `json:"mentioned_bot,omitempty"`
	RepliedToBot  bool      `json:"replied_to_bot,omitempty"`
	PokedBot      bool      `json:"poked_bot,omitempty"`
	SilentNotice  bool      `json:"silent_notice,omitempty"`
	ReplyToMsgID  string    `json:"reply_to_msg_id,omitempty"`
	Parts         []Part    `json:"parts" db:"parts_json"`
	CreatedAt     time.Time `json:"created_at"`
}

func partText(p Part, includeMeta bool) string {
	switch p.Kind {
	case PartText:
		return strings.TrimSpace(p.Text)
	case PartAudio, PartVideo:
		return strings.TrimSpace(p.Transcript)
	case PartCard:
		return strings.TrimSpace(p.Title + " " + p.Summary)
	case PartLink:
		if !includeMeta {
			return ""
		}
		if t := strings.TrimSpace(p.Text); t != "" {
			return t
		}
		return strings.TrimSpace(p.Title + " " + p.Summary)
	case PartFile:
		if includeMeta {
			return p.Title
		}
	case PartPoke, PartMention, PartNotice:
		if includeMeta {
			return p.Text
		}
	}
	return ""
}

func joinPartsText(parts []Part, includeMeta bool) string {
	var b strings.Builder
	add := func(p Part) {
		if t := partText(p, includeMeta); t != "" {
			if b.Len() > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(t)
		}
	}
	for _, p := range parts {
		add(p)
		if includeMeta {
			for _, n := range p.Nodes {
				add(n)
			}
		}
	}
	return b.String()
}

// PlainText concatenates searchable text across all parts (text, card titles, transcripts, files).
func (m Message) PlainText() string { return joinPartsText(m.Parts, true) }

// TextOnly concatenates user-authored text (text, audio transcript, card title/summary),
// excluding synthetic mention/poke/notice labels so nickname matching never misfires on @OtherBot(id).
func (m Message) TextOnly() string { return joinPartsText(m.Parts, false) }

// MentionedOther reports whether the message explicitly @-mentions someone other than the bot
// without also mentioning the bot itself.
func (m Message) MentionedOther() bool {
	if m.MentionedBot {
		return false
	}
	for _, p := range m.Parts {
		if p.Kind == PartMention && p.TargetID != "" {
			return true
		}
	}
	return false
}

// RepliedToOther reports whether the message quotes/replies to a message not sent by the bot
// (without explicitly @-mentioning the bot).
func (m Message) RepliedToOther() bool {
	return m.ReplyToMsgID != "" && !m.RepliedToBot && !m.MentionedBot
}

// DedupHash computes a stable SHA-256 hex digest of plain text for idempotent ingest.
func DedupHash(plainText string) string {
	sum := sha256.Sum256([]byte(plainText))
	return hex.EncodeToString(sum[:])
}

// DeliveryStatus tracks the lifecycle of an outbound TurnPlan.
type DeliveryStatus string

const (
	DeliveryPlanned      DeliveryStatus = "planned"
	DeliverySending      DeliveryStatus = "sending"
	DeliverySent         DeliveryStatus = "sent"
	DeliveryPartial      DeliveryStatus = "partial"
	DeliveryAbortedEpoch DeliveryStatus = "aborted_epoch"
	DeliveryAbortedRisk  DeliveryStatus = "aborted_risk"
	DeliveryFailed       DeliveryStatus = "failed"
)

// DirectMedia is a binary asset generated by a tool (e.g. PNG chart) to send directly.
type DirectMedia struct {
	Data     []byte `json:"-"`
	MimeType string `json:"mime_type"`
	Filename string `json:"filename,omitempty"`
	Caption  string `json:"caption,omitempty"`
	MediaID  string `json:"media_id,omitempty"`
	SHA256   string `json:"sha256,omitempty"`
}

// TurnPlan represents the model's planned output prior to delivery.
type TurnPlan struct {
	ChannelID      ChannelID     `json:"channel_id"`
	Epoch          int64         `json:"epoch"`
	SegmentID      int64         `json:"segment_id"`
	TriggerMsgID   string        `json:"trigger_msg_id,omitempty"`
	TriggerUserID  string        `json:"trigger_user_id,omitempty"`
	TriggerKind    string        `json:"trigger_kind,omitempty"` // "mention" | "reply" | "poke" | "thread" | "proactive" | "cron" | "dm"
	Advisory       bool          `json:"advisory,omitempty"`
	AdvisoryDomain string        `json:"advisory_domain,omitempty"`
	RawText        string        `json:"raw_text"`
	Bubbles        []string      `json:"bubbles"`
	ForwardLead    string        `json:"forward_lead,omitempty"`
	ForwardNodes   []string      `json:"forward_nodes,omitempty"`
	DirectMedia    []DirectMedia `json:"direct_media,omitempty"`
	StickerIntent  string        `json:"sticker_intent,omitempty"`
	ReactEmoji     string        `json:"react_emoji,omitempty"`
	StealMediaID   string        `json:"steal_media_id,omitempty"`
	ReplyToMsgID   string        `json:"reply_to_msg_id,omitempty"`
	MentionUserID  string        `json:"mention_user_id,omitempty"`
	PokeAfterReply bool          `json:"poke_after_reply,omitempty"`
	ModelUsed      string        `json:"model_used,omitempty"`
	Effort         string        `json:"effort,omitempty"`
	FallbackUsed   bool          `json:"fallback_used,omitempty"`
	ToolsUsed      []string      `json:"tools_used,omitempty"`
	LatencyMs      int64         `json:"latency_ms,omitempty"`
	Error          string        `json:"error,omitempty"`
}

// SentItem records an individual delivered bubble or media item in the ledger.
type SentItem struct {
	Kind          string `json:"kind"` // "text" | "image" | "sticker" | "poke" | "react"
	PlatformMsgID string `json:"platform_msg_id,omitempty"`
	Text          string `json:"text,omitempty"`
	MediaID       string `json:"media_id,omitempty"`
	StickerID     string `json:"sticker_id,omitempty"`
	SentAt        int64  `json:"sent_at"`
}

// SystemTriggerEvent is posted by internal/cron into a Room Actor's mailbox.
type SystemTriggerEvent struct {
	ChannelID  ChannelID `json:"channel_id"`
	ScheduleID int64     `json:"schedule_id,omitempty"`
	Kind       string    `json:"kind"` // "schedule" | "daily_digest" | "admin"
	Prompt     string    `json:"prompt"`
	CreatorID  string    `json:"creator_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// InboundEvent wraps messages, system triggers, or admin commands delivered to a Room Actor.
type InboundEvent struct {
	Message *Message
	System  *SystemTriggerEvent
	Command *AdminCommand
}

// AdminCommand represents an in-channel or console administrative directive.
type AdminCommand struct {
	ChannelID ChannelID
	SenderID  string
	Name      string // "reset" | "tr" | "status"
	Args      string
	Reply     chan string
}

// MediaAsset describes a canonicalized channel-scoped image stored in BlobStore.
type MediaAsset struct {
	ChannelID ChannelID `json:"channel_id"`
	MediaID   string    `json:"media_id"`
	SHA256    string    `json:"sha256"`
	MimeType  string    `json:"mime_type"`
	ByteSize  int64     `json:"byte_size"`
	Width     int       `json:"width"`
	Height    int       `json:"height"`
	SenderID  string    `json:"sender_id"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Episode represents an L1 summarized conversational episode.
type Episode struct {
	ID           int64                `json:"id"`
	ChannelID    ChannelID            `json:"channel_id"`
	StartSeq     int64                `json:"start_seq"`
	EndSeq       int64                `json:"end_seq"`
	StartTS      time.Time            `json:"start_ts"`
	EndTS        time.Time            `json:"end_ts"`
	Topic        string               `json:"topic"`
	Summary      string               `json:"summary"`
	Participants []EpisodeParticipant `json:"participants" db:"participants_json"`
	Notable      []string             `json:"notable" db:"notable_json"`
	CreatedAt    time.Time            `json:"created_at"`
}

// EpisodeParticipant links an immutable member ID to their role in an episode.
type EpisodeParticipant struct {
	MemberID string `json:"id"`
	Role     string `json:"role_in_topic"`
}

// ProfileFact is a corroborated biographical or preference fact scoped to (channel_id, member_id).
// Slot restricts facts to useful, socially appropriate categories:
// "base" | "occupation" | "expertise" | "interest" | "gear" | "preference".
type ProfileFact struct {
	Slot             string  `json:"slot,omitempty"`
	Text             string  `json:"text"`
	Confidence       float64 `json:"confidence"`
	EvidenceEpisodes []int64 `json:"evidence_episodes"`
	Tentative        bool    `json:"tentative,omitempty"`
	Serious          bool    `json:"serious,omitempty"`
	UpdatedAt        int64   `json:"updated_at"`
}

// ProfileJoke keeps jokes/memes separated from factual bio attributes.
type ProfileJoke struct {
	Text      string `json:"text"`
	EpisodeID int64  `json:"episode_id,omitempty"`
	Hits      int    `json:"hits,omitempty"`
	UpdatedAt int64  `json:"updated_at"`
}

// ProfileEvent stores a short-TTL recent status/plan (e.g. trip, interview) that auto-expires.
type ProfileEvent struct {
	Text      string `json:"text"`
	EpisodeID int64  `json:"episode_id,omitempty"`
	CreatedAt int64  `json:"created_at"`
	ExpiresAt int64  `json:"expires_at"`
}

// MemberProfile holds channel-scoped L2 facts, jokes, recent events, synthesized bio summary,
// stable style/relation notes, explicit boundary guardrails, and behavioral tags.
type MemberProfile struct {
	ChannelID          ChannelID      `json:"channel_id"`
	MemberID           string         `json:"member_id"`
	Summary            string         `json:"summary,omitempty" db:"summary"`
	Facts              []ProfileFact  `json:"facts" db:"facts_json"`
	Jokes              []ProfileJoke  `json:"jokes" db:"jokes_json"`
	RecentEvents       []ProfileEvent `json:"recent_events" db:"events_json"`
	StyleNote          string         `json:"style_note,omitempty" db:"style_note"`
	StyleHistory       []string       `json:"style_history,omitempty" db:"style_history_json"`
	RelationNote       string         `json:"relation_note,omitempty" db:"relation_note"`
	RelationHistory    []string       `json:"relation_history,omitempty" db:"relation_history_json"`
	BoundaryNote       string         `json:"boundary_note,omitempty" db:"boundary_note"`
	DismissCount       int            `json:"dismiss_count,omitempty" db:"dismiss_count"`
	LastDismissedAt    int64          `json:"last_dismissed_at,omitempty" db:"last_dismissed_at"`
	QuietUntil         int64          `json:"quiet_until,omitempty" db:"quiet_until"`
	BehaviorTag        string         `json:"behavior_tag,omitempty" db:"behavior_tag"`
	PendingObs         int            `json:"pending_obs,omitempty" db:"pending_obs"`
	LastConsolidatedAt int64          `json:"last_consolidated_at,omitempty" db:"last_consolidated_at"`
	UpdatedAt          time.Time      `json:"updated_at"`
}

// MemberBehaviorStats holds zero-LLM SQL activity metrics used to derive deterministic behavior tags.
type MemberBehaviorStats struct {
	MemberID      string
	MsgCount30d   int
	LateNightMsgs int
	DaytimeMsgs   int
	LongMsgs      int
	QuestionMsgs  int
	BotTurns30d   int
	LastSeenAt    time.Time
	PrevGapDays   int
	AliasCount    int
}

// LoreEntry represents channel-specific slang, memes, or recurring references.
type LoreEntry struct {
	ID         int64     `json:"id"`
	ChannelID  ChannelID `json:"channel_id"`
	Term       string    `json:"term"`
	Meaning    string    `json:"meaning"`
	Confidence float64   `json:"confidence"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Note represents an explicit pinned or unpinned channel-scoped fact/note.
type Note struct {
	ID        int64     `json:"id"`
	ChannelID ChannelID `json:"channel_id"`
	Key       string    `json:"key"`
	Content   string    `json:"content"`
	AuthorID  string    `json:"author_id"`
	Pinned    bool      `json:"pinned"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Sticker represents a dual-vector indexed sticker asset.
type Sticker struct {
	StickerID   string    `json:"sticker_id"`
	PackID      string    `json:"pack_id"`
	SHA256      string    `json:"sha256"`
	RelPath     string    `json:"rel_path"`
	Status      string    `json:"status"` // ready | needs_review | disabled
	OCRText     string    `json:"ocr_text"`
	IntentText  string    `json:"intent_text"`
	ContentText string    `json:"content_text"`
	CreatedAt   time.Time `json:"created_at"`
}

// Schedule represents a persistent channel-scoped one-shot or cron task.
type Schedule struct {
	ID             int64     `json:"id"`
	ChannelID      ChannelID `json:"channel_id"`
	CreatorID      string    `json:"creator_id"`
	Kind           string    `json:"kind"` // "once" | "cron"
	CronExpr       string    `json:"cron_expr"`
	MarketDaysOnly string    `json:"market_days_only,omitempty"` // "" | "cn" | "hk" | "us"
	NextRunAt      time.Time `json:"next_run_at"`
	Prompt         string    `json:"prompt"`
	Enabled        bool      `json:"enabled"`
	CreatedAt      time.Time `json:"created_at"`
}

// PriceAlert represents a zero-LLM channel-scoped market price or daily-change alert.
type PriceAlert struct {
	ID              int64     `json:"id"`
	ChannelID       ChannelID `json:"channel_id"`
	CreatorID       string    `json:"creator_id"`
	Symbol          string    `json:"symbol"`
	DisplayName     string    `json:"display_name"`
	Market          string    `json:"market"`    // "cn" | "hk" | "us" | "crypto" | "fx" | "fund"
	Condition       string    `json:"condition"` // "above" | "below" | "pct_up" | "pct_down" | "pct_abs"
	Threshold       float64   `json:"threshold"`
	CooldownMin     int       `json:"cooldown_min"` // 0 = one-shot auto-disable after firing
	LastTriggeredAt time.Time `json:"last_triggered_at,omitempty"`
	Prompt          string    `json:"prompt"`
	Enabled         bool      `json:"enabled"`
	CreatedAt       time.Time `json:"created_at"`
}

// DailyDigest stores a channel's daily activity summary.
type DailyDigest struct {
	ChannelID ChannelID `json:"channel_id"`
	DayKey    string    `json:"day_key"`
	Report    string    `json:"report"`
	StatsJSON string    `json:"stats_json"`
	CreatedAt time.Time `json:"created_at"`
}

// KVMetric records token usage and KV prefix cache telemetry for one LLM call.
type KVMetric struct {
	ID               int64     `json:"id"`
	ChannelID        ChannelID `json:"channel_id"`
	SegmentID        int64     `json:"segment_id"`
	ModelID          string    `json:"model_id"`
	Attempt          int       `json:"attempt"`
	PromptTokens     int       `json:"prompt_tokens"`
	CachedTokens     int       `json:"cached_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	PrefixHash       string    `json:"prefix_hash"`
	MissReason       string    `json:"miss_reason"`
	LatencyMs        int64     `json:"latency_ms"`
	CreatedAt        time.Time `json:"created_at"`
}

// InferError records an upstream inference failure or primary->fallback event for post-mortem diagnostics.
type InferError struct {
	ID           int64     `json:"id"`
	Role         string    `json:"role"`
	ModelID      string    `json:"model_id"`
	StatusCode   int       `json:"status_code"`
	ErrKind      string    `json:"err_kind"`
	ErrText      string    `json:"err_text"`
	FallbackUsed bool      `json:"fallback_used"`
	LatencyMs    int64     `json:"latency_ms"`
	CreatedAt    time.Time `json:"created_at"`
}

// SnapshotInput provides the channel-scoped memory components used ONCE when opening a new Frame segment.
// Lives in internal/model so internal/memory does not need to import internal/frame (SPEC §2 DAG).
type SnapshotInput struct {
	SessionTime      string // Local date/weekday/period anchor frozen at segment start
	BotIdentity      string // Immutable bot display name + self platform ID frozen at segment start
	ChannelVibe      string // Cached per-channel human rhythm/style profile frozen at segment start
	TravelStatus     string // Optional global bot travel state + local clock + weather + recent micro-diary
	TradingStatus    string // Optional global bot autonomous paper-trading portfolio snapshot
	Lore             []LoreEntry
	PinnedNotes      []Note
	PreviousSummary  string
	RecentHighlights []string // Recent 48h high-signal episodes / digest snippets
	MemberCards      []string // Pre-formatted active member summaries
}

// TravelCity defines a real-world destination in the built-in global atlas.
type TravelCity struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	NameZH      string   `json:"name_zh"`
	Country     string   `json:"country"`
	CountryZH   string   `json:"country_zh"`
	Region      string   `json:"region"` // "east_asia" | "se_asia" | "south_asia" | "middle_east" | "europe" | "north_america" | "south_america" | "africa" | "oceania" | "polar"
	Lat         float64  `json:"lat"`
	Lon         float64  `json:"lon"`
	Timezone    string   `json:"timezone"` // IANA timezone e.g. "Asia/Tokyo"
	Currency    string   `json:"currency"` // ISO 4217 e.g. "JPY"
	AirportCode string   `json:"airport_code"`
	Tags        []string `json:"tags"`
	Vibe        string   `json:"vibe"`
	HubTier     int      `json:"hub_tier"`  // 2=intercontinental hub, 1=regional hub, 0=secondary/island destination
	CostTier    int      `json:"cost_tier"` // 1=budget .. 5=ultra-expensive
}

// TravelState persists the bot's global, cross-channel consistent world-travel state machine.
type TravelState struct {
	Status               string    `json:"status"` // "staying" | "in_transit"
	CurrentCityID        string    `json:"current_city_id"`
	NextCityID           string    `json:"next_city_id,omitempty"`
	PlannedNextCityID    string    `json:"planned_next_city_id,omitempty"`
	TransitLayoverCityID string    `json:"transit_layover_city_id,omitempty"`
	TransitDelayMin      int       `json:"transit_delay_min,omitempty"`
	TransportMode        string    `json:"transport_mode,omitempty"` // "flight" | "train" | "ferry"
	ArrivedAt            time.Time `json:"arrived_at"`
	DepartAt             time.Time `json:"depart_at"`
	TransitETA           time.Time `json:"transit_eta,omitempty"`
	WeatherSummary       string    `json:"weather_summary,omitempty"`
	WeatherCode          int       `json:"weather_code"`
	WeatherTempC         float64   `json:"weather_temp_c"`
	WeatherHumidity      int       `json:"weather_humidity,omitempty"`
	WeatherTempMaxC      float64   `json:"weather_temp_max_c,omitempty"`
	WeatherTempMinC      float64   `json:"weather_temp_min_c,omitempty"`
	SunriseLocal         string    `json:"sunrise_local,omitempty"`
	SunsetLocal          string    `json:"sunset_local,omitempty"`
	PrevWeatherCode      int       `json:"prev_weather_code"`
	PrevWeatherTempC     float64   `json:"prev_weather_temp_c,omitempty"`
	RainStreak           int       `json:"rain_streak,omitempty"`
	PrevTZOffsetSec      int       `json:"prev_tz_offset_sec,omitempty"`
	PendingArrivalPost   bool      `json:"pending_arrival_post,omitempty"`
	NextJournalAt        time.Time `json:"next_journal_at,omitempty"`
	StayJSON             string    `json:"stay_json,omitempty"`
	LuggageJSON          string    `json:"luggage_json,omitempty"`
	TripArcJSON          string    `json:"trip_arc_json,omitempty"`
	LastJournalFacet     string    `json:"last_journal_facet,omitempty"`
	CarryStatusTTL       int       `json:"carry_status_ttl,omitempty"`
	TripsSinceHome       int       `json:"trips_since_home,omitempty"`
	WeatherUpdatedAt     time.Time `json:"weather_updated_at,omitempty"`
	LastJournalAt        time.Time `json:"last_journal_at,omitempty"`
	LastProactiveAt      time.Time `json:"last_proactive_at,omitempty"`
	LegCount             int       `json:"leg_count"`
	TotalDistanceKm      float64   `json:"total_distance_km"`
	StartedAt            time.Time `json:"started_at"`
	UpdatedAt            time.Time `json:"updated_at"`
}

// TravelPhoto caches a generated candid travel snapshot for cross-channel consistency and postcard embedding.
type TravelPhoto struct {
	ID        int64     `json:"id"`
	CityID    string    `json:"city_id"`
	CityName  string    `json:"city_name"`
	SceneKey  string    `json:"scene_key"` // "day_street" | "sunset_view" | "night_street" | "food" | "transit_window"
	Caption   string    `json:"caption"`
	Prompt    string    `json:"prompt"`
	SHA256    string    `json:"sha256"`
	MimeType  string    `json:"mime_type"`
	LocalHour int       `json:"local_hour"`
	Weather   string    `json:"weather,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// TravelJournalEntry records a short, persona-voiced micro-diary entry along the journey.
type TravelJournalEntry struct {
	ID        int64     `json:"id"`
	CityID    string    `json:"city_id"`
	CityName  string    `json:"city_name"`
	Country   string    `json:"country"`
	Status    string    `json:"status"` // "staying" | "in_transit"
	Weather   string    `json:"weather,omitempty"`
	LocalTime string    `json:"local_time,omitempty"`
	Kind      string    `json:"kind"` // "diary" | "arrival" | "departure" | "transit" | "extreme_weather"
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// TravelVisit records a visited city leg in chronological order for footprint maps & history.
type TravelVisit struct {
	ID            int64     `json:"id"`
	CityID        string    `json:"city_id"`
	CityName      string    `json:"city_name"`
	Country       string    `json:"country"`
	Lat           float64   `json:"lat"`
	Lon           float64   `json:"lon"`
	TransportMode string    `json:"transport_mode,omitempty"`
	DistanceKm    float64   `json:"distance_km"`
	Highlight     string    `json:"highlight,omitempty"`
	ArrivedAt     time.Time `json:"arrived_at"`
	DepartedAt    time.Time `json:"departed_at,omitempty"`
}

// TravelSuggestion records a channel-scoped member suggestion or current-city errand.
// Attribution (MemberID/MemberName) is strictly scoped to ChannelID (never leaked across channels).
type TravelSuggestion struct {
	ID         int64     `json:"id"`
	ChannelID  ChannelID `json:"channel_id"`
	MemberID   string    `json:"member_id"`
	MemberName string    `json:"member_name"`
	CityID     string    `json:"city_id"`
	CityName   string    `json:"city_name"`
	Kind       string    `json:"kind"` // "next_city" | "errand"
	Note       string    `json:"note,omitempty"`
	Status     string    `json:"status"` // "pending" | "selected" | "visited" | "expired"
	CreatedAt  time.Time `json:"created_at"`
	VisitedAt  time.Time `json:"visited_at,omitempty"`
}

// --- Autonomous Paper-Trading Portfolio (Token-Denominated) ---

// TradingAccount persists the bot's global, single-ledger autonomous trading state in Token units.
type TradingAccount struct {
	InitialTokens    float64   `json:"initial_tokens"`
	CashTokens       float64   `json:"cash_tokens"`
	TokensPerCNY     float64   `json:"tokens_per_cny"`
	RealizedPnL      float64   `json:"realized_pnl"`
	TotalFees        float64   `json:"total_fees"`
	PeakNavTokens    float64   `json:"peak_nav_tokens"`
	LastNavTokens    float64   `json:"last_nav_tokens"`
	MaxDrawdownPct   float64   `json:"max_drawdown_pct"`
	WinTrades        int       `json:"win_trades"`
	LossTrades       int       `json:"loss_trades"`
	WinStreak        int       `json:"win_streak"` // positive = consecutive wins, negative = consecutive losses
	Paused           bool      `json:"paused"`
	CircuitUntil     time.Time `json:"circuit_until,omitempty"`
	CircuitReason    string    `json:"circuit_reason,omitempty"`
	MoodText         string    `json:"mood_text,omitempty"`
	LessonsJSON      string    `json:"lessons_json,omitempty"`
	LastDecisionSlot string    `json:"last_decision_slot,omitempty"`
	LastDecisionAt   time.Time `json:"last_decision_at,omitempty"`
	LastReviewWeek   string    `json:"last_review_week,omitempty"`
	LastNavDay       string    `json:"last_nav_day,omitempty"`
	LastProactiveAt  time.Time `json:"last_proactive_at,omitempty"`
	StartedAt        time.Time `json:"started_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// TradingPosition tracks one open holding with dual native-currency and Token-denominated basis.
type TradingPosition struct {
	Symbol          string    `json:"symbol"`
	Name            string    `json:"name"`
	Market          string    `json:"market"`   // "cn" | "hk" | "us" | "crypto" | "commodity" | "fund"
	Currency        string    `json:"currency"` // "CNY" | "HKD" | "USD"
	Qty             float64   `json:"qty"`
	SellableQty     float64   `json:"sellable_qty"`
	BoughtTodayQty  float64   `json:"bought_today_qty"`
	BoughtDayKey    string    `json:"bought_day_key,omitempty"`
	AvgCostLocal    float64   `json:"avg_cost_local"`
	AvgFXToCNY      float64   `json:"avg_fx_to_cny"`
	AvgCostTokens   float64   `json:"avg_cost_tokens"` // cost per 1 unit in Token
	LastPrice       float64   `json:"last_price"`
	LastFXToCNY     float64   `json:"last_fx_to_cny"`
	LastChangePct   float64   `json:"last_change_pct"`
	HighWaterPrice  float64   `json:"high_water_price"`
	StopLossPrice   float64   `json:"stop_loss_price"`
	TakeProfitPrice float64   `json:"take_profit_price"`
	TrailingStopPct float64   `json:"trailing_stop_pct"`
	TrailingActive  bool      `json:"trailing_active"`
	Thesis          string    `json:"thesis,omitempty"`
	Invalidation    string    `json:"invalidation,omitempty"`
	PitchID         int64     `json:"pitch_id,omitempty"`
	OpenedAt        time.Time `json:"opened_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// TradingOrder records pending limit orders and filled/cancelled/rejected executions.
type TradingOrder struct {
	ID              int64     `json:"id"`
	Symbol          string    `json:"symbol"`
	Name            string    `json:"name"`
	Market          string    `json:"market"`
	Currency        string    `json:"currency"`
	Side            string    `json:"side"`       // "buy" | "sell"
	OrderType       string    `json:"order_type"` // "market" | "limit"
	Qty             float64   `json:"qty"`
	LimitPrice      float64   `json:"limit_price"`
	FillPrice       float64   `json:"fill_price"`
	FXToCNY         float64   `json:"fx_to_cny"`
	NotionalTokens  float64   `json:"notional_tokens"`
	FeeTokens       float64   `json:"fee_tokens"`
	SlippageBps     float64   `json:"slippage_bps"`
	RealizedPnL     float64   `json:"realized_pnl"`
	RealizedPnLPct  float64   `json:"realized_pnl_pct"`
	StopLossPrice   float64   `json:"stop_loss_price"`
	TakeProfitPrice float64   `json:"take_profit_price"`
	TrailingStopPct float64   `json:"trailing_stop_pct"`
	Status          string    `json:"status"`         // "pending" | "filled" | "cancelled" | "expired" | "rejected"
	TriggerSource   string    `json:"trigger_source"` // "llm" | "stop_loss" | "take_profit" | "trailing_stop" | "limit_match" | "admin"
	Thesis          string    `json:"thesis,omitempty"`
	Invalidation    string    `json:"invalidation,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	PitchID         int64     `json:"pitch_id,omitempty"`
	ExpiresAt       time.Time `json:"expires_at,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	FilledAt        time.Time `json:"filled_at,omitempty"`
}

// TradingNavPoint stores a daily mark-to-market equity snapshot plus reference market benchmarks.
type TradingNavPoint struct {
	DayKey        string    `json:"day_key"`
	NavTokens     float64   `json:"nav_tokens"`
	CashTokens    float64   `json:"cash_tokens"`
	EquityTokens  float64   `json:"equity_tokens"`
	ReturnPct     float64   `json:"return_pct"`
	DrawdownPct   float64   `json:"drawdown_pct"`
	BenchCN       float64   `json:"bench_cn"`  // CSI300 (sh000300) close
	BenchUS       float64   `json:"bench_us"`  // S&P500 (us.INX) close
	BenchBTC      float64   `json:"bench_btc"` // BTC/USDT price
	HoldingsCount int       `json:"holdings_count"`
	CreatedAt     time.Time `json:"created_at"`
}

// TradingJournalEntry logs autonomous decision audits, trade notes, and weekly reflections.
type TradingJournalEntry struct {
	ID           int64     `json:"id"`
	Kind         string    `json:"kind"` // "decision" | "trade" | "stop_loss" | "take_profit" | "trailing_stop" | "weekly_review" | "emergency" | "circuit"
	Symbol       string    `json:"symbol,omitempty"`
	MarketView   string    `json:"market_view,omitempty"`
	Diary        string    `json:"diary"`
	DecisionJSON string    `json:"decision_json,omitempty"`
	RiskNotes    string    `json:"risk_notes,omitempty"`
	NavTokens    float64   `json:"nav_tokens"`
	CreatedAt    time.Time `json:"created_at"`
}

// TradingPitch records a strictly channel-scoped member stock pitch for autonomous evaluation & boomerangs.
type TradingPitch struct {
	ID              int64     `json:"id"`
	ChannelID       ChannelID `json:"channel_id"`
	MemberID        string    `json:"member_id"`
	MemberName      string    `json:"member_name"`
	Symbol          string    `json:"symbol"`
	Name            string    `json:"name"`
	Market          string    `json:"market"`
	Note            string    `json:"note,omitempty"`
	PitchPrice      float64   `json:"pitch_price"`
	Status          string    `json:"status"` // "pending" | "adopted" | "rejected" | "closed"
	DecisionNote    string    `json:"decision_note,omitempty"`
	OutcomeNotified bool      `json:"outcome_notified"`
	CreatedAt       time.Time `json:"created_at"`
	EvaluatedAt     time.Time `json:"evaluated_at,omitempty"`
}

// TradingWatchItem tracks one symbol in the bot's active observation pool.
type TradingWatchItem struct {
	Symbol    string    `json:"symbol"`
	Name      string    `json:"name"`
	Market    string    `json:"market"`
	Note      string    `json:"note,omitempty"`
	Source    string    `json:"source"` // "llm" | "chat" | "pitch" | "seed"
	AddedAt   time.Time `json:"added_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// MemberFlag tracks a strictly channel-scoped member vow / flag for red-handed busts or due boomerangs.
type MemberFlag struct {
	ID           int64     `json:"id"`
	ChannelID    ChannelID `json:"channel_id"`
	MemberID     string    `json:"member_id"`
	MemberName   string    `json:"member_name"`
	Quote        string    `json:"quote"`
	Category     string    `json:"category"` // "sleep" | "spend" | "trade" | "quit" | "goal" | "general"
	Keyword      string    `json:"keyword,omitempty"`
	Status       string    `json:"status"` // "active" | "busted" | "checked" | "expired"
	CheckAfterAt time.Time `json:"check_after_at,omitempty"`
	ExpiresAt    time.Time `json:"expires_at,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	TriggeredAt  time.Time `json:"triggered_at,omitempty"`
}

// SteamGame caches public Steam Store metadata, live regional pricing (CNY fen), and historical low info.
// Global read-only game catalog cache (never stores channel-specific user data).
type SteamGame struct {
	AppID           int64     `json:"app_id" db:"app_id"`
	ITADID          string    `json:"itad_id,omitempty" db:"itad_id"`
	NameCN          string    `json:"name_cn" db:"name_cn"`
	NameEN          string    `json:"name_en,omitempty" db:"name_en"`
	AppType         string    `json:"app_type,omitempty" db:"app_type"` // "game" | "dlc" | "bundle" | ...
	HeaderURL       string    `json:"header_url,omitempty" db:"header_url"`
	ShortDesc       string    `json:"short_desc,omitempty" db:"short_desc"`
	ReleaseDate     string    `json:"release_date,omitempty" db:"release_date"`
	Currency        string    `json:"currency" db:"currency"` // "CNY"
	IsFree          bool      `json:"is_free" db:"is_free"`
	InitialFen      int64     `json:"initial_fen" db:"initial_fen"`
	FinalFen        int64     `json:"final_fen" db:"final_fen"`
	DiscountPct     int       `json:"discount_pct" db:"discount_pct"`
	ReviewScoreDesc string    `json:"review_score_desc,omitempty" db:"review_score_desc"`
	ReviewPct       int       `json:"review_pct" db:"review_pct"`
	ReviewTotal     int       `json:"review_total" db:"review_total"`
	HistLowFen      int64     `json:"hist_low_fen" db:"hist_low_fen"`
	HistLowCut      int       `json:"hist_low_cut" db:"hist_low_cut"`
	HistLowAt       time.Time `json:"hist_low_at,omitempty" db:"hist_low_at"`
	HistLowSource   string    `json:"hist_low_source,omitempty" db:"hist_low_source"` // "itad" | "ggdeals" | "augmented_steam" | "cheapshark" | "observed"
	HistUpdatedAt   time.Time `json:"hist_updated_at,omitempty" db:"hist_updated_at"`
	ObservedLowFen  int64     `json:"observed_low_fen" db:"observed_low_fen"`
	ObservedLowAt   time.Time `json:"observed_low_at,omitempty" db:"observed_low_at"`
	UpdatedAt       time.Time `json:"updated_at" db:"updated_at"`
}

// SteamWatch persists a strictly channel-scoped Steam price/historical-low monitor entry.
type SteamWatch struct {
	ID                   int64     `json:"id" db:"id"`
	ChannelID            ChannelID `json:"channel_id" db:"channel_id"`
	CreatorID            string    `json:"creator_id" db:"creator_id"`
	CreatorName          string    `json:"creator_name,omitempty" db:"creator_name"`
	AppID                int64     `json:"app_id" db:"app_id"`
	GameName             string    `json:"game_name" db:"game_name"`
	Mode                 string    `json:"mode" db:"mode"` // "new_low" | "match_low" | "target_price" | "discount_pct"
	TargetPriceFen       int64     `json:"target_price_fen" db:"target_price_fen"`
	MinDiscountPct       int       `json:"min_discount_pct" db:"min_discount_pct"`
	Note                 string    `json:"note,omitempty" db:"note"`
	Enabled              bool      `json:"enabled" db:"enabled"`
	LastInSale           bool      `json:"last_in_sale" db:"last_in_sale"`
	LastNotifiedPriceFen int64     `json:"last_notified_price_fen" db:"last_notified_price_fen"`
	LastNotifiedAt       time.Time `json:"last_notified_at,omitempty" db:"last_notified_at"`
	CreatedAt            time.Time `json:"created_at" db:"created_at"`
	UpdatedAt            time.Time `json:"updated_at" db:"updated_at"`
}

// SteamDealDispatch deduplicates proactive popular historical-low pushes per channel & sale cycle.
type SteamDealDispatch struct {
	ChannelID  ChannelID `json:"channel_id" db:"channel_id"`
	AppID      int64     `json:"app_id" db:"app_id"`
	PriceFen   int64     `json:"price_fen" db:"price_fen"`
	NotifiedAt time.Time `json:"notified_at" db:"notified_at"`
}
