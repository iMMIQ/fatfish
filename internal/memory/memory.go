package memory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"golang.org/x/sync/errgroup"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
	"github.com/iMMIQ/fatfish/internal/vec"
)

// Service manages strictly channel-scoped L0/L1/L2 memory, vector search, and offline/online distillation.
type Service struct {
	store         *store.Store
	hub           *infer.Hub
	log           *slog.Logger
	dim           int
	mu            sync.RWMutex
	epIndices     map[model.ChannelID]*vec.FlatF16Index
	epLoadedCnt   int
	epLoadedMaxID int64
	ignoredBots   atomic.Pointer[map[string]struct{}]
	profileShards [64]sync.Mutex // Striped per-(channel,member) locks for L2 profile RMW
}

func (s *Service) profileLock(ch model.ChannelID, memberID string) *sync.Mutex {
	var h uint64 = 14695981039346656037
	for i := range len(ch) {
		h = (h ^ uint64(ch[i])) * 1099511628211
	}
	h = (h ^ 0xff) * 1099511628211
	for i := range len(memberID) {
		h = (h ^ uint64(memberID[i])) * 1099511628211
	}
	return &s.profileShards[h%uint64(len(s.profileShards))]
}

func NewService(st *store.Store, hub *infer.Hub, dim int, logger *slog.Logger) *Service {
	return &Service{
		store: st, hub: hub, log: cmp.Or(logger, slog.Default()),
		dim: cmp.Or(max(dim, 0), 2048), epIndices: make(map[model.ChannelID]*vec.FlatF16Index),
	}
}

// SetIgnoredBots configures external bot sender IDs excluded from L2 profile/lore distillation.
func (s *Service) SetIgnoredBots(ids []string) {
	m := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if t := strings.TrimSpace(id); t != "" {
			m[t] = struct{}{}
		}
	}
	s.ignoredBots.Store(&m)
}

func (s *Service) ignoredBotsSet() map[string]struct{} {
	if p := s.ignoredBots.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *Service) upsertEpisodeVecLocked(ch model.ChannelID, id int64, rawVec []float32) {
	idx := s.epIndices[ch]
	if idx == nil {
		idx = vec.NewFlatF16Index(s.dim, 0.0)
		s.epIndices[ch] = idx
	}
	idx.Upsert(episodeKey(id), rawVec)
	s.epLoadedCnt++
	s.epLoadedMaxID = max(s.epLoadedMaxID, id)
}

// LoadIndex streams float16 episode vectors from SQLite into per-channel RAM indices outside the write lock,
// then swaps pointers in O(1) so concurrent Recall queries never stall.
func (s *Service) LoadIndex(ctx context.Context) (int, error) {
	newIndices := make(map[model.ChannelID]*vec.FlatF16Index)
	loaded, maxID := 0, int64(0)
	_, err := s.store.StreamEpisodeEmbeds(ctx, func(id int64, ch model.ChannelID, blob []byte) {
		if len(blob) != s.dim*2 {
			return
		}
		idx := newIndices[ch]
		if idx == nil {
			idx = vec.NewFlatF16Index(s.dim, 0.0)
			newIndices[ch] = idx
		}
		if idx.UpsertPreencoded(episodeKey(id), blob) {
			loaded++
			maxID = max(maxID, id)
		}
	})
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.epIndices, s.epLoadedCnt, s.epLoadedMaxID = newIndices, loaded, maxID
	s.mu.Unlock()
	return loaded, nil
}

// BuildSnapshotWithTime constructs a channel-scoped SnapshotInput frozen ONCE at segment creation,
// including a human-readable local time anchor and recent 48h highlights without breaking KV cache.
func (s *Service) BuildSnapshotWithTime(ctx context.Context, ch model.ChannelID, activeMemberIDs []string, now time.Time, loc *time.Location) (model.SnapshotInput, error) {
	if loc == nil {
		loc = time.UTC
	}
	if now.IsZero() {
		now = time.Now()
	}

	ignored := s.ignoredBotsSet()
	memberSet := make(map[string]struct{}, len(activeMemberIDs))
	var activeFiltered []string
	for _, raw := range activeMemberIDs {
		id := strings.TrimSpace(raw)
		if _, skip := ignored[id]; id != "" && !skip {
			if _, dup := memberSet[id]; !dup {
				memberSet[id] = struct{}{}
				activeFiltered = append(activeFiltered, id)
			}
		}
	}

	var (
		rawLore  []model.LoreEntry
		notes    []model.Note
		names    map[string]string
		profiles []model.MemberProfile
		recentEp []model.Episode
		digests  []model.DailyDigest
	)
	util.RunParallel(
		func() { rawLore, _ = s.store.ListLore(ctx, ch, 30) },
		func() { notes, _ = s.store.ListNotes(ctx, ch, true) },
		func() { names, _ = s.store.GetMemberNames(ctx, ch) },
		func() {
			if len(activeFiltered) > 0 {
				profiles, _ = s.store.GetProfilesByIDs(ctx, ch, activeFiltered)
			} else {
				profiles, _ = s.store.ListProfiles(ctx, ch, 30)
			}
		},
		func() {
			if eps, err := s.store.RecentEpisodesSince(ctx, ch, now.Add(-48*time.Hour), 3); err == nil && len(eps) > 0 {
				recentEp = eps
			} else if ds, err := s.store.ListDailyDigests(ctx, ch, 1); err == nil {
				digests = ds
			}
		},
	)

	var lore, fallbackLore []model.LoreEntry
	for _, l := range rawLore {
		if !isValidLoreTerm(l.Term) || isLowQualityProfileNoise(l.Term+" "+l.Meaning) {
			continue
		}
		if l.Confidence >= 0.60 {
			lore = append(lore, l)
		} else if l.Confidence >= 0.45 {
			fallbackLore = append(fallbackLore, l)
		}
	}
	if len(lore) < 3 && len(fallbackLore) > 0 {
		lore = append(lore, fallbackLore[:min(len(fallbackLore), 5-len(lore))]...)
	}
	lore = lore[:min(len(lore), 15)]

	eligible, actIDs := make([]model.MemberProfile, 0, len(profiles)), make([]string, 0, len(profiles))
	for _, p := range profiles {
		_, skip := ignored[p.MemberID]
		_, inSet := memberSet[p.MemberID]
		if !skip && (len(memberSet) == 0 || inSet) {
			eligible = append(eligible, p)
			actIDs = append(actIDs, p.MemberID)
		}
	}
	actCounts, _ := s.store.MemberActivityCounts(ctx, ch, actIDs, now.AddDate(0, 0, -30))
	var cards []string
	for _, p := range eligible {
		if card := FormatMemberCardWithFamiliarity(p, names[p.MemberID], familiarityLabel(actCounts[p.MemberID])); card != "" {
			cards = append(cards, card)
		}
	}

	var highlights []string
	for _, ep := range recentEp {
		highlights = append(highlights, fmt.Sprintf("- [%s] %s: %s", ep.EndTS.In(loc).Format("01-02 15:04"), ep.Topic, util.ClipRunes(ep.Summary, 90)))
	}
	if len(highlights) == 0 && len(digests) > 0 {
		if d := digests[0]; now.Sub(d.CreatedAt) <= 72*time.Hour && strings.TrimSpace(d.Report) != "" {
			highlights = append(highlights, fmt.Sprintf("- [%s 群日报] %s", d.DayKey, util.ClipRunes(d.Report, 140)))
		}
	}
	return model.SnapshotInput{
		SessionTime: formatSessionTime(now.In(loc)), Lore: lore, PinnedNotes: notes, RecentHighlights: highlights, MemberCards: cards,
	}, nil
}

var dayPeriods = [24]string{
	"凌晨", "凌晨", "凌晨", "凌晨", "凌晨", "早上", "早上", "早上",
	"上午", "上午", "上午", "中午", "中午", "下午", "下午", "下午",
	"下午", "傍晚", "傍晚", "晚上", "晚上", "晚上", "晚上", "深夜",
}

func formatSessionTime(t time.Time) string {
	weekdays := [...]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}
	return fmt.Sprintf("%s %s %s %s", t.Format("2006-01-02"), weekdays[t.Weekday()], dayPeriods[t.Hour()], t.Format("15:04"))
}

// FormatMemberCard formats corroborated facts, interaction style note, and recent jokes for prompt injection.
func FormatMemberCard(p model.MemberProfile, displayName string) string {
	return FormatMemberCardWithFamiliarity(p, displayName, "")
}

// FormatMemberCardWithFamiliarity extends FormatMemberCard with an optional activity-based familiarity tag.
func FormatMemberCardWithFamiliarity(p model.MemberProfile, displayName, familiarity string) string {
	nowMs := time.Now().UnixMilli()
	type scoredFact struct {
		text  string
		score float64
	}
	var ranked []scoredFact
	for _, f := range p.Facts {
		if !f.Tentative && f.Confidence >= 0.5 && isValidProfileFact(f.Text) {
			ranked = append(ranked, scoredFact{strings.TrimSpace(f.Text), decayedFactScore(f, nowMs)})
		}
	}
	slices.SortFunc(ranked, func(a, b scoredFact) int { return cmp.Compare(b.score, a.score) })
	facts := make([]string, min(len(ranked), 5))
	for i := range facts {
		facts[i] = ranked[i].text
	}

	style := strings.TrimSpace(p.StyleNote)
	if isEnglishMetaJoke(style) {
		style = ""
	}
	var jokes []string
	for i := len(p.Jokes) - 1; i >= 0 && len(jokes) < 2; i-- {
		if t := strings.TrimSpace(p.Jokes[i].Text); t != "" && !isEnglishMetaJoke(t) && !isLowQualityProfileNoise(t) {
			jokes = append(jokes, t)
		}
	}
	slices.Reverse(jokes)

	parts := make([]string, 0, 4)
	if fam := strings.TrimSpace(familiarity); fam != "" {
		parts = append(parts, fam)
	}
	if style != "" {
		parts = append(parts, "互动风格: "+style)
	}
	if len(facts) > 0 {
		parts = append(parts, strings.Join(facts, "; "))
	}
	if len(jokes) > 0 {
		parts = append(parts, "梗: "+strings.Join(jokes, " / "))
	}
	if len(parts) == 0 {
		return ""
	}
	label := p.MemberID
	if displayName != "" && displayName != p.MemberID {
		label = fmt.Sprintf("%s(%s)", displayName, p.MemberID)
	}
	return fmt.Sprintf("- %s: %s", label, strings.Join(parts, " | "))
}

func familiarityLabel(msgCount30d int) string {
	switch {
	case msgCount30d >= 80:
		return "熟人常客"
	case msgCount30d >= 20:
		return "活跃群友"
	case msgCount30d > 0 && msgCount30d <= 3:
		return "新面孔"
	default:
		return ""
	}
}

// MemberCardDelta returns a compact one-time context line for a newly appearing mid-segment member.
func (s *Service) MemberCardDelta(ctx context.Context, ch model.ChannelID, memberID, displayName string) string {
	if _, skip := s.ignoredBotsSet()[memberID]; skip {
		return ""
	}
	p, err := s.store.GetProfile(ctx, ch, memberID)
	if err != nil || p == nil {
		return ""
	}
	counts, _ := s.store.MemberActivityCounts(ctx, ch, []string{memberID}, time.Now().AddDate(0, 0, -30))
	return FormatMemberCardWithFamiliarity(*p, displayName, familiarityLabel(counts[memberID]))
}

// RecallOptions configures channel-scoped memory search.
type RecallOptions struct {
	ChannelID        model.ChannelID
	Mode             string // "recent" | "raw" | "memory"
	Query, Sender    string
	SinceMs, UntilMs int64
	Limit            int
}

// RecallResult returns formatted channel-scoped historical evidence.
type RecallResult struct{ Summary string }

func (s *Service) resolveSenders(ctx context.Context, ch model.ChannelID, sender string) []string {
	if strings.TrimSpace(sender) == "" {
		return nil
	}
	ids, _ := s.store.ResolveMembersByAlias(ctx, ch, sender)
	return ids
}

// Recall executes strictly channel-scoped L0 or L1/L2 hybrid retrieval.
func (s *Service) Recall(ctx context.Context, opts RecallOptions) (RecallResult, error) {
	if opts.Limit <= 0 || opts.Limit > 50 {
		opts.Limit = 15
	}
	switch strings.ToLower(strings.TrimSpace(opts.Mode)) {
	case "recent", "":
		msgs, err := s.store.RecentMessages(ctx, opts.ChannelID, opts.Limit)
		if err != nil {
			return RecallResult{}, err
		}
		return RecallResult{Summary: formatMessages(msgs)}, nil

	case "raw":
		msgs, err := s.store.SearchMessagesFTS(ctx, opts.ChannelID, opts.Query, s.resolveSenders(ctx, opts.ChannelID, opts.Sender), opts.SinceMs, opts.UntilMs, opts.Limit)
		if err != nil {
			return RecallResult{}, err
		}
		if len(msgs) == 0 {
			return RecallResult{Summary: "(no matching raw messages in this channel)"}, nil
		}
		return RecallResult{Summary: formatMessages(msgs)}, nil

	case "memory":
		return s.recallHybridMemory(ctx, opts)

	default:
		return RecallResult{}, fmt.Errorf("memory: unsupported recall mode %q (use recent|raw|memory)", opts.Mode)
	}
}

func (s *Service) recallHybridMemory(ctx context.Context, opts RecallOptions) (RecallResult, error) {
	var (
		ftsEps       []model.Episode
		vecHits      []vec.Hit
		profileLines []string
		lore         []model.LoreEntry
		notes        []model.Note
		digests      []model.DailyDigest
	)
	s.mu.RLock()
	chIdx := s.epIndices[opts.ChannelID]
	hasEpVecs := chIdx != nil && chIdx.Len() > 0
	s.mu.RUnlock()

	var vecFn, senderFn func()
	if s.hub != nil && strings.TrimSpace(opts.Query) != "" && hasEpVecs {
		vecFn = func() {
			if embs, err := s.hub.Embed(ctx, []string{opts.Query}); err == nil && len(embs) == 1 && len(embs[0]) == s.dim {
				s.mu.RLock()
				idx := s.epIndices[opts.ChannelID]
				s.mu.RUnlock()
				if idx != nil {
					vecHits = idx.Search(embs[0], 20, nil)
				}
			}
		}
	}
	if strings.TrimSpace(opts.Sender) != "" {
		senderFn = func() {
			names, _ := s.store.GetMemberNames(ctx, opts.ChannelID)
			for _, id := range s.resolveSenders(ctx, opts.ChannelID, opts.Sender) {
				if p, err := s.store.GetProfile(ctx, opts.ChannelID, id); err == nil && p != nil {
					if card := FormatMemberCard(*p, names[id]); card != "" {
						profileLines = append(profileLines, card)
					}
				}
			}
		}
	}
	util.RunParallel(
		func() { ftsEps, _ = s.store.SearchEpisodesFTS(ctx, opts.ChannelID, opts.Query, 20) },
		func() { lore, _ = s.store.ListLore(ctx, opts.ChannelID, 10) },
		func() { notes, _ = s.store.ListNotes(ctx, opts.ChannelID, false) },
		func() { digests, _ = s.store.ListDailyDigests(ctx, opts.ChannelID, 3) },
		vecFn, senderFn,
	)

	ftsIDs, epMap := make([]string, len(ftsEps)), make(map[string]model.Episode, len(ftsEps))
	for i, ep := range ftsEps {
		k := episodeKey(ep.ID)
		epMap[k], ftsIDs[i] = ep, k
	}
	fused := vec.WeightedRRF([][]vec.Hit{vec.RankedHits(ftsIDs, 20), vecHits}, []float32{1.0, 1.0}, 60, 15)

	var missingIDs []int64
	for _, h := range fused {
		if _, ok := epMap[h.ID]; !ok {
			if id, err := parseEpisodeKey(h.ID); err == nil {
				missingIDs = append(missingIDs, id)
			}
		}
	}
	if len(missingIDs) > 0 {
		if fetched, err := s.store.GetEpisodesByIDs(ctx, opts.ChannelID, missingIDs); err == nil {
			for id, ep := range fetched {
				epMap[episodeKey(id)] = ep
			}
		}
	}

	candidates := make([]model.Episode, 0, len(fused))
	for _, h := range fused {
		if ep, ok := epMap[h.ID]; ok && (opts.SinceMs <= 0 || ep.EndTS.UnixMilli() >= opts.SinceMs) && (opts.UntilMs <= 0 || ep.StartTS.UnixMilli() <= opts.UntilMs) {
			candidates = append(candidates, ep)
		}
	}
	if s.hub != nil && len(candidates) > 1 && strings.TrimSpace(opts.Query) != "" {
		docs := make([]string, len(candidates))
		for i, ep := range candidates {
			docs[i] = ep.Topic + ": " + ep.Summary
		}
		if rr, err := s.hub.Rerank(ctx, opts.Query, docs); err == nil && len(rr) > 0 {
			candidates = vec.RerankItems(candidates, rr, func(r infer.RerankResult) (int, float64) { return r.Index, r.Score }, nil)
		}
	}
	candidates = candidates[:min(len(candidates), opts.Limit)]

	var sections []string
	addSection := func(title string, lines []string) {
		if len(lines) > 0 {
			sections = append(sections, "["+title+"]\n"+strings.Join(lines, "\n"))
		}
	}
	epLines := make([]string, len(candidates))
	for i, ep := range candidates {
		epLines[i] = fmt.Sprintf("- [%s] %s: %s", ep.StartTS.Format("2006-01-02 15:04"), ep.Topic, ep.Summary)
	}
	addSection("Episodes", epLines)
	addSection("Member Profiles", profileLines)

	var loreLines []string
	for _, l := range lore {
		if qLow := strings.ToLower(opts.Query); qLow == "" || strings.Contains(strings.ToLower(l.Term+l.Meaning), qLow) {
			loreLines = append(loreLines, fmt.Sprintf("- %s: %s", l.Term, l.Meaning))
		}
	}
	addSection("Lore", loreLines)

	noteLines := make([]string, len(notes))
	for i, n := range notes {
		noteLines[i] = fmt.Sprintf("- %s: %s", n.Key, n.Content)
	}
	addSection("Notes", noteLines)

	digestLines := make([]string, len(digests))
	for i, d := range digests {
		digestLines[i] = fmt.Sprintf("- [%s] %s", d.DayKey, util.ClipRunes(d.Report, 200))
	}
	addSection("Recent Daily Digests", digestLines)
	if len(sections) > 0 {
		return RecallResult{Summary: strings.Join(sections, "\n\n")}, nil
	}

	// Cold-start fallback: surface recent L0 raw messages when L1/L2 memory is empty.
	senderIDs, fbLimit := s.resolveSenders(ctx, opts.ChannelID, opts.Sender), min(opts.Limit, 10)
	var rawMsgs []model.Message
	if strings.TrimSpace(opts.Query) != "" || len(senderIDs) > 0 {
		rawMsgs, _ = s.store.SearchMessagesFTS(ctx, opts.ChannelID, opts.Query, senderIDs, opts.SinceMs, opts.UntilMs, fbLimit)
		if len(rawMsgs) == 0 && len(senderIDs) > 0 && strings.TrimSpace(opts.Query) != "" {
			rawMsgs, _ = s.store.SearchMessagesFTS(ctx, opts.ChannelID, "", senderIDs, opts.SinceMs, opts.UntilMs, fbLimit)
		}
	}
	if len(rawMsgs) > 0 {
		return RecallResult{Summary: "[Raw Message Fallback]\n" + formatMessages(rawMsgs)}, nil
	}
	return RecallResult{Summary: "(no memory records found for this channel)"}, nil
}

// --- L0 -> L1/L2 Distillation with Anti-Sarcasm Corroboration ---

// EpisodeExtraction is the structured JSON emitted by the distill model.
type EpisodeExtraction struct {
	Topic          string                     `json:"topic"`
	Summary        string                     `json:"summary"`
	Participants   []model.EpisodeParticipant `json:"participants"`
	NotableQuotes  []string                   `json:"notable_quotes"`
	CandidateFacts []struct {
		MemberID string `json:"member_id"`
		Fact     string `json:"fact"`
		Serious  bool   `json:"serious"`
	} `json:"candidate_facts"`
	CandidateJokes []struct {
		MemberID string `json:"member_id"`
		Joke     string `json:"joke"`
	} `json:"candidate_jokes"`
	MemberStyles []struct {
		MemberID string `json:"member_id"`
		Style    string `json:"style"`
	} `json:"member_styles"`
	CandidateLore []struct {
		Term    string `json:"term"`
		Meaning string `json:"meaning"`
	} `json:"candidate_lore"`
}

const (
	maxDistillMsgRunes        = 500
	maxDistillTranscriptRunes = 14000
	distillSysPrompt          = `Extract a concise structured JSON summary of this chat episode STRICTLY in Simplified Chinese (keep English only for proper acronyms/tickers).
Rules:
1. Key every participant strictly by their immutable member_id shown in parentheses, NEVER by nickname.
2. candidate_facts: ONLY enduring personal traits of THAT member expressed as short canonical Chinese tags (<=15 chars, e.g. "常驻杭州", "从事后端开发", "持有希尔顿钻卡", "患有痛风", "喜欢日料/摄影"). STRICTLY FORBIDDEN: ephemeral single-day or relative-time states ("今日需加班", "明天出门", "今晚吃火锅", "昨晚熬夜"), mistaking future travel/event plans for current location (NEVER write "当前在XX旅行" when someone is only planning a future trip), third-party news headlines, company/model/product commentary, one-off opinions, stock/crypto prices, single trades, bot commands, or sarcasm/jokes. If a message only comments on external news or tech models, output an empty candidate_facts array.
3. In summary: when members discuss trips, hotels, restaurants, airlines, visas, or tax-refund pitfalls, keep concrete destination names, specific hotel/shop names, approximate prices, and real pros/cons or pitfall warnings so future travel recall can reuse them.
4. Separate recurring group jokes/memes into candidate_jokes or candidate_lore (STRICTLY concise Simplified Chinese <=16 chars, NEVER English commentary, raw @mentions, "[Face]" tags, or generic filler exclamations like "好家伙/666/太强了", and NEVER one-off low-value banter/vulgar jokes); NEVER record sarcasm as candidate_facts.
5. Never extract candidate_facts, candidate_jokes, or member_styles for the bot itself or other bots.
6. candidate_lore: ONLY genuine group-specific slang, inside jokes, or member nicknames (at most 3 items). NEVER record standalone numbers/prices, ordinary dictionary words, universal internet memes/slang (like "V我50", "赤石", "大的要来了", "沪爷", "补药", "二游", "同担", "Oncall", "复读机", "亏麻了"), third-party bot command keywords (like "老师"), the bot's own nicknames, or generic product/library names.
7. For member_styles, capture brief interaction vibe with the group/bot in Simplified Chinese when clear (e.g. "爱互怼的熟人", "爱聊技术的老哥", "话少但爱发图"), at most 12 chars.
8. Keep arrays compact (at most 5 items each) so the JSON stays concise and valid.
9. Keep all summaries, facts, jokes, and lore strictly SFW and neutral: if chat contains explicit sexual, vulgar, or politically sensitive details, OMIT them from candidate_facts/candidate_jokes/candidate_lore completely and abstract neutrally in summary if needed.
10. Output ONLY valid compact JSON matching:
{"topic":"...","summary":"...","participants":[{"id":"...","role_in_topic":"..."}],"notable_quotes":["..."],"candidate_facts":[{"member_id":"...","fact":"...","serious":true}],"candidate_jokes":[{"member_id":"...","joke":"..."}],"member_styles":[{"member_id":"...","style":"..."}],"candidate_lore":[{"term":"...","meaning":"..."}]}`
)

// PartitionWindows groups messages into meaningful conversational episodes separated by >maxGap silence,
// >=maxMsgs valid messages, or transcript length exceeding maxDistillTranscriptRunes.
func PartitionWindows(msgs []model.Message, maxGap time.Duration, maxMsgs, minMsgs int) [][]model.Message {
	maxGap, maxMsgs, minMsgs = cmp.Or(max(maxGap, 0), 30*time.Minute), cmp.Or(max(maxMsgs, 0), 100), cmp.Or(max(minMsgs, 0), 8)
	minTextMsgs := min(minMsgs/2+1, 5)

	var windows [][]model.Message
	var cur []model.Message
	curText, curRunes := 0, 0
	flush := func() {
		if len(cur) >= minMsgs && curText >= minTextMsgs {
			windows = append(windows, cur)
		}
		cur, curText, curRunes = nil, 0, 0
	}
	for _, m := range msgs {
		txt := strings.TrimSpace(m.PlainText())
		if len([]rune(txt)) <= 1 && len(m.Parts) == 1 && m.Parts[0].Kind == model.PartText {
			continue
		}
		msgRunes := min(len([]rune(txt)), maxDistillMsgRunes) + 32
		if len(cur) > 0 && (m.CreatedAt.Sub(cur[len(cur)-1].CreatedAt) > maxGap ||
			len(cur) >= maxMsgs || (len(cur) >= minMsgs && curRunes+msgRunes > maxDistillTranscriptRunes)) {
			flush()
		}
		cur = append(cur, m)
		curRunes += msgRunes
		if slices.ContainsFunc(m.Parts, func(p model.Part) bool {
			return (p.Kind == model.PartText && len([]rune(strings.TrimSpace(p.Text))) > 1) ||
				(p.Kind == model.PartAudio && len([]rune(strings.TrimSpace(p.Transcript))) > 1) ||
				(p.Kind == model.PartCard && strings.TrimSpace(p.Title) != "")
		}) {
			curText++
		}
	}
	flush()
	return windows
}

// DistillOptions configures offline L0 -> L1/L2 memory distillation.
type DistillOptions struct {
	ChannelID                model.ChannelID
	MaxEpisodes, Concurrency int
	Role                     string
	SinceDays                int
}

// DistillChannel performs resumable offline distillation for one channel up to opts.MaxEpisodes.
func (s *Service) DistillChannel(ctx context.Context, opts DistillOptions) (int, error) {
	ch, role := opts.ChannelID, cmp.Or(opts.Role, "distill")
	afterSeq, err := s.store.GetDistillCheckpoint(ctx, ch)
	if err != nil {
		return 0, err
	}
	var sinceMs int64
	if opts.SinceDays > 0 {
		sinceMs = time.Now().AddDate(0, 0, -opts.SinceDays).UnixMilli()
	}
	msgs, err := s.store.MessagesAfterSeqSince(ctx, ch, afterSeq, sinceMs, 100000)
	if err != nil {
		return 0, err
	}
	windows := PartitionWindows(msgs, 30*time.Minute, 100, 8)
	if opts.MaxEpisodes > 0 {
		windows = windows[:min(len(windows), opts.MaxEpisodes)]
	}
	if len(windows) == 0 {
		return 0, nil
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(opts.Concurrency, 1))
	var mu sync.Mutex
	created, doneWins, contiguousIdx := 0, 0, 0
	winDone, contiguousSeq := make([]bool, len(windows)), afterSeq

	for idx, win := range windows {
		winNo := idx + 1
		g.Go(func() error {
			nCreated, err := s.distillWindowAdaptive(gctx, ch, win, role, 0)
			if err != nil {
				if errors.Is(err, infer.ErrCircuitOpen) || errors.Is(err, infer.ErrCapacityUnavailable) {
					s.log.Warn("distill aborted: upstream capacity or circuit unavailable", "channel", ch, "window", winNo, "err", err)
					return err
				}
				if gctx.Err() == nil {
					s.log.Warn("distill window failed", "channel", ch, "window", winNo, "err", err)
				}
				return nil
			}
			mu.Lock()
			created, doneWins, winDone[idx] = created+nCreated, doneWins+1, true
			for contiguousIdx < len(windows) && winDone[contiguousIdx] {
				contiguousSeq = max(contiguousSeq, windows[contiguousIdx][len(windows[contiguousIdx])-1].Seq)
				contiguousIdx++
			}
			if doneWins%10 == 0 || winNo == len(windows) {
				if contiguousSeq > afterSeq {
					_ = s.store.SetDistillCheckpoint(ctx, ch, contiguousSeq)
				}
				s.log.Info("distill progress", "channel", ch, "done", doneWins, "created", created, "total_windows", len(windows), "checkpoint_seq", contiguousSeq)
			}
			mu.Unlock()
			return nil
		})
	}
	waitErr := g.Wait()
	if contiguousSeq > afterSeq {
		_ = s.store.SetDistillCheckpoint(ctx, ch, contiguousSeq)
	}
	return created, waitErr
}

// distillWindowAdaptive retries transient errors once and halves oversized windows on device memory exhaustion.
func (s *Service) distillWindowAdaptive(ctx context.Context, ch model.ChannelID, win []model.Message, role string, depth int) (int, error) {
	for attempt := range 2 {
		ep, err := s.DistillWindow(ctx, ch, win, role)
		if err == nil {
			if ep != nil {
				return 1, nil
			}
			return 0, nil
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if infer.IsDeviceMemoryExceeded(err) {
			if len(win) < 4 || depth >= 2 {
				return 0, err
			}
			mid := len(win) / 2
			s.log.Warn("distill window exceeded device memory, splitting in half", "channel", ch, "msgs", len(win), "depth", depth+1)
			n1, err1 := s.distillWindowAdaptive(ctx, ch, win[:mid], role, depth+1)
			if err1 != nil {
				return n1, err1
			}
			n2, err2 := s.distillWindowAdaptive(ctx, ch, win[mid:], role, depth+1)
			return n1 + n2, err2
		}
		if errors.Is(err, infer.ErrCircuitOpen) || errors.Is(err, infer.ErrCapacityUnavailable) || attempt == 1 {
			return 0, err
		}
		select {
		case <-time.After(5 * time.Second):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return 0, nil
}

// DistillWindow summarizes a single message window into an L1 Episode and updates L2 profiles/lore
// using anti-sarcasm corroboration (>=2 distinct episodes before promoting tentative facts).
func (s *Service) DistillWindow(ctx context.Context, ch model.ChannelID, win []model.Message, role string) (*model.Episode, error) {
	if len(win) == 0 {
		return nil, fmt.Errorf("memory: empty window")
	}
	startSeq, endSeq := win[0].Seq, win[len(win)-1].Seq
	if startSeq > 0 && endSeq >= startSeq {
		if dup, err := s.store.HasOverlappingEpisode(ctx, ch, startSeq, endSeq); err == nil && dup {
			return nil, nil
		}
	}

	botIDs := maps.Clone(s.ignoredBotsSet())
	if botIDs == nil {
		botIDs = make(map[string]struct{})
	}
	if _, botID, _, _, ok := model.ParseChannelID(ch); ok && botID != "" {
		botIDs[botID] = struct{}{}
	}
	for _, m := range win {
		if m.FromBot && m.SenderID != "" {
			botIDs[m.SenderID] = struct{}{}
		}
	}
	distillMsgs := win
	if len(botIDs) > 0 {
		if filtered := slices.DeleteFunc(slices.Clone(win), func(m model.Message) bool {
			_, ignored := botIDs[m.SenderID]
			return !m.FromBot && ignored
		}); len(filtered) >= 3 {
			distillMsgs = filtered
		}
	}

	ext, err := infer.ChatJSON[EpisodeExtraction](ctx, s.hub, role, infer.ChatRequest{
		Messages: []infer.ChatMessage{
			{Role: "system", Content: distillSysPrompt},
			{Role: "user", Content: util.ClipRunes(formatMessages(distillMsgs), maxDistillTranscriptRunes+2000)},
		},
		MaxTokens:          2048,
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err != nil {
		return nil, err
	}
	ep := &model.Episode{
		ChannelID: ch, StartSeq: startSeq, EndSeq: endSeq, StartTS: win[0].CreatedAt, EndTS: win[len(win)-1].CreatedAt,
		Topic: cmp.Or(ext.Topic, "Conversation"), Summary: ext.Summary,
		Participants: ext.Participants, Notable: ext.NotableQuotes, CreatedAt: time.Now(),
	}

	var embedBlob []byte
	var rawVec []float32
	if s.hub != nil {
		if embs, embErr := s.hub.Embed(ctx, []string{ep.Topic + "\n" + ep.Summary}); embErr == nil && len(embs) == 1 && len(embs[0]) == s.dim {
			rawVec = embs[0]
			vec.NormalizeInPlace(rawVec)
			embedBlob = vec.EncodeFloat16(rawVec)
		} else {
			s.log.Warn("episode embed failed during distill; will backfill later", "channel", ch, "start_seq", startSeq, "end_seq", endSeq, "err", embErr)
		}
	}
	if err := s.store.SaveEpisode(ctx, ep, embedBlob); err != nil {
		return nil, err
	}
	if len(rawVec) == s.dim {
		s.mu.Lock()
		s.upsertEpisodeVecLocked(ch, ep.ID, rawVec)
		s.mu.Unlock()
	}

	isBot := func(id string) bool { _, ok := botIDs[id]; return id == "" || ok }
	for _, cf := range ext.CandidateFacts {
		if !isBot(cf.MemberID) && strings.TrimSpace(cf.Fact) != "" {
			_ = s.MergeCandidateFact(ctx, ch, cf.MemberID, cf.Fact, ep.ID, cf.Serious)
		}
	}
	for _, cj := range ext.CandidateJokes {
		if !isBot(cj.MemberID) && strings.TrimSpace(cj.Joke) != "" {
			_ = s.AddProfileJoke(ctx, ch, cj.MemberID, cj.Joke, ep.ID)
		}
	}
	for _, ms := range ext.MemberStyles {
		if !isBot(ms.MemberID) && strings.TrimSpace(ms.Style) != "" {
			_ = s.UpdateProfileStyle(ctx, ch, ms.MemberID, ms.Style)
		}
	}
	for _, cl := range ext.CandidateLore {
		if term, meaning := strings.TrimSpace(cl.Term), strings.TrimSpace(cl.Meaning); isValidLoreTerm(term) && meaning != "" {
			_ = s.store.UpsertLore(ctx, model.LoreEntry{ChannelID: ch, Term: term, Meaning: meaning, Confidence: 0.45})
		}
	}
	return ep, nil
}

// MergeCandidateFact enforces SPEC 8 anti-sarcasm corroboration (>=2 distinct episodes),
// running any remote Embed lookup outside the per-(channel, member) shard lock.
func (s *Service) MergeCandidateFact(ctx context.Context, ch model.ChannelID, memberID, factText string, episodeID int64, serious bool) error {
	if !isValidProfileFact(factText) {
		return nil
	}
	lk, trimmed := s.profileLock(ch, memberID), strings.TrimSpace(factText)
	norm := strings.ToLower(trimmed)
	findLexical := func(facts []model.ProfileFact) int {
		return slices.IndexFunc(facts, func(f model.ProfileFact) bool {
			ex := strings.ToLower(strings.TrimSpace(f.Text))
			return ex == norm || strings.Contains(ex, norm) || strings.Contains(norm, ex) || factBigramDice(ex, norm) >= 0.45
		})
	}

	lk.Lock()
	p, err := s.store.GetProfile(ctx, ch, memberID)
	if err != nil {
		lk.Unlock()
		return err
	}
	matchIdx := findLexical(p.Facts)
	if matchIdx < 0 && s.hub != nil && len(p.Facts) > 0 {
		snapTexts := make([]string, len(p.Facts))
		for i, f := range p.Facts {
			snapTexts[i] = strings.TrimSpace(f.Text)
		}
		lk.Unlock()

		var semanticMatch string
		texts := append([]string{trimmed}, snapTexts...)
		embCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		embs, eerr := s.hub.Embed(embCtx, texts)
		cancel()
		if eerr == nil && len(embs) == len(texts) && vec.NormalizeInPlace(embs[0]) {
			bestSim := float32(0.72)
			for i, txt := range snapTexts {
				if vec.NormalizeInPlace(embs[i+1]) {
					if sim := vec.Dot(embs[0], embs[i+1]); sim >= bestSim {
						bestSim, semanticMatch = sim, txt
					}
				}
			}
		}

		lk.Lock()
		if p, err = s.store.GetProfile(ctx, ch, memberID); err != nil {
			lk.Unlock()
			return err
		}
		if matchIdx = findLexical(p.Facts); matchIdx < 0 && semanticMatch != "" {
			matchIdx = slices.IndexFunc(p.Facts, func(f model.ProfileFact) bool { return strings.TrimSpace(f.Text) == semanticMatch })
		}
	}
	defer lk.Unlock()

	now := time.Now().UnixMilli()
	if matchIdx >= 0 {
		f := &p.Facts[matchIdx]
		if !slices.Contains(f.EvidenceEpisodes, episodeID) {
			f.EvidenceEpisodes = append(f.EvidenceEpisodes, episodeID)
		}
		if len(f.EvidenceEpisodes) >= 2 {
			f.Tentative, f.Confidence = false, min(0.95, 0.55+0.15*float64(len(f.EvidenceEpisodes)))
		}
		f.UpdatedAt = now
	} else {
		conf := 0.35
		if serious {
			conf = 0.45
		}
		p.Facts = append(p.Facts, model.ProfileFact{
			Text: trimmed, Confidence: conf, EvidenceEpisodes: []int64{episodeID}, Tentative: true, UpdatedAt: now,
		})
	}
	p.Facts = CompactProfileFacts(p.Facts, now)
	return s.store.SaveProfile(ctx, p)
}

const (
	maxConfirmedProfileFacts = 20
	maxTentativeProfileFacts = 15
	tentativeExpireDays      = 60.0
	factDecayHalfLifeDays    = 90.0
)

func decayedFactScore(f model.ProfileFact, nowMs int64) float64 {
	if f.UpdatedAt <= 0 || nowMs <= f.UpdatedAt {
		return f.Confidence
	}
	return f.Confidence * math.Exp(-math.Ln2*float64(nowMs-f.UpdatedAt)/(24*3600*1000*factDecayHalfLifeDays))
}

// CompactProfileFacts applies time decay, expires >60d tentative claims, and caps confirmed/tentative facts.
func CompactProfileFacts(facts []model.ProfileFact, nowMs int64) []model.ProfileFact {
	var confirmed, tentative []model.ProfileFact
	for _, f := range facts {
		if strings.TrimSpace(f.Text) == "" {
			continue
		}
		if !f.Tentative {
			confirmed = append(confirmed, f)
		} else if f.UpdatedAt <= 0 || nowMs <= f.UpdatedAt || float64(nowMs-f.UpdatedAt)/(24*3600*1000) <= tentativeExpireDays {
			tentative = append(tentative, f)
		}
	}
	slices.SortFunc(confirmed, func(a, b model.ProfileFact) int {
		return cmp.Or(cmp.Compare(decayedFactScore(b, nowMs), decayedFactScore(a, nowMs)), cmp.Compare(b.UpdatedAt, a.UpdatedAt))
	})
	slices.SortFunc(tentative, func(a, b model.ProfileFact) int { return cmp.Compare(b.UpdatedAt, a.UpdatedAt) })
	return append(slices.Clip(confirmed[:min(len(confirmed), maxConfirmedProfileFacts)]), tentative[:min(len(tentative), maxTentativeProfileFacts)]...)
}

// DistillIncremental runs bounded incremental distillation (<=5 episodes, last 30d) for one channel.
func (s *Service) DistillIncremental(ctx context.Context, ch model.ChannelID) (int, error) {
	return s.DistillChannel(ctx, DistillOptions{ChannelID: ch, MaxEpisodes: 5, Concurrency: 1, Role: "distill", SinceDays: 30})
}

// ReloadIndex refreshes the RAM float16 episode index when SQLite episode count or max ID changed.
func (s *Service) ReloadIndex(ctx context.Context) (int, error) {
	if cnt, maxID, err := s.store.EpisodeEmbedStats(ctx); err == nil {
		s.mu.RLock()
		same, curCnt := cnt == s.epLoadedCnt && maxID == s.epLoadedMaxID, s.epLoadedCnt
		s.mu.RUnlock()
		if same {
			return curCnt, nil
		}
	}
	return s.LoadIndex(ctx)
}

var (
	genericLoreStopTerms = map[string]struct{}{
		"v我50": {}, "v50": {}, "赤石": {}, "大的要来了": {},
		"ai": {}, "bot": {}, "机器人": {}, "群友": {}, "群主": {}, "管理员": {},
		"沪爷": {}, "京爷": {}, "补药": {}, "oncall": {}, "二游": {}, "男娘": {},
		"同担": {}, "复读机": {}, "亏麻了": {}, "老师": {}, "赛博养鱼": {},
		"宛平南路600号": {}, "破防": {}, "难绷": {},
	}
	factRejectPrefixes = []string{
		"指出", "转发", "分享了", "提到了", "评论了", "讨论了", "询问了", "发了一张", "发送了", "贴了",
		"今日", "今天", "明天", "明日", "昨晚", "昨天", "今晚", "刚才", "刚刚", "正在加班", "准备睡觉",
	}
	factEphemeralCues = []string{"今日需", "今天要", "今天吃", "今天买", "明天要", "今晚要", "昨晚没", "刚睡醒", "刚下班"}
	englishMetaCues   = []string{
		"is likely bait", "bait or shitpost", "exaggerated lore", "is a joke about",
		"repeatedly posting", "constantly posting", "joked about", "joking about",
		"frequently asks", "claiming to be", "pretending to be", "mocking ", "trolling ",
	}
	noiseFillers = []string{"好家伙", "666", "666666", "太强了", "哈哈", "哈哈哈", "笑死", "草", "确实", "收到", "好的"}
	noiseBadCues = []string{
		"[face]", "[表情", "好家伙 / 666", "666666 /",
		"黄段子", "开车段子", "成人玩笑", "色情", "约炮", "口交", "自慰", "嫖娼", "草逼", "操逼", "牛子", "鸡巴", "jb",
		"性爱", "高空性爱", "睾丸", "生殖器", "裸照", "鸭王", "草死你", "处男", "飞机杯", "发黄图", "清水健",
		"免费的杯子", "免费杯子", "肉棒", "做爱", "私密幻想", "亲密互动", "nsfw", "explicit sexual", "vulgar", "shitpost",
	}
)

func countScriptRunes(s string) (han, ascii int) {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			han++
		} else if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			ascii++
		}
	}
	return han, ascii
}

func isValidProfileFact(fact string) bool {
	s := strings.TrimSpace(fact)
	nRunes := len([]rune(s))
	if nRunes < 2 || nRunes > 32 || isLowQualityProfileNoise(s) ||
		util.ContainsAny(strings.ToLower(s), "http://", "https://", "www.") ||
		util.ContainsAny(s, factEphemeralCues...) ||
		slices.ContainsFunc(factRejectPrefixes, func(p string) bool { return strings.HasPrefix(s, p) }) {
		return false
	}
	_, ascii := countScriptRunes(s)
	return float64(ascii)/float64(nRunes) <= 0.60 || len(strings.Fields(s)) < 6
}

func isValidLoreTerm(term string) bool {
	trimmed := strings.TrimSpace(term)
	r := []rune(trimmed)
	_, blocked := genericLoreStopTerms[strings.ToLower(trimmed)]
	return len(r) >= 2 && len(r) <= 24 && !blocked && slices.ContainsFunc(r, unicode.IsLetter)
}

func isEnglishMetaJoke(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" || util.ContainsAny(low, englishMetaCues...) {
		return true
	}
	han, ascii := countScriptRunes(low)
	return han == 0 && (ascii >= 30 || (ascii >= 16 && len(strings.Fields(low)) >= 4))
}

func isLowQualityProfileNoise(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	return low == "" || len([]rune(low)) > 48 || strings.HasPrefix(low, "@") ||
		slices.Contains(noiseFillers, low) || util.ContainsAny(low, noiseBadCues...)
}

func (s *Service) mutateProfile(ctx context.Context, ch model.ChannelID, memberID string, fn func(*model.MemberProfile)) error {
	lk := s.profileLock(ch, memberID)
	lk.Lock()
	defer lk.Unlock()
	p, err := s.store.GetProfile(ctx, ch, memberID)
	if err != nil {
		return err
	}
	fn(p)
	return s.store.SaveProfile(ctx, p)
}

func (s *Service) AddProfileJoke(ctx context.Context, ch model.ChannelID, memberID, jokeText string, episodeID int64) error {
	trimmed := strings.TrimSpace(jokeText)
	if isEnglishMetaJoke(trimmed) || isLowQualityProfileNoise(trimmed) {
		return nil
	}
	return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) {
		p.Jokes = append(p.Jokes, model.ProfileJoke{Text: trimmed, EpisodeID: episodeID, UpdatedAt: time.Now().UnixMilli()})
		if len(p.Jokes) > 12 {
			p.Jokes = p.Jokes[len(p.Jokes)-12:]
		}
	})
}

// UpdateProfileStyle updates the concise interaction vibe note for a channel member.
func (s *Service) UpdateProfileStyle(ctx context.Context, ch model.ChannelID, memberID, style string) error {
	trimmed := strings.TrimSpace(style)
	if isEnglishMetaJoke(trimmed) || isLowQualityProfileNoise(trimmed) {
		return nil
	}
	return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) { p.StyleNote = util.ClipRunes(trimmed, 24) })
}

// ReindexEmbeddings embeds all episodes lacking float16 embeddings and reloads RAM index.
func (s *Service) ReindexEmbeddings(ctx context.Context) (int, error) {
	if s.hub == nil {
		return 0, fmt.Errorf("memory: inference hub not configured")
	}
	for {
		n, err := s.BackfillMissingEmbeddings(ctx, 128)
		if err != nil {
			return 0, err
		}
		if n == 0 {
			break
		}
	}
	return s.LoadIndex(ctx)
}

// BackfillMissingEmbeddings embeds up to limit episodes lacking valid float16 embeddings
// and upserts them directly into live per-channel RAM indices.
func (s *Service) BackfillMissingEmbeddings(ctx context.Context, limit int) (int, error) {
	if s.hub == nil || s.store == nil {
		return 0, nil
	}
	missing, err := s.store.EpisodesMissingEmbed(ctx, s.dim*2, cmp.Or(max(limit, 0), 20))
	if err != nil || len(missing) == 0 {
		return 0, err
	}
	texts := make([]string, len(missing))
	for i, ep := range missing {
		texts[i] = ep.Topic + "\n" + ep.Summary
	}
	embs, err := s.hub.Embed(ctx, texts)
	if err != nil {
		return 0, err
	}
	filled := 0
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, ep := range missing {
		if i < len(embs) && len(embs[i]) == s.dim {
			vec.NormalizeInPlace(embs[i])
			if s.store.UpdateEpisodeEmbed(ctx, ep.ID, vec.EncodeFloat16(embs[i])) == nil {
				s.upsertEpisodeVecLocked(ep.ChannelID, ep.ID, embs[i])
				filled++
			}
		}
	}
	return filled, nil
}

func episodeKey(id int64) string { return "ep:" + strconv.FormatInt(id, 10) }
func parseEpisodeKey(k string) (int64, error) {
	return strconv.ParseInt(strings.TrimPrefix(k, "ep:"), 10, 64)
}

func formatMessages(msgs []model.Message) string {
	lines := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if txt := strings.TrimSpace(m.PlainText()); txt != "" {
			lines = append(lines, fmt.Sprintf("[%s] %s(%s): %s", m.CreatedAt.Format("2006-01-02 15:04"), m.SenderName, m.SenderID, util.ClipRunes(txt, maxDistillMsgRunes)))
		}
	}
	return strings.Join(lines, "\n")
}

func factBigramDice(a, b string) float64 {
	toSet := func(s string) map[string]struct{} {
		toks := strings.Fields(store.TokenizeCJK(s))
		m := make(map[string]struct{}, len(toks))
		for _, t := range toks {
			m[t] = struct{}{}
		}
		return m
	}
	ba, bb := toSet(a), toSet(b)
	if len(ba) == 0 || len(bb) == 0 {
		return 0
	}
	inter := 0
	for k := range ba {
		if _, ok := bb[k]; ok {
			inter++
		}
	}
	return float64(2*inter) / float64(len(ba)+len(bb))
}
