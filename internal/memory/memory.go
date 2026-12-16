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
	ignoredBots   atomic.Pointer[map[string]bool]
	profileShards [64]sync.Mutex
}

func NewService(st *store.Store, hub *infer.Hub, dim int, logger *slog.Logger) *Service {
	return &Service{store: st, hub: hub, log: cmp.Or(logger, slog.Default()), dim: cmp.Or(max(dim, 0), 2048), epIndices: make(map[model.ChannelID]*vec.FlatF16Index)}
}
func (s *Service) profileLock(ch model.ChannelID, memberID string) *sync.Mutex {
	h := uint64(14695981039346656037)
	for _, part := range [3]string{string(ch), "\xff", memberID} {
		for i := range len(part) {
			h = (h ^ uint64(part[i])) * 1099511628211
		}
	}
	return &s.profileShards[h%uint64(len(s.profileShards))]
}
func (s *Service) SetIgnoredBots(ids []string) {
	m := make(map[string]bool, len(ids))
	for _, id := range ids {
		if t := strings.TrimSpace(id); t != "" {
			m[t] = true
		}
	}
	s.ignoredBots.Store(&m)
}

func (s *Service) ignoredBotsSet() map[string]bool {
	if p := s.ignoredBots.Load(); p != nil {
		return *p
	}
	return nil
}
func getOrNewIndex(m map[model.ChannelID]*vec.FlatF16Index, ch model.ChannelID, dim int) *vec.FlatF16Index {
	if idx := m[ch]; idx != nil {
		return idx
	}
	m[ch] = vec.NewFlatF16Index(dim, 0)
	return m[ch]
}
func (s *Service) upsertEpisodeVecLocked(ch model.ChannelID, id int64, rawVec []float32) {
	getOrNewIndex(s.epIndices, ch, s.dim).Upsert(episodeKey(id), rawVec)
	s.epLoadedCnt, s.epLoadedMaxID = s.epLoadedCnt+1, max(s.epLoadedMaxID, id)
}

// LoadIndex streams float16 episode vectors from SQLite into RAM outside the write lock and swaps in O(1).
func (s *Service) LoadIndex(ctx context.Context) (int, error) {
	newIndices, loaded, maxID := make(map[model.ChannelID]*vec.FlatF16Index), 0, int64(0)
	if _, err := s.store.StreamEpisodeEmbeds(ctx, func(id int64, ch model.ChannelID, blob []byte) {
		if len(blob) == s.dim*2 && getOrNewIndex(newIndices, ch, s.dim).UpsertPreencoded(episodeKey(id), blob) {
			loaded, maxID = loaded+1, max(maxID, id)
		}
	}); err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.epIndices, s.epLoadedCnt, s.epLoadedMaxID = newIndices, loaded, maxID
	s.mu.Unlock()
	return loaded, nil
}

func fmtLines[T any](items []T, fn func(T) string) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		if line := fn(it); line != "" {
			out = append(out, line)
		}
	}
	return out
}

// BuildSnapshotWithTime constructs a channel-scoped SnapshotInput frozen ONCE at segment creation.
func (s *Service) BuildSnapshotWithTime(ctx context.Context, ch model.ChannelID, activeMemberIDs []string, now time.Time, loc *time.Location) (model.SnapshotInput, error) {
	if now.IsZero() {
		now = time.Now()
	}
	now = now.In(cmp.Or(loc, time.UTC))
	ignored, memberSet, activeFiltered := s.ignoredBotsSet(), make(map[string]bool, len(activeMemberIDs)), make([]string, 0, len(activeMemberIDs))
	for _, raw := range activeMemberIDs {
		if id := strings.TrimSpace(raw); id != "" && !ignored[id] && !memberSet[id] {
			memberSet[id], activeFiltered = true, append(activeFiltered, id)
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
			if recentEp, _ = s.store.RecentEpisodesSince(ctx, ch, now.Add(-48*time.Hour), 3); len(recentEp) == 0 {
				digests, _ = s.store.ListDailyDigests(ctx, ch, 1)
			}
		},
	)
	var lore []model.LoreEntry
	for _, l := range rawLore {
		if !isValidLoreTerm(l.Term) || isLowQualityProfileNoise(l.Term+" "+l.Meaning) || l.Confidence < 0.45 {
			continue
		}
		if (l.Confidence < 0.60 && (len(lore) >= 5 || (len(lore) >= 3 && lore[2].Confidence >= 0.60))) || len(lore) == 15 {
			break
		}
		lore = append(lore, l)
	}
	profiles = slices.DeleteFunc(profiles, func(p model.MemberProfile) bool {
		return ignored[p.MemberID] || (len(memberSet) > 0 && !memberSet[p.MemberID])
	})
	profIDs := fmtLines(profiles, func(p model.MemberProfile) string { return p.MemberID })
	since30d := now.AddDate(0, 0, -30)
	var actCounts, botCounts map[string]int
	util.RunParallel(
		func() { actCounts, _ = s.store.MemberActivityCounts(ctx, ch, profIDs, since30d) },
		func() { botCounts, _ = s.store.MemberBotInteractionCounts(ctx, ch, profIDs, since30d) },
	)
	cards := fmtLines(profiles, func(p model.MemberProfile) string {
		return FormatMemberCardWithFamiliarity(p, names[p.MemberID], familiarityLabelWithBot(actCounts[p.MemberID], botCounts[p.MemberID]))
	})
	highlights := fmtLines(recentEp, func(ep model.Episode) string {
		return fmt.Sprintf("- [%s] %s: %s", ep.EndTS.In(now.Location()).Format("01-02 15:04"), ep.Topic, util.ClipRunes(ep.Summary, 90))
	})
	if len(highlights) == 0 && len(digests) > 0 && now.Sub(digests[0].CreatedAt) <= 72*time.Hour && strings.TrimSpace(digests[0].Report) != "" {
		highlights = []string{fmt.Sprintf("- [%s 群日报] %s", digests[0].DayKey, util.ClipRunes(digests[0].Report, 140))}
	}
	return model.SnapshotInput{
		SessionTime: fmt.Sprintf("%s %s %s %s", now.Format("2006-01-02"), weekdaysZH[now.Weekday()], dayPeriods[now.Hour()], now.Format("15:04")),
		Lore:        lore, PinnedNotes: notes, RecentHighlights: highlights, MemberCards: cards,
	}, nil
}

var dayPeriods, weekdaysZH = [24]string{"凌晨", "凌晨", "凌晨", "凌晨", "凌晨", "早上", "早上", "早上", "上午", "上午", "上午", "中午", "中午", "下午", "下午", "下午", "下午", "傍晚", "傍晚", "晚上", "晚上", "晚上", "晚上", "深夜"}, [7]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}

func FormatMemberCard(p model.MemberProfile, displayName string) string {
	return FormatMemberCardWithFamiliarity(p, displayName, "")
}

// FormatMemberCardWithFamiliarity formats corroborated facts, recent events, style/relation notes, jokes, and familiarity tag.
func FormatMemberCardWithFamiliarity(p model.MemberProfile, displayName, familiarity string) string {
	nowMs := time.Now().UnixMilli()
	valid := slices.DeleteFunc(slices.Clone(p.Facts), func(f model.ProfileFact) bool {
		return f.Tentative || f.Confidence < 0.5 || !isValidProfileFact(f.Text) || isStaleTemporalFact(f.Text, f.UpdatedAt, nowMs)
	})
	slices.SortFunc(valid, func(a, b model.ProfileFact) int {
		return cmp.Compare(decayedFactScore(b, nowMs), decayedFactScore(a, nowMs))
	})
	facts := fmtLines(valid[:min(len(valid), 5)], func(f model.ProfileFact) string { return strings.TrimSpace(f.Text) })
	var recentEvs []string
	for i := len(p.RecentEvents) - 1; i >= 0 && len(recentEvs) < 2; i-- {
		ev := p.RecentEvents[i]
		if t := strings.TrimSpace(ev.Text); t != "" && !isLowQualityProfileNoise(t) && (ev.ExpiresAt <= 0 || ev.ExpiresAt > nowMs) {
			prefix := ""
			if ev.CreatedAt > 0 {
				prefix = "[" + time.UnixMilli(ev.CreatedAt).Format("01-02") + "] "
			}
			recentEvs = append(recentEvs, prefix+t)
		}
	}
	slices.Reverse(recentEvs)
	var jokes, parts []string
	for i := len(p.Jokes) - 1; i >= 0 && len(jokes) < 2; i-- {
		if t := strings.TrimSpace(p.Jokes[i].Text); !isBadJokeOrStyle(t) {
			jokes = append(jokes, t)
		}
	}
	slices.Reverse(jokes)
	st := strings.TrimSpace(p.StyleNote)
	if isEnglishMetaJoke(st) {
		st = ""
	}
	rel := strings.TrimSpace(p.RelationNote)
	if isBadJokeOrStyle(rel) {
		rel = ""
	}
	for _, kv := range [6][2]string{
		{"", strings.TrimSpace(familiarity)},
		{"关系: ", rel},
		{"互动风格: ", st},
		{"", strings.Join(facts, "; ")},
		{"近期: ", strings.Join(recentEvs, "; ")},
		{"梗: ", strings.Join(jokes, " / ")},
	} {
		if kv[1] != "" {
			parts = append(parts, kv[0]+kv[1])
		}
	}
	if len(parts) == 0 {
		return ""
	}
	label := p.MemberID
	if displayName != "" && displayName != p.MemberID {
		label = displayName + "(" + p.MemberID + ")"
	}
	return "- " + label + ": " + strings.Join(parts, " | ")
}

func familiarityLabel(n int) string {
	return familiarityLabelWithBot(n, 0)
}
func familiarityLabelWithBot(groupMsgs, botTurns int) string {
	switch {
	case groupMsgs >= 80 && botTurns >= 12:
		return "熟人常客(常互聊)"
	case groupMsgs >= 80:
		return "熟人常客"
	case groupMsgs >= 20 && botTurns >= 8:
		return "活跃群友(常互聊)"
	case groupMsgs >= 20:
		return "活跃群友"
	case botTurns >= 5:
		return "熟络群友(常互聊)"
	case groupMsgs > 0 && groupMsgs <= 3:
		return "新面孔"
	}
	return ""
}
func (s *Service) MemberCardDelta(ctx context.Context, ch model.ChannelID, memberID, displayName string) string {
	if p, err := s.store.GetProfile(ctx, ch, memberID); err == nil && p != nil && !s.ignoredBotsSet()[memberID] {
		since := time.Now().AddDate(0, 0, -30)
		var counts, botCounts map[string]int
		util.RunParallel(
			func() { counts, _ = s.store.MemberActivityCounts(ctx, ch, []string{memberID}, since) },
			func() { botCounts, _ = s.store.MemberBotInteractionCounts(ctx, ch, []string{memberID}, since) },
		)
		return FormatMemberCardWithFamiliarity(*p, displayName, familiarityLabelWithBot(counts[memberID], botCounts[memberID]))
	}
	return ""
}

type RecallOptions struct {
	ChannelID        model.ChannelID
	Mode, Query      string // Mode: "recent" | "raw" | "memory"
	Sender           string
	SinceMs, UntilMs int64
	Limit            int
}
type RecallResult struct{ Summary string }

func (s *Service) resolveSenders(ctx context.Context, ch model.ChannelID, sender string) []string {
	if strings.TrimSpace(sender) == "" {
		return nil
	}
	ids, _ := s.store.ResolveMembersByAlias(ctx, ch, sender)
	return ids
}
func (s *Service) Recall(ctx context.Context, opts RecallOptions) (RecallResult, error) {
	if opts.Limit <= 0 || opts.Limit > 50 {
		opts.Limit = 15
	}
	switch strings.ToLower(strings.TrimSpace(opts.Mode)) {
	case "recent", "":
		msgs, err := s.store.RecentMessages(ctx, opts.ChannelID, opts.Limit)
		return RecallResult{Summary: formatMessages(msgs)}, err
	case "raw":
		msgs, err := s.store.SearchMessagesFTS(ctx, opts.ChannelID, opts.Query, s.resolveSenders(ctx, opts.ChannelID, opts.Sender), opts.SinceMs, opts.UntilMs, opts.Limit)
		if err != nil || len(msgs) == 0 {
			return RecallResult{Summary: "(no matching raw messages in this channel)"}, err
		}
		return RecallResult{Summary: formatMessages(msgs)}, nil
	case "memory":
		return s.recallHybridMemory(ctx, opts)
	}
	return RecallResult{}, fmt.Errorf("memory: unsupported recall mode %q (use recent|raw|memory)", opts.Mode)
}

// QuickRecallForTurn performs a strictly bounded (<85ms) pre-turn memory recall across
// channel notes and episodes (FTS5 + optional in-memory vector search) to supply zero-extra-turn
// grounding for advisory or history-cue turns without mutating [msg 0..1].
func (s *Service) QuickRecallForTurn(ctx context.Context, ch model.ChannelID, query string, maxItems int) string {
	q := strings.TrimSpace(query)
	if s == nil || s.store == nil || len([]rune(q)) < 4 {
		return ""
	}
	if maxItems <= 0 || maxItems > 5 {
		maxItems = 3
	}
	qctx, cancel := context.WithTimeout(ctx, 85*time.Millisecond)
	defer cancel()

	var (
		ftsEps  []model.Episode
		notes   []model.Note
		vecHits []vec.Hit
	)
	util.RunParallel(
		func() { ftsEps, _ = s.store.SearchEpisodesFTS(qctx, ch, q, 5) },
		func() { notes, _ = s.store.ListNotes(qctx, ch, false) },
		func() {
			s.mu.RLock()
			hasVecs := s.epIndices[ch] != nil && s.epIndices[ch].Len() > 0
			s.mu.RUnlock()
			if s.hub == nil || !hasVecs || s.hub.IsCircuitOpen("embed") {
				return
			}
			if embs, err := s.hub.Embed(qctx, []string{q}); err == nil && len(embs) == 1 && len(embs[0]) == s.dim {
				s.mu.RLock()
				if idx := s.epIndices[ch]; idx != nil {
					vecHits = idx.Search(embs[0], 5, nil)
				}
				s.mu.RUnlock()
			}
		},
	)

	var lines []string
	// 1. High-precision note match first (durable channel facts/checklists).
	qToks := strings.Fields(store.TokenizeCJK(strings.ToLower(q)))
	for _, n := range notes {
		if len(lines) >= maxItems {
			break
		}
		hay := strings.ToLower(n.Key + " " + n.Content)
		matched := 0
		for _, tk := range qToks {
			if len([]rune(tk)) >= 2 && strings.Contains(hay, tk) {
				matched++
			}
		}
		if matched >= 2 || (len(qToks) <= 2 && matched >= 1 && strings.Contains(hay, strings.ToLower(n.Key))) {
			lines = append(lines, fmt.Sprintf("- [备忘:%s] %s", n.Key, util.ClipRunes(n.Content, 110)))
		}
	}

	// 2. Corroborated episodes from FTS + vector hits (cosine >= 0.56).
	seenEp := make(map[int64]bool, maxItems*2)
	addEp := func(ep model.Episode) {
		if len(lines) >= maxItems || seenEp[ep.ID] {
			return
		}
		seenEp[ep.ID] = true
		ts := ep.EndTS.Format("2006-01-02")
		lines = append(lines, fmt.Sprintf("- [%s] %s: %s", ts, util.ClipRunes(ep.Topic, 24), util.ClipRunes(ep.Summary, 110)))
	}
	var vecIDs []int64
	for _, h := range vecHits {
		if h.Score >= 0.56 {
			if id, err := parseEpisodeKey(h.ID); err == nil {
				vecIDs = append(vecIDs, id)
			}
		}
	}
	// Prefer episodes appearing in both FTS and vector hits first.
	ftsByID := make(map[int64]model.Episode, len(ftsEps))
	for _, ep := range ftsEps {
		ftsByID[ep.ID] = ep
	}
	var needFetch []int64
	for _, id := range vecIDs {
		if ep, ok := ftsByID[id]; ok {
			addEp(ep)
		} else {
			needFetch = append(needFetch, id)
		}
	}
	if len(needFetch) > 0 && len(lines) < maxItems && qctx.Err() == nil {
		if extra, err := s.store.GetEpisodesByIDs(qctx, ch, needFetch); err == nil {
			for _, id := range needFetch {
				if ep, ok := extra[id]; ok {
					addEp(ep)
				}
			}
		}
	}
	for _, ep := range ftsEps {
		if len(lines) >= maxItems {
			break
		}
		if factBigramDice(q, ep.Topic+" "+ep.Summary) >= 0.14 || len(vecHits) == 0 {
			addEp(ep)
		}
	}
	if len(lines) == 0 {
		return ""
	}
	return util.ClipRunes(strings.Join(lines, "\n"), 480)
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
	qTrim := strings.TrimSpace(opts.Query)
	util.RunParallel(
		func() { ftsEps, _ = s.store.SearchEpisodesFTS(ctx, opts.ChannelID, opts.Query, 20) },
		func() { lore, _ = s.store.ListLore(ctx, opts.ChannelID, 10) },
		func() { notes, _ = s.store.ListNotes(ctx, opts.ChannelID, false) },
		func() { digests, _ = s.store.ListDailyDigests(ctx, opts.ChannelID, 3) },
		func() {
			s.mu.RLock()
			hasVecs := s.epIndices[opts.ChannelID] != nil && s.epIndices[opts.ChannelID].Len() > 0
			s.mu.RUnlock()
			if s.hub == nil || qTrim == "" || !hasVecs {
				return
			}
			if embs, err := s.hub.Embed(ctx, []string{opts.Query}); err == nil && len(embs) == 1 && len(embs[0]) == s.dim {
				s.mu.RLock()
				if idx := s.epIndices[opts.ChannelID]; idx != nil {
					vecHits = idx.Search(embs[0], 20, nil)
				}
				s.mu.RUnlock()
			}
		},
		func() {
			if ids := s.resolveSenders(ctx, opts.ChannelID, opts.Sender); len(ids) > 0 {
				names, _ := s.store.GetMemberNames(ctx, opts.ChannelID)
				profs, _ := s.store.GetProfilesByIDs(ctx, opts.ChannelID, ids)
				profileLines = fmtLines(profs, func(p model.MemberProfile) string { return FormatMemberCard(p, names[p.MemberID]) })
			}
		},
	)
	ftsIDs, epMap := make([]string, len(ftsEps)), make(map[string]model.Episode, len(ftsEps))
	for i, ep := range ftsEps {
		epMap[episodeKey(ep.ID)], ftsIDs[i] = ep, episodeKey(ep.ID)
	}
	fused := vec.WeightedRRF([][]vec.Hit{vec.RankedHits(ftsIDs, 20), vecHits}, []float32{1, 1}, 60, 15)
	var missing []int64
	for _, h := range fused {
		if _, ok := epMap[h.ID]; !ok {
			if id, err := parseEpisodeKey(h.ID); err == nil {
				missing = append(missing, id)
			}
		}
	}
	if fetched, err := s.store.GetEpisodesByIDs(ctx, opts.ChannelID, missing); err == nil {
		for id, ep := range fetched {
			epMap[episodeKey(id)] = ep
		}
	}
	candidates := make([]model.Episode, 0, len(fused))
	for _, h := range fused {
		if ep, ok := epMap[h.ID]; ok && (opts.SinceMs <= 0 || ep.EndTS.UnixMilli() >= opts.SinceMs) && (opts.UntilMs <= 0 || ep.StartTS.UnixMilli() <= opts.UntilMs) {
			candidates = append(candidates, ep)
		}
	}
	if s.hub != nil && len(candidates) > 1 && qTrim != "" {
		if rr, err := s.hub.Rerank(ctx, opts.Query, fmtLines(candidates, func(ep model.Episode) string { return ep.Topic + ": " + ep.Summary })); err == nil && len(rr) > 0 {
			candidates = vec.RerankItems(candidates, rr, func(r infer.RerankResult) (int, float64) { return r.Index, r.Score }, nil)
		}
	}
	qLow, sections := strings.ToLower(opts.Query), make([]string, 0, 5)
	addSec := func(title string, lines []string) {
		if len(lines) > 0 {
			sections = append(sections, "["+title+"]\n"+strings.Join(lines, "\n"))
		}
	}
	addSec("Episodes", fmtLines(candidates[:min(len(candidates), opts.Limit)], func(ep model.Episode) string {
		return fmt.Sprintf("- [%s] %s: %s", ep.StartTS.Format("2006-01-02 15:04"), ep.Topic, ep.Summary)
	}))
	addSec("Member Profiles", profileLines)
	addSec("Lore", fmtLines(lore, func(l model.LoreEntry) string {
		if qLow != "" && !strings.Contains(strings.ToLower(l.Term+l.Meaning), qLow) {
			return ""
		}
		return "- " + l.Term + ": " + l.Meaning
	}))
	addSec("Notes", fmtLines(notes, func(n model.Note) string { return "- " + n.Key + ": " + n.Content }))
	addSec("Recent Daily Digests", fmtLines(digests, func(d model.DailyDigest) string {
		return fmt.Sprintf("- [%s] %s", d.DayKey, util.ClipRunes(d.Report, 200))
	}))
	if len(sections) > 0 {
		return RecallResult{Summary: strings.Join(sections, "\n\n")}, nil
	}
	if senderIDs, fbLimit := s.resolveSenders(ctx, opts.ChannelID, opts.Sender), min(opts.Limit, 10); qTrim != "" || len(senderIDs) > 0 {
		rawMsgs, _ := s.store.SearchMessagesFTS(ctx, opts.ChannelID, opts.Query, senderIDs, opts.SinceMs, opts.UntilMs, fbLimit)
		if len(rawMsgs) == 0 && len(senderIDs) > 0 && qTrim != "" {
			rawMsgs, _ = s.store.SearchMessagesFTS(ctx, opts.ChannelID, "", senderIDs, opts.SinceMs, opts.UntilMs, fbLimit)
		}
		if len(rawMsgs) > 0 {
			return RecallResult{Summary: "[Raw Message Fallback]\n" + formatMessages(rawMsgs)}, nil
		}
	}
	return RecallResult{Summary: "(no memory records found for this channel)"}, nil
}

// --- L0 -> L1/L2 Distillation with Anti-Sarcasm Corroboration ---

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
	RecentEvents []struct {
		MemberID string `json:"member_id"`
		Event    string `json:"event"`
		Days     int    `json:"days,omitempty"`
	} `json:"recent_events"`
	MemberStyles []struct {
		MemberID string `json:"member_id"`
		Style    string `json:"style"`
	} `json:"member_styles"`
	MemberRelations []struct {
		MemberID string `json:"member_id"`
		Relation string `json:"relation"`
	} `json:"member_relations"`
	CandidateLore []struct {
		Term    string `json:"term"`
		Meaning string `json:"meaning"`
	} `json:"candidate_lore"`
}

const (
	maxDistillMsgRunes, maxDistillTranscriptRunes = 500, 14000
	distillSysPrompt                              = `Extract a concise JSON summary of this chat episode STRICTLY in Simplified Chinese (English only for acronyms/tickers).
Rules:
1. Key every participant by immutable member_id in parentheses, NEVER nickname. Never extract facts/jokes/events/styles/relations for bots.
2. candidate_facts: ONLY enduring traits as short Chinese tags (<=15 chars, e.g. "常驻杭州", "从事后端开发", "持有希尔顿钻卡"). FORBIDDEN: ephemeral plans/states, dates/trips, interviews, temporary positions/trades, news commentary, bot commands, or sarcasm.
3. recent_events (<=3): concrete short-term life updates/plans relevant for 1~2 weeks (<=18 chars, e.g. "准备社招面试", "元旦去澳门", "刚从川西回来"), with optional ttl days (7~14).
4. summary: for travel/hotel/food/airline/visa/tax-refund chats, retain destinations, hotel/shop names, approximate prices, and pros/cons or pitfall warnings.
5. candidate_jokes & candidate_lore: concise Simplified Chinese (<=16 chars), NO English commentary, @mentions, "[Face]", fillers ("好家伙/666/太强了"), or vague meanings like "群内特定成员的昵称". candidate_lore (<=3): ONLY grounded group-specific slang/inside jokes; NO numbers, ordinary words, universal memes ("V我50/赤石/大的要来了/沪爷/补药/二游/同担/Oncall/复读机/亏麻了"), bot command words ("老师/bn/fx"), or bot nicknames.
6. member_styles (<=12 chars): general chat vibe. member_relations (<=12 chars, ONLY if the member interacted with the bot in this episode): how they interact with the bot (e.g. "爱互怼损友", "常来认真问攻略", "礼貌客气"). Arrays <=5 items. Strictly SFW/neutral.
7. Output ONLY valid compact JSON (use 「」 or single quotes inside string values, never unescaped "): {"topic":"...","summary":"...","participants":[{"id":"...","role_in_topic":"..."}],"notable_quotes":["..."],"candidate_facts":[{"member_id":"...","fact":"...","serious":true}],"recent_events":[{"member_id":"...","event":"...","days":14}],"candidate_jokes":[{"member_id":"...","joke":"..."}],"member_styles":[{"member_id":"...","style":"..."}],"member_relations":[{"member_id":"...","relation":"..."}],"candidate_lore":[{"term":"...","meaning":"..."}]}`
)

func PartitionWindows(msgs []model.Message, maxGap time.Duration, maxMsgs, minMsgs int) [][]model.Message {
	maxGap, maxMsgs, minMsgs = cmp.Or(max(maxGap, 0), 30*time.Minute), cmp.Or(max(maxMsgs, 0), 100), cmp.Or(max(minMsgs, 0), 8)
	minTextMsgs, curText, curRunes := min(minMsgs/2+1, 5), 0, 0
	var windows [][]model.Message
	var cur []model.Message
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
		if len(cur) > 0 && (m.CreatedAt.Sub(cur[len(cur)-1].CreatedAt) > maxGap || len(cur) >= maxMsgs || (len(cur) >= minMsgs && curRunes+msgRunes > maxDistillTranscriptRunes)) {
			flush()
		}
		cur, curRunes = append(cur, m), curRunes+msgRunes
		if slices.ContainsFunc(m.Parts, func(p model.Part) bool {
			return (p.Kind == model.PartText && len([]rune(strings.TrimSpace(p.Text))) > 1) || (p.Kind == model.PartAudio && len([]rune(strings.TrimSpace(p.Transcript))) > 1) || (p.Kind == model.PartCard && strings.TrimSpace(p.Title) != "")
		}) {
			curText++
		}
	}
	flush()
	return windows
}

type DistillOptions struct {
	ChannelID                           model.ChannelID
	MaxEpisodes, Concurrency, SinceDays int
	Role                                string
}

func isDistillAbort(err error) bool {
	return errors.Is(err, infer.ErrCircuitOpen) || errors.Is(err, infer.ErrCapacityUnavailable)
}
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
		// Advance checkpoint past sealed non-distillable (e.g. image-only) messages older than 2*maxGap
		// so quiet/media-only channels do not re-scan the same backlog every hour forever.
		if len(msgs) > 0 {
			cutoff := time.Now().Add(-time.Hour)
			for k := len(msgs) - 1; k >= 0; k-- {
				if msgs[k].Seq > afterSeq && !msgs[k].CreatedAt.IsZero() && msgs[k].CreatedAt.Before(cutoff) &&
					(k == len(msgs)-1 || msgs[k+1].CreatedAt.Sub(msgs[k].CreatedAt) > 30*time.Minute) {
					_ = s.store.SetDistillCheckpoint(ctx, ch, msgs[k].Seq)
					break
				}
			}
		}
		return 0, nil
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(opts.Concurrency, 1))
	var mu sync.Mutex
	created, doneWins, contiguousIdx, contiguousSeq, winDone := 0, 0, 0, afterSeq, make([]bool, len(windows))
	saveCP := func() {
		if contiguousSeq > afterSeq {
			_ = s.store.SetDistillCheckpoint(ctx, ch, contiguousSeq)
		}
	}
	for idx, win := range windows {
		winNo := idx + 1
		g.Go(func() error {
			nCreated, err := s.distillWindowAdaptive(gctx, ch, win, role, 0)
			if err != nil {
				if isDistillAbort(err) {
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
			for ; contiguousIdx < len(windows) && winDone[contiguousIdx]; contiguousIdx++ {
				contiguousSeq = max(contiguousSeq, windows[contiguousIdx][len(windows[contiguousIdx])-1].Seq)
			}
			if doneWins%10 == 0 || winNo == len(windows) {
				saveCP()
				s.log.Info("distill progress", "channel", ch, "done", doneWins, "created", created, "total_windows", len(windows), "checkpoint_seq", contiguousSeq)
			}
			mu.Unlock()
			return nil
		})
	}
	waitErr := g.Wait()
	saveCP()
	return created, waitErr
}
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
		if infer.IsDeviceMemoryExceeded(err) && len(win) >= 4 && depth < 2 {
			mid := len(win) / 2
			s.log.Warn("distill window exceeded device memory, splitting in half", "channel", ch, "msgs", len(win), "depth", depth+1)
			n1, err1 := s.distillWindowAdaptive(ctx, ch, win[:mid], role, depth+1)
			if err1 != nil {
				return n1, err1
			}
			n2, err2 := s.distillWindowAdaptive(ctx, ch, win[mid:], role, depth+1)
			return n1 + n2, err2
		}
		if infer.IsDeviceMemoryExceeded(err) || isDistillAbort(err) || attempt == 1 {
			return 0, err
		}
		s.log.Warn("distill window attempt failed, checking retry", "channel", ch, "attempt", attempt+1, "role", role, "err", err)
		if s.hub != nil && s.hub.IsCircuitOpen(role) {
			return 0, fmt.Errorf("%w (caused by: %v)", infer.ErrCircuitOpen, err)
		}
		select {
		case <-time.After(5 * time.Second):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return 0, nil
}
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
	botIDs := make(map[string]bool)
	botNames := make(map[string]bool)
	maps.Copy(botIDs, s.ignoredBotsSet())
	if _, botID, _, _, ok := model.ParseChannelID(ch); ok && botID != "" {
		botIDs[botID] = true
	}
	for _, m := range win {
		if m.FromBot && m.SenderID != "" {
			botIDs[m.SenderID] = true
		}
		if (m.FromBot || botIDs[m.SenderID]) && strings.TrimSpace(m.SenderName) != "" {
			botNames[strings.ToLower(strings.TrimSpace(m.SenderName))] = true
		}
	}
	distillMsgs := win
	if len(botIDs) > 0 {
		if filtered := slices.DeleteFunc(slices.Clone(win), func(m model.Message) bool { return !m.FromBot && botIDs[m.SenderID] }); len(filtered) >= 3 {
			distillMsgs = filtered
		}
	}
	ext, err := infer.ChatJSON[EpisodeExtraction](ctx, s.hub, role, infer.ChatRequest{
		Messages:           []infer.ChatMessage{{Role: "system", Content: distillSysPrompt}, {Role: "user", Content: util.ClipRunes(formatMessages(distillMsgs), maxDistillTranscriptRunes+2000)}},
		MaxTokens:          2048,
		ChatTemplateKwargs: map[string]any{"enable_thinking": false},
	})
	if err != nil {
		return nil, err
	}
	ep := &model.Episode{
		ChannelID: ch, StartSeq: startSeq, EndSeq: endSeq, StartTS: win[0].CreatedAt, EndTS: win[len(win)-1].CreatedAt,
		Topic: cmp.Or(ext.Topic, "Conversation"), Summary: ext.Summary, Participants: ext.Participants, Notable: ext.NotableQuotes, CreatedAt: time.Now(),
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
	okM := func(id, txt string) bool { return id != "" && !botIDs[id] && strings.TrimSpace(txt) != "" }
	for _, cf := range ext.CandidateFacts {
		if okM(cf.MemberID, cf.Fact) {
			_ = s.MergeCandidateFact(ctx, ch, cf.MemberID, cf.Fact, ep.ID, cf.Serious)
		}
	}
	for _, cj := range ext.CandidateJokes {
		if okM(cj.MemberID, cj.Joke) {
			_ = s.AddProfileJoke(ctx, ch, cj.MemberID, cj.Joke, ep.ID)
		}
	}
	for _, re := range ext.RecentEvents {
		if okM(re.MemberID, re.Event) {
			_ = s.AddProfileEvent(ctx, ch, re.MemberID, re.Event, ep.ID, re.Days)
		}
	}
	for _, ms := range ext.MemberStyles {
		if okM(ms.MemberID, ms.Style) {
			_ = s.UpdateProfileStyle(ctx, ch, ms.MemberID, ms.Style)
		}
	}
	for _, mr := range ext.MemberRelations {
		if okM(mr.MemberID, mr.Relation) {
			_ = s.UpdateProfileRelation(ctx, ch, mr.MemberID, mr.Relation)
		}
	}
	for _, cl := range ext.CandidateLore {
		term, meaning := strings.TrimSpace(cl.Term), strings.TrimSpace(cl.Meaning)
		lowTerm := strings.ToLower(term)
		if isValidLoreTerm(term) && meaning != "" && !isVagueLoreMeaning(meaning) && !botNames[lowTerm] && !botIDs[term] {
			_ = s.store.UpsertLore(ctx, model.LoreEntry{ChannelID: ch, Term: term, Meaning: meaning, Confidence: 0.45})
		}
	}
	return ep, nil
}

// MergeCandidateFact enforces anti-sarcasm corroboration (>=2 distinct episodes),
// running remote Embed lookups outside the per-(channel, member) shard lock.
func (s *Service) MergeCandidateFact(ctx context.Context, ch model.ChannelID, memberID, factText string, episodeID int64, serious bool) error {
	if !isValidProfileFact(factText) {
		return nil
	}
	lk, trimmed := s.profileLock(ch, memberID), strings.TrimSpace(factText)
	norm, normCore := strings.ToLower(trimmed), stripFactLocPrefix(strings.ToLower(trimmed))
	findLex := func(facts []model.ProfileFact) int {
		return slices.IndexFunc(facts, func(f model.ProfileFact) bool {
			ex := strings.ToLower(strings.TrimSpace(f.Text))
			if ex == norm || strings.Contains(ex, norm) || strings.Contains(norm, ex) || factBigramDice(ex, norm) >= 0.45 {
				return true
			}
			exCore := stripFactLocPrefix(ex)
			return normCore != "" && exCore == normCore
		})
	}
	lk.Lock()
	p, err := s.store.GetProfile(ctx, ch, memberID)
	if err != nil {
		lk.Unlock()
		return err
	}
	matchIdx := findLex(p.Facts)
	if matchIdx < 0 && s.hub != nil && len(p.Facts) > 0 {
		snap := fmtLines(p.Facts, func(f model.ProfileFact) string { return strings.TrimSpace(f.Text) })
		lk.Unlock()
		var sem string
		embCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		embs, eerr := s.hub.Embed(embCtx, append([]string{trimmed}, snap...))
		cancel()
		if eerr == nil && len(embs) == len(snap)+1 && vec.NormalizeInPlace(embs[0]) {
			best := float32(0.84)
			for i, txt := range snap {
				if vec.NormalizeInPlace(embs[i+1]) {
					if sim := vec.Dot(embs[0], embs[i+1]); sim >= best {
						best, sem = sim, txt
					}
				}
			}
		}
		lk.Lock()
		if p, err = s.store.GetProfile(ctx, ch, memberID); err != nil {
			lk.Unlock()
			return err
		}
		if matchIdx = findLex(p.Facts); matchIdx < 0 && sem != "" {
			matchIdx = slices.IndexFunc(p.Facts, func(f model.ProfileFact) bool { return strings.TrimSpace(f.Text) == sem })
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
		// Supersede older conflicting location facts once a new location is corroborated.
		if !f.Tentative && normCore != "" {
			keep := make([]model.ProfileFact, 0, len(p.Facts))
			for i, ex := range p.Facts {
				if i != matchIdx {
					if exCore := stripFactLocPrefix(strings.ToLower(strings.TrimSpace(ex.Text))); exCore != "" && exCore != normCore {
						continue
					}
				}
				keep = append(keep, ex)
			}
			p.Facts = keep
		}
	} else {
		conf := 0.35
		if serious {
			conf = 0.45
		}
		p.Facts = append(p.Facts, model.ProfileFact{Text: trimmed, Confidence: conf, EvidenceEpisodes: []int64{episodeID}, Tentative: true, UpdatedAt: now})
	}
	p.Facts = CompactProfileFacts(p.Facts, now)
	return s.store.SaveProfile(ctx, p)
}

const maxConfirmedProfileFacts, maxTentativeProfileFacts, tentativeExpireDays, factDecayHalfLifeDays = 20, 15, 60.0, 90.0

func decayedFactScore(f model.ProfileFact, nowMs int64) float64 {
	if f.UpdatedAt <= 0 || nowMs <= f.UpdatedAt {
		return f.Confidence
	}
	return f.Confidence * math.Exp(-math.Ln2*float64(nowMs-f.UpdatedAt)/(24*3600*1000*factDecayHalfLifeDays))
}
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
func (s *Service) DistillIncremental(ctx context.Context, ch model.ChannelID) (int, error) {
	return s.DistillIncrementalWithRole(ctx, ch, "distill", 5)
}
func (s *Service) DistillIncrementalWithRole(ctx context.Context, ch model.ChannelID, role string, maxEpisodes int) (int, error) {
	return s.DistillChannel(ctx, DistillOptions{ChannelID: ch, MaxEpisodes: cmp.Or(max(maxEpisodes, 0), 5), Concurrency: 1, Role: cmp.Or(role, "distill"), SinceDays: 30})
}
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
	genericLoreStopTerms = []string{"v我50", "v50", "赤石", "大的要来了", "ai", "bot", "bn", "机器人", "机器人命令", "bot命令", "群友", "群主", "管理员", "沪爷", "京爷", "补药", "oncall", "二游", "男娘", "同担", "复读机", "亏麻了", "老师", "赛博养鱼", "宛平南路600号", "破防", "难绷", "牛市", "熊市", "加仓", "减仓", "抄底", "割肉", "满仓", "空仓", "涨停", "跌停", "踏空", "套牢", "解套", "做多", "做空"}
	factRejectPrefixes   = []string{"指出", "转发", "分享了", "提到了", "评论了", "讨论了", "询问了", "发了一张", "发送了", "贴了", "今日", "今天", "明天", "明日", "昨晚", "昨天", "今晚", "刚才", "刚刚", "正在加班", "准备睡觉", "下周", "下个月", "本周", "这周", "本月", "计划", "打算", "准备", "确认", "正在看"}
	factEphemeralCues    = []string{"今日需", "今天要", "今天吃", "今天买", "明天要", "今晚要", "昨晚没", "刚睡醒", "刚下班", "近期患", "最近感冒", "周末预订", "正在等待", "目前处于", "计划去", "打算去", "准备去", "计划下周", "打算下周", "计划买", "打算买", "准备买", "想买", "要去看"}
	staleTemporalCues    = []string{"计划", "打算", "准备", "正在", "近期", "最近", "元旦", "本周", "这周", "下周", "周末", "被套于", "持仓从", "等待裁员", "跌停价"}
	vagueLoreMeanings    = []string{"群内特定成员的昵称", "群内特定人物", "特定事物", "某公司简称", "某种聚会或活动", "群内对某位成员", "群内对某成员", "群内一位成员", "某位成员的昵称", "某位成员或特定角色", "特定角色的戏称", "网络流行梗代指", "群内对某个", "某成员的戏称", "对某人的戏称"}
	englishMetaCues      = []string{"is likely bait", "bait or shitpost", "exaggerated lore", "is a joke about", "repeatedly posting", "constantly posting", "joked about", "joking about", "frequently asks", "claiming to be", "pretending to be", "mocking ", "trolling "}
	noiseFillers         = []string{"好家伙", "666", "666666", "太强了", "哈哈", "哈哈哈", "笑死", "草", "确实", "收到", "好的"}
	noiseBadCues         = []string{"[face]", "[表情", "好家伙 / 666", "666666 /", "黄段子", "开车段子", "成人玩笑", "色情", "约炮", "口交", "自慰", "嫖娼", "草逼", "操逼", "牛子", "鸡巴", "jb", "性爱", "高空性爱", "睾丸", "生殖器", "裸照", "鸭王", "草死你", "处男", "飞机杯", "发黄图", "清水健", "免费的杯子", "免费杯子", "肉棒", "做爱", "私密幻想", "亲密互动", "nsfw", "explicit sexual", "vulgar", "shitpost"}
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
	if nRunes < 2 || nRunes > 32 || isLowQualityProfileNoise(s) || util.ContainsAny(strings.ToLower(s), "http://", "https://", "www.") ||
		util.ContainsAny(s, factEphemeralCues...) || slices.ContainsFunc(factRejectPrefixes, func(p string) bool { return strings.HasPrefix(s, p) }) {
		return false
	}
	_, ascii := countScriptRunes(s)
	return float64(ascii)/float64(nRunes) <= 0.60 || len(strings.Fields(s)) < 6
}
func isValidLoreTerm(term string) bool {
	trimmed := strings.TrimSpace(term)
	r := []rune(trimmed)
	return len(r) >= 2 && len(r) <= 24 && !slices.Contains(genericLoreStopTerms, strings.ToLower(trimmed)) && slices.ContainsFunc(r, unicode.IsLetter)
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
	return low == "" || len([]rune(low)) > 48 || strings.HasPrefix(low, "@") || slices.Contains(noiseFillers, low) || util.ContainsAny(low, noiseBadCues...)
}
func isBadJokeOrStyle(s string) bool { return isEnglishMetaJoke(s) || isLowQualityProfileNoise(s) }
func isVagueLoreMeaning(s string) bool {
	return util.ContainsAny(strings.TrimSpace(s), vagueLoreMeanings...)
}
func isStaleTemporalFact(text string, updatedAtMs, nowMs int64) bool {
	if updatedAtMs <= 0 || nowMs <= updatedAtMs {
		return false
	}
	ageDays := float64(nowMs-updatedAtMs) / (24 * 3600 * 1000)
	if ageDays <= 18.0 {
		return false
	}
	return util.ContainsAny(text, staleTemporalCues...)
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
	if trimmed := strings.TrimSpace(jokeText); !isBadJokeOrStyle(trimmed) {
		return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) {
			p.Jokes = append(p.Jokes, model.ProfileJoke{Text: trimmed, EpisodeID: episodeID, UpdatedAt: time.Now().UnixMilli()})
			p.Jokes = p.Jokes[max(0, len(p.Jokes)-12):]
		})
	}
	return nil
}
func (s *Service) UpdateProfileStyle(ctx context.Context, ch model.ChannelID, memberID, style string) error {
	if trimmed := strings.TrimSpace(style); !isBadJokeOrStyle(trimmed) {
		return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) { p.StyleNote = util.ClipRunes(trimmed, 24) })
	}
	return nil
}
func (s *Service) UpdateProfileRelation(ctx context.Context, ch model.ChannelID, memberID, relation string) error {
	if trimmed := strings.TrimSpace(relation); !isBadJokeOrStyle(trimmed) {
		return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) { p.RelationNote = util.ClipRunes(trimmed, 20) })
	}
	return nil
}
func (s *Service) RecordMemberDismissal(ctx context.Context, ch model.ChannelID, memberID string) error {
	if strings.TrimSpace(memberID) == "" || s.ignoredBotsSet()[memberID] {
		return nil
	}
	return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) {
		p.RelationNote = "曾嫌吵，对其保持克制"
	})
}
func (s *Service) AddProfileEvent(ctx context.Context, ch model.ChannelID, memberID, eventText string, episodeID int64, ttlDays int) error {
	trimmed := strings.TrimSpace(eventText)
	if n := len([]rune(trimmed)); n < 2 || n > 28 || isBadJokeOrStyle(trimmed) {
		return nil
	}
	days := min(max(cmp.Or(ttlDays, 14), 3), 21)
	nowMs := time.Now().UnixMilli()
	expMs := nowMs + int64(days)*24*3600*1000
	return s.mutateProfile(ctx, ch, memberID, func(p *model.MemberProfile) {
		kept := make([]model.ProfileEvent, 0, len(p.RecentEvents)+1)
		updated := false
		for _, ev := range p.RecentEvents {
			if ev.ExpiresAt > 0 && ev.ExpiresAt <= nowMs {
				continue
			}
			if strings.EqualFold(ev.Text, trimmed) || factBigramDice(ev.Text, trimmed) >= 0.55 {
				ev.Text, ev.EpisodeID, ev.CreatedAt, ev.ExpiresAt = trimmed, episodeID, nowMs, expMs
				updated = true
			}
			kept = append(kept, ev)
		}
		if !updated {
			kept = append(kept, model.ProfileEvent{Text: trimmed, EpisodeID: episodeID, CreatedAt: nowMs, ExpiresAt: expMs})
		}
		if len(kept) > 5 {
			kept = kept[len(kept)-5:]
		}
		p.RecentEvents = kept
	})
}
func (s *Service) ReindexEmbeddings(ctx context.Context) (int, error) {
	if s.hub == nil {
		return 0, fmt.Errorf("memory: inference hub not configured")
	}
	for n := 1; n > 0; {
		var err error
		if n, err = s.BackfillMissingEmbeddings(ctx, 128); err != nil {
			return 0, err
		}
	}
	return s.LoadIndex(ctx)
}
func (s *Service) PruneStopLore(ctx context.Context) (int64, error) {
	if s.store == nil {
		return 0, nil
	}
	return s.store.PruneLoreByTerms(ctx, genericLoreStopTerms)
}

func stripFactLocPrefix(s string) string {
	for _, pfx := range []string{"常驻", "现居", "居住在", "住在", "位于", "在"} {
		if rest, ok := strings.CutPrefix(s, pfx); ok && len([]rune(rest)) >= 2 && len([]rune(rest)) <= 6 {
			return rest
		}
	}
	return ""
}

func (s *Service) BackfillMissingEmbeddings(ctx context.Context, limit int) (int, error) {
	if s.hub == nil || s.store == nil {
		return 0, nil
	}
	lim, filled := cmp.Or(max(limit, 0), 20), 0
	missing, err := s.store.EpisodesMissingEmbed(ctx, s.dim*2, lim)
	if err != nil {
		return 0, err
	}
	if len(missing) > 0 {
		embs, eerr := s.hub.Embed(ctx, fmtLines(missing, func(ep model.Episode) string { return ep.Topic + "\n" + ep.Summary }))
		if eerr != nil {
			return 0, eerr
		}
		s.mu.Lock()
		for i, ep := range missing {
			if i < len(embs) && len(embs[i]) == s.dim {
				vec.NormalizeInPlace(embs[i])
				if s.store.UpdateEpisodeEmbed(ctx, ep.ID, vec.EncodeFloat16(embs[i])) == nil {
					s.upsertEpisodeVecLocked(ep.ChannelID, ep.ID, embs[i])
					filled++
				}
			}
		}
		s.mu.Unlock()
	}
	if digests, derr := s.store.DailyDigestsMissingEmbed(ctx, s.dim*2, lim); derr == nil && len(digests) > 0 {
		if dembs, eerr := s.hub.Embed(ctx, fmtLines(digests, func(d model.DailyDigest) string { return d.DayKey + " " + d.Report })); eerr == nil {
			for i, d := range digests {
				if i < len(dembs) && len(dembs[i]) == s.dim {
					vec.NormalizeInPlace(dembs[i])
					if s.store.UpdateDailyDigestEmbed(ctx, d.ChannelID, d.DayKey, vec.EncodeFloat16(dembs[i])) == nil {
						filled++
					}
				}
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
	return strings.Join(fmtLines(msgs, func(m model.Message) string {
		if txt := strings.TrimSpace(m.PlainText()); txt != "" {
			return fmt.Sprintf("[%s] %s(%s): %s", m.CreatedAt.Format("2006-01-02 15:04"), m.SenderName, m.SenderID, util.ClipRunes(txt, maxDistillMsgRunes))
		}
		return ""
	}), "\n")
}
func factBigramDice(a, b string) float64 {
	ta, tb := strings.Fields(store.TokenizeCJK(a)), strings.Fields(store.TokenizeCJK(b))
	if len(ta) == 0 || len(tb) == 0 {
		return 0
	}
	ba, bb, inter := make(map[string]bool, len(ta)), make(map[string]bool, len(tb)), 0
	for _, t := range ta {
		ba[t] = true
	}
	for _, t := range tb {
		if !bb[t] {
			if bb[t] = true; ba[t] {
				inter++
			}
		}
	}
	return float64(2*inter) / float64(len(ba)+len(bb))
}
