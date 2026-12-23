package room

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	roomRuntimeStateVersion = 1
	roomStateMaxAge         = 30 * time.Minute
	pendingBackfillWindow   = 20 * time.Minute
	maxPersistedNotices     = 16
)

type roomRuntimeSnapshot struct {
	Version              int                        `json:"v"`
	LastSegID            int64                      `json:"last_seg_id,omitempty"`
	SeenInSegment        []string                   `json:"seen_in_segment,omitempty"`
	ThreadUserID         string                     `json:"thread_user_id,omitempty"`
	ThreadTurns          int                        `json:"thread_turns,omitempty"`
	ThreadLastAtMs       int64                      `json:"thread_last_at_ms,omitempty"`
	ThreadAdvisoryDomain AdvisoryDomain             `json:"thread_advisory_domain,omitempty"`
	LastBotReplyAtMs     int64                      `json:"last_bot_reply_at_ms,omitempty"`
	LastProactiveMs      int64                      `json:"last_proactive_ms,omitempty"`
	LastProactiveReactMs int64                      `json:"last_proactive_react_ms,omitempty"`
	LastLinkProactiveMs  int64                      `json:"last_link_proactive_ms,omitempty"`
	LastPlusOneMs        int64                      `json:"last_plus_one_ms,omitempty"`
	LastPokeReplyMs      int64                      `json:"last_poke_reply_ms,omitempty"`
	LastReversePokeMs    int64                      `json:"last_reverse_poke_ms,omitempty"`
	LastRecallGossipMs   int64                      `json:"last_recall_gossip_ms,omitempty"`
	LastFlagBustMs       int64                      `json:"last_flag_bust_ms,omitempty"`
	LastPeerBotBanterMs  int64                      `json:"last_peer_bot_banter_ms,omitempty"`
	PokeWindowAtMs       int64                      `json:"poke_window_at_ms,omitempty"`
	PokeStreak           int                        `json:"poke_streak,omitempty"`
	ProactiveBackoffMs   int64                      `json:"proactive_backoff_ms,omitempty"`
	OutSentMs            []int64                    `json:"out_sent_ms,omitempty"`
	RecentLinks          map[string]int64           `json:"recent_links,omitempty"`
	RecentBotPhrases     map[string]int64           `json:"recent_bot_phrases,omitempty"`
	RecentPlusOnePhrases map[string]int64           `json:"recent_plus_one_phrases,omitempty"`
	LastReactByUser      map[string]int64           `json:"last_react_by_user,omitempty"`
	RecentReactEmojis    []string                   `json:"recent_react_emojis,omitempty"`
	RecentTailEmojis     []string                   `json:"recent_tail_emojis,omitempty"`
	PendingNotices       []model.Message            `json:"pending_notices,omitempty"`
	PendingSysTriggers   []model.SystemTriggerEvent `json:"pending_sys_triggers,omitempty"`
}

func timeToMs(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func msToTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func exportTTLSet(s ttlSet, now time.Time, ttl time.Duration, maxEntries int) map[string]int64 {
	if len(s) == 0 {
		return nil
	}
	cutoff := now.Add(-ttl)
	out := make(map[string]int64, min(len(s), maxEntries))
	for k, ts := range s {
		if ts.Before(cutoff) {
			continue
		}
		out[k] = ts.UnixMilli()
		if maxEntries > 0 && len(out) >= maxEntries {
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func importTTLSet(m map[string]int64, now time.Time, ttl time.Duration) ttlSet {
	if len(m) == 0 {
		return nil
	}
	cutoff := now.Add(-ttl)
	out := make(ttlSet, len(m))
	for k, ms := range m {
		if k == "" || ms <= 0 {
			continue
		}
		ts := time.UnixMilli(ms)
		if !ts.Before(cutoff) {
			out[k] = ts
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// captureRuntimeSnapshot serializes ephemeral per-room state from the Room Actor goroutine.
func (r *Room) captureRuntimeSnapshot(now time.Time) (int64, string) {
	snap := roomRuntimeSnapshot{
		Version:              roomRuntimeStateVersion,
		LastSegID:            r.lastSegID,
		ThreadUserID:         r.threadUserID,
		ThreadTurns:          r.threadTurns,
		ThreadLastAtMs:       timeToMs(r.threadLastAt),
		ThreadAdvisoryDomain: r.threadAdvisoryDomain,
		LastBotReplyAtMs:     timeToMs(r.lastBotReplyAt),
		LastProactiveMs:      timeToMs(r.lastProactive),
		LastProactiveReactMs: timeToMs(r.lastProactiveReact),
		LastLinkProactiveMs:  timeToMs(r.lastLinkProactive),
		LastPlusOneMs:        timeToMs(r.lastPlusOne),
		LastPokeReplyMs:      timeToMs(r.lastPokeReply),
		LastReversePokeMs:    timeToMs(r.lastReversePoke),
		LastRecallGossipMs:   timeToMs(r.lastRecallGossip),
		LastFlagBustMs:       timeToMs(r.lastFlagBust),
		LastPeerBotBanterMs:  timeToMs(r.lastPeerBotBanter),
		PokeWindowAtMs:       timeToMs(r.pokeWindowAt),
		PokeStreak:           r.pokeStreak,
		ProactiveBackoffMs:   timeToMs(r.proactiveBackoffUntil),
		RecentLinks:          exportTTLSet(r.recentLinks, now, 30*time.Minute, 128),
		RecentBotPhrases:     exportTTLSet(r.recentBotPhrases, now, 3*time.Minute, 32),
		RecentPlusOnePhrases: exportTTLSet(r.recentPlusOnePhrases, now, 3*time.Hour, 64),
		LastReactByUser:      exportTTLSet(r.lastReactByUser, now, 2*time.Hour, 64),
		RecentReactEmojis:    slices.Clone(r.recentReactEmojis),
		RecentTailEmojis:     slices.Clone(r.recentTailEmojis),
	}
	if len(r.seenInSegment) > 0 {
		snap.SeenInSegment = slices.Sorted(maps.Keys(r.seenInSegment))
	}
	r.outMu.Lock()
	cutoff60s := now.Add(-60 * time.Second)
	for _, ts := range r.outSent {
		if !ts.Before(cutoff60s) {
			snap.OutSentMs = append(snap.OutSentMs, ts.UnixMilli())
		}
	}
	r.outMu.Unlock()

	noticeCutoff := now.Add(-15 * time.Minute)
	for _, m := range r.pendingMsgs {
		if m.Seq == 0 && m.SilentNotice && !m.CreatedAt.Before(noticeCutoff) {
			snap.PendingNotices = append(snap.PendingNotices, cloneMessage(m))
		}
	}
	if len(snap.PendingNotices) > maxPersistedNotices {
		snap.PendingNotices = snap.PendingNotices[len(snap.PendingNotices)-maxPersistedNotices:]
	}
	if len(r.pendingSysTriggers) > 0 {
		n := min(len(r.pendingSysTriggers), maxPendingSysTriggers)
		snap.PendingSysTriggers = slices.Clone(r.pendingSysTriggers[:n])
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return 0, ""
	}
	return r.epoch.Load(), string(raw)
}

func (r *Room) saveRuntimeStateSync(timeout time.Duration) {
	if r.mgr == nil || r.mgr.Store == nil {
		return
	}
	now := time.Now()
	ep, raw := r.captureRuntimeSnapshot(now)
	if raw == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), cmp.Or(timeout, 1500*time.Millisecond))
	defer cancel()
	_ = r.mgr.Store.SaveRoomRuntimeState(ctx, r.ch, ep, raw, now)
}

func (r *Room) saveRuntimeStateAsync() {
	if r.mgr == nil || r.mgr.Store == nil || r.mgr.draining.Load() {
		return
	}
	now := time.Now()
	ep, raw := r.captureRuntimeSnapshot(now)
	if raw == "" {
		return
	}
	ch := r.ch
	r.goTimeout(3*time.Second, func(c context.Context) {
		_ = r.mgr.Store.SaveRoomRuntimeState(c, ch, ep, raw, now)
	})
}

func isBotLinkPreviewText(txt string) bool {
	return strings.HasPrefix(txt, "[替 ") && strings.Contains(txt, "自动展开的链接预览]") ||
		strings.HasPrefix(txt, "[自动展开的链接预览]")
}

// hydrateOnStart restores persisted channel epoch, mute state, ephemeral room runtime state,
// and uncommitted recent messages from SQLite so restarts never lose short-term chat context.
func (r *Room) hydrateOnStart(ctx context.Context) {
	if r.mgr == nil || r.mgr.Store == nil {
		return
	}
	now := time.Now()
	st, err := r.mgr.Store.EnsureChannel(ctx, r.ch)
	if err != nil {
		return
	}
	r.epoch.Store(st.Epoch)
	if !st.MuteUntil.IsZero() {
		r.muteUntilNano.Store(st.MuteUntil.UnixNano())
	}

	var persistedNotices []model.Message
	if snapEpoch, raw, updatedAt, ok, lerr := r.mgr.Store.LoadRoomRuntimeState(ctx, r.ch); lerr == nil && ok &&
		snapEpoch == st.Epoch && now.Sub(updatedAt) <= roomStateMaxAge && raw != "" {
		var snap roomRuntimeSnapshot
		if json.Unmarshal([]byte(raw), &snap) == nil && snap.Version == roomRuntimeStateVersion {
			if snap.LastSegID > 0 && snap.LastSegID == st.ActiveSegmentID {
				r.lastSegID = snap.LastSegID
				r.seenInSegment = make(map[string]bool, len(snap.SeenInSegment))
				for _, id := range snap.SeenInSegment {
					if id != "" {
						r.seenInSegment[id] = true
					}
				}
			}
			if tLast := msToTime(snap.ThreadLastAtMs); !tLast.IsZero() && now.Sub(tLast) <= 10*time.Minute && snap.ThreadUserID != "" {
				r.threadUserID = snap.ThreadUserID
				r.threadTurns = snap.ThreadTurns
				r.threadLastAt = tLast
				r.threadAdvisoryDomain = snap.ThreadAdvisoryDomain
			}
			r.lastBotReplyAt = msToTime(snap.LastBotReplyAtMs)
			r.lastProactive = msToTime(snap.LastProactiveMs)
			r.lastProactiveReact = msToTime(snap.LastProactiveReactMs)
			r.lastLinkProactive = msToTime(snap.LastLinkProactiveMs)
			r.lastPlusOne = msToTime(snap.LastPlusOneMs)
			r.lastPokeReply = msToTime(snap.LastPokeReplyMs)
			r.lastReversePoke = msToTime(snap.LastReversePokeMs)
			r.lastRecallGossip = msToTime(snap.LastRecallGossipMs)
			r.lastFlagBust = msToTime(snap.LastFlagBustMs)
			r.lastPeerBotBanter = msToTime(snap.LastPeerBotBanterMs)
			r.pokeWindowAt = msToTime(snap.PokeWindowAtMs)
			r.pokeStreak = snap.PokeStreak
			if bo := msToTime(snap.ProactiveBackoffMs); bo.After(now) {
				r.proactiveBackoffUntil = bo
			}
			if len(snap.OutSentMs) > 0 {
				cutoff60s := now.Add(-60 * time.Second)
				r.outMu.Lock()
				for _, ms := range snap.OutSentMs {
					if ts := msToTime(ms); !ts.Before(cutoff60s) {
						r.outSent = append(r.outSent, ts)
					}
				}
				r.outMu.Unlock()
			}
			r.recentLinks = importTTLSet(snap.RecentLinks, now, 30*time.Minute)
			r.recentBotPhrases = importTTLSet(snap.RecentBotPhrases, now, 3*time.Minute)
			r.recentPlusOnePhrases = importTTLSet(snap.RecentPlusOnePhrases, now, 3*time.Hour)
			r.lastReactByUser = importTTLSet(snap.LastReactByUser, now, 2*time.Hour)
			r.recentReactEmojis = slices.Clone(snap.RecentReactEmojis)
			r.recentTailEmojis = slices.Clone(snap.RecentTailEmojis)
			if len(snap.PendingSysTriggers) > 0 {
				n := min(len(snap.PendingSysTriggers), maxPendingSysTriggers)
				r.pendingSysTriggers = slices.Clone(snap.PendingSysTriggers[:n])
			}
			noticeCutoff := now.Add(-15 * time.Minute)
			for _, m := range snap.PendingNotices {
				if !m.CreatedAt.Before(noticeCutoff) {
					persistedNotices = append(persistedNotices, m)
				}
			}
		}
	}

	// Cold-start backfill of uncommitted messages from SQLite messages table.
	if len(r.pendingMsgs) == 0 {
		afterSeq := st.LastCommittedSeq
		since := now.Add(-pendingBackfillWindow)
		// First-boot guard after migrating from legacy DBs where last_committed_seq starts at 0:
		// never duplicate messages older than the active segment's last committed activity.
		if afterSeq == 0 && st.ActiveSegmentID > 0 {
			if seg, serr := r.mgr.Store.GetSegment(ctx, st.ActiveSegmentID); serr == nil && seg.ClosedAt.IsZero() {
				if seg.LastCommittedSeq > 0 {
					afterSeq = seg.LastCommittedSeq
				} else if seg.LastActiveAt.After(since) {
					since = seg.LastActiveAt
				}
			}
		} else if afterSeq == 0 && st.Epoch > 1 && st.UpdatedAt.After(since) {
			since = st.UpdatedAt
		}

		var merged []model.Message
		if dbMsgs, derr := r.mgr.Store.MessagesAfterSeqSince(ctx, r.ch, afterSeq, since.UnixMilli(), maxPendingMsgs); derr == nil && len(dbMsgs) > 0 {
			isGroup := r.ch.IsGroup()
			for _, m := range dbMsgs {
				if m.FromBot {
					if isBotLinkPreviewText(strings.TrimSpace(m.PlainText())) {
						merged = append(merged, m)
					}
					continue
				}
				if r.mgr.Policy != nil && r.mgr.Policy.IsIgnoredBot(m.SenderID) {
					if isGroup {
						if summary := util.ClipSingleLine(m.TextOnly(), 100); summary != "" {
							merged = append(merged, model.Message{
								ChannelID: r.ch, Seq: m.Seq, PlatformMsgID: m.PlatformMsgID, SenderID: m.SenderID,
								SenderName: m.SenderName, SenderRole: "ignored_bot", SilentNotice: true,
								Parts: []model.Part{{Kind: model.PartText, Text: summary}}, CreatedAt: m.CreatedAt,
							})
						}
					}
					continue
				}
				merged = append(merged, m)
			}
		}
		if len(persistedNotices) > 0 {
			merged = append(merged, persistedNotices...)
			slices.SortStableFunc(merged, func(a, b model.Message) int {
				if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
					return c
				}
				return cmp.Compare(a.Seq, b.Seq)
			})
		}
		if len(merged) > maxPendingMsgs {
			merged = merged[len(merged)-maxPendingMsgs:]
		}
		if len(merged) > 0 {
			r.pendingMsgs = merged
		}
	}
}
