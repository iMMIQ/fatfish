package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

// TripDraftRecord persists a channel-isolated multi-turn travel itinerary draft.
type TripDraftRecord struct {
	ChannelID   model.ChannelID `db:"channel_id" json:"channel_id"`
	Slug        string          `db:"slug" json:"slug"`
	Title       string          `db:"title" json:"title"`
	Destination string          `db:"destination" json:"destination"`
	StartDate   string          `db:"start_date" json:"start_date"`
	EndDate     string          `db:"end_date" json:"end_date"`
	Status      string          `db:"status" json:"status"`
	Version     int             `db:"version" json:"version"`
	PayloadJSON string          `db:"payload_json" json:"payload_json"`
	UpdatedBy   string          `db:"updated_by" json:"updated_by"`
	CreatedAt   int64           `db:"created_at" json:"created_at"`
	UpdatedAt   int64           `db:"updated_at" json:"updated_at"`
}

// MemberTravelPref persists non-sensitive travel preferences for a member within one channel.
type MemberTravelPref struct {
	ChannelID  model.ChannelID `db:"channel_id" json:"channel_id"`
	MemberID   string          `db:"member_id" json:"member_id"`
	HomeCity   string          `db:"home_city" json:"home_city,omitempty"`
	Loyalty    string          `db:"loyalty" json:"loyalty,omitempty"`
	Companions string          `db:"companions" json:"companions,omitempty"`
	Pace       string          `db:"pace" json:"pace,omitempty"`
	Dietary    string          `db:"dietary" json:"dietary,omitempty"`
	Interests  string          `db:"interests" json:"interests,omitempty"`
	Visas      string          `db:"visas" json:"visas,omitempty"`
	UpdatedAt  int64           `db:"updated_at" json:"updated_at"`
}

// SaveTripDraft upserts a channel-scoped trip draft (enforcing maxPerChannel for new drafts).
func (s *Store) SaveTripDraft(ctx context.Context, rec TripDraftRecord, maxPerChannel int) (int, error) {
	if s == nil || rec.ChannelID == "" || strings.TrimSpace(rec.Slug) == "" {
		return 0, errors.New("store: trip draft requires channel_id and slug")
	}
	if maxPerChannel <= 0 {
		maxPerChannel = 10
	}
	now := time.Now().UnixMilli()
	var version int
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT version FROM trip_drafts WHERE channel_id = ? AND slug = ?`, rec.ChannelID, rec.Slug).Scan(&exists); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if exists == 0 {
			var cnt int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM trip_drafts WHERE channel_id = ? AND status = 'active'`, rec.ChannelID).Scan(&cnt); err != nil {
				return err
			}
			if cnt >= maxPerChannel {
				return fmt.Errorf("store: channel already has %d active trip drafts (max %d); delete one first", cnt, maxPerChannel)
			}
			version = 1
			_, err := tx.ExecContext(ctx, `
				INSERT INTO trip_drafts (channel_id, slug, title, destination, start_date, end_date, status, version, payload_json, updated_by, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, 'active', 1, ?, ?, ?, ?)`,
				rec.ChannelID, rec.Slug, rec.Title, rec.Destination, rec.StartDate, rec.EndDate, rec.PayloadJSON, rec.UpdatedBy, now, now)
			return err
		}
		version = exists + 1
		_, err := tx.ExecContext(ctx, `
			UPDATE trip_drafts
			SET title=?, destination=?, start_date=?, end_date=?, status='active', version=?, payload_json=?, updated_by=?, updated_at=?
			WHERE channel_id=? AND slug=?`,
			rec.Title, rec.Destination, rec.StartDate, rec.EndDate, version, rec.PayloadJSON, rec.UpdatedBy, now, rec.ChannelID, rec.Slug)
		return err
	})
	return version, err
}

func (s *Store) withWriteTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// GetTripDraft fetches one trip draft in a channel.
func (s *Store) GetTripDraft(ctx context.Context, ch model.ChannelID, slug string) (*TripDraftRecord, error) {
	if s == nil || ch == "" || strings.TrimSpace(slug) == "" {
		return nil, sql.ErrNoRows
	}
	var rec TripDraftRecord
	if err := s.readDB.GetContext(ctx, &rec, `SELECT * FROM trip_drafts WHERE channel_id = ? AND slug = ?`, ch, slug); err != nil {
		return nil, err
	}
	return &rec, nil
}

// ListTripDrafts returns active trip drafts in a channel ordered by most recently updated.
func (s *Store) ListTripDrafts(ctx context.Context, ch model.ChannelID, limit int) ([]TripDraftRecord, error) {
	if s == nil || ch == "" {
		return nil, nil
	}
	if limit <= 0 || limit > 20 {
		limit = 10
	}
	var out []TripDraftRecord
	err := s.readDB.SelectContext(ctx, &out, `SELECT * FROM trip_drafts WHERE channel_id = ? AND status = 'active' ORDER BY updated_at DESC LIMIT ?`, ch, limit)
	return out, err
}

// DeleteTripDraft deletes one trip draft in a channel.
func (s *Store) DeleteTripDraft(ctx context.Context, ch model.ChannelID, slug string) (bool, error) {
	if s == nil || ch == "" || strings.TrimSpace(slug) == "" {
		return false, nil
	}
	res, err := s.writeDB.ExecContext(ctx, `DELETE FROM trip_drafts WHERE channel_id = ? AND slug = ?`, ch, slug)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ActiveTripSummary formats a compact summary (<= 260 runes) of the latest active trip draft for travel-turn grounding.
func (s *Store) ActiveTripSummary(ctx context.Context, ch model.ChannelID) string {
	drafts, err := s.ListTripDrafts(ctx, ch, 2)
	if err != nil || len(drafts) == 0 {
		return ""
	}
	d := drafts[0]
	var meta struct {
		HotelBase string `json:"hotel_base"`
		Pace      string `json:"pace"`
		Budget    string `json:"budget"`
		Days      []struct {
			Label string `json:"label"`
			Items []any  `json:"items"`
		} `json:"days"`
	}
	_ = json.Unmarshal([]byte(d.PayloadJSON), &meta)
	var b strings.Builder
	fmt.Fprintf(&b, "%s (slug=%s, v%d", d.Title, d.Slug, d.Version)
	if d.Destination != "" {
		fmt.Fprintf(&b, ", 目的地:%s", d.Destination)
	}
	if d.StartDate != "" {
		fmt.Fprintf(&b, ", 日期:%s", d.StartDate)
		if d.EndDate != "" {
			b.WriteString("~" + d.EndDate)
		}
	}
	b.WriteString(")")
	if meta.HotelBase != "" {
		fmt.Fprintf(&b, " 住:%s", meta.HotelBase)
	}
	if meta.Pace != "" {
		fmt.Fprintf(&b, " 节奏:%s", meta.Pace)
	}
	if meta.Budget != "" {
		fmt.Fprintf(&b, " 预算:%s", meta.Budget)
	}
	if len(meta.Days) > 0 {
		fmt.Fprintf(&b, " 共%d天", len(meta.Days))
	}
	if len(drafts) > 1 {
		fmt.Fprintf(&b, "；另有%d份草稿", len(drafts)-1)
	}
	return util.ClipRunes(b.String(), 260)
}

// GetMemberTravelPref returns the member's travel preferences in a channel (empty struct if unset).
func (s *Store) GetMemberTravelPref(ctx context.Context, ch model.ChannelID, memberID string) (*MemberTravelPref, error) {
	if s == nil || ch == "" || strings.TrimSpace(memberID) == "" {
		return &MemberTravelPref{ChannelID: ch, MemberID: memberID}, nil
	}
	var p MemberTravelPref
	err := s.readDB.GetContext(ctx, &p, `SELECT * FROM member_travel_prefs WHERE channel_id = ? AND member_id = ?`, ch, memberID)
	if errors.Is(err, sql.ErrNoRows) {
		return &MemberTravelPref{ChannelID: ch, MemberID: memberID}, nil
	}
	return &p, err
}

// UpsertMemberTravelPref saves non-empty travel preference fields (preserving existing unset fields unless replaced).
func (s *Store) UpsertMemberTravelPref(ctx context.Context, p MemberTravelPref) error {
	if s == nil || p.ChannelID == "" || strings.TrimSpace(p.MemberID) == "" {
		return errors.New("store: travel pref requires channel_id and member_id")
	}
	now := time.Now().UnixMilli()
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO member_travel_prefs (channel_id, member_id, home_city, loyalty, companions, pace, dietary, interests, visas, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(channel_id, member_id) DO UPDATE SET
			home_city=excluded.home_city, loyalty=excluded.loyalty, companions=excluded.companions,
			pace=excluded.pace, dietary=excluded.dietary, interests=excluded.interests, visas=excluded.visas,
			updated_at=excluded.updated_at`,
		p.ChannelID, p.MemberID, p.HomeCity, p.Loyalty, p.Companions, p.Pace, p.Dietary, p.Interests, p.Visas, now)
	return err
}

// FormatMemberTravelPref formats a compact summary (<= 160 runes) for travel-turn grounding.
func FormatMemberTravelPref(p *MemberTravelPref) string {
	if p == nil {
		return ""
	}
	var parts []string
	if p.HomeCity != "" {
		parts = append(parts, "出发:"+p.HomeCity)
	}
	if p.Loyalty != "" {
		parts = append(parts, "会籍:"+p.Loyalty)
	}
	if p.Companions != "" {
		parts = append(parts, "同行:"+p.Companions)
	}
	if p.Pace != "" {
		parts = append(parts, "节奏:"+p.Pace)
	}
	if p.Dietary != "" {
		parts = append(parts, "忌口/饮食:"+p.Dietary)
	}
	if p.Interests != "" {
		parts = append(parts, "偏好:"+p.Interests)
	}
	if p.Visas != "" {
		parts = append(parts, "签证:"+p.Visas)
	}
	if len(parts) == 0 {
		return ""
	}
	return util.ClipRunes(strings.Join(parts, " | "), 160)
}
