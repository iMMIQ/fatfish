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
	return util.SanitizePromptControlTags(util.ClipRunes(b.String(), 260))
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
	return util.SanitizePromptControlTags(util.ClipRunes(strings.Join(parts, " | "), 160))
}

// POIGeoCacheRecord persists resolved WGS-84 POI coordinates and optional opening-hours/rating metadata.
type POIGeoCacheRecord struct {
	CacheKey  string  `db:"cache_key"`
	Name      string  `db:"name"`
	Region    string  `db:"region"`
	Timezone  string  `db:"timezone"`
	Lat       float64 `db:"lat"`
	Lon       float64 `db:"lon"`
	Source    string  `db:"source"`
	ExtraJSON string  `db:"extra_json"`
	NotFound  int     `db:"not_found"`
	ExpiresAt int64   `db:"expires_at"`
	UpdatedAt int64   `db:"updated_at"`
}

// GetPOIGeoCache returns a non-expired cached POI geo record (nil, nil when missing or expired).
func (s *Store) GetPOIGeoCache(ctx context.Context, cacheKey string, now time.Time) (*POIGeoCacheRecord, error) {
	if s == nil || strings.TrimSpace(cacheKey) == "" {
		return nil, nil
	}
	var rec POIGeoCacheRecord
	err := s.readDB.GetContext(ctx, &rec, `SELECT * FROM poi_geo_cache WHERE cache_key = ? AND expires_at > ?`, cacheKey, now.UnixMilli())
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// PutPOIGeoCache upserts a WGS-84 POI geo cache record.
func (s *Store) PutPOIGeoCache(ctx context.Context, rec POIGeoCacheRecord) error {
	if s == nil || strings.TrimSpace(rec.CacheKey) == "" {
		return nil
	}
	now := time.Now().UnixMilli()
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO poi_geo_cache (cache_key, name, region, timezone, lat, lon, source, extra_json, not_found, expires_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(cache_key) DO UPDATE SET
			name=excluded.name, region=excluded.region, timezone=excluded.timezone,
			lat=excluded.lat, lon=excluded.lon, source=excluded.source, extra_json=excluded.extra_json,
			not_found=excluded.not_found, expires_at=excluded.expires_at, updated_at=excluded.updated_at`,
		rec.CacheKey, rec.Name, rec.Region, rec.Timezone, rec.Lat, rec.Lon, rec.Source, rec.ExtraJSON, rec.NotFound, rec.ExpiresAt, now)
	return err
}

// TravelPOINote persists a channel-isolated community field report (tip/avoid/closed/hotel_review)
// gated by pending -> approved review so unverified banter never pollutes itineraries.
type TravelPOINote struct {
	ID         int64           `db:"id" json:"id"`
	ChannelID  model.ChannelID `db:"channel_id" json:"channel_id"`
	City       string          `db:"city" json:"city"`
	POIName    string          `db:"poi_name" json:"poi_name"`
	Kind       string          `db:"kind" json:"kind"` // "tip" | "avoid" | "closed" | "hotel"
	Note       string          `db:"note" json:"note"`
	AuthorID   string          `db:"author_id" json:"author_id"`
	Status     string          `db:"status" json:"status"` // "pending" | "approved" | "rejected"
	VerifiedAt string          `db:"verified_at" json:"verified_at"`
	CreatedAt  int64           `db:"created_at" json:"created_at"`
	UpdatedAt  int64           `db:"updated_at" json:"updated_at"`
}

// AddTravelPOINote inserts a channel-scoped pending community POI note (capped at 200 per channel).
func (s *Store) AddTravelPOINote(ctx context.Context, n TravelPOINote) (int64, error) {
	if s == nil || n.ChannelID == "" || strings.TrimSpace(n.City) == "" || strings.TrimSpace(n.POIName) == "" || strings.TrimSpace(n.Note) == "" {
		return 0, errors.New("store: travel poi note requires channel_id, city, poi_name, and note")
	}
	kind := strings.ToLower(strings.TrimSpace(n.Kind))
	switch kind {
	case "tip", "avoid", "closed", "hotel":
	default:
		kind = "tip"
	}
	status := "pending"
	verifiedAt := strings.TrimSpace(n.VerifiedAt)
	if n.Status == "approved" {
		status = "approved"
		if verifiedAt == "" {
			verifiedAt = time.Now().Format("2006-01-02")
		}
	}
	now := time.Now().UnixMilli()
	var id int64
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var cnt int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM travel_poi_notes WHERE channel_id = ? AND status != 'rejected'`, n.ChannelID).Scan(&cnt); err != nil {
			return err
		}
		if cnt >= 200 {
			return errors.New("store: channel reached max 200 travel POI notes")
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO travel_poi_notes (channel_id, city, poi_name, kind, note, author_id, status, verified_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			n.ChannelID, util.ClipRunes(strings.TrimSpace(n.City), 32), util.ClipRunes(strings.TrimSpace(n.POIName), 48),
			kind, util.ClipRunes(strings.TrimSpace(n.Note), 200), n.AuthorID, status, verifiedAt, now, now)
		if err != nil {
			return err
		}
		id, err = res.LastInsertId()
		return err
	})
	return id, err
}

// AddTravelPOINoteIfNew inserts a pending/approved POI note only when no non-rejected note
// for the same (channel_id, city, poi_name, kind) already exists, preventing distill duplicates.
func (s *Store) AddTravelPOINoteIfNew(ctx context.Context, n TravelPOINote) (int64, bool, error) {
	if s == nil || n.ChannelID == "" || strings.TrimSpace(n.City) == "" || strings.TrimSpace(n.POIName) == "" || strings.TrimSpace(n.Note) == "" {
		return 0, false, nil
	}
	kind := strings.ToLower(strings.TrimSpace(n.Kind))
	switch kind {
	case "tip", "avoid", "closed", "hotel":
	default:
		kind = "tip"
	}
	var existing int
	err := s.readDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM travel_poi_notes
		WHERE channel_id = ? AND status != 'rejected' AND LOWER(city) = LOWER(?) AND LOWER(poi_name) = LOWER(?) AND kind = ?`,
		n.ChannelID, strings.TrimSpace(n.City), strings.TrimSpace(n.POIName), kind).Scan(&existing)
	if err != nil {
		return 0, false, err
	}
	if existing > 0 {
		return 0, false, nil
	}
	id, err := s.AddTravelPOINote(ctx, n)
	return id, err == nil && id > 0, err
}

// ListAllTravelPOINotes lists community POI notes across channels for the Admin Console review queue
// (pending first, then approved/rejected by recency).
func (s *Store) ListAllTravelPOINotes(ctx context.Context, status string, limit int) ([]TravelPOINote, error) {
	if s == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	q := `SELECT * FROM travel_poi_notes`
	var args []any
	if st := strings.ToLower(strings.TrimSpace(status)); st != "" && st != "all" {
		q += ` WHERE status = ?`
		args = append(args, st)
	}
	q += ` ORDER BY CASE status WHEN 'pending' THEN 0 WHEN 'approved' THEN 1 ELSE 2 END, updated_at DESC LIMIT ?`
	args = append(args, limit)
	var out []TravelPOINote
	err := s.readDB.SelectContext(ctx, &out, q, args...)
	return out, err
}

// ListTravelPOINotes lists channel-scoped POI notes filtered by optional status and city substring.
func (s *Store) ListTravelPOINotes(ctx context.Context, ch model.ChannelID, city, status string, limit int) ([]TravelPOINote, error) {
	if s == nil || ch == "" {
		return nil, nil
	}
	if limit <= 0 || limit > 30 {
		limit = 10
	}
	q := `SELECT * FROM travel_poi_notes WHERE channel_id = ?`
	args := []any{ch}
	if st := strings.ToLower(strings.TrimSpace(status)); st != "" && st != "all" {
		q += ` AND status = ?`
		args = append(args, st)
	}
	if ct := strings.TrimSpace(city); ct != "" {
		q += ` AND (city LIKE ? OR ? LIKE '%' || city || '%')`
		args = append(args, "%"+ct+"%", ct)
	}
	q += ` ORDER BY CASE status WHEN 'approved' THEN 0 ELSE 1 END, updated_at DESC LIMIT ?`
	args = append(args, limit)
	var out []TravelPOINote
	err := s.readDB.SelectContext(ctx, &out, q, args...)
	return out, err
}

// ReviewTravelPOINote approves or rejects a channel-scoped pending community POI note.
func (s *Store) ReviewTravelPOINote(ctx context.Context, ch model.ChannelID, id int64, approve bool) (bool, error) {
	if s == nil || ch == "" || id <= 0 {
		return false, nil
	}
	status := "rejected"
	verified := ""
	if approve {
		status = "approved"
		verified = time.Now().Format("2006-01-02")
	}
	res, err := s.writeDB.ExecContext(ctx, `UPDATE travel_poi_notes SET status = ?, verified_at = ?, updated_at = ? WHERE channel_id = ? AND id = ?`,
		status, verified, time.Now().UnixMilli(), ch, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ApprovedPOINotesSummary formats up to 4 approved channel-scoped field notes for travel-turn grounding.
func (s *Store) ApprovedPOINotesSummary(ctx context.Context, ch model.ChannelID, city string) string {
	notes, err := s.ListTravelPOINotes(ctx, ch, city, "approved", 4)
	if err != nil || len(notes) == 0 {
		return ""
	}
	var parts []string
	for _, n := range notes {
		tag := "实测"
		switch n.Kind {
		case "avoid":
			tag = "避雷"
		case "closed":
			tag = "已关停/变动"
		case "hotel":
			tag = "住宿实测"
		}
		parts = append(parts, fmt.Sprintf("[%s:%s] %s (%s)", tag, n.POIName, util.ClipRunes(n.Note, 60), n.VerifiedAt))
	}
	return util.SanitizePromptControlTags(util.ClipRunes(strings.Join(parts, "；"), 260))
}
