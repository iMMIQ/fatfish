package store

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

// --- Global World Travel Persistence ---

const travelStateCols = `status, current_city_id, next_city_id, planned_next_city_id, transit_layover_city_id, transit_delay_min, transport_mode, arrived_at, depart_at, transit_eta,
	weather_summary, weather_code, weather_temp_c, weather_humidity, weather_temp_max_c, weather_temp_min_c,
	sunrise_local, sunset_local, prev_weather_code, prev_weather_temp_c, rain_streak, prev_tz_offset_sec,
	pending_arrival_post, next_journal_at, stay_json, luggage_json, trip_arc_json, last_journal_facet, carry_status_ttl, trips_since_home,
	weather_updated_at, last_journal_at, last_proactive_at, leg_count, total_distance_km, started_at, updated_at`

func (s *Store) GetTravelState(ctx context.Context) (*model.TravelState, error) {
	st, err := selectOnePtr[model.TravelState](ctx, s.readDB, `SELECT `+travelStateCols+` FROM travel_state WHERE id = 1`)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return st, err
}

func (s *Store) SaveTravelState(ctx context.Context, st *model.TravelState) error {
	if st == nil {
		return nil
	}
	now := time.Now()
	if st.StartedAt.IsZero() {
		st.StartedAt = now
	}
	st.UpdatedAt = now
	return s.exec(ctx, `
		INSERT INTO travel_state(id, `+travelStateCols+`)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			status = excluded.status, current_city_id = excluded.current_city_id, next_city_id = excluded.next_city_id,
			planned_next_city_id = excluded.planned_next_city_id, transit_layover_city_id = excluded.transit_layover_city_id,
			transit_delay_min = excluded.transit_delay_min, transport_mode = excluded.transport_mode,
			arrived_at = excluded.arrived_at, depart_at = excluded.depart_at, transit_eta = excluded.transit_eta,
			weather_summary = excluded.weather_summary, weather_code = excluded.weather_code,
			weather_temp_c = excluded.weather_temp_c, weather_humidity = excluded.weather_humidity,
			weather_temp_max_c = excluded.weather_temp_max_c, weather_temp_min_c = excluded.weather_temp_min_c,
			sunrise_local = excluded.sunrise_local, sunset_local = excluded.sunset_local,
			prev_weather_code = excluded.prev_weather_code, prev_weather_temp_c = excluded.prev_weather_temp_c,
			rain_streak = excluded.rain_streak, prev_tz_offset_sec = excluded.prev_tz_offset_sec,
			pending_arrival_post = excluded.pending_arrival_post, next_journal_at = excluded.next_journal_at,
			stay_json = excluded.stay_json, luggage_json = excluded.luggage_json, trip_arc_json = excluded.trip_arc_json,
			last_journal_facet = excluded.last_journal_facet, carry_status_ttl = excluded.carry_status_ttl,
			trips_since_home = excluded.trips_since_home, weather_updated_at = excluded.weather_updated_at,
			last_journal_at = excluded.last_journal_at, last_proactive_at = excluded.last_proactive_at,
			leg_count = excluded.leg_count, total_distance_km = excluded.total_distance_km,
			started_at = excluded.started_at, updated_at = excluded.updated_at`,
		st.Status, st.CurrentCityID, st.NextCityID, st.PlannedNextCityID, st.TransitLayoverCityID, st.TransitDelayMin, st.TransportMode,
		toUnixMs(st.ArrivedAt), toUnixMs(st.DepartAt), toUnixMs(st.TransitETA),
		st.WeatherSummary, st.WeatherCode, st.WeatherTempC, st.WeatherHumidity, st.WeatherTempMaxC, st.WeatherTempMinC,
		st.SunriseLocal, st.SunsetLocal, st.PrevWeatherCode, st.PrevWeatherTempC, st.RainStreak, st.PrevTZOffsetSec,
		st.PendingArrivalPost, toUnixMs(st.NextJournalAt), st.StayJSON, st.LuggageJSON, st.TripArcJSON, st.LastJournalFacet, st.CarryStatusTTL, st.TripsSinceHome,
		toUnixMs(st.WeatherUpdatedAt), toUnixMs(st.LastJournalAt), toUnixMs(st.LastProactiveAt),
		st.LegCount, st.TotalDistanceKm, toUnixMs(st.StartedAt), toUnixMs(st.UpdatedAt))
}

func (s *Store) AddTravelJournal(ctx context.Context, e *model.TravelJournalEntry) (err error) {
	if e == nil {
		return nil
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now()
	}
	e.Kind = cmp.Or(e.Kind, "diary")
	e.ID, err = execInsertID(ctx, s.writeDB,
		`INSERT INTO travel_journal(city_id, city_name, country, status, weather, local_time, kind, content, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.CityID, e.CityName, e.Country, e.Status, e.Weather, e.LocalTime, e.Kind, e.Content, e.CreatedAt.UnixMilli())
	return err
}

func (s *Store) ListTravelJournal(ctx context.Context, limit int) ([]model.TravelJournalEntry, error) {
	return selectAll[model.TravelJournalEntry](ctx, s.readDB,
		`SELECT id, city_id, city_name, country, status, weather, local_time, kind, content, created_at FROM travel_journal ORDER BY created_at DESC, id DESC LIMIT ?`,
		defaultLimit(limit, 20))
}

func (s *Store) ListTravelJournalByCity(ctx context.Context, cityID string, since time.Time, limit int) ([]model.TravelJournalEntry, error) {
	return selectAll[model.TravelJournalEntry](ctx, s.readDB,
		`SELECT id, city_id, city_name, country, status, weather, local_time, kind, content, created_at
		 FROM travel_journal WHERE city_id = ? AND created_at >= ? ORDER BY created_at ASC, id ASC LIMIT ?`,
		cityID, toUnixMs(since), defaultLimit(limit, 20))
}

func (s *Store) AddTravelVisit(ctx context.Context, v *model.TravelVisit) (err error) {
	if v == nil {
		return nil
	}
	if v.ArrivedAt.IsZero() {
		v.ArrivedAt = time.Now()
	}
	v.ID, err = execInsertID(ctx, s.writeDB,
		`INSERT INTO travel_visits(city_id, city_name, country, lat, lon, transport_mode, distance_km, highlight, arrived_at, departed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		v.CityID, v.CityName, v.Country, v.Lat, v.Lon, v.TransportMode, v.DistanceKm, v.Highlight, v.ArrivedAt.UnixMilli(), toUnixMs(v.DepartedAt))
	return err
}

func (s *Store) UpdateLatestTravelVisitDeparture(ctx context.Context, cityID string, departedAt time.Time) error {
	return s.exec(ctx,
		`UPDATE travel_visits SET departed_at = ? WHERE id = (SELECT id FROM travel_visits WHERE city_id = ? AND departed_at = 0 ORDER BY arrived_at DESC, id DESC LIMIT 1)`,
		departedAt.UnixMilli(), cityID)
}

func (s *Store) UpdateLatestTravelVisitHighlight(ctx context.Context, cityID, highlight string) error {
	if highlight == "" {
		return nil
	}
	return s.exec(ctx,
		`UPDATE travel_visits SET highlight = ? WHERE id = (SELECT id FROM travel_visits WHERE city_id = ? ORDER BY arrived_at DESC, id DESC LIMIT 1)`,
		highlight, cityID)
}

// ListTravelVisits returns visited cities in chronological order when ascending=true, else reverse chronological.
func (s *Store) ListTravelVisits(ctx context.Context, limit int, ascending bool) ([]model.TravelVisit, error) {
	order := "DESC"
	if ascending {
		order = "ASC"
	}
	return selectAll[model.TravelVisit](ctx, s.readDB,
		`SELECT id, city_id, city_name, country, lat, lon, transport_mode, distance_km, highlight, arrived_at, departed_at FROM travel_visits ORDER BY arrived_at `+order+`, id `+order+` LIMIT ?`,
		defaultLimit(limit, 200))
}

func (s *Store) CountTravelStats(ctx context.Context) (cities, countries int, err error) {
	err = s.readDB.QueryRowContext(ctx, `SELECT COUNT(DISTINCT city_id), COUNT(DISTINCT country) FROM travel_visits`).Scan(&cities, &countries)
	return cities, countries, err
}

func (s *Store) AddTravelSuggestion(ctx context.Context, sg *model.TravelSuggestion) (err error) {
	if sg == nil {
		return nil
	}
	if sg.CreatedAt.IsZero() {
		sg.CreatedAt = time.Now()
	}
	sg.Status = cmp.Or(sg.Status, "pending")
	sg.Kind = cmp.Or(sg.Kind, "next_city")
	sg.ID, err = execInsertID(ctx, s.writeDB,
		`INSERT INTO travel_suggestions(channel_id, member_id, member_name, city_id, city_name, kind, note, status, created_at, visited_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(sg.ChannelID), sg.MemberID, sg.MemberName, sg.CityID, sg.CityName, sg.Kind, sg.Note, sg.Status, sg.CreatedAt.UnixMilli(), toUnixMs(sg.VisitedAt))
	return err
}

const travelSuggestionSelect = `SELECT id, channel_id, member_id, member_name, city_id, city_name, kind, note, status, created_at, visited_at FROM travel_suggestions`

func (s *Store) ListTravelSuggestions(ctx context.Context, status string, limit int) ([]model.TravelSuggestion, error) {
	limit = defaultLimit(limit, 30)
	if status != "" {
		return selectAll[model.TravelSuggestion](ctx, s.readDB, travelSuggestionSelect+` WHERE status = ? AND kind = 'next_city' ORDER BY created_at ASC, id ASC LIMIT ?`, status, limit)
	}
	return selectAll[model.TravelSuggestion](ctx, s.readDB, travelSuggestionSelect+` ORDER BY created_at DESC, id DESC LIMIT ?`, limit)
}

// ListChannelSuggestionsForCity returns channel-scoped member suggestions/errands for cityID so attribution never crosses channels.
func (s *Store) ListChannelSuggestionsForCity(ctx context.Context, ch model.ChannelID, cityID string) ([]model.TravelSuggestion, error) {
	return selectAll[model.TravelSuggestion](ctx, s.readDB,
		travelSuggestionSelect+` WHERE channel_id = ? AND city_id = ? AND status IN ('pending', 'selected', 'visited') ORDER BY CASE WHEN kind = 'errand' AND status = 'pending' THEN 0 ELSE 1 END, created_at DESC LIMIT 8`,
		string(ch), cityID)
}

func (s *Store) MarkTravelSuggestionsByCity(ctx context.Context, cityID, fromStatus, toStatus string, visitedAt time.Time) error {
	vMs := toUnixMs(visitedAt)
	return s.exec(ctx,
		`UPDATE travel_suggestions SET status = ?, visited_at = CASE WHEN ? > 0 THEN ? ELSE visited_at END WHERE city_id = ? AND status = ? AND kind = 'next_city'`,
		toStatus, vMs, vMs, cityID, fromStatus)
}

func (s *Store) MarkTravelErrandsVisited(ctx context.Context, cityID string, visitedAt time.Time) error {
	vMs := toUnixMs(visitedAt)
	return s.exec(ctx,
		`UPDATE travel_suggestions SET status = 'visited', visited_at = CASE WHEN ? > 0 THEN ? ELSE visited_at END WHERE city_id = ? AND status = 'pending' AND kind = 'errand'`,
		vMs, vMs, cityID)
}

// CompleteChannelTravelErrands marks pending errands in a specific channel for cityID as visited/done (strict channel isolation).
func (s *Store) CompleteChannelTravelErrands(ctx context.Context, ch model.ChannelID, cityID string, completedAt time.Time) (int64, error) {
	vMs := tsOrNow(completedAt)
	return execRowsAffected(ctx, s.writeDB,
		`UPDATE travel_suggestions SET status = 'visited', visited_at = ? WHERE channel_id = ? AND city_id = ? AND kind = 'errand' AND status = 'pending'`,
		vMs, string(ch), cityID)
}

// CompleteTravelErrandByID marks a single errand as visited/done.
func (s *Store) CompleteTravelErrandByID(ctx context.Context, id int64, completedAt time.Time) error {
	return s.exec(ctx, `UPDATE travel_suggestions SET status = 'visited', visited_at = ? WHERE id = ? AND kind = 'errand'`, tsOrNow(completedAt), id)
}

// ListDueTravelErrands returns pending errands for cityID created before cutoff (one per channel handled by caller).
func (s *Store) ListDueTravelErrands(ctx context.Context, cityID string, createdBefore time.Time, limit int) ([]model.TravelSuggestion, error) {
	return selectAll[model.TravelSuggestion](ctx, s.readDB,
		travelSuggestionSelect+` WHERE city_id = ? AND kind = 'errand' AND status = 'pending' AND created_at <= ? ORDER BY created_at ASC, id ASC LIMIT ?`,
		cityID, toUnixMs(createdBefore), defaultLimit(limit, 12))
}

const travelPhotoCols = `id, city_id, city_name, scene_key, caption, prompt, sha256, mime_type, local_hour, weather, created_at`

func (s *Store) AddTravelPhoto(ctx context.Context, p *model.TravelPhoto) (err error) {
	if p == nil {
		return nil
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = time.Now()
	}
	p.ID, err = execInsertID(ctx, s.writeDB,
		`INSERT INTO travel_photos(city_id, city_name, scene_key, caption, prompt, sha256, mime_type, local_hour, weather, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		p.CityID, p.CityName, p.SceneKey, p.Caption, p.Prompt, p.SHA256, p.MimeType, p.LocalHour, p.Weather, p.CreatedAt.UnixMilli())
	if err == nil {
		// Retain the newest 48 travel photos to keep disk usage bounded.
		_ = s.exec(ctx, `DELETE FROM travel_photos WHERE id NOT IN (SELECT id FROM travel_photos ORDER BY created_at DESC, id DESC LIMIT 48)`)
	}
	return err
}

func (s *Store) ListTravelPhotosByCity(ctx context.Context, cityID string, since time.Time, limit int) ([]model.TravelPhoto, error) {
	return selectAll[model.TravelPhoto](ctx, s.readDB,
		`SELECT `+travelPhotoCols+` FROM travel_photos WHERE city_id = ? AND created_at >= ? ORDER BY created_at DESC, id DESC LIMIT ?`,
		cityID, toUnixMs(since), defaultLimit(limit, 8))
}

func (s *Store) LatestTravelPhoto(ctx context.Context, cityID string, since time.Time) (*model.TravelPhoto, error) {
	p, err := selectOnePtr[model.TravelPhoto](ctx, s.readDB,
		`SELECT `+travelPhotoCols+` FROM travel_photos WHERE city_id = ? AND created_at >= ? ORDER BY created_at DESC, id DESC LIMIT 1`,
		cityID, toUnixMs(since))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return p, err
}
