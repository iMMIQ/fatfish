package tool

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/util"
)

// TripPayload defines the structured JSON document persisted in trip_drafts.
type TripPayload struct {
	Title       string         `json:"title"`
	Destination string         `json:"destination,omitempty"`
	StartDate   string         `json:"start_date,omitempty"`
	EndDate     string         `json:"end_date,omitempty"`
	Pax         string         `json:"pax,omitempty"`
	Pace        string         `json:"pace,omitempty"`
	Budget      string         `json:"budget,omitempty"`
	HotelBase   string         `json:"hotel_base,omitempty"`
	HotelLat    float64        `json:"hotel_lat,omitempty"`
	HotelLon    float64        `json:"hotel_lon,omitempty"`
	Days        []ItineraryDay `json:"days,omitempty"`
	Checklist   []string       `json:"checklist,omitempty"`
	Notes       string         `json:"notes,omitempty"`
}

// TripArgs defines the flat, $ref-free parameters for persistent multi-turn trip drafts, validation, POI field notes, and member travel prefs.
type TripArgs struct {
	Action       string `json:"action" jsonschema:"required,enum=save,enum=patch,enum=list,enum=view,enum=validate,enum=delete,enum=render,enum=export,enum=pref_get,enum=pref_set,enum=note_add,enum=note_list,enum=note_review"`
	Slug         string `json:"slug,omitempty" jsonschema_description:"Trip ID e.g. kyoto-oct (default latest)"`
	TripJSON     string `json:"trip_json,omitempty" jsonschema_description:"save/patch JSON: {title,destination,start_date,end_date,pax(str),pace,budget,hotel_base,hotel_lat,hotel_lon,days:[{label,area,weather,budget,items:[{time,name,desc,transit,cost,tag,book(bool),rain_alt,verified(official|map|community|unverified),lat,lon}]}],checklist:[],notes}"`
	DayIndex     int    `json:"day_index,omitempty" jsonschema_description:"1-based day index (patch)"`
	DayJSON      string `json:"day_json,omitempty" jsonschema_description:"Single day JSON (patch)"`
	ChecklistAdd string `json:"checklist_add,omitempty" jsonschema_description:"Checklist item to append (patch)"`
	ExportFormat string `json:"export_format,omitempty" jsonschema:"enum=markdown,enum=ics" jsonschema_description:"default markdown"`
	HomeCity     string `json:"home_city,omitempty" jsonschema_description:"pref_set: departure city"`
	Loyalty      string `json:"loyalty,omitempty" jsonschema_description:"pref_set: hotel/airline status"`
	Companions   string `json:"companions,omitempty" jsonschema_description:"pref_set: solo/couple/family"`
	Pace         string `json:"pace,omitempty" jsonschema_description:"pref_set: relaxed|normal|commando"`
	Dietary      string `json:"dietary,omitempty" jsonschema_description:"pref_set: food prefs"`
	Interests    string `json:"interests,omitempty" jsonschema_description:"pref_set: interests"`
	Visas        string `json:"visas,omitempty" jsonschema_description:"pref_set: held visas"`
	City         string `json:"city,omitempty" jsonschema_description:"note_add/list: city"`
	POIName      string `json:"poi_name,omitempty" jsonschema_description:"note_add: place name"`
	NoteKind     string `json:"note_kind,omitempty" jsonschema:"enum=tip,enum=avoid,enum=closed,enum=hotel" jsonschema_description:"note_add type"`
	NoteText     string `json:"note_text,omitempty" jsonschema_description:"note_add feedback"`
	NoteID       int64  `json:"note_id,omitempty" jsonschema_description:"note_review ID"`
	Approve      *bool  `json:"approve,omitempty" jsonschema_description:"note_review approve (admin)"`
}

// TripTool manages channel-isolated collaborative trip drafts (save/patch/validate/render/export),
// non-sensitive travel preferences, and gated community POI field notes.
type TripTool struct {
	dynFuncTool[TripArgs]
}

var tripSlugRe = regexp.MustCompile(`[^0-9a-zA-Z\p{Han}_-]+`)

func normalizeTripSlug(raw, fallback string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = tripSlugRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-_")
	if s == "" {
		s = strings.ToLower(strings.TrimSpace(fallback))
		s = tripSlugRe.ReplaceAllString(s, "-")
		s = strings.Trim(s, "-_")
	}
	if len([]rune(s)) > 36 {
		s = string([]rune(s)[:36])
	}
	return cmp.Or(s, fmt.Sprintf("trip-%d", time.Now().Unix()%100000))
}

func NewTripTool(st *store.Store, renderer *ChartRenderer) *TripTool {
	return NewTripToolWithDeps(st, renderer, nil, nil)
}

func NewTripToolWithDeps(st *store.Store, renderer *ChartRenderer, mapRoute *MapRouteTool, holidays *HolidayClient) *TripTool {
	return &TripTool{newDynTool("trip",
		"Channel trip drafts (save/patch/validate/list/view/delete/render PNG/export md|ics), member travel prefs (pref_get/set), and POI notes (note_add/list/review).",
		func(a TripArgs) bool {
			switch normAction(a.Action) {
			case "list", "view", "validate", "render", "export", "pref_get", "note_list":
				return true
			default:
				return false
			}
		},
		func(ctx context.Context, tc ToolContext, a TripArgs) (ToolResult, error) {
			if st == nil {
				return ToolResult{}, errors.New("trip: store unavailable")
			}
			act := normAction(a.Action)
			resolveActive := func() (*store.TripDraftRecord, *TripPayload, error) {
				slug := strings.TrimSpace(a.Slug)
				var rec *store.TripDraftRecord
				var err error
				if slug != "" {
					rec, err = st.GetTripDraft(ctx, tc.ChannelID, slug)
				} else {
					list, lerr := st.ListTripDrafts(ctx, tc.ChannelID, 1)
					if lerr != nil {
						return nil, nil, lerr
					}
					if len(list) == 0 {
						return nil, nil, sql.ErrNoRows
					}
					rec = &list[0]
				}
				if err != nil {
					return nil, nil, err
				}
				var p TripPayload
				if err := json.Unmarshal([]byte(rec.PayloadJSON), &p); err != nil {
					return nil, nil, fmt.Errorf("trip: corrupt draft payload: %w", err)
				}
				return rec, &p, nil
			}

			switch act {
			case "save":
				if strings.TrimSpace(a.TripJSON) == "" {
					return ToolResult{}, errors.New("trip.save requires trip_json")
				}
				var p TripPayload
				if err := json.Unmarshal([]byte(a.TripJSON), &p); err != nil {
					return ToolResult{}, fmt.Errorf("trip.save: invalid trip_json: %w", err)
				}
				if strings.TrimSpace(p.Title) == "" {
					p.Title = cmp.Or(strings.TrimSpace(p.Destination)+" 行程", "旅行草稿")
				}
				autoBooked := ensureBookedChecklistItems(&p)
				slug := normalizeTripSlug(a.Slug, p.Destination)
				raw, _ := json.Marshal(p)
				ver, err := st.SaveTripDraft(ctx, store.TripDraftRecord{
					ChannelID: tc.ChannelID, Slug: slug, Title: util.ClipRunes(p.Title, 64),
					Destination: util.ClipRunes(p.Destination, 40), StartDate: strings.TrimSpace(p.StartDate),
					EndDate: strings.TrimSpace(p.EndDate), PayloadJSON: string(raw), UpdatedBy: tc.SenderID,
				}, 10)
				if err != nil {
					return ToolResult{}, err
				}
				rep := ValidateTrip(ctx, &p, holidays)
				msg := fmt.Sprintf("Saved trip draft %q (slug=%s, v%d, %d days).", p.Title, slug, ver, len(p.Days))
				if autoBooked > 0 {
					msg += fmt.Sprintf(" (auto-added %d booked item(s) to checklist)", autoBooked)
				}
				if len(rep.Issues) > 0 {
					msg += "\n" + FormatValidationReport(rep)
				}
				return sideEffectRes(msg, fmt.Sprintf("trip.save(%s@v%d)", slug, ver), nil)

			case "patch":
				rec, p, err := resolveActive()
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return ToolResult{}, errors.New("trip.patch: no active trip draft found (use trip.save first)")
					}
					return ToolResult{}, err
				}
				if strings.TrimSpace(a.TripJSON) != "" {
					var patch map[string]json.RawMessage
					if err := json.Unmarshal([]byte(a.TripJSON), &patch); err != nil {
						return ToolResult{}, fmt.Errorf("trip.patch: invalid trip_json: %w", err)
					}
					applyTripPatchMap(p, patch)
				}
				if a.DayIndex > 0 && strings.TrimSpace(a.DayJSON) != "" {
					var day ItineraryDay
					if err := json.Unmarshal([]byte(a.DayJSON), &day); err != nil {
						return ToolResult{}, fmt.Errorf("trip.patch: invalid day_json: %w", err)
					}
					idx := a.DayIndex - 1
					for len(p.Days) <= idx {
						p.Days = append(p.Days, ItineraryDay{Label: fmt.Sprintf("Day %d", len(p.Days)+1)})
					}
					if day.Label == "" {
						day.Label = cmp.Or(p.Days[idx].Label, fmt.Sprintf("Day %d", a.DayIndex))
					}
					p.Days[idx] = day
				}
				if ck := strings.TrimSpace(a.ChecklistAdd); ck != "" {
					p.Checklist = append(p.Checklist, ck)
				}
				autoBooked := ensureBookedChecklistItems(p)
				raw, _ := json.Marshal(p)
				ver, err := st.SaveTripDraft(ctx, store.TripDraftRecord{
					ChannelID: tc.ChannelID, Slug: rec.Slug, Title: util.ClipRunes(cmp.Or(p.Title, rec.Title), 64),
					Destination: util.ClipRunes(cmp.Or(p.Destination, rec.Destination), 40), StartDate: p.StartDate,
					EndDate: p.EndDate, PayloadJSON: string(raw), UpdatedBy: tc.SenderID,
				}, 10)
				if err != nil {
					return ToolResult{}, err
				}
				rep := ValidateTrip(ctx, p, holidays)
				msg := fmt.Sprintf("Updated trip draft %q (slug=%s, v%d, %d days).", p.Title, rec.Slug, ver, len(p.Days))
				if autoBooked > 0 {
					msg += fmt.Sprintf(" (auto-added %d booked item(s) to checklist)", autoBooked)
				}
				if len(rep.Issues) > 0 {
					msg += "\n" + FormatValidationReport(rep)
				}
				return sideEffectRes(msg, fmt.Sprintf("trip.patch(%s@v%d)", rec.Slug, ver), nil)

			case "list":
				list, err := st.ListTripDrafts(ctx, tc.ChannelID, 10)
				if err != nil {
					return ToolResult{}, err
				}
				if len(list) == 0 {
					return ToolResult{TextForLLM: "(no trip drafts saved in this channel)"}, nil
				}
				var b strings.Builder
				for _, d := range list {
					fmt.Fprintf(&b, "- %s (slug=%s, v%d, dest=%s, dates=%s~%s)\n", d.Title, d.Slug, d.Version, cmp.Or(d.Destination, "-"), cmp.Or(d.StartDate, "-"), cmp.Or(d.EndDate, "-"))
				}
				return ToolResult{TextForLLM: strings.TrimSpace(b.String())}, nil

			case "view":
				rec, p, err := resolveActive()
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return ToolResult{TextForLLM: "(no matching trip draft in this channel)"}, nil
					}
					return ToolResult{}, err
				}
				return ToolResult{TextForLLM: formatTripMarkdown(rec, p)}, nil

			case "validate":
				rec, p, err := resolveActive()
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return ToolResult{TextForLLM: "(no matching trip draft in this channel)"}, nil
					}
					return ToolResult{}, err
				}
				rep := ValidateTrip(ctx, p, holidays)
				return ToolResult{TextForLLM: fmt.Sprintf("草稿 %q (slug=%s, v%d)\n%s", cmp.Or(p.Title, rec.Title), rec.Slug, rec.Version, FormatValidationReport(rep))}, nil

			case "delete":
				slug := strings.TrimSpace(a.Slug)
				if slug == "" {
					return ToolResult{}, errors.New("trip.delete requires slug")
				}
				ok, err := st.DeleteTripDraft(ctx, tc.ChannelID, slug)
				if err != nil {
					return ToolResult{}, err
				}
				return textf(condStr(ok, "Deleted trip draft %q.", "Trip draft %q not found."), slug)

			case "render":
				rec, p, err := resolveActive()
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return ToolResult{}, errors.New("trip.render: no active trip draft found")
					}
					return ToolResult{}, err
				}
				if renderer == nil {
					return ToolResult{}, errors.New("trip.render: chart renderer unavailable")
				}
				rend := renderer.WithContext(ctx)
				subtitleParts := []string{}
				if p.Destination != "" {
					subtitleParts = append(subtitleParts, p.Destination)
				}
				if p.StartDate != "" {
					subtitleParts = append(subtitleParts, p.StartDate+optPrefixed(p.EndDate, "~"))
				}
				if p.HotelBase != "" {
					subtitleParts = append(subtitleParts, "住: "+p.HotelBase)
				}
				if p.Budget != "" {
					subtitleParts = append(subtitleParts, "预算: "+p.Budget)
				}
				subtitle := strings.Join(subtitleParts, " · ")
				var media []model.DirectMedia
				var receipts []string
				if len(p.Days) > 0 {
					pngBytes, rs, rerr := rend.RenderItineraryWithStats(cmp.Or(p.Title, rec.Title), subtitle, p.Days, p.Checklist, p.Notes)
					if rerr != nil {
						return ToolResult{}, rerr
					}
					media = append(media, model.DirectMedia{Data: pngBytes, MimeType: "image/png", Filename: "itinerary.png", Caption: p.Title})
					receipts = append(receipts, fmt.Sprintf("itinerary.png (%d days, %d stops)", rs.Sections, rs.Items))
				}
				var stops []RouteMapStop
				for di, d := range p.Days {
					for si, it := range d.Items {
						if it.Lat != 0 || it.Lon != 0 {
							stops = append(stops, RouteMapStop{Day: di + 1, Order: si + 1, Name: it.Name, Lat: it.Lat, Lon: it.Lon, Area: cmp.Or(it.Area, d.Area)})
						}
					}
				}
				if len(stops) >= 2 {
					var hotel *RouteMapHotel
					minLat, maxLat := stops[0].Lat, stops[0].Lat
					minLon, maxLon := stops[0].Lon, stops[0].Lon
					for _, s := range stops[1:] {
						minLat, maxLat = min(minLat, s.Lat), max(maxLat, s.Lat)
						minLon, maxLon = min(minLon, s.Lon), max(maxLon, s.Lon)
					}
					if p.HotelBase != "" && (p.HotelLat != 0 || p.HotelLon != 0) {
						hotel = &RouteMapHotel{Name: p.HotelBase, Lat: p.HotelLat, Lon: p.HotelLon}
						minLat, maxLat = min(minLat, hotel.Lat), max(maxLat, hotel.Lat)
						minLon, maxLon = min(minLon, hotel.Lon), max(maxLon, hotel.Lon)
					}
					var bm *RouteBasemap
					if mapRoute != nil {
						bm = mapRoute.FetchRouteBasemap(ctx, minLat, minLon, maxLat, maxLon)
					}
					if mapPNG, mrs, merr := rend.RenderRouteMapWithBasemap(cmp.Or(p.Title, rec.Title)+" · 动线图", subtitle, stops, hotel, bm, "直线距离仅作空间聚簇参考，实际通勤时间以地图导航为准"); merr == nil {
						media = append(media, model.DirectMedia{Data: mapPNG, MimeType: "image/png", Filename: "route_map.png", Caption: p.Title + " 动线图"})
						receipts = append(receipts, fmt.Sprintf("route_map.png (%d pins)", mrs.Items))
					}
				}
				if len(media) == 0 {
					return ToolResult{}, errors.New("trip.render: draft has no days/items to render")
				}
				rep := ValidateTrip(ctx, p, holidays)
				outMsg := fmt.Sprintf("Rendered trip draft %q (v%d): %s. Keep your reply concise — images are queued for delivery.", rec.Slug, rec.Version, strings.Join(receipts, ", "))
				if len(rep.Issues) > 0 {
					outMsg += "\n" + FormatValidationReport(rep)
				}
				return ToolResult{
					TextForLLM:  outMsg,
					DirectMedia: media,
				}, nil

			case "export":
				rec, p, err := resolveActive()
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return ToolResult{}, errors.New("trip.export: no active trip draft found")
					}
					return ToolResult{}, err
				}
				if normAction(a.ExportFormat) == "ics" {
					return ToolResult{TextForLLM: formatTripICS(rec, p)}, nil
				}
				return ToolResult{TextForLLM: formatTripMarkdown(rec, p)}, nil

			case "pref_get":
				pref, err := st.GetMemberTravelPref(ctx, tc.ChannelID, tc.SenderID)
				if err != nil {
					return ToolResult{}, err
				}
				txt := store.FormatMemberTravelPref(pref)
				if txt == "" {
					txt = "(no travel preferences saved yet for you in this channel)"
				}
				return ToolResult{TextForLLM: txt}, nil

			case "pref_set":
				cur, err := st.GetMemberTravelPref(ctx, tc.ChannelID, tc.SenderID)
				if err != nil {
					return ToolResult{}, err
				}
				set := func(dst *string, v string) {
					if v = util.SanitizePromptControlTags(strings.TrimSpace(v)); v != "" {
						*dst = util.ClipRunes(v, 80)
					}
				}
				set(&cur.HomeCity, a.HomeCity)
				set(&cur.Loyalty, a.Loyalty)
				set(&cur.Companions, a.Companions)
				set(&cur.Pace, a.Pace)
				set(&cur.Dietary, a.Dietary)
				set(&cur.Interests, a.Interests)
				set(&cur.Visas, a.Visas)
				if err := st.UpsertMemberTravelPref(ctx, *cur); err != nil {
					return ToolResult{}, err
				}
				return sideEffectRes("Saved travel preferences: "+cmp.Or(store.FormatMemberTravelPref(cur), "(empty)"), "trip.pref_set", nil)

			case "note_add":
				city := util.SanitizePromptControlTags(strings.TrimSpace(a.City))
				poi := util.SanitizePromptControlTags(strings.TrimSpace(a.POIName))
				txt := util.SanitizePromptControlTags(strings.TrimSpace(a.NoteText))
				if city == "" || poi == "" || txt == "" {
					return ToolResult{}, errors.New("trip.note_add requires city, poi_name, and note_text")
				}
				initStatus := "pending"
				if tc.IsAdmin && !tc.TaintedByExternal {
					initStatus = "approved"
				}
				id, err := st.AddTravelPOINote(ctx, store.TravelPOINote{
					ChannelID: tc.ChannelID, City: city, POIName: poi, Kind: a.NoteKind,
					Note: txt, AuthorID: tc.SenderID, Status: initStatus,
				})
				if err != nil {
					return ToolResult{}, err
				}
				if initStatus == "approved" {
					return sideEffectRes(fmt.Sprintf("已核准写入本群经验库 #%d：%s · %s", id, city, poi), fmt.Sprintf("trip.note_add(%d,approved)", id), nil)
				}
				return sideEffectRes(fmt.Sprintf("已提交本群待审经验 #%d：%s · %s（管理员可用 note_review 核准后用于本群后续规划）", id, city, poi), fmt.Sprintf("trip.note_add(%d,pending)", id), nil)

			case "note_list":
				statusFilter := "approved"
				if tc.IsAdmin {
					statusFilter = "all"
				}
				notes, err := st.ListTravelPOINotes(ctx, tc.ChannelID, a.City, statusFilter, 20)
				if err != nil {
					return ToolResult{}, err
				}
				if len(notes) == 0 {
					return ToolResult{TextForLLM: "(no community POI notes recorded in this channel)"}, nil
				}
				var b strings.Builder
				for _, n := range notes {
					fmt.Fprintf(&b, "- #%d [%s|%s] %s·%s: %s\n", n.ID, n.Status, n.Kind, n.City, n.POIName, n.Note)
				}
				return ToolResult{TextForLLM: strings.TrimSpace(b.String())}, nil

			case "note_review":
				if !tc.IsAdmin {
					return ToolResult{}, errors.New("trip.note_review requires admin privileges")
				}
				if tc.TaintedByExternal {
					return ToolResult{}, errors.New("trip.note_review is blocked during turns containing external/untrusted data; ask an admin to confirm directly")
				}
				if a.NoteID <= 0 || a.Approve == nil {
					return ToolResult{}, errors.New("trip.note_review requires note_id and approve")
				}
				ok, err := st.ReviewTravelPOINote(ctx, tc.ChannelID, a.NoteID, *a.Approve)
				if err != nil {
					return ToolResult{}, err
				}
				return textf(condStr(ok, "Reviewed travel POI note #%d.", "Travel POI note #%d not found in this channel."), a.NoteID)

			default:
				return ToolResult{}, fmt.Errorf("trip: unsupported action %q", a.Action)
			}
		})}
}

// flexString accepts JSON strings, numbers, or booleans so minor LLM schema drift never aborts trip_json saves.
type flexString string

func (s *flexString) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" {
		*s = ""
		return nil
	}
	var str string
	if json.Unmarshal(data, &str) == nil {
		*s = flexString(str)
		return nil
	}
	var b bool
	if json.Unmarshal(data, &b) == nil {
		if b {
			*s = "true"
		} else {
			*s = "false"
		}
		return nil
	}
	var num json.Number
	if json.Unmarshal(data, &num) == nil {
		*s = flexString(num.String())
		return nil
	}
	return fmt.Errorf("cannot unmarshal %s into string", raw)
}

// flexBool accepts JSON booleans, numbers, or common string flags (including booking notes like "提前预约").
type flexBool bool

func (b *flexBool) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" {
		*b = false
		return nil
	}
	var v bool
	if json.Unmarshal(data, &v) == nil {
		*b = flexBool(v)
		return nil
	}
	var n float64
	if json.Unmarshal(data, &n) == nil {
		*b = flexBool(n != 0)
		return nil
	}
	var s string
	if json.Unmarshal(data, &s) == nil {
		low := strings.ToLower(strings.TrimSpace(s))
		switch low {
		case "", "false", "0", "no", "n", "none", "null", "否", "不需要", "不用", "无需", "免预约":
			*b = false
		default:
			*b = true
		}
		return nil
	}
	return fmt.Errorf("cannot unmarshal %s into bool", raw)
}

// flexFloat64 accepts JSON numbers or numeric strings.
type flexFloat64 float64

func (f *flexFloat64) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" {
		*f = 0
		return nil
	}
	var n float64
	if json.Unmarshal(data, &n) == nil {
		*f = flexFloat64(n)
		return nil
	}
	var s string
	if json.Unmarshal(data, &s) == nil {
		s = strings.TrimSpace(s)
		if s == "" {
			*f = 0
			return nil
		}
		var v float64
		if _, err := fmt.Sscanf(s, "%f", &v); err == nil {
			*f = flexFloat64(v)
			return nil
		}
	}
	return fmt.Errorf("cannot unmarshal %s into float64", raw)
}

// UnmarshalJSON tolerates LLM type drift (e.g. numeric pax/budget) when saving trip drafts.
func (p *TripPayload) UnmarshalJSON(data []byte) error {
	var raw struct {
		Title       flexString     `json:"title"`
		Destination flexString     `json:"destination,omitempty"`
		StartDate   flexString     `json:"start_date,omitempty"`
		EndDate     flexString     `json:"end_date,omitempty"`
		Pax         flexString     `json:"pax,omitempty"`
		Pace        flexString     `json:"pace,omitempty"`
		Budget      flexString     `json:"budget,omitempty"`
		HotelBase   flexString     `json:"hotel_base,omitempty"`
		HotelLat    flexFloat64    `json:"hotel_lat,omitempty"`
		HotelLon    flexFloat64    `json:"hotel_lon,omitempty"`
		Days        []ItineraryDay `json:"days,omitempty"`
		Checklist   []flexString   `json:"checklist,omitempty"`
		Notes       flexString     `json:"notes,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var ck []string
	if len(raw.Checklist) > 0 {
		ck = make([]string, len(raw.Checklist))
		for i, c := range raw.Checklist {
			ck[i] = string(c)
		}
	}
	*p = TripPayload{
		Title: string(raw.Title), Destination: string(raw.Destination),
		StartDate: string(raw.StartDate), EndDate: string(raw.EndDate),
		Pax: string(raw.Pax), Pace: string(raw.Pace), Budget: string(raw.Budget),
		HotelBase: string(raw.HotelBase), HotelLat: float64(raw.HotelLat), HotelLon: float64(raw.HotelLon),
		Days: raw.Days, Checklist: ck, Notes: string(raw.Notes),
	}
	return nil
}

// UnmarshalJSON tolerates LLM type drift (e.g. string book notes or bool verified) on itinerary items.
func (it *ItineraryItem) UnmarshalJSON(data []byte) error {
	var raw struct {
		Time     flexString  `json:"time,omitempty"`
		Name     flexString  `json:"name"`
		Desc     flexString  `json:"desc,omitempty"`
		Transit  flexString  `json:"transit,omitempty"`
		Cost     flexString  `json:"cost,omitempty"`
		Area     flexString  `json:"area,omitempty"`
		Tag      flexString  `json:"tag,omitempty"`
		Book     flexBool    `json:"book,omitempty"`
		RainAlt  flexString  `json:"rain_alt,omitempty"`
		Verified flexString  `json:"verified,omitempty"`
		Lat      flexFloat64 `json:"lat,omitempty"`
		Lon      flexFloat64 `json:"lon,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	ver := strings.TrimSpace(string(raw.Verified))
	switch strings.ToLower(ver) {
	case "true":
		ver = "official"
	case "false":
		ver = "unverified"
	}
	*it = ItineraryItem{
		Time: string(raw.Time), Name: string(raw.Name), Desc: string(raw.Desc),
		Transit: string(raw.Transit), Cost: string(raw.Cost), Area: string(raw.Area),
		Tag: string(raw.Tag), Book: bool(raw.Book), RainAlt: string(raw.RainAlt),
		Verified: ver, Lat: float64(raw.Lat), Lon: float64(raw.Lon),
	}
	return nil
}

// UnmarshalJSON tolerates LLM type drift on day-level metadata (e.g. numeric budget).
func (d *ItineraryDay) UnmarshalJSON(data []byte) error {
	var raw struct {
		Label   flexString      `json:"label"`
		Area    flexString      `json:"area,omitempty"`
		Weather flexString      `json:"weather,omitempty"`
		Budget  flexString      `json:"budget,omitempty"`
		Items   []ItineraryItem `json:"items"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*d = ItineraryDay{
		Label: string(raw.Label), Area: string(raw.Area),
		Weather: string(raw.Weather), Budget: string(raw.Budget), Items: raw.Items,
	}
	return nil
}

func applyTripPatchMap(p *TripPayload, patch map[string]json.RawMessage) {
	str := func(k string, dst *string) {
		if raw, ok := patch[k]; ok {
			var v flexString
			if json.Unmarshal(raw, &v) == nil {
				*dst = string(v)
			}
		}
	}
	flt := func(k string, dst *float64) {
		if raw, ok := patch[k]; ok {
			var v flexFloat64
			if json.Unmarshal(raw, &v) == nil {
				*dst = float64(v)
			}
		}
	}
	str("title", &p.Title)
	str("destination", &p.Destination)
	str("start_date", &p.StartDate)
	str("end_date", &p.EndDate)
	str("pax", &p.Pax)
	str("pace", &p.Pace)
	str("budget", &p.Budget)
	str("hotel_base", &p.HotelBase)
	str("notes", &p.Notes)
	flt("hotel_lat", &p.HotelLat)
	flt("hotel_lon", &p.HotelLon)
	if raw, ok := patch["days"]; ok {
		var days []ItineraryDay
		if json.Unmarshal(raw, &days) == nil {
			p.Days = days
		}
	}
	if raw, ok := patch["checklist"]; ok {
		var ck []flexString
		if json.Unmarshal(raw, &ck) == nil {
			out := make([]string, len(ck))
			for i, c := range ck {
				out[i] = string(c)
			}
			p.Checklist = out
		}
	}
}

func formatTripMarkdown(rec *store.TripDraftRecord, p *TripPayload) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s (slug=%s, v%d)\n", cmp.Or(p.Title, rec.Title), rec.Slug, rec.Version)
	meta := []string{}
	if p.Destination != "" {
		meta = append(meta, "目的地:"+p.Destination)
	}
	if p.StartDate != "" {
		meta = append(meta, "日期:"+p.StartDate+optPrefixed(p.EndDate, "~"))
	}
	if p.Pax != "" {
		meta = append(meta, "人数:"+p.Pax)
	}
	if p.Pace != "" {
		meta = append(meta, "节奏:"+p.Pace)
	}
	if p.Budget != "" {
		meta = append(meta, "预算:"+p.Budget)
	}
	if p.HotelBase != "" {
		meta = append(meta, "住宿:"+p.HotelBase)
	}
	if len(meta) > 0 {
		b.WriteString(strings.Join(meta, " | ") + "\n")
	}
	for di, d := range p.Days {
		fmt.Fprintf(&b, "\n[%s]", cmp.Or(d.Label, fmt.Sprintf("Day %d", di+1)))
		if d.Area != "" {
			b.WriteString(" " + d.Area)
		}
		if d.Weather != "" {
			b.WriteString(" | " + d.Weather)
		}
		if d.Budget != "" {
			b.WriteString(" | " + d.Budget)
		}
		b.WriteByte('\n')
		for _, it := range d.Items {
			line := "- "
			if it.Time != "" {
				line += it.Time + " "
			}
			line += it.Name
			if it.Book {
				line += " [需预约]"
			}
			if strings.EqualFold(strings.TrimSpace(it.Verified), "unverified") {
				line += " [待核验]"
			}
			if it.Cost != "" {
				line += " (" + it.Cost + ")"
			}
			if it.Desc != "" {
				line += ": " + it.Desc
			}
			if it.RainAlt != "" {
				line += " | 雨天备选:" + it.RainAlt
			}
			b.WriteString(line + "\n")
			if it.Transit != "" {
				b.WriteString("  → " + it.Transit + "\n")
			}
		}
	}
	if len(p.Checklist) > 0 {
		b.WriteString("\n[清单]\n")
		for _, ck := range p.Checklist {
			b.WriteString("- [ ] " + ck + "\n")
		}
	}
	if p.Notes != "" {
		b.WriteString("\n备注: " + p.Notes + "\n")
	}
	return strings.TrimSpace(b.String())
}

func escapeICSText(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, ";", `\;`)
	s = strings.ReplaceAll(s, ",", `\,`)
	s = strings.ReplaceAll(s, "\r\n", `\n`)
	return strings.ReplaceAll(s, "\n", `\n`)
}

func inferTripTimezone(dest string) string {
	switch InferCountryCode(dest) {
	case "JP":
		return "Asia/Tokyo"
	case "KR":
		return "Asia/Seoul"
	case "SG":
		return "Asia/Singapore"
	case "TH":
		return "Asia/Bangkok"
	case "MY":
		return "Asia/Kuala_Lumpur"
	case "VN":
		return "Asia/Ho_Chi_Minh"
	case "ID":
		return "Asia/Makassar"
	case "GB":
		return "Europe/London"
	case "PT":
		return "Europe/Lisbon"
	case "FR", "DE", "AT", "CH", "IT", "ES", "NL", "NO", "SE", "DK":
		return "Europe/Paris"
	case "FI", "GR":
		return "Europe/Helsinki"
	case "IS":
		return "Atlantic/Reykjavik"
	case "TR":
		return "Europe/Istanbul"
	case "AU":
		return "Australia/Sydney"
	case "NZ":
		return "Pacific/Auckland"
	case "US":
		return "America/New_York"
	case "CA":
		return "America/Toronto"
	default:
		return "Asia/Shanghai"
	}
}

func formatTripICS(rec *store.TripDraftRecord, p *TripPayload) string {
	var b strings.Builder
	tzid := inferTripTimezone(p.Destination + " " + p.Title)
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//fatfish//travel//ZH\r\nX-WR-TIMEZONE:" + tzid + "\r\n")
	baseDate, startErr := time.Parse("2006-01-02", strings.TrimSpace(p.StartDate))
	for di, d := range p.Days {
		if startErr != nil {
			continue
		}
		dayDate := baseDate.AddDate(0, 0, di)
		ds := dayDate.Format("20060102")
		for si, it := range d.Items {
			summary := escapeICSText(it.Name)
			descRaw := strings.TrimSpace(it.Desc + optPrefixed(it.Transit, " | 交通: ") + optPrefixed(it.Cost, " | 费用: ") + optPrefixed(it.RainAlt, " | 雨天备选: "))
			fmt.Fprintf(&b, "BEGIN:VEVENT\r\nUID:%s-d%d-s%d@fatfish\r\n", rec.Slug, di+1, si+1)
			if startMin, endMin, ok := parseTimeSlotMinutes(it.Time); ok {
				dtStart := fmt.Sprintf("%sT%02d%02d00", ds, startMin/60, startMin%60)
				dtEnd := fmt.Sprintf("%sT%02d%02d00", ds, endMin/60, endMin%60)
				fmt.Fprintf(&b, "DTSTART;TZID=%s:%s\r\nDTEND;TZID=%s:%s\r\n", tzid, dtStart, tzid, dtEnd)
			} else {
				fmt.Fprintf(&b, "DTSTART;VALUE=DATE:%s\r\n", ds)
			}
			fmt.Fprintf(&b, "SUMMARY:%s\r\n", summary)
			if loc := strings.TrimSpace(cmp.Or(it.Area, d.Area, p.Destination)); loc != "" {
				fmt.Fprintf(&b, "LOCATION:%s\r\n", escapeICSText(loc))
			}
			if it.Lat != 0 || it.Lon != 0 {
				fmt.Fprintf(&b, "GEO:%.5f;%.5f\r\n", it.Lat, it.Lon)
			}
			if descRaw != "" {
				fmt.Fprintf(&b, "DESCRIPTION:%s\r\n", escapeICSText(descRaw))
			}
			b.WriteString("END:VEVENT\r\n")
		}
	}
	b.WriteString("END:VCALENDAR\r\n")
	return b.String()
}

// ensureBookedChecklistItems appends missing book=true itinerary items to p.Checklist
// using the same matching keys as ValidateTrip so trip.save/patch avoid extra LLM fixup turns.
func ensureBookedChecklistItems(p *TripPayload) int {
	if p == nil {
		return 0
	}
	ckLower := strings.ToLower(strings.Join(p.Checklist, " "))
	added := 0
	for _, d := range p.Days {
		for _, it := range d.Items {
			if !it.Book {
				continue
			}
			name := strings.TrimSpace(it.Name)
			if name == "" {
				continue
			}
			lowName := strings.ToLower(name)
			shortKey := strings.ToLower(util.ClipRunes(name, 4))
			if ckLower != "" && (strings.Contains(ckLower, lowName) || (shortKey != "" && strings.Contains(ckLower, shortKey))) {
				continue
			}
			entry := "提前预约：" + name
			p.Checklist = append(p.Checklist, entry)
			ckLower += " " + strings.ToLower(entry)
			added++
		}
	}
	return added
}
