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

// TripArgs defines the flat, $ref-free parameters for persistent multi-turn trip drafts and member travel prefs.
type TripArgs struct {
	Action       string `json:"action" jsonschema:"required,enum=save,enum=patch,enum=list,enum=view,enum=delete,enum=render,enum=export,enum=pref_get,enum=pref_set"`
	Slug         string `json:"slug,omitempty" jsonschema_description:"Short trip ID e.g. kyoto-oct (defaults to latest active draft)"`
	TripJSON     string `json:"trip_json,omitempty" jsonschema_description:"JSON for save/patch: {title,destination,start_date,end_date,pax,pace,budget,hotel_base,hotel_lat,hotel_lon,days:[{label,area,weather,budget,items:[{time,name,desc,transit,cost,tag,book,rain_alt,lat,lon}]}],checklist:[],notes}"`
	DayIndex     int    `json:"day_index,omitempty" jsonschema_description:"1-based day index to replace/insert on patch"`
	DayJSON      string `json:"day_json,omitempty" jsonschema_description:"Single day JSON object for patch with day_index"`
	ChecklistAdd string `json:"checklist_add,omitempty" jsonschema_description:"Checklist/booking item to append on patch"`
	ExportFormat string `json:"export_format,omitempty" jsonschema:"enum=markdown,enum=ics" jsonschema_description:"Format for export (default markdown)"`
	HomeCity     string `json:"home_city,omitempty" jsonschema_description:"pref_set: usual departure city/airport"`
	Loyalty      string `json:"loyalty,omitempty" jsonschema_description:"pref_set: hotel/airline statuses e.g. Hyatt Globalist"`
	Companions   string `json:"companions,omitempty" jsonschema_description:"pref_set: typical companions e.g. solo/couple/parents/kids"`
	Pace         string `json:"pace,omitempty" jsonschema_description:"pref_set: relaxed|normal|commando"`
	Dietary      string `json:"dietary,omitempty" jsonschema_description:"pref_set: food preferences/restrictions"`
	Interests    string `json:"interests,omitempty" jsonschema_description:"pref_set: e.g. museum,coffee,hiking,onsen"`
	Visas        string `json:"visas,omitempty" jsonschema_description:"pref_set: held visas e.g. Japan 5y"`
}

// TripTool manages channel-isolated collaborative trip drafts (save/patch/render/export) and non-sensitive travel preferences.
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
	return &TripTool{newDynTool("trip",
		"Manage channel-scoped multi-turn trip drafts (save/patch/list/view/delete/render itinerary+map PNG/export markdown or .ics) and member travel preferences (pref_get/pref_set).",
		func(a TripArgs) bool {
			switch normAction(a.Action) {
			case "list", "view", "render", "export", "pref_get":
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
				return sideEffectRes(fmt.Sprintf("Saved trip draft %q (slug=%s, v%d, %d days).", p.Title, slug, ver, len(p.Days)), fmt.Sprintf("trip.save(%s@v%d)", slug, ver), nil)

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
				raw, _ := json.Marshal(p)
				ver, err := st.SaveTripDraft(ctx, store.TripDraftRecord{
					ChannelID: tc.ChannelID, Slug: rec.Slug, Title: util.ClipRunes(cmp.Or(p.Title, rec.Title), 64),
					Destination: util.ClipRunes(cmp.Or(p.Destination, rec.Destination), 40), StartDate: p.StartDate,
					EndDate: p.EndDate, PayloadJSON: string(raw), UpdatedBy: tc.SenderID,
				}, 10)
				if err != nil {
					return ToolResult{}, err
				}
				return sideEffectRes(fmt.Sprintf("Updated trip draft %q (slug=%s, v%d, %d days).", p.Title, rec.Slug, ver, len(p.Days)), fmt.Sprintf("trip.patch(%s@v%d)", rec.Slug, ver), nil)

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
					if p.HotelBase != "" && (p.HotelLat != 0 || p.HotelLon != 0) {
						hotel = &RouteMapHotel{Name: p.HotelBase, Lat: p.HotelLat, Lon: p.HotelLon}
					}
					if mapPNG, mrs, merr := rend.RenderRouteMapWithStats(cmp.Or(p.Title, rec.Title)+" · 动线图", subtitle, stops, hotel, "直线距离仅作空间聚簇参考，实际通勤时间以地图导航为准"); merr == nil {
						media = append(media, model.DirectMedia{Data: mapPNG, MimeType: "image/png", Filename: "route_map.png", Caption: p.Title + " 动线图"})
						receipts = append(receipts, fmt.Sprintf("route_map.png (%d pins)", mrs.Items))
					}
				}
				if len(media) == 0 {
					return ToolResult{}, errors.New("trip.render: draft has no days/items to render")
				}
				return ToolResult{
					TextForLLM:  fmt.Sprintf("Rendered trip draft %q (v%d): %s. Keep your reply concise — images are queued for delivery.", rec.Slug, rec.Version, strings.Join(receipts, ", ")),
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
					if v = strings.TrimSpace(v); v != "" {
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

			default:
				return ToolResult{}, fmt.Errorf("trip: unsupported action %q", a.Action)
			}
		})}
}

func applyTripPatchMap(p *TripPayload, patch map[string]json.RawMessage) {
	str := func(k string, dst *string) {
		if raw, ok := patch[k]; ok {
			var v string
			if json.Unmarshal(raw, &v) == nil {
				*dst = v
			}
		}
	}
	flt := func(k string, dst *float64) {
		if raw, ok := patch[k]; ok {
			var v float64
			if json.Unmarshal(raw, &v) == nil {
				*dst = v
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
		var ck []string
		if json.Unmarshal(raw, &ck) == nil {
			p.Checklist = ck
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

func formatTripICS(rec *store.TripDraftRecord, p *TripPayload) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//fatfish//travel//ZH\r\n")
	baseDate, startErr := time.Parse("2006-01-02", strings.TrimSpace(p.StartDate))
	for di, d := range p.Days {
		if startErr != nil {
			continue
		}
		dayDate := baseDate.AddDate(0, 0, di)
		ds := dayDate.Format("20060102")
		for si, it := range d.Items {
			summary := strings.ReplaceAll(it.Name, "\n", " ")
			desc := strings.ReplaceAll(strings.TrimSpace(it.Desc+optPrefixed(it.Transit, " | 交通: ")+optPrefixed(it.RainAlt, " | 雨天备选: ")), "\n", "\\n")
			fmt.Fprintf(&b, "BEGIN:VEVENT\r\nUID:%s-d%d-s%d@fatfish\r\nDTSTART;VALUE=DATE:%s\r\nSUMMARY:%s\r\n", rec.Slug, di+1, si+1, ds, summary)
			if desc != "" {
				fmt.Fprintf(&b, "DESCRIPTION:%s\r\n", desc)
			}
			b.WriteString("END:VEVENT\r\n")
		}
	}
	b.WriteString("END:VCALENDAR\r\n")
	return b.String()
}
