package travel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

const maxPhotosPerCityStay = 3

// CachedStayPhotoMeta returns the latest cached travel photo metadata for the active stay without reading blob bytes.
func (s *Service) CachedStayPhotoMeta(ctx context.Context, st *model.TravelState) *model.TravelPhoto {
	if s == nil || s.store == nil {
		return nil
	}
	if st == nil {
		var err error
		st, err = s.store.GetTravelState(ctx)
		if err != nil || st == nil {
			return nil
		}
	}
	if st.CurrentCityID == "" {
		return nil
	}
	since := st.ArrivedAt.Add(-5 * time.Minute)
	if st.Status == "in_transit" && !st.DepartAt.IsZero() {
		since = st.DepartAt.Add(-5 * time.Minute)
	}
	p, err := s.store.LatestTravelPhoto(ctx, st.CurrentCityID, since)
	if err != nil || p == nil || p.SHA256 == "" {
		return nil
	}
	return p
}

// CachedStayPhotoBytes returns the latest cached travel snapshot for the active city stay without generating a new image.
func (s *Service) CachedStayPhotoBytes(ctx context.Context) ([]byte, string, *model.TravelPhoto) {
	return s.CachedStayPhotoBytesForState(ctx, nil)
}

// CachedStayPhotoBytesForState returns the latest cached travel snapshot reusing an already-loaded TravelState when provided.
func (s *Service) CachedStayPhotoBytesForState(ctx context.Context, st *model.TravelState) ([]byte, string, *model.TravelPhoto) {
	if s == nil || s.store == nil || s.store.Blobs() == nil {
		return nil, "", nil
	}
	p := s.CachedStayPhotoMeta(ctx, st)
	if p == nil {
		return nil, "", nil
	}
	raw, mime, err := s.store.Blobs().ReadMediaBytes(p.SHA256, p.MimeType)
	if err != nil || len(raw) == 0 {
		return nil, "", nil
	}
	return raw, cmp.Or(mime, p.MimeType, "image/jpeg"), p
}

// TakeOrGetPhoto returns a realistic, weather/time-grounded candid travel photo for the current location or transit leg.
// Photos are cached per (city stay, scene_key) in SQLite + BlobStore (capped at 3 per city stay) for consistency and cost control.
func (s *Service) TakeOrGetPhoto(ctx context.Context, sceneHint string) (data []byte, mimeType, caption string, fromCache bool, err error) {
	if !s.Enabled() {
		return nil, "", "", false, errors.New("travel: world travel mode is disabled")
	}
	s.photoMu.Lock()
	defer s.photoMu.Unlock()

	now := time.Now()
	st, cur, err := s.currentStateCity(ctx, now)
	if err != nil {
		return nil, "", "", false, err
	}
	curLoc := loadCityLocation(cur.Timezone)
	localNow := now.In(curLoc)
	stay := parseStayProfile(st.StayJSON)
	hint := strings.TrimSpace(sceneHint)

	staySince := st.ArrivedAt.Add(-5 * time.Minute)
	if st.Status == "in_transit" && !st.DepartAt.IsZero() {
		staySince = st.DepartAt.Add(-5 * time.Minute)
	}
	existing, _ := s.store.ListTravelPhotosByCity(ctx, cur.ID, staySince, 8)
	sceneKey, preferDayArchive := classifyPhotoScene(st, localNow, hint)

	loadCached := func(p model.TravelPhoto, suffix string) ([]byte, string, string, bool) {
		if s.store == nil || s.store.Blobs() == nil || p.SHA256 == "" {
			return nil, "", "", false
		}
		raw, mime, rerr := s.store.Blobs().ReadMediaBytes(p.SHA256, p.MimeType)
		if rerr != nil || len(raw) == 0 {
			return nil, "", "", false
		}
		capStr := cmp.Or(p.Caption, cur.NameZH+"随手拍")
		if suffix != "" {
			capStr += suffix
		}
		return raw, cmp.Or(mime, p.MimeType, "image/jpeg"), capStr, true
	}

	// 1. Late sleeping hours: prefer returning an earlier daytime archive snapshot instead of faking bright sunlight at 3 AM.
	if preferDayArchive {
		for _, p := range existing {
			if p.SceneKey == "day_street" || p.SceneKey == "sunset_view" || p.SceneKey == "food" {
				if raw, mime, capStr, ok := loadCached(p, "（现在当地深夜外面黑漆漆的，翻了张白天拍的存图）"); ok {
					return raw, mime, capStr, true, nil
				}
			}
		}
	}
	// 2. Exact scene cache hit within the current stay.
	for _, p := range existing {
		if p.SceneKey == sceneKey {
			if raw, mime, capStr, ok := loadCached(p, ""); ok {
				return raw, mime, capStr, true, nil
			}
		}
	}
	// 3. Enforce per-stay generation cap so repeated photo asks reuse the city's micro-album.
	if len(existing) >= maxPhotosPerCityStay {
		for _, p := range existing {
			if raw, mime, capStr, ok := loadCached(p, "（翻了张这次刚拍的相册存图）"); ok {
				return raw, mime, capStr, true, nil
			}
		}
	}

	if s.hub == nil || !s.hub.HasImageGen() {
		return nil, "", "", false, errors.New("travel: image generation model is not configured for travel photos")
	}

	var recentNote string
	if entries, jerr := s.store.ListTravelJournal(ctx, 1); jerr == nil && len(entries) > 0 && entries[0].CityID == cur.ID {
		recentNote = entries[0].Content
	}
	prompt, capStr := buildTravelPhotoPrompt(st, cur, stay, localNow, sceneKey, hint, recentNote)
	genCtx, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	res, err := s.hub.GenerateImage(genCtx, prompt, nil, "4:3")
	if err != nil {
		return nil, "", "", false, fmt.Errorf("travel: generate photo: %w", err)
	}
	if len(res.Data) == 0 {
		return nil, "", "", false, errors.New("travel: image generation returned empty bytes")
	}

	outBytes, outMime := res.Data, cmp.Or(res.MimeType, "image/jpeg")
	if s.store != nil && s.store.Blobs() != nil {
		if blob, berr := s.store.Blobs().PutImage(res.Data); berr == nil {
			if stored, smime, rerr := s.store.Blobs().ReadMediaBytes(blob.SHA256, blob.MimeType); rerr == nil && len(stored) > 0 {
				outBytes, outMime = stored, cmp.Or(smime, blob.MimeType)
			}
			_ = s.store.AddTravelPhoto(ctx, &model.TravelPhoto{
				CityID: cur.ID, CityName: cur.NameZH, SceneKey: sceneKey, Caption: capStr,
				Prompt: util.ClipRunes(prompt, 400), SHA256: blob.SHA256, MimeType: blob.MimeType,
				LocalHour: localNow.Hour(), Weather: st.WeatherSummary, CreatedAt: now,
			})
		}
	}
	return outBytes, outMime, capStr, false, nil
}

func classifyPhotoScene(st *model.TravelState, localNow time.Time, hint string) (sceneKey string, preferDayArchive bool) {
	if st != nil && st.Status == "in_transit" {
		return "transit_window", false
	}
	low := strings.ToLower(hint)
	switch {
	case util.ContainsAny(low, "吃", "喝", "美食", "咖啡", "茶", "饭", "面", "酒", "小吃", "早餐", "夜宵", "甜品", "菜", "店", "food", "coffee"):
		return "food", false
	case util.ContainsAny(low, "夜", "晚", "灯", "night"):
		return "night_street", false
	case util.ContainsAny(low, "日落", "晚霞", "黄昏", "夕阳", "sunset"):
		return "sunset_view", false
	}
	h := localNow.Hour()
	if h >= 1 && h < 6 {
		return "night_street", true
	}
	if st != nil && st.SunsetLocal != "" {
		if ssMin, ok := parseClockMinutes(st.SunsetLocal); ok {
			nowMin := h*60 + localNow.Minute()
			if nowMin >= ssMin-45 && nowMin <= ssMin+25 {
				return "sunset_view", false
			}
		}
	}
	if h >= 19 || h < 7 {
		return "night_street", false
	}
	return "day_street", false
}

func buildTravelPhotoPrompt(st *model.TravelState, cur model.TravelCity, stay *TravelStayProfile, localNow time.Time, sceneKey, hint, recentNote string) (prompt, caption string) {
	lighting := "natural soft daylight"
	switch {
	case sceneKey == "sunset_view":
		lighting = "warm golden hour sunset light, long shadows, glowing horizon"
	case sceneKey == "night_street":
		lighting = "authentic ambient night lighting, warm streetlamps and shop windows, subtle smartphone night-mode grain"
	case localNow.Hour() < 10:
		lighting = "crisp quiet morning daylight, soft low-angle sun"
	case localNow.Hour() >= 16:
		lighting = "late afternoon slanted sunlight"
	}

	weatherEN := "mild weather"
	if st != nil {
		switch {
		case IsSnowyWeatherCode(st.WeatherCode):
			weatherEN = "light snowfall, cold winter air, snow dusting ledges and damp pavement"
		case IsRainyWeatherCode(st.WeatherCode):
			weatherEN = "overcast rainy weather, wet reflective pavement, people with umbrellas"
		case st.WeatherCode == 45 || st.WeatherCode == 48:
			weatherEN = "misty foggy atmosphere, muted distant buildings"
		case st.WeatherCode == 3:
			weatherEN = "flat overcast grey sky"
		case st.WeatherCode == 0 || st.WeatherCode == 1:
			weatherEN = "clear sky"
		default:
			weatherEN = "partly cloudy sky"
		}
		if st.WeatherTempC <= 4 {
			weatherEN += ", visibly chilly winter season (passersby in coats)"
		} else if st.WeatherTempC >= 30 {
			weatherEN += ", bright hot summer atmosphere"
		}
	}

	styleTail := "Style: authentic candid first-person smartphone snapshot taken by a solo traveler, slightly imperfect handheld framing, realistic everyday textures and local street signs, natural unedited phone camera color science, NO studio lighting, NO HDR oversaturation, NO cinematic movie-poster look, NO text watermark, NO anime or cartoon characters, NO posed selfie."

	if sceneKey == "transit_window" && st != nil {
		nc, _ := CityByID(st.NextCityID)
		phase := TransitSubPhase(st, time.Now())
		switch {
		case phase == "layover" && st.TransitLayoverCityID != "":
			hub, _ := CityByID(st.TransitLayoverCityID)
			prompt = fmt.Sprintf("First-person candid smartphone photo inside %s (%s) international airport departure terminal waiting near a boarding gate window, airplanes parked on tarmac outside, travel coffee cup on armrest, %s. %s",
				hub.Name, hub.Country, lighting, styleTail)
			return prompt, fmt.Sprintf("%s转机候机楼随手拍", hub.NameZH)
		case st.TransportMode == "train":
			prompt = fmt.Sprintf("First-person candid smartphone photo looking out a clean regional/high-speed train window traveling from %s to %s, subtle window reflection, passing local countryside and utility poles in %s, %s. %s",
				cur.Name, cmp.Or(nc.Name, cur.Name), weatherEN, lighting, styleTail)
			return prompt, fmt.Sprintf("开往%s的火车窗外随手拍", cmp.Or(nc.NameZH, "下一站"))
		case st.TransportMode == "ferry":
			prompt = fmt.Sprintf("First-person candid smartphone photo from an open ferry boat deck crossing the sea between %s and %s, railings and wake on the water, %s, %s. %s",
				cur.Name, cmp.Or(nc.Name, cur.Name), weatherEN, lighting, styleTail)
			return prompt, fmt.Sprintf("前往%s的渡轮甲板随手拍", cmp.Or(nc.NameZH, "下一站"))
		default:
			prompt = fmt.Sprintf("First-person candid smartphone photo through an airplane cabin window showing the wingtip over clouds during flight from %s to %s, %s, slight cabin glass scratches. %s",
				cur.Name, cmp.Or(nc.Name, cur.Name), lighting, styleTail)
			return prompt, fmt.Sprintf("飞往%s的舷窗随手拍", cmp.Or(nc.NameZH, "下一站"))
		}
	}

	locDesc := fmt.Sprintf("%s, %s", cur.Name, cur.Country)
	areaZH := cur.NameZH
	if stay != nil && stay.BaseArea != "" {
		areaZH = stay.BaseArea
	}
	spotHint := ""
	if stay != nil && len(stay.Spots) > 0 {
		spotHint = strings.Join(stay.Spots[:min(len(stay.Spots), 3)], ", ")
	}
	seasonCue := LocalSeasonZH(cur.Lat, localNow.Month())
	calCue := LocalCalendarCue(cur, localNow)

	hint = util.ClipSingleLine(util.SanitizePromptControlTags(hint), 60)
	var subject, capZH string
	switch sceneKey {
	case "food":
		extraFood := cmp.Or(hint, spotHint, strings.Join(cur.Tags, ", "))
		subject = fmt.Sprintf("Casual tabletop smartphone snapshot of authentic local street food or cafe drink in %s (%s), sitting at a small worn local cafe/eatery table, real local tableware, natural background blur of the neighborhood", locDesc, extraFood)
		capZH = fmt.Sprintf("%s本地吃喝随手拍（%s）", cur.NameZH, emptyOr(st.WeatherSummary, periodZH(localNow.Hour())))
	case "night_street":
		subject = fmt.Sprintf("Quiet local evening/night street corner view in %s near %s (context: %s), atmospheric local architecture, warm glowing shop windows and streetlamps, realistic everyday details", locDesc, areaZH, cmp.Or(hint, spotHint, cur.Vibe))
		capZH = fmt.Sprintf("%s%s街角随手拍（%s）", cur.NameZH, periodZH(localNow.Hour()), emptyOr(st.WeatherSummary, "夜色"))
	case "sunset_view":
		subject = fmt.Sprintf("Scenic candid evening street or rooftop/waterfront view in %s near %s (landmarks/neighborhood feel: %s) right around sunset", locDesc, areaZH, cmp.Or(hint, spotHint, cur.Vibe))
		capZH = fmt.Sprintf("%s日落时分随手拍（%s）", cur.NameZH, emptyOr(st.WeatherSummary, "黄昏"))
	default:
		subject = fmt.Sprintf("Everyday candid street-level view while strolling through %s near %s (local flavor: %s)", locDesc, areaZH, cmp.Or(hint, spotHint, cur.Vibe))
		capZH = fmt.Sprintf("%s%s街头随手拍（%s）", cur.NameZH, periodZH(localNow.Hour()), emptyOr(st.WeatherSummary, "日常"))
	}

	var extraParts []string
	extraParts = append(extraParts, "Season: "+seasonCue, "Weather: "+weatherEN, "Lighting: "+lighting)
	if calCue != "" {
		extraParts = append(extraParts, "Local calendar detail: "+calCue)
	}
	if stay != nil && stay.LocalBuzz != "" {
		extraParts = append(extraParts, "Current local scene context: "+util.ClipSingleLine(util.SanitizePromptControlTags(stay.LocalBuzz), 60))
	}
	if hint != "" {
		extraParts = append(extraParts, "Requested focus: "+util.ClipRunes(hint, 40))
	} else if recentNote != "" {
		extraParts = append(extraParts, "Subtle mood cue (do not render as text): "+util.ClipRunes(recentNote, 50))
	}

	prompt = subject + ". " + strings.Join(extraParts, ". ") + ". " + styleTail
	return prompt, capZH
}
