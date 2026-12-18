package travel

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

// CityGuideLookup abstracts optional local reference knowledge base lookups (e.g. kb.db) for city grounding.
type CityGuideLookup interface {
	LookupCityGuides(ctx context.Context, city model.TravelCity) []string
}

// TravelStayProfile persists a coherent per-city stay arc ("一城一档") in travel_state.stay_json.
type TravelStayProfile struct {
	CityID      string   `json:"city_id"`
	BaseArea    string   `json:"base_area,omitempty"`
	LocalFX     string   `json:"local_fx,omitempty"`
	LocalBuzz   string   `json:"local_buzz,omitempty"`
	StayDays    int      `json:"stay_days,omitempty"`
	DayPlans    []string `json:"day_plans,omitempty"`
	Spots       []string `json:"spots,omitempty"`
	CarryStatus string   `json:"carry_status,omitempty"`
}

// TripArc tracks macro-regional multi-stop continuity so routing forms coherent continental arcs.
type TripArc struct {
	ActiveRegion      string `json:"active_region,omitempty"`
	RemainingInRegion int    `json:"remaining_in_region,omitempty"`
	LastRegion        string `json:"last_region,omitempty"`
}

type (
	fxRateCache struct {
		rates     map[string]float64
		expiresAt time.Time
	}
	auroraCache struct {
		kp        float64
		expiresAt time.Time
	}
)

var (
	diaryStateTagRe = regexp.MustCompile(`\[\[(?:state|状态)\s*[:：]\s*([^\]]+)\]\]`)
	diaryItemTagRe  = regexp.MustCompile(`\[\[(?:item|行囊|物品)\s*[:：]\s*([^\]]+)\]\]`)
)

func parseStayProfile(raw string) *TravelStayProfile {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var p TravelStayProfile
	if err := json.Unmarshal([]byte(raw), &p); err != nil || p.CityID == "" {
		return nil
	}
	return &p
}

func encodeStayProfile(p *TravelStayProfile) string {
	if p == nil || p.CityID == "" {
		return ""
	}
	b, err := json.Marshal(p)
	if err != nil {
		return ""
	}
	return string(b)
}

func (p *TravelStayProfile) dayPlanFor(stayDay int) string {
	if p == nil || len(p.DayPlans) == 0 {
		return ""
	}
	idx := max(stayDay-1, 0)
	if idx >= len(p.DayPlans) {
		idx = len(p.DayPlans) - 1
	}
	return strings.TrimSpace(p.DayPlans[idx])
}

func (s *Service) lookupLocalFX(ctx context.Context, currency string) string {
	cur := strings.ToUpper(strings.TrimSpace(currency))
	if cur == "" || cur == "CNY" {
		return ""
	}
	now := time.Now()
	s.mu.RLock()
	cached := s.fxCache
	fxURL := s.fxURL
	cli := s.httpCli.Get()
	s.mu.RUnlock()

	if cached != nil && now.Before(cached.expiresAt) {
		if r := cached.rates[cur]; r > 0 {
			return formatFXHint(cur, r)
		}
		return ""
	}
	if cli == nil || fxURL == "disabled" {
		return ""
	}
	cacheNeg := func() {
		s.mu.Lock()
		if s.fxCache == nil || !now.Before(s.fxCache.expiresAt) {
			s.fxCache = &fxRateCache{expiresAt: now.Add(15 * time.Minute)}
		}
		s.mu.Unlock()
	}
	u := cmp.Or(strings.TrimSpace(fxURL), "https://open.er-api.com/v6/latest/CNY")
	fCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, _, code, err := netutil.FetchLimited(fCtx, cli, u, 128<<10, travelWeatherHeaders)
	if err != nil || code != http.StatusOK || !gjson.ValidBytes(raw) {
		cacheNeg()
		return ""
	}
	ratesObj := gjson.GetBytes(raw, "rates")
	if !ratesObj.IsObject() {
		cacheNeg()
		return ""
	}
	rates := make(map[string]float64, 160)
	ratesObj.ForEach(func(k, v gjson.Result) bool {
		if f := v.Float(); f > 0 {
			rates[strings.ToUpper(k.String())] = f
		}
		return true
	})
	if len(rates) == 0 {
		cacheNeg()
		return ""
	}
	s.mu.Lock()
	s.fxCache = &fxRateCache{rates: rates, expiresAt: now.Add(12 * time.Hour)}
	s.mu.Unlock()
	if r := rates[cur]; r > 0 {
		return formatFXHint(cur, r)
	}
	return ""
}

func formatFXHint(cur string, perCNY float64) string {
	switch {
	case perCNY <= 0:
		return ""
	case perCNY < 1:
		return fmt.Sprintf("1%s≈%.2f人民币", cur, 1/perCNY)
	case perCNY < 10:
		return fmt.Sprintf("1人民币≈%.2f%s", perCNY, cur)
	case perCNY < 100:
		return fmt.Sprintf("100%s≈%.1f人民币", cur, 100/perCNY)
	case perCNY < 1000:
		return fmt.Sprintf("1000%s≈%.1f人民币", cur, 1000/perCNY)
	default:
		return fmt.Sprintf("10000%s≈%.1f人民币", cur, 10000/perCNY)
	}
}

const stayPlanSystemPrompt = `你在为一位正在独自旅居摸鱼的角色建立本城微型生活档案（只输出一个合法 JSON 对象，不加任何解释或代码块）。
字段要求：
- base_area: 8~18字，具体的落脚片区与住处氛围（如“上野站北口老派小商旅”“阿尔法玛老城坡上小公寓”），不要编造具体酒店品牌名。
- spots: 3~5个真实存在的街区、路线、市场、地标或当地吃喝词（短词，优先参考提供的本地资料）。
- day_plans: 长度为停留天数的字符串数组，每天1句10~22字的松散想法（落地休整→逛某片区→雨天/慢逛备选→临走收尾），像真人随性安排，绝不写攻略腔。
- carry_status: 1句8~18字的刚落地随身小状态（如“刚办好本地交通卡，行李先扔房间里”）。
必须全部使用纯简体中文，绝不夹杂英文普通词汇。`

// ensureStayProfile lazily initializes or returns the active Stay Arc for city.
func (s *Service) ensureStayProfile(ctx context.Context, st *model.TravelState, city model.TravelCity, now time.Time) *TravelStayProfile {
	if st == nil || city.ID == "" {
		return nil
	}
	if existing := parseStayProfile(st.StayJSON); existing != nil && existing.CityID == city.ID {
		return existing
	}
	cfg, _, _, _, _, _ := s.snapshotConfig()
	stayDays := 3
	if !st.DepartAt.IsZero() && !st.ArrivedAt.IsZero() {
		stayDays = min(max(int(st.DepartAt.Sub(st.ArrivedAt).Hours()/24+0.5), 1), 10)
	}
	if strings.EqualFold(strings.TrimSpace(cfg.HomeCity), strings.TrimSpace(city.ID)) {
		prof := &TravelStayProfile{
			CityID:      city.ID,
			LocalFX:     s.lookupLocalFX(ctx, city.Currency),
			StayDays:    stayDays,
			Spots:       slices.Clone(city.Tags),
			BaseArea:    city.NameZH + "常驻住处",
			DayPlans:    []string{"回常驻地躺平洗衣服补觉", "在熟悉片区喝茶逛街吃口顺口的", "慢悠悠休整顺便想想下一站"},
			CarryStatus: "回到常驻窝里休整，箱子摊在地上还没全收",
		}
		st.StayJSON = encodeStayProfile(prof)
		return prof
	}

	s.mu.RLock()
	guides := s.guideLookup
	s.mu.RUnlock()
	curLoc := loadCityLocation(city.Timezone)
	localNow := now.In(curLoc)

	var (
		fx            string
		guideSnippets []string
		buzz          string
		wg            sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		fx = s.lookupLocalFX(ctx, city.Currency)
	}()
	if guides != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			guideSnippets = guides.LookupCityGuides(ctx, city)
		}()
	}
	if s.hub != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buzz = s.lookupCityBuzz(ctx, city, localNow)
		}()
	}
	wg.Wait()

	prof := &TravelStayProfile{
		CityID:    city.ID,
		LocalFX:   fx,
		LocalBuzz: buzz,
		StayDays:  stayDays,
		Spots:     slices.Clone(city.Tags),
	}
	if s.hub != nil {
		role := cmp.Or(strings.TrimSpace(cfg.JournalModel), "primary")
		var ub strings.Builder
		fmt.Fprintf(&ub, "城市：%s·%s\n月份与季节：%d月（%s）\n停留天数：%d天\n当前天气：%s\n城市标签：%s\n基础印象：%s\n",
			city.CountryZH, city.NameZH, localNow.Month(), LocalSeasonZH(city.Lat, localNow.Month()),
			stayDays, emptyOr(st.WeatherSummary, "未知"), strings.Join(city.Tags, "、"), city.Vibe)
		if fx != "" {
			ub.WriteString("参考汇率：" + fx + "\n")
		}
		if costCue := CostTierHintZH(city.CostTier); costCue != "" {
			ub.WriteString("消费体感：" + costCue + "\n")
		}
		if calCue := LocalCalendarCue(city, localNow); calCue != "" {
			ub.WriteString("当下节律/节庆：" + calCue + "\n")
		}
		if prof.LocalBuzz != "" {
			ub.WriteString("近期当地实事（可自然融入行程）：" + prof.LocalBuzz + "\n")
		}
		if len(guideSnippets) > 0 {
			ub.WriteString("本地参考资料（从中挑真实片区/地名/吃喝，勿照搬长句）：\n")
			for _, g := range guideSnippets {
				ub.WriteString("- " + util.ClipRunes(strings.TrimSpace(g), 220) + "\n")
			}
		}
		ub.WriteString("请输出紧凑 JSON：")
		temp := 0.65
		callCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		if resp, err := s.hub.Chat(callCtx, role, infer.ChatRequest{
			Messages:    []infer.ChatMessage{{Role: "system", Content: stayPlanSystemPrompt}, {Role: "user", Content: ub.String()}},
			Temperature: &temp, MaxTokens: 512,
		}); err == nil && resp != nil {
			if parsed := parseStayJSONLoose(resp.Content); parsed != nil {
				if v := strings.TrimSpace(parsed.BaseArea); v != "" {
					prof.BaseArea = util.ClipRunes(v, 28)
				}
				if len(parsed.Spots) > 0 {
					prof.Spots = clipList(parsed.Spots, 5, 16)
				}
				if len(parsed.DayPlans) > 0 {
					prof.DayPlans = clipList(parsed.DayPlans, 7, 30)
				}
				if v := strings.TrimSpace(parsed.CarryStatus); v != "" {
					prof.CarryStatus = util.ClipRunes(v, 28)
					st.CarryStatusTTL = 3
				}
			}
		}
	}
	if prof.BaseArea == "" {
		prof.BaseArea = city.NameZH + "市区地铁沿线小旅馆"
	}
	if len(prof.DayPlans) == 0 {
		prof.DayPlans = []string{"刚落地先在周边熟熟路觅食", "顺着老城区和街巷随便溜达", "找家咖啡馆或小店慢逛消磨时间"}
	}
	if prof.CarryStatus == "" && absInt(jetLagDeltaHours(st, city, now)) >= 5 {
		prof.CarryStatus = "刚跨大时区，有点犯困在缓劲"
		st.CarryStatusTTL = 3
	}
	st.StayJSON = encodeStayProfile(prof)
	return prof
}

// lookupCityBuzz runs a single lightweight Google Search grounding query upon arriving at a new city
// to pick up real current local events, seasonal markets, exhibitions, or transit disruptions.
func (s *Service) lookupCityBuzz(ctx context.Context, city model.TravelCity, localNow time.Time) string {
	s.mu.RLock()
	disabled := s.disableLiveBuzz
	searchModel := s.googleSearchModel
	s.mu.RUnlock()
	if disabled || s.hub == nil || !s.hub.HasGemini() {
		return ""
	}
	gCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	q := fmt.Sprintf("用一句极简简体中文（30~60字，不要标题和序号）总结 %s %s %d年%d月 当下正在举办的代表性本地活动/集市/节庆或值得留意的市政/交通动态；若无特别事件就提一个最应季的当地街头现象。",
		city.CountryZH, city.NameZH, localNow.Year(), localNow.Month())
	res, err := s.hub.GoogleSearch(gCtx, cmp.Or(searchModel, "gemini-3.8-flash"), q)
	if err != nil || res == nil {
		return ""
	}
	ans := strings.TrimSpace(res.Answer)
	if ans == "" {
		return ""
	}
	ans = strings.ReplaceAll(ans, "\n", " ")
	ans = strings.ReplaceAll(ans, "**", "")
	return util.ClipRunes(strings.TrimSpace(ans), 90)
}

func (s *Service) lookupAuroraKp(ctx context.Context, city model.TravelCity, localNow time.Time) float64 {
	if city.Lat < 60 || (localNow.Month() >= time.May && localNow.Month() <= time.August) {
		return 0
	}
	now := time.Now()
	s.mu.RLock()
	cached := s.auroraCache
	u := s.auroraURL
	cli := s.httpCli.Get()
	s.mu.RUnlock()
	if cached != nil && now.Before(cached.expiresAt) {
		return cached.kp
	}
	kp, err := FetchAuroraKp(ctx, cli, u)
	if err != nil {
		s.mu.Lock()
		if s.auroraCache == nil || !now.Before(s.auroraCache.expiresAt) {
			s.auroraCache = &auroraCache{kp: 0, expiresAt: now.Add(15 * time.Minute)}
		}
		s.mu.Unlock()
		return 0
	}
	s.mu.Lock()
	s.auroraCache = &auroraCache{kp: kp, expiresAt: now.Add(3 * time.Hour)}
	s.mu.Unlock()
	return kp
}

func parseLuggage(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var items []string
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return nil
	}
	return clipList(items, 5, 22)
}

func encodeLuggage(items []string) string {
	items = clipList(items, 5, 22)
	if len(items) == 0 {
		return ""
	}
	b, err := json.Marshal(items)
	if err != nil {
		return ""
	}
	return string(b)
}

func applyLuggageDelta(items []string, delta string) []string {
	delta = strings.TrimSpace(delta)
	if delta == "" {
		return items
	}
	remove := strings.HasPrefix(delta, "-")
	name := util.ClipRunes(strings.TrimSpace(strings.TrimLeft(delta, "+- ")), 20)
	if name == "" {
		return items
	}
	out := make([]string, 0, min(len(items)+1, 5))
	if remove {
		for _, it := range items {
			if !strings.Contains(it, name) && !strings.Contains(name, it) {
				out = append(out, it)
			}
		}
		return out
	}
	for _, it := range items {
		if it == name || strings.Contains(it, name) {
			return items
		}
		out = append(out, it)
	}
	out = append(out, name)
	if len(out) > 5 {
		out = out[len(out)-5:]
	}
	return out
}

func parseTripArc(raw string) TripArc {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return TripArc{}
	}
	var a TripArc
	_ = json.Unmarshal([]byte(raw), &a)
	return a
}

func encodeTripArc(a TripArc) string {
	if a.ActiveRegion == "" && a.LastRegion == "" {
		return ""
	}
	b, err := json.Marshal(a)
	if err != nil {
		return ""
	}
	return string(b)
}

func parseStayJSONLoose(raw string) *TravelStayProfile {
	raw = strings.TrimSpace(raw)
	start, end := strings.IndexByte(raw, '{'), strings.LastIndexByte(raw, '}')
	if start < 0 || end <= start {
		return nil
	}
	var p TravelStayProfile
	if err := json.Unmarshal([]byte(raw[start:end+1]), &p); err != nil {
		return nil
	}
	if p.BaseArea == "" && len(p.DayPlans) == 0 && len(p.Spots) == 0 {
		return nil
	}
	return &p
}

func clipList(xs []string, maxItems, maxRunes int) []string {
	out := make([]string, 0, min(len(xs), maxItems))
	for _, x := range xs {
		if x = strings.TrimSpace(x); x != "" {
			out = append(out, util.ClipRunes(x, maxRunes))
			if len(out) >= maxItems {
				break
			}
		}
	}
	return out
}

// extractDiaryAndState separates the clean 1-line diary entry from optional trailing [[state: ...]] and [[item: ...]] tags.
func extractDiaryAndState(raw string) (diary, newState string) {
	diary, newState, _ = extractDiaryTags(raw)
	return diary, newState
}

func extractDiaryTags(raw string) (diary, newState, itemDelta string) {
	if m := diaryStateTagRe.FindStringSubmatch(raw); len(m) >= 2 {
		newState = util.ClipRunes(strings.TrimSpace(m[1]), 28)
		raw = diaryStateTagRe.ReplaceAllString(raw, "")
	}
	if m := diaryItemTagRe.FindStringSubmatch(raw); len(m) >= 2 {
		itemDelta = util.ClipRunes(strings.TrimSpace(m[1]), 24)
		raw = diaryItemTagRe.ReplaceAllString(raw, "")
	}
	return cleanDiaryOutput(raw), newState, itemDelta
}

const highlightSystemPrompt = `把下面几条旅行随手记浓缩成一句极短的第一人称回忆印象（14~32字，纯简体中文口语，具体有画面感，不加引号和标签，不写套话）。`

// distillVisitHighlight summarizes journal entries from a completed city stay into a 1-sentence personal memory.
func (s *Service) distillVisitHighlight(ctx context.Context, city model.TravelCity, arrivedAt time.Time) string {
	entries, err := s.store.ListTravelJournalByCity(ctx, city.ID, arrivedAt.Add(-5*time.Minute), 12)
	if err != nil || len(entries) == 0 {
		return ""
	}
	var lines []string
	for _, e := range entries {
		if e.Kind != "departure" && e.Kind != "transit" && strings.TrimSpace(e.Content) != "" {
			lines = append(lines, e.Content)
		}
	}
	if len(lines) == 0 {
		return util.ClipRunes(entries[len(entries)-1].Content, 36)
	}
	if len(lines) == 1 || s.hub == nil {
		return util.ClipRunes(lines[len(lines)-1], 36)
	}
	cfg, _, _, _, _, _ := s.snapshotConfig()
	role := cmp.Or(strings.TrimSpace(cfg.JournalModel), "primary")
	var ub strings.Builder
	fmt.Fprintf(&ub, "城市：%s·%s\n这几天的随手记：\n", city.CountryZH, city.NameZH)
	for _, ln := range lines {
		ub.WriteString("- " + ln + "\n")
	}
	ub.WriteString("请输出一句简短回忆印象：")
	temp := 0.55
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if resp, err := s.hub.Chat(callCtx, role, infer.ChatRequest{
		Messages:    []infer.ChatMessage{{Role: "system", Content: highlightSystemPrompt}, {Role: "user", Content: ub.String()}},
		Temperature: &temp, MaxTokens: 256,
	}); err == nil && resp != nil {
		if h := cleanDiaryOutput(resp.Content); h != "" {
			return util.ClipRunes(h, 40)
		}
	}
	return util.ClipRunes(lines[len(lines)-1], 36)
}
