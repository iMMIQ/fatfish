package tool

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/util"
)

// TripIssue represents one deterministic constraint warning or error on a TripPayload.
type TripIssue struct {
	Severity string // "error" | "warn" | "info"
	Day      int    // 0 = trip-level
	Code     string
	Message  string
}

// TripValidationReport summarizes hard rule checks across geography, pace, calendar, budget, and Plan B coverage.
type TripValidationReport struct {
	Issues []TripIssue
	OK     bool // true when zero "error" issues exist
}

var (
	museumCueWords     = []string{"博物馆", "美术馆", "艺术馆", "科技馆", "纪念馆", "museum", "gallery", "louvre", "orsay", "moma", "故宫", "国博"}
	tuesdayClosedWords = []string{"卢浮宫", "louvre", "蓬皮杜", "pompidou", "橘园美术馆", "orangerie", "吉美博物馆", "guimet"}
	vaticanCueWords    = []string{"梵蒂冈", "vatican", "西斯廷", "sistine"}
	jpDiningCueWords   = []string{"拉面", "寿司", "居酒屋", "怀石", "烧肉", "烤肉", "鳗鱼", "omakase", "tabelog", "居酒屋", "餐厅", "馆子"}
	shopCueWords       = []string{"购物", "商场", "百货", "奥特莱斯", "集市", "超市", "shopping", "mall", "outlet", "market", "dm", "rossmann"}
	transferWords      = []string{"机场", "航班", "飞机", "高铁", "新干线", "火车站", "抵达", "落地", "退房", "返程", "出发", "转场", "airport", "flight", "shinkansen"}
	intercityCueWords  = []string{"机场", "高铁", "新干线", "动车", "火车", "自驾", "环岛", "环线", "一日游", "郊区", "大洋路", "国道", "独库", "峡湾", "富士山", "河口湖", "镰仓", "箱根", "新天鹅堡", "辛特拉", "日光", "都江堰", "三星堆", "南澳", "大峡谷", "国家公园", "蓝山", "宇治", "奈良", "神户", "岚山", "shinkansen", "airport", "drive", "day trip"}
	themeParkCueWords  = []string{"迪士尼", "环球影城", "乐高乐园", "disney", "universal studios", "usj", "legoland", "长隆", "方特", "海洋公园"}
	megaVenueCueWords  = []string{"故宫", "国博", "国家博物馆", "卢浮宫", "大英博物馆", "梵蒂冈", "大都会", "三星堆", "兵马俑", "凡尔赛", "普拉多", "乌菲齐", "冬宫", "louvre", "british museum", "metropolitan", "versailles", "uffizi", "prado"}
	mealCueWords       = []string{"早茶", "午餐", "晚餐", "火锅", "烤肉", "拉面", "餐厅", "omakase", "馆子", "夜市", "宵夜", "午饭", "晚饭"}
	timeTokenRe        = regexp.MustCompile(`(\d{1,2})[:：](\d{2})`)
	budgetAmtRe        = regexp.MustCompile(`(?i)(?:(¥|￥|cny|rmb|jpy|日元|円|usd|\$|eur|€|gbp|£|hkd|twd|krw|sgd|thb)\s*)?(\d+(?:\.\d+)?)\s*(万|k|w)?\s*(¥|￥|元|块|人民币|cny|rmb|jpy|日元|円|usd|美元|\$|eur|欧元|€|gbp|英镑|£|hkd|港币|twd|台币|krw|韩元|sgd|新币|thb|泰铢)?`)
)

// ValidateTrip performs deterministic zero-LLM quality checks on a TripPayload.
func ValidateTrip(ctx context.Context, p *TripPayload, holidays *HolidayClient) TripValidationReport {
	var rep TripValidationReport
	if p == nil || len(p.Days) == 0 {
		rep.Issues = append(rep.Issues, TripIssue{Severity: "error", Code: "empty", Message: "行程没有任何每日安排"})
		return rep
	}
	add := func(sev string, day int, code, msg string) {
		rep.Issues = append(rep.Issues, TripIssue{Severity: sev, Day: day, Code: code, Message: msg})
	}

	pace := strings.ToLower(strings.TrimSpace(p.Pace))
	maxStops := 5
	maxDayMinutes := 600
	switch pace {
	case "relaxed", "慢游", "躺平", "轻松", "亲子", "长辈":
		maxStops = 3
		maxDayMinutes = 480
	case "commando", "特种兵", "紧凑", "高强度":
		maxStops = 7
		maxDayMinutes = 750
	}
	cc := InferCountryCode(p.Destination + " " + p.Title)
	destCenter, hasDestCenter := lookupDestCenter(p.Destination)
	baseDate, hasStart := time.Time{}, false
	if d, err := time.Parse("2006-01-02", strings.TrimSpace(p.StartDate)); err == nil {
		baseDate, hasStart = d, true
	}

	seenNames := make(map[string]int)
	rainAltCount := 0
	var checklistJoined strings.Builder
	for _, ck := range p.Checklist {
		checklistJoined.WriteString(strings.ToLower(ck))
		checklistJoined.WriteByte('\n')
	}
	ckText := checklistJoined.String()

	hasHotel := p.HotelBase != "" && (p.HotelLat != 0 || p.HotelLon != 0)
	hotelSwaps := 0
	var hotelCommuteSum float64
	hotelCommuteDays := 0
	var totalItemBudgetAmt float64
	var totalDayBudgetAmt float64
	itemBudgetCur, dayBudgetCur := "", ""
	itemBudgetHits, dayBudgetHits := 0, 0
	weekdaysZH := [...]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}
	var allTripText strings.Builder
	allTripText.WriteString(strings.ToLower(p.Destination + " " + p.Title + " " + p.Notes + " "))

	for di, d := range p.Days {
		dayNum := di + 1
		isEdgeDay := di == 0 || di == len(p.Days)-1
		dayMetaLow := strings.ToLower(d.Label + " " + d.Area)
		allTripText.WriteString(dayMetaLow + " ")

		// 1. Pace / stop density & realistic time-budget check.
		coreStops := 0
		estDayMin := 0
		var coords []struct {
			name     string
			lat, lon float64
		}
		prevMin := -1
		prevEstMin := 0
		prevName := ""
		for _, it := range d.Items {
			lowName := strings.ToLower(strings.TrimSpace(it.Name))
			if lowName == "" {
				continue
			}
			allTripText.WriteString(lowName + " " + strings.ToLower(it.Desc) + " ")
			isTransfer := util.ContainsAny(lowName, transferWords...)
			if !isTransfer {
				coreStops++
			}
			curEst := estimateItemDurationMin(lowName, strings.ToLower(it.Desc), isTransfer)
			estDayMin += curEst
			if strings.Contains(lowName, "换酒店") || strings.Contains(lowName, "新酒店入住") {
				hotelSwaps++
			}
			// Duplicate POI across days (ignore generic meals/transfers).
			if len([]rune(lowName)) >= 3 && !util.ContainsAny(lowName, "午餐", "晚餐", "早餐", "退房", "入住", "自由活动", "酒店休息", "回酒店", "机场") {
				if prevDay, dup := seenNames[lowName]; dup && prevDay != dayNum {
					add("warn", dayNum, "duplicate_stop", fmt.Sprintf("景点「%s」在 Day %d 与 Day %d 重复出现", it.Name, prevDay, dayNum))
				} else {
					seenNames[lowName] = dayNum
				}
			}
			// Monotonic clock & tight-slot collision check within a day.
			if startMin, _, ok := parseTimeSlotMinutes(it.Time); ok {
				if prevMin >= 0 && startMin+15 < prevMin {
					add("warn", dayNum, "time_order", fmt.Sprintf("Day %d 时间顺序倒退：「%s」(%s) 早于上一站", dayNum, it.Name, it.Time))
				} else if prevMin >= 0 && prevEstMin >= 150 && startMin-prevMin < min(prevEstMin, 150)-20 {
					add("warn", dayNum, "tight_schedule", fmt.Sprintf("Day %d「%s → %s」间隔仅 %d 分钟，大型场馆/乐园实际游览+排队极易超时", dayNum, prevName, it.Name, startMin-prevMin))
				}
				prevMin = startMin
				prevEstMin = curEst
				prevName = it.Name
			}
			// Booking item missing from checklist.
			if it.Book {
				shortKey := strings.ToLower(util.ClipRunes(strings.TrimSpace(it.Name), 4))
				if ckText == "" || (shortKey != "" && !strings.Contains(ckText, shortKey) && !strings.Contains(ckText, lowName)) {
					add("warn", dayNum, "book_missing_checklist", fmt.Sprintf("需预约项目「%s」未出现在行前 checklist 中", it.Name))
				}
			}
			if strings.TrimSpace(it.RainAlt) != "" {
				rainAltCount++
			}
			if (it.Lat != 0 || it.Lon != 0) && it.Lat >= -85 && it.Lat <= 85 && it.Lon >= -180 && it.Lon <= 180 {
				coords = append(coords, struct {
					name     string
					lat, lon float64
				}{it.Name, it.Lat, it.Lon})
				// Hard guard against cross-country coordinate drift (e.g. overseas Chinese POI mis-geocoded to China).
				if hasDestCenter {
					if distFromDest := haversineKm(destCenter.Lat, destCenter.Lon, it.Lat, it.Lon); distFromDest > 800.0 && !isTransfer {
						add("error", dayNum, "coord_cross_country", fmt.Sprintf("Day %d「%s」坐标距目的地「%s」中心 %.0fkm，疑似跨国定位漂移，请重新核验经纬度", dayNum, it.Name, p.Destination, distFromDest))
					}
				}
			}
			if amt, cur, ok := parseSingleAmount(it.Cost); ok {
				if itemBudgetCur == "" || itemBudgetCur == cur {
					itemBudgetCur = cur
					totalItemBudgetAmt += amt
					itemBudgetHits++
				}
			}
		}

		// Estimate total inter-stop transit overhead and validate realistic daily time budget.
		if len(coords) >= 2 {
			for i := range len(coords) - 1 {
				legKm := haversineKm(coords[i].lat, coords[i].lon, coords[i+1].lat, coords[i+1].lon)
				estDayMin += int(min(60.0, 12.0+legKm*2.5))
			}
		} else if coreStops >= 2 {
			estDayMin += (coreStops - 1) * 25
		}
		if coreStops > maxStops {
			add("warn", dayNum, "pace_overload", fmt.Sprintf("Day %d 核心点位 %d 个，超出当前节奏建议上限(%d 个)", dayNum, coreStops, maxStops))
		} else if estDayMin > maxDayMinutes && coreStops >= 2 {
			add("warn", dayNum, "time_budget_overload", fmt.Sprintf("Day %d 估算游览+通勤约 %.1f 小时，超过当前节奏合理体力上限(%.1f 小时)，建议砍点或拆分", dayNum, float64(estDayMin)/60.0, float64(maxDayMinutes)/60.0))
		}
		if amt, cur, ok := parseSingleAmount(d.Budget); ok {
			if dayBudgetCur == "" || dayBudgetCur == cur {
				dayBudgetCur = cur
				totalDayBudgetAmt += amt
				dayBudgetHits++
			}
		}

		// 2. Spatial backtracking, outlier jump, & hotel commute checks.
		if len(coords) >= 2 {
			pathKm := 0.0
			for i := range len(coords) - 1 {
				leg := haversineKm(coords[i].lat, coords[i].lon, coords[i+1].lat, coords[i+1].lon)
				pathKm += leg
				legContext := strings.ToLower(coords[i].name + " " + coords[i+1].name + " " + dayMetaLow)
				if leg > 80.0 && !util.ContainsAny(legContext, intercityCueWords...) {
					add("error", dayNum, "coord_outlier", fmt.Sprintf("Day %d「%s → %s」同日跨度 %.1fkm 且无城际/自驾标注，疑似定位漂移或跨城误排", dayNum, coords[i].name, coords[i+1].name, leg))
				} else if leg > 18.0 && !isEdgeDay && !util.ContainsAny(legContext, transferWords...) {
					add("warn", dayNum, "long_leg", fmt.Sprintf("Day %d「%s → %s」直线跨度 %.1fkm，确认是否为城际/郊区一日游", dayNum, coords[i].name, coords[i+1].name, leg))
				}
			}
			if len(coords) >= 3 {
				chordKm := haversineKm(coords[0].lat, coords[0].lon, coords[len(coords)-1].lat, coords[len(coords)-1].lon)
				if chordKm > 0.8 && pathKm/chordKm > 2.4 && pathKm > 8.0 {
					add("warn", dayNum, "backtrack", fmt.Sprintf("Day %d 动线存在明显折返（总直线 %.1fkm / 首尾 %.1fkm = %.1fx），建议重排", dayNum, pathKm, chordKm, pathKm/chordKm))
				}
			}
		}
		if hasHotel && len(coords) > 0 && !isEdgeDay {
			dFirst := haversineKm(p.HotelLat, p.HotelLon, coords[0].lat, coords[0].lon)
			dLast := haversineKm(p.HotelLat, p.HotelLon, coords[len(coords)-1].lat, coords[len(coords)-1].lon)
			hotelCommuteSum += (dFirst + dLast) / 2.0
			hotelCommuteDays++
			if dFirst > 16.0 || dLast > 16.0 {
				add("info", dayNum, "hotel_far", fmt.Sprintf("Day %d 首/末站距住处直线 %.1f / %.1fkm，注意早晚通勤耗时", dayNum, dFirst, dLast))
			}
		}

		// 3. Weekday & public holiday closing-day checks.
		if hasStart {
			dayDate := baseDate.AddDate(0, 0, di)
			wd := dayDate.Weekday()
			ds := dayDate.Format("2006-01-02")
			if holidays != nil && cc != "" {
				if hol, hit := holidays.LookupDate(ctx, cc, ds); hit {
					add("warn", dayNum, "public_holiday", fmt.Sprintf("Day %d (%s %s) 命中 %s 法定节假日「%s」，注意拥挤/预约/部分商铺调休", dayNum, ds, weekdaysZH[wd], cc, util.ClipRunes(cmpNonEmpty(hol.LocalName, hol.Name), 24)))
				}
			}
			jpMonHolidayShift := false
			if wd == time.Tuesday && cc == "JP" && holidays != nil {
				prevMon := dayDate.AddDate(0, 0, -1).Format("2006-01-02")
				if _, hit := holidays.LookupDate(ctx, "JP", prevMon); hit {
					jpMonHolidayShift = true
				}
			}
			jpWedDiningWarned := false
			for _, it := range d.Items {
				low := strings.ToLower(it.Name + " " + it.Desc)
				if wd == time.Monday && util.ContainsAny(low, museumCueWords...) && !util.ContainsAny(low, tuesdayClosedWords...) {
					add("warn", dayNum, "monday_closure", fmt.Sprintf("Day %d (%s 周一) 安排了「%s」，多数博物馆/美术馆周一闭馆，请联网核验", dayNum, ds, it.Name))
				}
				if wd == time.Tuesday && util.ContainsAny(low, tuesdayClosedWords...) {
					add("warn", dayNum, "tuesday_closure", fmt.Sprintf("Day %d (%s 周二) 安排了「%s」，该场馆常规周二闭馆，请换日并联网核验", dayNum, ds, it.Name))
				}
				if jpMonHolidayShift && util.ContainsAny(low, museumCueWords...) {
					add("warn", dayNum, "tuesday_closure", fmt.Sprintf("Day %d (%s 周二) 安排了「%s」，前一天周一为日本法定假日，多数日本场馆顺延至周二闭馆", dayNum, ds, it.Name))
				}
				if wd == time.Sunday && cc == "IT" && util.ContainsAny(low, vaticanCueWords...) {
					add("warn", dayNum, "sunday_closure", fmt.Sprintf("Day %d (%s 周日) 安排了「%s」，梵蒂冈博物馆常规周日闭馆（月末周日免费开放但极拥挤），请联网核验", dayNum, ds, it.Name))
				}
				if wd == time.Sunday && (cc == "DE" || cc == "AT" || cc == "CH") && util.ContainsAny(low, shopCueWords...) {
					add("warn", dayNum, "sunday_closure", fmt.Sprintf("Day %d (%s 周日) 在德奥瑞安排了购物/商铺「%s」，当地周日绝大多数商铺与超市全天停业", dayNum, ds, it.Name))
				}
				if wd == time.Wednesday && cc == "JP" && !jpWedDiningWarned && util.ContainsAny(low, jpDiningCueWords...) {
					jpWedDiningWarned = true
					add("info", dayNum, "jp_dining_closure_hint", fmt.Sprintf("Day %d (%s 周三) 包含日本餐饮点位「%s」，日本独立餐厅周二/周三多有定休日，请核验 Google Maps/Tabelog", dayNum, ds, it.Name))
				}
			}
		}
	}

	// 3b. Hard seasonal hazard checks (road closures, burning season, extreme weather, island closures).
	if hasStart {
		checkSeasonalHazards(baseDate.Month(), allTripText.String(), add)
	}

	// 4. Hotel continuity & base centrality for short stays.
	if len(p.Days) <= 5 && hotelSwaps >= 1 {
		add("info", 0, "hotel_churn", fmt.Sprintf("短途 %d 天行程出现换酒店，确认是否确有必要（少于 4 晚通常建议连住省搬箱）", len(p.Days)))
	}
	if hotelCommuteDays >= 2 && hotelCommuteSum/float64(hotelCommuteDays) > 10.0 {
		add("warn", 0, "hotel_base_suboptimal", fmt.Sprintf("住宿锚点「%s」距各游玩日首末站均距 %.1fkm，偏离核心游玩带，建议换至主片区枢纽", p.HotelBase, hotelCommuteSum/float64(hotelCommuteDays)))
	}

	// 5. Rain / indoor Plan B coverage on multi-day trips.
	if len(p.Days) >= 2 && rainAltCount == 0 {
		add("warn", 0, "missing_rain_alt", "多日行程未标注任何雨天/室内备选方案 (rain_alt)")
	}

	// 6. Budget arithmetic consistency.
	if tripAmt, tripCur, ok := parseSingleAmount(p.Budget); ok && tripAmt > 0 {
		if dayBudgetHits >= 2 && dayBudgetCur == tripCur && totalDayBudgetAmt > 0 {
			diff := math.Abs(totalDayBudgetAmt-tripAmt) / tripAmt
			if diff > 0.28 {
				add("warn", 0, "budget_mismatch", fmt.Sprintf("各日预算合计约 %.0f %s，与总预算 %.0f %s 偏差 %.0f%%（请核对是否含机酒）", totalDayBudgetAmt, dayBudgetCur, tripAmt, tripCur, diff*100))
			}
		} else if itemBudgetHits >= 3 && itemBudgetCur == tripCur && totalItemBudgetAmt > tripAmt*1.25 {
			add("warn", 0, "budget_over", fmt.Sprintf("单项费用累加约 %.0f %s，已超出总预算 %.0f %s", totalItemBudgetAmt, itemBudgetCur, tripAmt, tripCur))
		}
	}

	rep.OK = true
	for _, is := range rep.Issues {
		if is.Severity == "error" {
			rep.OK = false
			break
		}
	}
	return rep
}

func lookupDestCenter(dest string) (geoPlace, bool) {
	s := strings.TrimSpace(dest)
	if s == "" {
		return geoPlace{}, false
	}
	if p, ok := lookupBuiltinGeoExact(s); ok {
		return p, true
	}
	for _, tok := range strings.FieldsFunc(s, func(r rune) bool { return strings.ContainsRune(" ·/,-，、", r) }) {
		if p, ok := lookupBuiltinGeoExact(tok); ok {
			return p, true
		}
	}
	return geoPlace{}, false
}

func estimateItemDurationMin(lowName, lowDesc string, isTransfer bool) int {
	if isTransfer {
		return 60
	}
	hay := lowName + " " + lowDesc
	switch {
	case util.ContainsAny(hay, themeParkCueWords...):
		return 360
	case util.ContainsAny(hay, megaVenueCueWords...):
		return 180
	case util.ContainsAny(hay, museumCueWords...) || util.ContainsAny(hay, "动物园", "熊猫基地", "水族馆"):
		return 110
	case util.ContainsAny(hay, mealCueWords...):
		return 70
	default:
		return 75
	}
}

func checkSeasonalHazards(m time.Month, hay string, add func(sev string, day int, code, msg string)) {
	if strings.Contains(hay, "独库") && (m >= time.October || m <= time.May) {
		add("error", 0, "seasonal_hazard", fmt.Sprintf("%d月处于独库公路常规冬季封路期（约10月中旬~次年5月底），无法通行，请调整路线或季节", int(m)))
	}
	if util.ContainsAny(hay, "斯米兰", "similan") && m >= time.May && m <= time.October {
		add("error", 0, "seasonal_hazard", fmt.Sprintf("%d月处于泰国斯米兰群岛常规雨季封岛期（约5月中旬~10月中旬关闭），请换岛或调整时间", int(m)))
	}
	if util.ContainsAny(hay, "富士山登顶", "攀登富士山", "富士登山") && (m < time.July || m > time.September) {
		add("error", 0, "seasonal_hazard", fmt.Sprintf("%d月非富士山开山期（常规仅7月初~9月上旬开放登山道），请改为远眺/河口湖观景", int(m)))
	}
	if util.ContainsAny(hay, "清迈", "chiang mai") && m >= time.February && m <= time.April {
		add("warn", 0, "seasonal_hazard", fmt.Sprintf("%d月处于清迈传统烧山季（2~4月），雾霾/PM2.5 常偏重、山景能见度差，建议知情权衡或换季", int(m)))
	}
	if util.ContainsAny(hay, "重庆", "吐鲁番") && (m == time.July || m == time.August) {
		add("warn", 0, "seasonal_hazard", fmt.Sprintf("%d月当地常有40°C级极端酷暑，建议室外步行改早晚时段并大幅增加室内/江景晚间项目", int(m)))
	}
}

func cmpNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func parseTimeSlotMinutes(raw string) (startMin, endMin int, ok bool) {
	ms := timeTokenRe.FindAllStringSubmatch(strings.TrimSpace(raw), 2)
	if len(ms) == 0 {
		return 0, 0, false
	}
	h1, _ := strconv.Atoi(ms[0][1])
	m1, _ := strconv.Atoi(ms[0][2])
	if h1 > 23 || m1 > 59 {
		return 0, 0, false
	}
	startMin = h1*60 + m1
	if len(ms) >= 2 {
		h2, _ := strconv.Atoi(ms[1][1])
		m2, _ := strconv.Atoi(ms[1][2])
		if h2 <= 23 && m2 <= 59 {
			endMin = h2*60 + m2
		}
	}
	if endMin <= startMin {
		endMin = min(startMin+90, 23*60+59)
	}
	return startMin, endMin, true
}

func parseSingleAmount(raw string) (amt float64, cur string, ok bool) {
	s := strings.TrimSpace(strings.ReplaceAll(raw, ",", ""))
	if s == "" || strings.Contains(s, "免费") || strings.EqualFold(s, "free") {
		return 0, "", false
	}
	// If a range like "500-800" or "500~800" is given, average the two endpoints.
	if parts := regexp.MustCompile(`[-~–—到]`).Split(s, 2); len(parts) == 2 {
		a1, c1, ok1 := parseSingleAmount(parts[0])
		a2, c2, ok2 := parseSingleAmount(parts[1])
		if ok1 && ok2 {
			cur = cmpNonEmpty(c1, c2)
			return (a1 + a2) / 2.0, cur, cur != ""
		}
	}
	m := budgetAmtRe.FindStringSubmatch(s)
	if len(m) == 0 {
		return 0, "", false
	}
	val, err := strconv.ParseFloat(m[2], 64)
	if err != nil || val <= 0 {
		return 0, "", false
	}
	switch strings.ToLower(m[3]) {
	case "万", "w":
		val *= 10000
	case "k":
		val *= 1000
	}
	curTok := strings.ToLower(cmpNonEmpty(m[1], m[4]))
	switch curTok {
	case "¥", "￥", "元", "块", "人民币", "cny", "rmb":
		cur = "CNY"
	case "jpy", "日元", "円":
		cur = "JPY"
	case "usd", "$", "美元":
		cur = "USD"
	case "eur", "€", "欧元":
		cur = "EUR"
	case "gbp", "£", "英镑":
		cur = "GBP"
	case "hkd", "港币":
		cur = "HKD"
	case "twd", "台币":
		cur = "TWD"
	case "krw", "韩元":
		cur = "KRW"
	case "sgd", "新币":
		cur = "SGD"
	case "thb", "泰铢":
		cur = "THB"
	default:
		cur = "CNY"
	}
	return val, cur, true
}

// FormatValidationReport renders a compact, actionable checklist for LLM self-correction.
func FormatValidationReport(rep TripValidationReport) string {
	if len(rep.Issues) == 0 {
		return "校验通过：未发现折返、节奏超载、闭馆日冲突、预算偏差或缺失雨天备选。"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "行程校验发现 %d 项提示（请按需修正后重存或向用户说明）:\n", len(rep.Issues))
	for i, is := range rep.Issues {
		if i >= 10 {
			fmt.Fprintf(&b, "... 另有 %d 项省略\n", len(rep.Issues)-10)
			break
		}
		prefix := "ℹ️"
		switch is.Severity {
		case "error":
			prefix = "❌"
		case "warn":
			prefix = "⚠️"
		}
		fmt.Fprintf(&b, "- %s [%s] %s\n", prefix, is.Code, is.Message)
	}
	return strings.TrimSpace(b.String())
}
