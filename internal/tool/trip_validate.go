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
	museumCueWords = []string{"博物馆", "美术馆", "艺术馆", "科技馆", "纪念馆", "museum", "gallery", "louvre", "orsay", "moma", "故宫", "国博"}
	shopCueWords   = []string{"购物", "商场", "百货", "奥特莱斯", "集市", "超市", "shopping", "mall", "outlet", "market", "dm", "rossmann"}
	transferWords  = []string{"机场", "航班", "飞机", "高铁", "新干线", "火车站", "抵达", "落地", "退房", "返程", "出发", "转场", "airport", "flight", "shinkansen"}
	timeTokenRe    = regexp.MustCompile(`(\d{1,2})[:：](\d{2})`)
	budgetAmtRe    = regexp.MustCompile(`(?i)(?:(¥|￥|cny|rmb|jpy|日元|円|usd|\$|eur|€|gbp|£|hkd|twd|krw|sgd|thb)\s*)?(\d+(?:\.\d+)?)\s*(万|k|w)?\s*(¥|￥|元|块|人民币|cny|rmb|jpy|日元|円|usd|美元|\$|eur|欧元|€|gbp|英镑|£|hkd|港币|twd|台币|krw|韩元|sgd|新币|thb|泰铢)?`)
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
	switch pace {
	case "relaxed", "慢游", "躺平", "轻松", "亲子", "长辈":
		maxStops = 3
	case "commando", "特种兵", "紧凑", "高强度":
		maxStops = 7
	}
	cc := InferCountryCode(p.Destination + " " + p.Title)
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
	var totalItemBudgetAmt float64
	var totalDayBudgetAmt float64
	itemBudgetCur, dayBudgetCur := "", ""
	itemBudgetHits, dayBudgetHits := 0, 0
	weekdaysZH := [...]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}

	for di, d := range p.Days {
		dayNum := di + 1
		isEdgeDay := di == 0 || di == len(p.Days)-1

		// 1. Pace / stop density check.
		coreStops := 0
		var coords []struct {
			name     string
			lat, lon float64
		}
		prevMin := -1
		for _, it := range d.Items {
			lowName := strings.ToLower(strings.TrimSpace(it.Name))
			if lowName == "" {
				continue
			}
			if !util.ContainsAny(lowName, transferWords...) {
				coreStops++
			}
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
			// Monotonic clock check within a day.
			if startMin, _, ok := parseTimeSlotMinutes(it.Time); ok {
				if prevMin >= 0 && startMin+15 < prevMin {
					add("warn", dayNum, "time_order", fmt.Sprintf("Day %d 时间顺序倒退：「%s」(%s) 早于上一站", dayNum, it.Name, it.Time))
				}
				prevMin = startMin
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
			}
			if amt, cur, ok := parseSingleAmount(it.Cost); ok {
				if itemBudgetCur == "" || itemBudgetCur == cur {
					itemBudgetCur = cur
					totalItemBudgetAmt += amt
					itemBudgetHits++
				}
			}
		}

		if coreStops > maxStops {
			add("warn", dayNum, "pace_overload", fmt.Sprintf("Day %d 核心点位 %d 个，超出当前节奏建议上限(%d 个)", dayNum, coreStops, maxStops))
		}
		if amt, cur, ok := parseSingleAmount(d.Budget); ok {
			if dayBudgetCur == "" || dayBudgetCur == cur {
				dayBudgetCur = cur
				totalDayBudgetAmt += amt
				dayBudgetHits++
			}
		}

		// 2. Spatial backtracking & hotel commute checks.
		if len(coords) >= 3 {
			pathKm := 0.0
			for i := range len(coords) - 1 {
				leg := haversineKm(coords[i].lat, coords[i].lon, coords[i+1].lat, coords[i+1].lon)
				pathKm += leg
				if leg > 18.0 && !isEdgeDay && !util.ContainsAny(strings.ToLower(coords[i].name+coords[i+1].name), transferWords...) {
					add("warn", dayNum, "long_leg", fmt.Sprintf("Day %d「%s → %s」直线跨度 %.1fkm，确认是否为城际/郊区一日游", dayNum, coords[i].name, coords[i+1].name, leg))
				}
			}
			chordKm := haversineKm(coords[0].lat, coords[0].lon, coords[len(coords)-1].lat, coords[len(coords)-1].lon)
			if chordKm > 0.8 && pathKm/chordKm > 2.4 && pathKm > 8.0 {
				add("warn", dayNum, "backtrack", fmt.Sprintf("Day %d 动线存在明显折返（总直线 %.1fkm / 首尾 %.1fkm = %.1fx），建议重排", dayNum, pathKm, chordKm, pathKm/chordKm))
			}
		}
		if hasHotel && len(coords) > 0 && !isEdgeDay {
			dFirst := haversineKm(p.HotelLat, p.HotelLon, coords[0].lat, coords[0].lon)
			dLast := haversineKm(p.HotelLat, p.HotelLon, coords[len(coords)-1].lat, coords[len(coords)-1].lon)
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
			for _, it := range d.Items {
				low := strings.ToLower(it.Name + " " + it.Desc)
				if wd == time.Monday && util.ContainsAny(low, museumCueWords...) {
					add("warn", dayNum, "monday_closure", fmt.Sprintf("Day %d (%s 周一) 安排了「%s」，多数博物馆/美术馆周一闭馆，请联网核验", dayNum, ds, it.Name))
				}
				if wd == time.Sunday && (cc == "DE" || cc == "AT" || cc == "CH") && util.ContainsAny(low, shopCueWords...) {
					add("warn", dayNum, "sunday_closure", fmt.Sprintf("Day %d (%s 周日) 在德奥瑞安排了购物/商铺「%s」，当地周日绝大多数商铺与超市全天停业", dayNum, ds, it.Name))
				}
			}
		}
	}

	// 4. Hotel continuity for short stays.
	if len(p.Days) <= 5 && hotelSwaps >= 1 {
		add("info", 0, "hotel_churn", fmt.Sprintf("短途 %d 天行程出现换酒店，确认是否确有必要（少于 4 晚通常建议连住省搬箱）", len(p.Days)))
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
