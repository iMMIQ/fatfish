package parser

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PuerkitoBio/goquery"
	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

// WebFetchFunc fetches a JS-heavy or SPA page via an external web fetcher (e.g. DeepSeek Fetch).
type WebFetchFunc func(ctx context.Context, rawURL string) (title, content string, err error)

// AMapPOIInfo holds structured restaurant/place metadata returned by AMap Place Text Search.
type AMapPOIInfo struct {
	Name     string
	Type     string
	Address  string
	City     string
	District string
	Rating   string
	Cost     string
	OpenTime string
	Tel      string
	Photos   []string
}

// AMapPOILookupFunc resolves a Chinese place name + optional city hint via AMap POI Search.
type AMapPOILookupFunc func(ctx context.Context, query, city string) (*AMapPOIInfo, error)

// SetWebFetch attaches an optional managed web fetcher (e.g. DeepSeek Fetch) for CSR SPA platforms like Xiaoheihe.
func (s *Service) SetWebFetch(fn WebFetchFunc) {
	if s == nil {
		return
	}
	if fn == nil {
		s.webFetch.Store(nil)
		return
	}
	s.webFetch.Store(&fn)
}

// SetAMapPOILookup attaches an optional AMap POI lookup provider for enriching Meituan/Dianping restaurant links.
func (s *Service) SetAMapPOILookup(fn AMapPOILookupFunc) {
	if s == nil {
		return
	}
	if fn == nil {
		s.amapPOILookup.Store(nil)
		return
	}
	s.amapPOILookup.Store(&fn)
}

// --- 1. Meituan / Dianping Restaurant Extractor ---

var (
	dpShopPathRe   = regexp.MustCompile(`(?i)/(?:shop|shopshare|poi)/([0-9a-zA-Z]{5,24})(?:$|[/?#])`)
	dpParamIDRe    = regexp.MustCompile(`(?i)(?:poiId|shopId|shopid|shopUuid)=([0-9a-zA-Z]{5,24})`)
	cardBracketRe  = regexp.MustCompile(`【([^】]{2,80})】`)
	cardAddrRe     = regexp.MustCompile(`【地址[：:]\s*([^】]{2,120})(?:】|$)`)
	cardTelRe      = regexp.MustCompile(`【电话[：:]\s*([0-9/\-\s]{6,40})(?:】|$)`)
	dpDishCountRe  = regexp.MustCompile(`^\d+人推荐$`)
	dpParensNumRe  = regexp.MustCompile(`^\(\d+\)$`)
	dpCityAreaCode = map[string]string{
		"010": "北京", "021": "上海", "022": "天津", "023": "重庆",
		"020": "广州", "024": "沈阳", "025": "南京", "027": "武汉", "028": "成都", "029": "西安",
		"0571": "杭州", "0755": "深圳", "0512": "苏州", "0592": "厦门", "0731": "长沙",
		"0532": "青岛", "0551": "合肥", "0371": "郑州", "0574": "宁波", "0510": "无锡",
		"0591": "福州", "0411": "大连", "0451": "哈尔滨", "0531": "济南", "0871": "昆明",
		"0791": "南昌", "0851": "贵阳", "0771": "南宁", "0431": "长春", "0351": "太原",
		"0311": "石家庄", "0577": "温州", "0769": "东莞", "0757": "佛山", "0756": "珠海",
	}
	dpKnownCities = []string{
		"上海", "北京", "杭州", "深圳", "广州", "成都", "南京", "苏州", "武汉", "重庆",
		"西安", "厦门", "长沙", "青岛", "天津", "宁波", "无锡", "合肥", "郑州", "福州",
		"大连", "沈阳", "哈尔滨", "济南", "昆明", "南昌", "贵阳", "南宁", "温州", "东莞",
		"佛山", "珠海", "三亚", "海口", "长春", "太原", "石家庄", "泉州", "常州", "南通",
	}
	dpDistrictCity = map[string]string{
		"静安区": "上海", "徐汇区": "上海", "黄浦区": "上海", "长宁区": "上海", "浦东新区": "上海",
		"闵行区": "上海", "杨浦区": "上海", "虹口区": "上海", "普陀区": "上海", "宝山区": "上海",
		"松江区": "上海", "嘉定区": "上海", "青浦区": "上海",
		"上城区": "杭州", "拱墅区": "杭州", "西湖区": "杭州", "滨江区": "杭州", "余杭区": "杭州", "萧山区": "杭州", "临平区": "杭州",
		"朝阳区": "北京", "海淀区": "北京", "东城区": "北京", "西城区": "北京", "丰台区": "北京", "通州区": "北京",
		"南山区": "深圳", "福田区": "深圳", "罗湖区": "深圳", "宝安区": "深圳", "龙岗区": "深圳", "龙华区": "深圳",
		"天河区": "广州", "越秀区": "广州", "海珠区": "广州", "荔湾区": "广州", "番禺区": "广州", "白云区": "广州",
	}
)

func extractDianpingShopID(raw string) string {
	if raw == "" {
		return ""
	}
	if u, err := url.Parse(raw); err == nil {
		if m := dpShopPathRe.FindStringSubmatch(u.Path); len(m) == 2 {
			return m[1]
		}
		q := u.Query()
		for _, k := range []string{"poiId", "shopId", "shopid", "shopUuid", "shopuuid"} {
			if v := strings.TrimSpace(q.Get(k)); len(v) >= 5 && len(v) <= 24 && validRepoSegRe.MatchString(v) {
				return v
			}
		}
		if inner := strings.TrimSpace(q.Get("url")); inner != "" {
			if id := extractDianpingShopID(inner); id != "" {
				return id
			}
		}
	}
	if m := dpParamIDRe.FindStringSubmatch(raw); len(m) == 2 {
		return m[1]
	}
	return ""
}

func (s *Service) resolveSingleRedirectLocation(ctx context.Context, cli *http.Client, rawURL, ua string) (string, error) {
	noRedir := &http.Client{
		Transport: cli.Transport,
		Timeout:   min(cli.Timeout, 8*time.Second),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", cmp.Or(ua, defaultMobileUA))
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	resp, err := noRedir.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	loc := strings.TrimSpace(resp.Header.Get("Location"))
	if loc == "" {
		return "", nil
	}
	if nextU, perr := resp.Request.URL.Parse(loc); perr == nil {
		res := nextU.String()
		if netutil.ValidateURL(res) != nil {
			return "", nil
		}
		return res, nil
	}
	if netutil.ValidateURL(loc) != nil {
		return "", nil
	}
	return loc, nil
}

func extractJSObjectByMarker(htmlStr, marker string) (string, bool) {
	idx := strings.Index(htmlStr, marker)
	if idx < 0 {
		return "", false
	}
	rest := htmlStr[idx+len(marker):]
	eq := strings.IndexByte(rest[:min(len(rest), 48)], '=')
	if eq < 0 {
		return "", false
	}
	rest = rest[eq+1:]
	st := strings.IndexByte(rest[:min(len(rest), 64)], '{')
	if st < 0 {
		return "", false
	}
	rest = rest[st:]
	if end := strings.Index(rest, "</script"); end > 0 {
		rest = rest[:end]
	}
	dec := json.NewDecoder(strings.NewReader(rest))
	var raw json.RawMessage
	if err := dec.Decode(&raw); err != nil || len(raw) == 0 {
		return "", false
	}
	return string(raw), true
}

func extractDianpingRecommendedDishes(doc *goquery.Document) []string {
	if doc == nil {
		return nil
	}
	var raw []string
	// Extract text from the mobile recommendation block when present, else scan compact body text.
	bodyTxt := collapseSpaces(extractPlainBodyText(doc.Nodes[0], 24000))
	idx := strings.Index(bodyTxt, "网友推荐")
	if idx < 0 {
		return nil
	}
	seg := bodyTxt[idx+len("网友推荐"):]
	for _, stop := range []string{"菜单(", "菜单（", "大众点评", "App内打开", "打开大众点评", "全部评价"} {
		if cut := strings.Index(seg, stop); cut >= 0 {
			seg = seg[:cut]
		}
	}
	seen := make(map[string]struct{})
	for f := range strings.FieldsSeq(seg) {
		f = strings.TrimSpace(f)
		rlen := utf8.RuneCountInString(f)
		if rlen < 2 || rlen > 18 || dpDishCountRe.MatchString(f) || dpParensNumRe.MatchString(f) ||
			f == "查看更多" || f == "推荐菜" || strings.HasPrefix(f, "￥") || strings.HasPrefix(f, "¥") {
			continue
		}
		if markSeen(seen, f) {
			raw = append(raw, f)
			if len(raw) >= 6 {
				break
			}
		}
	}
	return raw
}

func cleanDianpingCoverURL(raw string) string {
	u := strings.TrimSpace(raw)
	if u == "" {
		return ""
	}
	u = strings.ReplaceAll(u, "%40", "@")
	u = strings.ReplaceAll(u, "%7C", "|")
	u = strings.ReplaceAll(u, "%3D", "=")
	// Strip Meituan CDN resize/watermark suffix so card cover fetches a clean standard JPEG/PNG/WebP.
	if at := strings.IndexByte(u, '@'); at > 0 && strings.Contains(strings.ToLower(u[:at]), ".") {
		u = u[:at]
	}
	return normalizeHTTPS(u)
}

func parseDianpingCardHints(cardTitle, cardSummary string) (shopName, addr, tel, city string) {
	t := strings.TrimSpace(cardTitle)
	for _, pfx := range []string{"[分享]", "[QQ小程序]", "[链接]"} {
		t = strings.TrimSpace(strings.TrimPrefix(t, pfx))
	}
	if m := cardBracketRe.FindStringSubmatch(t); len(m) == 2 {
		shopName = strings.TrimSpace(m[1])
	} else if rest, ok := strings.CutPrefix(t, "【"); ok {
		shopName = strings.TrimRight(strings.TrimSpace(rest), "….")
	} else {
		for _, cut := range []string{"快来试试这家餐厅", "快来试试这家店", "@美团", "@大众点评"} {
			if i := strings.Index(t, cut); i > 0 {
				t = t[:i]
			}
		}
		shopName = strings.TrimRight(strings.TrimSpace(t), "….")
	}

	s := strings.TrimSpace(cardSummary)
	if m := cardAddrRe.FindStringSubmatch(s); len(m) == 2 {
		addr = strings.TrimRight(strings.TrimSpace(m[1]), "….")
	}
	if m := cardTelRe.FindStringSubmatch(s); len(m) == 2 {
		tel = strings.TrimRight(strings.TrimSpace(m[1]), "….-/")
	}

	// Infer city: 1) phone area code, 2) explicit city mention, 3) district mapping.
	if tel != "" {
		digits := strings.TrimLeft(tel, "+")
		for _, ln := range []int{4, 3} {
			if len(digits) >= ln {
				if c, ok := dpCityAreaCode[digits[:ln]]; ok {
					city = c
					break
				}
			}
		}
	}
	combined := shopName + " " + addr
	if city == "" {
		for _, c := range dpKnownCities {
			if strings.Contains(combined, c) {
				city = c
				break
			}
		}
	}
	if city == "" {
		for dist, c := range dpDistrictCity {
			if strings.Contains(combined, dist) {
				city = c
				break
			}
		}
	}
	return shopName, addr, tel, city
}

func normalizeShopTokens(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	repl := strings.NewReplacer("（", "", "）", "", "(", "", ")", "", "·", "", "-", "", " ", "", "　", "", "【", "", "】", "", "店", "")
	return repl.Replace(s)
}

func isAMapPOIMatch(shopName, cardAddr, cityHint string, poi *AMapPOIInfo) bool {
	if poi == nil || strings.TrimSpace(poi.Name) == "" {
		return false
	}
	if cityHint != "" && poi.City != "" && !strings.Contains(poi.City, cityHint) {
		return false
	}
	nq, np := normalizeShopTokens(shopName), normalizeShopTokens(poi.Name)
	if nq == "" || np == "" {
		return false
	}
	if strings.Contains(np, nq) || strings.Contains(nq, np) {
		return true
	}
	// Strip parenthesized branch suffix to compare core brand name.
	coreQ := shopName
	for _, sep := range []string{"（", "("} {
		if i := strings.Index(coreQ, sep); i > 1 {
			coreQ = coreQ[:i]
		}
	}
	if nc := normalizeShopTokens(coreQ); utf8.RuneCountInString(nc) >= 2 && (strings.Contains(np, nc) || strings.Contains(nc, np)) {
		return true
	}
	// Rune overlap ratio on query runes.
	qRunes := []rune(nq)
	if len(qRunes) == 0 {
		return false
	}
	hits := 0
	for _, r := range qRunes {
		if strings.ContainsRune(np, r) {
			hits++
		}
	}
	if float64(hits)/float64(len(qRunes)) >= 0.50 {
		return true
	}
	// Street number/road fallback if card address shares a distinctive prefix with AMap address.
	if na, pa := normalizeShopTokens(cardAddr), normalizeShopTokens(poi.Address); utf8.RuneCountInString(pa) >= 5 && utf8.RuneCountInString(na) >= 5 {
		pr := []rune(pa)
		if strings.Contains(na, string(pr[:min(len(pr), 6)])) {
			return true
		}
	}
	return false
}

func formatAMapCost(cost string) string {
	c := strings.TrimSpace(cost)
	if c == "" {
		return ""
	}
	f, err := strconv.ParseFloat(c, 64)
	if err != nil || f <= 0 {
		return ""
	}
	return fmt.Sprintf("人均¥%d", int(f+0.5))
}

func pickAMapCuisine(rawType string) string {
	parts := strings.Split(strings.TrimSpace(rawType), ";")
	for i := len(parts) - 1; i >= 0; i-- {
		p := strings.TrimSpace(parts[i])
		if p != "" && p != "餐饮服务" {
			return p
		}
	}
	return ""
}

func (s *Service) fetchDianpingShopSSR(ctx context.Context, cli *http.Client, shopID, cardAddr, cardTel string) (*Result, error) {
	shopURL := strings.TrimRight(s.endpoint("dianping"), "/") + "/shop/" + url.PathEscape(shopID)
	hdrs := map[string]string{
		"User-Agent":      defaultMobileUA,
		"Accept":          "text/html,application/xhtml+xml,*/*;q=0.8",
		"Accept-Language": "zh-CN,zh;q=0.9",
	}
	data, ct, code, finalURL, err := netutil.FetchLimitedWithFinalURL(ctx, cli, shopURL, 2<<20, hdrs)
	if err != nil || code >= 400 {
		return nil, cmp.Or(err, ErrBlockedBySite)
	}
	if strings.Contains(strings.ToLower(finalURL), "verify.meituan.com") {
		return nil, ErrBlockedBySite
	}
	utf8HTML := decodeHTMLToUTF8(data, ct)
	rawJSON, ok := extractJSObjectByMarker(utf8HTML, "window.__xhrCache__")
	if !ok {
		return nil, ErrEmptyContent
	}
	var shopInfo, unifyShop, rankInfo gjson.Result
	gjson.Parse(rawJSON).ForEach(func(key, val gjson.Result) bool {
		k := key.String()
		switch {
		case strings.Contains(k, "wxmapi/shop/shopinfo"):
			shopInfo = val.Get("data")
		case strings.Contains(k, "mapi/base/unify/shop.bin"):
			unifyShop = val.Get("data")
		case strings.Contains(k, "wxmapi/shop/rankinfo"):
			rankInfo = val.Get("data")
		}
		return true
	})
	if shopInfo.Exists() && shopInfo.Get("code").Int() != 0 && shopInfo.Get("code").Int() != 200 {
		return nil, ErrEmptyContent
	}
	baseName := strings.TrimSpace(unifyShop.Get("name").String())
	branch := strings.TrimSpace(unifyShop.Get("branchName").String())
	shopName := strings.TrimSpace(shopInfo.Get("shopInfo.shopName").String())
	title := shopName
	if title == "" && baseName != "" {
		title = baseName
		if branch != "" && !strings.Contains(baseName, branch) {
			title += "(" + branch + ")"
		}
	}
	if title == "" || title == "大众点评" || title == "美团" {
		return nil, ErrEmptyContent
	}

	rate := strings.TrimSpace(unifyShop.Get("shopPowerRate").String())
	avgPrice := int(unifyShop.Get("avgPrice").Int())
	category := strings.TrimSpace(unifyShop.Get("categoryName").String())
	region := strings.TrimSpace(unifyShop.Get("regionName").String())
	rankName := cmp.Or(strings.TrimSpace(rankInfo.Get("rankInfo.rankName").String()), strings.TrimSpace(unifyShop.Get("rank.title").String()))
	bizStatus := strings.TrimSpace(unifyShop.Get("bizStatusTime.bizStatus").String())
	dpAddr := strings.TrimSpace(unifyShop.Get("address").String())
	if strings.Contains(dpAddr, "***") {
		dpAddr = ""
	}
	finalAddr := cmp.Or(cardAddr, dpAddr)

	doc, _ := goquery.NewDocumentFromReader(strings.NewReader(utf8HTML))
	dishes := extractDianpingRecommendedDishes(doc)
	var coverURL string
	if doc != nil {
		metas := collectMetaMap(doc)
		coverURL = cleanDianpingCoverURL(metaFromMap(metas, false, "og:image", "twitter:image"))
	}
	if coverURL == "" {
		coverURL = cleanDianpingCoverURL(unifyShop.Get("defaultPic").String())
	}

	stats := joinNonEmpty(" · ",
		pick(rate != "" && rate != "0", "评分 "+rate, ""),
		pick(avgPrice > 0, fmt.Sprintf("人均¥%d", avgPrice), ""),
		category, region, rankName)
	summary := joinNonEmpty(" | ",
		prefixed("地址: ", finalAddr),
		pick(len(dishes) > 0, "推荐菜: "+strings.Join(dishes[:min(len(dishes), 5)], "、"), ""),
		prefixed("状态: ", bizStatus),
		prefixed("电话: ", cardTel))
	rawText := joinNonEmpty("\n",
		"大众点评/美团商户",
		"店名: "+title,
		prefixed("概况: ", stats),
		prefixed("地址: ", finalAddr),
		prefixed("电话: ", cardTel),
		prefixed("状态: ", bizStatus),
		pick(len(dishes) > 0, "网友推荐菜: "+strings.Join(dishes, "、"), ""))

	return &Result{
		Platform:     "dianping",
		CanonicalURL: "https://m.dianping.com/shop/" + shopID,
		Title:        util.ClipRunes(title, 90),
		Stats:        stats,
		Summary:      util.ClipRunes(summary, 320),
		RawText:      rawText,
		CoverURL:     coverURL,
		CoverHeaders: map[string]string{"User-Agent": defaultMobileUA, "Referer": "https://m.dianping.com/"},
	}, nil
}

func (s *Service) extractDianping(ctx context.Context, cli *http.Client, targetURL string, popts ParseOptions) (*Result, error) {
	shopName, cardAddr, cardTel, cityHint := parseDianpingCardHints(popts.CardTitle, popts.CardSummary)
	shopID := extractDianpingShopID(targetURL)
	rateLimited := false

	if shopID == "" {
		if u, err := url.Parse(targetURL); err == nil && strings.EqualFold(u.Hostname(), "dpurl.cn") {
			if loc, lerr := s.resolveSingleRedirectLocation(ctx, cli, targetURL, defaultMobileUA); lerr == nil && loc != "" {
				lowLoc := strings.ToLower(loc)
				if strings.Contains(lowLoc, "verify.meituan.com") || strings.Contains(lowLoc, "spiderindefence") {
					rateLimited = true
				} else {
					shopID = extractDianpingShopID(loc)
				}
			}
		}
	}

	// Tier 1: Direct Dianping mobile SSR (free, zero API quota, includes rank + recommended dishes).
	if shopID != "" && !rateLimited {
		if res, err := s.fetchDianpingShopSSR(ctx, cli, shopID, cardAddr, cardTel); err == nil && res != nil {
			return res, nil
		}
	}

	// Tier 2: AMap POI lookup fallback using QQ card shop name + address/city hints.
	if shopName != "" {
		if fnPtr := s.amapPOILookup.Load(); fnPtr != nil && *fnPtr != nil {
			if poi, err := (*fnPtr)(ctx, shopName, cityHint); err == nil && isAMapPOIMatch(shopName, cardAddr, cityHint, poi) {
				stats := joinNonEmpty(" · ",
					pick(poi.Rating != "" && poi.Rating != "0", "评分 "+poi.Rating, ""),
					formatAMapCost(poi.Cost),
					pickAMapCuisine(poi.Type),
					poi.District)
				finalAddr := cmp.Or(poi.Address, cardAddr)
				finalTel := cmp.Or(poi.Tel, cardTel)
				summary := joinNonEmpty(" | ",
					prefixed("地址: ", finalAddr),
					prefixed("营业: ", poi.OpenTime),
					prefixed("电话: ", finalTel))
				var cover string
				if len(poi.Photos) > 0 {
					cover = normalizeHTTPS(poi.Photos[0])
				}
				rawText := joinNonEmpty("\n",
					"美团/大众点评商户 (高德POI补全)",
					"店名: "+poi.Name,
					prefixed("概况: ", stats),
					prefixed("地址: ", finalAddr),
					prefixed("营业时间: ", poi.OpenTime),
					prefixed("电话: ", finalTel))
				return &Result{
					Platform:     "dianping",
					CanonicalURL: CanonicalizeURL(targetURL),
					Title:        util.ClipRunes(poi.Name, 90),
					Stats:        stats,
					Summary:      util.ClipRunes(summary, 320),
					RawText:      rawText,
					CoverURL:     cover,
				}, nil
			}
		}
	}

	return nil, ErrBlockedBySite
}

// --- 2. Xiaoheihe (Heybox) Forum Post Extractor via Managed Web Fetch ---

var (
	xhhLinkPathRe   = regexp.MustCompile(`(?i)/(?:app/bbs/link|a)/([0-9a-zA-Z]{6,32})(?:$|[/?#])`)
	xhhCommentCntRe = regexp.MustCompile(`评论\s*[（(]已有(\d+)条评论[）)]`)
	xhhPageRatioRe  = regexp.MustCompile(`^\d+/\d+$`)
	xhhTimeLineRe   = regexp.MustCompile(`^(?:\d+(?:秒|分钟|小时|天|个月|年)前|刚刚|(?:昨天|前天)\s*\d{1,2}:\d{2}|\d{1,2}[-月]\d{1,2}(?:日)?(?:\s+\d{1,2}:\d{2})?|\d{4}-\d{2}-\d{2}(?:\s+\d{1,2}:\d{2})?)$`)
	xhhIPLineRe     = regexp.MustCompile(`^[·•]?\s*(?:北京|天津|上海|重庆|河北|山西|辽宁|吉林|黑龙江|江苏|浙江|安徽|福建|江西|山东|河南|湖北|湖南|广东|海南|四川|贵州|云南|陕西|甘肃|青海|台湾|内蒙古|广西|西藏|宁夏|新疆|香港|澳门|中国|海外|美国|日本|韩国|英国|加拿大|澳大利亚)$`)
	xhhFloatScoreRe = regexp.MustCompile(`^\d\.\d$`)
	xhhStatCountRe  = regexp.MustCompile(`^\d+(?:\.\d+)?万?$`)
	xhhPromoLines   = map[string]bool{
		"立即下载小黑盒app": true, "立即下载小黑盒": true, "3亿steam玩家必备应用": true,
		"小黑盒加速器": true, "黑盒语音": true, "黑盒工坊": true, "暂无更多内容": true,
		"打开小黑盒app": true, "下载小黑盒查看更多精彩内容": true, "小黑盒": true,
	}
)

func extractXiaoheiheLinkID(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	if id := strings.TrimSpace(u.Query().Get("link_id")); len(id) >= 6 && validRepoSegRe.MatchString(id) {
		return id
	}
	if m := xhhLinkPathRe.FindStringSubmatch(u.Path); len(m) == 2 {
		return m[1]
	}
	return ""
}

func isXiaoheiheShellTitle(t string) bool {
	low := strings.ToLower(strings.TrimSpace(t))
	return low == "" || xhhPromoLines[low] || strings.HasPrefix(low, "小黑盒 -") || strings.HasPrefix(low, "小黑盒-") || strings.Contains(low, "立即下载小黑盒")
}

func cleanQQCardTitle(raw string) string {
	t := strings.TrimSpace(raw)
	for _, pfx := range []string{"[分享]", "[QQ小程序]", "[链接]"} {
		t = strings.TrimSpace(strings.TrimPrefix(t, pfx))
	}
	return t
}

func parseXiaoheiheFetchContent(fetchTitle, rawContent, cardTitle string) (title, stats, summary, topComments, rawText string, ok bool) {
	// Capture comment count before trimming promotional footer.
	commentCount := ""
	if m := xhhCommentCntRe.FindStringSubmatch(rawContent); len(m) == 2 {
		commentCount = m[1] + "评"
	}
	cleaned := strings.ReplaceAll(rawContent, "\r\n", "\n")
	for _, stop := range []string{"暂无更多内容", "立即下载小黑盒APP", "立即下载小黑盒app", "3亿steam玩家必备应用"} {
		if idx := strings.Index(cleaned, stop); idx >= 0 {
			cleaned = cleaned[:idx]
		}
	}
	cleaned = xhhCommentCntRe.ReplaceAllString(cleaned, "")

	var lines []string
	for line := range strings.SplitSeq(cleaned, "\n") {
		l := strings.TrimSpace(line)
		if l == "" || xhhPageRatioRe.MatchString(l) || isXiaoheiheShellTitle(l) {
			continue
		}
		lines = append(lines, l)
	}
	if len(lines) == 0 {
		return "", "", "", "", "", false
	}

	// Find the first timestamp marker separating the main post body from the comment stream.
	splitIdx := -1
	for i, l := range lines {
		if xhhTimeLineRe.MatchString(l) {
			splitIdx = i
			break
		}
	}

	postLines := lines
	var cmtLines []string
	if splitIdx > 0 {
		postLines = lines[:splitIdx]
		cmtLines = lines[splitIdx+1:]
	}

	// Strip optional trailing embedded game widget lines (e.g. "9.6", "刀塔2", "免费", "8.2万") from postLines.
	var gameTag string
	for len(postLines) >= 2 {
		last := postLines[len(postLines)-1]
		if xhhStatCountRe.MatchString(last) || last == "免费" || xhhFloatScoreRe.MatchString(last) {
			postLines = postLines[:len(postLines)-1]
			continue
		}
		// Check pattern: [score "9.6", gameName] right before stripped price/count.
		if len(postLines) >= 2 && xhhFloatScoreRe.MatchString(postLines[len(postLines)-2]) && utf8.RuneCountInString(last) <= 20 {
			gameTag = last
			postLines = postLines[:len(postLines)-2]
			continue
		}
		break
	}

	// Determine clean post title.
	ft := strings.TrimSpace(fetchTitle)
	if !isXiaoheiheShellTitle(ft) {
		title = ft
	}
	if len(postLines) > 0 {
		firstLine := strings.TrimPrefix(postLines[0], "# ")
		firstLine = strings.TrimSpace(firstLine)
		if title != "" && (firstLine == title || strings.HasPrefix(firstLine, title)) {
			postLines = postLines[1:]
		} else if title == "" && utf8.RuneCountInString(firstLine) <= 70 {
			title = firstLine
			postLines = postLines[1:]
		}
	}
	if title == "" {
		title = cleanQQCardTitle(cardTitle)
	}
	if title == "" && len(postLines) > 0 {
		title = util.ClipRunes(postLines[0], 50)
	}

	body := collapseSpaces(strings.Join(postLines, "\n"))
	if title == "" && body == "" {
		return "", "", "", "", "", false
	}

	// Extract up to 3 concise top comments from cmtLines (skipping timestamps and IP province tags).
	var comments []string
	var cur []string
	flushCmt := func() {
		if len(cur) == 0 {
			return
		}
		joined := collapseSpaces(strings.Join(cur, " "))
		cur = cur[:0]
		if utf8.RuneCountInString(joined) >= 4 && len(comments) < 3 {
			comments = append(comments, "热评: "+util.ClipRunes(joined, 100))
		}
	}
	for _, l := range cmtLines {
		if xhhTimeLineRe.MatchString(l) || xhhIPLineRe.MatchString(l) {
			flushCmt()
			continue
		}
		// Skip inline "6小时前·四川" combined metadata lines.
		if pre, suf, hasDot := strings.Cut(l, "·"); hasDot && xhhTimeLineRe.MatchString(strings.TrimSpace(pre)) && xhhIPLineRe.MatchString("·"+strings.TrimSpace(suf)) {
			flushCmt()
			continue
		}
		cur = append(cur, l)
	}
	flushCmt()

	stats = joinNonEmpty(" · ", gameTag, commentCount)
	summary = util.ClipRunes(cmp.Or(body, title), 320)
	topComments = strings.Join(comments, "\n")
	rawText = joinNonEmpty("\n",
		"小黑盒帖子",
		"Title: "+title,
		prefixed("Stats: ", stats),
		prefixed("\nContent:\n", util.ClipRunes(strings.Join(postLines, "\n"), 5000)),
		prefixed("\nTop Comments:\n", util.ClipRunes(strings.Join(comments, "\n"), 1200)))
	return util.ClipRunes(title, 100), stats, summary, topComments, rawText, true
}

func (s *Service) extractXiaoheihe(ctx context.Context, cli *http.Client, targetURL string, popts ParseOptions) (*Result, error) {
	fnPtr := s.webFetch.Load()
	if fnPtr == nil || *fnPtr == nil {
		return nil, ErrBlockedBySite
	}
	linkID := extractXiaoheiheLinkID(targetURL)
	if linkID == "" {
		if loc, err := s.resolveSingleRedirectLocation(ctx, cli, targetURL, defaultBrowserUA); err == nil && loc != "" {
			if strings.Contains(strings.ToLower(loc), "/tools/") {
				return nil, ErrUnsupportedContent
			}
			linkID = extractXiaoheiheLinkID(loc)
		}
	}
	if linkID == "" {
		return nil, ErrUnsupportedContent
	}
	canon := "https://www.xiaoheihe.cn/app/bbs/link/" + linkID
	if cached, ok := s.cacheGet(canon, popts.Deep); ok {
		return cached, nil
	}

	fetchTitle, rawContent, err := (*fnPtr)(ctx, canon)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, ErrBlockedBySite
	}
	title, stats, summary, topComments, rawText, ok := parseXiaoheiheFetchContent(fetchTitle, rawContent, popts.CardTitle)
	if !ok {
		return nil, ErrBlockedBySite
	}
	return &Result{
		Platform:     "xiaoheihe",
		CanonicalURL: canon,
		Title:        title,
		Stats:        stats,
		Summary:      summary,
		TopComments:  topComments,
		RawText:      rawText,
	}, nil
}
