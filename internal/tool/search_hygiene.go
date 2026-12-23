package tool

import (
	"cmp"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	sourceRankOfficial = 1
	sourceRankReview   = 2
	sourceRankNeutral  = 3
	sourceRankOTA      = 4
	sourceRankFarm     = 5
)

var (
	officialHostSuffixes = []string{
		".gov", ".gov.cn", ".go.jp", ".gouv.fr", ".gov.uk", ".gv.at", ".admin.ch",
		".gov.sg", ".gov.au", ".govt.nz", ".gov.hk", ".gov.mo", ".gov.tw",
		".edu", ".edu.cn", ".museum",
	}
	officialDomains = []string{
		"seat61.com", "japan-guide.com", "jreast.co.jp", "westjr.co.jp", "jr-central.co.jp",
		"jrkyushu.co.jp", "jrhokkaido.co.jp", "sbb.ch", "sncf-connect.com", "bahn.de",
		"eurostar.com", "trenitalia.com", "italotreno.it", "renfe.com", "12306.cn",
		"dpm.org.cn", "chnmuseum.cn", "louvre.fr", "musee-orsay.fr", "britishmuseum.org",
		"sagradafamilia.org", "museivaticani.va", "nps.gov", "jnto.go.jp", "visitlondon.com",
		"myswitzerland.com", "visitsingapore.com", "discoverhongkong.com", "tourism.australia.com",
		"newzealand.com", "visitnorway.com", "visiticeland.com", "parisinfo.com", "gotokyo.org",
		"kyoto.travel", "osaka-info.jp", "visitkorea.or.kr", "tourismthailand.org",
		"iata.org", "github.com", "arxiv.org",
	}
	officialMediaCues = []string{
		"官网", "官方网站", "官方公告", "文旅局", "文化和旅游", "博物院", "博物馆",
		"人民政府", "外交部", "移民管理", "海关总署", "中国铁路", "国家公园",
	}
	reviewDomains = []string{
		"reddit.com", "tabelog.com", "wikivoyage.org", "wikipedia.org", "flyertalk.com",
		"flyert.com", "lonelyplanet.com", "roughguides.com", "ricksteves.com", "qyer.com",
		"dianping.com", "naver.com", "kakaomap.com", "v2ex.com", "nga.cn", "bbkz.com",
	}
	reviewMediaCues = []string{
		"reddit", "tabelog", "维基导游", "wikivoyage", "飞客", "穷游", "大众点评", "背包客栈",
	}
	otaDomains = []string{
		"ctrip.com", "mafengwo.cn", "trip.com", "qunar.com", "fliggy.com", "tuniu.com",
		"ly.com", "lvmama.com", "klook.com", "kkday.com", "getyourguide.com", "viator.com",
		"tripadvisor.", "booking.com", "agoda.com", "expedia.com", "hotels.com",
	}
	otaMediaCues = []string{
		"携程", "马蜂窝", "去哪儿", "途牛", "飞猪", "同程", "klook", "kkday", "猫途鹰", "tripadvisor",
	}
	ugcSocialDomains = []string{
		"xiaohongshu.com", "xhslink.com", "douyin.com", "tiktok.com", "instagram.com",
	}
	ugcSocialMediaCues = []string{
		"小红书", "抖音", "tiktok", "instagram",
	}
	farmDomains = []string{
		"baijiahao.baidu.com", "mbd.baidu.com", "sohu.com", "dy.163.com", "163.com/dy",
		"k.sina.com.cn", "toutiao.com", "360doc.com", "jianshu.com", "yidianzixun.com",
	}
	farmMediaCues = []string{
		"百家号", "搜狐号", "搜狐网", "网易号", "今日头条", "企鹅号", "一点资讯", "大鱼号", "趣头条",
	}
	opaqueRedirectHosts = []string{
		"vertexaisearch.cloud.google.com", "google.com/goto", "google.com/url",
		"baidu.com/link", "bing.com/ck/a",
	}
	promoSlopRe = regexp.MustCompile(
		`(?i)(绝绝子|闭眼冲|不来后悔|后悔一生|保姆级必打卡|全网最全|无广纯分享|小红书同款|人均\d+吃到撑|冲就完了|必吃榜第一|免费规划师|免费定制行程|私信领取|加微信|加v[:：\s]|联系导游|当地向导推荐|纯玩无购物|零购物纯玩|导游.{0,6}(?:微信|电话|推荐)|(?:美食|酒店|夜景|风景|体验|拍照|吃喝|逛吃|旅行|网红).{0,3}天花板)`,
	)
	dateYMDRe   = regexp.MustCompile(`\b(20\d{2})[-/.年](\d{1,2})(?:[-/.月](\d{1,2}))?`)
	titleYearRe = regexp.MustCompile(`(201\d|202\d)\s*(?:年|最新|攻略|自由行|旅游)`)
)

func extractCandidateHost(rawURL, fallbackTitle string) string {
	for _, cand := range []string{rawURL, fallbackTitle} {
		s := strings.TrimSpace(cand)
		if s == "" {
			continue
		}
		low := strings.ToLower(s)
		if util.ContainsAny(low, opaqueRedirectHosts...) {
			continue
		}
		if strings.Contains(s, "://") {
			if u, err := url.Parse(s); err == nil && u.Hostname() != "" {
				return strings.ToLower(strings.TrimPrefix(u.Hostname(), "www."))
			}
		}
		// Gemini grounding often sets Title directly to the bare domain (e.g. "japan-guide.com").
		if !strings.ContainsAny(s, " \t\n/\\") && strings.Contains(s, ".") {
			return strings.ToLower(strings.TrimPrefix(s, "www."))
		}
	}
	return ""
}

func hostMatchesAny(host string, patterns []string) bool {
	if host == "" {
		return false
	}
	for _, p := range patterns {
		if strings.HasPrefix(p, ".") {
			if strings.HasSuffix(host, p) {
				return true
			}
		} else if strings.HasSuffix(p, ".") {
			if strings.Contains(host, p) {
				return true
			}
		} else if host == p || strings.HasSuffix(host, "."+p) {
			return true
		}
	}
	return false
}

// classifySearchSource scores a web search hit into an authority tier (1=Official .. 5=Farm/Promo)
// so LLM synthesis prioritizes primary sources and explicitly distrusts SEO farms & affiliate fluff.
func classifySearchSource(rawURL, mediaOrTitle, snippet string) (rank int, tag string, isPromo bool) {
	host := extractCandidateHost(rawURL, mediaOrTitle)
	lowURL := strings.ToLower(rawURL)
	lowMeta := strings.ToLower(strings.TrimSpace(mediaOrTitle))
	combined := strings.TrimSpace(mediaOrTitle + " " + snippet)
	isPromo = promoSlopRe.MatchString(combined)

	switch {
	case hostMatchesAny(host, officialHostSuffixes) || hostMatchesAny(host, officialDomains) ||
		util.ContainsAny(lowMeta, officialMediaCues...):
		return sourceRankOfficial, "[T1-官方/权威]", false
	case host == "google.com" && strings.Contains(lowURL, "/maps"),
		hostMatchesAny(host, reviewDomains) || util.ContainsAny(lowMeta, reviewMediaCues...):
		if isPromo {
			return sourceRankOTA, "[T3-社区含推广特征]", true
		}
		return sourceRankReview, "[T2-社区/评分]", false
	case hostMatchesAny(host, farmDomains) || strings.Contains(lowURL, "163.com/dy/") ||
		util.ContainsAny(lowMeta, farmMediaCues...):
		if isPromo {
			return sourceRankFarm, "[⚠️T4-营销/内容农场]", true
		}
		return sourceRankFarm, "[⚠️T4-内容农场/自媒体]", false
	case hostMatchesAny(host, ugcSocialDomains) || util.ContainsAny(lowMeta, ugcSocialMediaCues...):
		if isPromo {
			return sourceRankFarm, "[⚠️T4-社媒软广风险]", true
		}
		return sourceRankOTA, "[T3-社媒UGC需核验]", false
	case hostMatchesAny(host, otaDomains) || util.ContainsAny(lowMeta, otaMediaCues...):
		if isPromo {
			return sourceRankFarm, "[⚠️T4-商业软广风险]", true
		}
		return sourceRankOTA, "[T3-商业攻略/OTA]", false
	case isPromo:
		return sourceRankFarm, "[⚠️T4-疑似营销软文]", true
	default:
		return sourceRankNeutral, "", false
	}
}

// formatSearchSourceTier returns a compact tier label for a single source citation (used by google_search).
func formatSearchSourceTier(rawURL, title, snippet string) string {
	_, tag, _ := classifySearchSource(rawURL, title, snippet)
	return tag
}

// detectSearchStaleness flags search items older than 18 months relative to now.
func detectSearchStaleness(pubDate, title, snippet string, now time.Time) (tag string, staleMonths int) {
	parseYM := func(s string) (int, int, bool) {
		if m := dateYMDRe.FindStringSubmatch(s); len(m) >= 3 {
			y, _ := strconv.Atoi(m[1])
			mo, _ := strconv.Atoi(m[2])
			if y >= 2010 && y <= now.Year()+1 && mo >= 1 && mo <= 12 {
				return y, mo, true
			}
		}
		if len(s) >= 4 {
			if y, err := strconv.Atoi(s[:4]); err == nil && y >= 2010 && y <= now.Year()+1 {
				return y, 6, true
			}
		}
		return 0, 0, false
	}
	y, mo, ok := parseYM(strings.TrimSpace(pubDate))
	if !ok {
		if m := titleYearRe.FindStringSubmatch(title); len(m) >= 2 {
			y, _ = strconv.Atoi(m[1])
			mo, ok = 6, y >= 2010 && y <= now.Year()
		}
	}
	if !ok && snippet != "" {
		if m := titleYearRe.FindStringSubmatch(util.ClipRunes(snippet, 80)); len(m) >= 2 {
			y, _ = strconv.Atoi(m[1])
			mo, ok = 6, y >= 2010 && y <= now.Year()
		}
	}
	if !ok {
		return "", 0
	}
	months := (now.Year()-y)*12 + (int(now.Month()) - mo)
	if months >= 18 {
		if pubDate != "" && dateYMDRe.MatchString(pubDate) {
			return fmt.Sprintf("[⚠️旧闻:%04d-%02d]", y, mo), months
		}
		return fmt.Sprintf("[⚠️旧闻:%04d]", y), months
	}
	return "", 0
}

type scoredSearchItem struct {
	origIdx     int
	title       string
	body        string
	meta        []string
	link        string
	rank        int
	tierTag     string
	staleTag    string
	staleMonths int
}

func sortScoredSearchItems(items []scoredSearchItem) {
	slices.SortStableFunc(items, func(a, b scoredSearchItem) int {
		// Softly demote severely stale (>=24 months) non-official articles by 1 rank bucket.
		ra, rb := a.rank, b.rank
		if a.staleMonths >= 24 && ra > sourceRankOfficial {
			ra++
		}
		if b.staleMonths >= 24 && rb > sourceRankOfficial {
			rb++
		}
		return cmp.Or(cmp.Compare(ra, rb), cmp.Compare(a.origIdx, b.origIdx))
	})
}
