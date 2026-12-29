package parser

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
)

func TestDianpingSSRAndAMapFallback(t *testing.T) {
	var dpHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/shop/900001001":
			dpHits.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!DOCTYPE html><html><head>
				<title>【示例火锅(徐家汇店)】- 大众点评网</title>
				<meta property="og:image" content="https://p1.meituan.net/content/demo_shop.jpg@750w_1e_1l|watermark=0.webp"/>
				<script>window.__xhrCache__ = {
					"GET_//m.dianping.com/wxmapi/shop/shopinfo?{shopUuid#900001001&}":{"statusCode":200,"data":{"code":200,"shopInfo":{"shopId":"900001001","shopName":"示例火锅(徐家汇店)"}}},
					"GET_//m.dianping.com/wxmapi/shop/rankinfo?{shopUuid#900001001&}":{"statusCode":200,"data":{"code":200,"rankInfo":{"rankName":"徐汇区潮汕菜热门榜 · 第1名"}}},
					"GET_//mapi.dianping.com/mapi/base/unify/shop.bin?{shopUuid#900001001&}":{"statusCode":200,"data":{"name":"示例火锅","branchName":"徐家汇店","shopPowerRate":"4.6","avgPrice":151,"categoryName":"潮汕菜","regionName":"徐家汇商圈","address":"徐家汇街道******","bizStatusTime":{"bizStatus":"营业中"},"defaultPic":"http://p1.meituan.net/content/demo_shop.jpg%40750w"}}
				};</script>
			</head><body>
				<div>网友推荐 (269) 355人推荐 236人推荐 招牌虾多士 炒辣蟹 秘制叉烧 菜单(4) 大众点评</div>
			</body></html>`))
		case "/shop/900002002":
			dpHits.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!DOCTYPE html><html><head>
				<title>【大众点评】电话_地址_价格</title>
				<script>window.__xhrCache__ = {
					"GET_//m.dianping.com/wxmapi/shop/shopinfo?{shopUuid#900002002&}":{"statusCode":200,"data":{"code":102,"shopInfo":{}}},
					"GET_//mapi.dianping.com/mapi/base/unify/shop.bin?{shopUuid#900002002&}":{"statusCode":200,"data":{"name":""}}
				};</script>
			</head><body>大众点评</body></html>`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetEndpointForTest("dianping", srv.URL)

	var amapCalls atomic.Int32
	var lastQuery, lastCity string
	svc.SetAMapPOILookup(func(_ context.Context, query, city string) (*AMapPOIInfo, error) {
		amapCalls.Add(1)
		lastQuery, lastCity = query, city
		return &AMapPOIInfo{
			Name:     "示例地中海餐厅(示范街店)",
			Type:     "餐饮服务;外国餐厅;地中海风格菜品",
			Address:  "样例路200号16栋",
			City:     "上海市",
			District: "长宁区",
			Rating:   "4.5",
			Cost:     "117.00",
			OpenTime: "11:00-23:00",
			Tel:      "021-55550202",
			Photos:   []string{"http://store.is.autonavi.com/showpic/demo1.jpg"},
		}, nil
	})

	ctx := context.Background()

	// 1. Tier 1 hit: unified Meituan evoke URL -> Dianping SSR + unmasked card address.
	evokeURL := "https://w.dianping.com/cube/evoke/meituan.html?url=imeituan%3A%2F%2Fwww.meituan.com%2Fmrn%3Fmrn_biz%3Dmeishi%26poiId%3D900001001"
	res, err := svc.Parse(ctx, evokeURL, ParseOptions{
		CardTitle:   "[分享]【示例火锅（徐家汇店）】快来试试这家餐厅吧！",
		CardSummary: "【地址：徐汇区示例路100号2楼】【电话：021-55550101】@美团",
	})
	if err != nil {
		t.Fatalf("Tier 1 dianping parse failed: %v", err)
	}
	if res.Platform != "dianping" || res.Title != "示例火锅(徐家汇店)" || len(res.Images) != 0 {
		t.Fatalf("unexpected dianping SSR result: %+v", res)
	}
	if !strings.Contains(res.Stats, "评分 4.6") || !strings.Contains(res.Stats, "人均¥151") || !strings.Contains(res.Stats, "热门榜") {
		t.Fatalf("missing dianping stats: %q", res.Stats)
	}
	if !strings.Contains(res.Summary, "示例路100号") || !strings.Contains(res.Summary, "招牌虾多士") {
		t.Fatalf("expected unmasked card address + recommended dishes in summary, got %q", res.Summary)
	}
	if res.CoverURL != "https://p1.meituan.net/content/demo_shop.jpg" {
		t.Fatalf("expected cleaned cover URL, got %q", res.CoverURL)
	}
	if amapCalls.Load() != 0 {
		t.Fatalf("expected 0 AMap calls on SSR hit, got %d", amapCalls.Load())
	}

	// 2. Tier 2 fallback: Dianping returns code 102 -> AMap POI lookup succeeds with city inferred from phone area code.
	legacyURL := "https://w.dianping.com/cube/evoke/meituan.html?url=imeituan%3A%2F%2Fwww.meituan.com%2Fmrn%3Fmrn_biz%3Dmeishi%26poiId%3D900002002"
	res2, err := svc.Parse(ctx, legacyURL, ParseOptions{
		CardTitle:   "[分享]【示例地中海餐厅（示范街店）…",
		CardSummary: "【地址：长宁区样例路200号16栋】【电话：021-55550202】@美团",
	})
	if err != nil {
		t.Fatalf("Tier 2 AMap fallback failed: %v", err)
	}
	if res2.Platform != "dianping" || res2.Title != "示例地中海餐厅(示范街店)" || lastCity != "上海" || !strings.Contains(lastQuery, "示例地中海餐厅") {
		t.Fatalf("unexpected AMap fallback result: res=%+v query=%q city=%q", res2, lastQuery, lastCity)
	}
	if !strings.Contains(res2.Stats, "评分 4.5") || !strings.Contains(res2.Stats, "人均¥117") || !strings.Contains(res2.Stats, "地中海风格菜品") {
		t.Fatalf("unexpected AMap stats: %q", res2.Stats)
	}
	if !strings.Contains(res2.Summary, "11:00-23:00") || res2.CoverURL != "https://store.is.autonavi.com/showpic/demo1.jpg" {
		t.Fatalf("unexpected AMap summary/cover: summary=%q cover=%q", res2.Summary, res2.CoverURL)
	}

	// 3. Bare legacy evoke URL with no card hints must fail silently as ErrBlockedBySite (no ICP shell spam).
	bareURL := "https://w.dianping.com/cube/evoke/meituan.html?url=imeituan%3A%2F%2Fwww.meituan.com%2Fmrn%3FpoiId%3D900002002&src=bare"
	if _, err := svc.Parse(ctx, bareURL, ParseOptions{}); !errors.Is(err, ErrBlockedBySite) {
		t.Fatalf("expected ErrBlockedBySite for bare unresolvable evoke URL, got %v", err)
	}
}

func TestXiaoheiheManagedFetchAndCache(t *testing.T) {
	var fetchCalls atomic.Int32
	var fetchedURLs []string

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	svc.SetWebFetch(func(_ context.Context, rawURL string) (string, string, error) {
		fetchCalls.Add(1)
		fetchedURLs = append(fetchedURLs, rawURL)
		return "立即下载小黑盒APP", `1/3

示例肉鸽流派玩法实测

第一关拿到核心遗物后直接转冷却缩减流，第三章实测可以无缝控制BOSS通关。

9.6

示例游戏2

免费

8.2万

昨天23:20

湖南

7小时前

·新疆

需要堆多少冷却才能无缝衔接？

12小时前

·山西

试了一把确实很稳，伤害拉满

暂无更多内容

评论 (已有10条评论)

立即下载小黑盒APP

3亿steam玩家必备应用

小黑盒加速器`, nil
	})

	ctx := context.Background()
	shareURL := "https://api.xiaoheihe.cn/v3/bbs/app/api/web/share?h_camp=link&link_id=demo99887766&new_post_share_style_v2=1"
	res, err := svc.Parse(ctx, shareURL, ParseOptions{CardTitle: "[分享]示例肉鸽流派玩法实测"})
	if err != nil {
		t.Fatalf("Parse xiaoheihe failed: %v", err)
	}
	if res.Platform != "xiaoheihe" || res.CanonicalURL != "https://www.xiaoheihe.cn/app/bbs/link/demo99887766" {
		t.Fatalf("unexpected xiaoheihe platform/canonical: %+v", res)
	}
	if res.Title != "示例肉鸽流派玩法实测" || strings.Contains(res.Title, "立即下载") {
		t.Fatalf("expected cleaned real title, got %q", res.Title)
	}
	if !strings.Contains(res.Stats, "示例游戏2") || !strings.Contains(res.Stats, "10评") {
		t.Fatalf("expected game tag + comment count in stats, got %q", res.Stats)
	}
	if !strings.Contains(res.Summary, "无缝控制BOSS") || strings.Contains(res.Summary, "立即下载小黑盒") || strings.Contains(res.Summary, "小黑盒加速器") {
		t.Fatalf("expected cleaned body without promo footer, got %q", res.Summary)
	}
	if !strings.Contains(res.TopComments, "需要堆多少冷却") {
		t.Fatalf("expected top comments extracted, got %q", res.TopComments)
	}

	// Follow-up deep parse (read_source) on canonical URL must reuse cache with zero extra webFetch calls.
	res2, err := svc.Parse(ctx, res.CanonicalURL, ParseOptions{Deep: true})
	if err != nil || res2.Title != res.Title || fetchCalls.Load() != 1 {
		t.Fatalf("expected cache reuse on deep xiaoheihe parse, calls=%d err=%v", fetchCalls.Load(), err)
	}
	if len(fetchedURLs) != 1 || fetchedURLs[0] != "https://www.xiaoheihe.cn/app/bbs/link/demo99887766" {
		t.Fatalf("expected normalized canonical URL passed to webFetch, got %v", fetchedURLs)
	}

	// Without webFetch configured, xiaoheihe must return ErrBlockedBySite cleanly (never SEO spam).
	svcNoFetch := NewService(Options{Timeout: 5 * time.Second})
	if _, err := svcNoFetch.Parse(ctx, shareURL, ParseOptions{}); !errors.Is(err, ErrBlockedBySite) {
		t.Fatalf("expected ErrBlockedBySite when webFetch is nil, got %v", err)
	}
}

func TestHardenedURLPunctuationShellsAnd403Handling(t *testing.T) {
	// 1. Chinese full-width punctuation must never stick to extracted URLs.
	msg := &model.Message{
		Parts: []model.Part{{
			Kind: model.PartText,
			Text: "看看这个 https://github.com/iMMIQ/fatfish，还有（https://example.com/post/42）！以及 https://pan.baidu.com/s/1abc",
		}},
	}
	links := ExtractURLs(msg, 4, nil, nil)
	if len(links) != 2 {
		t.Fatalf("expected 2 valid links (ignoring pan.baidu.com), got %d: %+v", len(links), links)
	}
	if links[0].URL != "https://github.com/iMMIQ/fatfish" || links[1].URL != "https://example.com/post/42" {
		t.Fatalf("expected clean punctuation-trimmed URLs, got %+v", links)
	}

	// 2. Hardened low-value generic page classifier rejects real production shells.
	shells := [][4]string{
		{"美团", "", "美团 北京三快科技有限公司 备案号：京ICP备10211739号-17A适用年龄16+", "美团 在 美团App 内打开 下载 美团App 美团 北京三快科技有限公司 备案号：京ICP备10211739号-17A"},
		{"美团", "", "美团 北京三快科技有限公司 备案号：京ICP备10211739号-17A适用年龄16+", ""},
		{"小黑盒 - 八千万游戏玩家社区", "小黑盒是专业PC与主机玩家社区，提供Steam史低查询与特惠折扣、Epic喜加一免费领游戏", "小黑盒 - 八千万游戏玩家社区", "小黑盒 - 八千万游戏玩家社区"},
		{"夸克网盘分享", "夸克网盘是夸克推出的一款云服务产品，功能包括云存储", "", ""},
		{"百度网盘 请输入提取码", "百度网盘为您提供文件的网络备份、同步和分享服务", "©2026 Baidu 服务协议 | 权利声明", ""},
		{"某专辑 - QQ音乐-千万正版音乐海量无损曲库", "QQ音乐是腾讯公司推出的一款网络音乐服务产品，海量音乐在线试听", "", ""},
	}
	for _, tc := range shells {
		if !isLowValueGenericPage(tc[0], tc[1], tc[2], tc[3]) {
			t.Fatalf("expected low-value shell rejected: %+v", tc)
		}
	}

	// 3. HTTP 401/403 and non-content /cube/evoke/ redirects map to ErrBlockedBySite.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/zhihu-403":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("403 forbidden"))
		case "/wind-401":
			w.WriteHeader(http.StatusUnauthorized)
		case "/short-evoke":
			http.Redirect(w, r, "/cube/evoke/app.html?url=imeituan%3A%2F%2Fdemo", http.StatusFound)
		case "/cube/evoke/app.html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html><head><title>App</title></head><body>Open App</body></html>"))
		case "/repos/org/rate-limited":
			w.WriteHeader(http.StatusForbidden)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	svc := NewService(Options{AllowHosts: []string{"127.0.0.1"}, Timeout: 5 * time.Second})
	ctx := context.Background()
	for _, p := range []string{"/zhihu-403", "/wind-401", "/short-evoke"} {
		if _, err := svc.Parse(ctx, srv.URL+p, ParseOptions{}); !errors.Is(err, ErrBlockedBySite) {
			t.Fatalf("Parse(%s): expected ErrBlockedBySite, got %v", p, err)
		}
	}

	// 4. QR code scanner filters scan-login and cloud-drive QR codes.
	loginQR := makeQRPNG(t, "https://example.com/aggregation/mini/web-scan-login?ic=ABC", 220, false)
	if got := DecodeQRURLs(loginQR, nil, nil, 2); len(got) != 0 {
		t.Fatalf("expected web-scan-login QR URL to be ignored, got %+v", got)
	}
	weiyunQR := makeQRPNG(t, "https://sharechain.qq.com/abcdef123456", 220, false)
	if got := DecodeQRURLs(weiyunQR, nil, nil, 2); len(got) != 0 {
		t.Fatalf("expected sharechain.qq.com QR URL to be ignored, got %+v", got)
	}
}
