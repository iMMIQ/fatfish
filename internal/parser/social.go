package parser

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"

	"github.com/iMMIQ/fatfish/internal/netutil"
)

const defaultMobileUA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1"

// --- Site Matchers for Domestic Social & Media Platforms ---

var (
	douyinIDRe         = regexp.MustCompile(`/(?:video|note|slides|share/video|share/note)/(\d{10,25})`)
	douyinMetaAuthorRe = regexp.MustCompile(`-\s*([^-]+?)于(\d{8})发布在抖音(?:，已经收获了([^个，。]+?)个喜欢)?`)
	xhsNoteIDRe        = regexp.MustCompile(`/(?:explore|discovery/item|user/profile/[^/]+)/([0-9a-zA-Z]{16,32})`)
	xhsTopicTagEndRe   = regexp.MustCompile(`\[话题\]#?`)
	weiboStatusRe      = regexp.MustCompile(`^/(?:\d+/)?(?:detail|status|statuses)/([0-9A-Za-z]+)`)
	weiboUserBidRe     = regexp.MustCompile(`^/\d+/([0-9A-Za-z]{6,20})(?:/|$)`)
	ksPhotoIDRe        = regexp.MustCompile(`/(?:short-video|photo|fw/photo)/([0-9A-Za-z_-]+)`)
	neteaseSongRe      = regexp.MustCompile(`/song/(\d+)`)
)

func matchDouyin(host, urlPath string) bool {
	if host == "v.douyin.com" {
		return true
	}
	if host == "douyin.com" || strings.HasSuffix(host, ".douyin.com") ||
		host == "iesdouyin.com" || strings.HasSuffix(host, ".iesdouyin.com") {
		return douyinIDRe.MatchString(urlPath) || strings.Contains(urlPath, "/video") || strings.Contains(urlPath, "/note") || strings.Contains(urlPath, "/user") || strings.Contains(urlPath, "/discover")
	}
	return false
}

func matchXiaohongshu(host, urlPath string) bool {
	if host == "xhslink.com" || host == "xhslink.cn" {
		return true
	}
	if host == "xiaohongshu.com" || strings.HasSuffix(host, ".xiaohongshu.com") {
		return xhsNoteIDRe.MatchString(urlPath)
	}
	return false
}

func matchWeibo(host, urlPath string) bool {
	switch host {
	case "weibo.com", "www.weibo.com", "m.weibo.cn", "weibo.cn":
		return weiboStatusRe.MatchString(urlPath) || weiboUserBidRe.MatchString(urlPath)
	default:
		return false
	}
}

func matchKuaishou(host, urlPath string) bool {
	if host == "v.kuaishou.com" {
		return true
	}
	if host == "kuaishou.com" || strings.HasSuffix(host, ".kuaishou.com") || strings.HasSuffix(host, ".chenzhongtech.com") {
		return ksPhotoIDRe.MatchString(urlPath) || strings.Contains(urlPath, "photo")
	}
	return false
}

func matchNetease(host, urlPath string) bool {
	if host == "music.163.com" || host == "y.music.163.com" {
		return strings.Contains(urlPath, "/song") || strings.Contains(urlPath, "/m/song")
	}
	return false
}

// --- 1. Douyin Extractor (iesdouyin _ROUTER_DATA, watermark-free MP4 + image slides) ---

func (s *Service) extractDouyin(ctx context.Context, cli *http.Client, u *url.URL, targetURL, cookie string) (*Result, error) {
	awemeID := ""
	isNote := strings.Contains(strings.ToLower(u.Path), "/note/") || strings.Contains(strings.ToLower(u.Path), "/slides/")
	if m := douyinIDRe.FindStringSubmatch(u.Path); len(m) >= 2 {
		awemeID = m[1]
	}
	if awemeID == "" {
		if mid := strings.TrimSpace(u.Query().Get("modal_id")); isDigits(mid) && len(mid) >= 10 {
			awemeID = mid
		}
	}
	if awemeID == "" {
		return s.extractGenericHTML(ctx, cli, targetURL, false)
	}

	s.mu.RLock()
	shareBase := strings.TrimRight(s.douyinShareBase, "/")
	s.mu.RUnlock()
	if shareBase == "" {
		shareBase = "https://www.iesdouyin.com"
	}

	sharePath := "/share/video/" + awemeID + "/"
	if isNote {
		sharePath = "/share/slides/" + awemeID + "/"
	}
	headers := map[string]string{
		"User-Agent":      defaultMobileUA,
		"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		"Accept-Language": "zh-CN,zh;q=0.9",
		"Referer":         shareBase + "/",
	}
	if cookie != "" {
		headers["Cookie"] = cookie
	}

	body, ct, code, err := netutil.FetchLimited(ctx, cli, shareBase+sharePath, 4<<20, headers)
	if (err != nil || code >= 400) && isNote {
		// Retry standard video share path if /share/slides fails.
		body, ct, code, err = netutil.FetchLimited(ctx, cli, shareBase+"/share/video/"+awemeID+"/", 4<<20, headers)
	}
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("douyin share HTTP %d", code)
	}

	htmlStr := decodeHTMLToUTF8(body, ct)
	rawJSON, ok := extractAssignedJSON(htmlStr, "window._ROUTER_DATA")
	if !ok {
		if fbRes, ferr := s.extractDouyinSSRFallback(ctx, cli, shareBase+sharePath, awemeID, isNote); ferr == nil && fbRes != nil {
			return fbRes, nil
		}
		return nil, ErrBlockedBySite
	}

	var router struct {
		LoaderData map[string]json.RawMessage `json:"loaderData"`
	}
	if err := json.Unmarshal([]byte(rawJSON), &router); err != nil {
		return nil, ErrEmptyContent
	}

	type dyURLList struct {
		URLList []string `json:"url_list"`
	}
	type dyItem struct {
		AwemeID    string `json:"aweme_id"`
		Desc       string `json:"desc"`
		CreateTime int64  `json:"create_time"`
		Duration   int    `json:"duration"`
		Author     struct {
			Nickname string `json:"nickname"`
		} `json:"author"`
		Statistics struct {
			DiggCount    int `json:"digg_count"`
			CommentCount int `json:"comment_count"`
			ShareCount   int `json:"share_count"`
			CollectCount int `json:"collect_count"`
		} `json:"statistics"`
		Images []struct {
			URLList []string `json:"url_list"`
			Width   int      `json:"width"`
			Height  int      `json:"height"`
		} `json:"images"`
		Video struct {
			PlayAddr dyURLList `json:"play_addr"`
			Cover    dyURLList `json:"cover"`
			Duration int       `json:"duration"`
			Width    int       `json:"width"`
			Height   int       `json:"height"`
		} `json:"video"`
		Music struct {
			Title   string    `json:"title"`
			Author  string    `json:"author"`
			PlayURL dyURLList `json:"play_url"`
		} `json:"music"`
	}

	var item *dyItem
	for k, raw := range router.LoaderData {
		lk := strings.ToLower(k)
		if !strings.Contains(lk, "video") && !strings.Contains(lk, "note") && !strings.Contains(lk, "slides") {
			continue
		}
		var page struct {
			VideoInfoRes struct {
				ItemList []dyItem `json:"item_list"`
			} `json:"videoInfoRes"`
		}
		if json.Unmarshal(raw, &page) == nil && len(page.VideoInfoRes.ItemList) > 0 {
			it := page.VideoInfoRes.ItemList[0]
			item = &it
			break
		}
	}
	if item == nil {
		// Fallback: Douyin removed videoInfoRes from anonymous mobile SSR _ROUTER_DATA;
		// retry with standard preview crawler UA to extract title, author, publish date, stats, and cover card.
		if fbRes, ferr := s.extractDouyinSSRFallback(ctx, cli, shareBase+sharePath, awemeID, isNote); ferr == nil && fbRes != nil {
			return fbRes, nil
		}
		return nil, ErrBlockedBySite
	}

	desc := collapseSpaces(item.Desc)
	author := strings.TrimSpace(item.Author.Nickname)
	durMs := item.Duration
	if durMs <= 0 {
		durMs = item.Video.Duration
	}
	durSec := durMs / 1000

	var statSegs []string
	if len(item.Images) > 0 {
		statSegs = append(statSegs, fmt.Sprintf("图文 %d张", len(item.Images)))
	} else if durSec > 0 {
		statSegs = append(statSegs, "时长 "+formatDuration(durSec))
	}
	if item.Statistics.DiggCount > 0 {
		statSegs = append(statSegs, formatCountCN(item.Statistics.DiggCount)+"赞")
	}
	if item.Statistics.CommentCount > 0 {
		statSegs = append(statSegs, formatCountCN(item.Statistics.CommentCount)+"评")
	}
	if item.Statistics.CollectCount > 0 {
		statSegs = append(statSegs, formatCountCN(item.Statistics.CollectCount)+"藏")
	}
	if item.Statistics.ShareCount > 0 {
		statSegs = append(statSegs, formatCountCN(item.Statistics.ShareCount)+"转")
	}
	stats := strings.Join(statSegs, " · ")

	pubStr := ""
	if item.CreateTime > 0 {
		pubStr = time.Unix(item.CreateTime, 0).Format("2006-01-02")
	}

	mediaHeaders := map[string]string{
		"User-Agent": defaultMobileUA,
		"Referer":    "https://www.iesdouyin.com/",
	}

	var images []MediaAsset
	var video *MediaAsset
	var audio *MediaAsset
	coverURL := ""

	if len(item.Images) > 0 {
		for i, im := range item.Images {
			if i >= 9 {
				break
			}
			if uStr := pickPreferredImageURL(im.URLList); uStr != "" {
				if coverURL == "" {
					coverURL = uStr
				}
				images = append(images, MediaAsset{
					Kind:    MediaImage,
					URL:     uStr,
					Headers: cloneMap(mediaHeaders),
					Width:   im.Width,
					Height:  im.Height,
				})
			}
		}
		if len(item.Music.PlayURL.URLList) > 0 && strings.TrimSpace(item.Music.PlayURL.URLList[0]) != "" {
			audio = &MediaAsset{
				Kind:    MediaAudio,
				URL:     strings.TrimSpace(item.Music.PlayURL.URLList[0]),
				Headers: cloneMap(mediaHeaders),
			}
		}
	} else if len(item.Video.PlayAddr.URLList) > 0 {
		rawPlay := strings.TrimSpace(item.Video.PlayAddr.URLList[0])
		if rawPlay != "" {
			// Watermark-free stream trick: replace /playwm/ with /play/.
			playURL := strings.Replace(rawPlay, "/playwm/", "/play/", 1)
			playURL = strings.Replace(playURL, "playwm", "play", 1)
			video = &MediaAsset{
				Kind:    MediaVideo,
				URL:     playURL,
				Headers: cloneMap(mediaHeaders),
				Width:   item.Video.Width,
				Height:  item.Video.Height,
			}
		}
	}
	if coverURL == "" && len(item.Video.Cover.URLList) > 0 {
		coverURL = strings.TrimSpace(item.Video.Cover.URLList[0])
	}

	title := clipRunesCompact(desc, 60)
	if title == "" {
		if author != "" {
			title = author + " 的抖音作品"
		} else {
			title = "抖音作品 " + awemeID
		}
	}

	canon := "https://www.douyin.com/video/" + awemeID
	if len(images) > 0 {
		canon = "https://www.douyin.com/note/" + awemeID
	}

	var raw strings.Builder
	fmt.Fprintf(&raw, "Douyin %s\nAuthor: %s\nStats: %s\n", awemeID, author, stats)
	if pubStr != "" {
		fmt.Fprintf(&raw, "Published: %s\n", pubStr)
	}
	if item.Music.Title != "" {
		fmt.Fprintf(&raw, "Music: %s\n", item.Music.Title)
	}
	if desc != "" {
		fmt.Fprintf(&raw, "\nContent:\n%s\n", desc)
	}

	return &Result{
		Platform:     "douyin",
		CanonicalURL: canon,
		Title:        title,
		Author:       author,
		PublishedAt:  pubStr,
		Stats:        stats,
		Summary:      clipRunesCompact(desc, 300),
		RawText:      strings.TrimSpace(raw.String()),
		CoverURL:     coverURL,
		CoverHeaders: mediaHeaders,
		Images:       images,
		Video:        video,
		Audio:        audio,
		DurationSec:  durSec,
	}, nil
}

func (s *Service) extractDouyinSSRFallback(ctx context.Context, cli *http.Client, shareURL, awemeID string, isNote bool) (*Result, error) {
	headers := map[string]string{
		"User-Agent":      "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
		"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		"Accept-Language": "zh-CN,zh;q=0.9",
	}
	body, ct, code, err := netutil.FetchLimited(ctx, cli, shareURL, 4<<20, headers)
	if err != nil || code >= 400 || len(body) == 0 {
		return nil, ErrBlockedBySite
	}
	htmlStr := decodeHTMLToUTF8(body, ct)
	doc, derr := goquery.NewDocumentFromReader(strings.NewReader(htmlStr))
	if derr != nil {
		return nil, ErrBlockedBySite
	}

	rawTitle := metaContent(doc, "lark:url:video_title", "og:title")
	if rawTitle == "" {
		rawTitle = cleanMetaText(doc.Find("title").First().Text())
	}
	title := strings.TrimSpace(strings.TrimSuffix(rawTitle, " - 抖音"))
	title = strings.TrimSpace(strings.TrimSuffix(title, "-抖音"))
	if title == "" || strings.HasPrefix(title, "在抖音记录美好生活") || strings.HasPrefix(title, "抖音-记录美好生活") || isBlockedPageTitle(title) {
		return nil, ErrBlockedBySite
	}

	metaDesc := metaContent(doc, "description", "og:description")
	author := ""
	pubStr := ""
	var statSegs []string
	if m := douyinMetaAuthorRe.FindStringSubmatch(metaDesc); len(m) >= 3 {
		author = strings.TrimSpace(m[1])
		d8 := m[2]
		if len(d8) == 8 {
			pubStr = d8[:4] + "-" + d8[4:6] + "-" + d8[6:8]
		}
		if len(m) >= 4 && strings.TrimSpace(m[3]) != "" {
			statSegs = append(statSegs, strings.TrimSpace(m[3])+"赞")
		}
	}

	coverURL := normalizeHTTPS(metaURLContent(doc, "lark:url:video_cover_image_url", "og:image"))
	coverHeaders := map[string]string{
		"User-Agent": defaultBrowserUA,
		"Referer":    "https://www.douyin.com/",
	}

	canon := "https://www.douyin.com/video/" + awemeID
	if isNote {
		canon = "https://www.douyin.com/note/" + awemeID
	}
	stats := strings.Join(statSegs, " · ")

	summary := title
	if idx := strings.Index(metaDesc, " - "); idx > 0 {
		if d := strings.TrimSpace(metaDesc[:idx]); d != "" {
			summary = d
		}
	}

	var raw strings.Builder
	fmt.Fprintf(&raw, "Douyin %s\nTitle: %s\n", awemeID, title)
	if author != "" {
		fmt.Fprintf(&raw, "Author: %s\n", author)
	}
	if pubStr != "" {
		fmt.Fprintf(&raw, "Published: %s\n", pubStr)
	}
	if stats != "" {
		fmt.Fprintf(&raw, "Stats: %s\n", stats)
	}
	if metaDesc != "" {
		fmt.Fprintf(&raw, "\nDescription:\n%s\n", metaDesc)
	}

	return &Result{
		Platform:     "douyin",
		CanonicalURL: canon,
		Title:        clipRunesCompact(title, 60),
		Author:       author,
		PublishedAt:  pubStr,
		Stats:        stats,
		Summary:      clipRunesCompact(summary, 300),
		RawText:      strings.TrimSpace(raw.String()),
		CoverURL:     coverURL,
		CoverHeaders: coverHeaders,
	}, nil
}

// --- 2. Xiaohongshu Extractor (Mobile SSR noteData + PC noteDetailMap, preserves xsec_token, multi-image + video) ---

func (s *Service) extractXiaohongshu(ctx context.Context, cli *http.Client, u *url.URL, targetURL, cookie string) (*Result, error) {
	noteID := ""
	if m := xhsNoteIDRe.FindStringSubmatch(u.Path); len(m) >= 2 {
		noteID = m[1]
	}

	// Xiaohongshu redirects desktop UAs on /discovery/item/... to /login, whereas mobile Safari UA
	// serves full SSR noteData (title, desc, author, stats, imageList, video stream) without login.
	ua := defaultMobileUA
	headers := map[string]string{
		"User-Agent":      ua,
		"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		"Accept-Language": "zh-CN,zh;q=0.9",
		"Referer":         "https://www.xiaohongshu.com/",
	}
	if cookie != "" {
		headers["Cookie"] = cookie
	}

	body, ct, code, err := netutil.FetchLimited(ctx, cli, targetURL, 5<<20, headers)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("xiaohongshu HTTP %d", code)
	}
	htmlStr := decodeHTMLToUTF8(body, ct)

	xhsImgHeaders := map[string]string{
		"User-Agent": defaultMobileUA,
		"Referer":    "https://www.xiaohongshu.com/",
	}

	if rawJSON, ok := extractAssignedJSON(htmlStr, "window.__INITIAL_STATE__"); ok {
		cleanJSON := replaceJSUndefinedWithNull(rawJSON)
		if res := parseXiaohongshuState(cleanJSON, noteID, xhsImgHeaders); res != nil {
			return res, nil
		}
	}

	// If an authenticated PC cookie was configured and mobile SSR returned empty, retry with desktop UA.
	if cookie != "" {
		pcHeaders := cloneMap(headers)
		pcHeaders["User-Agent"] = defaultBrowserUA
		if pcBody, pcCT, pcCode, pcErr := netutil.FetchLimited(ctx, cli, targetURL, 5<<20, pcHeaders); pcErr == nil && pcCode < 400 {
			pcHTML := decodeHTMLToUTF8(pcBody, pcCT)
			if rawJSON, ok := extractAssignedJSON(pcHTML, "window.__INITIAL_STATE__"); ok {
				cleanJSON := replaceJSUndefinedWithNull(rawJSON)
				if res := parseXiaohongshuState(cleanJSON, noteID, xhsImgHeaders); res != nil {
					return res, nil
				}
			}
			htmlStr = pcHTML
		}
	}

	// Fallback to OG meta tags when page contains real note metadata (not login/slogan shell).
	doc, derr := goquery.NewDocumentFromReader(strings.NewReader(htmlStr))
	if derr != nil {
		return nil, ErrBlockedBySite
	}
	title := strings.TrimSuffix(metaContent(doc, "og:title"), " - 小红书")
	desc := metaContent(doc, "og:description", "description")
	ogImg := normalizeHTTPS(metaURLContent(doc, "og:image"))
	if isBlockedPageTitle(title) || isLowValueGenericPage(title, desc, "") {
		return nil, ErrBlockedBySite
	}
	if title == "" && desc == "" {
		return nil, ErrBlockedBySite
	}
	canon := CanonicalizeURL(targetURL)
	if noteID != "" {
		canon = "https://www.xiaohongshu.com/explore/" + noteID
	}
	var images []MediaAsset
	if ogImg != "" {
		images = append(images, MediaAsset{Kind: MediaImage, URL: ogImg, Headers: cloneMap(xhsImgHeaders)})
	}
	return &Result{
		Platform:     "xiaohongshu",
		CanonicalURL: canon,
		Title:        clipRunesCompact(title, 90),
		Summary:      clipRunesCompact(desc, 300),
		RawText:      fmt.Sprintf("Xiaohongshu Note %s\nTitle: %s\n\n%s", noteID, title, desc),
		CoverURL:     ogImg,
		CoverHeaders: xhsImgHeaders,
		Images:       images,
	}, nil
}

func parseXiaohongshuState(cleanJSON, hintNoteID string, mediaHeaders map[string]string) *Result {
	type xhsNote struct {
		NoteID     string `json:"noteId"`
		Type       string `json:"type"` // "normal" | "video"
		Title      string `json:"title"`
		Desc       string `json:"desc"`
		Time       int64  `json:"time"`
		IPLocation string `json:"ipLocation"`
		User       struct {
			Nickname  string `json:"nickname"`
			NickName  string `json:"nickName"` // Mobile SSR uses camelCase nickName
		} `json:"user"`
		InteractInfo struct {
			LikedCount     any `json:"likedCount"`
			CollectedCount any `json:"collectedCount"`
			CommentCount   any `json:"commentCount"`
			ShareCount     any `json:"shareCount"`
		} `json:"interactInfo"`
		TagList []struct {
			Name string `json:"name"`
		} `json:"tagList"`
		Cover struct {
			URLDefault string `json:"urlDefault"`
			URLPre     string `json:"urlPre"`
			URL        string `json:"url"`
		} `json:"cover"`
		ImageList []struct {
			URLDefault string `json:"urlDefault"`
			URLPre     string `json:"urlPre"`
			URL        string `json:"url"`
			Width      int    `json:"width"`
			Height     int    `json:"height"`
			LivePhoto  bool   `json:"livePhoto"`
		} `json:"imageList"`
		Video struct {
			Capa struct {
				Duration int `json:"duration"`
			} `json:"capa"`
			Consumer struct {
				OriginVideoKey string `json:"originVideoKey"`
			} `json:"consumer"`
			Media struct {
				Video struct {
					Duration int `json:"duration"`
				} `json:"video"`
				Stream struct {
					H264 []struct {
						MasterURL     string `json:"masterUrl"`
						Width         int    `json:"width"`
						Height        int    `json:"height"`
						VideoDuration int    `json:"videoDuration"` // milliseconds in mobile SSR
					} `json:"h264"`
					H265 []struct {
						MasterURL     string `json:"masterUrl"`
						Width         int    `json:"width"`
						Height        int    `json:"height"`
						VideoDuration int    `json:"videoDuration"`
					} `json:"h265"`
				} `json:"stream"`
			} `json:"media"`
		} `json:"video"`
	}

	var state struct {
		Note struct {
			NoteDetailMap map[string]struct {
				Note xhsNote `json:"note"`
			} `json:"noteDetailMap"`
			Note xhsNote `json:"note"`
		} `json:"note"`
		NoteData struct {
			Data struct {
				NoteData xhsNote `json:"noteData"`
			} `json:"data"`
			NoteData xhsNote `json:"noteData"`
		} `json:"noteData"`
	}
	if err := json.Unmarshal([]byte(cleanJSON), &state); err != nil {
		return nil
	}

	hasNoteContent := func(n xhsNote) bool {
		return strings.TrimSpace(n.Title) != "" ||
			strings.TrimSpace(n.Desc) != "" ||
			len(n.ImageList) > 0 ||
			len(n.Video.Media.Stream.H264) > 0 ||
			len(n.Video.Media.Stream.H265) > 0 ||
			strings.TrimSpace(n.Video.Consumer.OriginVideoKey) != ""
	}

	var note *xhsNote
	// 1. Mobile SSR schema: window.__INITIAL_STATE__.noteData.data.noteData
	if hasNoteContent(state.NoteData.Data.NoteData) {
		n := state.NoteData.Data.NoteData
		note = &n
	} else if hasNoteContent(state.NoteData.NoteData) {
		n := state.NoteData.NoteData
		note = &n
	}
	// 2. PC SSR schema: window.__INITIAL_STATE__.note.noteDetailMap[id].note
	if note == nil && hintNoteID != "" {
		if ent, ok := state.Note.NoteDetailMap[hintNoteID]; ok && hasNoteContent(ent.Note) {
			n := ent.Note
			note = &n
		}
	}
	if note == nil {
		for _, ent := range state.Note.NoteDetailMap {
			if hasNoteContent(ent.Note) {
				n := ent.Note
				note = &n
				break
			}
		}
	}
	if note == nil && hasNoteContent(state.Note.Note) {
		n := state.Note.Note
		note = &n
	}
	if note == nil {
		return nil
	}

	nid := strings.TrimSpace(note.NoteID)
	if nid == "" {
		nid = hintNoteID
	}
	title := cleanXHSText(note.Title)
	desc := cleanXHSText(note.Desc)
	author := firstNonEmpty(note.User.NickName, note.User.Nickname)

	durSec := note.Video.Capa.Duration
	if durSec <= 0 {
		durSec = note.Video.Media.Video.Duration
	}
	if durSec <= 0 && len(note.Video.Media.Stream.H264) > 0 && note.Video.Media.Stream.H264[0].VideoDuration > 0 {
		durSec = note.Video.Media.Stream.H264[0].VideoDuration / 1000
	}
	if durSec <= 0 && len(note.Video.Media.Stream.H265) > 0 && note.Video.Media.Stream.H265[0].VideoDuration > 0 {
		durSec = note.Video.Media.Stream.H265[0].VideoDuration / 1000
	}

	var statSegs []string
	if note.Type == "video" {
		if durSec > 0 {
			statSegs = append(statSegs, "视频 "+formatDuration(durSec))
		} else {
			statSegs = append(statSegs, "视频")
		}
	} else if len(note.ImageList) > 0 {
		statSegs = append(statSegs, fmt.Sprintf("图文 %d张", len(note.ImageList)))
	}
	if v := formatFlexCountCN(note.InteractInfo.LikedCount); v != "" {
		statSegs = append(statSegs, v+"赞")
	}
	if v := formatFlexCountCN(note.InteractInfo.CollectedCount); v != "" {
		statSegs = append(statSegs, v+"藏")
	}
	if v := formatFlexCountCN(note.InteractInfo.CommentCount); v != "" {
		statSegs = append(statSegs, v+"评")
	}
	if note.IPLocation != "" {
		statSegs = append(statSegs, "IP:"+note.IPLocation)
	}
	stats := strings.Join(statSegs, " · ")

	pubStr := ""
	if note.Time > 0 {
		ts := note.Time
		if ts > 1e12 {
			ts /= 1000
		}
		pubStr = time.Unix(ts, 0).Format("2006-01-02")
	}

	var images []MediaAsset
	coverURL := normalizeHTTPS(firstNonEmpty(note.Cover.URLDefault, note.Cover.URLPre, note.Cover.URL))
	for i, im := range note.ImageList {
		if i >= 9 {
			break
		}
		uStr := firstNonEmpty(im.URLDefault, im.URLPre, im.URL)
		uStr = normalizeHTTPS(uStr)
		if uStr == "" {
			continue
		}
		if coverURL == "" {
			coverURL = uStr
		}
		images = append(images, MediaAsset{
			Kind:    MediaImage,
			URL:     uStr,
			Headers: cloneMap(mediaHeaders),
			Width:   im.Width,
			Height:  im.Height,
		})
	}

	var video *MediaAsset
	if note.Type == "video" || len(note.Video.Media.Stream.H264) > 0 || len(note.Video.Media.Stream.H265) > 0 || note.Video.Consumer.OriginVideoKey != "" {
		vidURL := ""
		vw, vh := 0, 0
		if len(note.Video.Media.Stream.H264) > 0 && strings.TrimSpace(note.Video.Media.Stream.H264[0].MasterURL) != "" {
			s0 := note.Video.Media.Stream.H264[0]
			vidURL = normalizeHTTPS(s0.MasterURL)
			vw, vh = s0.Width, s0.Height
		} else if len(note.Video.Media.Stream.H265) > 0 && strings.TrimSpace(note.Video.Media.Stream.H265[0].MasterURL) != "" {
			s0 := note.Video.Media.Stream.H265[0]
			vidURL = normalizeHTTPS(s0.MasterURL)
			vw, vh = s0.Width, s0.Height
		} else if key := strings.TrimSpace(note.Video.Consumer.OriginVideoKey); key != "" {
			vidURL = "https://sns-video-bd.xhscdn.com/" + strings.TrimLeft(key, "/")
		}
		if vidURL != "" {
			video = &MediaAsset{
				Kind:    MediaVideo,
				URL:     vidURL,
				Headers: cloneMap(mediaHeaders),
				Width:   vw,
				Height:  vh,
			}
		}
	}

	if title == "" {
		title = clipRunesCompact(collapseSpaces(desc), 50)
	}
	var tags []string
	for i, t := range note.TagList {
		if i >= 6 {
			break
		}
		if nm := strings.TrimSpace(t.Name); nm != "" {
			tags = append(tags, "#"+nm)
		}
	}

	var raw strings.Builder
	fmt.Fprintf(&raw, "Xiaohongshu Note %s\nTitle: %s\nAuthor: %s\nStats: %s\n", nid, title, author, stats)
	if pubStr != "" {
		fmt.Fprintf(&raw, "Published: %s\n", pubStr)
	}
	if len(tags) > 0 {
		fmt.Fprintf(&raw, "Tags: %s\n", strings.Join(tags, " "))
	}
	if desc != "" {
		fmt.Fprintf(&raw, "\nContent:\n%s\n", clipRunesCompact(desc, 6000))
	}

	canon := "https://www.xiaohongshu.com/explore/" + nid
	if nid == "" {
		canon = ""
	}
	return &Result{
		Platform:     "xiaohongshu",
		CanonicalURL: canon,
		Title:        title,
		Author:       author,
		PublishedAt:  pubStr,
		Stats:        stats,
		Summary:      clipRunesCompact(collapseSpaces(desc), 300),
		RawText:      strings.TrimSpace(raw.String()),
		CoverURL:     coverURL,
		CoverHeaders: mediaHeaders,
		Images:       images,
		Video:        video,
		DurationSec:  durSec,
	}
}

func cleanXHSText(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = xhsTopicTagEndRe.ReplaceAllString(s, " ")
	return collapseSpaces(s)
}

// --- 3. Weibo Extractor (m.weibo.cn/statuses/show JSON, repost chain + 9-grid images + video) ---

func (s *Service) extractWeibo(ctx context.Context, cli *http.Client, u *url.URL, targetURL, cookie string) (*Result, error) {
	id := ""
	if m := weiboStatusRe.FindStringSubmatch(u.Path); len(m) >= 2 {
		id = m[1]
	} else if m := weiboUserBidRe.FindStringSubmatch(u.Path); len(m) >= 2 {
		cand := strings.ToLower(strings.TrimSpace(m[1]))
		switch cand {
		case "detail", "status", "statuses", "profile", "home":
		default:
			id = m[1]
		}
	}
	if id == "" {
		return s.extractGenericHTML(ctx, cli, targetURL, false)
	}

	s.mu.RLock()
	wbBase := strings.TrimRight(s.weiboMobileBase, "/")
	s.mu.RUnlock()
	if wbBase == "" {
		wbBase = "https://m.weibo.cn"
	}

	apiURL := wbBase + "/statuses/show?id=" + url.QueryEscape(id)
	headers := map[string]string{
		"User-Agent":       defaultMobileUA,
		"Accept":           "application/json, text/plain, */*",
		"Referer":          wbBase + "/detail/" + id,
		"X-Requested-With": "XMLHttpRequest",
		"MWeibo-Pwa":       "1",
	}
	if cookie != "" {
		headers["Cookie"] = cookie
	}

	body, _, code, err := netutil.FetchLimited(ctx, cli, apiURL, 3<<20, headers)
	if err != nil || code >= 400 {
		return nil, fmt.Errorf("weibo HTTP %d: %v", code, err)
	}

	type wbStatus struct {
		ID         string `json:"id"`
		Bid        string `json:"bid"`
		Mid        string `json:"mid"`
		CreatedAt  string `json:"created_at"`
		Text       string `json:"text"`
		RegionName string `json:"region_name"`
		LongText   *struct {
			LongTextContent string `json:"longTextContent"`
		} `json:"longText"`
		User struct {
			ScreenName string `json:"screen_name"`
		} `json:"user"`
		RepostsCount   int `json:"reposts_count"`
		CommentsCount  int `json:"comments_count"`
		AttitudesCount int `json:"attitudes_count"`
		Pics           []struct {
			URL   string `json:"url"`
			Large struct {
				URL string `json:"url"`
			} `json:"large"`
		} `json:"pics"`
		PageInfo *struct {
			Type    string `json:"type"`
			Title   string `json:"title"`
			PagePic struct {
				URL string `json:"url"`
			} `json:"page_pic"`
			MediaInfo *struct {
				Mp4720p     string  `json:"mp4_720p_mp4"`
				StreamURLHD string  `json:"stream_url_hd"`
				Mp4HD       string  `json:"mp4_hd_url"`
				StreamURL   string  `json:"stream_url"`
				Mp4SD       string  `json:"mp4_sd_url"`
				Duration    float64 `json:"duration"`
			} `json:"media_info"`
		} `json:"page_info"`
		RetweetedStatus *wbStatus `json:"retweeted_status"`
	}

	var resp struct {
		OK   int      `json:"ok"`
		Data wbStatus `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.OK != 1 {
		return nil, ErrBlockedBySite
	}

	wbImgHeaders := map[string]string{
		"User-Agent": defaultMobileUA,
		"Referer":    "https://m.weibo.cn/",
	}

	var buildStatus func(st *wbStatus, depth int) *Result
	buildStatus = func(st *wbStatus, depth int) *Result {
		if st == nil || depth > 2 {
			return nil
		}
		rawBody := st.Text
		if st.LongText != nil && strings.TrimSpace(st.LongText.LongTextContent) != "" {
			rawBody = st.LongText.LongTextContent
		}
		cleanBody := cleanWeiboHTMLText(rawBody)
		author := strings.TrimSpace(st.User.ScreenName)

		var images []MediaAsset
		coverURL := ""
		for i, pic := range st.Pics {
			if i >= 9 {
				break
			}
			uStr := normalizeHTTPS(firstNonEmpty(pic.Large.URL, pic.URL))
			if uStr == "" {
				continue
			}
			if coverURL == "" {
				coverURL = uStr
			}
			images = append(images, MediaAsset{
				Kind:    MediaImage,
				URL:     uStr,
				Headers: cloneMap(wbImgHeaders),
			})
		}

		var video *MediaAsset
		durSec := 0
		if st.PageInfo != nil {
			if coverURL == "" && strings.TrimSpace(st.PageInfo.PagePic.URL) != "" {
				coverURL = normalizeHTTPS(st.PageInfo.PagePic.URL)
			}
			if mi := st.PageInfo.MediaInfo; mi != nil {
				vURL := normalizeHTTPS(firstNonEmpty(mi.Mp4720p, mi.StreamURLHD, mi.Mp4HD, mi.StreamURL, mi.Mp4SD))
				if vURL != "" {
					video = &MediaAsset{
						Kind:    MediaVideo,
						URL:     vURL,
						Headers: cloneMap(wbImgHeaders),
					}
					durSec = int(mi.Duration)
				}
			}
		}

		var statSegs []string
		if len(images) > 0 {
			statSegs = append(statSegs, fmt.Sprintf("%d图", len(images)))
		}
		if video != nil {
			if durSec > 0 {
				statSegs = append(statSegs, "视频 "+formatDuration(durSec))
			} else {
				statSegs = append(statSegs, "视频")
			}
		}
		if st.AttitudesCount > 0 {
			statSegs = append(statSegs, formatCountCN(st.AttitudesCount)+"赞")
		}
		if st.CommentsCount > 0 {
			statSegs = append(statSegs, formatCountCN(st.CommentsCount)+"评")
		}
		if st.RepostsCount > 0 {
			statSegs = append(statSegs, formatCountCN(st.RepostsCount)+"转")
		}
		if reg := strings.TrimPrefix(strings.TrimSpace(st.RegionName), "发布于 "); reg != "" {
			statSegs = append(statSegs, reg)
		}
		stats := strings.Join(statSegs, " · ")

		var repost *Result
		fullText := cleanBody
		if st.RetweetedStatus != nil && depth < 1 {
			repost = buildStatus(st.RetweetedStatus, depth+1)
			if repost != nil {
				if repost.Summary != "" {
					fullText = strings.TrimSpace(fullText + fmt.Sprintf("\n[转发 @%s]: %s", repost.Author, repost.Summary))
				}
				if len(images) == 0 && len(repost.Images) > 0 {
					images = repost.Images
				}
				if video == nil && repost.Video != nil {
					video = repost.Video
					durSec = repost.DurationSec
				}
				if coverURL == "" && repost.CoverURL != "" {
					coverURL = repost.CoverURL
				}
			}
		}

		title := author + " 的微博"
		if author == "" {
			title = clipRunesCompact(collapseSpaces(cleanBody), 48)
		}
		canonID := firstNonEmpty(st.Mid, st.ID, st.Bid, id)
		pub := parseWeiboDate(st.CreatedAt)

		return &Result{
			Platform:     "weibo",
			CanonicalURL: "https://weibo.com/detail/" + canonID,
			Title:        title,
			Author:       author,
			PublishedAt:  pub,
			Stats:        stats,
			Summary:      clipRunesCompact(collapseSpaces(fullText), 320),
			RawText:      fmt.Sprintf("Weibo %s\nAuthor: %s | %s\nPublished: %s\n\n%s", canonID, author, stats, pub, clipRunesCompact(fullText, 6000)),
			CoverURL:     coverURL,
			CoverHeaders: wbImgHeaders,
			Images:       images,
			Video:        video,
			DurationSec:  durSec,
			Repost:       repost,
		}
	}

	res := buildStatus(&resp.Data, 0)
	if res == nil || (res.Summary == "" && len(res.Images) == 0 && res.Video == nil) {
		return nil, ErrEmptyContent
	}
	return res, nil
}

// --- 4. Kuaishou Extractor (INIT_STATE / APOLLO_STATE video & atlas images) ---

func (s *Service) extractKuaishou(ctx context.Context, cli *http.Client, u *url.URL, targetURL, cookie string) (*Result, error) {
	headers := map[string]string{
		"User-Agent":      defaultMobileUA,
		"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		"Accept-Language": "zh-CN,zh;q=0.9",
		"Referer":         "https://www.kuaishou.com/",
	}
	if cookie != "" {
		headers["Cookie"] = cookie
	}
	body, ct, code, err := netutil.FetchLimited(ctx, cli, targetURL, 4<<20, headers)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("kuaishou HTTP %d", code)
	}
	htmlStr := decodeHTMLToUTF8(body, ct)

	ksHeaders := map[string]string{
		"User-Agent": defaultMobileUA,
		"Referer":    "https://www.kuaishou.com/",
	}

	rawJSON, ok := extractAssignedJSON(htmlStr, "window.INIT_STATE")
	if !ok {
		rawJSON, ok = extractAssignedJSON(htmlStr, "window.__APOLLO_STATE__")
	}
	if !ok {
		return nil, ErrBlockedBySite
	}
	cleanJSON := replaceJSUndefinedWithNull(rawJSON)

	var root map[string]any
	if err := json.Unmarshal([]byte(cleanJSON), &root); err != nil {
		return nil, ErrEmptyContent
	}

	// Find the first nested object containing Kuaishou photo fields (caption + mainMvUrls/photoUrl/ext_params).
	photo := findKuaishouPhotoMap(root, 0)
	if photo == nil {
		return nil, ErrBlockedBySite
	}

	caption := collapseSpaces(strField(photo, "caption"))
	author := strings.TrimSpace(strField(photo, "userName"))
	if author == "" {
		if usr, ok := photo["user"].(map[string]any); ok {
			author = strings.TrimSpace(strField(usr, "name"))
		}
	}
	photoID := firstNonEmpty(strField(photo, "photoId"), strField(photo, "id"))
	if photoID == "" {
		if m := ksPhotoIDRe.FindStringSubmatch(u.Path); len(m) >= 2 {
			photoID = m[1]
		}
	}

	durSec := int(floatField(photo, "duration") / 1000)
	likes := int(floatField(photo, "likeCount"))
	views := int(floatField(photo, "viewCount"))

	var video *MediaAsset
	var images []MediaAsset
	coverURL := normalizeHTTPS(firstNonEmpty(strField(photo, "coverUrl"), strField(photo, "headUrl")))
	if coverURL == "" {
		if covers, ok := photo["coverUrls"].([]any); ok && len(covers) > 0 {
			if m, ok := covers[0].(map[string]any); ok {
				coverURL = normalizeHTTPS(strField(m, "url"))
			}
		}
	}

	// Atlas (photo gallery)
	if ext, ok := photo["ext_params"].(map[string]any); ok {
		if atlas, ok := ext["atlas"].(map[string]any); ok {
			cdn := "tx2.a.kwimgs.com"
			if cdns, ok := atlas["cdn"].([]any); ok && len(cdns) > 0 {
				if s, ok := cdns[0].(string); ok && strings.TrimSpace(s) != "" {
					cdn = strings.TrimSpace(s)
				}
			}
			if list, ok := atlas["list"].([]any); ok {
				for i, entry := range list {
					if i >= 9 {
						break
					}
					if p, ok := entry.(string); ok && strings.TrimSpace(p) != "" {
						imgURL := "https://" + cdn + "/" + strings.TrimLeft(strings.TrimSpace(p), "/")
						if coverURL == "" {
							coverURL = imgURL
						}
						images = append(images, MediaAsset{Kind: MediaImage, URL: imgURL, Headers: cloneMap(ksHeaders)})
					}
				}
			}
		}
	}

	// Video URL
	if len(images) == 0 {
		vURL := normalizeHTTPS(strField(photo, "photoUrl"))
		if vURL == "" {
			if mvs, ok := photo["mainMvUrls"].([]any); ok && len(mvs) > 0 {
				if m, ok := mvs[0].(map[string]any); ok {
					vURL = normalizeHTTPS(strField(m, "url"))
				}
			}
		}
		if vURL != "" {
			video = &MediaAsset{Kind: MediaVideo, URL: vURL, Headers: cloneMap(ksHeaders)}
		}
	}

	if caption == "" && video == nil && len(images) == 0 {
		return nil, ErrEmptyContent
	}

	var statSegs []string
	if len(images) > 0 {
		statSegs = append(statSegs, fmt.Sprintf("图集 %d张", len(images)))
	} else if durSec > 0 {
		statSegs = append(statSegs, "时长 "+formatDuration(durSec))
	}
	if views > 0 {
		statSegs = append(statSegs, formatCountCN(views)+"播放")
	}
	if likes > 0 {
		statSegs = append(statSegs, formatCountCN(likes)+"赞")
	}
	stats := strings.Join(statSegs, " · ")

	title := clipRunesCompact(caption, 60)
	if title == "" {
		title = author + " 的快手作品"
	}
	canon := CanonicalizeURL(targetURL)
	if photoID != "" {
		canon = "https://www.kuaishou.com/short-video/" + photoID
	}

	return &Result{
		Platform:     "kuaishou",
		CanonicalURL: canon,
		Title:        title,
		Author:       author,
		Stats:        stats,
		Summary:      clipRunesCompact(caption, 300),
		RawText:      fmt.Sprintf("Kuaishou %s\nAuthor: %s | %s\n\n%s", photoID, author, stats, caption),
		CoverURL:     coverURL,
		CoverHeaders: ksHeaders,
		Images:       images,
		Video:        video,
		DurationSec:  durSec,
	}, nil
}

// --- 5. Netease Cloud Music Extractor (public song detail API) ---

func (s *Service) extractNetease(ctx context.Context, cli *http.Client, u *url.URL, targetURL string) (*Result, error) {
	songID := strings.TrimSpace(u.Query().Get("id"))
	if songID == "" {
		if m := neteaseSongRe.FindStringSubmatch(u.Path); len(m) >= 2 {
			songID = m[1]
		}
	}
	if songID == "" && strings.Contains(u.Fragment, "id=") {
		if fq, err := url.ParseQuery(strings.TrimPrefix(strings.TrimPrefix(u.Fragment, "/song?"), "song?")); err == nil {
			songID = strings.TrimSpace(fq.Get("id"))
		}
	}
	if !isDigits(songID) {
		return s.extractGenericHTML(ctx, cli, targetURL, false)
	}

	s.mu.RLock()
	base := strings.TrimRight(s.neteaseAPIBase, "/")
	s.mu.RUnlock()
	if base == "" {
		base = "https://music.163.com"
	}

	apiURL := fmt.Sprintf("%s/api/song/detail/?ids=[%s]", base, songID)
	headers := map[string]string{
		"User-Agent": defaultBrowserUA,
		"Referer":    "https://music.163.com/",
	}
	body, _, code, err := netutil.FetchLimited(ctx, cli, apiURL, 1<<20, headers)
	if err != nil || code >= 400 {
		return nil, fmt.Errorf("netease HTTP %d: %v", code, err)
	}
	var resp struct {
		Code  int `json:"code"`
		Songs []struct {
			Name     string `json:"name"`
			Duration int    `json:"duration"`
			Artists  []struct {
				Name string `json:"name"`
			} `json:"artists"`
			Album struct {
				Name   string `json:"name"`
				PicURL string `json:"picUrl"`
			} `json:"album"`
		} `json:"songs"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || len(resp.Songs) == 0 || strings.TrimSpace(resp.Songs[0].Name) == "" {
		return nil, ErrEmptyContent
	}
	sg := resp.Songs[0]
	var artists []string
	for _, a := range sg.Artists {
		if nm := strings.TrimSpace(a.Name); nm != "" {
			artists = append(artists, nm)
		}
	}
	author := strings.Join(artists, " / ")
	durSec := sg.Duration / 1000
	var statSegs []string
	if sg.Album.Name != "" {
		statSegs = append(statSegs, "专辑: "+strings.TrimSpace(sg.Album.Name))
	}
	if durSec > 0 {
		statSegs = append(statSegs, "时长 "+formatDuration(durSec))
	}
	stats := strings.Join(statSegs, " · ")
	cover := normalizeHTTPS(sg.Album.PicURL)
	var images []MediaAsset
	if cover != "" {
		images = append(images, MediaAsset{Kind: MediaImage, URL: cover})
	}
	return &Result{
		Platform:     "netease",
		CanonicalURL: "https://music.163.com/song?id=" + songID,
		Title:        strings.TrimSpace(sg.Name),
		Author:       author,
		Stats:        stats,
		Summary:      fmt.Sprintf("%s - %s (%s)", strings.TrimSpace(sg.Name), author, stats),
		RawText:      fmt.Sprintf("Netease Cloud Music Song %s\nTitle: %s\nArtist: %s\n%s", songID, sg.Name, author, stats),
		CoverURL:     cover,
		Images:       images,
		DurationSec:  durSec,
	}, nil
}

// --- Shared JSON/HTML Extraction Helpers for Social Platforms ---

// extractAssignedJSON extracts a balanced JSON object assigned to marker (e.g. "window._ROUTER_DATA")
// in an HTML script block, properly respecting quoted strings and escape sequences.
func extractAssignedJSON(htmlStr, marker string) (string, bool) {
	idx := strings.Index(htmlStr, marker)
	if idx < 0 {
		return "", false
	}
	rest := htmlStr[idx+len(marker):]
	eq := strings.IndexByte(rest, '=')
	if eq < 0 || eq > 32 {
		return "", false
	}
	rest = rest[eq+1:]
	start := strings.IndexByte(rest, '{')
	if start < 0 || start > 64 {
		return "", false
	}
	depth := 0
	inStr := false
	esc := false
	for i := start; i < len(rest); i++ {
		c := rest[i]
		if inStr {
			if esc {
				esc = false
				continue
			}
			if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return rest[start : i+1], true
			}
		}
	}
	return "", false
}

// replaceJSUndefinedWithNull converts unquoted JS `undefined` values inside SSR state objects to JSON `null`.
func replaceJSUndefinedWithNull(s string) string {
	if !strings.Contains(s, "undefined") {
		return s
	}
	var out strings.Builder
	out.Grow(len(s))
	inStr := false
	esc := false
	for i := 0; i < len(s); {
		c := s[i]
		if inStr {
			out.WriteByte(c)
			if esc {
				esc = false
			} else if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			i++
			continue
		}
		if c == '"' {
			inStr = true
			out.WriteByte(c)
			i++
			continue
		}
		if strings.HasPrefix(s[i:], "undefined") {
			prevOK := i == 0 || !isJSIdentChar(s[i-1])
			nextIdx := i + len("undefined")
			nextOK := nextIdx >= len(s) || !isJSIdentChar(s[nextIdx])
			if prevOK && nextOK {
				out.WriteString("null")
				i = nextIdx
				continue
			}
		}
		out.WriteByte(c)
		i++
	}
	return out.String()
}

func isJSIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '$'
}

func pickPreferredImageURL(urls []string) string {
	best := ""
	for _, raw := range urls {
		u := normalizeHTTPS(raw)
		if u == "" {
			continue
		}
		low := strings.ToLower(u)
		if !strings.Contains(low, ".heic") && (strings.Contains(low, ".jpg") || strings.Contains(low, ".jpeg") || strings.Contains(low, ".png") || strings.Contains(low, ".webp")) {
			return u
		}
		if best == "" {
			best = u
		}
	}
	return best
}

func normalizeHTTPS(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "//") {
		return "https:" + raw
	}
	if strings.HasPrefix(raw, "http://") {
		if u, err := url.Parse(raw); err == nil {
			h := strings.ToLower(u.Hostname())
			if h == "127.0.0.1" || h == "localhost" || h == "::1" {
				return raw
			}
		}
		return "https://" + strings.TrimPrefix(raw, "http://")
	}
	return raw
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func formatFlexCountCN(v any) string {
	switch x := v.(type) {
	case string:
		s := strings.TrimSpace(x)
		if s == "" || s == "0" {
			return ""
		}
		if n, err := strconv.Atoi(s); err == nil {
			if n <= 0 {
				return ""
			}
			return formatCountCN(n)
		}
		return s
	case float64:
		if x <= 0 {
			return ""
		}
		return formatCountCN(int(x))
	case int:
		if x <= 0 {
			return ""
		}
		return formatCountCN(x)
	default:
		return ""
	}
}

var wbBrRe = regexp.MustCompile(`(?i)<br\s*/?>`)

func cleanWeiboHTMLText(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	s := wbBrRe.ReplaceAllString(raw, "\n")
	doc, err := goquery.NewDocumentFromReader(strings.NewReader("<div>" + s + "</div>"))
	if err != nil {
		return strings.TrimSpace(html.UnescapeString(s))
	}
	return strings.TrimSpace(html.UnescapeString(doc.Text()))
}

func parseWeiboDate(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if t, err := time.Parse(time.RubyDate, raw); err == nil {
		return t.Format("2006-01-02")
	}
	return clipDate(raw)
}

func findKuaishouPhotoMap(node any, depth int) map[string]any {
	if depth > 6 || node == nil {
		return nil
	}
	switch x := node.(type) {
	case map[string]any:
		_, hasCaption := x["caption"]
		_, hasMV := x["mainMvUrls"]
		_, hasPhotoURL := x["photoUrl"]
		_, hasExt := x["ext_params"]
		if hasCaption && (hasMV || hasPhotoURL || hasExt) {
			return x
		}
		for _, v := range x {
			if found := findKuaishouPhotoMap(v, depth+1); found != nil {
				return found
			}
		}
	case []any:
		for _, item := range x {
			if found := findKuaishouPhotoMap(item, depth+1); found != nil {
				return found
			}
		}
	}
	return nil
}

func strField(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func floatField(m map[string]any, key string) float64 {
	switch x := m[key].(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f
	default:
		return 0
	}
}
