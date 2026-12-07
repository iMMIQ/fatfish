package parser

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"fmt"
	"html"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	readability "codeberg.org/readeck/go-readability/v2"
	"github.com/PuerkitoBio/goquery"
	"github.com/tidwall/gjson"
	"golang.org/x/net/html/charset"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

const defaultBrowserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

func gjsonStrings(arr gjson.Result, limit int) []string {
	var out []string
	for _, it := range arr.Array() {
		if s := strings.TrimSpace(it.String()); s != "" && len(out) < limit {
			out = append(out, s)
		}
	}
	return out
}

func appendImgAsset(dst *[]MediaAsset, seen map[string]struct{}, u string, hdr map[string]string, w, h, limit int) {
	if u == "" || len(*dst) >= limit {
		return
	}
	if _, dup := seen[u]; !dup {
		seen[u] = struct{}{}
		*dst = append(*dst, MediaAsset{Kind: MediaImage, URL: u, Headers: maps.Clone(hdr), Width: w, Height: h})
	}
}

// --- 1. GitHub Extractor (Repo / Issue / PR / Release / Commit / File via gjson) ---

func (s *Service) extractGitHub(ctx context.Context, cli *http.Client, u *url.URL, deep bool, token string) (*Result, error) {
	parts := splitPathParts(u.Path)
	if len(parts) < 2 {
		return s.extractGenericHTML(ctx, cli, u.String(), deep)
	}
	hdrs := map[string]string{"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
	if tok := strings.TrimSpace(token); tok != "" {
		hdrs["Authorization"] = "Bearer " + tok
	}
	res, err := s.fetchGitHub(ctx, cli, parts[0], parts[1], parts, deep, hdrs)
	if err != nil {
		if fb, ferr := s.extractGenericHTML(ctx, cli, u.String(), deep); ferr == nil {
			fb.Platform = "github"
			return fb, nil
		}
		return nil, err
	}
	return res, nil
}

func (s *Service) fetchGitHub(ctx context.Context, cli *http.Client, owner, repo string, parts []string, deep bool, hdrs map[string]string) (*Result, error) {
	base, eo, er := s.endpoint("github"), url.PathEscape(owner), url.PathEscape(repo)
	getJSON := func(p string) (gjson.Result, error) {
		body, _, code, err := netutil.FetchLimited(ctx, cli, fmt.Sprintf("%s/repos/%s/%s%s", base, eo, er, p), 1<<20, hdrs)
		if err != nil || code >= 400 {
			return gjson.Result{}, fmt.Errorf("github HTTP %d: %v", code, err)
		}
		return gjson.ParseBytes(body), nil
	}
	res := &Result{Platform: "github"}

	switch {
	case len(parts) >= 4 && (parts[2] == "issues" || parts[2] == "pull") && isDigits(parts[3]):
		isPR, num := parts[2] == "pull", parts[3]
		j, err := getJSON(map[bool]string{true: "/pulls/", false: "/issues/"}[isPR] + num)
		title, body := j.Get("title").String(), j.Get("body").String()
		if err != nil || title == "" {
			return nil, cmp.Or(err, ErrEmptyContent)
		}
		res.CanonicalURL = fmt.Sprintf("https://github.com/%s/%s/%s/%s", owner, repo, parts[2], num)
		res.Title, res.Author, res.PublishedAt = fmt.Sprintf("%s/%s#%s: %s", owner, repo, num, title), j.Get("user.login").String(), clipDate(j.Get("created_at").String())
		if isPR {
			st := map[bool]string{true: "merged", false: j.Get("state").String()}[j.Get("merged").Bool()]
			res.Stats = fmt.Sprintf("PR #%s · %s · +%d/-%d (%d files)", num, st, j.Get("additions").Int(), j.Get("deletions").Int(), j.Get("changed_files").Int())
		} else {
			res.Stats = joinNonEmpty(" · ", fmt.Sprintf("Issue #%s · %s · %d comments", num, j.Get("state").String(), j.Get("comments").Int()), prefixed("[", strings.Join(gjsonStrings(j.Get("labels.#.name"), 4), ", ")))
			if strings.Contains(res.Stats, "[") {
				res.Stats += "]"
			}
		}
		res.Summary, res.RawText = util.ClipRunes(collapseSpaces(body), 280), fmt.Sprintf("GitHub %s/%s#%s\nTitle: %s\nAuthor: %s | %s\n\n%s", owner, repo, num, title, res.Author, res.Stats, util.ClipRunes(body, 4500))
		return res, nil

	case len(parts) >= 5 && parts[2] == "releases" && parts[3] == "tag":
		tag := strings.Join(parts[4:], "/")
		j, err := getJSON("/releases/tags/" + url.PathEscape(tag))
		tn, body := j.Get("tag_name").String(), j.Get("body").String()
		title := cmp.Or(strings.TrimSpace(j.Get("name").String()), tn)
		if err != nil || title == "" {
			return nil, cmp.Or(err, ErrEmptyContent)
		}
		res.CanonicalURL, res.Title, res.Author = fmt.Sprintf("https://github.com/%s/%s/releases/tag/%s", owner, repo, tag), fmt.Sprintf("%s/%s Release %s", owner, repo, title), j.Get("author.login").String()
		res.PublishedAt, res.Stats, res.Summary = clipDate(j.Get("published_at").String()), "Tag "+tn, util.ClipRunes(collapseSpaces(body), 280)
		res.RawText = fmt.Sprintf("GitHub Release %s/%s (%s)\nTitle: %s\nPublished: %s\n\n%s", owner, repo, tn, title, res.PublishedAt, util.ClipRunes(body, 4500))
		return res, nil

	case len(parts) >= 4 && parts[2] == "commit":
		sha := parts[3]
		j, err := getJSON("/commits/" + url.PathEscape(sha))
		msg := strings.TrimSpace(j.Get("commit.message").String())
		if err != nil || msg == "" {
			return nil, cmp.Or(err, ErrEmptyContent)
		}
		first, _, _ := strings.Cut(msg, "\n")
		res.CanonicalURL, res.Title = fmt.Sprintf("https://github.com/%s/%s/commit/%s", owner, repo, sha), fmt.Sprintf("%s/%s: %s", owner, repo, first)
		res.Author, res.PublishedAt = cmp.Or(j.Get("author.login").String(), j.Get("commit.author.name").String()), clipDate(j.Get("commit.author.date").String())
		res.Stats = fmt.Sprintf("Commit %s · +%d/-%d (%d files)", sha[:min(len(sha), 7)], j.Get("stats.additions").Int(), j.Get("stats.deletions").Int(), len(j.Get("files").Array()))
		res.Summary, res.RawText = util.ClipRunes(collapseSpaces(msg), 280), fmt.Sprintf("GitHub Commit %s/%s@%s\nAuthor: %s | %s\n\n%s", owner, repo, sha, res.Author, res.Stats, util.ClipRunes(msg, 4500))
		return res, nil

	case len(parts) >= 5 && parts[2] == "blob":
		ref, fp := parts[3], strings.Join(parts[4:], "/")
		rh := maps.Clone(hdrs)
		rh["Accept"] = "application/vnd.github.raw+json"
		b, _, code, err := netutil.FetchLimited(ctx, cli, fmt.Sprintf("%s/repos/%s/%s/contents/%s?ref=%s", base, eo, er, fp, url.QueryEscape(ref)), 1<<20, rh)
		if err != nil || code >= 400 || len(b) == 0 {
			return nil, fmt.Errorf("github file HTTP %d: %v", code, err)
		}
		res.CanonicalURL, res.Title, res.Stats = fmt.Sprintf("https://github.com/%s/%s/blob/%s/%s", owner, repo, ref, fp), fmt.Sprintf("%s/%s: %s", owner, repo, fp), "ref "+ref
		res.Summary, res.RawText = util.ClipRunes(collapseSpaces(string(b)), 280), fmt.Sprintf("GitHub File %s/%s (%s @ %s)\n\n%s", owner, repo, fp, ref, util.ClipRunes(string(b), 5000))
		return res, nil
	}

	j, err := getJSON("")
	if err != nil || j.Get("full_name").String() == "" {
		return nil, cmp.Or(err, ErrEmptyContent)
	}
	lic := strings.TrimPrefix(j.Get("license.spdx_id").String(), "NOASSERTION")
	res.CanonicalURL = cmp.Or(j.Get("html_url").String(), fmt.Sprintf("https://github.com/%s/%s", owner, repo))
	res.Title, res.PublishedAt = j.Get("full_name").String(), clipDate(j.Get("pushed_at").String())
	res.Stats = joinNonEmpty(" · ", j.Get("language").String(), "★"+formatCountEN(int(j.Get("stargazers_count").Int())), "Forks "+formatCountEN(int(j.Get("forks_count").Int())), lic)
	desc := strings.TrimSpace(j.Get("description").String())
	res.Summary = util.ClipRunes(joinNonEmpty(" | ", desc, prefixed("Tags: ", strings.Join(gjsonStrings(j.Get("topics"), 5), ", "))), 280)
	res.RawText = fmt.Sprintf("GitHub Repo: %s\nStats: %s | Open Issues: %d\nDescription: %s", res.Title, res.Stats, j.Get("open_issues_count").Int(), desc)
	if deep {
		rh := maps.Clone(hdrs)
		rh["Accept"] = "application/vnd.github.raw+json"
		if rb, _, rc, rerr := netutil.FetchLimited(ctx, cli, fmt.Sprintf("%s/repos/%s/%s/readme", base, eo, er), 2<<20, rh); rerr == nil && rc == 200 && len(rb) > 0 {
			res.RawText += "\n\nREADME:\n" + util.ClipRunes(string(rb), 5000)
		}
	}
	return res, nil
}

// --- 2. arXiv Extractor & PDF Helper ---

func (s *Service) extractArxiv(ctx context.Context, cli *http.Client, targetURL string, deep bool) (*Result, error) {
	m := arxivIDRe.FindStringSubmatch(targetURL)
	if len(m) < 2 {
		return s.extractGenericHTML(ctx, cli, targetURL, deep)
	}
	id := m[1]
	body, _, code, err := netutil.FetchLimited(ctx, cli, s.endpoint("arxiv")+"/api/query?id_list="+url.QueryEscape(id), 2<<20, nil)
	if err != nil || code >= 400 {
		return nil, fmt.Errorf("arxiv API HTTP %d: %v", code, err)
	}
	var feed struct {
		Entries []struct {
			Title     string `xml:"title"`
			Summary   string `xml:"summary"`
			Published string `xml:"published"`
			Authors   []struct {
				Name string `xml:"name"`
			} `xml:"author"`
			Categories []struct {
				Term string `xml:"term,attr"`
			} `xml:"category"`
		} `xml:"entry"`
	}
	if xml.Unmarshal(body, &feed) != nil || len(feed.Entries) == 0 {
		return s.extractGenericHTML(ctx, cli, targetURL, deep)
	}
	e := feed.Entries[0]
	title, abstract := collapseSpaces(e.Title), collapseSpaces(e.Summary)
	if title == "" {
		return nil, ErrEmptyContent
	}
	var authors, cats []string
	for _, a := range e.Authors {
		if nm := strings.TrimSpace(a.Name); nm != "" {
			authors = append(authors, nm)
		}
	}
	shortAuthors := strings.Join(authors, ", ")
	if len(authors) > 4 {
		shortAuthors = strings.Join(authors[:4], ", ") + fmt.Sprintf(" et al. (%d人)", len(authors))
	}
	for _, c := range e.Categories {
		if len(cats) < 3 && c.Term != "" {
			cats = append(cats, c.Term)
		}
	}
	raw := fmt.Sprintf("arXiv:%s (%s)\nTitle: %s\nAuthors: %s\nAbstract: %s", id, clipDate(e.Published), title, strings.Join(authors, ", "), abstract)
	if deep {
		if _, lerr := exec.LookPath("pdftotext"); lerr == nil {
			if pdfBytes, _, pc, perr := netutil.FetchLimited(ctx, cli, s.endpoint("arxivPDF")+"/pdf/"+id+".pdf", 10<<20, nil); perr == nil && pc == 200 && len(pdfBytes) > 0 {
				if pdfTxt, eerr := ExtractPDFPages(ctx, pdfBytes, 1, 4); eerr == nil && pdfTxt != "" {
					raw += "\n\nPDF Excerpt (pages 1-4):\n" + util.ClipRunes(pdfTxt, 5000)
				}
			}
		}
	}
	return &Result{
		Platform: "arxiv", CanonicalURL: "https://arxiv.org/abs/" + id, Title: title, Author: shortAuthors,
		PublishedAt: clipDate(e.Published), Stats: joinNonEmpty(" · ", "arXiv:"+id, strings.Join(cats, ", ")),
		Summary: util.ClipRunes(abstract, 360), RawText: raw,
	}, nil
}

// ExtractPDFPages extracts text from pdfBytes using pdftotext (shared by parser and read_source).
func ExtractPDFPages(ctx context.Context, pdfBytes []byte, firstPage, lastPage int) (string, error) {
	tmp, err := os.CreateTemp("", "fatfish-*.pdf")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, werr := tmp.Write(pdfBytes)
	_ = tmp.Close()
	if werr != nil {
		return "", werr
	}
	args := []string{"-layout"}
	if firstPage > 0 {
		args = append(args, "-f", strconv.Itoa(firstPage))
	}
	if lastPage > 0 {
		args = append(args, "-l", strconv.Itoa(lastPage))
	}
	out, err := exec.CommandContext(ctx, "pdftotext", append(args, tmp.Name(), "-")...).Output()
	if err != nil {
		return "", fmt.Errorf("pdftotext failed: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// --- 3. HuggingFace / hf-mirror Extractor (gjson) ---

func (s *Service) extractHuggingFace(ctx context.Context, cli *http.Client, u *url.URL, deep bool) (*Result, error) {
	parts := splitPathParts(u.Path)
	if len(parts) < 2 {
		return s.extractGenericHTML(ctx, cli, u.String(), deep)
	}
	kind, repoID, rawPrefix := "models", parts[0]+"/"+parts[1], parts[0]+"/"+parts[1]
	if (parts[0] == "datasets" || parts[0] == "spaces") && len(parts) >= 3 {
		kind, repoID, rawPrefix = parts[0], parts[1]+"/"+parts[2], parts[0]+"/"+parts[1]+"/"+parts[2]
	}
	var metaBody []byte
	var usedBase string
	var lastErr error
	for _, base := range []string{s.endpoint("hfMirror"), s.endpoint("hfOrigin")} {
		if base != "" {
			if b, _, code, err := netutil.FetchLimited(ctx, cli, fmt.Sprintf("%s/api/%s/%s", base, kind, repoID), 2<<20, nil); err == nil && code == 200 {
				metaBody, usedBase = b, base
				break
			} else {
				lastErr = err
			}
		}
	}
	if len(metaBody) == 0 {
		return nil, cmp.Or(lastErr, ErrEmptyContent)
	}
	j := gjson.ParseBytes(metaBody)
	posStat := func(pfx string, n int) string {
		if n > 0 {
			return pfx + formatCountEN(n)
		}
		return ""
	}
	stats := joinNonEmpty(" · ", j.Get("pipeline_tag").String(), posStat("dl ", int(j.Get("downloads").Int())), posStat("♥", int(j.Get("likes").Int())))
	readme := ""
	if rb, _, rc, rerr := netutil.FetchLimited(ctx, cli, fmt.Sprintf("%s/%s/raw/main/README.md", usedBase, rawPrefix), 2<<20, nil); rerr == nil && rc == 200 {
		readme = stripYAMLFrontmatter(string(rb))
	}
	raw := joinNonEmpty("\n", fmt.Sprintf("HuggingFace %s: %s", strings.TrimSuffix(kind, "s"), repoID), prefixed("Stats: ", stats), prefixed("\nREADME:\n", util.ClipRunes(readme, map[bool]int{true: 5000, false: 1200}[deep])))
	return &Result{
		Platform: "huggingface", CanonicalURL: "https://huggingface.co/" + rawPrefix, Title: repoID,
		Stats: stats, Summary: util.ClipRunes(collapseSpaces(readme), 260), RawText: raw,
	}, nil
}

// --- 4. Compact FxTwitter Fallback (when SidecarURL is unset) ---

func (s *Service) extractTwitterFallback(ctx context.Context, cli *http.Client, u *url.URL) (*Result, error) {
	m := tweetPathRe.FindStringSubmatch(u.Path)
	if len(m) < 3 {
		return nil, ErrEmptyContent
	}
	body, _, code, err := netutil.FetchLimited(ctx, cli, fmt.Sprintf("%s/%s/status/%s", s.endpoint("twitter"), url.PathEscape(m[1]), url.PathEscape(m[2])), 2<<20, map[string]string{"Accept": "application/json"})
	if err != nil || code >= 400 {
		return nil, ErrBlockedBySite
	}
	tw := gjson.GetBytes(body, "tweet")
	if !tw.Exists() {
		return nil, ErrEmptyContent
	}
	text, art := strings.TrimSpace(tw.Get("text").String()), tw.Get("article")
	artTitle := collapseSpaces(art.Get("title").String())
	if artBody := cmp.Or(strings.Join(gjsonStrings(art.Get("content.blocks.#.text"), 64), "\n"), strings.TrimSpace(art.Get("preview_text").String())); artBody != "" {
		low := strings.ToLower(text)
		if low == "" || strings.HasPrefix(low, "https://x.com/i/article/") || strings.HasPrefix(low, "https://twitter.com/i/article/") || strings.HasPrefix(low, "https://t.co/") {
			text = artBody
		} else {
			text += "\n\n" + artBody
		}
	}
	var images []MediaAsset
	seen := make(map[string]struct{})
	for _, p := range tw.Get("media.photos").Array() {
		appendImgAsset(&images, seen, normalizeHTTPS(p.Get("url").String()), nil, int(p.Get("width").Int()), int(p.Get("height").Int()), 9)
	}
	for _, mi := range append([]gjson.Result{art.Get("cover_media.media_info")}, art.Get("media_entities.#.media_info").Array()...) {
		appendImgAsset(&images, seen, normalizeHTTPS(cmp.Or(mi.Get("original_img_url").String(), mi.Get("url").String())), nil, int(mi.Get("original_img_width").Int()), int(mi.Get("original_img_height").Int()), 9)
	}
	if len(images) == 0 {
		for _, p := range tw.Get("quote.media.photos").Array() {
			appendImgAsset(&images, seen, normalizeHTTPS(p.Get("url").String()), nil, int(p.Get("width").Int()), int(p.Get("height").Int()), 9)
		}
	}
	var video *MediaAsset
	var coverURL string
	var durSec int
	if v0 := tw.Get("media.videos.0"); v0.Exists() && strings.TrimSpace(v0.Get("url").String()) != "" {
		video = &MediaAsset{Kind: MediaVideo, URL: strings.TrimSpace(v0.Get("url").String()), Width: int(v0.Get("width").Int()), Height: int(v0.Get("height").Int())}
		durSec, coverURL = int(v0.Get("duration").Float()), normalizeHTTPS(v0.Get("thumbnail_url").String())
	}
	if coverURL == "" && len(images) > 0 {
		coverURL = images[0].URL
	}
	if text == "" && len(images) == 0 && video == nil {
		return nil, ErrEmptyContent
	}
	name, screen := tw.Get("author.name").String(), tw.Get("author.screen_name").String()
	author := name
	if screen != "" {
		author = "@" + screen
		if name != "" {
			author = fmt.Sprintf("%s (@%s)", name, screen)
		}
	}
	var sp []string
	if artTitle != "" {
		sp = append(sp, "长文")
	}
	for _, st := range [][3]string{{"♥", "likes", ""}, {"RT ", "retweets", ""}, {"💬", "replies", ""}, {"", "views", " views"}} {
		if n := int(tw.Get(st[1]).Int()); n > 0 {
			sp = append(sp, st[0]+formatCountEN(n)+st[2])
		}
	}
	if len(images) > 0 {
		sp = append(sp, fmt.Sprintf("附%d图", len(images)))
	}
	var repost *Result
	if qt := strings.TrimSpace(tw.Get("quote.text").String()); qt != "" {
		qa := tw.Get("quote.author.name").String()
		if qs := tw.Get("quote.author.screen_name").String(); qs != "" {
			qa += "(@" + qs + ")"
		}
		text += fmt.Sprintf("\n[引用 %s]: %s", qa, qt)
		repost = &Result{Platform: "twitter", Author: qa, Summary: util.ClipRunes(collapseSpaces(qt), 240)}
	}
	title, stats, created := cmp.Or(artTitle, author+" 的推文"), strings.Join(sp, " · "), tw.Get("created_at").String()
	return &Result{
		Platform: "twitter", CanonicalURL: fmt.Sprintf("https://x.com/%s/status/%s", cmp.Or(screen, m[1]), m[2]),
		Title: title, Author: author, PublishedAt: created, Stats: stats,
		Summary:  util.ClipRunes(collapseSpaces(text), 360),
		RawText:  fmt.Sprintf("X/Twitter Post by %s\nTitle: %s\nStats: %s\nDate: %s\n\n%s", author, title, stats, created, util.ClipRunes(text, 6500)),
		CoverURL: coverURL, Images: images, Video: video, DurationSec: durSec, Repost: repost,
	}, nil
}

// --- 5. WeChat Official Account (mp.weixin.qq.com) Extractor ---

var (
	wxMsgTitleRe = regexp.MustCompile(`var\s+msg_title\s*=\s*(?:htmlDecode\()?['"]([^'"]+)['"]`)
	wxMsgDescRe  = regexp.MustCompile(`var\s+msg_desc\s*=\s*(?:htmlDecode\()?['"]([^'"]+)['"]`)
	wxNickRe     = regexp.MustCompile(`(?:var\s+nickname\s*=\s*(?:htmlDecode\()?['"]([^'"]+)['"]|\bnick_name\s*[:=]\s*(?:JsDecode\()?['"]([^'"]+)['"])`)
	wxCoverRe    = regexp.MustCompile(`var\s+msg_cdn_url\s*=\s*['"](https?://[^'"]+)['"]`)
	wxCreateRe   = regexp.MustCompile(`(?:var\s+ct\s*=\s*['"](\d{9,11})['"]|\bcreate_time\s*[:=]\s*['"]?(\d{9,11})['"]?)`)
	wxPicCDNRe   = regexp.MustCompile(`cdn_url\s*:\s*JsDecode\(['"](https?://[^'"]+)['"]\)`)
	wxPicBlockRe = regexp.MustCompile(`(?s)picture_page_info_list\s*[:=]\s*\[(.*?)\]`)
)

func (s *Service) extractWeixin(ctx context.Context, cli *http.Client, targetURL string, deep bool) (*Result, error) {
	data, ct, code, err := netutil.FetchLimited(ctx, cli, targetURL, int64(map[bool]int{true: 10 << 20, false: 8 << 20}[deep]), map[string]string{
		"User-Agent": defaultBrowserUA, "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", "Accept-Language": "zh-CN,zh;q=0.9",
	})
	if err != nil || code >= 400 {
		return nil, fmt.Errorf("weixin HTTP %d: %v", code, err)
	}
	utf8HTML := decodeHTMLToUTF8(data, ct)
	if !strings.Contains(utf8HTML, "js_content") && util.ContainsAny(utf8HTML, "环境异常", "去验证", "wappoc_appmsgcaptcha", "访问过于频繁", "此内容因违规无法查看") {
		return nil, ErrBlockedBySite
	}
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(utf8HTML))
	if err != nil {
		return nil, err
	}
	reFirst := func(re *regexp.Regexp) string {
		if m := re.FindStringSubmatch(utf8HTML); len(m) >= 2 {
			return cmp.Or(m[1:]...)
		}
		return ""
	}
	title := cmp.Or(cleanMetaText(doc.Find("#activity-name").First().Text()), metaAttr(doc, true, "og:title", "twitter:title"), cleanMetaText(reFirst(wxMsgTitleRe)))
	author := cmp.Or(cleanMetaText(doc.Find("#js_name").First().Text()), metaAttr(doc, true, "author"), cleanMetaText(reFirst(wxNickRe)))
	desc := cmp.Or(metaAttr(doc, true, "og:description", "description"), cleanMetaText(reFirst(wxMsgDescRe)))
	pubStr := ""
	if ts, perr := strconv.ParseInt(reFirst(wxCreateRe), 10, 64); perr == nil && ts > 1_000_000_000 {
		pubStr = time.Unix(ts, 0).Format("2006-01-02")
	}
	wxHdr := map[string]string{"User-Agent": defaultBrowserUA, "Referer": "https://mp.weixin.qq.com/"}
	coverURL := cmp.Or(normalizeHTTPS(metaAttr(doc, false, "og:image", "twitter:image")), normalizeHTTPS(decodeWeixinJSURL(reFirst(wxCoverRe))))

	var images []MediaAsset
	seen := make(map[string]struct{})
	if blk := wxPicBlockRe.FindStringSubmatch(utf8HTML); len(blk) >= 2 && strings.Contains(blk[1], "cdn_url") {
		for _, m := range wxPicCDNRe.FindAllStringSubmatch(blk[1], 12) {
			if u := normalizeHTTPS(decodeWeixinJSURL(m[1])); isLikelyContentImageURL(u) {
				appendImgAsset(&images, seen, u, wxHdr, 0, 0, 9)
			}
		}
	}
	contentSel := doc.Find("#js_content").First()
	contentSel.Find("img").Each(func(_ int, sel *goquery.Selection) {
		src := cmp.Or(strings.TrimSpace(sel.AttrOr("data-src", "")), strings.TrimSpace(sel.AttrOr("src", "")))
		dt, w, h := strings.ToLower(strings.TrimSpace(sel.AttrOr("data-type", ""))), parseIntAttr(sel, "data-w", "width"), parseIntAttr(sel, "data-h", "height")
		if src == "" || dt == "gif" || dt == "svg" || util.ContainsAny(strings.ToLower(src), "mmbiz_gif", "wx_fmt=gif", "wx_fmt=svg") || (w > 0 && w < 160) || (h > 0 && h < 100) {
			return
		}
		if ratio, rerr := strconv.ParseFloat(strings.TrimSpace(sel.AttrOr("data-ratio", "")), 64); rerr == nil && ratio > 0 && ratio < 0.18 {
			return
		}
		if u := normalizeHTTPS(decodeWeixinJSURL(src)); isLikelyContentImageURL(u) {
			appendImgAsset(&images, seen, u, wxHdr, w, h, 9)
		}
	})
	if coverURL == "" && len(images) > 0 {
		coverURL = images[0].URL
	}
	contentSel.Find("script, style, noscript").Remove()
	bodyText := collapseSpaces(contentSel.Text())
	if title == "" && bodyText == "" {
		return nil, ErrEmptyContent
	}
	if isBlockedPageTitle(title) {
		return nil, ErrBlockedBySite
	}
	stats := ""
	if len(images) > 0 {
		stats = fmt.Sprintf("含%d图", len(images))
	}
	raw := joinNonEmpty("\n", "微信公众号文章", "Title: "+title, prefixed("Account: ", author), prefixed("Published: ", pubStr), prefixed("Description: ", desc), prefixed("\nContent:\n", util.ClipRunes(bodyText, 6000)))
	return &Result{
		Platform: "weixin", CanonicalURL: CanonicalizeURL(targetURL), Title: title, Author: author, PublishedAt: pubStr,
		Stats: stats, Summary: util.ClipRunes(cmp.Or(bodyText, collapseSpaces(desc)), 360),
		RawText: raw, CoverURL: coverURL, CoverHeaders: wxHdr, Images: images,
	}, nil
}

// --- 6. Generic HTML Extractor (go-readability/v2 + OG metadata) ---

func (s *Service) extractGenericHTML(ctx context.Context, cli *http.Client, targetURL string, deep bool) (*Result, error) {
	data, ct, code, err := netutil.FetchLimited(ctx, cli, targetURL, int64(map[bool]int{true: 8 << 20, false: 2 << 20}[deep]), map[string]string{
		"User-Agent": defaultBrowserUA, "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.5", "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
	})
	if err != nil || code >= 400 {
		return nil, cmp.Or(err, fmt.Errorf("HTTP %d", code))
	}
	lowCT := strings.ToLower(ct)
	if lowCT != "" && !util.ContainsAny(lowCT, "text/html", "application/xhtml", "text/plain") {
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedContent, ct)
	}
	utf8Text := decodeHTMLToUTF8(data, ct)
	if strings.Contains(lowCT, "text/plain") {
		clean := strings.TrimSpace(utf8Text)
		if clean == "" {
			return nil, ErrEmptyContent
		}
		return &Result{Platform: "generic", CanonicalURL: CanonicalizeURL(targetURL), Title: util.ClipRunes(collapseSpaces(clean), 60), Summary: util.ClipRunes(collapseSpaces(clean), 320), RawText: util.ClipRunes(clean, 8000)}, nil
	}
	baseU, _ := url.Parse(targetURL)
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(utf8Text))
	if err != nil {
		return nil, err
	}
	art, rerr := readability.FromReader(strings.NewReader(utf8Text), baseU)
	var mainText string
	if rerr == nil && art.Node != nil {
		var tb bytes.Buffer
		if art.RenderText(&tb) == nil {
			mainText = collapseSpaces(tb.String())
		}
	}
	h1Text := cleanMetaText(doc.Find("h1").First().Text())
	title := cmp.Or(metaAttr(doc, true, "og:title", "twitter:title"), cleanMetaText(doc.Find("title").First().Text()), cleanMetaText(art.Title()), h1Text)
	if isBlockedPageTitle(title) {
		return nil, ErrBlockedBySite
	}
	author := cmp.Or(metaAttr(doc, true, "author", "article:author", "og:site_name"), cleanMetaText(art.Byline()), cleanMetaText(art.SiteName()))
	desc := cmp.Or(metaAttr(doc, true, "og:description", "twitter:description", "description"), cleanMetaText(art.Excerpt()))
	if h1Text != "" && len([]rune(title)) <= 6 && len([]rune(h1Text)) >= 8 && len([]rune(h1Text)) <= 90 {
		author, title = cmp.Or(author, title), h1Text
	}
	resolveImg := func(raw string) string {
		raw = strings.TrimSpace(html.UnescapeString(raw))
		if raw == "" || strings.HasPrefix(strings.ToLower(raw), "data:") {
			return ""
		}
		if baseU != nil && !strings.HasPrefix(raw, "//") {
			if u, perr := baseU.Parse(raw); perr == nil && (u.Scheme == "http" || u.Scheme == "https") {
				return normalizeHTTPS(u.String())
			}
		}
		return normalizeHTTPS(raw)
	}
	coverHdr := map[string]string{"User-Agent": defaultBrowserUA, "Referer": targetURL}
	coverURL := resolveImg(cmp.Or(metaAttr(doc, false, "og:image", "twitter:image", "twitter:image:src"), art.ImageURL()))
	if !isLikelyContentImageURL(coverURL) {
		coverURL = ""
	}
	if len([]rune(mainText)) < 40 {
		doc.Find("script, style, noscript, svg, nav, footer, header, aside, iframe, form").Remove()
		if bt := collapseSpaces(doc.Find("body").Text()); len([]rune(bt)) > len([]rune(mainText)) {
			mainText = bt
		}
	}
	if title == "" && desc == "" && len([]rune(mainText)) < 20 {
		return nil, ErrEmptyContent
	}
	if isBlockedBody(title, mainText) || isLowValueGenericPage(title, desc, mainText) {
		return nil, ErrBlockedBySite
	}
	var images []MediaAsset
	seen := make(map[string]struct{})
	imgRoot := doc.Find("article, main, [role='main'], .article-content, .post-content, #content").First()
	if imgRoot.Length() == 0 && rerr == nil && art.Node != nil {
		imgRoot = goquery.NewDocumentFromNode(art.Node).Selection
	}
	imgRoot.Find("img").Each(func(_ int, sel *goquery.Selection) {
		u := resolveImg(cmp.Or(sel.AttrOr("data-original", ""), sel.AttrOr("data-src", ""), sel.AttrOr("src", "")))
		w, h := parseIntAttr(sel, "data-w", "width"), parseIntAttr(sel, "data-h", "height")
		if isLikelyContentImageURL(u) && (w == 0 || w >= 160) && (h == 0 || h >= 100) {
			appendImgAsset(&images, seen, u, coverHdr, w, h, 6)
		}
	})
	if coverURL == "" && len(images) > 0 {
		coverURL = images[0].URL
	}
	summary := collapseSpaces(desc)
	switch {
	case summary == "" || (mainText != "" && strings.Contains(mainText, summary) && len([]rune(mainText)) > len([]rune(summary))+60):
		summary = mainText
	case mainText != "" && !strings.Contains(mainText, summary):
		summary += " | " + util.ClipRunes(mainText, 240)
	}
	raw := joinNonEmpty("\n", prefixed("Title: ", title), prefixed("Source/Author: ", author), prefixed("Description: ", desc), prefixed("\nContent:\n", util.ClipRunes(mainText, 7500)))
	return &Result{
		Platform: "generic", CanonicalURL: CanonicalizeURL(targetURL), Title: util.ClipRunes(title, 120),
		Author: util.ClipRunes(author, 60), Summary: util.ClipRunes(summary, 320), RawText: raw,
		CoverURL: coverURL, CoverHeaders: coverHdr, Images: images,
	}, nil
}

// --- Shared HTML & Text Helpers ---

var (
	wxJSReplacer   = strings.NewReplacer(`\x0a`, " ", `\x0A`, " ", `\x0d`, " ", `\x0D`, " ", `\x26`, "&", `\x27`, "'", `\x22`, `"`, `\x3c`, "<", `\x3e`, ">", `\x5c`, `\`, `\/`, "/", `\r\n`, " ", `\n`, " ", `\r`, " ", `\t`, " ")
	lowValueShells = []string{"小红书 - 你的生活兴趣社区", "小红书", "爱发电 · 连接创作者与粉丝的会员制平台", "爱发电", "知乎 - 有问题", "抖音-记录美好生活", "微博", "腾讯文档", "美团", "大众点评", "小黑盒", "哔哩哔哩 (゜-゜)つロ 干杯", "登录", "注册", "sign in", "log in", "document", "untitled", "index", "home", "loading", "vite app", "react app", "vue app", "next.js", "nuxt", "网页", "页面", "404"}
)

func decodeHTMLToUTF8(data []byte, contentType string) string {
	if r, err := charset.NewReader(bytes.NewReader(data), contentType); err == nil {
		if b, err := io.ReadAll(r); err == nil {
			return string(b)
		}
	}
	return string(data)
}

func decodeWeixinJSURL(s string) string {
	return html.UnescapeString(strings.NewReplacer(`\x26amp;`, "&", `\x26`, "&", `\/`, "/").Replace(strings.TrimSpace(s)))
}

func cleanMetaText(s string) string {
	if s = strings.TrimSpace(s); s == "" {
		return ""
	}
	if strings.Contains(s, `\`) {
		s = wxJSReplacer.Replace(s)
	}
	s = html.UnescapeString(s)
	if strings.Contains(s, "<") && strings.Contains(s, ">") {
		if doc, err := goquery.NewDocumentFromReader(strings.NewReader(s)); err == nil {
			s = doc.Text()
		}
	}
	return collapseSpaces(html.UnescapeString(s))
}

func metaAttr(doc *goquery.Document, clean bool, keys ...string) string {
	for _, k := range keys {
		for _, sel := range []string{"meta[property='" + k + "']", "meta[name='" + k + "']"} {
			if v, ok := doc.Find(sel).First().Attr("content"); ok {
				if t := map[bool]string{true: cleanMetaText(v), false: strings.TrimSpace(html.UnescapeString(v))}[clean]; t != "" {
					return t
				}
			}
		}
	}
	return ""
}

func parseIntAttr(sel *goquery.Selection, keys ...string) int {
	for _, k := range keys {
		if f, err := strconv.ParseFloat(strings.TrimSuffix(strings.ToLower(strings.TrimSpace(sel.AttrOr(k, ""))), "px"), 64); err == nil && f > 0 {
			return int(f)
		}
	}
	return 0
}

func isLikelyContentImageURL(raw string) bool {
	u := strings.ToLower(strings.TrimSpace(raw))
	return (strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://")) &&
		!util.ContainsAny(u, ".svg", ".ico", "favicon", "/emoji/", "1x1", "spacer.", "blank.gif", "pixel.gif", "/avatar/", "wx.qlogo.cn")
}

func isBlockedPageTitle(title string) bool {
	low := strings.ToLower(strings.TrimSpace(title))
	return low != "" && util.ContainsAny(low, "just a moment", "attention required", "access denied", "403 forbidden", "404 not found", "page not found", "verify you are human", "security check", "are you a robot", "安全验证", "访问受限", "人机验证", "安全中心", "请先登录", "登录验证", "页面不存在")
}

func isBlockedBody(title, body string) bool {
	return len([]rune(body)) <= 200 && util.ContainsAny(strings.ToLower(title+" "+body), "enable javascript and cookies to continue", "checking your browser before accessing", "please verify you are a human", "cloudflare ray id")
}

func isLowValueGenericPage(title, desc, body string) bool {
	bodyRunes, descRunes := len([]rune(strings.TrimSpace(body))), len([]rune(strings.TrimSpace(desc)))
	low, lowDesc, lowBody := strings.ToLower(strings.TrimSpace(title)), strings.ToLower(strings.TrimSpace(desc)), strings.ToLower(strings.TrimSpace(body))
	if strings.Contains(lowDesc, "腾讯文档-空白页") || (low == "腾讯文档" && bodyRunes < 120) ||
		(bodyRunes < 260 && util.ContainsAny(lowBody, "app 内打开", "app内打开", "在app内打开") && util.ContainsAny(lowBody, "备案号", "隐私政策", "应用权限")) ||
		(strings.Contains(low, "小黑盒") && (lowDesc == low || descRunes < 20) && bodyRunes < 80) ||
		(bodyRunes < 60 && util.ContainsAny(lowDesc, "将创作的自由还给创作者", "让创作者简单地获得稳定收入的粉丝赞助平台", "小红书，标记我的生活", "玩家高能聚集地")) {
		return true
	}
	if descRunes >= 15 || bodyRunes >= 40 {
		return false
	}
	if low == "" {
		return true
	}
	for _, s := range lowValueShells {
		if low == s || strings.HasPrefix(low, s) {
			return true
		}
	}
	return false
}

func splitPathParts(p string) []string {
	if t := strings.Trim(p, "/"); t != "" {
		return strings.Split(t, "/")
	}
	return nil
}

func isDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

func collapseSpaces(s string) string {
	s = strings.Map(func(r rune) rune {
		if (r >= 0xE000 && r <= 0xF8FF) || (r >= 0xF0000 && r <= 0xFFFFD) || (r >= 0x100000 && r <= 0x10FFFD) {
			return ' '
		}
		return r
	}, s)
	return strings.Join(strings.Fields(strings.ReplaceAll(s, "图片加载中", " ")), " ")
}

func normalizeHTTPS(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "//") {
		return "https:" + raw
	}
	if strings.HasPrefix(raw, "http://") {
		if u, err := url.Parse(raw); err == nil {
			if h := strings.ToLower(u.Hostname()); h == "127.0.0.1" || h == "localhost" || h == "::1" {
				return raw
			}
		}
		return "https://" + strings.TrimPrefix(raw, "http://")
	}
	return raw
}

func formatDuration(sec int) string {
	if sec <= 0 {
		return "00:00"
	}
	if h := sec / 3600; h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, (sec%3600)/60, sec%60)
	}
	return fmt.Sprintf("%02d:%02d", sec/60, sec%60)
}

func formatCountEN(n int) string {
	if n >= 1_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000)
	}
	if n >= 1_000 {
		return fmt.Sprintf("%.1fk", float64(n)/1_000)
	}
	return strconv.Itoa(n)
}

func clipDate(iso string) string {
	if iso = strings.TrimSpace(iso); len(iso) >= 10 {
		return iso[:10]
	}
	return iso
}

func stripYAMLFrontmatter(s string) string {
	if trimmed := strings.TrimSpace(s); strings.HasPrefix(trimmed, "---") {
		if idx := strings.Index(trimmed[3:], "\n---"); idx >= 0 {
			return strings.TrimSpace(trimmed[3+idx+4:])
		}
	}
	return strings.TrimSpace(s)
}
