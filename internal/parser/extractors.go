package parser

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	readability "codeberg.org/readeck/go-readability/v2"
	"github.com/PuerkitoBio/goquery"
	"github.com/tidwall/gjson"
	xhtm "golang.org/x/net/html"
	"golang.org/x/net/html/charset"

	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/util"
)

var (
	pdfSem             = make(chan struct{}, 2)
	detectPDFToText    = sync.OnceValues(func() (string, error) { return exec.LookPath("pdftotext") })
	validRepoSegRe     = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	errInvalidRepoPath = errors.New("parser: invalid repository path")
)

func isValidRepoSegment(s string) bool {
	return s != "" && s != "." && s != ".." && validRepoSegRe.MatchString(s)
}

const defaultBrowserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

var htmlReqHeaders = map[string]string{"User-Agent": defaultBrowserUA, "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.5", "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}

func fetchOK(ctx context.Context, cli *http.Client, rawURL string, limit int64, hdrs map[string]string) ([]byte, string, error) {
	b, ct, code, err := netutil.FetchLimited(ctx, cli, rawURL, limit, hdrs)
	if err != nil || code >= 400 {
		return nil, "", cmp.Or(err, fmt.Errorf("HTTP %d", code))
	}
	return b, ct, nil
}

func appendImg(dst *[]MediaAsset, seen map[string]struct{}, raw string, hdr map[string]string, w, h, limit int) {
	if u := normalizeHTTPS(raw); u != "" && len(*dst) < limit && markSeen(seen, u) {
		*dst = append(*dst, MediaAsset{Kind: MediaImage, URL: u, Headers: maps.Clone(hdr), Width: w, Height: h})
	}
}
func firstImgURL(imgs []MediaAsset) string {
	if len(imgs) > 0 {
		return imgs[0].URL
	}
	return ""
}
func gjsonStrings(arr gjson.Result, limit int) []string {
	var out []string
	for _, it := range arr.Array() {
		if s := strings.TrimSpace(it.String()); s != "" && len(out) < limit {
			out = append(out, s)
		}
	}
	return out
}
func findSubmatch(re *regexp.Regexp, s string) string {
	if m := re.FindStringSubmatch(s); len(m) >= 2 {
		return cmp.Or(m[1:]...)
	}
	return ""
}
func posStat(pfx string, n int, sfx string) string { return pick(n > 0, pfx+formatCountEN(n)+sfx, "") }

// --- 1. GitHub Extractor (Repo / Issue / PR / Release / Commit / File via gjson) ---

func (s *Service) extractGitHub(ctx context.Context, cli *http.Client, u *url.URL, deep bool, token string) (*Result, error) {
	parts := splitPathParts(u.Path)
	if len(parts) < 2 {
		return s.extractGenericHTML(ctx, cli, u.String(), deep)
	}
	res, err := s.fetchGitHub(ctx, cli, parts[0], parts[1], parts, deep, token)
	if err != nil && !errors.Is(err, errInvalidRepoPath) {
		if fb, ferr := s.extractGenericHTML(ctx, cli, u.String(), deep); ferr == nil {
			fb.Platform = "github"
			fb.Title = strings.TrimSpace(strings.TrimPrefix(fb.Title, "GitHub - "))
			if strings.EqualFold(strings.TrimSpace(fb.Author), "GitHub") {
				fb.Author = ""
			}
			fb.Images = nil
			return fb, nil
		}
	}
	return res, err
}

func (s *Service) fetchGitHub(ctx context.Context, cli *http.Client, owner, repo string, parts []string, deep bool, token string) (*Result, error) {
	if !isValidRepoSegment(owner) || !isValidRepoSegment(repo) {
		return nil, errInvalidRepoPath
	}
	apiBase, webBase := fmt.Sprintf("%s/repos/%s/%s", s.endpoint("github"), url.PathEscape(owner), url.PathEscape(repo)), fmt.Sprintf("https://github.com/%s/%s", owner, repo)
	hdrs := map[string]string{"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
	if tok := strings.TrimSpace(token); tok != "" {
		hdrs["Authorization"] = "Bearer " + tok
	}
	getJSON := func(p, reqKey string) (gjson.Result, error) {
		b, _, err := fetchOK(ctx, cli, apiBase+p, 1<<20, hdrs)
		j := gjson.ParseBytes(b)
		if err != nil || (reqKey != "" && strings.TrimSpace(j.Get(reqKey).String()) == "") {
			return gjson.Result{}, cmp.Or(err, ErrEmptyContent)
		}
		return j, nil
	}
	getRaw := func(p string, limit int64) (string, error) {
		rh := maps.Clone(hdrs)
		rh["Accept"] = "application/vnd.github.raw+json"
		b, _, err := fetchOK(ctx, cli, apiBase+p, limit, rh)
		return string(b), err
	}
	mk := func(canon, title, author, pub, stats, summary, body string) *Result {
		pub = clipDate(pub)
		raw := joinNonEmpty("\n", "GitHub "+title, prefixed("Author: ", author), prefixed("Published: ", pub), prefixed("Stats: ", stats), prefixed("\n", util.ClipRunes(body, 5000)))
		return &Result{Platform: "github", CanonicalURL: canon, Title: title, Author: author, PublishedAt: pub, Stats: stats, Summary: util.ClipRunes(collapseSpaces(summary), 280), RawText: raw}
	}
	switch {
	case len(parts) >= 4 && (parts[2] == "issues" || parts[2] == "pull") && isDigits(parts[3]):
		isPR, num := parts[2] == "pull", parts[3]
		j, err := getJSON(pick(isPR, "/pulls/", "/issues/")+num, "title")
		if err != nil {
			return nil, err
		}
		body, lbls := j.Get("body").String(), strings.Join(gjsonStrings(j.Get("labels.#.name"), 4), ", ")
		stats := pick(isPR,
			fmt.Sprintf("PR #%s · %s · +%d/-%d (%d files)", num, pick(j.Get("merged").Bool(), "merged", j.Get("state").String()), j.Get("additions").Int(), j.Get("deletions").Int(), j.Get("changed_files").Int()),
			joinNonEmpty(" · ", fmt.Sprintf("Issue #%s · %s · %d comments", num, j.Get("state").String(), j.Get("comments").Int()), pick(lbls == "", "", "["+lbls+"]")))
		return mk(fmt.Sprintf("%s/%s/%s", webBase, parts[2], num), fmt.Sprintf("%s/%s#%s: %s", owner, repo, num, j.Get("title").String()), j.Get("user.login").String(), j.Get("created_at").String(), stats, body, body), nil

	case len(parts) >= 5 && parts[2] == "releases" && parts[3] == "tag":
		for _, seg := range parts[4:] {
			if seg == "" || seg == "." || seg == ".." {
				return nil, errInvalidRepoPath
			}
		}
		tag := strings.Join(parts[4:], "/")
		j, err := getJSON("/releases/tags/"+url.PathEscape(tag), "")
		tn, body := j.Get("tag_name").String(), j.Get("body").String()
		title := cmp.Or(strings.TrimSpace(j.Get("name").String()), tn)
		if err != nil || title == "" {
			return nil, cmp.Or(err, ErrEmptyContent)
		}
		return mk(webBase+"/releases/tag/"+tag, fmt.Sprintf("%s/%s Release %s", owner, repo, title), j.Get("author.login").String(), j.Get("published_at").String(), "Tag "+tn, body, body), nil

	case len(parts) >= 4 && parts[2] == "commit":
		sha := parts[3]
		if !isValidRepoSegment(sha) {
			return nil, errInvalidRepoPath
		}
		j, err := getJSON("/commits/"+url.PathEscape(sha), "commit.message")
		if err != nil {
			return nil, err
		}
		msg := strings.TrimSpace(j.Get("commit.message").String())
		first, _, _ := strings.Cut(msg, "\n")
		stats := fmt.Sprintf("Commit %s · +%d/-%d (%d files)", sha[:min(len(sha), 7)], j.Get("stats.additions").Int(), j.Get("stats.deletions").Int(), len(j.Get("files").Array()))
		return mk(webBase+"/commit/"+sha, fmt.Sprintf("%s/%s: %s", owner, repo, first), cmp.Or(j.Get("author.login").String(), j.Get("commit.author.name").String()), j.Get("commit.author.date").String(), stats, msg, msg), nil

	case len(parts) >= 5 && parts[2] == "blob":
		ref := parts[3]
		if ref == "" || ref == "." || ref == ".." {
			return nil, errInvalidRepoPath
		}
		segs := parts[4:]
		escapedSegs := make([]string, len(segs))
		for i, seg := range segs {
			if seg == "" || seg == "." || seg == ".." {
				return nil, errInvalidRepoPath
			}
			escapedSegs[i] = url.PathEscape(seg)
		}
		fp := strings.Join(segs, "/")
		escapedFP := strings.Join(escapedSegs, "/")
		txt, err := getRaw(fmt.Sprintf("/contents/%s?ref=%s", escapedFP, url.QueryEscape(ref)), 1<<20)
		if err != nil || txt == "" {
			return nil, cmp.Or(err, ErrEmptyContent)
		}
		return mk(fmt.Sprintf("%s/blob/%s/%s", webBase, url.PathEscape(ref), escapedFP), fmt.Sprintf("%s/%s: %s", owner, repo, fp), "", "", "ref "+ref, txt, txt), nil
	}
	var (
		j      gjson.Result
		err    error
		readme string
	)
	if deep {
		util.RunParallel(
			func() { j, err = getJSON("", "full_name") },
			func() { readme, _ = getRaw("/readme", 2<<20) },
		)
	} else {
		j, err = getJSON("", "full_name")
	}
	if err != nil {
		return nil, err
	}
	full, desc := j.Get("full_name").String(), strings.TrimSpace(j.Get("description").String())
	stats := joinNonEmpty(" · ", j.Get("language").String(), "★"+formatCountEN(int(j.Get("stargazers_count").Int())), "Forks "+formatCountEN(int(j.Get("forks_count").Int())), strings.TrimPrefix(j.Get("license.spdx_id").String(), "NOASSERTION"))
	body := fmt.Sprintf("Open Issues: %d\nDescription: %s", j.Get("open_issues_count").Int(), desc)
	if deep && readme != "" {
		body += "\n\nREADME:\n" + readme
	}
	return mk(cmp.Or(j.Get("html_url").String(), webBase), full, "", j.Get("pushed_at").String(), stats,
		joinNonEmpty(" | ", desc, prefixed("Tags: ", strings.Join(gjsonStrings(j.Get("topics"), 5), ", "))), body), nil
}

// --- 2. arXiv Extractor & PDF Helper ---

func (s *Service) extractArxiv(ctx context.Context, cli *http.Client, targetURL string, deep bool) (*Result, error) {
	id := findSubmatch(arxivIDRe, targetURL)
	if id == "" {
		return s.extractGenericHTML(ctx, cli, targetURL, deep)
	}
	var (
		body    []byte
		err     error
		pdfText string
	)
	_, pdfErr := detectPDFToText()
	if deep && pdfErr == nil {
		util.RunParallel(
			func() {
				body, _, err = fetchOK(ctx, cli, s.endpoint("arxiv")+"/api/query?id_list="+url.QueryEscape(id), 2<<20, nil)
			},
			func() {
				if pdf, _, perr := fetchOK(ctx, cli, s.endpoint("arxivPDF")+"/pdf/"+id+".pdf", 10<<20, nil); perr == nil && len(pdf) > 0 {
					if txt, eerr := ExtractPDFPages(ctx, pdf, 1, 4); eerr == nil {
						pdfText = txt
					}
				}
			},
		)
	} else {
		body, _, err = fetchOK(ctx, cli, s.endpoint("arxiv")+"/api/query?id_list="+url.QueryEscape(id), 2<<20, nil)
	}
	if err != nil {
		return nil, err
	}
	var feed struct {
		Entries []struct {
			Title     string   `xml:"title"`
			Summary   string   `xml:"summary"`
			Published string   `xml:"published"`
			Authors   []string `xml:"author>name"`
			Cats      []struct {
				T string `xml:"term,attr"`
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
	for i, a := range e.Authors {
		e.Authors[i] = strings.TrimSpace(a)
	}
	authors := slices.DeleteFunc(e.Authors, func(s string) bool { return s == "" })
	var cats []string
	for _, c := range e.Cats {
		if len(cats) < 3 && c.T != "" {
			cats = append(cats, c.T)
		}
	}
	shortAuthors := strings.Join(authors, ", ")
	if len(authors) > 4 {
		shortAuthors = strings.Join(authors[:4], ", ") + fmt.Sprintf(" et al. (%d人)", len(authors))
	}
	raw := fmt.Sprintf("arXiv:%s (%s)\nTitle: %s\nAuthors: %s\nAbstract: %s", id, clipDate(e.Published), title, strings.Join(authors, ", "), abstract)
	if pdfText != "" {
		raw += "\n\nPDF Excerpt (pages 1-4):\n" + util.ClipRunes(pdfText, 5000)
	}
	return &Result{
		Platform: "arxiv", CanonicalURL: "https://arxiv.org/abs/" + id, Title: title, Author: shortAuthors,
		PublishedAt: clipDate(e.Published), Stats: joinNonEmpty(" · ", "arXiv:"+id, strings.Join(cats, ", ")),
		Summary: util.ClipRunes(abstract, 360), RawText: raw,
	}, nil
}

// ExtractPDFPages extracts text from pdfBytes using pdftotext with bounded concurrency and stdout cap.
func ExtractPDFPages(ctx context.Context, pdfBytes []byte, firstPage, lastPage int) (string, error) {
	bin, err := detectPDFToText()
	if err != nil {
		return "", fmt.Errorf("pdftotext unavailable: %w", err)
	}
	select {
	case pdfSem <- struct{}{}:
		defer func() { <-pdfSem }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	tmp, err := os.CreateTemp("", "fatfish-*.pdf")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, werr := tmp.Write(pdfBytes)
	if _ = tmp.Close(); werr != nil {
		return "", werr
	}
	args := []string{"-layout"}
	if firstPage > 0 {
		args = append(args, "-f", strconv.Itoa(firstPage))
	}
	if lastPage > 0 {
		args = append(args, "-l", strconv.Itoa(lastPage))
	}
	cmd := exec.CommandContext(ctx, bin, append(args, tmp.Name(), "-")...)
	cmd.WaitDelay = 2 * time.Second
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("pdftotext start: %w", err)
	}
	const maxPDFText = 512 << 10
	out, rerr := io.ReadAll(io.LimitReader(stdout, maxPDFText+1))
	truncated := len(out) > maxPDFText
	if truncated {
		out = out[:maxPDFText]
		_ = stdout.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}
	wErr := cmd.Wait()
	if rerr != nil {
		return "", fmt.Errorf("pdftotext read: %w", rerr)
	}
	if wErr != nil && !truncated && len(out) == 0 {
		return "", fmt.Errorf("pdftotext failed: %w", wErr)
	}
	return strings.TrimSpace(string(out)), nil
}

// --- 3. HuggingFace / hf-mirror Extractor (gjson) ---

func (s *Service) extractHuggingFace(ctx context.Context, cli *http.Client, u *url.URL, deep bool) (*Result, error) {
	parts := splitPathParts(u.Path)
	if len(parts) < 2 {
		return s.extractGenericHTML(ctx, cli, u.String(), deep)
	}
	kind, owner, repo := "models", parts[0], parts[1]
	if (parts[0] == "datasets" || parts[0] == "spaces") && len(parts) >= 3 {
		kind, owner, repo = parts[0], parts[1], parts[2]
	}
	if !isValidRepoSegment(owner) || !isValidRepoSegment(repo) {
		return nil, errInvalidRepoPath
	}
	repoID := owner + "/" + repo
	escRepoID := url.PathEscape(owner) + "/" + url.PathEscape(repo)
	rawPrefix, escRawPrefix := repoID, escRepoID
	if kind != "models" {
		rawPrefix = kind + "/" + repoID
		escRawPrefix = kind + "/" + escRepoID
	}
	var metaBody, readmeBody []byte
	var usedBase string
	var lastErr error
	firstBase := cmp.Or(s.endpoint("hfMirror"), s.endpoint("hfOrigin"))
	if firstBase != "" {
		util.RunParallel(
			func() {
				if b, _, err := fetchOK(ctx, cli, fmt.Sprintf("%s/api/%s/%s", firstBase, kind, escRepoID), 2<<20, nil); err == nil {
					metaBody, usedBase = b, firstBase
				} else {
					lastErr = err
				}
			},
			func() {
				if rb, _, err := fetchOK(ctx, cli, fmt.Sprintf("%s/%s/raw/main/README.md", firstBase, escRawPrefix), 2<<20, nil); err == nil {
					readmeBody = rb
				}
			},
		)
	}
	if len(metaBody) == 0 {
		if fb := s.endpoint("hfOrigin"); fb != "" && fb != firstBase {
			util.RunParallel(
				func() {
					if b, _, err := fetchOK(ctx, cli, fmt.Sprintf("%s/api/%s/%s", fb, kind, escRepoID), 2<<20, nil); err == nil {
						metaBody, usedBase = b, fb
					} else {
						lastErr = err
					}
				},
				func() {
					if len(readmeBody) == 0 {
						if rb, _, err := fetchOK(ctx, cli, fmt.Sprintf("%s/%s/raw/main/README.md", fb, escRawPrefix), 2<<20, nil); err == nil {
							readmeBody = rb
						}
					}
				},
			)
		}
	}
	if len(metaBody) == 0 {
		return nil, cmp.Or(lastErr, ErrEmptyContent)
	}
	_ = usedBase
	j := gjson.ParseBytes(metaBody)
	stats := joinNonEmpty(" · ", j.Get("pipeline_tag").String(), posStat("dl ", int(j.Get("downloads").Int()), ""), posStat("♥", int(j.Get("likes").Int()), ""))
	readme := ""
	if len(readmeBody) > 0 {
		readme = strings.TrimSpace(string(readmeBody))
		if rest, ok := strings.CutPrefix(readme, "---"); ok {
			if _, body, ok := strings.Cut(rest, "\n---"); ok {
				readme = strings.TrimSpace(body)
			}
		}
	}
	raw := joinNonEmpty("\n", fmt.Sprintf("HuggingFace %s: %s", strings.TrimSuffix(kind, "s"), repoID), prefixed("Stats: ", stats), prefixed("\nREADME:\n", util.ClipRunes(readme, pick(deep, 5000, 1200))))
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
	body, _, err := fetchOK(ctx, cli, fmt.Sprintf("%s/%s/status/%s", s.endpoint("twitter"), url.PathEscape(m[1]), url.PathEscape(m[2])), 2<<20, map[string]string{"Accept": "application/json"})
	if err != nil {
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
		text = pick(low == "" || strings.HasPrefix(low, "https://x.com/i/article/") || strings.HasPrefix(low, "https://twitter.com/i/article/") || strings.HasPrefix(low, "https://t.co/"), artBody, text+"\n\n"+artBody)
	}
	var imgs []MediaAsset
	seen := make(map[string]struct{})
	addPhotos := func(r gjson.Result) {
		for _, p := range r.Array() {
			appendImg(&imgs, seen, p.Get("url").String(), nil, int(p.Get("width").Int()), int(p.Get("height").Int()), 9)
		}
	}
	addPhotos(tw.Get("media.photos"))
	for _, mi := range append([]gjson.Result{art.Get("cover_media.media_info")}, art.Get("media_entities.#.media_info").Array()...) {
		appendImg(&imgs, seen, cmp.Or(mi.Get("original_img_url").String(), mi.Get("url").String()), nil, int(mi.Get("original_img_width").Int()), int(mi.Get("original_img_height").Int()), 9)
	}
	if len(imgs) == 0 {
		addPhotos(tw.Get("quote.media.photos"))
	}
	var video *MediaAsset
	var coverURL string
	var durSec int
	if v0 := tw.Get("media.videos.0"); v0.Exists() && strings.TrimSpace(v0.Get("url").String()) != "" {
		video = &MediaAsset{Kind: MediaVideo, URL: strings.TrimSpace(v0.Get("url").String()), Width: int(v0.Get("width").Int()), Height: int(v0.Get("height").Int())}
		durSec, coverURL = int(v0.Get("duration").Float()), normalizeHTTPS(v0.Get("thumbnail_url").String())
	}
	if text == "" && len(imgs) == 0 && video == nil {
		return nil, ErrEmptyContent
	}
	name, screen := tw.Get("author.name").String(), tw.Get("author.screen_name").String()
	author := pick(screen == "", name, pick(name != "", fmt.Sprintf("%s (@%s)", name, screen), "@"+screen))
	stats := joinNonEmpty(" · ", pick(artTitle != "", "长文", ""),
		posStat("♥", int(tw.Get("likes").Int()), ""), posStat("RT ", int(tw.Get("retweets").Int()), ""),
		posStat("💬", int(tw.Get("replies").Int()), ""), posStat("", int(tw.Get("views").Int()), " views"),
		pick(len(imgs) > 0, fmt.Sprintf("附%d图", len(imgs)), ""))
	var repost *Result
	if qt := strings.TrimSpace(tw.Get("quote.text").String()); qt != "" {
		qa := tw.Get("quote.author.name").String() + pick(tw.Get("quote.author.screen_name").String() != "", "(@"+tw.Get("quote.author.screen_name").String()+")", "")
		text += fmt.Sprintf("\n[引用 %s]: %s", qa, qt)
		repost = &Result{Platform: "twitter", Author: qa, Summary: util.ClipRunes(collapseSpaces(qt), 240)}
	}
	title, created := cmp.Or(artTitle, author+" 的推文"), tw.Get("created_at").String()
	return &Result{
		Platform: "twitter", CanonicalURL: fmt.Sprintf("https://x.com/%s/status/%s", cmp.Or(screen, m[1]), m[2]),
		Title: title, Author: author, PublishedAt: created, Stats: stats,
		Summary: util.ClipRunes(collapseSpaces(text), 360), CoverURL: cmp.Or(coverURL, firstImgURL(imgs)),
		RawText: fmt.Sprintf("X/Twitter Post by %s\nTitle: %s\nStats: %s\nDate: %s\n\n%s", author, title, stats, created, util.ClipRunes(text, 6500)),
		Images:  imgs, Video: video, DurationSec: durSec, Repost: repost,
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
	data, ct, err := fetchOK(ctx, cli, targetURL, pick(deep, int64(10<<20), int64(8<<20)), htmlReqHeaders)
	if err != nil {
		return nil, err
	}
	utf8HTML := decodeHTMLToUTF8(data, ct)
	if !strings.Contains(utf8HTML, "js_content") && util.ContainsAny(utf8HTML, "环境异常", "去验证", "wappoc_appmsgcaptcha", "访问过于频繁", "此内容因违规无法查看") {
		return nil, ErrBlockedBySite
	}
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(utf8HTML))
	if err != nil {
		return nil, err
	}
	metas := collectMetaMap(doc)
	title := cleanMetaText(doc.Find("#activity-name").First().Text())
	if title == "" {
		title = metaFromMap(metas, true, "og:title", "twitter:title")
	}
	if title == "" {
		title = cleanMetaText(findSubmatch(wxMsgTitleRe, utf8HTML))
	}
	author := cleanMetaText(doc.Find("#js_name").First().Text())
	if author == "" {
		author = metaFromMap(metas, true, "author")
	}
	if author == "" {
		author = cleanMetaText(findSubmatch(wxNickRe, utf8HTML))
	}
	desc := metaFromMap(metas, true, "og:description", "description")
	if desc == "" {
		desc = cleanMetaText(findSubmatch(wxMsgDescRe, utf8HTML))
	}
	pubStr := ""
	if ts, perr := strconv.ParseInt(findSubmatch(wxCreateRe, utf8HTML), 10, 64); perr == nil && ts > 1_000_000_000 {
		pubStr = time.Unix(ts, 0).Format("2006-01-02")
	}
	wxHdr := map[string]string{"User-Agent": defaultBrowserUA, "Referer": "https://mp.weixin.qq.com/"}
	coverURL := normalizeHTTPS(metaFromMap(metas, false, "og:image", "twitter:image"))
	if coverURL == "" {
		coverURL = normalizeHTTPS(decodeWeixinJSURL(findSubmatch(wxCoverRe, utf8HTML)))
	}
	var imgs []MediaAsset
	seen := make(map[string]struct{})
	if blk := findSubmatch(wxPicBlockRe, utf8HTML); strings.Contains(blk, "cdn_url") {
		for _, m := range wxPicCDNRe.FindAllStringSubmatch(blk, 12) {
			if u := normalizeHTTPS(decodeWeixinJSURL(m[1])); isLikelyContentImageURL(u) {
				appendImg(&imgs, seen, u, wxHdr, 0, 0, 9)
			}
		}
	}
	contentSel := doc.Find("#js_content").First()
	contentSel.Find("img").Each(func(_ int, sel *goquery.Selection) {
		src := cmp.Or(strings.TrimSpace(sel.AttrOr("data-src", "")), strings.TrimSpace(sel.AttrOr("src", "")))
		dt, w, h := strings.ToLower(strings.TrimSpace(sel.AttrOr("data-type", ""))), parseIntAttr(sel, "data-w", "width"), parseIntAttr(sel, "data-h", "height")
		ratio, _ := strconv.ParseFloat(strings.TrimSpace(sel.AttrOr("data-ratio", "")), 64)
		if src == "" || dt == "gif" || dt == "svg" || util.ContainsAny(strings.ToLower(src), "mmbiz_gif", "wx_fmt=gif", "wx_fmt=svg") || (w > 0 && w < 160) || (h > 0 && h < 100) || (ratio > 0 && ratio < 0.18) {
			return
		}
		if u := normalizeHTTPS(decodeWeixinJSURL(src)); isLikelyContentImageURL(u) {
			appendImg(&imgs, seen, u, wxHdr, w, h, 9)
		}
	})
	contentSel.Find("script, style, noscript").Remove()
	bodyText := collapseSpaces(contentSel.Text())
	if title == "" && bodyText == "" {
		return nil, ErrEmptyContent
	}
	if isBlockedPageTitle(title) {
		return nil, ErrBlockedBySite
	}
	raw := joinNonEmpty("\n", "微信公众号文章", "Title: "+title, prefixed("Account: ", author), prefixed("Published: ", pubStr), prefixed("Description: ", desc), prefixed("\nContent:\n", util.ClipRunes(bodyText, 6000)))
	return &Result{
		Platform: "weixin", CanonicalURL: CanonicalizeURL(targetURL), Title: title, Author: author, PublishedAt: pubStr,
		Stats: pick(len(imgs) > 0, fmt.Sprintf("含%d图", len(imgs)), ""), Summary: util.ClipRunes(cmp.Or(bodyText, collapseSpaces(desc)), 360),
		RawText: raw, CoverURL: cmp.Or(coverURL, firstImgURL(imgs)), CoverHeaders: wxHdr, Images: imgs,
	}, nil
}

// --- 6. Generic HTML Extractor (go-readability/v2 + OG metadata) ---

func isNonContentRedirectURL(rawURL string) bool {
	low := strings.ToLower(strings.TrimSpace(rawURL))
	if low == "" {
		return false
	}
	u, err := url.Parse(low)
	if err != nil {
		return false
	}
	h, p, q := u.Hostname(), u.Path, u.RawQuery
	if h == "verify.meituan.com" {
		return true
	}
	if util.ContainsAny(p, "/cube/evoke/", "/evoke/", "/web-scan-login", "/scan-login", "/qrlogin", "/qrcode/login") {
		return true
	}
	return util.ContainsAny(q, "imeituan://", "imeituan%3a%2f%2f", "dianping://", "dianping%3a%2f%2f", "weixin://", "weixin%3a%2f%2f", "alipays://", "alipays%3a%2f%2f", "taobao://", "taobao%3a%2f%2f")
}

func (s *Service) extractGenericHTML(ctx context.Context, cli *http.Client, targetURL string, deep bool) (*Result, error) {
	data, ct, code, finalURL, err := netutil.FetchLimitedWithFinalURL(ctx, cli, targetURL, pick(deep, int64(8<<20), int64(2<<20)), htmlReqHeaders)
	if err != nil {
		return nil, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		return nil, ErrBlockedBySite
	}
	if code >= 400 {
		return nil, fmt.Errorf("HTTP %d", code)
	}
	if finalURL != "" && netutil.ValidateURL(finalURL) == nil {
		if fu, perr := url.Parse(finalURL); perr == nil {
			if !deep && isIgnoredHost(fu.Hostname(), s.st.Load().opts.IgnoreDomains) {
				return nil, ErrUnsupportedContent
			}
			if isNonContentRedirectURL(finalURL) {
				return nil, ErrBlockedBySite
			}
			targetURL = finalURL
		}
	}
	lowCT := strings.ToLower(ct)
	if lowCT != "" && !util.ContainsAny(lowCT, "text/html", "application/xhtml", "text/plain") {
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedContent, ct)
	}
	utf8Text := decodeHTMLToUTF8(data, ct)
	if strings.Contains(lowCT, "text/plain") {
		if clean := strings.TrimSpace(utf8Text); clean != "" {
			return &Result{Platform: "generic", CanonicalURL: CanonicalizeURL(targetURL), Title: util.ClipRunes(collapseSpaces(clean), 60), Summary: util.ClipRunes(collapseSpaces(clean), 320), RawText: util.ClipRunes(clean, 8000)}, nil
		}
		return nil, ErrEmptyContent
	}
	baseU, _ := url.Parse(targetURL)
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(utf8Text))
	if err != nil {
		return nil, err
	}
	// Extract metadata, h1, title, and primary-container images in one pass BEFORE mutating the DOM with readability.
	metas := collectMetaMap(doc)
	docTitle := cleanMetaText(doc.Find("head title").First().Text())
	if docTitle == "" {
		docTitle = cleanMetaText(doc.Find("title").First().Text())
	}
	h1Text := cleanMetaText(doc.Find("h1").First().Text())
	coverHdr := map[string]string{"User-Agent": defaultBrowserUA, "Referer": targetURL}
	var imgs []MediaAsset
	seen := make(map[string]struct{})
	imgRoot := doc.Find("article, main, [role='main'], .article-content, .post-content, #content").First()
	hadImgRoot := imgRoot.Length() > 0
	if hadImgRoot {
		imgRoot.Find("img").Each(func(_ int, sel *goquery.Selection) {
			u := resolveImgURL(baseU, cmp.Or(sel.AttrOr("data-original", ""), sel.AttrOr("data-src", ""), sel.AttrOr("src", "")))
			w, h := parseIntAttr(sel, "data-w", "width"), parseIntAttr(sel, "data-h", "height")
			if isLikelyContentImageURL(u) && (w == 0 || w >= 160) && (h == 0 || h >= 100) {
				appendImg(&imgs, seen, u, coverHdr, w, h, 6)
			}
		})
	}
	// Capture a lightweight plain-text fallback from the already-parsed DOM before ParseAndMutate mutates it
	// so thin pages never need a second multi-MB HTML parse.
	fallbackBody := extractPlainBodyText(doc.Nodes[0], 12000)
	rp := readability.NewParser()
	rp.MaxElemsToParse = 25000
	art, rerr := rp.ParseAndMutate(doc.Nodes[0], baseU)
	mainText := ""
	if rerr == nil && art.Node != nil {
		var tb bytes.Buffer
		if art.RenderText(&tb) == nil {
			mainText = collapseSpaces(tb.String())
		}
	}
	title := metaFromMap(metas, true, "og:title", "twitter:title")
	if title == "" {
		title = docTitle
	}
	if title == "" {
		title = cleanMetaText(art.Title())
	}
	if title == "" {
		title = h1Text
	}
	if isBlockedPageTitle(title) {
		return nil, ErrBlockedBySite
	}
	author := metaFromMap(metas, true, "author", "article:author", "og:site_name")
	if author == "" {
		author = cmp.Or(cleanMetaText(art.Byline()), cleanMetaText(art.SiteName()))
	}
	desc := metaFromMap(metas, true, "og:description", "twitter:description", "description")
	if desc == "" {
		desc = cleanMetaText(art.Excerpt())
	}
	if h1Text != "" && utf8.RuneCountInString(title) <= 6 && utf8.RuneCountInString(h1Text) >= 8 && utf8.RuneCountInString(h1Text) <= 90 {
		author, title = cmp.Or(author, title), h1Text
	}
	if utf8.RuneCountInString(mainText) < 40 {
		if bt := collapseSpaces(fallbackBody); utf8.RuneCountInString(bt) > utf8.RuneCountInString(mainText) {
			mainText = bt
		}
	}
	mainRunes := utf8.RuneCountInString(mainText)
	if (title == "" && desc == "" && mainRunes < 20) || (title == "" && mainRunes < 80) {
		return nil, ErrEmptyContent
	}
	if (mainRunes <= 200 && util.ContainsAny(strings.ToLower(title+" "+mainText), "enable javascript and cookies to continue", "checking your browser before accessing", "please verify you are a human", "cloudflare ray id")) || isLowValueGenericPage(title, desc, mainText, fallbackBody) {
		return nil, ErrBlockedBySite
	}
	coverRaw := metaFromMap(metas, false, "og:image", "twitter:image", "twitter:image:src")
	if coverRaw == "" {
		coverRaw = art.ImageURL()
	}
	coverURL := resolveImgURL(baseU, coverRaw)
	if !isLikelyContentImageURL(coverURL) {
		coverURL = ""
	}
	if !hadImgRoot && rerr == nil && art.Node != nil {
		goquery.NewDocumentFromNode(art.Node).Find("img").Each(func(_ int, sel *goquery.Selection) {
			u := resolveImgURL(baseU, cmp.Or(sel.AttrOr("data-original", ""), sel.AttrOr("data-src", ""), sel.AttrOr("src", "")))
			w, h := parseIntAttr(sel, "data-w", "width"), parseIntAttr(sel, "data-h", "height")
			if isLikelyContentImageURL(u) && (w == 0 || w >= 160) && (h == 0 || h >= 100) {
				appendImg(&imgs, seen, u, coverHdr, w, h, 6)
			}
		})
	}
	summary := collapseSpaces(desc)
	switch {
	case summary == "" || (mainText != "" && strings.Contains(mainText, summary) && mainRunes > utf8.RuneCountInString(summary)+60):
		summary = mainText
	case mainText != "" && !strings.Contains(mainText, summary):
		summary += " | " + util.ClipRunes(mainText, 240)
	}
	raw := joinNonEmpty("\n", prefixed("Title: ", title), prefixed("Source/Author: ", author), prefixed("Description: ", desc), prefixed("\nContent:\n", util.ClipRunes(mainText, 7500)))
	return &Result{
		Platform: "generic", CanonicalURL: CanonicalizeURL(targetURL), Title: util.ClipRunes(title, 120),
		Author: util.ClipRunes(author, 60), Summary: util.ClipRunes(summary, 320), RawText: raw,
		CoverURL: cmp.Or(coverURL, firstImgURL(imgs)), CoverHeaders: coverHdr, Images: imgs,
	}, nil
}

// --- Shared HTML & Text Helpers ---

var (
	wxJSReplacer   = strings.NewReplacer(`\x0a`, " ", `\x0A`, " ", `\x0d`, " ", `\x0D`, " ", `\x26`, "&", `\x27`, "'", `\x22`, `"`, `\x3c`, "<", `\x3e`, ">", `\x5c`, `\`, `\/`, "/", `\r\n`, " ", `\n`, " ", `\r`, " ", `\t`, " ")
	wxURLReplacer  = strings.NewReplacer(`\x26amp;`, "&", `\x26`, "&", `\/`, "/")
	lowValueShells = []string{"小红书 - 你的生活兴趣社区", "小红书", "爱发电 · 连接创作者与粉丝的会员制平台", "爱发电", "知乎 - 有问题", "抖音-记录美好生活", "微博", "腾讯文档", "美团", "大众点评", "小黑盒", "百度网盘", "夸克网盘", "微云分享", "闲鱼宝贝详情", "打开小程序", "qq-轻松做自己", "登录", "注册", "sign in", "log in", "document", "untitled", "index", "home", "loading", "vite app", "react app", "vue app", "next.js", "nuxt", "网页", "页面", "404"}
)

func decodeWeixinJSURL(s string) string {
	return html.UnescapeString(wxURLReplacer.Replace(strings.TrimSpace(s)))
}
func isDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}
func clipDate(iso string) string { iso = strings.TrimSpace(iso); return iso[:min(len(iso), 10)] }
func splitPathParts(p string) []string {
	return strings.FieldsFunc(p, func(r rune) bool { return r == '/' })
}

func decodeHTMLToUTF8(data []byte, ct string) string {
	lowCT := strings.ToLower(ct)
	// Fast-path: skip charset transcoding buffer copies when already declared or valid UTF-8 without non-UTF-8 meta charset.
	if strings.Contains(lowCT, "utf-8") || strings.Contains(lowCT, "utf8") {
		return string(data)
	}
	if utf8.Valid(data) {
		head := strings.ToLower(string(data[:min(len(data), 4096)]))
		if !util.ContainsAny(head, "gbk", "gb2312", "gb18030", "big5", "shift_jis", "euc-jp", "iso-8859", "windows-125") {
			return string(data)
		}
	}
	if r, err := charset.NewReader(bytes.NewReader(data), ct); err == nil {
		if b, err := io.ReadAll(io.LimitReader(r, 10<<20)); err == nil {
			return string(b)
		}
	}
	return string(data)
}

func extractPlainBodyText(root *xhtm.Node, maxBytes int) string {
	if root == nil {
		return ""
	}
	var body *xhtm.Node
	var findBody func(*xhtm.Node)
	findBody = func(n *xhtm.Node) {
		if body != nil {
			return
		}
		if n.Type == xhtm.ElementNode && strings.EqualFold(n.Data, "body") {
			body = n
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			findBody(c)
		}
	}
	findBody(root)
	if body == nil {
		body = root
	}
	var sb strings.Builder
	var walk func(*xhtm.Node)
	walk = func(n *xhtm.Node) {
		if sb.Len() >= maxBytes {
			return
		}
		if n.Type == xhtm.ElementNode {
			switch strings.ToLower(n.Data) {
			case "script", "style", "noscript", "svg", "nav", "footer", "header", "aside", "iframe", "form":
				return
			}
		} else if n.Type == xhtm.TextNode {
			if t := strings.TrimSpace(n.Data); t != "" {
				if sb.Len() > 0 {
					sb.WriteByte(' ')
				}
				sb.WriteString(t)
			}
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(body)
	return sb.String()
}

func resolveImgURL(base *url.URL, raw string) string {
	if raw = strings.TrimSpace(html.UnescapeString(raw)); raw == "" || strings.HasPrefix(strings.ToLower(raw), "data:") {
		return ""
	}
	if base != nil && !strings.HasPrefix(raw, "//") {
		if u, err := base.Parse(raw); err == nil && (u.Scheme == "http" || u.Scheme == "https") {
			return normalizeHTTPS(u.String())
		}
	}
	return normalizeHTTPS(raw)
}

func cleanMetaText(s string) string {
	if s = html.UnescapeString(wxJSReplacer.Replace(strings.TrimSpace(s))); strings.Contains(s, "<") && strings.Contains(s, ">") {
		if doc, err := goquery.NewDocumentFromReader(strings.NewReader(s)); err == nil {
			s = doc.Text()
		}
	}
	return collapseSpaces(html.UnescapeString(s))
}

// collectMetaMap scans <meta> tags once (scoping to <head> when present) instead of 7-11 full-DOM selector walks.
func collectMetaMap(doc *goquery.Document) map[string]string {
	m := make(map[string]string, 16)
	scope := doc.Find("head meta")
	if scope.Length() == 0 {
		scope = doc.Find("meta")
	}
	scope.Each(func(_ int, sel *goquery.Selection) {
		val, ok := sel.Attr("content")
		if !ok || strings.TrimSpace(val) == "" {
			return
		}
		if prop, ok := sel.Attr("property"); ok {
			k := strings.ToLower(strings.TrimSpace(prop))
			if k != "" && m[k] == "" {
				m[k] = val
			}
		}
		if name, ok := sel.Attr("name"); ok {
			k := strings.ToLower(strings.TrimSpace(name))
			if k != "" && m[k] == "" {
				m[k] = val
			}
		}
	})
	return m
}

func metaFromMap(m map[string]string, clean bool, keys ...string) string {
	for _, k := range keys {
		if v := m[strings.ToLower(k)]; v != "" {
			if t := pick(clean, cleanMetaText(v), strings.TrimSpace(html.UnescapeString(v))); t != "" {
				return t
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

func matchesLowValueShellTitle(low string) bool {
	return low == "" || slices.ContainsFunc(lowValueShells, func(s string) bool { return low == s || strings.HasPrefix(low, s) })
}

func isMarketingBoilerplateDesc(lowDesc string) bool {
	return util.ContainsAny(lowDesc,
		"将创作的自由还给创作者",
		"让创作者简单地获得稳定收入的粉丝赞助平台",
		"小红书，标记我的生活",
		"玩家高能聚集地",
		"专业pc与主机玩家社区",
		"推出的一款云服务产品",
		"推出的一款网络音乐服务产品",
		"为您提供文件的网络备份",
		"极速秒存的私密云盘",
		"下载小黑盒查看更多精彩内容",
	)
}

func isLowValueGenericPage(title, desc, body string, extraBody ...string) bool {
	low, lowDesc, lowBody := strings.ToLower(strings.TrimSpace(title)), strings.ToLower(strings.TrimSpace(desc)), strings.ToLower(strings.TrimSpace(body))
	fullBody := lowBody
	if len(extraBody) > 0 && strings.TrimSpace(extraBody[0]) != "" {
		eb := strings.ToLower(collapseSpaces(extraBody[0]))
		if lowBody == "" || strings.Contains(eb, lowBody) {
			fullBody = eb
		} else {
			fullBody = lowBody + " " + eb
		}
	}
	bodyRunes, fullRunes, descRunes := utf8.RuneCountInString(lowBody), utf8.RuneCountInString(fullBody), utf8.RuneCountInString(lowDesc)
	if strings.Contains(lowDesc, "腾讯文档-空白页") || (low == "腾讯文档" && fullRunes < 120) ||
		(fullRunes < 280 && util.ContainsAny(fullBody, "app 内打开", "app内打开", "在app内打开") && util.ContainsAny(fullBody, "备案号", "隐私政策", "应用权限")) ||
		(fullRunes < 280 && util.ContainsAny(fullBody, "备案号", "京icp备", "沪icp备", "粤icp备", "浙icp备", "公网安备") && (util.ContainsAny(fullBody, "适用年龄", "应用权限", "隐私政策", "三快科技", "下载") || matchesLowValueShellTitle(low))) ||
		(fullRunes < 200 && util.ContainsAny(low+" "+lowDesc+" "+fullBody, "请输入提取码", "输入提取码", "文件分享已过期", "打开小程序", "极速秒存的私密云盘", "夸克网盘分享", "微云分享", "闲鱼宝贝详情", "qq-轻松做自己")) ||
		(fullRunes < 140 && util.ContainsAny(fullBody, "服务协议", "权利声明", "版权投诉") && util.ContainsAny(low+" "+lowDesc, "网盘", "云盘", "登录", "分享")) ||
		(strings.Contains(low, "小黑盒") && (lowDesc == low || descRunes < 20 || isMarketingBoilerplateDesc(lowDesc)) && fullRunes < 100) ||
		(bodyRunes < 60 && isMarketingBoilerplateDesc(lowDesc)) ||
		(bodyRunes < 80 && util.ContainsAny(low+" "+lowDesc+" "+fullBody, "此对话是使用 gemini 创建的", "created with gemini", "直接体验 google ai 黑科技", "登录 google 应用", "sign in to continue", "log in to view")) {
		return true
	}
	// Pure CSR SPA shell: visible body repeats only <title> (no real body text) alongside boilerplate or empty description.
	stripped := strings.TrimSpace(strings.ReplaceAll(fullBody, low, ""))
	if utf8.RuneCountInString(stripped) < 25 {
		if isMarketingBoilerplateDesc(lowDesc) {
			return true
		}
		if descRunes < 15 && matchesLowValueShellTitle(low) {
			return true
		}
	}
	return descRunes < 15 && bodyRunes < 40 && matchesLowValueShellTitle(low)
}

func collapseSpaces(s string) string {
	s = strings.Map(func(r rune) rune {
		return pick((r >= 0xE000 && r <= 0xF8FF) || (r >= 0xF0000 && r <= 0xFFFFD) || (r >= 0x100000 && r <= 0x10FFFD), ' ', r)
	}, s)
	return strings.Join(strings.Fields(strings.ReplaceAll(s, "图片加载中", " ")), " ")
}

func normalizeHTTPS(raw string) string {
	if raw = strings.TrimSpace(raw); strings.HasPrefix(raw, "//") {
		return "https:" + raw
	}
	if rest, ok := strings.CutPrefix(raw, "http://"); ok {
		if u, err := url.Parse(raw); err == nil && (u.Hostname() == "127.0.0.1" || strings.EqualFold(u.Hostname(), "localhost") || u.Hostname() == "::1") {
			return raw
		}
		return "https://" + rest
	}
	return raw
}

func formatDuration(sec int) string {
	sec = max(sec, 0)
	if h := sec / 3600; h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, (sec%3600)/60, sec%60)
	}
	return fmt.Sprintf("%02d:%02d", sec/60, sec%60)
}

func formatCountEN(n int) string {
	if n >= 1_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000)
	}
	return pick(n >= 1_000, fmt.Sprintf("%.1fk", float64(n)/1_000), strconv.Itoa(n))
}
