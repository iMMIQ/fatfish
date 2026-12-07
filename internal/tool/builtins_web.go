package tool

import (
	"archive/zip"
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	readability "codeberg.org/readeck/go-readability/v2"
	"github.com/PuerkitoBio/goquery"
	"github.com/tidwall/gjson"
	"github.com/xuri/excelize/v2"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/util"
	"github.com/iMMIQ/fatfish/internal/vec"
)

// --- 3. web_search ---

type WebSearchArgs struct {
	Query  string `json:"query" jsonschema:"required,description=Search query string"`
	Engine string `json:"engine,omitempty" jsonschema:"enum=bing,enum=baidu,enum=github,enum=hf_mirror,enum=arxiv,description=Search source (default bing)"`
	Limit  int    `json:"limit,omitempty" jsonschema:"description=Max results to return (default 5, max 10)"`
}

type SpecializedWebSearchArgs struct {
	Query  string `json:"query" jsonschema:"required,description=Search query string"`
	Engine string `json:"engine,omitempty" jsonschema:"enum=github,enum=hf_mirror,enum=arxiv,description=Specialized search source (default github)"`
	Limit  int    `json:"limit,omitempty" jsonschema:"description=Max results to return (default 5, max 10)"`
}

type SpecializedWebSearchTool struct{ base *WebSearchTool }

func NewSpecializedWebSearchTool(base *WebSearchTool) *SpecializedWebSearchTool {
	return &SpecializedWebSearchTool{base: base}
}
func (t *SpecializedWebSearchTool) Name() string   { return "web_search" }
func (t *SpecializedWebSearchTool) ReadOnly() bool { return true }
func (t *SpecializedWebSearchTool) Description() string {
	return "Specialized search ONLY for GitHub repositories (github), HuggingFace models (hf_mirror), and academic papers (arxiv). For all general web, news, travel, restaurant, or local queries, use mcp_web_search_prime_web_search_prime instead."
}
func (t *SpecializedWebSearchTool) Execute(ctx context.Context, tc ToolContext, args SpecializedWebSearchArgs) (ToolResult, error) {
	return t.base.Execute(ctx, tc, WebSearchArgs{Query: args.Query, Engine: cmp.Or(strings.TrimSpace(args.Engine), "github"), Limit: args.Limit})
}

type WebSearchTool struct{ httpBox *netutil.ClientBox }

func NewWebSearchTool(allowHosts []string) *WebSearchTool {
	return &WebSearchTool{httpBox: netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 15 * time.Second, AllowHosts: allowHosts})}
}
func (t *WebSearchTool) UpdateAllowHosts(allowHosts []string) { t.httpBox.UpdateAllowHosts(allowHosts) }
func (t *WebSearchTool) Name() string                         { return "web_search" }
func (t *WebSearchTool) ReadOnly() bool                       { return true }
func (t *WebSearchTool) Description() string {
	return "Specialized search for github/hf_mirror/arxiv, or emergency fallback (bing/baidu) ONLY when mcp_web_search_prime_web_search_prime fails or errors. Do NOT call bing/baidu alongside web_search_prime for normal web, news, hotel, or travel queries."
}

type htmlSearchSpec struct {
	urlTpl, itemSel, linkSel, snipSel string
	snipLimit                         int
	headers                           map[string]string
	requireHref                       bool
}

var htmlSearchSpecs = map[string]htmlSearchSpec{
	"bing":  {"https://www.bing.com/search?q=%s", "li.b_algo", "h2 a", "p", 300, map[string]string{"Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}, true},
	"baidu": {"https://www.baidu.com/s?wd=%s", "div.result, div.c-container", "h3 a", "", 220, nil, false},
}

func (t *WebSearchTool) Execute(ctx context.Context, _ ToolContext, args WebSearchArgs) (ToolResult, error) {
	q := strings.TrimSpace(args.Query)
	if q == "" {
		return ToolResult{}, errors.New("web_search: query is required")
	}
	limit := args.Limit
	if limit <= 0 || limit > 10 {
		limit = 5
	}
	eng := cmp.Or(strings.ToLower(strings.TrimSpace(args.Engine)), "bing")
	var out string
	var err error
	switch eng {
	case "github":
		out, err = t.searchGitHub(ctx, q, limit)
	case "hf_mirror":
		out, err = t.searchHFMirror(ctx, q, limit)
	case "arxiv":
		out, err = t.searchArxiv(ctx, q, limit)
	case "baidu":
		out, err = t.searchHTML(ctx, htmlSearchSpecs["baidu"], q, limit)
	default:
		out, err = t.searchHTML(ctx, htmlSearchSpecs["bing"], q, limit)
	}
	if err != nil {
		return ToolResult{}, err
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData("web_search:"+eng, clipRunes(out, 6000))}, nil
}

func (t *WebSearchTool) searchHTML(ctx context.Context, spec htmlSearchSpec, q string, limit int) (string, error) {
	body, _, _, err := netutil.FetchLimited(ctx, t.httpBox.Get(), fmt.Sprintf(spec.urlTpl, url.QueryEscape(q)), 2<<20, spec.headers)
	if err != nil {
		return "", err
	}
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	var lines []string
	doc.Find(spec.itemSel).EachWithBreak(func(_ int, s *goquery.Selection) bool {
		a := s.Find(spec.linkSel).First()
		title, href := util.ClipRunes(a.Text(), 160), util.ClipRunes(a.AttrOr("href", ""), 300)
		snip := s.Text()
		if spec.snipSel != "" {
			snip = s.Find(spec.snipSel).First().Text()
		}
		if title != "" && (!spec.requireHref || href != "") {
			lines = append(lines, fmt.Sprintf("- %s\n  URL: %s\n  %s", title, href, util.ClipRunes(snip, spec.snipLimit)))
		}
		return len(lines) < limit
	})
	return cmp.Or(strings.Join(lines, "\n"), "(no results)"), nil
}

func (t *WebSearchTool) searchGitHub(ctx context.Context, q string, limit int) (string, error) {
	body, _, _, err := netutil.FetchLimited(ctx, t.httpBox.Get(), fmt.Sprintf("https://api.github.com/search/repositories?q=%s&per_page=%d", url.QueryEscape(q), limit), 2<<20, map[string]string{"Accept": "application/vnd.github+json"})
	if err != nil {
		return "", err
	}
	var lines []string
	for _, it := range gjson.GetBytes(body, "items").Array() {
		lines = append(lines, fmt.Sprintf("- %s [%s ★%d] %s\n  %s", it.Get("full_name").String(), it.Get("language").String(), it.Get("stargazers_count").Int(), util.ClipRunes(it.Get("html_url").String(), 260), util.ClipRunes(it.Get("description").String(), 260)))
	}
	return cmp.Or(strings.Join(lines, "\n"), "(no repositories found)"), nil
}

func (t *WebSearchTool) searchHFMirror(ctx context.Context, q string, limit int) (string, error) {
	body, _, _, err := netutil.FetchLimited(ctx, t.httpBox.Get(), fmt.Sprintf("https://hf-mirror.com/api/models?search=%s&limit=%d", url.QueryEscape(q), limit), 2<<20, nil)
	if err != nil {
		return "", err
	}
	var lines []string
	for _, it := range gjson.ParseBytes(body).Array() {
		id := it.Get("id").String()
		lines = append(lines, fmt.Sprintf("- %s [%s, dl=%d, likes=%d] https://hf-mirror.com/%s", id, it.Get("pipeline_tag").String(), it.Get("downloads").Int(), it.Get("likes").Int(), id))
	}
	return cmp.Or(strings.Join(lines, "\n"), "(no models found)"), nil
}

func (t *WebSearchTool) searchArxiv(ctx context.Context, q string, limit int) (string, error) {
	body, _, _, err := netutil.FetchLimited(ctx, t.httpBox.Get(), fmt.Sprintf("https://export.arxiv.org/api/query?search_query=all:%s&start=0&max_results=%d", url.QueryEscape(q), limit), 2<<20, nil)
	if err != nil {
		return "", err
	}
	var feed struct {
		Entries []struct {
			ID      string `xml:"id"`
			Title   string `xml:"title"`
			Summary string `xml:"summary"`
		} `xml:"entry"`
	}
	if err := xml.Unmarshal(body, &feed); err != nil {
		return "", err
	}
	var lines []string
	for _, e := range feed.Entries {
		lines = append(lines, fmt.Sprintf("- %s\n  %s\n  %s", strings.Join(strings.Fields(e.Title), " "), strings.TrimSpace(e.ID), util.ClipSingleLine(e.Summary, 220)))
	}
	return cmp.Or(strings.Join(lines, "\n"), "(no papers found)"), nil
}

// --- 4. read_source ---

type ReadSourceArgs struct {
	URL       string `json:"url" jsonschema:"required,description=URL to read (supports bilibili, douyin, xiaohongshu, weibo, kuaishou, netease music, github, arxiv, hf-mirror/huggingface, x/twitter, weixin articles, generic web pages, and .pdf/.xlsx/.docx/.txt files)"`
	Query     string `json:"query,omitempty" jsonschema:"description=Optional question or keywords to semantically extract the most relevant sections from long video transcripts, financial reports, PDFs, or spreadsheets"`
	Pages     string `json:"pages,omitempty" jsonschema:"description=Optional PDF page range e.g. '1-5' or '12-18' for targeted reading"`
	Translate bool   `json:"translate,omitempty" jsonschema:"description=Optionally translate long foreign text to Simplified Chinese via internal translator"`
}

type ReadSourceTool struct {
	httpBox      *netutil.ClientBox
	parser       atomic.Pointer[parser.Service]
	sharedParser atomic.Bool
	hub          *infer.Hub
}

func NewReadSourceTool(hub *infer.Hub, allowHosts []string) *ReadSourceTool {
	t := &ReadSourceTool{httpBox: netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 25 * time.Second, AllowHosts: allowHosts}), hub: hub}
	t.parser.Store(parser.NewService(parser.Options{AllowHosts: allowHosts, Timeout: 15 * time.Second}))
	return t
}

func (t *ReadSourceTool) SetParser(p *parser.Service) {
	if p != nil {
		t.parser.Store(p)
		t.sharedParser.Store(true)
	}
}

func (t *ReadSourceTool) UpdateAllowHosts(allowHosts []string) {
	t.httpBox.UpdateAllowHosts(allowHosts)
	if !t.sharedParser.Load() {
		if p := t.parser.Load(); p != nil {
			p.UpdateOptions(parser.Options{AllowHosts: allowHosts, Timeout: 15 * time.Second})
		}
	}
}

func (t *ReadSourceTool) Name() string   { return "read_source" }
func (t *ReadSourceTool) ReadOnly() bool { return true }
func (t *ReadSourceTool) Description() string {
	return "Deep-read Bilibili videos (AI summary, timestamped subtitles, UP pinned comments, automatic local ASR fallback), Douyin/Xiaohongshu/Weibo/Kuaishou posts & short-video ASR, Netease Music, GitHub repos/issues/PRs, arXiv papers, HuggingFace models, X/Twitter posts, WeChat articles, web pages, and PDF/XLSX/DOCX/TXT documents."
}

func (t *ReadSourceTool) Execute(ctx context.Context, _ ToolContext, args ReadSourceArgs) (ToolResult, error) {
	rawURL := strings.TrimSpace(args.URL)
	if err := netutil.ValidateURL(rawURL); err != nil {
		return ToolResult{}, err
	}
	u, _ := url.Parse(rawURL)
	host, lowPath := strings.ToLower(u.Hostname()), strings.ToLower(u.Path)
	firstPage, lastPage := parsePageRange(args.Pages)
	isDoc := firstPage > 0 || lastPage > 0 || strings.HasSuffix(lowPath, ".xlsx") || strings.HasSuffix(lowPath, ".docx") || (strings.HasSuffix(lowPath, ".pdf") && !strings.Contains(host, "arxiv.org"))

	var content string
	var err error
	if psvc := t.parser.Load(); !isDoc && psvc != nil {
		res, perr := psvc.Parse(ctx, rawURL, parser.ParseOptions{Deep: true})
		switch {
		case perr == nil && res != nil:
			if !res.HasTranscript && t.hub != nil {
				t.tryVideoASRFallback(ctx, psvc, res)
			}
			content = res.FormatForReadSource()
		case errors.Is(perr, parser.ErrUnsupportedContent):
			content, err = t.readGenericOrDoc(ctx, rawURL, firstPage, lastPage)
		default:
			err = perr
		}
	} else {
		content, err = t.readGenericOrDoc(ctx, rawURL, firstPage, lastPage)
	}
	if err != nil {
		return ToolResult{}, err
	}
	if q := strings.TrimSpace(args.Query); q != "" && len([]rune(content)) > 5000 {
		content = t.selectRelevantChunks(ctx, content, q, 6, 7500)
	} else if len([]rune(content)) > 8000 && strings.Contains(content, "\nSubtitles") {
		content = clipBilibiliTranscriptBalanced(content, 8000)
	}
	if args.Translate && t.hub != nil && len([]rune(content)) > 40 {
		if tr, err := t.hub.Translate(ctx, clipRunes(content, 4000), "Simplified Chinese"); err == nil && tr != "" {
			content = tr
		}
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData(rawURL, clipRunes(content, 8000))}, nil
}

func (t *ReadSourceTool) tryVideoASRFallback(ctx context.Context, psvc *parser.Service, res *parser.Result) {
	if psvc == nil || res == nil || t.hub == nil {
		return
	}
	asrCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	var media []byte
	var fname string
	var err error
	switch {
	case res.Platform == "bilibili" && res.VideoBvid != "" && res.VideoCid > 0 && res.DurationSec > 0 && res.DurationSec <= 600:
		media, fname, err = psvc.FetchBilibiliAudio(asrCtx, res.VideoBvid, res.VideoCid, 10<<20)
	case res.Audio != nil && strings.TrimSpace(res.Audio.URL) != "" && res.DurationSec <= 300:
		media, err = psvc.FetchMedia(asrCtx, *res.Audio, 10<<20)
		fname = res.Platform + ".m4a"
	case res.Video != nil && strings.TrimSpace(res.Video.URL) != "" && res.DurationSec <= 300:
		media, err = psvc.FetchMedia(asrCtx, *res.Video, 10<<20)
		fname = res.Platform + ".mp4"
	default:
		return
	}
	if err != nil || len(media) == 0 {
		return
	}
	if transcript, err := t.hub.TranscribeWithTimeout(asrCtx, fname, media, 20*time.Second); err == nil && strings.TrimSpace(transcript) != "" {
		res.HasTranscript = true
		res.RawText = strings.TrimSpace(res.RawText) + "\n\nSubtitles (Local ASR):\n" + clipRunes(strings.TrimSpace(transcript), 16000)
		psvc.CacheDeepResult(res)
	}
}

func clipBilibiliTranscriptBalanced(content string, maxRunes int) string {
	idx := strings.Index(content, "\nSubtitles")
	if idx < 0 {
		return clipRunes(content, maxRunes)
	}
	nl := strings.IndexByte(content[idx+1:], '\n')
	if nl < 0 {
		return clipRunes(content, maxRunes)
	}
	prefix := content[:idx+nl+2]
	avail := maxRunes - len([]rune(prefix)) - 64
	if avail < 600 {
		return clipRunes(content, maxRunes)
	}
	bodyRunes := []rune(strings.TrimSpace(content[idx+nl+2:]))
	if len(bodyRunes) <= avail {
		return content
	}
	headLen, midLen := avail*30/100, avail*35/100
	tailLen, midStart := avail-headLen-midLen, (len(bodyRunes)-midLen)/2
	return prefix + strings.TrimSpace(string(bodyRunes[:headLen])) + "\n...(middle excerpt)...\n" +
		strings.TrimSpace(string(bodyRunes[midStart:midStart+midLen])) + "\n...(ending excerpt)...\n" +
		strings.TrimSpace(string(bodyRunes[len(bodyRunes)-tailLen:]))
}

func (t *ReadSourceTool) readGenericOrDoc(ctx context.Context, rawURL string, firstPage, lastPage int) (string, error) {
	data, ct, code, err := netutil.FetchLimited(ctx, t.httpBox.Get(), rawURL, 10<<20, nil)
	if err != nil || code >= 400 {
		return "", cmp.Or(err, fmt.Errorf("HTTP %d", code))
	}
	lowPath, lowCT := strings.ToLower(rawURL), strings.ToLower(ct)
	parsed, perr := url.Parse(rawURL)
	if perr == nil && parsed.Path != "" {
		lowPath = strings.ToLower(parsed.Path)
	}
	switch {
	case strings.Contains(lowCT, "application/pdf") || strings.HasSuffix(lowPath, ".pdf"):
		return parser.ExtractPDFPages(ctx, data, firstPage, lastPage)
	case strings.Contains(lowCT, "spreadsheetml") || strings.HasSuffix(lowPath, ".xlsx"):
		return extractXLSXText(data)
	case strings.Contains(lowCT, "wordprocessingml") || strings.HasSuffix(lowPath, ".docx"):
		return extractDOCXText(data)
	case strings.Contains(lowCT, "text/html"):
		if art, rerr := readability.FromReader(bytes.NewReader(data), parsed); rerr == nil && art.Node != nil {
			var tb bytes.Buffer
			if art.RenderText(&tb) == nil {
				if body := strings.Join(strings.Fields(tb.String()), " "); body != "" {
					if title := strings.TrimSpace(art.Title()); title != "" {
						return "Title: " + title + "\n" + body, nil
					}
					return body, nil
				}
			}
		}
		doc, derr := goquery.NewDocumentFromReader(bytes.NewReader(data))
		if derr != nil {
			return string(data), nil
		}
		doc.Find("script, style, noscript, svg, nav, footer").Remove()
		body := strings.Join(strings.Fields(doc.Find("body").Text()), " ")
		if title := strings.TrimSpace(doc.Find("title").First().Text()); title != "" {
			return "Title: " + title + "\n" + body, nil
		}
		return body, nil
	default:
		return string(data), nil
	}
}

func parsePageRange(spec string) (int, int) {
	spec = strings.TrimSpace(spec)
	if aStr, bStr, ok := strings.Cut(spec, "-"); ok {
		a, _ := strconv.Atoi(strings.TrimSpace(aStr))
		b, _ := strconv.Atoi(strings.TrimSpace(bStr))
		if a > 0 {
			if b >= a {
				return a, b
			}
			return a, a + 5
		}
	}
	if p, err := strconv.Atoi(spec); err == nil && p > 0 {
		return p, p
	}
	return 0, 0
}

func (t *ReadSourceTool) selectRelevantChunks(ctx context.Context, content, query string, topK, maxRunes int) string {
	return selectRelevantChunksWithHub(ctx, t.hub, content, query, topK, maxRunes)
}

func selectRelevantChunksWithHub(ctx context.Context, hub *infer.Hub, content, query string, topK, maxRunes int) string {
	chunks := splitOverlappingChunks(content, 1000, 150, 64)
	if len(chunks) <= topK {
		return clipRunes(content, maxRunes)
	}
	type scored struct {
		idx   int
		score float64
	}
	scores := make([]scored, len(chunks))
	for i, c := range chunks {
		scores[i] = scored{idx: i, score: lexicalOverlapScore(c, query)}
	}
	if hub != nil {
		if rres, err := hub.Rerank(ctx, query, chunks); err == nil && len(rres) > 0 {
			for _, r := range rres {
				if r.Index >= 0 && r.Index < len(scores) {
					scores[r.Index].score = r.Score*0.85 + scores[r.Index].score*0.15
				}
			}
		} else if embs, err := hub.Embed(ctx, append([]string{query}, chunks...)); err == nil && len(embs) == len(chunks)+1 {
			vec.NormalizeInPlace(embs[0])
			for i := range chunks {
				vec.NormalizeInPlace(embs[i+1])
				scores[i].score = float64(vec.Dot(embs[0], embs[i+1]))*0.80 + scores[i].score*0.20
			}
		}
	}
	slices.SortFunc(scores, func(a, b scored) int { return cmp.Compare(b.score, a.score) })
	scores = scores[:min(len(scores), topK)]
	slices.SortFunc(scores, func(a, b scored) int { return cmp.Compare(a.idx, b.idx) })

	var b strings.Builder
	fmt.Fprintf(&b, "[Document Semantic Excerpt for query=%q (%d/%d chunks selected)]\n", query, len(scores), len(chunks))
	if scores[0].idx != 0 {
		b.WriteString("--- [Opening Header] ---\n" + clipRunes(chunks[0], 500) + "\n\n")
	}
	for _, sc := range scores {
		fmt.Fprintf(&b, "--- [Section %d/%d] ---\n%s\n\n", sc.idx+1, len(chunks), chunks[sc.idx])
	}
	return clipRunes(strings.TrimSpace(b.String()), maxRunes)
}

func splitOverlappingChunks(s string, chunkRunes, overlap, maxChunks int) []string {
	r := []rune(strings.TrimSpace(s))
	if len(r) == 0 {
		return nil
	}
	var out []string
	for start, step := 0, max(chunkRunes-overlap, 100); start < len(r) && len(out) < maxChunks; start += step {
		end := min(start+chunkRunes, len(r))
		out = append(out, strings.TrimSpace(string(r[start:end])))
		if end == len(r) {
			break
		}
	}
	return out
}

func lexicalOverlapScore(chunk, query string) float64 {
	cLow, qLow := strings.ToLower(chunk), strings.ToLower(strings.TrimSpace(query))
	if qLow == "" {
		return 0
	}
	terms := make(map[string]struct{})
	for _, tok := range strings.Fields(qLow) {
		rs := []rune(tok)
		if len(rs) >= 2 {
			terms[tok] = struct{}{}
		}
		for i := 0; i+1 < len(rs); i++ {
			if rs[i] > 127 && rs[i+1] > 127 {
				terms[string(rs[i:i+2])] = struct{}{}
			}
		}
	}
	if len(terms) == 0 {
		return map[bool]float64{true: 1.0}[strings.Contains(cLow, qLow)]
	}
	hits := 0
	for term := range terms {
		if strings.Contains(cLow, term) {
			hits++
		}
	}
	return float64(hits) / float64(len(terms))
}

const (
	maxDocUnzipBytes  = 32 << 20
	maxDocXMLBytes    = 16 << 20
	maxDocOutputBytes = 256 << 10
)

func extractXLSXText(xlsxBytes []byte) (string, error) {
	f, err := excelize.OpenReader(bytes.NewReader(xlsxBytes), excelize.Options{UnzipSizeLimit: maxDocUnzipBytes, UnzipXMLSizeLimit: maxDocXMLBytes})
	if err != nil {
		return "", err
	}
	defer f.Close()
	var b strings.Builder
	for _, sheet := range f.GetSheetList() {
		fmt.Fprintf(&b, "## Sheet: %s\n", sheet)
		rows, err := f.GetRows(sheet)
		if err != nil {
			continue
		}
		for i, row := range rows {
			if i >= 120 || b.Len() >= maxDocOutputBytes {
				b.WriteString("...(truncated rows)\n")
				break
			}
			b.WriteString(strings.Join(row, "\t") + "\n")
		}
	}
	return b.String(), nil
}

func extractDOCXText(docxBytes []byte) (string, error) {
	zr, err := zip.NewReader(bytes.NewReader(docxBytes), int64(len(docxBytes)))
	if err != nil {
		return "", err
	}
	for _, f := range zr.File {
		if f.Name != "word/document.xml" {
			continue
		}
		if f.UncompressedSize64 > maxDocXMLBytes {
			return "", fmt.Errorf("docx: word/document.xml exceeds %d MiB limit", maxDocXMLBytes>>20)
		}
		rc, err := f.Open()
		if err != nil {
			return "", err
		}
		defer rc.Close()
		dec := xml.NewDecoder(io.LimitReader(rc, maxDocXMLBytes))
		var out strings.Builder
		for {
			tok, err := dec.Token()
			if errors.Is(err, io.EOF) || err != nil {
				break
			}
			switch x := tok.(type) {
			case xml.CharData:
				out.Write(x)
			case xml.EndElement:
				if x.Name.Local == "p" {
					out.WriteByte('\n')
				}
			}
			if out.Len() >= maxDocOutputBytes {
				out.WriteString("\n...(truncated)")
				break
			}
		}
		return strings.TrimSpace(out.String()), nil
	}
	return "", errors.New("docx: word/document.xml not found")
}

func isAllDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

func clipRunes(s string, max int) string {
	if r := []rune(s); len(r) > max {
		return string(r[:max]) + "\n...(truncated)"
	}
	return s
}
