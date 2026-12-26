package tool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/PuerkitoBio/goquery"
	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/netutil"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/util"
	"github.com/iMMIQ/fatfish/internal/vec"
)

// --- 3. web_search ---

type WebSearchArgs struct {
	Query  string `json:"query" jsonschema:"required" jsonschema_description:"Search query"`
	Engine string `json:"engine,omitempty" jsonschema:"enum=bing,enum=baidu,enum=github,enum=hf_mirror,enum=arxiv" jsonschema_description:"default bing"`
	Limit  int    `json:"limit,omitempty" jsonschema_description:"Max results (default 5, max 10)"`
}

type SpecializedWebSearchArgs struct {
	Query  string `json:"query" jsonschema:"required" jsonschema_description:"Search query"`
	Engine string `json:"engine,omitempty" jsonschema:"enum=github,enum=hf_mirror,enum=arxiv" jsonschema_description:"default github"`
	Limit  int    `json:"limit,omitempty" jsonschema_description:"Max results (default 5, max 10)"`
}

type SpecializedWebSearchTool struct{ *WebSearchTool }

func NewSpecializedWebSearchTool(base *WebSearchTool) *SpecializedWebSearchTool {
	return &SpecializedWebSearchTool{WebSearchTool: base}
}
func (t *SpecializedWebSearchTool) Description() string {
	return "Specialized search ONLY for github, hf_mirror, and arxiv. For general web queries use deepseek_search/web_search_prime/google_search."
}
func (t *SpecializedWebSearchTool) Execute(ctx context.Context, tc ToolContext, args SpecializedWebSearchArgs) (ToolResult, error) {
	return t.WebSearchTool.Execute(ctx, tc, WebSearchArgs{Query: args.Query, Engine: cmp.Or(strings.TrimSpace(args.Engine), "github"), Limit: args.Limit})
}

type WebSearchTool struct{ httpBox *netutil.ClientBox }

func NewWebSearchTool(allowHosts []string) *WebSearchTool {
	return &WebSearchTool{httpBox: netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 15 * time.Second, AllowHosts: allowHosts})}
}
func (t *WebSearchTool) UpdateAllowHosts(allowHosts []string) { t.httpBox.UpdateAllowHosts(allowHosts) }
func (t *WebSearchTool) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	t.httpBox.UpdateConfig(allowHosts, overseasProxyURL)
}
func (t *WebSearchTool) Name() string   { return "web_search" }
func (t *WebSearchTool) ReadOnly() bool { return true }
func (t *WebSearchTool) Description() string {
	return "Search github/hf_mirror/arxiv, or fallback bing/baidu ONLY if deepseek_search/web_search_prime/google_search fails."
}

type searchSpec struct {
	urlTpl, empty, itemSel, linkSel, snipSel string
	snipLimit                                int
	requireHref                              bool
	headers                                  map[string]string
}

var searchSpecs = map[string]searchSpec{
	"bing":      {"https://www.bing.com/search?q=%s", "(no results)", "li.b_algo", "h2 a", "p", 300, true, map[string]string{"Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}},
	"baidu":     {"https://www.baidu.com/s?wd=%s", "(no results)", "div.result, div.c-container", "h3 a", "", 220, false, nil},
	"github":    {"https://api.github.com/search/repositories?q=%s&per_page=%d", "(no repositories found)", "", "", "", 0, false, map[string]string{"Accept": "application/vnd.github+json"}},
	"hf_mirror": {"https://hf-mirror.com/api/models?search=%s&limit=%d", "(no models found)", "", "", "", 0, false, nil},
	"arxiv":     {"https://export.arxiv.org/api/query?search_query=all:%s&start=0&max_results=%d", "(no papers found)", "", "", "", 0, false, nil},
}

func (t *WebSearchTool) Execute(ctx context.Context, _ ToolContext, args WebSearchArgs) (ToolResult, error) {
	q := strings.TrimSpace(args.Query)
	if q == "" {
		return ToolResult{}, errors.New("web_search: query is required")
	}
	limit, eng := pick(args.Limit > 0 && args.Limit <= 10, args.Limit, 5), cmp.Or(strings.ToLower(strings.TrimSpace(args.Engine)), "bing")
	spec, ok := searchSpecs[eng]
	if !ok {
		eng, spec = "bing", searchSpecs["bing"]
	}
	var reqURL string
	if strings.Contains(spec.urlTpl, "%d") {
		reqURL = fmt.Sprintf(spec.urlTpl, url.QueryEscape(q), limit)
	} else {
		reqURL = fmt.Sprintf(spec.urlTpl, url.QueryEscape(q))
	}
	body, _, code, err := netutil.FetchLimited(ctx, t.httpBox.Get(), reqURL, 2<<20, spec.headers)
	if err != nil {
		return ToolResult{}, err
	}
	if code < 200 || code >= 300 {
		return ToolResult{}, fmt.Errorf("web_search(%s): HTTP %d", eng, code)
	}
	var lines []string
	switch eng {
	case "github":
		for _, it := range gjson.GetBytes(body, "items").Array() {
			lines = append(lines, fmt.Sprintf("- %s [%s ★%d] %s\n  %s", it.Get("full_name").String(), it.Get("language").String(), it.Get("stargazers_count").Int(), util.ClipRunes(it.Get("html_url").String(), 260), util.ClipRunes(it.Get("description").String(), 260)))
		}
	case "hf_mirror":
		for _, it := range gjson.ParseBytes(body).Array() {
			id := it.Get("id").String()
			lines = append(lines, fmt.Sprintf("- %s [%s, dl=%d, likes=%d] https://hf-mirror.com/%s", id, it.Get("pipeline_tag").String(), it.Get("downloads").Int(), it.Get("likes").Int(), id))
		}
	case "arxiv":
		var feed struct {
			Entries []struct {
				ID      string `xml:"id"`
				Title   string `xml:"title"`
				Summary string `xml:"summary"`
			} `xml:"entry"`
		}
		if err := xml.Unmarshal(body, &feed); err != nil {
			return ToolResult{}, err
		}
		for _, e := range feed.Entries {
			lines = append(lines, fmt.Sprintf("- %s\n  %s\n  %s", strings.Join(strings.Fields(e.Title), " "), strings.TrimSpace(e.ID), util.ClipSingleLine(e.Summary, 220)))
		}
	default:
		doc, err := goquery.NewDocumentFromReader(bytes.NewReader(body))
		if err != nil {
			return ToolResult{}, err
		}
		doc.Find(spec.itemSel).EachWithBreak(func(_ int, s *goquery.Selection) bool {
			a := s.Find(spec.linkSel).First()
			title, href, snip := util.ClipRunes(a.Text(), 160), util.ClipRunes(a.AttrOr("href", ""), 300), s.Text()
			if spec.snipSel != "" {
				snip = s.Find(spec.snipSel).First().Text()
			}
			if title != "" && (!spec.requireHref || href != "") {
				lines = append(lines, fmt.Sprintf("- %s\n  URL: %s\n  %s", title, href, util.ClipRunes(snip, spec.snipLimit)))
			}
			return len(lines) < limit
		})
	}
	return ToolResult{TextForLLM: netutil.WrapExternalData("web_search:"+eng, clipRunes(cmp.Or(strings.Join(lines, "\n"), spec.empty), 6000))}, nil
}

// --- 4. read_source ---

type ReadSourceArgs struct {
	URL       string `json:"url" jsonschema:"required" jsonschema_description:"Target URL (social video/posts, GitHub, arXiv, HF, WeChat, web page, or PDF/XLSX/DOCX/TXT)"`
	Query     string `json:"query,omitempty" jsonschema_description:"Optional focus query for sections/subtitles"`
	Pages     string `json:"pages,omitempty" jsonschema_description:"PDF page range e.g. '1-5'"`
	Translate bool   `json:"translate,omitempty" jsonschema_description:"Translate long foreign text to Simplified Chinese"`
}

type ReadSourceTool struct {
	httpBox           *netutil.ClientBox
	parser            atomic.Pointer[parser.Service]
	sharedParser      atomic.Bool
	parserMu          sync.Mutex
	allowHosts        []string
	hub               *infer.Hub
	webReaderFallback func(ctx context.Context, rawURL string) (string, error)
}

func (t *ReadSourceTool) SetWebReaderFallback(fn func(ctx context.Context, rawURL string) (string, error)) {
	t.parserMu.Lock()
	t.webReaderFallback = fn
	t.parserMu.Unlock()
}

func NewReadSourceTool(hub *infer.Hub, allowHosts []string) *ReadSourceTool {
	return NewReadSourceToolWithParser(hub, allowHosts, nil)
}

func NewReadSourceToolWithParser(hub *infer.Hub, allowHosts []string, shared *parser.Service) *ReadSourceTool {
	t := &ReadSourceTool{
		httpBox:    netutil.NewClientBox(netutil.SafeClientOptions{Timeout: 25 * time.Second, AllowHosts: allowHosts}),
		allowHosts: slices.Clone(allowHosts),
		hub:        hub,
	}
	if shared != nil {
		t.parser.Store(shared)
		t.sharedParser.Store(true)
	}
	return t
}
func (t *ReadSourceTool) ensureParser() *parser.Service {
	if p := t.parser.Load(); p != nil {
		return p
	}
	t.parserMu.Lock()
	defer t.parserMu.Unlock()
	if p := t.parser.Load(); p != nil {
		return p
	}
	p := parser.NewService(parser.Options{AllowHosts: t.allowHosts, Timeout: 15 * time.Second})
	t.parser.Store(p)
	return p
}
func (t *ReadSourceTool) SetParser(p *parser.Service) {
	if p != nil {
		t.parser.Store(p)
		t.sharedParser.Store(true)
	}
}
func (t *ReadSourceTool) UpdateAllowHosts(allowHosts []string) {
	t.httpBox.UpdateAllowHosts(allowHosts)
	t.parserMu.Lock()
	t.allowHosts = slices.Clone(allowHosts)
	t.parserMu.Unlock()
	if !t.sharedParser.Load() {
		if p := t.parser.Load(); p != nil {
			p.UpdateOptions(parser.Options{AllowHosts: allowHosts, Timeout: 15 * time.Second})
		}
	}
}
func (t *ReadSourceTool) UpdateHTTPConfig(allowHosts []string, overseasProxyURL string) {
	t.httpBox.UpdateConfig(allowHosts, overseasProxyURL)
	t.parserMu.Lock()
	t.allowHosts = slices.Clone(allowHosts)
	t.parserMu.Unlock()
	if !t.sharedParser.Load() {
		if p := t.parser.Load(); p != nil {
			p.UpdateOptions(parser.Options{AllowHosts: allowHosts, ProxyURL: overseasProxyURL, Timeout: 15 * time.Second})
		}
	}
}
func (t *ReadSourceTool) Name() string           { return "read_source" }
func (t *ReadSourceTool) ReadOnly() bool         { return true }
func (t *ReadSourceTool) Timeout() time.Duration { return 55 * time.Second }
func (t *ReadSourceTool) Description() string {
	return "Deep-read Bilibili/Douyin/XHS/Weibo/Kuaishou videos (subtitles/ASR/comments), GitHub, arXiv, HF, X, WeChat, web pages, and PDF/XLSX/DOCX/TXT."
}

func (t *ReadSourceTool) Execute(ctx context.Context, _ ToolContext, args ReadSourceArgs) (ToolResult, error) {
	rawURL := strings.TrimSpace(args.URL)
	if err := netutil.ValidateURL(rawURL); err != nil {
		return ToolResult{}, err
	}
	u, _ := url.Parse(rawURL)
	host, lowPath := strings.ToLower(u.Hostname()), strings.ToLower(u.Path)
	firstPage, lastPage := parsePageRange(args.Pages)
	psvc := t.ensureParser()
	needDoc := psvc == nil || firstPage > 0 || lastPage > 0 || strings.HasSuffix(lowPath, ".xlsx") || strings.HasSuffix(lowPath, ".docx") || (strings.HasSuffix(lowPath, ".pdf") && !strings.Contains(host, "arxiv.org"))
	t.parserMu.Lock()
	wrFallback := t.webReaderFallback
	t.parserMu.Unlock()
	tryWebReader := func(origErr error) (string, error) {
		if wrFallback == nil || errors.Is(origErr, netutil.ErrBlockedIP) || errors.Is(origErr, netutil.ErrInvalidScheme) {
			return "", origErr
		}
		if fb, ferr := wrFallback(ctx, rawURL); ferr == nil && strings.TrimSpace(fb) != "" {
			return fb, nil
		}
		return "", origErr
	}
	var content string
	if !needDoc {
		if res, err := psvc.Parse(ctx, rawURL, parser.ParseOptions{Deep: true}); err == nil && res != nil {
			if !res.HasTranscript && t.hub != nil {
				t.tryVideoASRFallback(ctx, psvc, res)
			}
			content = res.FormatForReadSource()
		} else if errors.Is(err, parser.ErrUnsupportedContent) {
			needDoc = true
		} else if fb, ferr := tryWebReader(err); ferr == nil {
			content = fb
		} else {
			return ToolResult{}, err
		}
	}
	if needDoc {
		var err error
		if content, err = t.readGenericOrDoc(ctx, rawURL, lowPath, firstPage, lastPage); err != nil {
			if fb, ferr := tryWebReader(err); ferr == nil {
				content = fb
			} else {
				return ToolResult{}, err
			}
		}
	}
	contentRunes := utf8.RuneCountInString(content)
	if q := strings.TrimSpace(args.Query); q != "" && contentRunes > 5000 {
		content = selectRelevantChunksWithHub(ctx, t.hub, content, q, 6, 7500)
		contentRunes = utf8.RuneCountInString(content)
	} else if contentRunes > 8000 && strings.Contains(content, "\nSubtitles") {
		content = clipBilibiliTranscriptBalanced(content, 8000)
		contentRunes = utf8.RuneCountInString(content)
	}
	if args.Translate && t.hub != nil && contentRunes > 40 {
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
		if psvc.HasSidecar() {
			if an, aerr := psvc.AnalyzeVideoRemote(asrCtx, res.Video.URL, "", 0, res.Video.Headers, parser.VideoAnalyzeOptions{
				AudioOnly: true, ExtractAudio: true, MaxAudioDurationSec: 180, MaxBytes: 25 << 20,
			}); aerr == nil && an != nil && len(an.AudioBytes) > 0 {
				media = an.AudioBytes
				fname = cmp.Or(strings.TrimSpace(an.AudioFilename), res.Platform+".m4a")
			}
		}
		if len(media) == 0 {
			media, err = psvc.FetchMedia(asrCtx, *res.Video, 10<<20)
			fname = res.Platform + ".mp4"
		}
	default:
		return
	}
	if err != nil || len(media) == 0 {
		return
	}
	if tr, err := t.hub.TranscribeWithTimeout(asrCtx, fname, media, 20*time.Second); err == nil && strings.TrimSpace(tr) != "" {
		res.HasTranscript = true
		res.RawText = strings.TrimSpace(res.RawText) + "\n\nSubtitles (Local ASR):\n" + clipRunes(strings.TrimSpace(tr), 16000)
		psvc.CacheDeepResult(res)
	}
}

func clipBilibiliTranscriptBalanced(content string, maxRunes int) string {
	idx := strings.Index(content, "\nSubtitles")
	if idx < 0 {
		return clipRunes(content, maxRunes)
	}
	head, body, ok := strings.Cut(content[idx+1:], "\n")
	prefix := content[:idx+1] + head + "\n"
	avail, bodyRunes := maxRunes-len([]rune(prefix))-64, []rune(strings.TrimSpace(body))
	if !ok || avail < 600 {
		return clipRunes(content, maxRunes)
	}
	if len(bodyRunes) <= avail {
		return content
	}
	h, m := avail*30/100, avail*35/100
	t, ms := avail-h-m, (len(bodyRunes)-m)/2
	return prefix + strings.TrimSpace(string(bodyRunes[:h])) + "\n...(middle excerpt)...\n" +
		strings.TrimSpace(string(bodyRunes[ms:ms+m])) + "\n...(ending excerpt)...\n" +
		strings.TrimSpace(string(bodyRunes[len(bodyRunes)-t:]))
}

func (t *ReadSourceTool) readGenericOrDoc(ctx context.Context, rawURL, lowPath string, firstPage, lastPage int) (string, error) {
	data, ct, code, err := netutil.FetchLimited(ctx, t.httpBox.Get(), rawURL, 10<<20, nil)
	if err != nil || code >= 400 {
		return "", cmp.Or(err, fmt.Errorf("HTTP %d", code))
	}
	lowCT := strings.ToLower(ct)
	switch {
	case strings.Contains(lowCT, "application/pdf") || strings.HasSuffix(lowPath, ".pdf"):
		return parser.ExtractPDFPages(ctx, data, firstPage, lastPage)
	case strings.Contains(lowCT, "spreadsheetml") || strings.HasSuffix(lowPath, ".xlsx"):
		return extractXLSXText(data)
	case strings.Contains(lowCT, "wordprocessingml") || strings.HasSuffix(lowPath, ".docx"):
		return extractDOCXText(data)
	case strings.Contains(lowCT, "text/html"):
		doc, err := goquery.NewDocumentFromReader(bytes.NewReader(data))
		if err != nil {
			return string(data), nil
		}
		doc.Find("script, style, noscript, svg, nav, footer").Remove()
		body, title := strings.Join(strings.Fields(doc.Find("body").Text()), " "), strings.TrimSpace(doc.Find("title").First().Text())
		return pick(title != "", "Title: "+title+"\n"+body, body), nil
	default:
		if strings.HasPrefix(lowCT, "image/") || strings.HasPrefix(lowCT, "video/") || strings.HasPrefix(lowCT, "audio/") ||
			strings.Contains(lowCT, "octet-stream") || strings.Contains(lowCT, "zip") || bytes.IndexByte(data[:min(len(data), 1024)], 0) >= 0 {
			return "", fmt.Errorf("read_source: unsupported binary content (%s, %d bytes)", cmp.Or(ct, "binary"), len(data))
		}
		return string(data), nil
	}
}

func parsePageRange(spec string) (int, int) {
	aStr, bStr, hasDash := strings.Cut(strings.TrimSpace(spec), "-")
	a, err := strconv.Atoi(strings.TrimSpace(aStr))
	if err != nil || a <= 0 {
		return 0, 0
	}
	if !hasDash {
		return a, a
	}
	b, _ := strconv.Atoi(strings.TrimSpace(bStr))
	return a, pick(b >= a, b, a+5)
}

func (t *ReadSourceTool) selectRelevantChunks(ctx context.Context, content, query string, topK, maxRunes int) string {
	return selectRelevantChunksWithHub(ctx, t.hub, content, query, topK, maxRunes)
}

func selectRelevantChunksWithHub(ctx context.Context, hub *infer.Hub, content, query string, topK, maxRunes int) string {
	r := []rune(strings.TrimSpace(content))
	var chunks []string
	for start := 0; start < len(r) && len(chunks) < 64; start += 850 {
		end := min(start+1000, len(r))
		chunks = append(chunks, strings.TrimSpace(string(r[start:end])))
		if end == len(r) {
			break
		}
	}
	if len(chunks) <= topK {
		return clipRunes(content, maxRunes)
	}
	type scored struct {
		idx   int
		score float64
	}
	qLow, qTerms := buildQueryTerms(query)
	scores := make([]scored, len(chunks))
	for i, c := range chunks {
		scores[i] = scored{idx: i, score: lexicalOverlapScorePrecomputed(c, qLow, qTerms)}
	}
	if hub != nil {
		// Pre-filter via lexical score to at most 18 candidate chunks (always keeping chunk 0)
		// before calling local Rerank/Embed so 64k-char documents never stall the GPU.
		candIdx := make([]int, len(scores))
		for i := range scores {
			candIdx[i] = i
		}
		if len(candIdx) > 18 {
			slices.SortFunc(candIdx, func(a, b int) int {
				if a == 0 {
					return -1
				}
				if b == 0 {
					return 1
				}
				return cmp.Or(cmp.Compare(scores[b].score, scores[a].score), cmp.Compare(a, b))
			})
			candIdx = candIdx[:18]
		}
		candDocs := make([]string, len(candIdx))
		for i, ci := range candIdx {
			candDocs[i] = chunks[ci]
		}
		rrCtx, rrCancel := context.WithTimeout(ctx, 8*time.Second)
		if rres, err := hub.Rerank(rrCtx, query, candDocs); err == nil && len(rres) > 0 {
			for _, rr := range rres {
				if rr.Index >= 0 && rr.Index < len(candIdx) {
					ci := candIdx[rr.Index]
					scores[ci].score = rr.Score*0.85 + scores[ci].score*0.15
				}
			}
		} else if embs, err := hub.Embed(rrCtx, append([]string{query}, candDocs...)); err == nil && len(embs) == len(candDocs)+1 {
			vec.NormalizeInPlace(embs[0])
			for i, ci := range candIdx {
				vec.NormalizeInPlace(embs[i+1])
				scores[ci].score = float64(vec.Dot(embs[0], embs[i+1]))*0.80 + scores[ci].score*0.20
			}
		}
		rrCancel()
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

func buildQueryTerms(query string) (string, []string) {
	qLow := strings.ToLower(strings.TrimSpace(query))
	if qLow == "" {
		return "", nil
	}
	seen := make(map[string]struct{})
	var out []string
	add := func(t string) {
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			out = append(out, t)
		}
	}
	for tok := range strings.FieldsSeq(qLow) {
		if rs := []rune(tok); len(rs) >= 2 {
			add(tok)
			for i := 0; i+1 < len(rs); i++ {
				if rs[i] > 127 && rs[i+1] > 127 {
					add(string(rs[i : i+2]))
				}
			}
		}
	}
	return qLow, out
}

func lexicalOverlapScorePrecomputed(chunk, qLow string, terms []string) float64 {
	if qLow == "" {
		return 0
	}
	cLow := strings.ToLower(chunk)
	if len(terms) == 0 {
		return pick(strings.Contains(cLow, qLow), 1.0, 0.0)
	}
	hits := 0
	for _, term := range terms {
		if strings.Contains(cLow, term) {
			hits++
		}
	}
	return float64(hits) / float64(len(terms))
}

const maxDocOutputBytes = 256 << 10

func extractXLSXText(xlsxBytes []byte) (string, error) {
	return parser.ExtractXLSXText(xlsxBytes, 120, maxDocOutputBytes)
}

func extractDOCXText(docxBytes []byte) (string, error) {
	return parser.ExtractDOCXText(docxBytes, maxDocOutputBytes)
}

func clipRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || len(s) <= maxRunes || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	byteIdx := 0
	for n := 0; n < maxRunes && byteIdx < len(s); n++ {
		_, sz := utf8.DecodeRuneInString(s[byteIdx:])
		byteIdx += sz
	}
	return s[:byteIdx] + "\n...(truncated)"
}
