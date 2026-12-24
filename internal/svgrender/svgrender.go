package svgrender

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"html"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
)

const (
	FontFamily    = "Noto Sans SC, sans-serif"
	maxCanvasW    = 2200
	maxCanvasH    = 3200
	maxCanvasArea = 5_500_000
)

var (
	fcMu          sync.Mutex
	fcFiles       = map[string]string{}
	fcEnvCache    = map[string][]string{}
	renderSem     = make(chan struct{}, 2)
	detectBackend = sync.OnceValues(func() (string, string) {
		for _, c := range [][2]string{{"rsvg", "rsvg-convert"}, {"resvg", "resvg"}, {"magick", "convert"}} {
			if p, err := exec.LookPath(c[1]); err == nil {
				return c[0], p
			}
		}
		return "", ""
	})
	detectDOT = sync.OnceValues(func() (string, error) {
		return exec.LookPath("dot")
	})
)

func fontConfigEnv(fontPath string) ([]string, error) {
	if strings.TrimSpace(fontPath) == "" {
		return nil, nil
	}
	fcMu.Lock()
	if env, ok := fcEnvCache[fontPath]; ok {
		fcMu.Unlock()
		return env, nil
	}
	fcMu.Unlock()
	abs, err := filepath.Abs(fontPath)
	if err == nil {
		_, err = os.Stat(abs)
	}
	if err != nil {
		return nil, fmt.Errorf("svgrender: font %s: %w", fontPath, err)
	}
	dir := filepath.Dir(abs)
	fcMu.Lock()
	defer fcMu.Unlock()
	if env, ok := fcEnvCache[fontPath]; ok {
		return env, nil
	}
	fc := fcFiles[dir]
	if fc == "" {
		sum := sha256.Sum256([]byte(dir))
		target := filepath.Join(os.TempDir(), "fatfish-fonts-"+hex.EncodeToString(sum[:8])+".conf")
		xmlBody := fmt.Sprintf(`<?xml version="1.0"?><fontconfig><dir>%s</dir><cachedir>%s</cachedir></fontconfig>`,
			html.EscapeString(dir), html.EscapeString(filepath.Join(os.TempDir(), "fatfish-fc")))
		if existing, rerr := os.ReadFile(target); rerr == nil && string(existing) == xmlBody {
			fc, fcFiles[dir] = target, target
		} else if f, e := os.CreateTemp(os.TempDir(), "fatfish-fonts-tmp-*.conf"); e == nil {
			tmpName := f.Name()
			_, werr := f.WriteString(xmlBody)
			cerr := f.Close()
			if werr == nil && cerr == nil && os.Rename(tmpName, target) == nil {
				fc, fcFiles[dir] = target, target
			} else {
				_ = os.Remove(tmpName)
			}
		}
	}
	if fc == "" {
		return nil, nil
	}
	env := append(os.Environ(), "FONTCONFIG_FILE="+fc)
	fcEnvCache[fontPath] = env
	return env, nil
}

func runCmd(ctx context.Context, label, fontPath, stdin, bin string, args ...string) ([]byte, error) {
	env, err := fontConfigEnv(fontPath)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithTimeout(cmp.Or(ctx, context.Background()), 15*time.Second)
	defer cancel()
	select {
	case renderSem <- struct{}{}:
		defer func() { <-renderSem }()
	case <-runCtx.Done():
		return nil, fmt.Errorf("svgrender(%s): %w", label, runCtx.Err())
	}
	var outBuf, errBuf limitedBuffer
	outBuf.limit, errBuf.limit = 16<<20, 64<<10
	cmd := exec.CommandContext(runCtx, bin, args...)
	cmd.WaitDelay = 2 * time.Second
	cmd.Env, cmd.Stdin, cmd.Stdout, cmd.Stderr = env, strings.NewReader(stdin), &outBuf, &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("svgrender(%s): %w: %s", label, err, strings.TrimSpace(errBuf.b.String()))
	}
	if outBuf.overflow {
		return nil, fmt.Errorf("svgrender(%s): output exceeds 16 MiB cap", label)
	}
	return outBuf.b.Bytes(), nil
}

type limitedBuffer struct {
	b        bytes.Buffer
	limit    int
	overflow bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.b.Len()+len(p) > l.limit {
		l.overflow = true
		if rem := l.limit - l.b.Len(); rem > 0 {
			_, _ = l.b.Write(p[:rem])
		}
		return len(p), nil
	}
	return l.b.Write(p)
}

func runDOT(ctx context.Context, dotSrc, fontPath string) ([]byte, error) {
	bin, err := detectDOT()
	if err != nil {
		return nil, fmt.Errorf("svgrender(dot): %w", err)
	}
	return runCmd(ctx, "dot", fontPath, dotSrc, bin, "-Tsvg")
}

// RenderSVG rasterizes an SVG document to PNG bytes using rsvg-convert, resvg, or ImageMagick convert.
func RenderSVG(ctx context.Context, svg, fontPath string) ([]byte, error) {
	switch kind, bin := detectBackend(); kind {
	case "rsvg":
		return runCmd(ctx, kind, fontPath, svg, bin, "-f", "png")
	case "resvg":
		if strings.TrimSpace(fontPath) != "" {
			return runCmd(ctx, kind, fontPath, svg, bin, "--use-font-file", fontPath, "-", "-c")
		}
		return runCmd(ctx, kind, fontPath, svg, bin, "-", "-c")
	case "magick":
		return runCmd(ctx, kind, fontPath, svg, bin, "svg:-", "png:-")
	default:
		return nil, fmt.Errorf("svgrender: no SVG rasterizer found (install librsvg/rsvg-convert, resvg, or imagemagick)")
	}
}

// RenderDOT lays out a Graphviz DOT graph to SVG via `dot -Tsvg` and rasterizes it to PNG.
func RenderDOT(ctx context.Context, dotSrc, fontPath string) ([]byte, error) {
	svg, err := runDOT(ctx, dotSrc, fontPath)
	if err != nil {
		return nil, err
	}
	return RenderSVG(ctx, string(svg), fontPath)
}

// RenderDOTWithHeader runs `dot -Tsvg`, embeds the SVG under a dark title banner, and rasterizes to PNG.
func RenderDOTWithHeader(ctx context.Context, title, subtitle, dotSrc, fontPath string, minW, minH int) ([]byte, error) {
	raw, err := runDOT(ctx, dotSrc, fontPath)
	if err != nil {
		return nil, err
	}
	_, after, ok := strings.Cut(string(raw), "<svg")
	tag, body, ok2 := strings.Cut(after, ">")
	if !ok || !ok2 {
		return nil, fmt.Errorf("svgrender(dot): invalid svg output")
	}
	_, afterVB, _ := strings.Cut(tag, `viewBox="`)
	vb, _, _ := strings.Cut(afterVB, `"`)
	var x0, y0, vw, vh float64
	if _, _ = fmt.Sscanf(vb, "%f %f %f %f", &x0, &y0, &vw, &vh); vw <= 0 || vh <= 0 {
		vw, vh = 800, 420
		vb = "0 0 800 420"
	}
	scale := max(float64(minW-48)/vw, min(1.25, 1600/vw))
	hdrH := HeaderHeight(subtitle)
	if vw*scale > float64(maxCanvasW-48) {
		scale = float64(maxCanvasW-48) / vw
	}
	if vh*scale > float64(maxCanvasH-hdrH-48) {
		scale = min(scale, float64(maxCanvasH-hdrH-48)/vh)
	}
	dw, dh := max(int(vw*scale), 100), max(int(vh*scale), 100)
	w, h := clampCanvasSize(max(minW, dw+48), max(minH, hdrH+dh+48))
	if dw > w-48 {
		dw = max(w-48, 100)
	}
	if dh > h-hdrH-48 {
		dh = max(h-hdrH-48, 100)
	}
	b := New(w, h, "#F8FAFC")
	b.Header("#0F172A", title, subtitle)
	fmt.Fprintf(&b.b, `<svg x="%d" y="%d" width="%d" height="%d" viewBox="%s">%s`, (w-dw)/2, hdrH+(h-hdrH-dh)/2, dw, dh, html.EscapeString(vb), body)
	return b.PNG(ctx, fontPath)
}

func clampCanvasSize(w, h int) (int, int) {
	w = min(max(w, 1), maxCanvasW)
	h = min(max(h, 1), maxCanvasH)
	if int64(w)*int64(h) > maxCanvasArea {
		h = max(1, maxCanvasArea/w)
	}
	return w, h
}

// HeaderHeight returns the banner height used by Builder.Header.
func HeaderHeight(subtitle string) int {
	if strings.TrimSpace(subtitle) != "" {
		return 84
	}
	return 64
}

// Builder emits concise, XML-safe SVG documents for charts, cards, tables, diagrams, and maps.
type Builder struct {
	W, H, clipID int
	b            strings.Builder
}

func New(w, h int, bg string) *Builder {
	w, h = clampCanvasSize(w, h)
	s := &Builder{W: w, H: h}
	fmt.Fprintf(&s.b, `<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d"><style>text{font-family:%s;}</style>`, w, h, w, h, FontFamily)
	if bg != "" {
		s.Rect(0, 0, float64(w), float64(h), bg, "", 0, 0)
	}
	return s
}

func (s *Builder) Raw(fragment string) { s.b.WriteString(fragment) }
func (s *Builder) String() string {
	var out strings.Builder
	out.Grow(s.b.Len() + 6)
	out.WriteString(s.b.String())
	out.WriteString("</svg>")
	return out.String()
}
func (s *Builder) PNG(ctx context.Context, fp string) ([]byte, error) {
	return RenderSVG(ctx, s.String(), fp)
}

func optAttr(k, v string) string {
	if v == "" {
		return ""
	}
	return ` ` + k + `="` + v + `"`
}
func (s *Builder) el(fill, stroke string, sw float64, extra, format string, args ...any) {
	s.b.WriteByte('<')
	fmt.Fprintf(&s.b, format, args...)
	fmt.Fprintf(&s.b, ` fill="%s"`, cmp.Or(fill, "none"))
	if stroke != "" && sw > 0 {
		fmt.Fprintf(&s.b, ` stroke="%s" stroke-width="%.1f"%s`, stroke, sw, extra)
	}
	s.b.WriteString(`/>`)
}
func (s *Builder) Rect(x, y, w, h float64, fill, stroke string, sw, rx float64) {
	s.el(fill, stroke, sw, "", `rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f"`, x, y, w, h, max(0.0, rx))
}
func (s *Builder) Line(x1, y1, x2, y2 float64, stroke string, sw float64, dash string) {
	s.el("", stroke, sw, optAttr("stroke-dasharray", dash), `line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f"`, x1, y1, x2, y2)
}
func (s *Builder) Circle(cx, cy, r float64, fill, stroke string, sw float64) {
	s.el(fill, stroke, sw, "", `circle cx="%.1f" cy="%.1f" r="%.1f"`, cx, cy, r)
}
func (s *Builder) Path(d, fill, stroke string, sw float64) {
	s.el(fill, stroke, sw, ` stroke-linecap="round" stroke-linejoin="round"`, `path d="%s"`, d)
}
func sanitizeXMLText(s string) string {
	// Strip XML 1.0 illegal control characters (0x00-0x08, 0x0B, 0x0C, 0x0E-0x1F) so scraped text never crashes rsvg-convert.
	clean := strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' {
			return -1
		}
		return r
	}, s)
	return html.EscapeString(clean)
}

func (s *Builder) Text(x, y float64, size int, fill, anchor, weight, text string) {
	fmt.Fprintf(&s.b, `<text x="%.1f" y="%.1f" font-family="Noto Sans SC" font-size="%d" fill="%s"%s%s>%s</text>`,
		x, y, size, fill, optAttr("text-anchor", anchor), optAttr("font-weight", weight), sanitizeXMLText(text))
}
func (s *Builder) TextLines(x, y float64, size, lh int, fill, weight string, lines []string) {
	for i, ln := range lines {
		s.Text(x, y+float64(i*lh), size, fill, "", weight, ln)
	}
}
func (s *Builder) Image(x, y, w, h float64, mime string, raw []byte, rx float64) {
	if len(raw) == 0 {
		return
	}
	clip := ""
	if rx > 0 {
		s.clipID++
		fmt.Fprintf(&s.b, `<defs><clipPath id="cp%d"><rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f"/></clipPath></defs>`, s.clipID, x, y, w, h, rx)
		clip = fmt.Sprintf(` clip-path="url(#cp%d)"`, s.clipID)
	}
	fmt.Fprintf(&s.b, `<image x="%.1f" y="%.1f" width="%.1f" height="%.1f" preserveAspectRatio="xMidYMid slice"%s href="data:%s;base64,`,
		x, y, w, h, clip, cmp.Or(mime, "image/png"))
	enc := base64.NewEncoder(base64.StdEncoding, &s.b)
	_, _ = enc.Write(raw)
	_ = enc.Close()
	s.b.WriteString(`"/>`)
}
func (s *Builder) Header(bg, title, subtitle string) int {
	h := HeaderHeight(subtitle)
	s.Rect(0, 0, float64(s.W), float64(h), bg, "", 0, 0)
	s.Text(24, 38, 22, "#F8FAFC", "", "700", title)
	if h > 64 {
		s.Text(24, 66, 13, "#94A3B8", "", "", subtitle)
	}
	return h
}

func runeWidth(r rune, fs float64) float64 {
	switch {
	case r > 0x2E7F:
		return fs
	case r >= 'A' && r <= 'Z':
		return fs * 0.64
	case strings.ContainsRune(" .,:il", r):
		return fs * 0.34
	default:
		return fs * 0.56
	}
}

// TextWidth estimates horizontal pixel width for CJK/ASCII mixed strings at fontSize.
func TextWidth(s string, fontSize int) (w float64) {
	for _, r := range s {
		w += runeWidth(r, float64(fontSize))
	}
	return w
}

// FirstLine returns the first wrapped line of s fitting within maxPx at fontSize.
func FirstLine(s string, maxPx float64, fontSize int) string {
	if ls, _ := WrapText(s, maxPx, fontSize, 1); len(ls) > 0 {
		return ls[0]
	}
	return ""
}

// WrapText wraps s into lines fitting within maxPx at fontSize, returning whether maxLines truncated it.
func WrapText(s string, maxPx float64, fontSize, maxLines int) (out []string, _ bool) {
	fs, limit := float64(fontSize), max(maxPx, float64(fontSize)*2)
	for para := range strings.SplitSeq(strings.TrimSpace(s), "\n") {
		if para = strings.TrimSpace(para); para == "" {
			continue
		}
		start, curW := 0, 0.0
		for i, r := range para {
			if rw := runeWidth(r, fs); i > start && curW+rw > limit {
				out, start, curW = append(out, strings.TrimSpace(para[start:i])), i, rw
				if maxLines > 0 && len(out) >= maxLines {
					if rs := []rune(out[len(out)-1]); len(rs) > 1 {
						out[len(out)-1] = string(rs[:len(rs)-1]) + "…"
					}
					return out, true
				}
			} else {
				curW += rw
			}
		}
		if out = append(out, strings.TrimSpace(para[start:])); maxLines > 0 && len(out) >= maxLines {
			return out, false
		}
	}
	return out, false
}

type renderCacheEntry struct {
	data      []byte
	expiresAt time.Time
}

// RenderCache is a goroutine-free bounded TTL LRU cache for rendered PNG bytes shared by travel/trading/gazette.
type RenderCache struct {
	mu  sync.Mutex
	ttl time.Duration
	lru *simplelru.LRU[string, renderCacheEntry]
}

// NewRenderCache creates a RenderCache holding up to maxEntries PNGs for ttl.
func NewRenderCache(maxEntries int, ttl time.Duration) *RenderCache {
	l, _ := simplelru.NewLRU[string, renderCacheEntry](max(maxEntries, 1), nil)
	return &RenderCache{ttl: ttl, lru: l}
}

func (c *RenderCache) Get(key string) ([]byte, bool) {
	if c == nil || c.lru == nil || key == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.lru.Get(key)
	if !ok {
		return nil, false
	}
	if !ent.expiresAt.IsZero() && time.Now().After(ent.expiresAt) {
		c.lru.Remove(key)
		return nil, false
	}
	return slices.Clone(ent.data), true
}

func (c *RenderCache) Put(key string, data []byte) {
	if c == nil || c.lru == nil || key == "" || len(data) == 0 {
		return
	}
	var exp time.Time
	if c.ttl > 0 {
		exp = time.Now().Add(c.ttl)
	}
	c.mu.Lock()
	c.lru.Add(key, renderCacheEntry{data: slices.Clone(data), expiresAt: exp})
	c.mu.Unlock()
}
