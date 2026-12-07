package svgrender

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
)

const FontFamily = "Noto Sans SC, sans-serif"

var (
	fcMu                    sync.Mutex
	fcFiles                 = map[string]string{}
	backendOnce             sync.Once
	backendKind, backendBin string
)

func detectBackend() (string, string) {
	backendOnce.Do(func() {
		for _, c := range [][2]string{{"rsvg", "rsvg-convert"}, {"resvg", "resvg"}, {"magick", "convert"}} {
			if p, err := exec.LookPath(c[1]); err == nil {
				backendKind, backendBin = c[0], p
				return
			}
		}
	})
	return backendKind, backendBin
}

func fontConfigEnv(fontPath string) ([]string, error) {
	if strings.TrimSpace(fontPath) == "" {
		return os.Environ(), nil
	}
	abs, err := filepath.Abs(fontPath)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(abs); err != nil {
		return nil, fmt.Errorf("svgrender: font %s: %w", fontPath, err)
	}
	dir := filepath.Dir(abs)
	fcMu.Lock()
	defer fcMu.Unlock()
	if fcFiles[dir] == "" {
		if f, err := os.CreateTemp("", "fatfish-fonts-*.conf"); err == nil {
			_, _ = fmt.Fprintf(f, `<?xml version="1.0"?><fontconfig><dir>%s</dir><cachedir>%s</cachedir></fontconfig>`,
				html.EscapeString(dir), html.EscapeString(filepath.Join(os.TempDir(), "fatfish-fc")))
			_ = f.Close()
			fcFiles[dir] = f.Name()
		}
	}
	if fcFiles[dir] != "" {
		return append(os.Environ(), "FONTCONFIG_FILE="+fcFiles[dir]), nil
	}
	return os.Environ(), nil
}

func runCmd(ctx context.Context, label, fontPath, stdin, bin string, args ...string) ([]byte, error) {
	env, err := fontConfigEnv(fontPath)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithTimeout(cmp.Or(ctx, context.Background()), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, bin, args...)
	cmd.Env = env
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("svgrender(%s): %w: %s", label, err, strings.TrimSpace(errBuf.String()))
	}
	return outBuf.Bytes(), nil
}

// RenderSVG rasterizes an SVG document to PNG bytes using rsvg-convert, resvg, or ImageMagick convert.
func RenderSVG(ctx context.Context, svg, fontPath string) ([]byte, error) {
	kind, bin := detectBackend()
	switch kind {
	case "rsvg":
		return runCmd(ctx, kind, fontPath, svg, bin, "-f", "png")
	case "resvg":
		args := []string{"-", "-c"}
		if strings.TrimSpace(fontPath) != "" {
			args = append([]string{"--use-font-file", fontPath}, args...)
		}
		return runCmd(ctx, kind, fontPath, svg, bin, args...)
	case "magick":
		tmpDir, err := os.MkdirTemp("", "fatfish-svg-*")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(tmpDir)
		in, out := filepath.Join(tmpDir, "in.svg"), filepath.Join(tmpDir, "out.png")
		if err := os.WriteFile(in, []byte(svg), 0o600); err != nil {
			return nil, err
		}
		if _, err := runCmd(ctx, kind, fontPath, "", bin, "svg:"+in, "png:"+out); err != nil {
			return nil, err
		}
		return os.ReadFile(out)
	default:
		return nil, errors.New("svgrender: no SVG rasterizer found (install librsvg/rsvg-convert, resvg, or imagemagick)")
	}
}

func runDOT(ctx context.Context, dotSrc, fontPath string) (string, error) {
	dotBin, err := exec.LookPath("dot")
	if err != nil {
		return "", fmt.Errorf("svgrender: graphviz dot not found: %w", err)
	}
	out, err := runCmd(ctx, "dot", fontPath, dotSrc, dotBin, "-Tsvg")
	return string(out), err
}

// RenderDOT lays out a Graphviz DOT graph to SVG via `dot -Tsvg` and rasterizes it to PNG.
func RenderDOT(ctx context.Context, dotSrc, fontPath string) ([]byte, error) {
	svg, err := runDOT(ctx, dotSrc, fontPath)
	if err != nil {
		return nil, err
	}
	return RenderSVG(ctx, svg, fontPath)
}

// RenderDOTWithHeader runs `dot -Tsvg`, embeds the resulting SVG under a dark title banner,
// scales cleanly to at least (minW, minH), and rasterizes to PNG.
func RenderDOTWithHeader(ctx context.Context, title, subtitle, dotSrc, fontPath string, minW, minH int) ([]byte, error) {
	raw, err := runDOT(ctx, dotSrc, fontPath)
	if err != nil {
		return nil, err
	}
	_, after, ok := strings.Cut(raw, "<svg")
	tag, body, ok2 := strings.Cut(after, ">")
	if !ok || !ok2 {
		return nil, errors.New("svgrender(dot): invalid svg output")
	}
	_, afterVB, _ := strings.Cut(tag, `viewBox="`)
	vb, _, _ := strings.Cut(afterVB, `"`)
	var x0, y0, vw, vh float64
	if _, _ = fmt.Sscanf(vb, "%f %f %f %f", &x0, &y0, &vw, &vh); vw <= 0 || vh <= 0 {
		vw, vh = 800, 420
	}
	scale := max(float64(minW-48)/vw, min(1.25, 1600/vw))
	dw, dh, hdrH := int(vw*scale), int(vh*scale), HeaderHeight(subtitle)
	w, h := max(minW, dw+48), max(minH, hdrH+dh+48)
	b := New(w, h, "#F8FAFC")
	b.Header("#0F172A", title, subtitle)
	fmt.Fprintf(&b.b, `<svg x="%d" y="%d" width="%d" height="%d" viewBox="%s">%s`, (w-dw)/2, hdrH+(h-hdrH-dh)/2, dw, dh, html.EscapeString(vb), body)
	return b.PNG(ctx, fontPath)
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
	W, H   int
	b      strings.Builder
	clipID int
}

func New(w, h int, bg string) *Builder {
	s := &Builder{W: w, H: h}
	fmt.Fprintf(&s.b, `<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d"><style>text{font-family:%s;}</style>`, w, h, w, h, FontFamily)
	if bg != "" {
		s.Rect(0, 0, float64(w), float64(h), bg, "", 0, 0)
	}
	return s
}

func (s *Builder) Raw(fragment string)                                { s.b.WriteString(fragment) }
func (s *Builder) String() string                                     { return s.b.String() + "</svg>" }
func (s *Builder) PNG(ctx context.Context, fp string) ([]byte, error) { return RenderSVG(ctx, s.String(), fp) }

func optAttr(k, v string) string {
	if v == "" {
		return ""
	}
	return fmt.Sprintf(` %s="%s"`, k, v)
}

func (s *Builder) shape(head, fill, stroke string, sw float64, extra string) {
	fmt.Fprintf(&s.b, `%s fill="%s"`, head, cmp.Or(fill, "none"))
	if stroke != "" && sw > 0 {
		fmt.Fprintf(&s.b, ` stroke="%s" stroke-width="%.1f"%s`, stroke, sw, extra)
	}
	s.b.WriteString(`/>`)
}

func (s *Builder) Rect(x, y, w, h float64, fill, stroke string, sw, rx float64) {
	head := fmt.Sprintf(`<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f"`, x, y, w, h)
	if rx > 0 {
		head += fmt.Sprintf(` rx="%.1f"`, rx)
	}
	s.shape(head, fill, stroke, sw, "")
}
func (s *Builder) Line(x1, y1, x2, y2 float64, stroke string, sw float64, dash string) {
	fmt.Fprintf(&s.b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="%.1f"%s/>`,
		x1, y1, x2, y2, stroke, sw, optAttr("stroke-dasharray", dash))
}
func (s *Builder) Circle(cx, cy, r float64, fill, stroke string, sw float64) {
	s.shape(fmt.Sprintf(`<circle cx="%.1f" cy="%.1f" r="%.1f"`, cx, cy, r), fill, stroke, sw, "")
}
func (s *Builder) Path(d, fill, stroke string, sw float64) {
	s.shape(fmt.Sprintf(`<path d="%s"`, d), fill, stroke, sw, ` stroke-linecap="round" stroke-linejoin="round"`)
}
func (s *Builder) Text(x, y float64, size int, fill, anchor, weight, text string) {
	fmt.Fprintf(&s.b, `<text x="%.1f" y="%.1f" font-family="Noto Sans SC" font-size="%d" fill="%s"%s%s>%s</text>`,
		x, y, size, fill, optAttr("text-anchor", anchor), optAttr("font-weight", weight), html.EscapeString(text))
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
	fmt.Fprintf(&s.b, `<image x="%.1f" y="%.1f" width="%.1f" height="%.1f" preserveAspectRatio="xMidYMid slice"%s href="data:%s;base64,%s"/>`,
		x, y, w, h, clip, cmp.Or(mime, "image/png"), base64.StdEncoding.EncodeToString(raw))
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
	case unicode.IsUpper(r):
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
func WrapText(s string, maxPx float64, fontSize, maxLines int) (out []string, truncated bool) {
	fs, limit := float64(fontSize), max(maxPx, float64(fontSize)*2)
outer:
	for _, para := range strings.Split(strings.TrimSpace(s), "\n") {
		if para = strings.TrimSpace(para); para == "" {
			continue
		}
		var cur []rune
		curW := 0.0
		for _, r := range para {
			if rw := runeWidth(r, fs); len(cur) > 0 && curW+rw > limit {
				out, cur, curW = append(out, strings.TrimSpace(string(cur))), []rune{r}, rw
				if maxLines > 0 && len(out) >= maxLines {
					truncated = true
					break outer
				}
			} else {
				cur, curW = append(cur, r), curW+rw
			}
		}
		if out = append(out, strings.TrimSpace(string(cur))); maxLines > 0 && len(out) >= maxLines {
			break
		}
	}
	if truncated {
		if rs := []rune(out[len(out)-1]); len(rs) > 1 {
			out[len(out)-1] = string(rs[:len(rs)-1]) + "…"
		}
	}
	return out, truncated
}
