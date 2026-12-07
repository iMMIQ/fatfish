package svgrender

import (
	"bytes"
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
	fcMu    sync.Mutex
	fcFiles = make(map[string]string)

	backendOnce sync.Once
	backendKind string
	backendBin  string
)

func detectBackend() (string, string) {
	backendOnce.Do(func() {
		for _, cand := range []struct{ kind, bin string }{
			{"rsvg", "rsvg-convert"},
			{"resvg", "resvg"},
			{"magick", "convert"},
		} {
			if p, err := exec.LookPath(cand.bin); err == nil {
				backendKind, backendBin = cand.kind, p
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
	cfgPath, ok := fcFiles[dir]
	if !ok {
		f, cerr := os.CreateTemp("", "fatfish-fonts-*.conf")
		if cerr == nil {
			cfg := fmt.Sprintf(`<?xml version="1.0"?><fontconfig><dir>%s</dir><cachedir>%s</cachedir></fontconfig>`,
				html.EscapeString(dir), html.EscapeString(filepath.Join(os.TempDir(), "fatfish-fc")))
			_, _ = f.WriteString(cfg)
			_ = f.Close()
			cfgPath = f.Name()
			fcFiles[dir] = cfgPath
		}
	}
	fcMu.Unlock()
	env := os.Environ()
	if cfgPath != "" {
		env = append(env, "FONTCONFIG_FILE="+cfgPath)
	}
	return env, nil
}

// RenderSVG rasterizes an SVG document to PNG bytes using rsvg-convert, resvg, or ImageMagick convert.
func RenderSVG(ctx context.Context, svg string, fontPath string) ([]byte, error) {
	kind, bin := detectBackend()
	if kind == "" {
		return nil, errors.New("svgrender: no SVG rasterizer found (install librsvg/rsvg-convert, resvg, or imagemagick)")
	}
	env, err := fontConfigEnv(fontPath)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	var cmd *exec.Cmd
	var outBuf, errBuf bytes.Buffer
	switch kind {
	case "rsvg":
		cmd = exec.CommandContext(runCtx, bin, "-f", "png")
		cmd.Stdin = strings.NewReader(svg)
		cmd.Stdout = &outBuf
	case "resvg":
		args := []string{}
		if strings.TrimSpace(fontPath) != "" {
			args = append(args, "--use-font-file", fontPath)
		}
		args = append(args, "-", "-c")
		cmd = exec.CommandContext(runCtx, bin, args...)
		cmd.Stdin = strings.NewReader(svg)
		cmd.Stdout = &outBuf
	case "magick":
		tmpDir, terr := os.MkdirTemp("", "fatfish-svg-*")
		if terr != nil {
			return nil, terr
		}
		defer os.RemoveAll(tmpDir)
		inFile := filepath.Join(tmpDir, "in.svg")
		outFile := filepath.Join(tmpDir, "out.png")
		if werr := os.WriteFile(inFile, []byte(svg), 0o600); werr != nil {
			return nil, werr
		}
		cmd = exec.CommandContext(runCtx, bin, "svg:"+inFile, "png:"+outFile)
		cmd.Env = env
		cmd.Stderr = &errBuf
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("svgrender(%s): %w: %s", kind, err, strings.TrimSpace(errBuf.String()))
		}
		return os.ReadFile(outFile)
	}
	cmd.Env = env
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("svgrender(%s): %w: %s", kind, err, strings.TrimSpace(errBuf.String()))
	}
	return outBuf.Bytes(), nil
}

// RenderDOT lays out a Graphviz DOT graph to SVG via `dot -Tsvg` and rasterizes it to PNG.
func RenderDOT(ctx context.Context, dotSrc, fontPath string) ([]byte, error) {
	dotBin, err := exec.LookPath("dot")
	if err != nil {
		return nil, fmt.Errorf("svgrender: graphviz dot not found: %w", err)
	}
	env, err := fontConfigEnv(fontPath)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, dotBin, "-Tsvg")
	cmd.Env = env
	cmd.Stdin = strings.NewReader(dotSrc)
	var svgOut, errBuf bytes.Buffer
	cmd.Stdout = &svgOut
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("svgrender(dot): %w: %s", err, strings.TrimSpace(errBuf.String()))
	}
	return RenderSVG(ctx, svgOut.String(), fontPath)
}

// RenderDOTWithHeader runs `dot -Tsvg`, embeds the resulting SVG under a dark title banner,
// scales cleanly to at least (minW, minH), and rasterizes to PNG.
func RenderDOTWithHeader(ctx context.Context, title, subtitle, dotSrc, fontPath string, minW, minH int) ([]byte, error) {
	dotBin, err := exec.LookPath("dot")
	if err != nil {
		return nil, fmt.Errorf("svgrender: graphviz dot not found: %w", err)
	}
	env, err := fontConfigEnv(fontPath)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, dotBin, "-Tsvg")
	cmd.Env = env
	cmd.Stdin = strings.NewReader(dotSrc)
	var svgOut, errBuf bytes.Buffer
	cmd.Stdout = &svgOut
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("svgrender(dot): %w: %s", err, strings.TrimSpace(errBuf.String()))
	}
	raw := svgOut.String()
	idx := strings.Index(raw, "<svg")
	if idx < 0 {
		return nil, errors.New("svgrender(dot): invalid svg output")
	}
	inner := raw[idx:]
	vb := extractAttr(inner, "viewBox")
	var vw, vh float64
	if vb != "" {
		var x0, y0 float64
		_, _ = fmt.Sscanf(vb, "%f %f %f %f", &x0, &y0, &vw, &vh)
	}
	if vw <= 0 || vh <= 0 {
		vw, vh = 800, 420
	}
	scale := 1.25
	if vw*scale > 1600 {
		scale = 1600 / vw
	}
	if vw*scale < float64(minW-48) {
		scale = float64(minW-48) / vw
	}
	dw, dh := int(vw*scale), int(vh*scale)
	hdrH := 64
	if strings.TrimSpace(subtitle) != "" {
		hdrH = 84
	}
	w := max(minW, dw+48)
	h := max(minH, hdrH+dh+48)
	// Strip outer <svg ...> and replace with positioned nested <svg> sharing viewBox.
	gt := strings.IndexByte(inner, '>')
	body := inner[gt+1:]
	b := New(w, h, "#F8FAFC")
	b.Header("#0F172A", title, subtitle)
	ox := (w - dw) / 2
	oy := hdrH + (h-hdrH-dh)/2
	fmt.Fprintf(&b.b, `<svg x="%d" y="%d" width="%d" height="%d" viewBox="%s">%s`, ox, oy, dw, dh, html.EscapeString(vb), body)
	return b.PNG(ctx, fontPath)
}

func extractAttr(s, name string) string {
	key := name + `="`
	i := strings.Index(s, key)
	if i < 0 {
		return ""
	}
	rest := s[i+len(key):]
	j := strings.IndexByte(rest, '"')
	if j < 0 {
		return ""
	}
	return rest[:j]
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

func (s *Builder) Raw(fragment string) { s.b.WriteString(fragment) }

func (s *Builder) Rect(x, y, w, h float64, fill, stroke string, sw, rx float64) {
	fmt.Fprintf(&s.b, `<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f"`, x, y, w, h)
	if rx > 0 {
		fmt.Fprintf(&s.b, ` rx="%.1f"`, rx)
	}
	if fill != "" {
		fmt.Fprintf(&s.b, ` fill="%s"`, fill)
	} else {
		s.b.WriteString(` fill="none"`)
	}
	if stroke != "" && sw > 0 {
		fmt.Fprintf(&s.b, ` stroke="%s" stroke-width="%.1f"`, stroke, sw)
	}
	s.b.WriteString(`/>`)
}

func (s *Builder) Line(x1, y1, x2, y2 float64, stroke string, sw float64, dash string) {
	fmt.Fprintf(&s.b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="%.1f"`, x1, y1, x2, y2, stroke, sw)
	if dash != "" {
		fmt.Fprintf(&s.b, ` stroke-dasharray="%s"`, dash)
	}
	s.b.WriteString(`/>`)
}

func (s *Builder) Circle(cx, cy, r float64, fill, stroke string, sw float64) {
	fmt.Fprintf(&s.b, `<circle cx="%.1f" cy="%.1f" r="%.1f"`, cx, cy, r)
	if fill != "" {
		fmt.Fprintf(&s.b, ` fill="%s"`, fill)
	} else {
		s.b.WriteString(` fill="none"`)
	}
	if stroke != "" && sw > 0 {
		fmt.Fprintf(&s.b, ` stroke="%s" stroke-width="%.1f"`, stroke, sw)
	}
	s.b.WriteString(`/>`)
}

func (s *Builder) Path(d, fill, stroke string, sw float64) {
	fmt.Fprintf(&s.b, `<path d="%s"`, d)
	if fill != "" {
		fmt.Fprintf(&s.b, ` fill="%s"`, fill)
	} else {
		s.b.WriteString(` fill="none"`)
	}
	if stroke != "" && sw > 0 {
		fmt.Fprintf(&s.b, ` stroke="%s" stroke-width="%.1f" stroke-linecap="round" stroke-linejoin="round"`, stroke, sw)
	}
	s.b.WriteString(`/>`)
}

func (s *Builder) Text(x, y float64, size int, fill, anchor, weight, text string) {
	fmt.Fprintf(&s.b, `<text x="%.1f" y="%.1f" font-family="Noto Sans SC" font-size="%d" fill="%s"`, x, y, size, fill)
	if anchor != "" {
		fmt.Fprintf(&s.b, ` text-anchor="%s"`, anchor)
	}
	if weight != "" {
		fmt.Fprintf(&s.b, ` font-weight="%s"`, weight)
	}
	fmt.Fprintf(&s.b, `>%s</text>`, html.EscapeString(text))
}

func (s *Builder) Image(x, y, w, h float64, mime string, raw []byte, rx float64) {
	if len(raw) == 0 {
		return
	}
	if mime == "" {
		mime = "image/png"
	}
	clipAttr := ""
	if rx > 0 {
		s.clipID++
		id := fmt.Sprintf("cp%d", s.clipID)
		fmt.Fprintf(&s.b, `<defs><clipPath id="%s"><rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f"/></clipPath></defs>`, id, x, y, w, h, rx)
		clipAttr = fmt.Sprintf(` clip-path="url(#%s)"`, id)
	}
	b64 := base64.StdEncoding.EncodeToString(raw)
	fmt.Fprintf(&s.b, `<image x="%.1f" y="%.1f" width="%.1f" height="%.1f" preserveAspectRatio="xMidYMid slice"%s href="data:%s;base64,%s"/>`, x, y, w, h, clipAttr, mime, b64)
}

func (s *Builder) Header(bg, title, subtitle string) int {
	h := 64
	if strings.TrimSpace(subtitle) != "" {
		h = 84
	}
	s.Rect(0, 0, float64(s.W), float64(h), bg, "", 0, 0)
	s.Text(24, 38, 22, "#F8FAFC", "", "700", title)
	if strings.TrimSpace(subtitle) != "" {
		s.Text(24, 66, 13, "#94A3B8", "", "", subtitle)
	}
	return h
}

func (s *Builder) String() string { return s.b.String() + "</svg>" }

func (s *Builder) PNG(ctx context.Context, fontPath string) ([]byte, error) {
	return RenderSVG(ctx, s.String(), fontPath)
}

// TextWidth estimates horizontal pixel width for CJK/ASCII mixed strings at fontSize.
func TextWidth(s string, fontSize int) float64 {
	var w float64
	fs := float64(fontSize)
	for _, r := range s {
		switch {
		case r > 0x2E7F:
			w += fs * 1.0
		case unicode.IsUpper(r):
			w += fs * 0.64
		case r == ' ' || r == '.' || r == ',' || r == ':' || r == 'i' || r == 'l':
			w += fs * 0.34
		default:
			w += fs * 0.56
		}
	}
	return w
}

// WrapText wraps s into lines fitting within maxPx at fontSize, returning whether maxLines truncated it.
func WrapText(s string, maxPx float64, fontSize, maxLines int) ([]string, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, false
	}
	if maxPx < float64(fontSize)*2 {
		maxPx = float64(fontSize) * 2
	}
	var out []string
	truncated := false
	for _, para := range strings.Split(s, "\n") {
		para = strings.TrimSpace(para)
		if para == "" {
			continue
		}
		var cur []rune
		var curW float64
		for _, r := range para {
			rw := TextWidth(string(r), fontSize)
			if len(cur) > 0 && curW+rw > maxPx {
				out = append(out, strings.TrimSpace(string(cur)))
				cur, curW = []rune{r}, rw
				if maxLines > 0 && len(out) >= maxLines {
					truncated = true
					break
				}
			} else {
				cur = append(cur, r)
				curW += rw
			}
		}
		if truncated {
			break
		}
		if len(cur) > 0 {
			out = append(out, strings.TrimSpace(string(cur)))
			if maxLines > 0 && len(out) >= maxLines {
				break
			}
		}
	}
	if truncated && len(out) > 0 {
		rs := []rune(out[len(out)-1])
		if len(rs) > 1 {
			out[len(out)-1] = string(rs[:len(rs)-1]) + "…"
		}
	}
	return out, truncated
}
