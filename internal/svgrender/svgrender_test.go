package svgrender

import (
	"context"
	"strings"
	"testing"
)

func TestBuilderAndCanvasClamping(t *testing.T) {
	if w, h := clampCanvasSize(0, -10); w != 1 || h != 1 {
		t.Fatalf("clampCanvasSize(0, -10) = (%d, %d), want (1, 1)", w, h)
	}
	if w, h := clampCanvasSize(5000, 5000); w != maxCanvasW || int64(w)*int64(h) > maxCanvasArea {
		t.Fatalf("clampCanvasSize(5000, 5000) = (%d, %d) exceeds bounds", w, h)
	}
	if HeaderHeight("") != 64 || HeaderHeight("sub") != 84 {
		t.Fatalf("unexpected HeaderHeight values: empty=%d sub=%d", HeaderHeight(""), HeaderHeight("sub"))
	}

	b := New(600, 300, "#FFFFFF")
	hdrH := b.Header("#0F172A", `Title <A&B>`, "Sub & Info")
	if hdrH != 84 {
		t.Fatalf("Header height = %d, want 84", hdrH)
	}
	b.Rect(10, 90, 120, 40, "#E2E8F0", "#334155", 1.5, 6)
	b.Line(10, 140, 200, 140, "#94A3B8", 1.0, "4,4")
	b.Circle(100, 200, 18, "#38BDF8", "#0F172A", 1.0)
	b.Path("M10 250 L200 250", "", "#22C55E", 2.0)
	b.TextLines(20, 180, 14, 18, "#0F172A", "600", []string{"Line 1", "Line <2>"})
	b.Image(240, 100, 80, 80, "image/png", []byte{0x89, 'P', 'N', 'G'}, 8)
	b.Image(240, 100, 80, 80, "image/png", nil, 8) // empty image must be ignored

	out := b.String()
	for _, want := range []string{
		`<svg xmlns="http://www.w3.org/2000/svg" width="600" height="300"`,
		`Title &lt;A&amp;B&gt;`,
		`Sub &amp; Info`,
		`stroke-dasharray="4,4"`,
		`<circle cx="100.0" cy="200.0" r="18.0"`,
		`Line &lt;2&gt;`,
		`clipPath id="cp1"`,
		`</svg>`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("SVG missing expected fragment %q", want)
		}
	}
}

func TestTextWidthAndWrapText(t *testing.T) {
	if TextWidth("中文", 14) != 28 {
		t.Fatalf("CJK TextWidth mismatch: got %v", TextWidth("中文", 14))
	}
	if TextWidth("AB", 10) <= TextWidth("ii", 10) {
		t.Fatalf("expected wide uppercase wider than narrow 'i'")
	}
	lines, truncated := WrapText("第一行很长很长需要自动换行并且截断测试一下超出的内容", 90, 14, 2)
	if len(lines) != 2 || !truncated || !strings.HasSuffix(lines[1], "…") {
		t.Fatalf("unexpected WrapText result: lines=%v truncated=%v", lines, truncated)
	}
	if first := FirstLine("短句\n第二行", 200, 14); first != "短句" {
		t.Fatalf("FirstLine = %q, want 短句", first)
	}
	if FirstLine("   ", 200, 14) != "" {
		t.Fatal("expected empty FirstLine for blank input")
	}
}

func TestRenderSVGBackendBehavior(t *testing.T) {
	b := New(120, 60, "#FFFFFF")
	b.Text(10, 35, 14, "#000000", "", "", "ok")
	png, err := b.PNG(context.Background(), "")
	kind, _ := detectBackend()
	if kind == "" {
		if err == nil {
			t.Fatal("expected error when no SVG rasterizer is installed")
		}
		return
	}
	if err != nil {
		t.Fatalf("RenderSVG failed with backend %q: %v", kind, err)
	}
	if len(png) < 8 || string(png[:4]) != "\x89PNG" {
		t.Fatalf("expected PNG header from %q, got %d bytes", kind, len(png))
	}
}

func TestBuilderNestedSVGClosingAndPNG(t *testing.T) {
	b := New(200, 120, "#FFFFFF")
	// Embed an inner <svg> whose markup already ends with </svg> (as RenderDOTWithHeader does).
	b.Raw(`<svg x="10" y="10" width="100" height="50" viewBox="0 0 100 50"><rect width="100" height="50" fill="#2563EB"/></svg>`)
	out := b.String()
	if strings.Count(out, "<svg") != 2 || strings.Count(out, "</svg>") != 2 {
		t.Fatalf("expected balanced 2 open and 2 close svg tags, got:\n%s", out)
	}
	kind, _ := detectBackend()
	if kind != "" {
		png, err := b.PNG(context.Background(), "")
		if err != nil {
			t.Fatalf("Builder.PNG failed on nested </svg>: %v", err)
		}
		if len(png) < 8 || string(png[:4]) != "\x89PNG" {
			t.Fatalf("expected valid PNG for nested svg, got %d bytes", len(png))
		}
	}
}
