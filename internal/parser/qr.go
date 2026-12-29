package parser

import (
	"bytes"
	"cmp"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"net/url"
	"strings"

	"github.com/makiuchi-d/gozxing"
	"github.com/makiuchi-d/gozxing/qrcode"
	xdraw "golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/model"
)

var nonContentQRHosts = strings.Fields("qr.alipay.com auth.alipay.com render.alipay.com u.wechat.com pay.weixin.qq.com wx.tenpay.com tenpay.com open.weixin.qq.com qm.qq.com sharechain.qq.com m.q.qq.com txz.qq.com pan.baidu.com pan.quark.cn mypikpak.com yyds.co")

func isNonContentQRURL(u *url.URL) bool {
	if u == nil {
		return true
	}
	host := strings.ToLower(strings.TrimPrefix(u.Hostname(), "www."))
	if hostDomain(host, nonContentQRHosts...) {
		return true
	}
	lp := strings.ToLower(u.Path)
	for _, cue := range []string{"web-scan-login", "scan-login", "/qrlogin", "/qrcode/login", "/passport/login", "/oauth/", "/app/download"} {
		if strings.Contains(lp, cue) {
			return true
		}
	}
	return false
}

// fastLuminanceSource extracts grayscale luminance once without per-pixel img.At().RGBA() interface boxing
// and supports zero-copy Crop views over the same backing luminance buffer.
type fastLuminanceSource struct {
	gozxing.LuminanceSourceBase
	data       []byte
	dataWidth  int
	dataHeight int
	left       int
	top        int
}

func newFastLuminanceSource(img image.Image) *fastLuminanceSource {
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	lum := make([]byte, w*h)
	switch im := img.(type) {
	case *image.YCbCr:
		for y := range h {
			srcOff := im.YOffset(b.Min.X, b.Min.Y+y)
			copy(lum[y*w:(y+1)*w], im.Y[srcOff:srcOff+w])
		}
	case *image.Gray:
		for y := range h {
			srcOff := im.PixOffset(b.Min.X, b.Min.Y+y)
			copy(lum[y*w:(y+1)*w], im.Pix[srcOff:srcOff+w])
		}
	case *image.RGBA:
		for y := range h {
			src := im.Pix[im.PixOffset(b.Min.X, b.Min.Y+y):]
			dst := lum[y*w:]
			for x := range w {
				p := x * 4
				r, g, bl, a := int(src[p]), int(src[p+1]), int(src[p+2]), int(src[p+3])
				l := (r + 2*g + bl) >> 2
				if a < 255 {
					l = (l*a + (255-a)*255) / 255
				}
				dst[x] = byte(l)
			}
		}
	case *image.NRGBA:
		for y := range h {
			src := im.Pix[im.PixOffset(b.Min.X, b.Min.Y+y):]
			dst := lum[y*w:]
			for x := range w {
				p := x * 4
				r, g, bl, a := int(src[p]), int(src[p+1]), int(src[p+2]), int(src[p+3])
				l := (r + 2*g + bl) >> 2
				if a < 255 {
					l = (l*a + (255-a)*255) / 255
				}
				dst[x] = byte(l)
			}
		}
	default:
		idx := 0
		for y := b.Min.Y; y < b.Max.Y; y++ {
			for x := b.Min.X; x < b.Max.X; x++ {
				r, g, bl, a := img.At(x, y).RGBA()
				l := (r + 2*g + bl) * 255 / (4 * 0xffff)
				lum[idx] = byte((l*a + (0xffff-a)*255) / 0xffff)
				idx++
			}
		}
	}
	return &fastLuminanceSource{
		LuminanceSourceBase: gozxing.LuminanceSourceBase{Width: w, Height: h},
		data:                lum,
		dataWidth:           w,
		dataHeight:          h,
	}
}

func (s *fastLuminanceSource) GetRow(y int, row []byte) ([]byte, error) {
	if y < 0 || y >= s.Height {
		return row, fmt.Errorf("row out of range: %d", y)
	}
	if len(row) < s.Width {
		row = make([]byte, s.Width)
	}
	off := (y+s.top)*s.dataWidth + s.left
	copy(row[:s.Width], s.data[off:off+s.Width])
	return row, nil
}

func (s *fastLuminanceSource) GetMatrix() []byte {
	w, h := s.Width, s.Height
	if w == s.dataWidth && h == s.dataHeight && s.left == 0 && s.top == 0 {
		return s.data
	}
	mat := make([]byte, w*h)
	for y := range h {
		off := (y+s.top)*s.dataWidth + s.left
		copy(mat[y*w:(y+1)*w], s.data[off:off+w])
	}
	return mat
}

func (s *fastLuminanceSource) IsCropSupported() bool { return true }
func (s *fastLuminanceSource) Crop(left, top, width, height int) (gozxing.LuminanceSource, error) {
	if left < 0 || top < 0 || left+width > s.Width || top+height > s.Height {
		return nil, fmt.Errorf("crop out of bounds")
	}
	return &fastLuminanceSource{
		LuminanceSourceBase: gozxing.LuminanceSourceBase{Width: width, Height: height},
		data:                s.data,
		dataWidth:           s.dataWidth,
		dataHeight:          s.dataHeight,
		left:                s.left + left,
		top:                 s.top + top,
	}, nil
}
func (s *fastLuminanceSource) Invert() gozxing.LuminanceSource {
	return gozxing.LuminanceSourceInvert(s)
}
func (s *fastLuminanceSource) String() string { return gozxing.LuminanceSourceString(s) }

// DecodeQRText decodes a QR code from raw PNG/JPEG/GIF/WebP bytes in pure Go,
// reusing a single fast luminance matrix across normal, TRY_HARDER, and zero-copy poster crops.
func DecodeQRText(raw []byte) string {
	if len(raw) == 0 || len(raw) > 10<<20 {
		return ""
	}
	if cfg, _, cerr := image.DecodeConfig(bytes.NewReader(raw)); cerr == nil {
		if cfg.Width < 48 || cfg.Height < 48 || int64(cfg.Width)*int64(cfg.Height) > 16_000_000 {
			return ""
		}
	}
	img, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil || img == nil || img.Bounds().Dx() < 48 || img.Bounds().Dy() < 48 {
		return ""
	}
	work := downscaleNearest(img, 1200)
	wb := work.Bounds()
	ww, wh := wb.Dx(), wb.Dy()
	src := newFastLuminanceSource(work)
	bmp, err := gozxing.NewBinaryBitmap(gozxing.NewHybridBinarizer(src))
	if err != nil {
		return ""
	}
	reader := qrcode.NewQRCodeReader()
	if txt := decodeBitmap(reader, bmp, nil); txt != "" {
		return txt
	}
	hardHints := map[gozxing.DecodeHintType]any{gozxing.DecodeHintType_TRY_HARDER: true}
	if txt := decodeBitmap(reader, bmp, hardHints); txt != "" {
		return txt
	}
	if wh >= 240 && ww >= 200 {
		type cropSpec struct{ l, t, w, h int }
		for _, c := range [3]cropSpec{
			{0, wh / 2, ww, wh - wh/2},
			{ww / 2, wh / 2, ww - ww/2, wh - wh/2},
			{0, wh / 2, ww / 2, wh - wh/2},
		} {
			if c.w < 48 || c.h < 48 {
				continue
			}
			if sub, cerr := bmp.Crop(c.l, c.t, c.w, c.h); cerr == nil {
				if txt := decodeBitmap(reader, sub, hardHints); txt != "" {
					return txt
				}
			}
		}
	}
	return ""
}

// DecodeQRURLs extracts parsable HTTP(S) URLs embedded in a QR code image.
func DecodeQRURLs(raw []byte, ignoreDomains, allowHosts []string, maxURLs int) []string {
	txt := strings.TrimSpace(DecodeQRText(raw))
	if txt == "" {
		return nil
	}
	syn := &model.Message{Parts: []model.Part{{Kind: model.PartText, Text: txt}}}
	var out []string
	for _, lk := range ExtractURLs(syn, cmp.Or(max(maxURLs, 0), 2), ignoreDomains, allowHosts) {
		if u, err := url.Parse(strings.TrimSpace(lk.URL)); err == nil && !isNonContentQRURL(u) {
			out = append(out, lk.URL)
		}
	}
	return out
}

func decodeBitmap(reader gozxing.Reader, bmp *gozxing.BinaryBitmap, hints map[gozxing.DecodeHintType]any) string {
	if res, err := reader.Decode(bmp, hints); err == nil && res != nil {
		return strings.TrimSpace(res.GetText())
	}
	return ""
}

func downscaleNearest(src image.Image, maxDim int) image.Image {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if maxDim <= 0 || (w <= maxDim && h <= maxDim) {
		return src
	}
	nw, nh := maxDim, max(1, h*maxDim/w)
	if h > w {
		nw, nh = max(1, w*maxDim/h), maxDim
	}
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	xdraw.NearestNeighbor.Scale(dst, dst.Bounds(), src, b, xdraw.Src, nil)
	return dst
}
