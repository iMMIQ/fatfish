package parser

import (
	"bytes"
	"image"
	"image/draw"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"net/url"
	"strings"

	"github.com/makiuchi-d/gozxing"
	"github.com/makiuchi-d/gozxing/qrcode"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/model"
)

// DecodeQRText decodes a QR code from raw PNG/JPEG/GIF/WebP image bytes in pure Go.
// For tall screenshots or poster cards where the QR sits in the lower portion, it also
// checks bottom-half and bottom-right crops if full-frame detection misses.
func DecodeQRText(raw []byte) string {
	if len(raw) == 0 || len(raw) > 10<<20 {
		return ""
	}
	img, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil || img == nil {
		return ""
	}
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if w < 48 || h < 48 {
		return ""
	}
	// Cap huge images to keep QR decoding fast (~10-40ms) and bounded in RAM.
	work := downscaleNearest(img, 1400)
	wb := work.Bounds()
	ww, wh := wb.Dx(), wb.Dy()

	reader := qrcode.NewQRCodeReader()
	fastHints := map[gozxing.DecodeHintType]any{}
	hardHints := map[gozxing.DecodeHintType]any{
		gozxing.DecodeHintType_TRY_HARDER: true,
	}

	if txt := tryDecodeQR(reader, work, fastHints); txt != "" {
		return txt
	}
	if txt := tryDecodeQR(reader, work, hardHints); txt != "" {
		return txt
	}

	// Poster / article share cards commonly place the QR code in the bottom half or bottom-right corner.
	if wh >= 240 && ww >= 200 {
		crops := []image.Rectangle{
			image.Rect(wb.Min.X, wb.Min.Y+wh/2, wb.Max.X, wb.Max.Y),
			image.Rect(wb.Min.X+ww/2, wb.Min.Y+wh/2, wb.Max.X, wb.Max.Y),
			image.Rect(wb.Min.X, wb.Min.Y+wh/2, wb.Min.X+ww/2, wb.Max.Y),
		}
		for _, r := range crops {
			if r.Dx() < 48 || r.Dy() < 48 {
				continue
			}
			sub := cropCopy(work, r)
			if txt := tryDecodeQR(reader, sub, hardHints); txt != "" {
				return txt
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
	if maxURLs <= 0 {
		maxURLs = 2
	}
	syn := &model.Message{
		Parts: []model.Part{{Kind: model.PartText, Text: txt}},
	}
	extracted := ExtractURLs(syn, maxURLs, ignoreDomains, allowHosts)
	if len(extracted) == 0 {
		return nil
	}
	out := make([]string, 0, len(extracted))
	for _, lk := range extracted {
		if lk.URL != "" && !isNonContentQRURL(lk.URL) {
			out = append(out, lk.URL)
		}
	}
	return out
}

// isNonContentQRURL filters payment, login, and friend-card QR codes (e.g. Alipay/WeChat pay codes)
// that never point to readable articles and would otherwise produce noisy generic homepage previews.
func isNonContentQRURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u == nil {
		return false
	}
	host := strings.ToLower(strings.TrimPrefix(u.Hostname(), "www."))
	for _, blocked := range []string{
		"qr.alipay.com",
		"auth.alipay.com",
		"render.alipay.com",
		"u.wechat.com",
		"pay.weixin.qq.com",
		"wx.tenpay.com",
		"tenpay.com",
		"open.weixin.qq.com",
		"qm.qq.com",
	} {
		if host == blocked || strings.HasSuffix(host, "."+blocked) {
			return true
		}
	}
	return false
}

func tryDecodeQR(reader gozxing.Reader, img image.Image, hints map[gozxing.DecodeHintType]any) string {
	bmp, err := gozxing.NewBinaryBitmapFromImage(img)
	if err != nil {
		return ""
	}
	res, err := reader.Decode(bmp, hints)
	if err != nil || res == nil {
		return ""
	}
	return strings.TrimSpace(res.GetText())
}

func downscaleNearest(src image.Image, maxDim int) image.Image {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if maxDim <= 0 || (w <= maxDim && h <= maxDim) {
		return src
	}
	nw, nh := w, h
	if w >= h {
		nw = maxDim
		nh = max(1, h*maxDim/w)
	} else {
		nh = maxDim
		nw = max(1, w*maxDim/h)
	}
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	for y := 0; y < nh; y++ {
		sy := b.Min.Y + y*h/nh
		for x := 0; x < nw; x++ {
			sx := b.Min.X + x*w/nw
			dst.Set(x, y, src.At(sx, sy))
		}
	}
	return dst
}

func cropCopy(src image.Image, r image.Rectangle) image.Image {
	r = r.Intersect(src.Bounds())
	dst := image.NewRGBA(image.Rect(0, 0, r.Dx(), r.Dy()))
	draw.Draw(dst, dst.Bounds(), src, r.Min, draw.Src)
	return dst
}
