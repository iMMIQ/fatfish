package parser

import (
	"bytes"
	"cmp"
	"image"
	"image/draw"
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

var nonContentQRHosts = strings.Fields("qr.alipay.com auth.alipay.com render.alipay.com u.wechat.com pay.weixin.qq.com wx.tenpay.com tenpay.com open.weixin.qq.com qm.qq.com")

// DecodeQRText decodes a QR code from raw PNG/JPEG/GIF/WebP bytes in pure Go,
// also checking bottom-half and bottom-corner crops for poster share cards.
func DecodeQRText(raw []byte) string {
	if len(raw) == 0 || len(raw) > 10<<20 {
		return ""
	}
	img, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil || img == nil || img.Bounds().Dx() < 48 || img.Bounds().Dy() < 48 {
		return ""
	}
	work := downscaleNearest(img, 1400)
	wb := work.Bounds()
	ww, wh := wb.Dx(), wb.Dy()
	reader := qrcode.NewQRCodeReader()
	hardHints := map[gozxing.DecodeHintType]any{gozxing.DecodeHintType_TRY_HARDER: true}
	if txt := cmp.Or(tryDecodeQR(reader, work, nil), tryDecodeQR(reader, work, hardHints)); txt != "" {
		return txt
	}
	if wh >= 240 && ww >= 200 {
		for _, r := range []image.Rectangle{
			image.Rect(wb.Min.X, wb.Min.Y+wh/2, wb.Max.X, wb.Max.Y),
			image.Rect(wb.Min.X+ww/2, wb.Min.Y+wh/2, wb.Max.X, wb.Max.Y),
			image.Rect(wb.Min.X, wb.Min.Y+wh/2, wb.Min.X+ww/2, wb.Max.Y),
		} {
			if r = r.Intersect(wb); r.Dx() >= 48 && r.Dy() >= 48 {
				dst := image.NewRGBA(image.Rect(0, 0, r.Dx(), r.Dy()))
				draw.Draw(dst, dst.Bounds(), work, r.Min, draw.Src)
				if txt := tryDecodeQR(reader, dst, hardHints); txt != "" {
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
		if u, err := url.Parse(strings.TrimSpace(lk.URL)); err == nil && !hostDomain(strings.ToLower(strings.TrimPrefix(u.Hostname(), "www.")), nonContentQRHosts...) {
			out = append(out, lk.URL)
		}
	}
	return out
}

func tryDecodeQR(reader gozxing.Reader, img image.Image, hints map[gozxing.DecodeHintType]any) string {
	if bmp, err := gozxing.NewBinaryBitmapFromImage(img); err == nil {
		if res, err := reader.Decode(bmp, hints); err == nil && res != nil {
			return strings.TrimSpace(res.GetText())
		}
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
