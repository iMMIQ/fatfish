package parser

import (
	"bytes"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"strings"
	"testing"

	"github.com/makiuchi-d/gozxing"
	"github.com/makiuchi-d/gozxing/qrcode"

	"github.com/iMMIQ/fatfish/internal/model"
)

func makeQRPNG(t *testing.T, payload string, size int, embedInPoster bool) []byte {
	t.Helper()
	w := qrcode.NewQRCodeWriter()
	bm, err := w.Encode(payload, gozxing.BarcodeFormat_QR_CODE, size, size, nil)
	if err != nil {
		t.Fatalf("encode qr: %v", err)
	}
	var out image.Image = bm
	if embedInPoster {
		// Simulate a tall WeChat share poster with a white header and QR code in the bottom-right corner.
		canvas := image.NewRGBA(image.Rect(0, 0, 640, 960))
		draw.Draw(canvas, canvas.Bounds(), &image.Uniform{color.White}, image.Point{}, draw.Src)
		qrRect := image.Rect(640-size-24, 960-size-24, 640-24, 960-24)
		draw.Draw(canvas, qrRect, bm, bm.Bounds().Min, draw.Src)
		out = canvas
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, out); err != nil {
		t.Fatalf("png encode: %v", err)
	}
	return buf.Bytes()
}

func TestDecodeQRURLsFullAndPosterCrop(t *testing.T) {
	target := "https://mp.weixin.qq.com/s/testArticleQR2026"

	fullPNG := makeQRPNG(t, target, 220, false)
	gotFull := DecodeQRURLs(fullPNG, nil, nil, 2)
	if len(gotFull) != 1 || gotFull[0] != target {
		t.Fatalf("full QR decode failed: got %+v, want [%s]", gotFull, target)
	}

	posterPNG := makeQRPNG(t, target, 200, true)
	gotPoster := DecodeQRURLs(posterPNG, nil, nil, 2)
	if len(gotPoster) != 1 || gotPoster[0] != target {
		t.Fatalf("poster bottom-right QR decode failed: got %+v, want [%s]", gotPoster, target)
	}
}

func TestBilibiliPinnedCommentNotDuplicatedAndQQNoiseIgnored(t *testing.T) {
	res := &Result{
		Platform:      "bilibili",
		Title:         "测试视频",
		Author:        "测试UP",
		Summary:       "简介文本 | UP置顶: 置顶内容ABC",
		PinnedComment: "置顶内容ABC",
	}
	compact := res.CompactForContext(600)
	if strings.Count(compact, "UP置顶:") != 1 {
		t.Fatalf("expected exactly 1 UP置顶 in CompactForContext, got:\n%s", compact)
	}
	groupTxt := res.FormatForGroupText()
	if strings.Count(groupTxt, "UP置顶:") != 1 {
		t.Fatalf("expected exactly 1 UP置顶 in FormatForGroupText, got:\n%s", groupTxt)
	}

	msg := &model.Message{
		Parts: []model.Part{
			{Kind: model.PartCard, Title: "QQ会员", URL: "https://zb.vip.qq.com/hybrid/bubble/12345"},
			{Kind: model.PartText, Text: "https://vip.qq.com/club/item/123"},
		},
	}
	if links := ExtractURLs(msg, 2, nil, nil); len(links) != 0 {
		t.Fatalf("expected internal QQ VIP URLs to be ignored, got %+v", links)
	}
}

func TestPaymentQRFilteredAndScrapedTextCleaned(t *testing.T) {
	payPNG := makeQRPNG(t, "https://qr.alipay.com/fkx1234567890", 220, false)
	if got := DecodeQRURLs(payPNG, nil, nil, 2); len(got) != 0 {
		t.Fatalf("expected Alipay payment QR URL to be ignored, got %+v", got)
	}
	if !isLowValueGenericPage("Document", "", "") {
		t.Fatal("expected bare 'Document' SPA shell title to be rejected")
	}
	if !isLowValueGenericPage("Vite App", "", "") {
		t.Fatal("expected bare 'Vite App' SPA shell title to be rejected")
	}
	if got := cleanMetaText(`标题文本\x0a正文内容`); strings.Contains(got, `\x0a`) || !strings.Contains(got, "标题文本 正文内容") {
		t.Fatalf("expected WeChat JS \\x0a escape to be cleaned, got %q", got)
	}
	noisy := "\uE60F\uEA09房型点评\uE944图片加载中\uE674图片加载中 正常介绍"
	if got := collapseSpaces(noisy); strings.Contains(got, "图片加载中") || strings.ContainsRune(got, '\uE60F') || !strings.Contains(got, "正常介绍") {
		t.Fatalf("expected PUA icon glyphs and image placeholders to be stripped, got %q", got)
	}
}
