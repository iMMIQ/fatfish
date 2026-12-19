package store

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"os"
	"os/exec"
	"testing"
)

func makeTestGIF(frames int, w, h int, distinct bool) []byte {
	pal := color.Palette{
		color.RGBA{255, 255, 255, 255},
		color.RGBA{220, 30, 30, 255},
		color.RGBA{30, 180, 60, 255},
		color.RGBA{30, 80, 220, 255},
		color.RGBA{240, 200, 20, 255},
		color.RGBA{0, 0, 0, 0},
	}
	g := &gif.GIF{}
	for i := range frames {
		img := image.NewPaletted(image.Rect(0, 0, w, h), pal)
		ci := uint8(1)
		if distinct {
			ci = uint8(1 + (i % 4))
		}
		// Fill distinct regions so thumbnail MAE differs significantly between frames.
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				if !distinct || ((x/16)+(y/16)+i)%2 == 0 {
					img.SetColorIndex(x, y, ci)
				}
			}
		}
		g.Image = append(g.Image, img)
		g.Delay = append(g.Delay, 25) // 250ms per frame
		g.Disposal = append(g.Disposal, gif.DisposalNone)
	}
	var buf bytes.Buffer
	_ = gif.EncodeAll(&buf, g)
	return buf.Bytes()
}

func makeSyntheticAPNG(w, h int) []byte {
	// Build a valid 3-frame APNG with IHDR + acTL + (fcTL+IDAT) + 2*(fcTL+fdAT) + IEND.
	makeFrameIDAT := func(c color.NRGBA) ([]byte, []byte) {
		im := image.NewNRGBA(image.Rect(0, 0, w, h))
		for y := range h {
			for x := range w {
				im.SetNRGBA(x, y, c)
			}
		}
		var b bytes.Buffer
		_ = png.Encode(&b, im)
		raw := b.Bytes()
		var ihdr, idat []byte
		for off := 8; off+12 <= len(raw); {
			clen := int(binary.BigEndian.Uint32(raw[off : off+4]))
			ct := string(raw[off+4 : off+8])
			cd := raw[off+8 : off+8+clen]
			off += 12 + clen
			switch ct {
			case "IHDR":
				ihdr = append([]byte(nil), cd...)
			case "IDAT":
				idat = append(idat, cd...)
			}
		}
		return ihdr, idat
	}
	ihdr, id0 := makeFrameIDAT(color.NRGBA{220, 40, 40, 255})
	_, id1 := makeFrameIDAT(color.NRGBA{40, 200, 60, 255})
	_, id2 := makeFrameIDAT(color.NRGBA{40, 80, 220, 255})

	var out bytes.Buffer
	out.WriteString("\x89PNG\r\n\x1a\n")
	writePNGChunk(&out, "IHDR", ihdr)

	var actl [8]byte
	binary.BigEndian.PutUint32(actl[0:4], 3)
	binary.BigEndian.PutUint32(actl[4:8], 0)
	writePNGChunk(&out, "acTL", actl[:])

	seq := uint32(0)
	writeFCTL := func(durNum uint16) {
		var fc [26]byte
		binary.BigEndian.PutUint32(fc[0:4], seq)
		seq++
		binary.BigEndian.PutUint32(fc[4:8], uint32(w))
		binary.BigEndian.PutUint32(fc[8:12], uint32(h))
		binary.BigEndian.PutUint16(fc[20:22], durNum)
		binary.BigEndian.PutUint16(fc[22:24], 100)
		writePNGChunk(&out, "fcTL", fc[:])
	}
	writeFCTL(30)
	writePNGChunk(&out, "IDAT", id0)
	for _, id := range [][]byte{id1, id2} {
		writeFCTL(30)
		fd := make([]byte, 4+len(id))
		binary.BigEndian.PutUint32(fd[0:4], seq)
		seq++
		copy(fd[4:], id)
		writePNGChunk(&out, "fdAT", fd)
	}
	writePNGChunk(&out, "IEND", nil)
	return out.Bytes()
}

func TestAnimatedGIFStoryboardAndDedup(t *testing.T) {
	bs, err := NewBlobStore(t.TempDir(), 640, 5)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	// 1. Distinct 8-frame GIF -> storyboard grid capped at 6 frames, deterministic SHA-256, raw preserved.
	raw := makeTestGIF(8, 120, 120, true)
	b1, err := bs.PutImage(raw)
	if err != nil {
		t.Fatalf("PutImage animated gif: %v", err)
	}
	b2, err := bs.PutImage(raw)
	if err != nil {
		t.Fatalf("PutImage animated gif 2: %v", err)
	}
	if b1.SHA256 != b2.SHA256 {
		t.Fatalf("expected deterministic storyboard hash, got %s vs %s", b1.SHA256, b2.SHA256)
	}
	if !b1.IsAnimated || b1.FrameCount < 2 || b1.FrameCount > 6 || b1.DurationMs != 2000 {
		t.Fatalf("unexpected animated blob meta: %+v", b1)
	}
	if b1.Width <= 120 {
		t.Fatalf("expected multi-tile storyboard wider than single 120px frame, got %dx%d", b1.Width, b1.Height)
	}
	gotRaw, gotMime, err := bs.ReadMediaBytes(b1.SHA256, b1.MimeType)
	if err != nil || gotMime != "image/gif" || !bytes.Equal(gotRaw, raw) {
		t.Fatalf("expected preserved raw gif, mime=%q err=%v", gotMime, err)
	}

	// 2. Visually static multi-frame GIF -> collapses to 1 frame (no wasted grid).
	staticRaw := makeTestGIF(5, 100, 100, false)
	sb, err := bs.PutImage(staticRaw)
	if err != nil {
		t.Fatalf("PutImage static gif: %v", err)
	}
	if !sb.IsAnimated || sb.FrameCount != 1 {
		t.Fatalf("expected visually identical gif frames to dedup to 1 frame, got %+v", sb)
	}
}

func TestAnimatedPNGPureGoStoryboard(t *testing.T) {
	bs, err := NewBlobStore(t.TempDir(), 640, 5)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}
	raw := makeSyntheticAPNG(96, 96)
	ext, mime, ok := DetectAnimatedKind(raw)
	if !ok || ext != ".raw.apng" || mime != "image/png" {
		t.Fatalf("DetectAnimatedKind apng failed: ext=%q mime=%q ok=%v", ext, mime, ok)
	}
	b, err := bs.PutImage(raw)
	if err != nil {
		t.Fatalf("PutImage apng: %v", err)
	}
	if !b.IsAnimated || b.FrameCount != 3 || b.DurationMs != 900 {
		t.Fatalf("unexpected apng blob meta: %+v", b)
	}
	gotRaw, gotMime, err := bs.ReadMediaBytes(b.SHA256, b.MimeType)
	if err != nil || gotMime != "image/png" || !bytes.Equal(gotRaw, raw) {
		t.Fatalf("expected preserved raw apng, mime=%q err=%v", gotMime, err)
	}
}

func TestAnimatedWebPPureGoStoryboard(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}
	tmp := t.TempDir() + "/anim.webp"
	py := `from PIL import Image
frames = [Image.new("RGBA", (120, 100), c) for c in [(220,30,30,255), (30,200,50,255), (30,60,220,255), (240,210,30,255)]]
frames[0].save(` + `"` + tmp + `"` + `, save_all=True, append_images=frames[1:], duration=200, loop=0, lossless=False)`
	if out, err := exec.Command("python3", "-c", py).CombinedOutput(); err != nil {
		t.Skipf("Pillow webp generation unavailable: %v (%s)", err, string(out))
	}
	raw, err := os.ReadFile(tmp)
	if err != nil {
		t.Fatalf("read webp: %v", err)
	}
	bs, err := NewBlobStore(t.TempDir(), 640, 5)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}
	b, err := bs.PutImage(raw)
	if err != nil {
		t.Fatalf("PutImage animated webp: %v", err)
	}
	if !b.IsAnimated || b.FrameCount != 4 || b.DurationMs != 800 {
		t.Fatalf("unexpected animated webp blob: %+v", b)
	}
	gotRaw, gotMime, err := bs.ReadMediaBytes(b.SHA256, b.MimeType)
	if err != nil || gotMime != "image/webp" || !bytes.Equal(gotRaw, raw) {
		t.Fatalf("expected preserved raw animated webp, mime=%q err=%v", gotMime, err)
	}
}

func TestPutStoryboardAndVideoCompanionLifecycle(t *testing.T) {
	bs, err := NewBlobStore(t.TempDir(), 640, 5)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}
	img := image.NewNRGBA(image.Rect(0, 0, 320, 180))
	var sbBuf bytes.Buffer
	_ = png.Encode(&sbBuf, img)
	mp4 := []byte("FAKE_MP4_BYTES_12345")

	b, err := bs.PutStoryboard(sbBuf.Bytes(), ".raw.mp4", mp4, 6, 18000)
	if err != nil {
		t.Fatalf("PutStoryboard: %v", err)
	}
	if b.FrameCount != 6 || b.DurationMs != 18000 || b.ByteSize <= int64(len(mp4)) {
		t.Fatalf("unexpected storyboard blob: %+v", b)
	}
	gotMP4, err := bs.ReadVideoCompanion(b.SHA256)
	if err != nil || !bytes.Equal(gotMP4, mp4) {
		t.Fatalf("ReadVideoCompanion failed: %q err=%v", string(gotMP4), err)
	}
	if err := bs.Delete(b.SHA256, b.MimeType); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := bs.ReadVideoCompanion(b.SHA256); err == nil {
		t.Fatal("expected companion mp4 to be deleted with storyboard")
	}
}

func makeSyntheticAPNGWithFrames(w, h, numFrames int, corruptFCTLIdx int, badW, badH uint32) []byte {
	makeFrameIDAT := func(c color.NRGBA) ([]byte, []byte) {
		im := image.NewNRGBA(image.Rect(0, 0, w, h))
		for y := range h {
			for x := range w {
				im.SetNRGBA(x, y, c)
			}
		}
		var b bytes.Buffer
		_ = png.Encode(&b, im)
		raw := b.Bytes()
		var ihdr, idat []byte
		for off := 8; off+12 <= len(raw); {
			clen := int(binary.BigEndian.Uint32(raw[off : off+4]))
			ct := string(raw[off+4 : off+8])
			cd := raw[off+8 : off+8+clen]
			off += 12 + clen
			switch ct {
			case "IHDR":
				ihdr = append([]byte(nil), cd...)
			case "IDAT":
				idat = append(idat, cd...)
			}
		}
		return ihdr, idat
	}
	ihdr, idA := makeFrameIDAT(color.NRGBA{220, 40, 40, 255})
	_, idB := makeFrameIDAT(color.NRGBA{40, 80, 220, 255})

	var out bytes.Buffer
	out.WriteString("\x89PNG\r\n\x1a\n")
	writePNGChunk(&out, "IHDR", ihdr)

	var actl [8]byte
	binary.BigEndian.PutUint32(actl[0:4], uint32(numFrames))
	writePNGChunk(&out, "acTL", actl[:])

	seq := uint32(0)
	for i := range numFrames {
		var fc [26]byte
		binary.BigEndian.PutUint32(fc[0:4], seq)
		seq++
		fw, fh := uint32(w), uint32(h)
		if i == corruptFCTLIdx {
			fw, fh = badW, badH
		}
		binary.BigEndian.PutUint32(fc[4:8], fw)
		binary.BigEndian.PutUint32(fc[8:12], fh)
		binary.BigEndian.PutUint16(fc[20:22], 10)
		binary.BigEndian.PutUint16(fc[22:24], 100)
		writePNGChunk(&out, "fcTL", fc[:])

		id := idA
		if i%2 == 1 {
			id = idB
		}
		if i == 0 {
			writePNGChunk(&out, "IDAT", id)
		} else {
			fd := make([]byte, 4+len(id))
			binary.BigEndian.PutUint32(fd[0:4], seq)
			seq++
			copy(fd[4:], id)
			writePNGChunk(&out, "fdAT", fd)
		}
	}
	writePNGChunk(&out, "IEND", nil)
	return out.Bytes()
}

func makeSyntheticAnimatedWebPHeader(canvasW, canvasH, subW, subH int) []byte {
	var body bytes.Buffer
	// VP8X chunk (10 bytes): flags=0x02 (animation)
	body.WriteString("VP8X")
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], 10)
	body.Write(u32[:])
	var vp8x [10]byte
	vp8x[0] = 0x02
	putU24le(vp8x[4:7], uint32(canvasW-1))
	putU24le(vp8x[7:10], uint32(canvasH-1))
	body.Write(vp8x[:])

	// ANMF chunk (16 byte header + 8 byte dummy payload)
	body.WriteString("ANMF")
	binary.LittleEndian.PutUint32(u32[:], 24)
	body.Write(u32[:])
	var anmf [24]byte
	putU24le(anmf[6:9], uint32(subW-1))
	putU24le(anmf[9:12], uint32(subH-1))
	putU24le(anmf[12:15], 100)
	copy(anmf[16:], []byte("VP8 \x00\x00\x00\x00"))
	body.Write(anmf[:])

	var out bytes.Buffer
	out.WriteString("RIFF")
	binary.LittleEndian.PutUint32(u32[:], uint32(4+body.Len()))
	out.Write(u32[:])
	out.WriteString("WEBP")
	out.Write(body.Bytes())
	return out.Bytes()
}

func makeMinimalHighFrameGIF(w, h, frames int) []byte {
	var out bytes.Buffer
	out.WriteString("GIF89a")
	var hdr [7]byte
	binary.LittleEndian.PutUint16(hdr[0:2], uint16(w))
	binary.LittleEndian.PutUint16(hdr[2:4], uint16(h))
	hdr[4] = 0x80 // GCT flag, size = 2 entries (6 bytes)
	out.Write(hdr[:])
	out.Write([]byte{0, 0, 0, 255, 255, 255}) // 2-color GCT
	// Minimal image descriptor + 1-byte LZW block per frame.
	var imgDesc [10]byte
	imgDesc[0] = 0x2C
	binary.LittleEndian.PutUint16(imgDesc[5:7], uint16(w))
	binary.LittleEndian.PutUint16(imgDesc[7:9], uint16(h))
	for range frames {
		out.Write(imgDesc[:])
		out.Write([]byte{0x02, 0x02, 0x44, 0x01, 0x00}) // LZW min code size + 2-byte sub-block + terminator
	}
	out.WriteByte(0x3B)
	return out.Bytes()
}

func TestAnimatedDecompressionBombGuardsAndAPNGFrameCap(t *testing.T) {
	// 1. APNG past maxAnimScanFrames (365 frames) must drop trailing fdAT cleanly without corrupting frame 359.
	apng365 := makeSyntheticAPNGWithFrames(16, 16, maxAnimScanFrames+5, -1, 0, 0)
	dec, err := decodeAnimatedPNG(apng365, 6, 640)
	if err != nil {
		t.Fatalf("expected 365-frame APNG to decode cleanly up to cap, got err: %v", err)
	}
	if dec.frameCount != maxAnimScanFrames || len(dec.frames) == 0 {
		t.Fatalf("expected frameCount=%d and non-empty keyframes, got %+v", maxAnimScanFrames, dec)
	}

	// 2. APNG with oversized fcTL subframe (exceeding canvas / maxAnimCanvasPixels) must be rejected.
	apngBomb := makeSyntheticAPNGWithFrames(32, 32, 2, 1, 3000, 3000)
	if _, err := decodeAnimatedPNG(apngBomb, 6, 640); err == nil {
		t.Fatal("expected APNG with oversized fcTL subframe to be rejected")
	}
	apngExceedCanvas := makeSyntheticAPNGWithFrames(32, 32, 2, 1, 64, 32)
	if _, err := decodeAnimatedPNG(apngExceedCanvas, 6, 640); err == nil {
		t.Fatal("expected APNG with fcTL subframe wider than canvas to be rejected")
	}

	// 3. WebP with oversized ANMF subframe (exceeding canvas / maxAnimCanvasPixels) must be rejected.
	webpBomb := makeSyntheticAnimatedWebPHeader(64, 64, 3000, 3000)
	if _, err := decodeAnimatedWebP(webpBomb, 6, 640); err == nil {
		t.Fatal("expected animated WebP with oversized ANMF subframe to be rejected")
	}
	webpExceedCanvas := makeSyntheticAnimatedWebPHeader(64, 64, 128, 64)
	if _, err := decodeAnimatedWebP(webpExceedCanvas, 6, 640); err == nil {
		t.Fatal("expected animated WebP with ANMF subframe wider than canvas to be rejected")
	}

	// 4. GIF with 400x400 canvas and 405 frames (> maxAnimTotalPixels = 64M) must be rejected before gif.DecodeAll.
	gifBomb := makeMinimalHighFrameGIF(400, 400, 405)
	if _, err := decodeAnimatedGIF(gifBomb, 6, 640); err == nil {
		t.Fatal("expected 400x400 x 405-frame GIF to be rejected by maxAnimTotalPixels guard")
	}
}
