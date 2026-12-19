package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"math"

	"golang.org/x/image/draw"
	"golang.org/x/image/riff"
	"golang.org/x/image/webp"
)

const (
	maxAnimCanvasPixels = 4_000_000  // Guard against decompression bombs (e.g. 2000x2000)
	maxAnimTotalPixels  = 64_000_000 // Guard against high-frame-count gif.DecodeAll OOM (~64M paletted pixels)
	maxAnimScanFrames   = 360        // Hard cap on composited frames per animated image
	maxAnimCandidates   = 18         // Max intermediate thumbnails kept for change-based selection
	defaultAnimMaxDim   = 1280
	defaultAnimFrames   = 6
)

type animFrame struct {
	img   *image.NRGBA
	thumb [32 * 32]uint8
	atMs  int
}

type animDecoded struct {
	frames     []animFrame
	totalMs    int
	frameCount int // Total frames in source animation
	kind       string
}

// DetectAnimatedKind reports the companion extension and MIME type if raw is an animated GIF, WebP, or APNG.
func DetectAnimatedKind(raw []byte) (ext, mime string, ok bool) {
	switch {
	case bytes.HasPrefix(raw, []byte("GIF8")):
		if isMultiFrameGIF(raw) {
			return ".raw.gif", "image/gif", true
		}
	case isAnimatedWebPBytes(raw):
		return ".raw.webp", "image/webp", true
	case isAnimatedPNGBytes(raw):
		return ".raw.apng", "image/png", true
	}
	return "", "", false
}

// RenderAnimatedStoryboard decodes an animated GIF, WebP, or APNG into a single deterministic
// timestamped storyboard JPEG suitable for VLM perception (or single frame if visually static).
func RenderAnimatedStoryboard(raw []byte, maxFrames, maxDim int) (jpegBytes []byte, width, height, frameCount, durationMs int, isAnim bool, err error) {
	if maxFrames <= 0 {
		maxFrames = defaultAnimFrames
	}
	if maxDim <= 0 {
		maxDim = defaultAnimMaxDim
	}
	var dec *animDecoded
	switch {
	case bytes.HasPrefix(raw, []byte("GIF8")):
		dec, err = decodeAnimatedGIF(raw, maxFrames, maxDim)
	case isAnimatedWebPBytes(raw):
		dec, err = decodeAnimatedWebP(raw, maxFrames, maxDim)
	case isAnimatedPNGBytes(raw):
		dec, err = decodeAnimatedPNG(raw, maxFrames, maxDim)
	default:
		return nil, 0, 0, 0, 0, false, nil
	}
	if err != nil || dec == nil || len(dec.frames) == 0 {
		return nil, 0, 0, 0, 0, dec != nil && dec.frameCount > 1, err
	}
	isAnim = dec.frameCount > 1
	selected := selectKeyframes(dec.frames, maxFrames)
	var outImg image.Image
	alreadyOpaque := false
	if len(selected) == 1 || maxFrames == 1 {
		outImg = fitImage(selected[0].img, maxDim)
		frameCount = 1
	} else {
		outImg = composeStoryboardGrid(selected, maxDim)
		frameCount = len(selected)
		alreadyOpaque = true
	}
	encSrc := outImg
	if !alreadyOpaque {
		encSrc = flattenOnLight(outImg)
	}
	var buf bytes.Buffer
	if encErr := jpeg.Encode(&buf, encSrc, &jpeg.Options{Quality: 85}); encErr != nil {
		return nil, 0, 0, 0, 0, isAnim, encErr
	}
	b := outImg.Bounds()
	return buf.Bytes(), b.Dx(), b.Dy(), frameCount, dec.totalMs, isAnim, nil
}

// RenderEmbedJPEG normalizes a static or animated image (GIF/WebP/APNG/PNG/JPEG) into a compact
// opaque RGB JPEG (bounded to maxDim) suitable for multimodal embedding models.
// Multi-frame animations are composited into a 2x2 storyboard grid; oversized or corrupt images fail safely.
func RenderEmbedJPEG(raw []byte, maxDim int) ([]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("store: empty image bytes")
	}
	if maxDim <= 0 {
		maxDim = 384
	}
	if _, _, isAnim := DetectAnimatedKind(raw); isAnim {
		if jb, _, _, _, _, _, err := RenderAnimatedStoryboard(raw, 4, maxDim); err == nil && len(jb) > 0 {
			return jb, nil
		}
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	if cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > maxAnimCanvasPixels*4 {
		return nil, fmt.Errorf("store: image dimensions %dx%d out of bounds", cfg.Width, cfg.Height)
	}
	img, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	fitted := fitImage(img, maxDim)
	flat := flattenOnLight(fitted)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, flat, &jpeg.Options{Quality: 85}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// --- Format Detectors ---

// scanGIFMeta scans GIF block headers with zero allocations to count frames and validate dimensions
// before calling gif.DecodeAll (preventing double-decode overhead and multi-hundred-frame OOM bombs).
func scanGIFMeta(raw []byte, stopAt int) (w, h, frames int, ok bool) {
	if len(raw) < 14 || (!bytes.HasPrefix(raw, []byte("GIF87a")) && !bytes.HasPrefix(raw, []byte("GIF89a"))) {
		return 0, 0, 0, false
	}
	w = int(binary.LittleEndian.Uint16(raw[6:8]))
	h = int(binary.LittleEndian.Uint16(raw[8:10]))
	packed := raw[10]
	off := 13
	if packed&0x80 != 0 { // Global Color Table
		gctSize := 3 * (1 << ((packed & 0x07) + 1))
		off += gctSize
	}
	skipSubBlocks := func() bool {
		for off < len(raw) {
			sz := int(raw[off])
			off++
			if sz == 0 {
				return true
			}
			off += sz
			if off > len(raw) {
				return false
			}
		}
		return false
	}
	for off < len(raw) {
		switch raw[off] {
		case 0x3B: // Trailer
			return w, h, frames, true
		case 0x21: // Extension block
			if off+2 > len(raw) {
				return w, h, frames, frames > 0
			}
			off += 2 // skip 0x21 + label
			if !skipSubBlocks() {
				return w, h, frames, frames > 0
			}
		case 0x2C: // Image Descriptor
			if off+10 > len(raw) {
				return w, h, frames, frames > 0
			}
			fw := int(binary.LittleEndian.Uint16(raw[off+5 : off+7]))
			fh := int(binary.LittleEndian.Uint16(raw[off+7 : off+9]))
			if fw > w {
				w = fw
			}
			if fh > h {
				h = fh
			}
			lctPacked := raw[off+9]
			off += 10
			if lctPacked&0x80 != 0 { // Local Color Table
				off += 3 * (1 << ((lctPacked & 0x07) + 1))
			}
			if off >= len(raw) {
				return w, h, frames, frames > 0
			}
			off++ // LZW minimum code size
			frames++
			if stopAt > 0 && frames >= stopAt {
				return w, h, frames, true
			}
			if stopAt == 0 && w > 0 && h > 0 && int64(w)*int64(h)*int64(frames) > maxAnimTotalPixels {
				return w, h, frames, true
			}
			if !skipSubBlocks() {
				return w, h, frames, frames > 0
			}
		default:
			off++
		}
	}
	return w, h, frames, frames > 0
}

func isMultiFrameGIF(raw []byte) bool {
	_, _, frames, ok := scanGIFMeta(raw, 2)
	return ok && frames > 1
}

func isAnimatedWebPBytes(raw []byte) bool {
	if len(raw) < 30 || !bytes.HasPrefix(raw, []byte("RIFF")) || string(raw[8:12]) != "WEBP" {
		return false
	}
	if string(raw[12:16]) == "VP8X" && len(raw) >= 30 {
		return (raw[20] & 0x02) != 0
	}
	return bytes.Contains(raw[:min(len(raw), 128)], []byte("ANIM"))
}

func isAnimatedPNGBytes(raw []byte) bool {
	if len(raw) < 33 || !bytes.HasPrefix(raw, []byte("\x89PNG\r\n\x1a\n")) {
		return false
	}
	for off := 8; off+8 <= len(raw); {
		clen := int(binary.BigEndian.Uint32(raw[off : off+4]))
		ctype := string(raw[off+4 : off+8])
		if clen < 0 || off+12+clen > len(raw) {
			break
		}
		if ctype == "acTL" && clen == 8 {
			return binary.BigEndian.Uint32(raw[off+8:off+12]) > 1
		}
		if ctype == "IDAT" || ctype == "IEND" {
			break
		}
		off += 12 + clen
	}
	return false
}

// --- GIF Compositor ---

func decodeAnimatedGIF(raw []byte, maxFrames, maxDim int) (*animDecoded, error) {
	sw, sh, estFrames, ok := scanGIFMeta(raw, 0)
	if !ok || sw <= 0 || sh <= 0 || int64(sw)*int64(sh) > maxAnimCanvasPixels {
		return nil, errors.New("store: gif dimensions out of safe bounds")
	}
	if int64(sw)*int64(sh)*int64(max(estFrames, 1)) > maxAnimTotalPixels {
		return nil, errors.New("store: gif total frame pixels exceed safe memory budget")
	}
	g, err := gif.DecodeAll(bytes.NewReader(raw))
	if err != nil || len(g.Image) == 0 {
		return nil, err
	}
	w, h := g.Config.Width, g.Config.Height
	if w <= 0 || h <= 0 {
		b := g.Image[0].Bounds()
		w, h = b.Max.X, b.Max.Y
	}
	if w <= 0 || h <= 0 || int64(w)*int64(h) > maxAnimCanvasPixels {
		return nil, errors.New("store: gif canvas out of safe bounds")
	}
	totalFrames := min(len(g.Image), maxAnimScanFrames)
	delays := make([]int, totalFrames)
	totalMs := 0
	for i := range totalFrames {
		d := 10
		if i < len(g.Delay) && g.Delay[i] > 1 {
			d = g.Delay[i]
		}
		delays[i] = d * 10
		totalMs += delays[i]
	}
	if len(g.Image) == 1 || maxFrames == 1 {
		canvas := image.NewNRGBA(image.Rect(0, 0, w, h))
		draw.Draw(canvas, g.Image[0].Bounds(), g.Image[0], g.Image[0].Bounds().Min, draw.Over)
		return &animDecoded{frames: []animFrame{makeAnimFrame(canvas, 0, tileTargetMax(maxDim, maxFrames))}, totalMs: totalMs, frameCount: len(g.Image), kind: "gif"}, nil
	}

	sampleMask := candidateIndices(totalFrames, min(totalFrames, maxAnimCandidates))
	canvas := image.NewNRGBA(image.Rect(0, 0, w, h))
	var savedPrev *image.NRGBA
	out := make([]animFrame, 0, len(sampleMask))
	tileMax, curMs := tileTargetMax(maxDim, maxFrames), 0
	for i := range totalFrames {
		fr := g.Image[i]
		fb := fr.Bounds().Intersect(canvas.Bounds())
		disp := byte(gif.DisposalNone)
		if i < len(g.Disposal) {
			disp = g.Disposal[i]
		}
		if disp == gif.DisposalPrevious {
			savedPrev = cloneSubNRGBA(canvas, fb)
		}
		draw.Draw(canvas, fb, fr, fb.Min, draw.Over)
		if sampleMask[i] {
			out = append(out, makeAnimFrame(canvas, curMs, tileMax))
		}
		switch disp {
		case gif.DisposalBackground:
			clearRect(canvas, fb, color.NRGBA{})
		case gif.DisposalPrevious:
			if savedPrev != nil {
				draw.Draw(canvas, fb, savedPrev, savedPrev.Bounds().Min, draw.Src)
				savedPrev = nil
			}
		}
		curMs += delays[i]
	}
	return &animDecoded{frames: out, totalMs: totalMs, frameCount: len(g.Image), kind: "gif"}, nil
}

// --- Animated WebP Pure-Go Compositor ---

func decodeAnimatedWebP(raw []byte, maxFrames, maxDim int) (*animDecoded, error) {
	formType, rr, err := riff.NewReader(bytes.NewReader(raw))
	if err != nil || formType != (riff.FourCC{'W', 'E', 'B', 'P'}) {
		return nil, errors.New("store: invalid webp container")
	}
	type anmfRec struct {
		x, y, w, h, durMs  int
		disposeBG, noBlend bool
		payload            []byte
	}
	var (
		canvasW, canvasH int
		bgColor          color.NRGBA
		anmfs            []anmfRec
	)
	for {
		cid, clen, cdata, rerr := rr.Next()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
		switch cid {
		case riff.FourCC{'V', 'P', '8', 'X'}:
			var hdr [10]byte
			if clen != 10 {
				return nil, errors.New("store: malformed VP8X")
			}
			if _, err := io.ReadFull(cdata, hdr[:]); err != nil {
				return nil, err
			}
			if (hdr[0] & 0x02) == 0 {
				return nil, nil // Static WebP
			}
			canvasW = int(u24le(hdr[4:7])) + 1
			canvasH = int(u24le(hdr[7:10])) + 1
			if canvasW <= 0 || canvasH <= 0 || int64(canvasW)*int64(canvasH) > maxAnimCanvasPixels {
				return nil, errors.New("store: animated webp canvas out of safe bounds")
			}
		case riff.FourCC{'A', 'N', 'I', 'M'}:
			var buf [6]byte
			if clen >= 6 {
				if _, err := io.ReadFull(cdata, buf[:]); err == nil {
					bgColor = color.NRGBA{B: buf[0], G: buf[1], R: buf[2], A: buf[3]}
				}
			}
		case riff.FourCC{'A', 'N', 'M', 'F'}:
			if len(anmfs) >= maxAnimScanFrames || clen < 16 || clen > 16<<20 {
				continue
			}
			buf := make([]byte, clen)
			if _, err := io.ReadFull(cdata, buf); err != nil {
				return nil, err
			}
			dur := int(u24le(buf[12:15]))
			if dur <= 0 {
				dur = 100
			}
			fw := int(u24le(buf[6:9])) + 1
			fh := int(u24le(buf[9:12])) + 1
			if fw <= 0 || fh <= 0 || int64(fw)*int64(fh) > maxAnimCanvasPixels || (canvasW > 0 && fw > canvasW) || (canvasH > 0 && fh > canvasH) {
				return nil, errors.New("store: animated webp subframe dimensions out of safe bounds")
			}
			flags := buf[15]
			anmfs = append(anmfs, anmfRec{
				x: int(u24le(buf[0:3])) * 2, y: int(u24le(buf[3:6])) * 2,
				w: fw, h: fh,
				durMs: dur, disposeBG: (flags & 0x01) != 0, noBlend: (flags & 0x02) != 0,
				payload: buf[16:],
			})
		}
	}
	if canvasW <= 0 || canvasH <= 0 || len(anmfs) == 0 {
		return nil, errors.New("store: animated webp contains no decodable frames")
	}
	for _, a := range anmfs {
		if a.w > canvasW || a.h > canvasH {
			return nil, errors.New("store: animated webp subframe dimensions exceed canvas")
		}
	}
	totalMs := 0
	for _, a := range anmfs {
		totalMs += a.durMs
	}
	sampleMask := candidateIndices(len(anmfs), min(len(anmfs), maxAnimCandidates))
	canvas := image.NewNRGBA(image.Rect(0, 0, canvasW, canvasH))
	out := make([]animFrame, 0, len(sampleMask))
	tileMax, curMs := tileTargetMax(maxDim, maxFrames), 0
	var synth bytes.Buffer
	for i, a := range anmfs {
		frImg, derr := decodeWebPSubframe(&synth, a.payload, a.w, a.h)
		if derr != nil {
			if len(out) > 0 {
				break
			}
			return nil, derr
		}
		dstRect := image.Rect(a.x, a.y, a.x+a.w, a.y+a.h).Intersect(canvas.Bounds())
		op := draw.Over
		if a.noBlend {
			op = draw.Src
		}
		draw.Draw(canvas, dstRect, frImg, frImg.Bounds().Min, op)
		if sampleMask[i] {
			out = append(out, makeAnimFrame(canvas, curMs, tileMax))
		}
		if a.disposeBG {
			clearRect(canvas, dstRect, bgColor)
		}
		curMs += a.durMs
	}
	return &animDecoded{frames: out, totalMs: totalMs, frameCount: len(anmfs), kind: "webp"}, nil
}

func decodeWebPSubframe(synth *bytes.Buffer, payload []byte, w, h int) (image.Image, error) {
	if len(payload) < 8 {
		return nil, errors.New("store: short webp subframe")
	}
	needsVP8X := string(payload[:4]) == "ALPH"
	bodyLen := len(payload)
	if needsVP8X {
		bodyLen += 18 // "VP8X" (4) + len (4) + data (10)
	}
	synth.Reset()
	synth.Grow(12 + bodyLen)
	synth.WriteString("RIFF")
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], uint32(4+bodyLen))
	synth.Write(u32[:])
	synth.WriteString("WEBP")
	if needsVP8X {
		synth.WriteString("VP8X")
		binary.LittleEndian.PutUint32(u32[:], 10)
		synth.Write(u32[:])
		var vp8x [10]byte
		vp8x[0] = 0x10 // alphaBit
		putU24le(vp8x[4:7], uint32(max(w-1, 0)))
		putU24le(vp8x[7:10], uint32(max(h-1, 0)))
		synth.Write(vp8x[:])
	}
	synth.Write(payload)
	return webp.Decode(bytes.NewReader(synth.Bytes()))
}

// --- APNG Pure-Go Compositor ---

func decodeAnimatedPNG(raw []byte, maxFrames, maxDim int) (*animDecoded, error) {
	if len(raw) < 33 || !bytes.HasPrefix(raw, []byte("\x89PNG\r\n\x1a\n")) {
		return nil, errors.New("store: invalid png")
	}
	type apngFrame struct {
		w, h, x, y       int
		durMs            int
		disposeOp, blend byte
		idatChunks       [][]byte
	}
	var (
		ihdrData         []byte
		canvasW, canvasH int
		ancillary        [][]byte
		frames           []apngFrame
		cur              *apngFrame
		seenACTL         bool
	)
	for off := 8; off+12 <= len(raw); {
		clen := int(binary.BigEndian.Uint32(raw[off : off+4]))
		ctype := string(raw[off+4 : off+8])
		if clen < 0 || off+12+clen > len(raw) {
			break
		}
		cdata := raw[off+8 : off+8+clen]
		fullChunk := raw[off : off+12+clen]
		off += 12 + clen

		switch ctype {
		case "IHDR":
			if clen != 13 {
				return nil, errors.New("store: invalid IHDR")
			}
			ihdrData = append([]byte(nil), cdata...)
			canvasW = int(binary.BigEndian.Uint32(cdata[0:4]))
			canvasH = int(binary.BigEndian.Uint32(cdata[4:8]))
			if canvasW <= 0 || canvasH <= 0 || int64(canvasW)*int64(canvasH) > maxAnimCanvasPixels {
				return nil, errors.New("store: apng dimensions out of safe bounds")
			}
		case "acTL":
			if clen == 8 && binary.BigEndian.Uint32(cdata[0:4]) > 1 {
				seenACTL = true
			}
		case "PLTE", "tRNS", "gAMA", "cHRM", "sRGB", "iCCP":
			ancillary = append(ancillary, fullChunk)
		case "fcTL":
			if clen != 26 || len(frames) >= maxAnimScanFrames {
				cur = nil
				continue
			}
			fw := int(binary.BigEndian.Uint32(cdata[4:8]))
			fh := int(binary.BigEndian.Uint32(cdata[8:12]))
			if fw <= 0 || fh <= 0 || fw > canvasW || fh > canvasH || int64(fw)*int64(fh) > maxAnimCanvasPixels {
				cur = nil
				return nil, errors.New("store: apng subframe dimensions out of safe bounds")
			}
			dNum := int(binary.BigEndian.Uint16(cdata[20:22]))
			dDen := int(binary.BigEndian.Uint16(cdata[22:24]))
			if dDen == 0 {
				dDen = 100
			}
			durMs := dNum * 1000 / dDen
			if durMs <= 0 {
				durMs = 100
			}
			frames = append(frames, apngFrame{
				w:     fw,
				h:     fh,
				x:     int(binary.BigEndian.Uint32(cdata[12:16])),
				y:     int(binary.BigEndian.Uint32(cdata[16:20])),
				durMs: durMs, disposeOp: cdata[24], blend: cdata[25],
			})
			cur = &frames[len(frames)-1]
		case "IDAT":
			if cur != nil {
				cur.idatChunks = append(cur.idatChunks, cdata)
			}
		case "fdAT":
			if cur != nil && clen > 4 {
				cur.idatChunks = append(cur.idatChunks, cdata[4:])
			}
		case "IEND":
			off = len(raw)
		}
	}
	if !seenACTL || len(ihdrData) != 13 || len(frames) == 0 {
		return nil, nil
	}
	totalMs := 0
	for _, f := range frames {
		totalMs += f.durMs
	}
	sampleMask := candidateIndices(len(frames), min(len(frames), maxAnimCandidates))
	canvas := image.NewNRGBA(image.Rect(0, 0, canvasW, canvasH))
	out := make([]animFrame, 0, len(sampleMask))
	tileMax, curMs := tileTargetMax(maxDim, maxFrames), 0
	var subBuf bytes.Buffer
	ihdrScratch := make([]byte, len(ihdrData))
	for i, f := range frames {
		if len(f.idatChunks) == 0 || f.w <= 0 || f.h <= 0 {
			curMs += f.durMs
			continue
		}
		frImg, derr := decodePNGSubframe(&subBuf, ihdrScratch, ihdrData, ancillary, f.w, f.h, f.idatChunks)
		if derr != nil {
			if len(out) > 0 {
				break
			}
			return nil, derr
		}
		dstRect := image.Rect(f.x, f.y, f.x+f.w, f.y+f.h).Intersect(canvas.Bounds())
		var savedPrev *image.NRGBA
		if f.disposeOp == 2 {
			savedPrev = cloneSubNRGBA(canvas, dstRect)
		}
		op := draw.Src
		if f.blend == 1 {
			op = draw.Over
		}
		draw.Draw(canvas, dstRect, frImg, frImg.Bounds().Min, op)
		if sampleMask[i] {
			out = append(out, makeAnimFrame(canvas, curMs, tileMax))
		}
		switch f.disposeOp {
		case 1:
			clearRect(canvas, dstRect, color.NRGBA{})
		case 2:
			if savedPrev != nil {
				draw.Draw(canvas, dstRect, savedPrev, savedPrev.Bounds().Min, draw.Src)
			}
		}
		curMs += f.durMs
	}
	return &animDecoded{frames: out, totalMs: totalMs, frameCount: len(frames), kind: "apng"}, nil
}

func decodePNGSubframe(buf *bytes.Buffer, ihdr, baseIHDR []byte, ancillary [][]byte, w, h int, idats [][]byte) (image.Image, error) {
	buf.Reset()
	buf.WriteString("\x89PNG\r\n\x1a\n")
	copy(ihdr, baseIHDR)
	binary.BigEndian.PutUint32(ihdr[0:4], uint32(w))
	binary.BigEndian.PutUint32(ihdr[4:8], uint32(h))
	writePNGChunk(buf, "IHDR", ihdr)
	for _, anc := range ancillary {
		buf.Write(anc)
	}
	for _, id := range idats {
		writePNGChunk(buf, "IDAT", id)
	}
	writePNGChunk(buf, "IEND", nil)
	return png.Decode(bytes.NewReader(buf.Bytes()))
}

func writePNGChunk(buf *bytes.Buffer, typ string, data []byte) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(data)))
	buf.Write(lenBuf[:])
	buf.WriteString(typ)
	buf.Write(data)
	sum := crc32.Update(crc32.ChecksumIEEE([]byte(typ)), crc32.IEEETable, data)
	binary.BigEndian.PutUint32(lenBuf[:], sum)
	buf.Write(lenBuf[:])
}

// --- Frame Selection & Storyboard Composition ---

func candidateIndices(total, maxCands int) map[int]bool {
	m := make(map[int]bool, maxCands)
	if total <= 0 {
		return m
	}
	if total <= maxCands {
		for i := range total {
			m[i] = true
		}
		return m
	}
	for k := range maxCands {
		idx := k * (total - 1) / (maxCands - 1)
		m[idx] = true
	}
	return m
}

// selectKeyframes deduplicates visually identical frames and selects up to maxFrames
// combining uniform timeline coverage with peak motion/text-change moments.
func selectKeyframes(cands []animFrame, maxFrames int) []animFrame {
	if len(cands) <= 1 || maxFrames <= 1 {
		return cands[:min(len(cands), 1)]
	}
	// First drop near-duplicate consecutive frames (MAE < 2.2 out of 255).
	unique := []animFrame{cands[0]}
	for i := 1; i < len(cands); i++ {
		if thumbMAE(unique[len(unique)-1].thumb, cands[i].thumb) >= 2.2 {
			unique = append(unique, cands[i])
		}
	}
	if len(unique) <= maxFrames {
		return unique
	}
	// Always keep first and last distinct frame, then fill remaining slots via greedy max-diff + spacing.
	chosen := make([]bool, len(unique))
	chosen[0], chosen[len(unique)-1] = true, true
	picked := 2
	// Reserve slots across uniform temporal buckets, picking the highest local visual delta in each bucket.
	rem := maxFrames - picked
	for b := range rem {
		lo := 1 + b*(len(unique)-2)/rem
		hi := 1 + (b+1)*(len(unique)-2)/rem
		if hi <= lo {
			hi = lo + 1
		}
		bestIdx, bestScore := lo, -1.0
		for i := lo; i < hi && i < len(unique)-1; i++ {
			if chosen[i] {
				continue
			}
			sc := thumbMAE(unique[i-1].thumb, unique[i].thumb)
			if sc > bestScore {
				bestScore, bestIdx = sc, i
			}
		}
		chosen[bestIdx] = true
	}
	out := make([]animFrame, 0, maxFrames)
	for i, f := range unique {
		if chosen[i] {
			out = append(out, f)
		}
	}
	return out
}

func composeStoryboardGrid(frames []animFrame, maxDim int) *image.NRGBA {
	n := len(frames)
	cols := 2
	switch {
	case n == 3:
		cols = 3
	case n >= 5:
		cols = 3
	}
	rows := (n + cols - 1) / cols
	const pad = 4
	srcW, srcH := frames[0].img.Bounds().Dx(), frames[0].img.Bounds().Dy()
	maxTileW := max((maxDim-pad*(cols+1))/cols, 32)
	maxTileH := max((maxDim-pad*(rows+1))/rows, 32)
	scale := math.Min(float64(maxTileW)/float64(max(srcW, 1)), float64(maxTileH)/float64(max(srcH, 1)))
	if scale > 1.0 {
		scale = 1.0
	}
	tileW := max(int(math.Round(float64(srcW)*scale)), 1)
	tileH := max(int(math.Round(float64(srcH)*scale)), 1)
	outW := cols*tileW + (cols+1)*pad
	outH := rows*tileH + (rows+1)*pad

	dst := image.NewNRGBA(image.Rect(0, 0, outW, outH))
	clearRect(dst, dst.Bounds(), color.NRGBA{238, 240, 244, 255})

	for idx, fr := range frames {
		r, c := idx/cols, idx%cols
		x0 := pad + c*(tileW+pad)
		y0 := pad + r*(tileH+pad)
		tileRect := image.Rect(x0, y0, x0+tileW, y0+tileH)
		clearRect(dst, tileRect, color.NRGBA{248, 249, 251, 255})
		draw.ApproxBiLinear.Scale(dst, tileRect, fr.img, fr.img.Bounds(), draw.Over, nil)
		drawRectBorder(dst, tileRect, color.NRGBA{195, 200, 210, 255})
		if tileW >= 80 && tileH >= 48 {
			label := fmt.Sprintf("#%d %.1fs", idx+1, float64(fr.atMs)/1000.0)
			drawPixelBadge(dst, x0+4, y0+4, label, pickScale(tileW))
		}
	}
	return dst
}

// --- Image Helpers & Built-in Deterministic 5x7 Bitmap Font ---

func tileTargetMax(maxDim, maxFrames int) int {
	cols := 2
	if maxFrames >= 5 || maxFrames == 3 {
		cols = 3
	}
	return max(maxDim/cols, 240)
}

func makeAnimFrame(canvas *image.NRGBA, atMs, maxTileDim int) animFrame {
	scaled := fitNRGBA(canvas, maxTileDim)
	return animFrame{img: scaled, thumb: grayThumb32(scaled), atMs: atMs}
}

func fitImage(src image.Image, maxDim int) *image.NRGBA {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	nw, nh := w, h
	if w > maxDim || h > maxDim {
		if w >= h {
			nw, nh = maxDim, max(1, int(float64(h)*float64(maxDim)/float64(w)))
		} else {
			nw, nh = max(1, int(float64(w)*float64(maxDim)/float64(h))), maxDim
		}
	}
	dst := image.NewNRGBA(image.Rect(0, 0, nw, nh))
	draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, b, draw.Src, nil)
	return dst
}

func fitNRGBA(src *image.NRGBA, maxDim int) *image.NRGBA {
	b := src.Bounds()
	if b.Dx() <= maxDim && b.Dy() <= maxDim {
		cp := image.NewNRGBA(image.Rect(0, 0, b.Dx(), b.Dy()))
		copy(cp.Pix, src.Pix)
		return cp
	}
	return fitImage(src, maxDim)
}

func flattenOnLight(src image.Image) *image.NRGBA {
	b := src.Bounds()
	dst := image.NewNRGBA(image.Rect(0, 0, b.Dx(), b.Dy()))
	clearRect(dst, dst.Bounds(), color.NRGBA{248, 249, 251, 255})
	draw.Draw(dst, dst.Bounds(), src, b.Min, draw.Over)
	return dst
}

func grayThumb32(src image.Image) (out [32 * 32]uint8) {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= 0 || h <= 0 {
		return out
	}
	for y := range 32 {
		sy := b.Min.Y + y*h/32
		for x := range 32 {
			sx := b.Min.X + x*w/32
			r, g, bl, _ := src.At(sx, sy).RGBA()
			out[y*32+x] = uint8((299*(r>>8) + 587*(g>>8) + 114*(bl>>8)) / 1000)
		}
	}
	return out
}

func thumbMAE(a, b [32 * 32]uint8) float64 {
	sum := 0
	for i := range a {
		d := int(a[i]) - int(b[i])
		if d < 0 {
			d = -d
		}
		sum += d
	}
	return float64(sum) / float64(len(a))
}

func cloneSubNRGBA(src *image.NRGBA, r image.Rectangle) *image.NRGBA {
	r = r.Intersect(src.Bounds())
	cp := image.NewNRGBA(image.Rect(0, 0, r.Dx(), r.Dy()))
	draw.Draw(cp, cp.Bounds(), src, r.Min, draw.Src)
	return cp
}

func clearRect(img *image.NRGBA, r image.Rectangle, c color.NRGBA) {
	r = r.Intersect(img.Bounds())
	for y := r.Min.Y; y < r.Max.Y; y++ {
		off := img.PixOffset(r.Min.X, y)
		for x := r.Min.X; x < r.Max.X; x++ {
			img.Pix[off], img.Pix[off+1], img.Pix[off+2], img.Pix[off+3] = c.R, c.G, c.B, c.A
			off += 4
		}
	}
}

func drawRectBorder(img *image.NRGBA, r image.Rectangle, c color.NRGBA) {
	r = r.Intersect(img.Bounds())
	if r.Empty() {
		return
	}
	for x := r.Min.X; x < r.Max.X; x++ {
		img.SetNRGBA(x, r.Min.Y, c)
		img.SetNRGBA(x, r.Max.Y-1, c)
	}
	for y := r.Min.Y; y < r.Max.Y; y++ {
		img.SetNRGBA(r.Min.X, y, c)
		img.SetNRGBA(r.Max.X-1, y, c)
	}
}

func pickScale(tileW int) int {
	if tileW >= 280 {
		return 2
	}
	return 1
}

// 5x7 minimal pixel font glyphs for digits, '#', '.', ':', 's', ' '.
var font5x7 = map[rune][7]uint8{
	'0': {0x0E, 0x11, 0x13, 0x15, 0x19, 0x11, 0x0E},
	'1': {0x04, 0x0C, 0x04, 0x04, 0x04, 0x04, 0x0E},
	'2': {0x0E, 0x11, 0x01, 0x06, 0x08, 0x10, 0x1F},
	'3': {0x1E, 0x01, 0x01, 0x0E, 0x01, 0x01, 0x1E},
	'4': {0x02, 0x06, 0x0A, 0x12, 0x1F, 0x02, 0x02},
	'5': {0x1F, 0x10, 0x1E, 0x01, 0x01, 0x11, 0x0E},
	'6': {0x06, 0x08, 0x10, 0x1E, 0x11, 0x11, 0x0E},
	'7': {0x1F, 0x01, 0x02, 0x04, 0x08, 0x08, 0x08},
	'8': {0x0E, 0x11, 0x11, 0x0E, 0x11, 0x11, 0x0E},
	'9': {0x0E, 0x11, 0x11, 0x0F, 0x01, 0x02, 0x0C},
	'#': {0x0A, 0x0A, 0x1F, 0x0A, 0x1F, 0x0A, 0x0A},
	'.': {0x00, 0x00, 0x00, 0x00, 0x00, 0x0C, 0x0C},
	':': {0x00, 0x0C, 0x0C, 0x00, 0x0C, 0x0C, 0x00},
	's': {0x00, 0x00, 0x0F, 0x10, 0x0E, 0x01, 0x1E},
	' ': {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
}

func drawPixelBadge(dst *image.NRGBA, x, y int, text string, scale int) {
	padX, padY := 3*scale, 2*scale
	textW := len(text)*6*scale - scale
	bgRect := image.Rect(x, y, x+textW+padX*2, y+7*scale+padY*2).Intersect(dst.Bounds())
	// Alpha-blend translucent dark pill.
	for py := bgRect.Min.Y; py < bgRect.Max.Y; py++ {
		off := dst.PixOffset(bgRect.Min.X, py)
		for px := bgRect.Min.X; px < bgRect.Max.X; px++ {
			dst.Pix[off] = uint8((int(dst.Pix[off])*56 + 15*199) / 255)
			dst.Pix[off+1] = uint8((int(dst.Pix[off+1])*56 + 18*199) / 255)
			dst.Pix[off+2] = uint8((int(dst.Pix[off+2])*56 + 24*199) / 255)
			dst.Pix[off+3] = 255
			off += 4
		}
	}
	cx := x + padX
	cy := y + padY
	white := color.NRGBA{255, 255, 255, 255}
	for _, r := range text {
		glyph, ok := font5x7[r]
		if !ok {
			glyph = font5x7[' ']
		}
		for row := range 7 {
			bits := glyph[row]
			for col := range 5 {
				if (bits>>(4-col))&1 != 0 {
					for dy := range scale {
						for dx := range scale {
							px, py := cx+col*scale+dx, cy+row*scale+dy
							if image.Pt(px, py).In(dst.Bounds()) {
								dst.SetNRGBA(px, py, white)
							}
						}
					}
				}
			}
		}
		cx += 6 * scale
	}
}

func u24le(b []byte) uint32 {
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16
}

func putU24le(b []byte, v uint32) {
	b[0], b[1], b[2] = byte(v), byte(v>>8), byte(v>>16)
}
