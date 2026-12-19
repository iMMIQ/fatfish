package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	"image/jpeg"
	"image/png"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/util"
)

// AnimatedFallbackFunc optionally decodes exotic animated images via an external helper (e.g. sidecar).
type AnimatedFallbackFunc func(ctx context.Context, raw []byte, mimeType string, maxFrames, maxDim int) (jpegBytes []byte, width, height, frameCount, durationMs int, err error)

// CanonicalBlob describes a deterministically encoded image (or animation/video storyboard) stored in BlobStore.
type CanonicalBlob struct {
	SHA256, MimeType, Ext string
	Width, Height         int
	ByteSize              int64
	Path                  string
	IsAnimated            bool
	FrameCount            int
	DurationMs            int
}

const (
	defaultDataURICacheMaxBytes  = 16 << 20   // 16 MiB bounded RAM cache for hot multimodal turns
	defaultDataURICacheMaxSingle = 4 << 20    // Do not cache single entries >4 MiB
	maxStaticImagePixels         = 36_000_000 // Guard against PNG/JPEG decompression bombs (~6000x6000)
)

var animatedCompanionTypes = []struct {
	ext  string
	mime string
}{
	{".raw.gif", "image/gif"},
	{".raw.webp", "image/webp"},
	{".raw.apng", "image/png"},
}

// BlobStore manages SHA-256 content-addressed canonical images on disk.
type BlobStore struct {
	dir                 string
	maxDim, maxImageMiB atomic.Int32
	animMaxFrames       atomic.Int32
	animFallback        atomic.Pointer[AnimatedFallbackFunc]
	writeMu, cacheMu    sync.Mutex
	cache               *simplelru.LRU[string, string]
	cacheBytes          int64
}

// NewBlobStore creates a BlobStore rooted at dir.
func NewBlobStore(dir string, maxDim, maxImageMiB int) (*BlobStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("store: mkdir blobs %s: %w", dir, err)
	}
	b := &BlobStore{dir: dir}
	b.UpdateLimits(maxDim, maxImageMiB)
	b.animMaxFrames.Store(defaultAnimFrames)
	b.cache, _ = simplelru.NewLRU[string, string](math.MaxInt, func(_ string, v string) { b.cacheBytes -= int64(len(v)) })
	return b, nil
}

// UpdateLimits atomically hot-reloads image max dimension and max MiB limits.
func (b *BlobStore) UpdateLimits(maxDim, maxImageMiB int) {
	b.maxDim.Store(int32(defaultLimit(maxDim, 1280)))
	b.maxImageMiB.Store(int32(defaultLimit(maxImageMiB, 10)))
}

// SetAnimatedMaxFrames updates the max storyboard frames extracted for animated images (1 disables grid).
func (b *BlobStore) SetAnimatedMaxFrames(n int) {
	if n <= 0 {
		n = defaultAnimFrames
	}
	b.animMaxFrames.Store(int32(min(n, 9)))
}

// SetAnimatedFallback registers an optional fallback decoder for animated formats unsupported by Pure Go.
func (b *BlobStore) SetAnimatedFallback(fn AnimatedFallbackFunc) {
	if fn == nil {
		b.animFallback.Store(nil)
		return
	}
	b.animFallback.Store(&fn)
}

// PutImage decodes JPEG/PNG/GIF/WebP/APNG raw bytes, compositing animated images into a deterministic
// storyboard JPEG while preserving original animated bytes for send_media, or resizing static images.
func (b *BlobStore) PutImage(raw []byte) (CanonicalBlob, error) {
	maxMiB, maxDim := int(b.maxImageMiB.Load()), int(b.maxDim.Load())
	if int64(len(raw)) > int64(maxMiB)<<20 {
		return CanonicalBlob{}, fmt.Errorf("store: image exceeds %d MiB limit", maxMiB)
	}
	if len(raw) == 0 {
		return CanonicalBlob{}, errors.New("store: empty image")
	}

	maxFrames := int(b.animMaxFrames.Load())
	if maxFrames <= 0 {
		maxFrames = defaultAnimFrames
	}
	if compExt, compMime, isAnimCandidate := DetectAnimatedKind(raw); isAnimCandidate {
		jpegBytes, w, h, fc, durMs, isAnim, err := RenderAnimatedStoryboard(raw, maxFrames, maxDim)
		if (err != nil || len(jpegBytes) == 0) && b.animFallback.Load() != nil {
			fb := *b.animFallback.Load()
			fbCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			if fbBytes, fw, fh, ffc, fdur, ferr := fb(fbCtx, raw, compMime, maxFrames, maxDim); ferr == nil && len(fbBytes) > 0 {
				jpegBytes, w, h, fc, durMs, isAnim, err = fbBytes, fw, fh, ffc, fdur, true, nil
			}
			cancel()
		}
		if err == nil && len(jpegBytes) > 0 && isAnim {
			return b.writeCanonical(jpegBytes, "image/jpeg", ".jpg", w, h, compExt, raw, true, fc, durMs)
		}
	}

	if cfg, _, cerr := image.DecodeConfig(bytes.NewReader(raw)); cerr == nil {
		if cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > maxStaticImagePixels {
			return CanonicalBlob{}, fmt.Errorf("store: image dimensions %dx%d exceed safe pixel limit", cfg.Width, cfg.Height)
		}
	}
	img, format, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return CanonicalBlob{}, fmt.Errorf("store: decode image: %w", err)
	}

	bounds := img.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	if w <= 0 || h <= 0 {
		return CanonicalBlob{}, errors.New("store: zero-dimension image")
	}
	if w > maxDim || h > maxDim {
		nw, nh := maxDim, max(1, int(float64(h)*float64(maxDim)/float64(w)))
		if h > w {
			nw, nh = max(1, int(float64(w)*float64(maxDim)/float64(h))), maxDim
		}
		dst := image.NewNRGBA(image.Rect(0, 0, nw, nh))
		draw.ApproxBiLinear.Scale(dst, dst.Bounds(), img, bounds, draw.Src, nil)
		img, w, h = dst, nw, nh
	}

	var out bytes.Buffer
	mimeType, ext := "image/jpeg", ".jpg"
	if format != "jpeg" && imageHasAlpha(img) {
		if err := png.Encode(&out, img); err != nil {
			return CanonicalBlob{}, fmt.Errorf("store: encode png: %w", err)
		}
		mimeType, ext = "image/png", ".png"
	} else if err := jpeg.Encode(&out, img, &jpeg.Options{Quality: 85}); err != nil {
		return CanonicalBlob{}, fmt.Errorf("store: encode jpeg: %w", err)
	}
	return b.writeCanonical(out.Bytes(), mimeType, ext, w, h, "", nil, false, 1, 0)
}

// PutStoryboard stores a pre-rendered storyboard JPEG (e.g. from video analysis) along with an optional
// raw companion file (e.g. ".raw.mp4") accounted under the same media quota and cleanup lifecycle.
func (b *BlobStore) PutStoryboard(storyboardRaw []byte, companionExt string, companionRaw []byte, frameCount, durationMs int) (CanonicalBlob, error) {
	if len(storyboardRaw) == 0 {
		return CanonicalBlob{}, errors.New("store: empty storyboard")
	}
	if cfg, _, cerr := image.DecodeConfig(bytes.NewReader(storyboardRaw)); cerr == nil {
		if cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > maxStaticImagePixels {
			return CanonicalBlob{}, fmt.Errorf("store: storyboard dimensions %dx%d exceed safe pixel limit", cfg.Width, cfg.Height)
		}
	}
	img, format, err := image.Decode(bytes.NewReader(storyboardRaw))
	if err != nil {
		return CanonicalBlob{}, fmt.Errorf("store: decode storyboard: %w", err)
	}
	bounds := img.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	if w <= 0 || h <= 0 {
		return CanonicalBlob{}, errors.New("store: zero-dimension storyboard")
	}
	maxDim := int(b.maxDim.Load())
	if w > maxDim || h > maxDim {
		scaled := fitImage(img, maxDim)
		img, w, h = scaled, scaled.Bounds().Dx(), scaled.Bounds().Dy()
	}
	encSrc := img
	if format != "jpeg" && imageHasAlpha(img) {
		encSrc = flattenOnLight(img)
	}
	var out bytes.Buffer
	if err := jpeg.Encode(&out, encSrc, &jpeg.Options{Quality: 85}); err != nil {
		return CanonicalBlob{}, fmt.Errorf("store: encode storyboard jpeg: %w", err)
	}
	if frameCount <= 0 {
		frameCount = 1
	}
	return b.writeCanonical(out.Bytes(), "image/jpeg", ".jpg", w, h, companionExt, companionRaw, frameCount > 1, frameCount, durationMs)
}

func (b *BlobStore) writeCanonical(encoded []byte, mimeType, ext string, w, h int, companionExt string, companionRaw []byte, isAnim bool, frameCount, durationMs int) (CanonicalBlob, error) {
	sum := sha256.Sum256(encoded)
	hash := hex.EncodeToString(sum[:])
	if err := os.MkdirAll(filepath.Join(b.dir, hash[:2]), 0o755); err != nil {
		return CanonicalBlob{}, err
	}
	dstPath := b.blobPath(hash, ext)
	if _, err := b.writeOnce(dstPath, encoded); err != nil {
		return CanonicalBlob{}, err
	}
	totalSize := int64(len(encoded))
	if companionExt != "" && len(companionRaw) > 0 {
		if sz, err := b.writeOnce(b.blobPath(hash, companionExt), companionRaw); err == nil {
			totalSize += sz
		}
	}
	return CanonicalBlob{
		SHA256: hash, MimeType: mimeType, Ext: ext,
		Width: w, Height: h, ByteSize: totalSize, Path: dstPath,
		IsAnimated: isAnim, FrameCount: frameCount, DurationMs: durationMs,
	}, nil
}

func (b *BlobStore) writeOnce(path string, data []byte) (int64, error) {
	if st, err := os.Stat(path); err == nil {
		return st.Size(), nil
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	if st, err := os.Stat(path); err == nil {
		return st.Size(), nil
	}
	return int64(len(data)), util.WriteFileAtomic(path, data, 0o644)
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range 64 {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func (b *BlobStore) blobPath(sha256Hex, ext string) string {
	if !isValidSHA256Hex(sha256Hex) {
		return ""
	}
	return filepath.Join(b.dir, sha256Hex[:2], sha256Hex+ext)
}

// PathFor resolves the canonical file path for a sha256 + mimeType pair.
func (b *BlobStore) PathFor(sha256Hex, mimeType string) string {
	if strings.Contains(mimeType, "png") {
		return b.blobPath(sha256Hex, ".png")
	}
	return b.blobPath(sha256Hex, ".jpg")
}

func (b *BlobStore) readBytes(sha256Hex, mimeType string) ([]byte, error) {
	if p := b.PathFor(sha256Hex, mimeType); p != "" {
		return os.ReadFile(p)
	}
	return nil, errors.New("store: invalid sha256")
}

// ReadMediaBytes returns the preserved raw animated image if present (for send_media),
// otherwise returns the canonical JPEG/PNG bytes and mimeType.
func (b *BlobStore) ReadMediaBytes(sha256Hex, mimeType string) ([]byte, string, error) {
	for _, c := range animatedCompanionTypes {
		if p := b.blobPath(sha256Hex, c.ext); p != "" {
			if raw, err := os.ReadFile(p); err == nil && len(raw) > 0 {
				return raw, c.mime, nil
			}
		}
	}
	raw, err := b.readBytes(sha256Hex, mimeType)
	return raw, mimeType, err
}

// ReadVideoCompanion returns the preserved raw MP4 companion file for a video storyboard if cached.
func (b *BlobStore) ReadVideoCompanion(sha256Hex string) ([]byte, error) {
	if p := b.blobPath(sha256Hex, ".raw.mp4"); p != "" {
		return os.ReadFile(p)
	}
	return nil, errors.New("store: invalid sha256")
}

// DataURI returns the deterministic base64 data URI for LLM payloads,
// served from a bounded 16 MiB LRU cache keyed by sha256Hex.
func (b *BlobStore) DataURI(sha256Hex, mimeType string) (string, error) {
	b.cacheMu.Lock()
	cached, ok := b.cache.Get(sha256Hex)
	b.cacheMu.Unlock()
	if ok {
		return cached, nil
	}
	raw, err := b.readBytes(sha256Hex, mimeType)
	if err != nil {
		return "", err
	}
	prefix := "data:" + mimeType + ";base64,"
	buf := make([]byte, len(prefix)+base64.StdEncoding.EncodedLen(len(raw)))
	copy(buf, prefix)
	base64.StdEncoding.Encode(buf[len(prefix):], raw)
	uri := string(buf)
	if sz := int64(len(uri)); sz > 0 && sz <= defaultDataURICacheMaxSingle {
		b.cacheMu.Lock()
		b.cache.Remove(sha256Hex)
		b.cache.Add(sha256Hex, uri)
		b.cacheBytes += sz
		for b.cacheBytes > defaultDataURICacheMaxBytes && b.cache.Len() > 0 {
			b.cache.RemoveOldest()
		}
		b.cacheMu.Unlock()
	}
	return uri, nil
}

// Dir returns the root directory of the BlobStore.
func (b *BlobStore) Dir() string { return b.dir }

// EvictCache removes a sha256 entry from the in-memory DataURI LRU cache.
func (b *BlobStore) EvictCache(sha256Hex string) {
	if sha256Hex != "" {
		b.cacheMu.Lock()
		b.cache.Remove(sha256Hex)
		b.cacheMu.Unlock()
	}
}

// Delete removes a blob file (and any preserved animated/video companion) if it exists.
func (b *BlobStore) Delete(sha256Hex, mimeType string) error {
	b.EvictCache(sha256Hex)
	p := b.PathFor(sha256Hex, mimeType)
	if p == "" {
		return nil
	}
	for _, c := range animatedCompanionTypes {
		_ = os.Remove(b.blobPath(sha256Hex, c.ext))
	}
	_ = os.Remove(b.blobPath(sha256Hex, ".raw.mp4"))
	if err := os.Remove(p); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func imageHasAlpha(img image.Image) bool {
	if op, ok := img.(interface{ Opaque() bool }); ok {
		return !op.Opaque()
	}
	b := img.Bounds()
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			if _, _, _, a := img.At(x, y).RGBA(); a != 0xffff {
				return true
			}
		}
	}
	return false
}
