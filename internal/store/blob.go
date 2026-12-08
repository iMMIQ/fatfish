package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	"github.com/iMMIQ/fatfish/internal/util"
)

// CanonicalBlob describes a deterministically encoded image stored in BlobStore.
type CanonicalBlob struct {
	SHA256, MimeType, Ext string
	Width, Height         int
	ByteSize              int64
	Path                  string
}

const (
	defaultDataURICacheMaxBytes  = 16 << 20 // 16 MiB bounded RAM cache for hot multimodal turns
	defaultDataURICacheMaxSingle = 4 << 20  // Do not cache single entries >4 MiB
)

// BlobStore manages SHA-256 content-addressed canonical images on disk.
type BlobStore struct {
	dir                 string
	maxDim, maxImageMiB int
	writeMu, cacheMu    sync.Mutex
	cache               *simplelru.LRU[string, string]
	cacheBytes          int64
}

// NewBlobStore creates a BlobStore rooted at dir.
func NewBlobStore(dir string, maxDim, maxImageMiB int) (*BlobStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("store: mkdir blobs %s: %w", dir, err)
	}
	b := &BlobStore{dir: dir, maxDim: defaultLimit(maxDim, 1280), maxImageMiB: defaultLimit(maxImageMiB, 10)}
	b.cache, _ = simplelru.NewLRU[string, string](math.MaxInt, func(_ string, v string) { b.cacheBytes -= int64(len(v)) })
	return b, nil
}

// PutImage decodes JPEG/PNG/GIF/WebP raw bytes, resizes if larger than maxDim,
// and deterministically encodes ONCE as JPEG (q=85) or PNG (when alpha is non-opaque).
func (b *BlobStore) PutImage(raw []byte) (CanonicalBlob, error) {
	if int64(len(raw)) > int64(b.maxImageMiB)<<20 {
		return CanonicalBlob{}, fmt.Errorf("store: image exceeds %d MiB limit", b.maxImageMiB)
	}
	if len(raw) == 0 {
		return CanonicalBlob{}, errors.New("store: empty image")
	}

	var img image.Image
	isAnimatedGIF := false
	if bytes.HasPrefix(raw, []byte("GIF8")) {
		if g, err := gif.DecodeAll(bytes.NewReader(raw)); err == nil && len(g.Image) > 0 {
			img, isAnimatedGIF = g.Image[0], len(g.Image) > 1
		}
	}
	if img == nil {
		var err error
		if img, _, err = image.Decode(bytes.NewReader(raw)); err != nil {
			return CanonicalBlob{}, fmt.Errorf("store: decode image: %w", err)
		}
	}

	bounds := img.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	if w <= 0 || h <= 0 {
		return CanonicalBlob{}, errors.New("store: zero-dimension image")
	}
	if w > b.maxDim || h > b.maxDim {
		nw, nh := b.maxDim, max(1, int(float64(h)*float64(b.maxDim)/float64(w)))
		if h > w {
			nw, nh = max(1, int(float64(w)*float64(b.maxDim)/float64(h))), b.maxDim
		}
		dst := image.NewNRGBA(image.Rect(0, 0, nw, nh))
		draw.BiLinear.Scale(dst, dst.Bounds(), img, bounds, draw.Over, nil)
		img, w, h = dst, nw, nh
	}

	var out bytes.Buffer
	mimeType, ext := "image/jpeg", ".jpg"
	if imageHasAlpha(img) {
		if err := png.Encode(&out, img); err != nil {
			return CanonicalBlob{}, fmt.Errorf("store: encode png: %w", err)
		}
		mimeType, ext = "image/png", ".png"
	} else if err := jpeg.Encode(&out, img, &jpeg.Options{Quality: 85}); err != nil {
		return CanonicalBlob{}, fmt.Errorf("store: encode jpeg: %w", err)
	}

	encoded := out.Bytes()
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
	if isAnimatedGIF {
		if sz, err := b.writeOnce(b.blobPath(hash, ".raw.gif"), raw); err == nil {
			totalSize += sz
		}
	}
	return CanonicalBlob{
		SHA256: hash, MimeType: mimeType, Ext: ext,
		Width: w, Height: h, ByteSize: totalSize, Path: dstPath,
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

func (b *BlobStore) blobPath(sha256Hex, ext string) string {
	if len(sha256Hex) < 2 {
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

// ReadMediaBytes returns the preserved raw animated GIF if present (for send_media),
// otherwise returns the canonical JPEG/PNG bytes and mimeType.
func (b *BlobStore) ReadMediaBytes(sha256Hex, mimeType string) ([]byte, string, error) {
	if p := b.blobPath(sha256Hex, ".raw.gif"); p != "" {
		if raw, err := os.ReadFile(p); err == nil && len(raw) > 0 {
			return raw, "image/gif", nil
		}
	}
	raw, err := b.readBytes(sha256Hex, mimeType)
	return raw, mimeType, err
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
	uri := "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(raw)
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

// Delete removes a blob file (and any preserved animated GIF companion) if it exists.
func (b *BlobStore) Delete(sha256Hex, mimeType string) error {
	b.EvictCache(sha256Hex)
	p := b.PathFor(sha256Hex, mimeType)
	if p == "" {
		return nil
	}
	_ = os.Remove(b.blobPath(sha256Hex, ".raw.gif"))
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
