package vec

import (
	"cmp"
	"encoding/binary"
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/x448/float16"
)

// f16ToF32LUT caches IEEE 754 binary16 -> float32 conversions (256 KiB static table)
// to eliminate per-element bit-twiddling during dot-product scans.
var f16ToF32LUT [65536]float32

func init() {
	for i := range f16ToF32LUT {
		f16ToF32LUT[i] = float16.Frombits(uint16(i)).Float32()
	}
}

// Hit represents a single scored nearest-neighbor result.
type Hit struct {
	ID    string
	Score float32
}

// FlatF16Index stores L2-normalized vectors in a contiguous []uint16 slice (IEEE 754 binary16),
// with optional document-only mean-centering: d'_i = norm(d_i - alpha*mu_doc) while queries stay unshifted.
type FlatF16Index struct {
	mu    sync.RWMutex
	dim   int
	alpha float32
	mean  []float32
	ids   []string
	pos   map[string]int
	data  []uint16 // len = len(ids) * dim
}

// NewFlatF16Index creates a pure-Go float16 flat vector index.
func NewFlatF16Index(dim int, docCenteringAlpha float32) *FlatF16Index {
	return &FlatF16Index{dim: dim, alpha: docCenteringAlpha, pos: make(map[string]int)}
}

// Reserve pre-allocates backing storage for at least n vectors.
func (idx *FlatF16Index) Reserve(n int) {
	if n <= 0 {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if extra := n - len(idx.ids); extra > 0 {
		idx.ids = slices.Grow(idx.ids, extra)
		idx.data = slices.Grow(idx.data, extra*idx.dim)
	}
	if len(idx.pos) == 0 {
		idx.pos = make(map[string]int, n)
	}
}

// SetMean configures the corpus mean vector used for document-only centering.
func (idx *FlatF16Index) SetMean(mean []float32, alpha float32) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.alpha, idx.mean = alpha, nil
	if len(mean) == idx.dim {
		idx.mean = slices.Clone(mean)
	}
}

// putSlot returns the dim-length uint16 backing slice for id, appending a new slot if absent.
// Caller must hold idx.mu.Lock().
func (idx *FlatF16Index) putSlot(id string) []uint16 {
	slot, ok := idx.pos[id]
	if !ok {
		slot = len(idx.ids)
		idx.pos[id] = slot
		idx.ids = append(idx.ids, id)
		idx.data = slices.Grow(idx.data, idx.dim)[:len(idx.data)+idx.dim]
	}
	return idx.data[slot*idx.dim : (slot+1)*idx.dim]
}

func (idx *FlatF16Index) putF32(id string, v, buf []float32) {
	copy(buf, v)
	if idx.alpha > 0 && len(idx.mean) == idx.dim {
		for i, m := range idx.mean {
			buf[i] -= idx.alpha * m
		}
	}
	NormalizeInPlace(buf)
	dst := idx.putSlot(id)
	for i, x := range buf {
		dst[i] = float16.Fromfloat32(x).Bits()
	}
}

// RebuildCentering recomputes mu_doc from raw vectors and applies d'_i = norm(d_i - alpha*mu_doc).
func (idx *FlatF16Index) RebuildCentering(raw map[string][]float32, alpha float32) []float32 {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.alpha, idx.mean = alpha, nil
	idx.ids, idx.data, idx.pos = idx.ids[:0], idx.data[:0], make(map[string]int, len(raw))

	mean := make([]float32, idx.dim)
	ids := make([]string, 0, len(raw))
	for id, v := range raw {
		if len(v) != idx.dim {
			continue
		}
		for i, x := range v {
			mean[i] += x
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil
	}
	inv := float32(1.0 / float64(len(ids)))
	for i := range mean {
		mean[i] *= inv
	}
	idx.mean = mean
	slices.Sort(ids)
	idx.ids = slices.Grow(idx.ids, len(ids))
	idx.data = slices.Grow(idx.data, len(ids)*idx.dim)
	tmp := make([]float32, idx.dim)
	for _, id := range ids {
		idx.putF32(id, raw[id], tmp)
	}
	return slices.Clone(mean)
}

// Upsert inserts or replaces a document vector, applying doc-only centering if configured.
func (idx *FlatF16Index) Upsert(id string, v []float32) {
	if len(v) != idx.dim {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.putF32(id, v, make([]float32, idx.dim))
}

// UpsertPreencoded inserts an already normalized/centered float16 vector directly (used on DB boot).
func (idx *FlatF16Index) UpsertPreencoded(id string, blob []byte) bool {
	if len(blob) != idx.dim*2 {
		return false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	dst := idx.putSlot(id)
	for i := range dst {
		dst[i] = binary.LittleEndian.Uint16(blob[i*2:])
	}
	return true
}

// Delete removes id via O(1) swap-delete.
func (idx *FlatF16Index) Delete(id string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	slot, ok := idx.pos[id]
	if !ok {
		return
	}
	last := len(idx.ids) - 1
	if slot != last {
		lastID := idx.ids[last]
		idx.ids[slot], idx.pos[lastID] = lastID, slot
		copy(idx.data[slot*idx.dim:(slot+1)*idx.dim], idx.data[last*idx.dim:(last+1)*idx.dim])
	}
	delete(idx.pos, id)
	idx.ids[last] = ""
	idx.ids, idx.data = idx.ids[:last], idx.data[:last*idx.dim]
}

// Len returns the number of indexed vectors.
func (idx *FlatF16Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.ids)
}

// Vector returns the decoded float32 vector for an indexed id.
func (idx *FlatF16Index) Vector(id string) ([]float32, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	slot, ok := idx.pos[id]
	if !ok {
		return nil, false
	}
	out := make([]float32, idx.dim)
	for i, bits := range idx.data[slot*idx.dim : (slot+1)*idx.dim] {
		out[i] = f16ToF32LUT[bits]
	}
	return out, true
}

// EncodeID serializes the stored float16 vector for id directly as little-endian bytes.
func (idx *FlatF16Index) EncodeID(id string) ([]byte, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	slot, ok := idx.pos[id]
	if !ok {
		return nil, false
	}
	src := idx.data[slot*idx.dim : (slot+1)*idx.dim]
	out := make([]byte, len(src)*2)
	for i, bits := range src {
		binary.LittleEndian.PutUint16(out[i*2:], bits)
	}
	return out, true
}

// LookupF16Batch copies float16 vectors for ids into one contiguous slab under a single RLock.
func (idx *FlatF16Index) LookupF16Batch(ids []string) map[string][]uint16 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	var (
		out  map[string][]uint16
		slab []uint16
	)
	dim := idx.dim
	for i, id := range ids {
		if _, dup := out[id]; dup {
			continue
		}
		slot, ok := idx.pos[id]
		if !ok {
			continue
		}
		if out == nil {
			rem := len(ids) - i
			slab = make([]uint16, rem*dim)
			out = make(map[string][]uint16, rem)
		}
		copy(slab[:dim], idx.data[slot*dim:(slot+1)*dim])
		out[id], slab = slab[:dim:dim], slab[dim:]
	}
	return out
}

// DotF16 computes the inner product of two IEEE 754 binary16 slices via the static LUT.
func DotF16(a, b []uint16) float32 {
	n := min(len(a), len(b))
	lut := &f16ToF32LUT
	a, b = a[:n], b[:n]
	var d0, d1 float32
	i := 0
	for ; i+3 < n; i += 4 {
		d0 += lut[a[i]]*lut[b[i]] + lut[a[i+1]]*lut[b[i+1]]
		d1 += lut[a[i+2]]*lut[b[i+2]] + lut[a[i+3]]*lut[b[i+3]]
	}
	dot := d0 + d1
	for ; i < n; i++ {
		dot += lut[a[i]] * lut[b[i]]
	}
	return dot
}

func hitBetter(a, b Hit) bool { return a.Score > b.Score || (a.Score == b.Score && a.ID < b.ID) }

func cmpHitDesc(a, b Hit) int {
	if c := cmp.Compare(b.Score, a.Score); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}

// pushTopK maintains a min-heap of at most k best hits (worst of top-k at index 0).
func pushTopK(h []Hit, cand Hit, k int) []Hit {
	if len(h) < k {
		h = append(h, cand)
		for i := len(h) - 1; i > 0 && hitBetter(h[(i-1)/2], h[i]); i = (i - 1) / 2 {
			h[(i-1)/2], h[i] = h[i], h[(i-1)/2]
		}
		return h
	}
	if !hitBetter(cand, h[0]) {
		return h
	}
	h[0] = cand
	for i, n := 0, len(h); 2*i+1 < n; {
		worst := 2*i + 1
		if r := worst + 1; r < n && hitBetter(h[worst], h[r]) {
			worst = r
		}
		if !hitBetter(h[i], h[worst]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
	return h
}

func (idx *FlatF16Index) scanRangeTopK(qn []float32, start, end, k int, filter func(id string) bool) []Hit {
	hp := make([]Hit, 0, k)
	ids, data, dim := idx.ids, idx.data, idx.dim
	if dim <= 0 || start >= end {
		return hp
	}
	lut := &f16ToF32LUT
	qn = qn[:dim:dim]
	_ = qn[dim-1]
	for slot := start; slot < end; slot++ {
		id := ids[slot]
		if filter != nil && !filter(id) {
			continue
		}
		v := data[slot*dim : (slot+1)*dim : (slot+1)*dim]
		_ = v[dim-1]
		var d0, d1 float32
		i := 0
		for ; i+7 < dim; i += 8 {
			d0 += qn[i]*lut[v[i]] + qn[i+1]*lut[v[i+1]] + qn[i+2]*lut[v[i+2]] + qn[i+3]*lut[v[i+3]]
			d1 += qn[i+4]*lut[v[i+4]] + qn[i+5]*lut[v[i+5]] + qn[i+6]*lut[v[i+6]] + qn[i+7]*lut[v[i+7]]
		}
		dot := d0 + d1
		for ; i < dim; i++ {
			dot += qn[i] * lut[v[i]]
		}
		hp = pushTopK(hp, Hit{ID: id, Score: dot}, k)
	}
	return hp
}

// Search performs an L2-normalized dot-product scan against unshifted query q using the static
// float16 LUT and bounded Top-K heap, sharding across CPU cores automatically for n >= 2048.
// filter, if non-nil, must be safe for concurrent read-only invocation.
func (idx *FlatF16Index) Search(q []float32, k int, filter func(id string) bool) []Hit {
	if k <= 0 || len(q) != idx.dim {
		return nil
	}
	qn := slices.Clone(q)
	if !NormalizeInPlace(qn) {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	n := len(idx.ids)
	if n == 0 {
		return nil
	}
	k = min(k, n)

	var hits []Hit
	if workers := min(runtime.GOMAXPROCS(0), 4); n >= 2048 && workers > 1 {
		partials := make([][]Hit, workers)
		chunk := (n + workers - 1) / workers
		var wg sync.WaitGroup
		for w := range workers {
			if s := w * chunk; s < n {
				e := min(s+chunk, n)
				wg.Go(func() { partials[w] = idx.scanRangeTopK(qn, s, e, k, filter) })
			}
		}
		wg.Wait()
		hits = make([]Hit, 0, k)
		for _, part := range partials {
			for _, h := range part {
				hits = pushTopK(hits, h, k)
			}
		}
	} else {
		hits = idx.scanRangeTopK(qn, 0, n, k, filter)
	}
	slices.SortFunc(hits, cmpHitDesc)
	return hits
}

// NormalizeInPlace L2-normalizes v in place. Returns false if norm is 0, NaN, or Inf.
func NormalizeInPlace(v []float32) bool {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 || math.IsNaN(sum) || math.IsInf(sum, 0) {
		return false
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
	return true
}

// Dot computes the inner product of two float32 vectors.
func Dot(a, b []float32) float32 {
	var s float32
	for i := range min(len(a), len(b)) {
		s += a[i] * b[i]
	}
	return s
}

// EncodeFloat16 serializes a float32 slice as little-endian IEEE 754 binary16 bytes.
func EncodeFloat16(v []float32) []byte {
	out := make([]byte, len(v)*2)
	for i, x := range v {
		binary.LittleEndian.PutUint16(out[i*2:], float16.Fromfloat32(x).Bits())
	}
	return out
}

// DecodeFloat16 deserializes little-endian IEEE 754 binary16 bytes into float32.
func DecodeFloat16(b []byte) []float32 {
	out := make([]float32, len(b)/2)
	for i := range out {
		out[i] = f16ToF32LUT[binary.LittleEndian.Uint16(b[i*2:])]
	}
	return out
}

// WeightedRRF fuses multiple ranked candidate lists via Reciprocal Rank Fusion (typical kConst = 60).
func WeightedRRF(lists [][]Hit, weights []float32, kConst float32, topK int) []Hit {
	if kConst <= 0 {
		kConst = 60
	}
	scores := make(map[string]float32)
	for li, list := range lists {
		w := float32(1.0)
		if li < len(weights) {
			w = weights[li]
		}
		for rank, h := range list {
			scores[h.ID] += w / (kConst + float32(rank+1))
		}
	}
	out := make([]Hit, 0, len(scores))
	for id, sc := range scores {
		out = append(out, Hit{ID: id, Score: sc})
	}
	slices.SortFunc(out, cmpHitDesc)
	if topK > 0 && len(out) > topK {
		out = out[:topK]
	}
	return out
}

// MMRRerankF16 selects topK diverse candidates directly over compact float16 vectors.
func MMRRerankF16(candidates []Hit, vecs map[string][]uint16, lambda float32, topK int) []Hit {
	if len(candidates) == 0 || topK <= 0 {
		return nil
	}
	topK = min(topK, len(candidates))
	if lambda <= 0 {
		lambda = 0.7
	}
	lambda = min(lambda, 1)
	minS, maxS := candidates[0].Score, candidates[0].Score
	for _, c := range candidates[1:] {
		minS, maxS = min(minS, c.Score), max(maxS, c.Score)
	}

	selected := make([]Hit, 0, topK)
	used := make([]bool, len(candidates))
	maxSim := make([]float32, len(candidates))
	for range topK {
		bestIdx, bestVal := -1, float32(math.Inf(-1))
		for i, c := range candidates {
			if used[i] {
				continue
			}
			rel := float32(1)
			if maxS != minS {
				rel = (c.Score - minS) / (maxS - minS)
			}
			if score := lambda*rel - (1-lambda)*maxSim[i]; score > bestVal {
				bestVal, bestIdx = score, i
			}
		}
		if bestIdx < 0 {
			break
		}
		used[bestIdx] = true
		selected = append(selected, candidates[bestIdx])
		if vs := vecs[candidates[bestIdx].ID]; len(vs) > 0 && len(selected) < topK {
			for i, c := range candidates {
				if used[i] {
					continue
				}
				if vc := vecs[c.ID]; len(vc) > 0 {
					maxSim[i] = max(maxSim[i], DotF16(vc, vs))
				}
			}
		}
	}
	return selected
}
