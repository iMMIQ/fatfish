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

// f16ToF32LUT caches IEEE 754 binary16 -> float32 conversions (256 KiB static table).
var f16ToF32LUT [65536]float32

func init() {
	for i := range f16ToF32LUT {
		f16ToF32LUT[i] = float16.Frombits(uint16(i)).Float32()
	}
}

type (
	// Hit represents a single scored nearest-neighbor result.
	Hit struct {
		ID    string
		Score float32
	}
	// FlatF16Index stores L2-normalized float16 vectors with optional doc-only centering: norm(d_i - alpha*mu_doc).
	FlatF16Index struct {
		mu    sync.RWMutex
		dim   int
		alpha float32
		mean  []float32
		ids   []string
		pos   map[string]int
		data  []uint16
	}
)

func NewFlatF16Index(dim int, docCenteringAlpha float32) *FlatF16Index {
	return &FlatF16Index{dim: dim, alpha: docCenteringAlpha, pos: make(map[string]int)}
}
func (idx *FlatF16Index) slot(s int) []uint16 { return idx.data[s*idx.dim : (s+1)*idx.dim] }
func (idx *FlatF16Index) withLock(fn func())  { idx.mu.Lock(); defer idx.mu.Unlock(); fn() }
func (idx *FlatF16Index) Len() int            { idx.mu.RLock(); defer idx.mu.RUnlock(); return len(idx.ids) }
func (idx *FlatF16Index) Has(id string) bool {
	idx.mu.RLock()
	_, ok := idx.pos[id]
	idx.mu.RUnlock()
	return ok
}
func (idx *FlatF16Index) HasLocked(id string) bool {
	_, ok := idx.pos[id]
	return ok
}
func (idx *FlatF16Index) Reserve(n int) {
	if n > 0 {
		idx.withLock(func() {
			if extra := n - len(idx.ids); extra > 0 {
				idx.ids, idx.data = slices.Grow(idx.ids, extra), slices.Grow(idx.data, extra*idx.dim)
			}
			if len(idx.pos) == 0 {
				idx.pos = make(map[string]int, n)
			}
		})
	}
}
func isFiniteSlice(v []float32) bool {
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return false
		}
	}
	return true
}

func (idx *FlatF16Index) SetMean(mean []float32, alpha float32) {
	idx.withLock(func() {
		idx.alpha, idx.mean = alpha, nil
		if len(mean) == idx.dim && isFiniteSlice(mean) {
			idx.mean = slices.Clone(mean)
		}
	})
}

// IsCentered reports whether the index currently applies doc-only centering.
func (idx *FlatF16Index) IsCentered() bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.alpha > 0 && len(idx.mean) == idx.dim
}

// ApplyCenteringInPlace computes mu_doc directly over already-loaded float16 slots and applies
// d'_i = norm(d_i - alpha*mu_doc) in place using O(workers*dim) scratch RAM.
func (idx *FlatF16Index) ApplyCenteringInPlace(alpha float32, minDocs int) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	n, dim := len(idx.ids), idx.dim
	if alpha <= 0 || dim <= 0 || n < max(minDocs, 2) {
		return false
	}
	lut := &f16ToF32LUT
	workers := min(max(runtime.GOMAXPROCS(0), 1), 4)
	if n < 256 {
		workers = 1
	}
	mean := make([]float32, dim)
	if workers == 1 {
		for s := range n {
			slot := idx.slot(s)
			for i, bits := range slot {
				mean[i] += lut[bits]
			}
		}
	} else {
		partials := make([][]float32, workers)
		var wg sync.WaitGroup
		chunk := (n + workers - 1) / workers
		for w := range workers {
			lo := w * chunk
			hi := min(lo+chunk, n)
			if lo >= hi {
				continue
			}
			partials[w] = make([]float32, dim)
			wg.Go(func() {
				local := partials[w]
				for s := lo; s < hi; s++ {
					slot := idx.slot(s)
					for i, bits := range slot {
						local[i] += lut[bits]
					}
				}
			})
		}
		wg.Wait()
		for _, p := range partials {
			for i, v := range p {
				mean[i] += v
			}
		}
	}
	invN := float32(1.0 / float64(n))
	for i := range mean {
		mean[i] *= invN
	}
	applyRange := func(lo, hi int) {
		buf := make([]float32, dim)
		for s := lo; s < hi; s++ {
			slot := idx.slot(s)
			for i, bits := range slot {
				buf[i] = lut[bits] - alpha*mean[i]
			}
			if NormalizeInPlace(buf) {
				for i, x := range buf {
					slot[i] = float16.Fromfloat32(x).Bits()
				}
			}
		}
	}
	if workers == 1 {
		applyRange(0, n)
	} else {
		var wg sync.WaitGroup
		chunk := (n + workers - 1) / workers
		for w := range workers {
			lo := w * chunk
			hi := min(lo+chunk, n)
			if lo < hi {
				wg.Go(func() { applyRange(lo, hi) })
			}
		}
		wg.Wait()
	}
	idx.alpha, idx.mean = alpha, mean
	return true
}

// PairwiseSimilarityPercentiles samples up to maxDocs evenly from the index and returns
// (p50, p75, p90, pairCount) of intra-index pairwise dot products for anisotropy diagnostics.
func (idx *FlatF16Index) PairwiseSimilarityPercentiles(maxDocs int) (p50, p75, p90 float32, pairs int) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	n := len(idx.ids)
	if n < 2 {
		return 0, 0, 0, 0
	}
	capN := min(n, cmp.Or(max(maxDocs, 0), 80))
	sampleIdx := make([]int, capN)
	for i := range capN {
		sampleIdx[i] = i * (n - 1) / max(capN-1, 1)
	}
	dots := make([]float32, 0, capN*5)
	for i := range capN {
		a := idx.slot(sampleIdx[i])
		for j := i + 1; j < min(i+6, capN); j++ {
			dots = append(dots, DotF16(a, idx.slot(sampleIdx[j])))
		}
	}
	if len(dots) == 0 {
		return 0, 0, 0, 0
	}
	slices.Sort(dots)
	k := len(dots)
	return dots[k/2], dots[(k*3)/4], dots[(k*9)/10], k
}
func (idx *FlatF16Index) putSlot(id string) []uint16 {
	s, ok := idx.pos[id]
	if !ok {
		s = len(idx.ids)
		idx.pos[id], idx.ids = s, append(idx.ids, id)
		idx.data = slices.Grow(idx.data, idx.dim)[:len(idx.data)+idx.dim]
	}
	return idx.slot(s)
}
func (idx *FlatF16Index) deleteLocked(id string) {
	if s, ok := idx.pos[id]; ok {
		last := len(idx.ids) - 1
		if s != last {
			idx.ids[s], idx.pos[idx.ids[last]] = idx.ids[last], s
			copy(idx.slot(s), idx.slot(last))
		}
		delete(idx.pos, id)
		idx.ids[last] = ""
		idx.ids, idx.data = idx.ids[:last], idx.data[:last*idx.dim]
	}
}
func (idx *FlatF16Index) putF32(id string, v, buf []float32) {
	if !isFiniteSlice(v) {
		idx.deleteLocked(id)
		return
	}
	copy(buf, v)
	if idx.alpha > 0 && len(idx.mean) == idx.dim {
		for i, m := range idx.mean {
			buf[i] -= idx.alpha * m
		}
	}
	if !NormalizeInPlace(buf) {
		idx.deleteLocked(id)
		return
	}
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
	mean, ids := make([]float32, idx.dim), make([]string, 0, len(raw))
	for id, v := range raw {
		if len(v) == idx.dim && isFiniteSlice(v) {
			for i, x := range v {
				mean[i] += x
			}
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	for i := range mean {
		mean[i] /= float32(len(ids))
	}
	idx.mean = mean
	slices.Sort(ids)
	idx.ids, idx.data = slices.Grow(idx.ids, len(ids)), slices.Grow(idx.data, len(ids)*idx.dim)
	tmp := make([]float32, idx.dim)
	for _, id := range ids {
		idx.putF32(id, raw[id], tmp)
	}
	return slices.Clone(mean)
}
func (idx *FlatF16Index) Upsert(id string, v []float32) {
	if len(v) == idx.dim {
		idx.withLock(func() { idx.putF32(id, v, make([]float32, idx.dim)) })
	}
}
func (idx *FlatF16Index) UpsertPreencoded(id string, blob []byte) bool {
	if len(blob) != idx.dim*2 {
		return false
	}
	idx.withLock(func() {
		dst := idx.putSlot(id)
		n := len(dst)
		i := 0
		for ; i+3 < n; i += 4 {
			b := blob[i*2 : i*2+8]
			dst[i] = uint16(b[0]) | uint16(b[1])<<8
			dst[i+1] = uint16(b[2]) | uint16(b[3])<<8
			dst[i+2] = uint16(b[4]) | uint16(b[5])<<8
			dst[i+3] = uint16(b[6]) | uint16(b[7])<<8
		}
		for ; i < n; i++ {
			dst[i] = binary.LittleEndian.Uint16(blob[i*2:])
		}
	})
	return true
}
func (idx *FlatF16Index) Delete(id string) {
	idx.withLock(func() { idx.deleteLocked(id) })
}
func readSlot[T any](idx *FlatF16Index, id string, fn func([]uint16) T) (out T, ok bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if s, exists := idx.pos[id]; exists {
		return fn(idx.slot(s)), true
	}
	return out, false
}
func (idx *FlatF16Index) Vector(id string) ([]float32, bool) {
	return readSlot(idx, id, func(src []uint16) []float32 {
		out := make([]float32, len(src))
		for i, bits := range src {
			out[i] = f16ToF32LUT[bits]
		}
		return out
	})
}
func (idx *FlatF16Index) EncodeID(id string) ([]byte, bool) {
	return readSlot(idx, id, func(src []uint16) []byte {
		out := make([]byte, len(src)*2)
		for i, bits := range src {
			binary.LittleEndian.PutUint16(out[i*2:], bits)
		}
		return out
	})
}

// EncodeIDInto writes little-endian float16 bytes for id into dst (len >= dim*2) without allocating.
func (idx *FlatF16Index) EncodeIDInto(id string, dst []byte) bool {
	if len(dst) < idx.dim*2 {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	s, exists := idx.pos[id]
	if !exists {
		return false
	}
	src := idx.slot(s)
	for i, bits := range src {
		binary.LittleEndian.PutUint16(dst[i*2:], bits)
	}
	return true
}

// ForEachEncoded iterates all vectors in insertion order, reusing a single dim*2 scratch buffer.
func (idx *FlatF16Index) ForEachEncoded(fn func(id string, raw []byte) bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(idx.ids) == 0 || idx.dim <= 0 {
		return
	}
	buf := make([]byte, idx.dim*2)
	for s, id := range idx.ids {
		src := idx.slot(s)
		for i, bits := range src {
			binary.LittleEndian.PutUint16(buf[i*2:], bits)
		}
		if !fn(id, buf) {
			return
		}
	}
}

// LookupF16Batch copies float16 vectors for ids into one contiguous slab under a single RLock.
func (idx *FlatF16Index) LookupF16Batch(ids []string) map[string][]uint16 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	var out map[string][]uint16
	var slab []uint16
	for i, id := range ids {
		if _, dup := out[id]; !dup {
			if s, ok := idx.pos[id]; ok {
				if out == nil {
					slab, out = make([]uint16, (len(ids)-i)*idx.dim), make(map[string][]uint16, len(ids)-i)
				}
				copy(slab[:idx.dim], idx.slot(s))
				out[id], slab = slab[:idx.dim:idx.dim], slab[idx.dim:]
			}
		}
	}
	return out
}

// DotF16 computes the inner product of two IEEE 754 binary16 slices via the static LUT.
func DotF16(a, b []uint16) float32 {
	n, lut := min(len(a), len(b)), &f16ToF32LUT
	a, b = a[:n], b[:n]
	var d0, d1, d2, d3 float32
	i := 0
	for ; i+7 < n; i += 8 {
		a8, b8 := a[i:i+8:i+8], b[i:i+8:i+8]
		d0 += lut[a8[0]]*lut[b8[0]] + lut[a8[4]]*lut[b8[4]]
		d1 += lut[a8[1]]*lut[b8[1]] + lut[a8[5]]*lut[b8[5]]
		d2 += lut[a8[2]]*lut[b8[2]] + lut[a8[6]]*lut[b8[6]]
		d3 += lut[a8[3]]*lut[b8[3]] + lut[a8[7]]*lut[b8[7]]
	}
	dot := (d0 + d1) + (d2 + d3)
	for ; i < n; i++ {
		dot += lut[a[i]] * lut[b[i]]
	}
	return dot
}
func hitBetter(a, b Hit) bool { return a.Score > b.Score || (a.Score == b.Score && a.ID < b.ID) }
func cmpHitDesc(a, b Hit) int { return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.ID, b.ID)) }
func pushTopK(h []Hit, cand Hit, k int) []Hit {
	if math.IsNaN(float64(cand.Score)) {
		return h
	}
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
		h[i], h[worst], i = h[worst], h[i], worst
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
	for s := start; s < end; s++ {
		if id := ids[s]; filter == nil || filter(id) {
			v := data[s*dim : (s+1)*dim : (s+1)*dim]
			_ = v[dim-1]
			var d0, d1, d2, d3 float32
			i := 0
			for ; i+7 < dim; i += 8 {
				q8, v8 := qn[i:i+8:i+8], v[i:i+8:i+8]
				d0 += q8[0]*lut[v8[0]] + q8[4]*lut[v8[4]]
				d1 += q8[1]*lut[v8[1]] + q8[5]*lut[v8[5]]
				d2 += q8[2]*lut[v8[2]] + q8[6]*lut[v8[6]]
				d3 += q8[3]*lut[v8[3]] + q8[7]*lut[v8[7]]
			}
			dot := (d0 + d1) + (d2 + d3)
			for ; i < dim; i++ {
				dot += qn[i] * lut[v[i]]
			}
			hp = pushTopK(hp, Hit{ID: id, Score: dot}, k)
		}
	}
	return hp
}

// Search performs an L2-normalized dot-product scan against unshifted q, sharding across cores for n >= 2048.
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
		partials, chunk := make([][]Hit, workers), (n+workers-1)/workers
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
func Dot(a, b []float32) (s float32) {
	for i := range min(len(a), len(b)) {
		s += a[i] * b[i]
	}
	return s
}
func EncodeFloat16(v []float32) []byte {
	out := make([]byte, len(v)*2)
	for i, x := range v {
		binary.LittleEndian.PutUint16(out[i*2:], float16.Fromfloat32(x).Bits())
	}
	return out
}
func DecodeFloat16(b []byte) []float32 {
	out := make([]float32, len(b)/2)
	for i := range out {
		out[i] = f16ToF32LUT[binary.LittleEndian.Uint16(b[i*2:])]
	}
	return out
}

// WeightedRRF fuses multiple ranked candidate lists via Reciprocal Rank Fusion (typical kConst = 60).
func WeightedRRF(lists [][]Hit, weights []float32, kConst float32, topK int) []Hit {
	kConst, scores := cmp.Or(max(kConst, 0), float32(60)), make(map[string]float32)
	for li, list := range lists {
		w := float32(1)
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
	if topK > 0 {
		out = out[:min(len(out), topK)]
	}
	return out
}

// MMRRerankF16 selects topK diverse candidates directly over compact float16 vectors.
func MMRRerankF16(candidates []Hit, vecs map[string][]uint16, lambda float32, topK int) []Hit {
	if len(candidates) == 0 || topK <= 0 {
		return nil
	}
	topK, lambda = min(topK, len(candidates)), min(cmp.Or(max(lambda, 0), float32(0.7)), 1)
	minS, maxS := candidates[0].Score, candidates[0].Score
	for _, c := range candidates[1:] {
		minS, maxS = min(minS, c.Score), max(maxS, c.Score)
	}
	selected, used, maxSim := make([]Hit, 0, topK), make([]bool, len(candidates)), make([]float32, len(candidates))
	for range topK {
		bestIdx, bestVal := -1, float32(math.Inf(-1))
		for i, c := range candidates {
			if !used[i] {
				rel := float32(1)
				if maxS != minS {
					rel = (c.Score - minS) / (maxS - minS)
				}
				if score := lambda*rel - (1-lambda)*maxSim[i]; score > bestVal {
					bestVal, bestIdx = score, i
				}
			}
		}
		if bestIdx < 0 {
			break
		}
		used[bestIdx], selected = true, append(selected, candidates[bestIdx])
		if vs := vecs[candidates[bestIdx].ID]; len(vs) > 0 && len(selected) < topK {
			for i, c := range candidates {
				if !used[i] && len(vecs[c.ID]) > 0 {
					maxSim[i] = max(maxSim[i], DotF16(vecs[c.ID], vs))
				}
			}
		}
	}
	return selected
}

// MMRRerank runs MMR directly against the index's in-place float16 slots under a single RLock
// without allocating or copying a candidate vector slab.
func (idx *FlatF16Index) MMRRerank(candidates []Hit, lambda float32, topK int) []Hit {
	if idx == nil {
		return candidates[:min(len(candidates), max(topK, 0))]
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return mmrRerankLookup(candidates, lambda, topK, func(id string) []uint16 {
		if s, ok := idx.pos[id]; ok {
			return idx.slot(s)
		}
		return nil
	})
}

// MMRRerankPair runs zero-copy MMR looking up vectors in primary with optional fallback index.
func MMRRerankPair(primary, fallback *FlatF16Index, candidates []Hit, lambda float32, topK int) []Hit {
	if primary != nil {
		primary.mu.RLock()
		defer primary.mu.RUnlock()
	}
	if fallback != nil && fallback != primary {
		fallback.mu.RLock()
		defer fallback.mu.RUnlock()
	}
	return mmrRerankLookup(candidates, lambda, topK, func(id string) []uint16 {
		if primary != nil {
			if s, ok := primary.pos[id]; ok {
				return primary.slot(s)
			}
		}
		if fallback != nil {
			if s, ok := fallback.pos[id]; ok {
				return fallback.slot(s)
			}
		}
		return nil
	})
}

// PairwiseDotsPair computes dot products between each candID and each refID directly in-place under RLock
// without allocating/copying vector slabs. Returns nil if no vectors exist.
func PairwiseDotsPair(primary, fallback *FlatF16Index, candIDs, refIDs []string, onDot func(candIdx, refIdx int, dot float32)) {
	if len(candIDs) == 0 || len(refIDs) == 0 || onDot == nil {
		return
	}
	if primary != nil {
		primary.mu.RLock()
		defer primary.mu.RUnlock()
	}
	if fallback != nil && fallback != primary {
		fallback.mu.RLock()
		defer fallback.mu.RUnlock()
	}
	lookup := func(id string) []uint16 {
		if primary != nil {
			if s, ok := primary.pos[id]; ok {
				return primary.slot(s)
			}
		}
		if fallback != nil {
			if s, ok := fallback.pos[id]; ok {
				return fallback.slot(s)
			}
		}
		return nil
	}
	refVecs := make([][]uint16, len(refIDs))
	hasRef := false
	for j, rid := range refIDs {
		if rv := lookup(rid); len(rv) > 0 {
			refVecs[j] = rv
			hasRef = true
		}
	}
	if !hasRef {
		return
	}
	for i, cid := range candIDs {
		cv := lookup(cid)
		if len(cv) == 0 {
			continue
		}
		for j, rv := range refVecs {
			if len(rv) == len(cv) && refIDs[j] != cid {
				onDot(i, j, DotF16(cv, rv))
			}
		}
	}
}

func mmrRerankLookup(candidates []Hit, lambda float32, topK int, lookup func(id string) []uint16) []Hit {
	if len(candidates) == 0 || topK <= 0 {
		return nil
	}
	topK, lambda = min(topK, len(candidates)), min(cmp.Or(max(lambda, 0), float32(0.7)), 1)
	minS, maxS := candidates[0].Score, candidates[0].Score
	for _, c := range candidates[1:] {
		minS, maxS = min(minS, c.Score), max(maxS, c.Score)
	}
	vecs := make([][]uint16, len(candidates))
	for i, c := range candidates {
		vecs[i] = lookup(c.ID)
	}
	selected, used, maxSim := make([]Hit, 0, topK), make([]bool, len(candidates)), make([]float32, len(candidates))
	for range topK {
		bestIdx, bestVal := -1, float32(math.Inf(-1))
		for i, c := range candidates {
			if !used[i] {
				rel := float32(1)
				if maxS != minS {
					rel = (c.Score - minS) / (maxS - minS)
				}
				if score := lambda*rel - (1-lambda)*maxSim[i]; score > bestVal {
					bestVal, bestIdx = score, i
				}
			}
		}
		if bestIdx < 0 {
			break
		}
		used[bestIdx], selected = true, append(selected, candidates[bestIdx])
		if vs := vecs[bestIdx]; len(vs) > 0 && len(selected) < topK {
			for i := range candidates {
				if !used[i] && len(vecs[i]) > 0 {
					maxSim[i] = max(maxSim[i], DotF16(vecs[i], vs))
				}
			}
		}
	}
	return selected
}
