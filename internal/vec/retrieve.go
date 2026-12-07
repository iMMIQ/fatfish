package vec

import (
	"cmp"
	"slices"
)

// RankedHits converts an ordered ID slice (best first) into descending Hit scores starting at base.
func RankedHits(ids []string, base float32) []Hit {
	hits := make([]Hit, len(ids))
	for i, id := range ids {
		hits[i] = Hit{ID: id, Score: base - float32(i)}
	}
	return hits
}

// HitScores indexes a Hit slice into an ID -> float64 score lookup map.
func HitScores(hits []Hit) map[string]float64 {
	m := make(map[string]float64, len(hits))
	for _, h := range hits {
		m[h.ID] = float64(h.Score)
	}
	return m
}

// ApplyRerank invokes apply for every in-bounds score entry (index in [0, n)).
func ApplyRerank[R any](n int, scores []R, unpack func(R) (int, float64), apply func(idx int, score float64)) {
	for _, r := range scores {
		if idx, sc := unpack(r); idx >= 0 && idx < n {
			apply(idx, sc)
		}
	}
}

// RerankItems reorders items descending by rerank score (optionally mutating/blending via blend).
func RerankItems[T, R any](items []T, scores []R, unpack func(R) (int, float64), blend func(*T, float64) float64) []T {
	type scored struct {
		item  T
		score float64
	}
	out := make([]scored, 0, len(scores))
	ApplyRerank(len(items), scores, unpack, func(idx int, sc float64) {
		it := items[idx]
		if blend != nil {
			sc = blend(&it, sc)
		}
		out = append(out, scored{it, sc})
	})
	if len(out) == 0 {
		return items
	}
	slices.SortStableFunc(out, func(a, b scored) int { return cmp.Compare(b.score, a.score) })
	res := make([]T, len(out))
	for i, s := range out {
		res[i] = s.item
	}
	return res
}
