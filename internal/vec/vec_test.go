package vec

import (
	"fmt"
	"math"
	"testing"
)

func TestFlatF16IndexDocOnlyCentering(t *testing.T) {
	// Simulate a homogeneous IP sticker pack where all vectors share a strong common bias [10, 0, 0, 0].
	raw := map[string][]float32{
		"happy": {10.0, 1.0, 0.0, 0.0},
		"angry": {10.0, 0.0, 1.0, 0.0},
		"sleep": {10.0, 0.0, 0.0, 1.0},
	}
	idx := NewFlatF16Index(4, 0.7)
	idx.RebuildCentering(raw, 0.9)

	// Query is NOT shifted by mu_doc (only L2 normalized).
	hits := idx.Search([]float32{0.0, 0.0, 1.0, 0.0}, 3, nil)
	if len(hits) != 3 {
		t.Fatalf("expected 3 hits, got %d", len(hits))
	}
	if hits[0].ID != "angry" {
		t.Fatalf("expected angry to rank #1 with doc-only centering, got %+v", hits)
	}
	if hits[0].Score <= hits[1].Score+0.2 {
		t.Fatalf("expected strong margin after doc-only centering, got %+v", hits)
	}
}

func TestEncodeDecodeFloat16AndMMR(t *testing.T) {
	src := []float32{0.5, -0.25, 0.75, 0.125}
	b := EncodeFloat16(src)
	dst := DecodeFloat16(b)
	for i := range src {
		if math.Abs(float64(src[i]-dst[i])) > 1e-3 {
			t.Fatalf("float16 roundtrip mismatch at %d: %v vs %v", i, src[i], dst[i])
		}
	}

	idx := NewFlatF16Index(2, 0)
	idx.Upsert("a1", []float32{1, 0})
	idx.Upsert("a2", []float32{0.999, 0.01}) // near-duplicate of a1
	idx.Upsert("b1", []float32{0, 1})        // diverse

	cands := []Hit{
		{ID: "a1", Score: 0.95},
		{ID: "a2", Score: 0.94},
		{ID: "b1", Score: 0.90},
	}
	vecs := idx.LookupF16Batch([]string{"a1", "a2", "b1"})
	got := MMRRerankF16(cands, vecs, 0.5, 2)
	if len(got) != 2 || got[0].ID != "a1" || got[1].ID != "b1" {
		t.Fatalf("expected MMR to pick diverse b1 over duplicate a2, got %+v", got)
	}
}

func TestFlatF16IndexShardedSearchExactMatch(t *testing.T) {
	idx := NewFlatF16Index(8, 0)
	// Insert 2500 vectors (>2048 threshold) to exercise parallel sharded Top-K scan + F16 LUT.
	for i := 0; i < 2500; i++ {
		v := []float32{0, 0, 0, 0, 0, 0, 0, 1}
		if i == 10 {
			v = []float32{1, 0, 0, 0, 0, 0, 0, 0}
		} else if i == 1500 {
			v = []float32{0.9, 0.4, 0, 0, 0, 0, 0, 0}
		} else if i == 2400 {
			v = []float32{0.7, 0.7, 0, 0, 0, 0, 0, 0}
		}
		idx.Upsert(fmt.Sprintf("id_%04d", i), v)
	}
	hits := idx.Search([]float32{1, 0, 0, 0, 0, 0, 0, 0}, 3, nil)
	if len(hits) != 3 {
		t.Fatalf("expected 3 hits, got %d", len(hits))
	}
	if hits[0].ID != "id_0010" || hits[1].ID != "id_1500" || hits[2].ID != "id_2400" {
		t.Fatalf("unexpected sharded top-3 order: %+v", hits)
	}
}

func TestFlatF16IndexCRUDAndEncodeID(t *testing.T) {
	idx := NewFlatF16Index(4, 0)
	idx.Reserve(16)
	idx.Upsert("a", []float32{1, 0, 0, 0})
	idx.Upsert("b", []float32{0, 1, 0, 0})
	idx.Upsert("c", []float32{0, 0, 1, 0})
	// Overwrite existing slot via Upsert.
	idx.Upsert("b", []float32{0, 0, 0, 1})
	if idx.Len() != 3 {
		t.Fatalf("expected len 3 after overwrite, got %d", idx.Len())
	}
	// UpsertPreencoded reject wrong length and accept valid length (new + overwrite).
	if idx.UpsertPreencoded("bad", []byte{1, 2}) {
		t.Fatalf("expected short blob to be rejected")
	}
	blob := EncodeFloat16([]float32{0, 1, 0, 0})
	if !idx.UpsertPreencoded("d", blob) || !idx.UpsertPreencoded("c", blob) {
		t.Fatalf("expected valid preencoded upserts to succeed")
	}
	if idx.Len() != 4 {
		t.Fatalf("expected len 4, got %d", idx.Len())
	}

	// Verify Vector and EncodeID agree bit-for-bit on stored f16 representation.
	enc, ok := idx.EncodeID("b")
	if !ok {
		t.Fatalf("EncodeID(b) missing")
	}
	vecB, ok := idx.Vector("b")
	if !ok {
		t.Fatalf("Vector(b) missing")
	}
	dec := DecodeFloat16(enc)
	for i := range vecB {
		if vecB[i] != dec[i] {
			t.Fatalf("EncodeID/Vector mismatch at %d: %v vs %v", i, vecB[i], dec[i])
		}
	}

	// Swap-delete middle element and verify remaining vectors & LookupF16Batch dedup/missing handling.
	idx.Delete("a")
	idx.Delete("nonexistent")
	if idx.Len() != 3 {
		t.Fatalf("expected len 3 after delete, got %d", idx.Len())
	}
	if _, ok := idx.EncodeID("a"); ok {
		t.Fatalf("deleted id should not exist")
	}
	if batch := idx.LookupF16Batch([]string{"missing"}); batch != nil {
		t.Fatalf("expected nil batch when no ids match, got %v", batch)
	}
	batch := idx.LookupF16Batch([]string{"missing", "b", "b", "d"})
	if len(batch) != 2 || DotF16(batch["b"], batch["d"]) != 0 {
		t.Fatalf("unexpected batch lookup result: %v", batch)
	}
}

func TestWeightedRRFAndMMREquivalence(t *testing.T) {
	fused := WeightedRRF(
		[][]Hit{
			{{ID: "x", Score: 10}, {ID: "y", Score: 5}},
			{{ID: "y", Score: 9}, {ID: "z", Score: 4}},
		},
		[]float32{1.0, 2.0},
		60,
		2,
	)
	if len(fused) != 2 || fused[0].ID != "y" || fused[1].ID != "z" {
		t.Fatalf("unexpected RRF result: %+v", fused)
	}
	if d := Dot([]float32{1, 2, 3}, []float32{4, 5}); d != 14 {
		t.Fatalf("expected Dot=14, got %v", d)
	}

	// Multi-step MMR including negative similarities and missing vector must match exact brute-force.
	idx := NewFlatF16Index(4, 0)
	idx.Upsert("c0", []float32{1, 0, 0, 0})
	idx.Upsert("c1", []float32{0.98, 0.2, 0, 0})
	idx.Upsert("c2", []float32{-1, 0, 0, 0})
	idx.Upsert("c3", []float32{0, 1, 0, 0})
	idx.Upsert("c4", []float32{0, 0.99, 0.14, 0})
	cands := []Hit{
		{ID: "c0", Score: 1.0},
		{ID: "c1", Score: 0.98},
		{ID: "c2", Score: 0.85},
		{ID: "c3", Score: 0.80},
		{ID: "c4", Score: 0.78},
		{ID: "missing", Score: 0.50},
	}
	vecs := idx.LookupF16Batch([]string{"c0", "c1", "c2", "c3", "c4", "missing"})
	got := MMRRerankF16(cands, vecs, 0.6, 5)
	if len(got) != 5 || got[0].ID != "c0" || got[1].ID != "c2" || got[2].ID != "c3" {
		t.Fatalf("unexpected multi-step MMR order: %+v", got)
	}
}

func TestApplyCenteringInPlaceAndPercentiles(t *testing.T) {
	idx := NewFlatF16Index(4, 0)
	// Seed 24 anisotropic vectors sharing a large constant bias [10, 0, 0, 0].
	for i := range 24 {
		v := []float32{10, 0, 0, 0}
		v[1+(i%3)] = 1.0
		NormalizeInPlace(v)
		if !idx.UpsertPreencoded(fmt.Sprintf("ep:%d", i), EncodeFloat16(v)) {
			t.Fatalf("UpsertPreencoded failed at %d", i)
		}
	}
	rawP50, _, _, pairs := idx.PairwiseSimilarityPercentiles(24)
	if pairs == 0 || rawP50 < 0.90 {
		t.Fatalf("expected high uncentered baseline p50>=0.90, got p50=%.3f pairs=%d", rawP50, pairs)
	}
	if !idx.ApplyCenteringInPlace(0.95, 10) || !idx.IsCentered() {
		t.Fatalf("expected ApplyCenteringInPlace to succeed and mark index centered")
	}
	cenP50, _, _, _ := idx.PairwiseSimilarityPercentiles(24)
	if cenP50 >= rawP50-0.25 {
		t.Fatalf("expected centering to sharply reduce pairwise baseline p50 (raw=%.3f -> centered=%.3f)", rawP50, cenP50)
	}
	hits := idx.Search([]float32{0, 0, 1, 0}, 3, nil)
	if len(hits) != 3 || hits[0].Score <= 0.3 {
		t.Fatalf("expected strong centered retrieval for axis-2 query, got %+v", hits)
	}
}

func TestFlatF16IndexRejectsNonFiniteAndZeroVectors(t *testing.T) {
	nan := float32(math.NaN())
	posInf := float32(math.Inf(1))
	negInf := float32(math.Inf(-1))

	idx := NewFlatF16Index(4, 0)
	idx.Upsert("good", []float32{1, 0, 0, 0})
	idx.Upsert("nan_id", []float32{nan, 1, 0, 0})
	idx.Upsert("inf_id", []float32{posInf, 0, 1, 0})
	idx.Upsert("ninf_id", []float32{negInf, 0, 0, 1})
	idx.Upsert("zero_id", []float32{0, 0, 0, 0})
	if idx.Len() != 1 || !idx.Has("good") {
		t.Fatalf("expected only valid finite non-zero vector stored, got len=%d", idx.Len())
	}

	// Overwriting an existing valid ID with zero or NaN must remove it instead of storing garbage.
	idx.Upsert("good", []float32{0, 0, 0, 0})
	if idx.Len() != 0 || idx.Has("good") {
		t.Fatalf("expected overwriting valid vector with zero vector to delete entry, got len=%d", idx.Len())
	}

	// RebuildCentering must skip NaN/Inf vectors so mu_doc and remaining vectors stay finite.
	raw := map[string][]float32{
		"a":    {10, 1, 0, 0},
		"b":    {10, 0, 1, 0},
		"bad1": {nan, 1, 0, 0},
		"bad2": {posInf, 0, 1, 0},
	}
	mean := idx.RebuildCentering(raw, 0.8)
	if !isFiniteSlice(mean) || idx.Len() != 2 {
		t.Fatalf("expected finite mean and 2 valid vectors after RebuildCentering, len=%d mean=%v", idx.Len(), mean)
	}
	hits := idx.Search([]float32{0, 1, 0, 0}, 2, nil)
	if len(hits) != 2 || hits[0].ID != "a" || math.IsNaN(float64(hits[0].Score)) {
		t.Fatalf("expected clean search hits after RebuildCentering, got %+v", hits)
	}

	// pushTopK must ignore NaN scores without corrupting the heap.
	hp := pushTopK(nil, Hit{ID: "nan_cand", Score: nan}, 2)
	hp = pushTopK(hp, Hit{ID: "ok1", Score: 0.5}, 2)
	hp = pushTopK(hp, Hit{ID: "nan_cand2", Score: nan}, 2)
	hp = pushTopK(hp, Hit{ID: "ok2", Score: 0.8}, 2)
	if len(hp) != 2 || hp[0].ID != "ok1" || hp[1].ID != "ok2" {
		t.Fatalf("expected pushTopK to ignore NaN candidates, got %+v", hp)
	}
}
