package search

import (
	"math"
	"testing"
)

func TestFuseScores(t *testing.T) {
	kw := []Hit{{PassageID: 1, Score: 12}, {PassageID: 2, Score: 11.9}, {PassageID: 3, Score: 2}}
	vec := []Hit{{PassageID: 3, Score: 0.9}, {PassageID: 4, Score: 0.5}, {PassageID: 2, Score: 0.1}}
	got := FuseScores(kw, vec, 0.5)
	// Scaled: kw 1:1, 2:0.99, 3:0; vec 3:1, 4:0.5, 2:0. Fused: 1:0.5, 2:0.495, 3:0.5, 4:0.25.
	want := []int64{1, 3, 2, 4}
	for i, id := range want {
		if got[i].PassageID != id {
			t.Fatalf("order %v, want %v", ids(got), want)
		}
	}
	// Rank fusion would put 2 and 3 (found by both lists) first.
	if r := Fuse(kw, vec); r[0].PassageID != 2 && r[0].PassageID != 3 {
		t.Errorf("rank fusion: %v", ids(r))
	}
	// A list of equal scores counts fully; alpha weighs the lists.
	flat := FuseScores([]Hit{{PassageID: 5, Score: 3}, {PassageID: 6, Score: 3}}, nil, 0.5)
	if flat[0].Score != 0.5 || flat[1].Score != 0.5 {
		t.Errorf("equal scores: %+v", flat)
	}
	nan := FuseScores(kw, []Hit{{PassageID: 9, Score: math.NaN()}, {PassageID: 4, Score: 0.5}}, 0.5)
	for _, h := range nan {
		if math.IsNaN(h.Score) || h.PassageID == 9 {
			t.Fatalf("a NaN score leaked through: %+v", nan)
		}
	}
	if v := FuseScores(kw, vec, 1); v[0].PassageID != 3 {
		t.Errorf("vector only: %v", ids(v))
	}
	q := Query{Limit: 2}
	if c := Combine(q, kw, vec); len(c) != 2 || c[0].PassageID != 1 {
		t.Errorf("combine: %v", ids(c))
	}
	q.Fusion = FuseRank
	if c := Combine(q, kw, vec); len(c) != 2 || (c[0].PassageID != 2 && c[0].PassageID != 3) {
		t.Errorf("combine by rank: %v", ids(c))
	}
	for _, s := range []string{"", "score", "RRF", "rank"} {
		if _, err := ParseFusion(s); err != nil {
			t.Errorf("%q: %v", s, err)
		}
	}
	if _, err := ParseFusion("borda"); err == nil {
		t.Error("accepted borda")
	}
}

func ids(hs []Hit) []int64 {
	out := make([]int64, len(hs))
	for i, h := range hs {
		out[i] = h.PassageID
	}
	return out
}
