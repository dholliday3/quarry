package bench

import (
	"math"
	"sort"
	"time"
)

// The ranking measures follow BEIR (pytrec_eval): graded relevance, a
// judgement > 0 is relevant, documents not judged count as 0, and the ideal
// ranking for nDCG is built from every judgement of the query, retrieved or
// not. ranked is a list of external document ids, best first.

// NDCG is normalised discounted cumulative gain at k with linear gain.
func NDCG(ranked []string, rel map[string]int, k int) float64 {
	var dcg float64
	seen := map[string]bool{}
	for i, d := range ranked[:min(k, len(ranked))] {
		if seen[d] {
			continue // a document counts once
		}
		seen[d] = true
		if g := rel[d]; g > 0 {
			dcg += float64(g) / math.Log2(float64(i+2))
		}
	}
	var grades []int
	for _, g := range rel {
		if g > 0 {
			grades = append(grades, g)
		}
	}
	sort.Sort(sort.Reverse(sort.IntSlice(grades)))
	var idcg float64
	for i, g := range grades[:min(k, len(grades))] {
		idcg += float64(g) / math.Log2(float64(i+2))
	}
	if idcg == 0 {
		return 0
	}
	return dcg / idcg
}

// Recall is the share of relevant documents found in the top k.
func Recall(ranked []string, rel map[string]int, k int) float64 {
	total := 0
	for _, g := range rel {
		if g > 0 {
			total++
		}
	}
	if total == 0 {
		return 0
	}
	found := map[string]bool{}
	for _, d := range ranked[:min(k, len(ranked))] {
		if rel[d] > 0 {
			found[d] = true
		}
	}
	return float64(len(found)) / float64(total)
}

// MRR is the reciprocal rank of the first relevant document in the top k.
func MRR(ranked []string, rel map[string]int, k int) float64 {
	for i, d := range ranked[:min(k, len(ranked))] {
		if rel[d] > 0 {
			return 1 / float64(i+1)
		}
	}
	return 0
}

// Percentile of sorted values with linear interpolation between ranks
// (numpy's default); p in [0, 100].
func Percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	pos := p / 100 * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := min(lo+1, len(sorted)-1)
	return sorted[lo] + (sorted[hi]-sorted[lo])*(pos-float64(lo))
}

// Latency summarises durations in milliseconds.
type Latency struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

// Summarize computes a Latency from durations.
func Summarize(ds []time.Duration) Latency {
	if len(ds) == 0 {
		return Latency{}
	}
	ms := make([]float64, len(ds))
	var sum float64
	for i, d := range ds {
		ms[i] = float64(d) / float64(time.Millisecond)
		sum += ms[i]
	}
	sort.Float64s(ms)
	return Latency{
		Count: len(ms), Mean: round(sum / float64(len(ms))),
		P50: round(Percentile(ms, 50)), P95: round(Percentile(ms, 95)), P99: round(Percentile(ms, 99)),
		Max: round(ms[len(ms)-1]),
	}
}

func round(v float64) float64 { return math.Round(v*1000) / 1000 }

func mean(vs []float64) float64 {
	if len(vs) == 0 {
		return 0
	}
	var s float64
	for _, v := range vs {
		s += v
	}
	return s / float64(len(vs))
}
