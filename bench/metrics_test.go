package bench

import (
	"math"
	"testing"
	"time"
)

func near(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-6 {
		t.Errorf("%s = %.6f, want %.6f", name, got, want)
	}
}

func TestRankingMetricsByHand(t *testing.T) {
	// Relevant: b (grade 2), d and e (grade 1); c is judged not relevant.
	rel := map[string]int{"b": 2, "c": 0, "d": 1, "e": 1}
	ranked := []string{"a", "b", "c", "d"}

	// DCG@10 = 2/log2(3) + 1/log2(5) = 1.261860 + 0.430677 = 1.692537
	// IDCG@10 = 2/log2(2) + 1/log2(3) + 1/log2(4) = 2 + 0.630930 + 0.5 = 3.130930
	near(t, "nDCG@10", NDCG(ranked, rel, 10), 1.692537/3.130930)
	near(t, "Recall@10", Recall(ranked, rel, 10), 2.0/3)
	near(t, "MRR@10", MRR(ranked, rel, 10), 0.5)

	// At 2 only b counts; the ideal list is cut at 2 too: 2 + 0.630930.
	near(t, "nDCG@2", NDCG(ranked, rel, 2), 1.261860/2.630930)
	near(t, "Recall@2", Recall(ranked, rel, 2), 1.0/3)
	near(t, "MRR@2", MRR(ranked, rel, 2), 0.5)

	near(t, "nDCG@1", NDCG(ranked, rel, 1), 0)
	near(t, "MRR@1", MRR(ranked, rel, 1), 0)
}

func TestRankingMetricsEdges(t *testing.T) {
	rel := map[string]int{"x": 3, "y": 1}
	near(t, "perfect nDCG", NDCG([]string{"x", "y", "z"}, rel, 10), 1)
	// The ideal order puts the higher grade first, so swapping costs.
	// DCG = 1/1 + 3/log2(3) = 2.892789; IDCG = 3 + 1/log2(3) = 3.630930
	near(t, "swapped nDCG", NDCG([]string{"y", "x"}, rel, 10), 2.892789/3.630930)
	near(t, "no judgements", NDCG([]string{"x"}, map[string]int{}, 10), 0)
	near(t, "only zero grades", Recall([]string{"x"}, map[string]int{"x": 0}, 10), 0)
	near(t, "empty ranking", NDCG(nil, rel, 10), 0)
	// A document listed twice counts once.
	near(t, "duplicate recall", Recall([]string{"x", "x"}, rel, 10), 0.5)
	near(t, "duplicate nDCG", NDCG([]string{"x", "x"}, rel, 10), 3/3.630930)
}

func TestPercentile(t *testing.T) {
	v := []float64{1, 2, 3, 4}
	near(t, "p0", Percentile(v, 0), 1)
	near(t, "p50", Percentile(v, 50), 2.5)
	near(t, "p95", Percentile(v, 95), 3.85)
	near(t, "p100", Percentile(v, 100), 4)
	near(t, "one value", Percentile([]float64{7}, 99), 7)
	near(t, "none", Percentile(nil, 50), 0)

	l := Summarize([]time.Duration{4 * time.Millisecond, time.Millisecond, 3 * time.Millisecond, 2 * time.Millisecond})
	if l.Count != 4 || l.P50 != 2.5 || l.Max != 4 || l.Mean != 2.5 {
		t.Errorf("Summarize = %+v", l)
	}
}
