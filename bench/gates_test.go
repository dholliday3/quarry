package bench

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestShippedGatesParse(t *testing.T) {
	gates, err := LoadGates("gates.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(gates) < 5 {
		t.Fatalf("only %d gates", len(gates))
	}
	// Against a run that meets every target, nothing fails.
	info := RunInfo{Dataset: "scifact", Passages: 100000, Embedder: "model", Backend: "postgres"}
	m := map[string]float64{"keyword.ndcg@10": 0.70, "hybrid.ndcg@10": 0.75, "hybrid.p95_ms": 40,
		"keyword.p95_ms": 30, "permissions.leaks": 0, "hybrid.errors": 0}
	for _, r := range Evaluate(gates, info, m) {
		if r.Status == "fail" {
			t.Errorf("gate %q failed: %+v", r.Name, r)
		}
	}
}

func TestEvaluate(t *testing.T) {
	gates := []Gate{
		{Name: "bm25", Metric: "keyword.ndcg@10", Op: ">=", Value: 0.655, When: When{Dataset: "scifact"}},
		{Name: "hybrid gain", Metric: "hybrid.ndcg@10", Op: ">=", Ref: "keyword.ndcg@10", Value: 0.02, When: When{Embedder: "model"}},
		{Name: "p95", Metric: "hybrid.p95_ms", Op: "<=", Value: 150, When: When{MinPassages: 100000}},
		{Name: "leaks", Metric: "permissions.leaks", Op: "<=", Value: 0},
		{Name: "synthetic only", Metric: "keyword.ndcg@10", Op: ">=", Value: 0.9, When: When{Dataset: "synthetic-*", Backend: "typesense"}},
	}
	m := map[string]float64{"keyword.ndcg@10": 0.660, "hybrid.ndcg@10": 0.675, "hybrid.p95_ms": 151}
	got := Evaluate(gates, RunInfo{Dataset: "scifact", Passages: 120000, Embedder: "model", Backend: "postgres"}, m)
	want := []string{"pass", "fail", "fail", "skip", "skip"}
	for i, r := range got {
		if r.Status != want[i] {
			t.Errorf("%s: %s (%s), want %s", r.Name, r.Status, r.Reason, want[i])
		}
	}
	if got[1].Threshold != 0.68 || got[1].Actual != 0.675 {
		t.Errorf("relative gate: %+v", got[1])
	}
	if !strings.Contains(got[3].Reason, "not measured") {
		t.Errorf("leaks skip reason: %q", got[3].Reason)
	}
	if Failed(got) != 2 {
		t.Errorf("Failed = %d", Failed(got))
	}

	// The same gates on a small synthetic run with the hash embedder.
	got = Evaluate(gates, RunInfo{Dataset: "synthetic-10k", Passages: 10000, Embedder: "hash", Backend: "typesense"},
		map[string]float64{"keyword.ndcg@10": 0.95, "permissions.leaks": 1})
	want = []string{"skip", "skip", "skip", "fail", "pass"}
	for i, r := range got {
		if r.Status != want[i] {
			t.Errorf("small run %s: %s (%s), want %s", r.Name, r.Status, r.Reason, want[i])
		}
	}
}

func TestLoadGatesRejectsMistakes(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"typo.json":   `{"gates": [{"name": "x", "metric": "a", "op": ">=", "valeu": 1}]}`,
		"op.json":     `{"gates": [{"name": "x", "metric": "a", "op": ">", "value": 1}]}`,
		"metric.json": `{"gates": [{"name": "x", "op": "<=", "value": 1}]}`,
		"glob.json":   `{"gates": [{"name": "x", "metric": "a", "op": "<=", "when": {"dataset": "["}}]}`,
	} {
		file := filepath.Join(dir, name)
		os.WriteFile(file, []byte(body), 0o644)
		if _, err := LoadGates(file); err == nil {
			t.Errorf("%s loaded", name)
		}
	}
}

func TestResultsReport(t *testing.T) {
	r := &Results{
		Dataset: DatasetInfo{Name: "synthetic-10k", Kind: "synthetic", Queries: 3},
		Setup:   Setup{Backend: "postgres", Embedder: "hash", K: 10},
		Index:   IndexResult{Docs: 5, Passages: 9, DocsPerSec: 100},
		Modes: []ModeResult{{Mode: "keyword", NDCG: 0.8, Latency: Latency{P95: 12}},
			{Mode: "hybrid", NDCG: 0.7, Latency: Latency{P95: 20}}},
		Permissions: &PermResult{Leaks: 0, ResultsChecked: 30, VisibleRecall: 0.5},
	}
	m := r.Metrics()
	if m["keyword.ndcg@10"] != 0.8 || m["hybrid.p95_ms"] != 20 || m["permissions.leaks"] != 0 || m["index.passages"] != 9 {
		t.Fatalf("metrics = %v", m)
	}
	r.Gates = Evaluate([]Gate{{Name: "leaks", Metric: "permissions.leaks", Op: "<=", Value: 0}}, r.Info(), m)
	md := r.Markdown()
	for _, want := range []string{"| keyword | 0.800 |", "| Leaks | 0 |", "| leaks | permissions.leaks | 0.000 | <= 0.000 | PASS |"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown lacks %q:\n%s", want, md)
		}
	}
	file := filepath.Join(t.TempDir(), "r.json")
	if err := r.WriteJSON(file); err != nil {
		t.Fatal(err)
	}
	back, err := ReadResults(file)
	if err != nil {
		t.Fatal(err)
	}
	cmp := CompareMarkdown([]*Results{back, r})
	if !strings.Contains(cmp, "| keyword nDCG@10 | 0.800 | 0.800 |") {
		t.Errorf("comparison:\n%s", cmp)
	}
}
