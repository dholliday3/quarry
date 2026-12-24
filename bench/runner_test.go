package bench

import (
	"context"
	"testing"
	"time"

	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/internal/testdb"
)

// smallRun benchmarks a small synthetic corpus end to end. It needs
// QUARRY_TEST_DATABASE_URL.
func smallRun(t *testing.T, backend string) *Results {
	t.Helper()
	cfg := Config{
		Backend: backend, PGURL: testdb.URL(t), Isolate: "none",
		Embedder: embed.Hash{Dims: 64}, Concurrency: 2, Warmup: 2, IndexWorkers: 2, IndexBatch: 50,
		PermQueries: 15, ContentCompare: 40, Vacuum: true,
	}
	s := Generate(SynthConfig{Seed: 2, Passages: 1500, MaxQueries: 40})
	st := s.Stats()
	cfg.Dataset, cfg.Synth = s.Dataset(), &st
	gates, err := LoadGates("gates.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Gates = gates
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res.Index.Passages != cfg.Dataset.PlannedPassages || res.Index.Docs != cfg.Dataset.N {
		t.Fatalf("indexed %d docs, %d passages; dataset has %d, %d", res.Index.Docs, res.Index.Passages, cfg.Dataset.N, cfg.Dataset.PlannedPassages)
	}
	if len(res.Modes) != 3 {
		t.Fatalf("modes = %+v", res.Modes)
	}
	for _, m := range res.Modes {
		if m.Errors > 0 || m.Latency.Count != 40 {
			t.Fatalf("%s: %+v", m.Mode, m)
		}
	}
	if kw := res.Modes[0]; kw.Mode != "keyword" || kw.NDCG < 0.5 {
		t.Fatalf("keyword search ranks poorly on an easy corpus: %+v", kw)
	}
	p := res.Permissions
	if p == nil || p.Searches == 0 || p.ResultsChecked == 0 || p.Leaks != 0 {
		t.Fatalf("permissions: %+v", p)
	}
	c := res.Content
	if c == nil || c.Full.FetchErrors != 0 || c.IndexOnly.FetchErrors != 0 || c.IndexOnly.DocBytes >= c.Full.DocBytes {
		t.Fatalf("content modes: %+v", c)
	}
	if Failed(res.Gates) != 0 {
		t.Fatalf("gates failed:\n%s", res.Markdown())
	}
	return res
}

func TestRunPostgres(t *testing.T) {
	res := smallRun(t, "postgres")
	if res.Resources.Postgres == nil || res.Resources.Postgres.Total == 0 {
		t.Fatalf("no Postgres sizes: %+v", res.Resources)
	}
}

func TestRunBEIRFixture(t *testing.T) {
	ds, err := LoadBEIR(tiny, BEIROptions{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(context.Background(), Config{Dataset: ds, PGURL: testdb.URL(t), Isolate: "none",
		Embedder: embed.Hash{Dims: 64}, Concurrency: 2, ContentCompare: 6})
	if err != nil {
		t.Fatal(err)
	}
	if res.Permissions != nil {
		t.Fatal("a public dataset was permission-checked")
	}
	// Each query shares words with its answer, so keyword search finds it.
	if kw := res.Modes[0]; kw.Mode != "keyword" || kw.Recall < 0.6 {
		t.Fatalf("keyword: %+v", kw)
	}
}

func TestSupersededCopies(t *testing.T) {
	plain, err := LoadBEIR(tiny, BEIROptions{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	ds, err := Supersede(plain, 3, now)
	if err != nil {
		t.Fatal(err)
	}
	if ds.N != plain.N+3 || len(ds.superseded) != 3 {
		t.Fatalf("%d documents and %d pairs, want %d and 3", ds.N, len(ds.superseded), plain.N+3)
	}
	for i := range ds.N {
		d := ds.Doc(i)
		if at, ok := ds.Lookup(d.ID); !ok || at != i || ds.ID(i) != d.ID || d.UpdatedAt == 0 || d.UpdatedAt > now.Unix() {
			t.Errorf("document %d: %+v found at %d %v", i, d, at, ok)
		}
	}
	for _, p := range ds.superseded {
		cur, _ := ds.Lookup(p.current)
		old, _ := ds.Lookup(p.old)
		if a, b := ds.Doc(cur), ds.Doc(old); a.UpdatedAt <= b.UpdatedAt || a.Title != b.Title {
			t.Errorf("%s from %d has a copy from %d", a.ID, a.UpdatedAt, b.UpdatedAt)
		}
	}
	res, err := Run(context.Background(), Config{Dataset: ds, Backend: "sqlite", Embedder: embed.Hash{Dims: 64}, Concurrency: 2, LimitQueries: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range res.Modes {
		if m.Superseded == nil || m.Superseded.Pairs != 3 || m.OffTopic == nil || m.OffTopic.Queries != len(offTopic) || m.Limits == nil || m.Limits.TopChanged != 0 {
			t.Errorf("%s: %+v %+v %+v", m.Mode, m.Superseded, m.OffTopic, m.Limits)
		}
	}
}
