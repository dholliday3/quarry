package bench

import (
	"reflect"
	"testing"
)

const tiny = "testdata/beir-tiny"

func TestLoadBEIR(t *testing.T) {
	ds, err := LoadBEIR(tiny, BEIROptions{})
	if err != nil {
		t.Fatal(err)
	}
	if ds.Name != "beir-tiny" || ds.Kind != "beir" || ds.N != 6 || ds.Truth != nil || ds.Reader != BEIRReader {
		t.Fatalf("dataset = %+v", ds)
	}
	// Queries 3 (only zero grades), 4 (judged document missing) and 5 (no
	// judgements) are dropped; ids sort as numbers.
	var ids []string
	for _, q := range ds.Queries {
		ids = append(ids, q.ID)
	}
	if !reflect.DeepEqual(ids, []string{"1", "2", "10"}) {
		t.Fatalf("queries = %v", ids)
	}
	want := map[string]map[string]int{
		"1":  {"12": 2, "13": 1},
		"2":  {"10": 2}, // the 0 judgement of 11 is dropped
		"10": {"14": 1},
	}
	if !reflect.DeepEqual(ds.Qrels, want) {
		t.Fatalf("qrels = %v", ds.Qrels)
	}
	if ds.Queries[0].Text != "how do octopuses and cuttlefish hide" {
		t.Fatalf("query text = %q", ds.Queries[0].Text)
	}
	d := ds.Doc(2)
	if d.ID != "12" || d.Title != "Octopus camouflage" || !reflect.DeepEqual(d.ACL, []string{"public"}) {
		t.Fatalf("doc = %+v", d)
	}
	if i, ok := ds.Lookup("15"); !ok || i != 5 || ds.ID(5) != "15" {
		t.Fatalf("lookup 15 = %d %v", i, ok)
	}
	if _, ok := ds.Lookup("99"); ok {
		t.Fatal("found a document that is not in the corpus")
	}
}

func TestLoadBEIRTrimmed(t *testing.T) {
	ds, err := LoadBEIR(tiny, BEIROptions{MaxDocs: 4, MaxQueries: 2})
	if err != nil {
		t.Fatal(err)
	}
	// The four judged documents (10, 12, 13, 14) stay; 11 and 15 go.
	if ds.N != 4 {
		t.Fatalf("N = %d", ds.N)
	}
	for _, id := range []string{"10", "12", "13", "14"} {
		if _, ok := ds.Lookup(id); !ok {
			t.Errorf("judged document %s was dropped", id)
		}
	}
	if len(ds.Queries) != 2 || ds.Queries[0].ID != "1" || ds.Queries[1].ID != "2" || len(ds.Qrels) != 2 {
		t.Fatalf("queries = %v, qrels = %v", ds.Queries, ds.Qrels)
	}
}

func TestLoadBEIRSplit(t *testing.T) {
	ds, err := LoadBEIR(tiny, BEIROptions{Split: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	if len(ds.Queries) != 1 || !reflect.DeepEqual(ds.Qrels["1"], map[string]int{"13": 1}) {
		t.Fatalf("dev split: %v %v", ds.Queries, ds.Qrels)
	}
	if _, err := LoadBEIR(tiny, BEIROptions{Split: "train"}); err == nil {
		t.Fatal("a missing split loaded")
	}
	if _, err := LoadBEIR("testdata/nowhere", BEIROptions{}); err == nil {
		t.Fatal("a missing folder loaded")
	}
}

func TestWriteBEIRRoundTrip(t *testing.T) {
	s := Generate(SynthConfig{Seed: 3, Passages: 800, MaxQueries: 20})
	ds := s.Dataset()
	dir := t.TempDir()
	if err := WriteBEIR(ds, dir); err != nil {
		t.Fatal(err)
	}
	back, err := LoadBEIR(dir, BEIROptions{})
	if err != nil {
		t.Fatal(err)
	}
	if back.N != ds.N || len(back.Queries) != len(ds.Queries) || !reflect.DeepEqual(back.Qrels, ds.Qrels) {
		t.Fatalf("round trip: %d docs, %d queries; want %d, %d", back.N, len(back.Queries), ds.N, len(ds.Queries))
	}
	if got, want := back.Doc(7), ds.Doc(7); got.Text != want.Text || got.Title != want.Title {
		t.Fatalf("doc 7 differs after the round trip")
	}
}
