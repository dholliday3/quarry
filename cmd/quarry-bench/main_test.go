package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/bench"
	"github.com/dholliday3/quarry/internal/testdb"
)

func TestGenWritesALoadableDataset(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "synth")
	var out, errs bytes.Buffer
	if code := run(context.Background(), []string{"gen", "-passages", "1k", "-seed", "4", "-queries", "12", "-out", dir}, &out, &errs); code != exitOK {
		t.Fatalf("exit %d: %s", code, errs.String())
	}
	ds, err := bench.LoadBEIR(dir, bench.BEIROptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ds.Queries) != 12 || ds.N == 0 || !strings.Contains(out.String(), "12 queries") {
		t.Fatalf("%d queries, %d docs; output %q", len(ds.Queries), ds.N, out.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "groups.jsonl")); err != nil {
		t.Fatal(err)
	}
}

func TestBadInvocations(t *testing.T) {
	t.Setenv("QUARRY_BENCH_ASSIST_URL", "")
	t.Setenv("QUARRY_BENCH_ASSIST_MODEL", "")
	for _, args := range [][]string{
		{"frobnicate"},
		{"run", "-backend", "elastic", "-pg-url", "postgres://x"},
		{"run", "-embedder", "openai", "-pg-url", "postgres://x"},
		{"run", "-modes", "fuzzy", "-pg-url", "postgres://x"},
		{"run", "-modes", "hybrid,assisted", "-pg-url", "postgres://x"},
		{"run", "-modes", "assisted", "-assist-url", "ftp://x", "-assist-model", "m", "-pg-url", "postgres://x"},
		{"run", "-modes", "assisted", "-assist-url", "http://x", "-assist-model", "m", "-k", "25", "-pg-url", "postgres://x"},
		{"run", "-content-mode", "partial", "-pg-url", "postgres://x"},
		{"run", "-pg-url", ""},
		{"run", "-gates", "no/such/gates.json", "-pg-url", "postgres://x"},
		{"run", "-dataset", "no/such/folder", "-pg-url", "postgres://x"},
		{"compare"},
		{"gen"},
	} {
		var out, errs bytes.Buffer
		if code := run(context.Background(), args, &out, &errs); code != exitError {
			t.Errorf("%v: exit %d, want %d (%s)", args, code, exitError, errs.String())
		}
	}
}

// TestRunAndCompare runs the command on the BEIR fixture; it needs
// QUARRY_TEST_DATABASE_URL.
func TestRunAndCompare(t *testing.T) {
	url := testdb.URL(t)
	dir := t.TempDir()
	res := filepath.Join(dir, "tiny.json")
	gates := filepath.Join(dir, "gates.json")
	// A gate this fixture cannot meet makes the run exit 1.
	os.WriteFile(gates, []byte(`{"gates": [{"name": "impossible", "metric": "keyword.ndcg@10", "op": ">=", "value": 1.1}]}`), 0o644)
	var out, errs bytes.Buffer
	code := run(context.Background(), []string{"run", "-dataset", "../../bench/testdata/beir-tiny", "-pg-url", url,
		"-isolate", "none", "-hash-dims", "32", "-content-compare", "0", "-quiet", "-gates", gates, "-out", res}, &out, &errs)
	if code != exitGateFailed {
		t.Fatalf("exit %d, want %d: %s", code, exitGateFailed, errs.String())
	}
	if !strings.Contains(out.String(), "| keyword |") || !strings.Contains(out.String(), "FAIL") {
		t.Fatalf("report:\n%s", out.String())
	}
	out.Reset()
	if code := run(context.Background(), []string{"compare", res, res}, &out, &errs); code != exitOK {
		t.Fatalf("compare exit %d: %s", code, errs.String())
	}
	if !strings.Contains(out.String(), "| Dataset | beir-tiny | beir-tiny |") {
		t.Fatalf("compare:\n%s", out.String())
	}
}
