// Command quarry-advise looks at a folder of documents and says which
// storage tier fits: it scans file metadata, estimates size and cost, tests
// search on a sample, and recommends SQLite or Postgres with the reasons.
// Nothing outside a temporary folder is written.
//
//	go run ./cmd/quarry-advise ~/Documents/handbook
//
// Embeddings are the offline hashing embedder unless QUARRY_EMBEDDINGS_URL
// (and _MODEL, _KEY) name a real one; with a real one, the sample test also
// measures indexing speed.
//
// PDFs in the sample are parsed in a child process with memory and time
// limits, as the server does, so a crafted PDF cannot exhaust the machine.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/dholliday3/quarry/advisor"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/parse"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/sqlite"
)

// pdfChildArg runs this program as the child that parses one PDF.
const pdfChildArg = "-extract-pdf-child"

func main() {
	if len(os.Args) == 2 && os.Args[1] == pdfChildArg {
		if err := parse.PDFChild(); err != nil {
			fmt.Fprintln(os.Stderr, "quarry-advise:", err)
			os.Exit(1)
		}
		return
	}
	if err := parse.IsolatePDF(pdfChildArg); err != nil {
		log.Fatal(err)
	}
	sampleN := flag.Int("sample", 300, "documents to index in the sample test (0 skips it)")
	questions := flag.Int("questions", 50, "test questions")
	dims := flag.Int("dims", 768, "embedding size of the model you will use")
	price := flag.Float64("price", 0.02, "embedding price, USD per million tokens")
	growth := flag.Float64("growth", 2, "headroom: plan for this many times today's content")
	indexOnly := flag.Bool("index-only", false, "keep no full documents; fetch them from the source when asked")
	ha := flag.Bool("ha", false, "more than one server must answer")
	full := flag.Bool("full-precision", false, "plan for float32 vectors in memory on SQLite")
	memory := flag.Int64("max-memory-mb", 2048, "memory budget for the SQLite tier")
	asJSON := flag.Bool("json", false, "print the full result as JSON")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: quarry-advise [flags] folder")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	ctx := context.Background()
	dir := advisor.Dir{Root: flag.Arg(0)}

	inv, err := advisor.Take(ctx, dir)
	if err != nil {
		log.Fatal(err)
	}
	a := advisor.DefaultAssumptions()
	a.Dims, a.USDPerMillionTokens, a.IndexOnly, a.FullPrecision = *dims, *price, *indexOnly, *full

	var e embed.Embedder = embed.Hash{Dims: *dims}
	real := false
	if u := os.Getenv("QUARRY_EMBEDDINGS_URL"); u != "" {
		e = &embed.OpenAI{BaseURL: u, Name: os.Getenv("QUARRY_EMBEDDINGS_MODEL"), APIKey: os.Getenv("QUARRY_EMBEDDINGS_KEY")}
		real = true
	}

	// Time a vector search on this machine at a known size, then scale.
	const probe = 50_000
	if took, err := sqlite.MeasureVectorScan(ctx, *dims, probe, sqlite.Options{FullPrecision: *full}); err == nil {
		a.ScanNanosPerFloat = float64(took.Nanoseconds()) / float64(probe**dims)
		a.Measured = append(a.Measured, "scan_ns_per_float")
	}

	var sample *advisor.SampleResult
	if *sampleN > 0 && inv.Items > 0 {
		docs, err := dir.Sample(ctx, *sampleN)
		if err != nil {
			log.Fatal(err)
		}
		sample, err = advisor.Sample(ctx, docs, advisor.SampleOptions{Embedder: e, MaxQuestions: *questions})
		if err != nil {
			log.Fatal(err)
		}
		speed := a.PassagesPerSecond
		a = sample.Calibrate(a, docs)
		if !real {
			// The hashing embedder is far faster than a real model.
			a.PassagesPerSecond = speed
			a.Measured = remove(a.Measured, "passages_per_second")
		}
	}
	l := advisor.DefaultLimits()
	l.Growth, l.NeedsHighAvailability, l.MaxMemory = *growth, *ha, *memory<<20
	adv := advisor.Advise(inv, a, sample, l)
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		enc.Encode(adv)
		return
	}
	report(adv, real)
}

func remove(xs []string, x string) []string {
	out := xs[:0]
	for _, v := range xs {
		if v != x {
			out = append(out, v)
		}
	}
	return out
}

func report(a advisor.Advice, real bool) {
	tier := map[advisor.Tier]string{advisor.SQLite: "SQLite (one file, no server)", advisor.Postgres: "Postgres"}[a.Tier]
	fmt.Printf("Use the %s tier.\n", tier)
	for _, r := range a.Reasons {
		fmt.Printf("  - %s\n", r)
	}
	if len(a.Warnings) > 0 {
		fmt.Println("\nWatch out:")
		for _, w := range a.Warnings {
			fmt.Printf("  - %s\n", w)
		}
	}
	inv, e := a.Inventory, a.Estimate
	fmt.Printf("\nScan: %d readable items, %.1f MB", inv.Items, float64(inv.Bytes)/1e6)
	var kinds []string
	for k := range inv.ByKind {
		kinds = append(kinds, k)
	}
	sort.Slice(kinds, func(i, j int) bool { return inv.ByKind[kinds[i]].Items > inv.ByKind[kinds[j]].Items })
	var parts []string
	for _, k := range kinds[:min(6, len(kinds))] {
		parts = append(parts, fmt.Sprintf("%s %d", k, inv.ByKind[k].Items))
	}
	fmt.Printf(" (%s); %d changed in the last 30 days\n", strings.Join(parts, ", "), inv.Changed30d)
	fmt.Printf("Estimate: %d passages, %.0f MB file, %.0f MB memory, indexing about %s, embedding about %.1fM tokens ($%.2f)\n",
		e.Passages, float64(e.FileBytes)/1e6, float64(e.MemoryBytes)/1e6, e.IndexTime.Round(time.Second), float64(e.EmbedTokens)/1e6, e.EmbedCostUSD)
	if s := a.Sample; s != nil && s.Documents > 0 {
		fmt.Printf("Sample test: %d documents, %d passages, %d questions (%s)\n", s.Documents, s.Passages, s.Modes[search.Hybrid].Questions, s.Questions)
		for _, m := range []search.Mode{search.Hybrid, search.Keyword, search.Vector} {
			r := s.Modes[m]
			fmt.Printf("  %-8s found the right document in the top 10 for %.0f%%, MRR %.2f, p95 %.1f ms\n", m, r.RecallAt10*100, r.MRRAt10, r.P95ms)
		}
		fmt.Printf("  permission leaks: %d of %d checks\n", s.Leaks, s.PermissionChecks)
		if !real {
			fmt.Println("  (offline hashing embedder: vector numbers reflect shared words, not meaning; set QUARRY_EMBEDDINGS_URL to test your model)")
		}
	}
	fmt.Printf("Measured on this machine: %v\n", a.Assumptions.Measured)
}
