// Command quarry-bench measures Quarry's search in process: it loads a BEIR
// dataset or a synthetic enterprise corpus into a fresh Quarry (Postgres or
// SQLite), runs every labelled query in keyword, vector and
// hybrid modes, checks permissions, measures latency, indexing and resource
// use, and checks the results against bench/gates.json. See bench/README.md.
//
//	quarry-bench run [flags]          measure (the default)
//	quarry-bench compare a.json ...   put result files side by side
//	quarry-bench gen [flags]          write a synthetic corpus in BEIR format
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/bench"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// Exit codes.
const (
	exitOK         = 0
	exitGateFailed = 1
	exitError      = 2
)

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cmd := "run"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		cmd, args = args[0], args[1:]
	}
	var err error
	code := exitOK
	switch cmd {
	case "run":
		code, err = runBench(ctx, args, stdout, stderr)
	case "compare":
		err = compare(args, stdout)
	case "gen":
		err = gen(args, stdout, stderr)
	case "help", "-h", "--help":
		fmt.Fprintln(stdout, "usage: quarry-bench [run|compare|gen] [flags]; see bench/README.md")
		return exitOK
	default:
		err = fmt.Errorf("unknown command %q: expected run, compare or gen", cmd)
	}
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stderr, "quarry-bench:", err)
		}
		return exitError
	}
	return code
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

type runFlags struct {
	dataset, name, split                      string
	passages, seed                            string
	queries, maxDocs                          int
	backend, pgURL, isolate                   string
	sqlitePath                                string
	requireBM25, keep, vacuum                 bool
	embedder                                  string
	hashDims                                  int
	embedURL, embedModel, embedKey            string
	queryDelay                                time.Duration
	fusion                                    string
	alpha                                     float64
	embedConcurrency                          int
	embedCache                                string
	queryPrefix, passagePrefix                string
	contentMode, modes                        string
	k, concurrency, warmup, workers, batch    int
	permQueries, limitQueries, contentCompare int
	superseded                                int
	recencyBoost                              float64
	fetchDelay                                time.Duration
	assistURL, assistModel, assistKey         string
	gates, out, md, label                     string
	quiet                                     bool
}

func parseRun(args []string, stderr io.Writer) (*runFlags, *flag.FlagSet, error) {
	f := &runFlags{}
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&f.dataset, "dataset", "synthetic", `"synthetic", or a BEIR dataset folder (corpus.jsonl, queries.jsonl, qrels/)`)
	fs.StringVar(&f.name, "name", "", "dataset name for gates (default: the folder name, such as scifact)")
	fs.StringVar(&f.split, "split", "test", "BEIR qrels split")
	fs.StringVar(&f.passages, "passages", "10k", "synthetic: passages to generate (10k, 100k, 1m)")
	fs.StringVar(&f.seed, "seed", "1", "synthetic: seed")
	fs.IntVar(&f.queries, "queries", 0, "most labelled queries to run (synthetic default 300; BEIR default all)")
	fs.IntVar(&f.maxDocs, "max-docs", 0, "BEIR: keep judged documents and fill up to this many (0: all)")
	fs.StringVar(&f.backend, "backend", "postgres", "postgres or sqlite")
	fs.StringVar(&f.sqlitePath, "sqlite-path", "", "SQLite database file for -backend sqlite (default: a temporary file)")
	fs.StringVar(&f.pgURL, "pg-url", env("QUARRY_BENCH_DATABASE_URL", ""), "Postgres server url (QUARRY_BENCH_DATABASE_URL)")
	fs.StringVar(&f.isolate, "isolate", "db", "db: run in a new database; schema: a new schema; none: use the url as is")
	fs.BoolVar(&f.requireBM25, "require-bm25", false, "fail when pg_search is not installed instead of using Postgres full-text search")
	fs.BoolVar(&f.keep, "keep", false, "keep the database afterwards")
	fs.BoolVar(&f.vacuum, "vacuum", true, "VACUUM ANALYZE after loading (timed apart from indexing)")
	fs.StringVar(&f.embedder, "embedder", "hash", "hash (offline, word hashing) or openai (any OpenAI-compatible endpoint, such as Text Embeddings Inference)")
	fs.IntVar(&f.hashDims, "hash-dims", 256, "hash embedder dimensions")
	fs.StringVar(&f.embedURL, "embed-url", env("QUARRY_BENCH_EMBED_URL", ""), "embeddings base url; POST {url}/embeddings (QUARRY_BENCH_EMBED_URL)")
	fs.StringVar(&f.embedModel, "embed-model", env("QUARRY_BENCH_EMBED_MODEL", ""), "embedding model name (QUARRY_BENCH_EMBED_MODEL)")
	fs.IntVar(&f.embedConcurrency, "embed-concurrency", embed.DefaultConcurrency, "embedding requests in flight at once, per indexing worker")
	fs.StringVar(&f.fusion, "fusion", "score", "how hybrid search merges its lists: score (min-max scaled scores, as Onyx) or rrf (ranks)")
	fs.Float64Var(&f.alpha, "alpha", search.DefaultAlpha, "vector weight in score fusion, 0 to 1")
	fs.DurationVar(&f.queryDelay, "query-embed-delay", 0, "add this delay to every query embedding, to stand in for a remote model's round trip")
	fs.StringVar(&f.embedKey, "embed-key", "", "embeddings API key (default QUARRY_BENCH_EMBED_KEY)")
	fs.StringVar(&f.embedCache, "embed-cache", "", "folder that keeps model vectors between runs (openai embedder only)")
	fs.StringVar(&f.queryPrefix, "query-prefix", "", `prefix for queries, such as "query: " for E5 models`)
	fs.StringVar(&f.passagePrefix, "passage-prefix", "", `prefix for passages, such as "passage: " for E5 models`)
	fs.StringVar(&f.contentMode, "content-mode", "full", "full or index_only")
	fs.StringVar(&f.modes, "modes", "keyword,vector,hybrid", "search modes to measure: keyword, vector, hybrid, assisted (LLM-assisted hybrid; needs -assist-url and -assist-model)")
	fs.StringVar(&f.assistURL, "assist-url", env("QUARRY_BENCH_ASSIST_URL", ""), "chat model base url for the assisted mode; POST {url}/chat/completions (QUARRY_BENCH_ASSIST_URL)")
	fs.StringVar(&f.assistModel, "assist-model", env("QUARRY_BENCH_ASSIST_MODEL", ""), "chat model for the assisted mode (QUARRY_BENCH_ASSIST_MODEL)")
	fs.StringVar(&f.assistKey, "assist-key", "", "chat model API key (default QUARRY_BENCH_ASSIST_KEY)")
	fs.IntVar(&f.k, "k", 10, "cut-off for nDCG, Recall and MRR")
	fs.IntVar(&f.concurrency, "concurrency", 4, "concurrent searches")
	fs.IntVar(&f.warmup, "warmup", 20, "unmeasured searches per mode before measuring")
	fs.IntVar(&f.workers, "index-workers", 4, "concurrent indexing batches")
	fs.IntVar(&f.batch, "index-batch", 128, "documents per indexing batch")
	fs.IntVar(&f.permQueries, "perm-queries", 100, "synthetic: queries the permission check samples (0 skips it)")
	fs.IntVar(&f.limitQueries, "limit-queries", 100, "queries searched again at limits 1 to 50, to check the order does not depend on the limit (0 skips it)")
	fs.IntVar(&f.superseded, "superseded", 0, "BEIR datasets: add an older copy of this many documents that answer a query, and give all of them dates")
	fs.Float64Var(&f.recencyBoost, "recency-boost", 0, "the recency_boost each search asks for")
	fs.IntVar(&f.contentCompare, "content-compare", 500, "documents for the full vs index_only comparison (0 skips it)")
	fs.DurationVar(&f.fetchDelay, "fetch-delay", 0, "simulated source latency for index-only live reads")
	fs.StringVar(&f.gates, "gates", "bench/gates.json", "gates file; \"\" for none")
	fs.StringVar(&f.out, "out", "", "results JSON file (default quarry-bench-<dataset>-<backend>.json)")
	fs.StringVar(&f.md, "md", "", "also write the markdown report to this file")
	fs.StringVar(&f.label, "label", "", "name for this run in reports")
	fs.BoolVar(&f.quiet, "quiet", false, "no progress lines on stderr")
	if err := fs.Parse(args); err != nil {
		return nil, fs, err
	}
	if fs.NArg() > 0 {
		return nil, fs, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if f.embedKey == "" {
		f.embedKey = os.Getenv("QUARRY_BENCH_EMBED_KEY")
	}
	if f.assistKey == "" {
		f.assistKey = os.Getenv("QUARRY_BENCH_ASSIST_KEY")
	}
	return f, fs, nil
}

// loadDataset builds the dataset a run or gen asks for.
func loadDataset(f *runFlags) (*bench.Dataset, *bench.SynthStats, error) {
	if f.dataset == "synthetic" {
		n, err := bench.ParseCount(f.passages)
		if err != nil {
			return nil, nil, err
		}
		seed, err := bench.ParseCount(f.seed)
		if err != nil {
			return nil, nil, err
		}
		s := bench.Generate(bench.SynthConfig{Seed: uint64(seed), Passages: n, MaxQueries: f.queries})
		ds, st := s.Dataset(), s.Stats()
		if f.name != "" {
			ds.Name = f.name
		}
		return ds, &st, nil
	}
	ds, err := bench.LoadBEIR(f.dataset, bench.BEIROptions{Split: f.split, MaxDocs: f.maxDocs, MaxQueries: f.queries})
	if err != nil {
		return nil, nil, err
	}
	if f.name != "" {
		ds.Name = f.name
	}
	return ds, nil, nil
}

func (f *runFlags) embedderOf() (embed.Embedder, string, error) {
	switch f.embedder {
	case "hash":
		if f.hashDims <= 0 {
			return nil, "", errors.New("-hash-dims must be positive")
		}
		return embed.Hash{Dims: f.hashDims}, "hash", nil
	case "openai":
		if f.embedURL == "" || f.embedModel == "" {
			return nil, "", errors.New("-embedder openai needs -embed-url and -embed-model")
		}
		var e embed.Embedder = &embed.OpenAI{BaseURL: f.embedURL, Name: f.embedModel, APIKey: f.embedKey,
			QueryPrefix: f.queryPrefix, PassagePrefix: f.passagePrefix, Concurrency: f.embedConcurrency}
		if f.embedCache != "" {
			c, err := bench.OpenEmbedCache(e, f.embedCache)
			if err != nil {
				return nil, "", err
			}
			e = c
		}
		return e, "model", nil
	}
	return nil, "", fmt.Errorf("-embedder must be hash or openai, not %q", f.embedder)
}

func parseModes(s string) ([]search.Mode, error) {
	var out []search.Mode
	for _, m := range strings.Split(s, ",") {
		switch mode := search.Mode(strings.TrimSpace(m)); mode {
		case search.Keyword, search.Vector, search.Hybrid, bench.Assisted:
			out = append(out, mode)
		case "":
		default:
			return nil, fmt.Errorf("unknown mode %q: expected keyword, vector, hybrid or assisted", m)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no search modes")
	}
	return out, nil
}

func runBench(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	f, fs, err := parseRun(args, stderr)
	if err != nil {
		return exitError, err
	}
	gatesSet := false
	fs.Visit(func(fl *flag.Flag) { gatesSet = gatesSet || fl.Name == "gates" })
	var gates []bench.Gate
	if f.gates != "" {
		if _, err := os.Stat(f.gates); err == nil || gatesSet {
			if gates, err = bench.LoadGates(f.gates); err != nil {
				return exitError, err
			}
		} else {
			fmt.Fprintf(stderr, "quarry-bench: no %s here; running without gates\n", f.gates)
		}
	}
	emb, kind, err := f.embedderOf()
	if err != nil {
		return exitError, err
	}
	if c, ok := emb.(*bench.CachedEmbedder); ok {
		// Keep what was embedded even when the run fails later.
		defer c.Close()
	}
	if f.queryDelay > 0 {
		emb = slowQuery{emb, f.queryDelay}
	}
	modes, err := parseModes(f.modes)
	if err != nil {
		return exitError, err
	}
	var chat *assist.Client
	if slices.Contains(modes, bench.Assisted) {
		if f.assistURL == "" || f.assistModel == "" {
			return exitError, errors.New("the assisted mode needs -assist-url and -assist-model")
		}
		if u, err := url.Parse(f.assistURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return exitError, fmt.Errorf("-assist-url must be an http or https url, not %q", f.assistURL)
		}
		chat = &assist.Client{BaseURL: f.assistURL, Model: f.assistModel, APIKey: f.assistKey}
	}
	cm := model.ContentMode(f.contentMode)
	if cm != model.Full && cm != model.IndexOnly {
		return exitError, fmt.Errorf("-content-mode must be full or index_only")
	}
	if f.pgURL == "" && f.backend != "sqlite" {
		return exitError, errors.New("set -pg-url or QUARRY_BENCH_DATABASE_URL")
	}
	ds, synth, err := loadDataset(f)
	if err != nil {
		return exitError, err
	}
	if f.superseded > 0 {
		if ds, err = bench.Supersede(ds, f.superseded, time.Now()); err != nil {
			return exitError, err
		}
	}
	fusion, err := search.ParseFusion(f.fusion)
	if err != nil {
		return exitError, err
	}
	if f.alpha <= 0 || f.alpha > 1 {
		return exitError, errors.New("-alpha must be above 0 and at most 1")
	}
	cfg := bench.Config{
		Label: f.label, Dataset: ds, Synth: synth,
		Backend: f.backend, PGURL: f.pgURL, Isolate: f.isolate, SQLitePath: f.sqlitePath, RequireBM25: f.requireBM25, Keep: f.keep,
		Embedder: emb, EmbedderKind: kind, Assist: chat, ContentMode: cm, Modes: modes, K: f.k, Fusion: fusion, Alpha: f.alpha,
		Concurrency: f.concurrency, Warmup: f.warmup, IndexWorkers: f.workers, IndexBatch: f.batch, Vacuum: f.vacuum,
		PermQueries: f.permQueries, LimitQueries: f.limitQueries, RecencyBoost: f.recencyBoost, ContentCompare: f.contentCompare, FetchDelay: f.fetchDelay, Gates: gates,
		Log: slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	}
	if !f.quiet {
		cfg.Progress = stderr
	}
	res, err := bench.Run(ctx, cfg)
	if err != nil {
		return exitError, err
	}
	md := res.Markdown()
	fmt.Fprint(stdout, md)
	out := f.out
	if out == "" {
		out = fmt.Sprintf("quarry-bench-%s-%s.json", ds.Name, f.backend)
	}
	if err := res.WriteJSON(out); err != nil {
		return exitError, err
	}
	fmt.Fprintf(stderr, "quarry-bench: results in %s\n", out)
	if f.md != "" {
		if err := os.WriteFile(f.md, []byte(md), 0o644); err != nil {
			return exitError, err
		}
	}
	if n := bench.Failed(res.Gates); n > 0 {
		fmt.Fprintf(stderr, "quarry-bench: %d gate(s) failed\n", n)
		return exitGateFailed, nil
	}
	return exitOK, nil
}

func compare(files []string, stdout io.Writer) error {
	if len(files) == 0 {
		return errors.New("compare needs result files")
	}
	var runs []*bench.Results
	for _, file := range files {
		r, err := bench.ReadResults(file)
		if err != nil {
			return err
		}
		if r.Label == "" {
			r.Label = strings.TrimSuffix(filepath.Base(file), ".json")
		}
		runs = append(runs, r)
	}
	fmt.Fprint(stdout, bench.CompareMarkdown(runs))
	return nil
}

func gen(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("gen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	f := &runFlags{dataset: "synthetic"}
	fs.StringVar(&f.passages, "passages", "10k", "passages to generate (10k, 100k, 1m)")
	fs.StringVar(&f.seed, "seed", "1", "seed")
	fs.IntVar(&f.queries, "queries", 0, "most labelled queries (default 300)")
	out := fs.String("out", "", "folder to write (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" {
		return errors.New("gen needs -out")
	}
	ds, st, err := loadDataset(f)
	if err != nil {
		return err
	}
	if err := bench.WriteBEIR(ds, *out); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "wrote %s: %d documents (%d passages), %d queries, %d people, %d groups\n",
		*out, st.Docs, st.Passages, st.Queries, st.People, st.Groups)
	return nil
}
