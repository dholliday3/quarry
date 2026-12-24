package bench

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	pgsearch "github.com/dholliday3/quarry/search/postgres"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
)

// Tenant is the tenant every run writes to.
const Tenant = "bench"

// Config is one benchmark run.
type Config struct {
	Label   string
	Dataset *Dataset
	// Synth, when the dataset is synthetic, describes it in the results.
	Synth *SynthStats

	// Backend is "postgres" (store and search in Postgres) or "sqlite" (one
	// file, in process; see docs/sqlite-tier.md).
	Backend string
	// SQLitePath is the database file for the sqlite backend; empty means a
	// new temporary file, removed afterwards unless Keep.
	SQLitePath string
	// PGURL is the Postgres server. Isolate is "db" (a new database, the
	// default), "schema" (a new schema) or "none" (use PGURL as it is).
	PGURL       string
	Isolate     string
	RequireBM25 bool
	// Keep leaves the database in place.
	Keep bool

	Embedder embed.Embedder
	// Assist is the model for the Assisted mode, which runs LLM-assisted
	// hybrid search (engine.AssistedSearch). It costs model calls, so
	// Assisted searches get no warm-up and stay out of the permission check.
	Assist *assist.Client
	// Fusion and Alpha set the engine's hybrid merging (search.Query).
	Fusion search.Fusion
	Alpha  float64
	// EmbedderKind is "hash" or "model", for gates.
	EmbedderKind string

	ContentMode model.ContentMode
	Modes       []search.Mode
	// K is the cut-off for nDCG, Recall and MRR (10).
	K int

	Concurrency  int
	Warmup       int
	IndexWorkers int
	IndexBatch   int
	// Vacuum runs VACUUM ANALYZE on the tables after loading, as autovacuum
	// would before long; its time is reported apart from indexing.
	Vacuum bool

	// PermQueries is how many queries the permission check samples.
	PermQueries int
	// LimitQueries is how many queries are searched again at several limits,
	// to check that asking for more only adds results; 0 skips it.
	LimitQueries int
	// RecencyBoost is the recency_boost each search asks for.
	RecencyBoost float64
	// ContentCompare is how many documents the content-mode comparison
	// loads into a full and an index-only source; 0 skips it.
	ContentCompare int
	// FetchDelay simulates a source's latency for index-only live reads.
	FetchDelay time.Duration

	Gates []Gate
	// Progress receives progress lines; nil is quiet.
	Progress io.Writer
	Log      *slog.Logger
}

func (c *Config) defaults() error {
	if c.Dataset == nil {
		return errors.New("no dataset")
	}
	if c.Backend == "" {
		c.Backend = "postgres"
	}
	if c.Backend != "postgres" && c.Backend != "sqlite" {
		return fmt.Errorf("backend must be postgres or sqlite, not %q", c.Backend)
	}
	if c.PGURL == "" && c.Backend != "sqlite" {
		return errors.New("no Postgres url")
	}
	if c.Isolate == "" {
		c.Isolate = "db"
	}
	if c.Embedder == nil {
		c.Embedder = embed.Hash{Dims: 256}
	}
	if c.EmbedderKind == "" {
		c.EmbedderKind = "hash"
		if _, ok := c.Embedder.(embed.Hash); !ok {
			c.EmbedderKind = "model"
		}
	}
	if c.ContentMode == "" {
		c.ContentMode = model.Full
	}
	if len(c.Modes) == 0 {
		c.Modes = []search.Mode{search.Keyword, search.Vector, search.Hybrid}
	}
	for _, m := range c.Modes {
		if m == Assisted && c.Assist == nil {
			return errors.New("the assisted mode needs a model (Config.Assist)")
		}
		if m == Assisted && c.K > assistMaxK {
			return fmt.Errorf("the assisted mode returns at most %d results, so k may be at most %d", assistMaxK, assistMaxK)
		}
	}
	if c.K <= 0 {
		c.K = 10
	}
	if c.K > engine.MaxLimit {
		return fmt.Errorf("k may be at most %d", engine.MaxLimit)
	}
	c.Concurrency = max(1, c.Concurrency)
	c.IndexWorkers = max(1, c.IndexWorkers)
	if c.IndexBatch <= 0 {
		c.IndexBatch = 128
	}
	if c.Log == nil {
		c.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return nil
}

type runner struct {
	cfg  Config
	ds   *Dataset
	eng  *engine.Engine
	st   store.Backend
	pg   *store.Store // nil on SQLite
	lite *sqlite.DB   // nil on Postgres
	src  model.Source
	ids  map[string]string // Quarry document id -> external id
	res  *Results
}

func (r *runner) progress(format string, args ...any) {
	if r.cfg.Progress != nil {
		fmt.Fprintf(r.cfg.Progress, "[%s] %s\n", time.Now().Format("15:04:05"), fmt.Sprintf(format, args...))
	}
}

func randomSuffix() string {
	b := make([]byte, 4)
	rand.Read(b)
	return fmt.Sprintf("%d_%s", time.Now().Unix(), hex.EncodeToString(b))
}

// isolate prepares a fresh database or schema and returns its url and a
// function that removes it.
func isolate(ctx context.Context, base, how string, keep bool) (string, func(), error) {
	noop := func() {}
	if how == "none" {
		return base, noop, nil
	}
	name := "bench_" + randomSuffix()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		return "", noop, fmt.Errorf("connect to Postgres: %w", err)
	}
	defer conn.Close(ctx)
	if how == "db" {
		_, err := conn.Exec(ctx, "CREATE DATABASE "+name)
		var pe *pgconn.PgError
		if errors.As(err, &pe) && pe.Code == "42501" {
			how = "schema" // not allowed to create databases
		} else if err != nil {
			return "", noop, fmt.Errorf("create database: %w", err)
		} else {
			u, err := url.Parse(base)
			if err != nil {
				return "", noop, err
			}
			u.Path = "/" + name
			drop := func() {
				if keep {
					return
				}
				c, err := pgx.Connect(context.Background(), base)
				if err != nil {
					return
				}
				defer c.Close(context.Background())
				if _, err := c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
					c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name)
				}
			}
			return u.String(), drop, nil
		}
	}
	if how != "schema" {
		return "", noop, fmt.Errorf("isolate must be db, schema or none, not %q", how)
	}
	// Extensions live in public, as the store's migration expects.
	if _, err := conn.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS vector SCHEMA public`); err != nil {
		return "", noop, err
	}
	var pgSearch bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_search')`).Scan(&pgSearch); err != nil {
		return "", noop, err
	}
	if pgSearch {
		if _, err := conn.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_search`); err != nil {
			return "", noop, err
		}
	}
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		return "", noop, err
	}
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	drop := func() {
		if keep {
			return
		}
		if c, err := pgx.Connect(context.Background(), base); err == nil {
			c.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE")
			c.Close(context.Background())
		}
	}
	return base + sep + "options=-c%20search_path%3D" + name + "%2Cpublic", drop, nil
}

// Run loads the dataset into a fresh Quarry and measures it.
func Run(ctx context.Context, cfg Config) (*Results, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	r := &runner{cfg: cfg, ds: cfg.Dataset}
	host, _ := os.Hostname()
	r.res = &Results{
		Label: cfg.Label, StartedAt: time.Now().UTC(),
		Dataset: DatasetInfo{Name: r.ds.Name, Kind: r.ds.Kind, Docs: r.ds.N, Queries: len(r.ds.Queries), Synth: cfg.Synth},
		Setup: Setup{Backend: cfg.Backend, Embedder: cfg.EmbedderKind, EmbedModel: cfg.Embedder.Model(), Fusion: string(cfg.Fusion), Alpha: cfg.Alpha,
			ContentMode: string(cfg.ContentMode), Concurrency: cfg.Concurrency, Warmup: cfg.Warmup,
			IndexWorkers: cfg.IndexWorkers, K: cfg.K, GoVersion: runtime.Version(), CPUs: runtime.NumCPU(), Host: host},
	}
	if cfg.Assist != nil && slices.Contains(cfg.Modes, Assisted) {
		r.res.Setup.AssistModel = cfg.Assist.Model
	}
	inner := cfg.Embedder
	for {
		u, ok := inner.(interface{ Unwrap() embed.Embedder })
		if !ok {
			break
		}
		inner = u.Unwrap()
	}
	if h, ok := inner.(embed.Hash); ok {
		r.res.Setup.Dims = h.Dims
	}

	if cfg.Backend == "sqlite" {
		cleanup, err := r.openSQLite(ctx)
		if err != nil {
			return nil, err
		}
		defer cleanup()
	} else {
		dbURL, cleanup, err := isolate(ctx, cfg.PGURL, cfg.Isolate, cfg.Keep)
		if err != nil {
			return nil, err
		}
		defer cleanup()
		if err := r.open(ctx, dbURL); err != nil {
			return nil, err
		}
	}
	defer r.close()

	if err := r.index(ctx); err != nil {
		return nil, fmt.Errorf("indexing: %w", err)
	}
	r.resources(ctx)
	if cfg.EmbedderKind == "model" {
		r.eng.Calibrate = true
		if err := r.eng.MeasureUnrelated(ctx); err != nil {
			return nil, fmt.Errorf("measuring the embedding model: %w", err)
		}
	}
	for _, mode := range cfg.Modes {
		mr, err := r.measure(ctx, mode)
		if err != nil {
			return nil, fmt.Errorf("%s searches: %w", mode, err)
		}
		r.res.Modes = append(r.res.Modes, mr)
	}
	if r.ds.Truth != nil && cfg.PermQueries > 0 {
		r.res.Permissions = r.permissions(ctx)
	}
	if cfg.ContentCompare > 0 {
		c, err := r.contentModes(ctx)
		if err != nil {
			return nil, fmt.Errorf("content-mode comparison: %w", err)
		}
		r.res.Content = c
	}
	rss, peak, heap := processMemory()
	r.res.Resources.BenchRSS, r.res.Resources.BenchPeakRSS, r.res.Resources.GoHeap = rss, peak, heap
	if len(cfg.Gates) > 0 {
		r.res.Gates = Evaluate(cfg.Gates, r.res.Info(), r.res.Metrics())
	}
	return r.res, nil
}

func (r *runner) open(ctx context.Context, dbURL string) error {
	cfg := r.cfg
	st, err := store.Open(ctx, dbURL, int32(cfg.Concurrency+cfg.IndexWorkers+4))
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	r.st, r.pg = st, st
	if err := st.EnsureTenant(ctx, Tenant, "Bench"); err != nil {
		return err
	}
	index, err := pgsearch.Open(ctx, st.Pool, cfg.RequireBM25)
	if err != nil {
		return fmt.Errorf("postgres search: %w", err)
	}
	r.res.Setup.Index = index.Name()
	r.eng = &engine.Engine{Store: st, Index: index, Embedder: cfg.Embedder, Log: cfg.Log, LiveFetch: r.liveFetch, Fusion: cfg.Fusion, HybridAlpha: cfg.Alpha}
	r.useAssist()
	r.src, err = st.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "push", Name: "bench", ContentMode: cfg.ContentMode})
	return err
}

// openSQLite opens the sqlite backend: one file that is both the store and
// the search index. It returns a function that removes a temporary file.
func (r *runner) openSQLite(ctx context.Context) (func(), error) {
	cfg := r.cfg
	path, cleanup := cfg.SQLitePath, func() {}
	if path == "" {
		dir, err := os.MkdirTemp("", "quarry-bench-sqlite-")
		if err != nil {
			return cleanup, err
		}
		path = filepath.Join(dir, "quarry.db")
		cleanup = func() {
			if cfg.Keep {
				r.progress("kept the SQLite file at %s", path)
				return
			}
			os.RemoveAll(dir)
		}
	}
	db, err := sqlite.Open(ctx, path, sqlite.Options{ReadConns: cfg.Concurrency + 2})
	if err != nil {
		return cleanup, fmt.Errorf("open sqlite: %w", err)
	}
	r.st, r.lite = db, db
	if err := db.EnsureTenant(ctx, Tenant, "Bench"); err != nil {
		return cleanup, err
	}
	r.res.Setup.Index = db.Name()
	r.eng = &engine.Engine{Store: db, Index: db, Embedder: cfg.Embedder, Log: cfg.Log, LiveFetch: r.liveFetch, Fusion: cfg.Fusion, HybridAlpha: cfg.Alpha}
	r.useAssist()
	r.src, err = db.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "push", Name: "bench", ContentMode: cfg.ContentMode})
	return cleanup, err
}

// useAssist gives the engine the assisted mode's model, with as many
// assisted searches at once as the run has concurrent searches.
func (r *runner) useAssist() {
	if r.cfg.Assist != nil {
		r.eng.Assist = r.cfg.Assist
		r.eng.LimitAssist(r.cfg.Concurrency)
	}
}

func (r *runner) close() {
	if r.pg != nil {
		r.pg.Close()
	}
	if r.lite != nil {
		r.lite.Close()
	}
}

// liveFetch serves index-only reads from the dataset, as a source would.
func (r *runner) liveFetch(_ context.Context, _ model.Source) (connector.Fetcher, error) {
	return fetcher{ds: r.ds, delay: r.cfg.FetchDelay}, nil
}

type fetcher struct {
	ds    *Dataset
	delay time.Duration
}

func (f fetcher) Fetch(ctx context.Context, externalID string) (connector.Document, error) {
	i, ok := f.ds.Lookup(externalID)
	if !ok {
		return connector.Document{}, connector.ErrGone
	}
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return connector.Document{}, ctx.Err()
		}
	}
	d := f.ds.Doc(i)
	return connector.Document{ExternalID: d.ID, Title: d.Title, Text: d.Text, ACL: d.ACL}, nil
}

func upsert(d Doc) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: d.ID, Title: d.Title, Text: d.Text, ACL: d.ACL, UpdatedAt: d.UpdatedAt}}
}

// load applies documents [0, n) to a source with the configured workers.
func (r *runner) load(ctx context.Context, sourceID string, n int, report bool) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan [2]int)
	var done atomic.Int64
	var firstErr error
	var once sync.Once
	var wg sync.WaitGroup
	for range r.cfg.IndexWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				evs := make([]connector.Event, 0, j[1]-j[0])
				for i := j[0]; i < j[1]; i++ {
					evs = append(evs, upsert(r.ds.Doc(i)))
				}
				if _, err := r.eng.Apply(ctx, store.Fence{}, Tenant, sourceID, evs); err != nil {
					once.Do(func() { firstErr = err; cancel() })
					return
				}
				done.Add(int64(j[1] - j[0]))
			}
		}()
	}
	stop := make(chan struct{})
	if report {
		go func() {
			t := time.NewTicker(15 * time.Second)
			defer t.Stop()
			start := time.Now()
			for {
				select {
				case <-stop:
					return
				case <-t.C:
					d := done.Load()
					r.progress("indexed %d of %d documents (%.0f/s)", d, n, float64(d)/time.Since(start).Seconds())
				}
			}
		}()
	}
feed:
	for i := 0; i < n; i += r.cfg.IndexBatch {
		select {
		case jobs <- [2]int{i, min(n, i+r.cfg.IndexBatch)}:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	close(stop)
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r *runner) index(ctx context.Context) error {
	if len(r.ds.Groups) > 0 {
		evs := make([]connector.Event, len(r.ds.Groups))
		for i, g := range r.ds.Groups {
			evs[i] = connector.Group{Group: g.Token, Members: g.Members}
		}
		if _, err := r.eng.Apply(ctx, store.Fence{}, Tenant, r.src.ID, evs); err != nil {
			return fmt.Errorf("groups: %w", err)
		}
	}
	r.ids = make(map[string]string, r.ds.N)
	for i := range r.ds.N {
		ext := r.ds.ID(i)
		r.ids[model.DocumentID(r.src.ID, ext)] = ext
	}
	r.progress("indexing %d documents into %s with %d workers", r.ds.N, r.res.Setup.Index, r.cfg.IndexWorkers)
	start := time.Now()
	if err := r.load(ctx, r.src.ID, r.ds.N, true); err != nil {
		return err
	}
	ix := &r.res.Index
	ix.StoreSeconds = time.Since(start).Seconds()
	ix.WallSeconds = time.Since(start).Seconds()
	if r.lite != nil {
		sz, err := r.lite.SourceSizes(ctx, r.src.ID)
		if err != nil {
			return err
		}
		ix.Docs, ix.Passages = int(sz.Documents), int(sz.Passages)
	} else {
		if err := r.pg.Pool.QueryRow(ctx, `SELECT count(*) FROM documents WHERE source_id = $1`, r.src.ID).Scan(&ix.Docs); err != nil {
			return err
		}
		if err := r.pg.Pool.QueryRow(ctx, `SELECT count(*) FROM passages WHERE source_id = $1`, r.src.ID).Scan(&ix.Passages); err != nil {
			return err
		}
	}
	r.res.Dataset.Passages = ix.Passages
	ix.DocsPerSec = float64(ix.Docs) / ix.WallSeconds
	ix.PassagesPerSec = float64(ix.Passages) / ix.WallSeconds
	r.progress("indexed %d documents, %d passages in %.1fs (%.0f docs/s, %.0f passages/s)",
		ix.Docs, ix.Passages, ix.WallSeconds, ix.DocsPerSec, ix.PassagesPerSec)
	if r.cfg.Vacuum && r.pg != nil {
		vs := time.Now()
		for _, t := range []string{"documents", "passages", "group_members"} {
			if _, err := r.pg.Pool.Exec(ctx, "VACUUM ANALYZE "+t); err != nil {
				return fmt.Errorf("vacuum %s: %w", t, err)
			}
		}
		ix.VacuumSeconds = time.Since(vs).Seconds()
	}
	return nil
}

func (r *runner) resources(ctx context.Context) {
	if r.lite != nil {
		if st, err := r.lite.Stats(ctx); err == nil {
			r.res.Resources.SQLite = &SQLiteResources{FileBytes: st.FileBytes, VectorBytes: st.VectorBytes,
				Documents: st.Documents, Passages: st.Passages}
		} else {
			r.res.Notes = append(r.res.Notes, "SQLite sizes: "+err.Error())
		}
		return
	}
	if sz, err := pgSizes(ctx, r.pg.Pool); err == nil {
		r.res.Resources.Postgres = sz
	} else {
		r.res.Notes = append(r.res.Notes, "Postgres sizes: "+err.Error())
	}
}

// judged is a query's judgements as its asker may see them.
func (r *runner) judged(q Query, who string) map[string]int {
	rel := r.ds.Qrels[q.ID]
	if r.ds.Truth == nil {
		return rel
	}
	out := map[string]int{}
	for d, g := range rel {
		if ok, _ := r.ds.Truth.Visible(who, d); ok {
			out[d] = g
		}
	}
	return out
}

func (r *runner) asker(q Query) string {
	if q.Asker != "" {
		return q.Asker
	}
	return r.ds.Reader
}

type searchOut struct {
	ranked []string
	unk    int
	dur    time.Duration
	err    error
	assist *engine.AssistInfo // Assisted mode only
	// noMatch is whether the search returned nothing or only weak matches,
	// and bytes the length of the text it returned.
	noMatch bool
	bytes   int
}

// Assisted is the bench's own mode for LLM-assisted hybrid search.
const Assisted search.Mode = "assisted"

// assistMaxK is the most results an assisted search returns.
const assistMaxK = 20

// search runs one search as a person, principal expansion included, as the
// API does for every request.
func (r *runner) search(ctx context.Context, who, text string, mode search.Mode) searchOut {
	return r.searchLimit(ctx, who, text, mode, r.cfg.K)
}

func (r *runner) searchLimit(ctx context.Context, who, text string, mode search.Mode, limit int) searchOut {
	start := time.Now()
	p, err := r.eng.Principal(ctx, Tenant, who)
	if err != nil {
		return searchOut{err: err, dur: time.Since(start)}
	}
	var res []engine.Result
	var info *engine.AssistInfo
	if mode == Assisted {
		var ai engine.AssistInfo
		res, ai, err = r.eng.AssistedSearch(ctx, Tenant, p, engine.Request{Query: text, Limit: limit, Mode: search.Hybrid})
		info = &ai
	} else {
		res, err = r.eng.Search(ctx, Tenant, p, engine.Request{Query: text, Limit: limit, Mode: mode, RecencyBoost: r.cfg.RecencyBoost})
	}
	out := searchOut{dur: time.Since(start), err: err, assist: info, noMatch: true}
	for _, x := range res {
		out.noMatch = out.noMatch && x.Weak
		out.bytes += len(x.Title)
		for _, p := range x.Passages {
			out.bytes += len(p.Text)
		}
		ext, ok := r.ids[x.DocumentID]
		if !ok {
			out.unk++
			ext = "?" + x.DocumentID
		}
		out.ranked = append(out.ranked, ext)
	}
	return out
}

// parallel runs fn for 0..n-1 on c workers.
func parallel(n, c int, fn func(i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(c, max(n, 1)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

func (r *runner) measure(ctx context.Context, mode search.Mode) (ModeResult, error) {
	qs := r.ds.Queries
	mr := ModeResult{Mode: string(mode), Queries: len(qs)}
	if len(qs) == 0 {
		return mr, nil
	}
	warmup := r.cfg.Warmup
	if mode == Assisted {
		warmup = 0 // each one costs model calls
	}
	for i := range warmup {
		q := qs[i%len(qs)]
		r.search(ctx, r.asker(q), q.Text, mode)
	}
	outs := make([]searchOut, len(qs))
	start := time.Now()
	parallel(len(qs), r.cfg.Concurrency, func(i int) {
		outs[i] = r.search(ctx, r.asker(qs[i]), qs[i].Text, mode)
	})
	wall := time.Since(start)
	var ndcg, recall, mrr []float64
	var durs []time.Duration
	styles := map[string][]float64{}
	var firstErr error
	var as assistSums
	falseNoMatch := 0
	for i, o := range outs {
		durs = append(durs, o.dur)
		if o.err != nil {
			mr.Errors++
			if firstErr == nil {
				firstErr = o.err
			}
			continue
		}
		as.add(o.assist)
		if o.noMatch {
			falseNoMatch++
		}
		rel := r.judged(qs[i], r.asker(qs[i]))
		if len(rel) == 0 {
			continue
		}
		n := NDCG(o.ranked, rel, r.cfg.K)
		ndcg = append(ndcg, n)
		recall = append(recall, Recall(o.ranked, rel, r.cfg.K))
		mrr = append(mrr, MRR(o.ranked, rel, r.cfg.K))
		if qs[i].Style != "" {
			styles[qs[i].Style] = append(styles[qs[i].Style], n)
		}
	}
	if mr.Errors == len(qs) {
		return mr, firstErr
	}
	if firstErr != nil {
		r.res.Notes = append(r.res.Notes, fmt.Sprintf("%s: %d searches failed; first error: %v", mode, mr.Errors, firstErr))
	}
	mr.NDCG, mr.Recall, mr.MRR = round(mean(ndcg)), round(mean(recall)), round(mean(mrr))
	mr.Latency = Summarize(durs)
	mr.QPS = round(float64(len(qs)) / wall.Seconds())
	if mode == Assisted {
		mr.Assist = as.stats()
	}
	if mode != Assisted && r.cfg.LimitQueries > 0 {
		mr.Limits = r.limits(ctx, mode)
	}
	if mode != Assisted {
		mr.OffTopic = r.offTopic(ctx, mode)
		mr.OffTopic.FalseNoMatch = round(float64(falseNoMatch) / float64(len(qs)))
		r.progress("%-7s off topic: %.1f documents, %.0f bytes; no match for %.0f%%, falsely for %.1f%%", mode,
			mr.OffTopic.Documents, mr.OffTopic.Bytes, 100*mr.OffTopic.NoMatch, 100*mr.OffTopic.FalseNoMatch)
	}
	if len(r.ds.superseded) > 0 && mode != Assisted {
		mr.Superseded = r.supersededStats(ctx, mode)
		r.progress("%-7s older copy first for %d of %d", mode, mr.Superseded.OldFirst, mr.Superseded.Pairs)
	}
	if len(styles) > 0 {
		mr.ByStyle = map[string]float64{}
		for s, v := range styles {
			mr.ByStyle[s] = round(mean(v))
		}
	}
	if a := mr.Assist; a != nil {
		r.progress("%-7s %.0f prompt + %.0f completion tokens and %.1f model calls per search; %d rewrites failed, %d picks failed",
			mode, a.PromptTokens, a.CompletionTokens, a.ModelCalls, a.RewriteFailures, a.Fallbacks)
	}
	r.progress("%-7s nDCG@%d %.3f  Recall@%d %.3f  MRR@%d %.3f  p50 %.1fms p95 %.1fms p99 %.1fms",
		mode, r.cfg.K, mr.NDCG, r.cfg.K, mr.Recall, r.cfg.K, mr.MRR, mr.Latency.P50, mr.Latency.P95, mr.Latency.P99)
	return mr, nil
}

// offTopic searches for things the corpus does not hold.
func (r *runner) offTopic(ctx context.Context, mode search.Mode) *OffTopicStats {
	s := &OffTopicStats{Queries: len(offTopic)}
	for _, q := range offTopic {
		o := r.search(ctx, r.ds.Reader, q, mode)
		s.Documents += float64(len(o.ranked))
		s.Bytes += float64(o.bytes)
		if o.noMatch {
			s.NoMatch++
		}
	}
	n := float64(len(offTopic))
	s.Documents, s.Bytes, s.NoMatch = round(s.Documents/n), round(s.Bytes/n), round(s.NoMatch/n)
	return s
}

func (r *runner) supersededStats(ctx context.Context, mode search.Mode) *SupersededStats {
	s := &SupersededStats{Pairs: len(r.ds.superseded)}
	var found, oldFirst atomic.Int64
	parallel(s.Pairs, r.cfg.Concurrency, func(i int) {
		p := r.ds.superseded[i]
		ranked := r.search(ctx, r.asker(p.query), p.query.Text, mode).ranked
		cur, old := slices.Index(ranked, p.current), slices.Index(ranked, p.old)
		if cur >= 0 {
			found.Add(1)
		}
		if old >= 0 && (cur < 0 || old < cur) {
			oldFirst.Add(1)
		}
	})
	s.Found, s.OldFirst = int(found.Load()), int(oldFirst.Load())
	return s
}

// checkedLimits are the limits the limit check compares: from one result to
// the most a search returns.
var checkedLimits = []int{1, 3, 10, 30, engine.MaxLimit}

// limits searches sampled queries at each of checkedLimits and counts those
// whose order depends on the limit.
func (r *runner) limits(ctx context.Context, mode search.Mode) *LimitStats {
	n := min(r.cfg.LimitQueries, len(r.ds.Queries))
	step := max(1, len(r.ds.Queries)/max(1, n))
	var top, moved atomic.Int64
	parallel(n, r.cfg.Concurrency, func(i int) {
		q := r.ds.Queries[i*step]
		most := r.searchLimit(ctx, r.asker(q), q.Text, mode, engine.MaxLimit).ranked
		topMoved, anyMoved := false, false
		for _, l := range checkedLimits {
			got := r.searchLimit(ctx, r.asker(q), q.Text, mode, l).ranked
			for j, id := range got {
				if j >= len(most) || most[j] != id {
					anyMoved = true
					topMoved = topMoved || j == 0
				}
			}
		}
		if topMoved {
			top.Add(1)
		}
		if anyMoved {
			moved.Add(1)
		}
	})
	r.progress("%-7s limits %v: first result differs for %d of %d queries, any for %d", mode, checkedLimits, top.Load(), n, moved.Load())
	return &LimitStats{Queries: n, Limits: checkedLimits, TopChanged: int(top.Load()), Reordered: int(moved.Load())}
}

// permissions searches as several people per sampled query and checks every
// result against the dataset's own record of who may see what.
func (r *runner) permissions(ctx context.Context) *PermResult {
	qs := r.ds.Queries
	step := max(1, len(qs)/max(1, r.cfg.PermQueries))
	type job struct {
		q    Query
		who  string
		mode search.Mode
	}
	var jobs []job
	for k := 0; k < r.cfg.PermQueries && k*step < len(qs); k++ {
		q := qs[k*step]
		for _, who := range r.ds.Truth.Principals(q) {
			for _, m := range r.cfg.Modes {
				if m == Assisted {
					continue // model calls per person per query; engine tests check what the model sees
				}
				jobs = append(jobs, job{q, who, m})
			}
		}
	}
	outs := make([]searchOut, len(jobs))
	parallel(len(jobs), r.cfg.Concurrency, func(i int) {
		outs[i] = r.search(ctx, jobs[i].who, jobs[i].q.Text, jobs[i].mode)
	})
	pr := &PermResult{ByMode: map[string]float64{}}
	var all []float64
	byMode := map[string][]float64{}
	for i, o := range outs {
		j := jobs[i]
		if o.err != nil {
			continue
		}
		pr.Searches++
		pr.Unknown += o.unk
		for _, ext := range o.ranked {
			pr.ResultsChecked++
			visible, known := r.ds.Truth.Visible(j.who, ext)
			if !known || !visible {
				pr.Leaks++
				if len(pr.Examples) < 5 {
					pr.Examples = append(pr.Examples, fmt.Sprintf("%s searching %q (%s) got %s", j.who, j.q.Text, j.mode, ext))
				}
			}
		}
		if rel := r.judged(j.q, j.who); len(rel) > 0 {
			v := Recall(o.ranked, rel, r.cfg.K)
			all = append(all, v)
			byMode[string(j.mode)] = append(byMode[string(j.mode)], v)
		}
	}
	pr.VisibleRecall, pr.VisibleRecallPairs = round(mean(all)), len(all)
	for m, v := range byMode {
		pr.ByMode[m] = round(mean(v))
	}
	r.progress("permissions: %d searches, %d results checked, %d leaks, visible-relevant Recall@%d %.3f",
		pr.Searches, pr.ResultsChecked, pr.Leaks, r.cfg.K, pr.VisibleRecall)
	return pr
}

// contentModes loads the same documents into a full and an index-only
// source and compares their storage and fetch latency.
func (r *runner) contentModes(ctx context.Context) (*ContentResult, error) {
	n := min(r.cfg.ContentCompare, r.ds.N)
	out := &ContentResult{Docs: n, FetchDelayMS: float64(r.cfg.FetchDelay) / float64(time.Millisecond)}
	for _, mode := range []model.ContentMode{model.Full, model.IndexOnly} {
		src, err := r.st.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "push", Name: "content-" + string(mode), ContentMode: mode})
		if err != nil {
			return nil, err
		}
		if err := r.load(ctx, src.ID, n, false); err != nil {
			return nil, err
		}
		side := ContentSide{Mode: string(mode)}
		if r.lite != nil {
			sz, err := r.lite.SourceSizes(ctx, src.ID)
			if err != nil {
				return nil, err
			}
			side.DocBytes, side.PassageBytes = sz.DocumentBytes, sz.PassageBytes
		} else if err := r.pg.Pool.QueryRow(ctx, `SELECT COALESCE(sum(pg_column_size(d.*)), 0) FROM documents d WHERE source_id = $1`, src.ID).Scan(&side.DocBytes); err != nil {
			return nil, err
		}
		if r.pg != nil {
			if err := r.pg.Pool.QueryRow(ctx, `SELECT COALESCE(sum(pg_column_size(p.*)), 0) FROM passages p WHERE source_id = $1`, src.ID).Scan(&side.PassageBytes); err != nil {
				return nil, err
			}
		}
		side.BytesPerDoc = round(float64(side.DocBytes+side.PassageBytes) / float64(max(1, n)))
		// Each document is fetched once, so index-only reads miss the cache.
		fetches := min(n, 300)
		durs := make([]time.Duration, fetches)
		var errs atomic.Int64
		parallel(fetches, r.cfg.Concurrency, func(i int) {
			d := r.ds.Doc(i)
			p := acl.Principal{Email: "fetch@bench.test", Tokens: acl.Normalize(d.ACL)}
			start := time.Now()
			got, err := r.eng.Fetch(ctx, Tenant, p, model.DocumentID(src.ID, d.ID))
			durs[i] = time.Since(start)
			if err != nil || (got.Body == "" && d.Text != "") {
				errs.Add(1)
			}
		})
		side.Fetch, side.FetchErrors = Summarize(durs), int(errs.Load())
		if mode == model.Full {
			out.Full = side
		} else {
			out.IndexOnly = side
		}
	}
	r.progress("content modes: full %.0f bytes/doc, fetch p95 %.2fms; index_only %.0f bytes/doc, fetch p95 %.2fms",
		out.Full.BytesPerDoc, out.Full.Fetch.P95, out.IndexOnly.BytesPerDoc, out.IndexOnly.Fetch.P95)
	return out, nil
}

// assistSums adds up what assisted searches did and cost.
type assistSums struct {
	n, picks, rewriteFails, pickFails int
	prompt, completion, calls, picked float64
	firstFailure                      string
}

func (a *assistSums) add(i *engine.AssistInfo) {
	if i == nil {
		return
	}
	a.n++
	a.prompt += float64(i.PromptTokens)
	a.completion += float64(i.CompletionTokens)
	a.calls += float64(i.ModelCalls)
	if strings.Contains(i.Error, "rewrite failed") {
		a.rewriteFails++
	}
	if strings.Contains(i.Error, "pick failed") {
		a.pickFails++
	} else {
		a.picks++
		a.picked += float64(i.Picked)
	}
	if i.Error != "" && a.firstFailure == "" {
		a.firstFailure = i.Error
	}
}

func (a *assistSums) stats() *AssistStats {
	st := &AssistStats{Searches: a.n, RewriteFailures: a.rewriteFails, Fallbacks: a.pickFails, FirstFailure: a.firstFailure}
	if a.n > 0 {
		n := float64(a.n)
		st.PromptTokens, st.CompletionTokens, st.ModelCalls = round(a.prompt/n), round(a.completion/n), round(a.calls/n)
	}
	if a.picks > 0 {
		st.Picked = round(a.picked / float64(a.picks))
	}
	return st
}
