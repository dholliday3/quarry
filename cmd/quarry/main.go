// Command quarry runs the Quarry server and its admin tasks.
//
//	quarry serve                 run the API and sync runner
//	quarry token create -kind service [-principal email] [-sources a,b] [-label text]
//	quarry version
//
// Settings come from QUARRY_* environment variables; see the README.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dholliday3/quarry/api"
	"github.com/dholliday3/quarry/assist"
	"github.com/dholliday3/quarry/config"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connectors/all"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/rerank"
	"github.com/dholliday3/quarry/search"
	pgsearch "github.com/dholliday3/quarry/search/postgres"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
	"github.com/dholliday3/quarry/syncer"
)

var version = "dev"

func main() {
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx)
	case "token":
		err = token(ctx, os.Args[2:])
	case "extract-pdf":
		err = extractPDF()
	case "version":
		fmt.Println(version)
	default:
		err = fmt.Errorf("unknown command %q; expected serve, token or version", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "quarry:", err)
		os.Exit(1)
	}
}

// app is everything the commands share.
type app struct {
	cfg config.Config
	log *slog.Logger
	// store is Postgres or a SQLite file; close releases it.
	store   store.Backend
	close   func()
	engine  *engine.Engine
	secrets *secrets.Secrets
	runner  *syncer.Runner
}

// openDB opens the database QUARRY_DATABASE_URL names: a SQLite file, which
// is also its own search index, or Postgres with its index. Only serve
// creates a SQLite file; other commands refuse one that is missing, which
// is most often a relative path read from another directory.
func openDB(ctx context.Context, cfg config.Config, log *slog.Logger, create bool) (store.Backend, search.Index, func(), error) {
	if cfg.SQLitePath != "" {
		if !create {
			if _, err := os.Stat(cfg.SQLitePath); errors.Is(err, fs.ErrNotExist) {
				return nil, nil, nil, fmt.Errorf("database: there is no SQLite database at %s; check QUARRY_DATABASE_URL, or run quarry serve once to create it", cfg.SQLitePath)
			}
		}
		db, err := sqlite.Open(ctx, cfg.SQLitePath, sqlite.Options{ReadConns: int(cfg.DatabaseConn)})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("database: %w", err)
		}
		return db, db, func() { db.Close() }, nil
	}
	st, err := store.Open(ctx, cfg.DatabaseURL, cfg.DatabaseConn)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("database: %w", err)
	}
	index, err := pgsearch.Open(ctx, st.Pool, cfg.RequireBM25)
	if err != nil {
		st.Close()
		return nil, nil, nil, err
	}
	if !index.BM25 {
		log.Warn("pg_search is not installed; keyword search uses Postgres full-text ranking, which is weaker and slower at scale")
	}
	return st, index, st.Close, nil
}

// open opens the database and builds the engine; create says whether a
// missing SQLite file may be created (only serve does).
func open(ctx context.Context, create bool) (*app, error) {
	cfg, err := config.FromEnv()
	if err != nil {
		return nil, err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return nil, fmt.Errorf("QUARRY_LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	st, index, closeDB, err := openDB(ctx, cfg, log, create)
	if err != nil {
		return nil, err
	}
	a := &app{cfg: cfg, log: log, store: st, close: closeDB}
	opened := false
	defer func() {
		if !opened {
			closeDB()
		}
	}()
	if err := st.EnsureTenant(ctx, cfg.Tenant, cfg.Tenant); err != nil {
		return nil, err
	}
	hashMin := cfg.MinSimilarity
	if os.Getenv("QUARRY_MIN_SIMILARITY") == "" {
		hashMin = 0.15 // unrelated texts share a few hashed words
	}
	var emb embed.Embedder = embed.Hash{Dims: cfg.HashDims, MinSim: hashMin}
	if cfg.EmbeddingsURL != "" {
		emb = &embed.OpenAI{BaseURL: cfg.EmbeddingsURL, Name: cfg.EmbeddingsModel, APIKey: cfg.EmbeddingsKey,
			QueryPrefix: cfg.EmbeddingsQueryPrefix, PassagePrefix: cfg.EmbeddingsPassagePrefix, MinSim: cfg.MinSimilarity,
			Concurrency: cfg.EmbeddingsConcurrency}
		// A repeated search skips the model's round trip.
		emb = embed.CacheQueries(emb, cfg.QueryCacheSize, cfg.QueryCacheTTL)
	} else {
		log.Warn("no embedding model set; using the offline hashing embedder, which finds shared words, not meaning")
	}
	var rr rerank.Reranker
	if cfg.RerankProvider != "" {
		p, ok := rerank.Providers[cfg.RerankProvider]
		if !ok && cfg.RerankURL == "" {
			return nil, fmt.Errorf("QUARRY_RERANK_PROVIDER must be cohere, voyage or jina, or set QUARRY_RERANK_URL")
		}
		if cfg.RerankURL != "" {
			p.BaseURL = cfg.RerankURL
		}
		if cfg.RerankModel != "" {
			p.Model = cfg.RerankModel
		}
		rr = &rerank.HTTP{BaseURL: p.BaseURL, Model: p.Model, APIKey: cfg.RerankKey}
	}
	fusion, err := search.ParseFusion(cfg.Fusion)
	if err != nil {
		return nil, fmt.Errorf("QUARRY_FUSION: %w", err)
	}
	a.engine = &engine.Engine{Store: st, Index: index, Embedder: emb, Reranker: rr, Log: log, Fusion: fusion, HybridAlpha: cfg.HybridAlpha}
	if cfg.AssistURL != "" {
		a.engine.Assist = &assist.Client{BaseURL: cfg.AssistURL, Model: cfg.AssistModel, APIKey: cfg.AssistKey}
		a.engine.LimitAssist(cfg.AssistConcurrency)
		if cfg.AssistKey != "" && strings.HasPrefix(cfg.AssistURL, "http://") {
			log.Warn("QUARRY_ASSIST_KEY is sent over plain http", "url", cfg.AssistURL)
		}
		log.Info("LLM-assisted search available on request", "model", cfg.AssistModel)
	}
	if a.secrets, err = secrets.New(st, cfg.MasterKey); err != nil {
		return nil, err
	}
	reg := connector.NewRegistry()
	all.Register(reg)
	a.runner = &syncer.Runner{
		Engine: a.engine, Registry: reg, Secrets: a.secrets, Interval: cfg.SyncInterval, Workers: cfg.SyncWorkers,
		Env: connector.Env{HTTP: &http.Client{Timeout: 2 * time.Minute}, Log: log,
			AllowCustomEndpoints: cfg.AllowCustomEndpts, FilesRoot: cfg.FilesRoot},
	}
	a.engine.LiveFetch = a.runner.Fetcher
	if cfg.AdminToken != "" {
		if _, err := st.ImportToken(ctx, model.Token{TenantID: cfg.Tenant, Kind: model.Admin, Label: "QUARRY_ADMIN_TOKEN"}, cfg.AdminToken); err != nil {
			return nil, err
		}
	}
	opened = true
	return a, nil
}

// upgrade finishes data upgrades in the background, while the server
// already answers: passages get their documents' dates and authors, then
// every passage is rebuilt if the passage format changed.
func (a *app) upgrade(ctx context.Context) {
	start := time.Now()
	// Only Postgres has passages from before they carried dates and
	// authors; SQLite reads them from the document.
	if pg, ok := a.store.(*store.Store); ok {
		if n, err := pg.BackfillPassageMeta(ctx); err != nil {
			if ctx.Err() == nil {
				a.log.Error("upgrade: filling passage dates and authors failed; it is retried on the next start", "error", err)
			}
			return
		} else if n > 0 {
			a.log.Info("upgrade: filled passage dates and authors", "passages", n, "took", time.Since(start))
		}
	}
	if err := a.engine.Upgrade(ctx, a.cfg.Tenant); err != nil && ctx.Err() == nil {
		a.log.Error("upgrade: rebuilding passages failed; it is retried on the next start", "error", err)
	}
}

func serve(ctx context.Context) error {
	if err := isolatePDF(); err != nil {
		return err
	}
	a, err := open(ctx, true)
	if err != nil {
		return err
	}
	defer a.close()
	srv := &http.Server{
		Addr: a.cfg.Addr,
		Handler: api.New(api.Deps{Engine: a.engine, Runner: a.runner, Secrets: a.secrets, Log: a.log, Tenant: a.cfg.Tenant,
			SearchLogDays: a.cfg.SearchLogDays}),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      6 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	// Bind before starting background work, so a taken port stops the
	// server before any sync takes a lease.
	l, err := net.Listen("tcp", a.cfg.Addr)
	if err != nil {
		return err
	}
	// The runner and the upgrade write to the store: they must stop, and
	// release their leases, before the deferred close above.
	bg, stopBG := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		stopBG()
		wg.Wait()
	}()
	wg.Go(func() { a.upgrade(bg) })
	wg.Go(func() { a.runner.Run(bg) })
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	attrs := []any{"addr", l.Addr().String(), "search", a.engine.Index.Name(), "embedder", a.engine.Embedder.Model(), "version", version}
	if a.cfg.SQLitePath != "" {
		attrs = append(attrs, "database", a.cfg.SQLitePath)
	}
	a.log.Info("quarry listening", attrs...)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shut, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shut); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func token(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] != "create" {
		return errors.New("usage: quarry token create -kind admin|service|user|connector [-principal email] [-source id] [-sources ids or names] [-label text]")
	}
	fs := flag.NewFlagSet("token create", flag.ContinueOnError)
	kind := fs.String("kind", "", "admin, service, user or connector")
	principal := fs.String("principal", "", "the person, for user tokens")
	source := fs.String("source", "", "the push source, for connector tokens")
	sources := fs.String("sources", "", "comma-separated source ids or exact names a service or user token is limited to")
	label := fs.String("label", "", "a note on what the token is for")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	k, err := model.ParseTokenKind(*kind)
	if err != nil {
		return err
	}
	if (k == model.User) != (*principal != "") {
		return errors.New("-principal is required for user tokens and only for them")
	}
	if (k == model.Connector) != (*source != "") {
		return errors.New("-source is required for connector tokens and only for them")
	}
	a, err := open(ctx, false)
	if err != nil {
		return err
	}
	defer a.close()
	if k == model.Connector {
		src, err := a.store.GetSource(ctx, a.cfg.Tenant, *source)
		if err != nil {
			return fmt.Errorf("source %s: %w", *source, err)
		}
		if src.Kind != "push" {
			return errors.New("connector tokens are only for push sources")
		}
	}
	var scope []string
	if strings.TrimSpace(*sources) != "" {
		if k != model.Service && k != model.User {
			return errors.New("-sources is only for service and user tokens")
		}
		all, err := a.store.ListSources(ctx, a.cfg.Tenant)
		if err != nil {
			return err
		}
		var unmatched string
		if scope, unmatched = model.ExactSources(all, strings.Split(*sources, ",")); unmatched != "" {
			return fmt.Errorf("no source with the id or exact name %q", unmatched)
		}
	}
	_, secret, err := a.store.CreateToken(ctx, model.Token{TenantID: a.cfg.Tenant, Kind: k, Principal: *principal, SourceID: *source, Sources: scope, Label: *label})
	if err != nil {
		return err
	}
	fmt.Println(secret)
	return nil
}
