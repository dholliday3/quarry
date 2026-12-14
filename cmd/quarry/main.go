// Command quarry runs the Quarry server and its admin tasks.
//
//	quarry serve                 run the API, sync runner and index copier
//	quarry token create -kind service [-principal email] [-sources a,b] [-label text]
//	quarry rebuild-index         rebuild the Typesense copy from Postgres
//	quarry version
//
// Settings come from QUARRY_* environment variables; see the README.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dholliday3/quarry/api"
	"github.com/dholliday3/quarry/config"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connectors/all"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/rerank"
	"github.com/dholliday3/quarry/search"
	pgsearch "github.com/dholliday3/quarry/search/postgres"
	"github.com/dholliday3/quarry/search/typesense"
	"github.com/dholliday3/quarry/secrets"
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
	case "rebuild-index":
		err = rebuild(ctx)
	case "extract-pdf":
		err = extractPDF()
	case "version":
		fmt.Println(version)
	default:
		err = fmt.Errorf("unknown command %q; expected serve, token, rebuild-index or version", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "quarry:", err)
		os.Exit(1)
	}
}

// app is everything the commands share.
type app struct {
	cfg     config.Config
	log     *slog.Logger
	store   *store.Store
	engine  *engine.Engine
	mirror  search.Mirror
	secrets *secrets.Secrets
	runner  *syncer.Runner
}

func open(ctx context.Context) (*app, error) {
	cfg, err := config.FromEnv()
	if err != nil {
		return nil, err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return nil, fmt.Errorf("QUARRY_LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	st, err := store.Open(ctx, cfg.DatabaseURL, cfg.DatabaseConn)
	if err != nil {
		return nil, fmt.Errorf("database: %w", err)
	}
	if err := st.EnsureTenant(ctx, cfg.Tenant, cfg.Tenant); err != nil {
		return nil, err
	}
	a := &app{cfg: cfg, log: log, store: st}
	hashMin := cfg.MinSimilarity
	if os.Getenv("QUARRY_MIN_SIMILARITY") == "" {
		hashMin = 0.15 // unrelated texts share a few hashed words
	}
	var emb embed.Embedder = embed.Hash{Dims: cfg.HashDims, MinSim: hashMin}
	if cfg.EmbeddingsURL != "" {
		emb = &embed.OpenAI{BaseURL: cfg.EmbeddingsURL, Name: cfg.EmbeddingsModel, APIKey: cfg.EmbeddingsKey,
			QueryPrefix: cfg.EmbeddingsQueryPrefix, PassagePrefix: cfg.EmbeddingsPassagePrefix, MinSim: cfg.MinSimilarity}
	} else {
		log.Warn("no embedding model set; using the offline hashing embedder, which finds shared words, not meaning")
	}
	var index search.Index
	switch cfg.Search {
	case "typesense":
		m, err := typesense.Open(ctx, typesense.Config{URL: cfg.TypesenseURL, APIKey: cfg.TypesenseKey, Collection: cfg.TypesenseCollect})
		if err != nil {
			return nil, err
		}
		st.Outbox = true
		a.mirror, index = m, m
		if m.FieldsAdded() {
			// Older passages in the collection lack the date and author
			// fields; queue every document so the mirror rewrites them.
			log.Info("typesense: added date and author fields; rewriting every passage in the background")
			if err := st.EnqueueAll(ctx); err != nil {
				return nil, err
			}
		}
	default:
		ix, err := pgsearch.Open(ctx, st.Pool, cfg.RequireBM25)
		if err != nil {
			return nil, err
		}
		if !ix.BM25 {
			log.Warn("pg_search is not installed; keyword search uses Postgres full-text ranking, which is weaker and slower at scale")
		}
		index = ix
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
	a.engine = &engine.Engine{Store: st, Index: index, Embedder: emb, Reranker: rr, Log: log}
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
	return a, nil
}

// upgrade finishes data upgrades in the background, while the server
// already answers: passages get their documents' dates and authors, then
// every passage is rebuilt if the passage format changed.
func (a *app) upgrade(ctx context.Context) {
	start := time.Now()
	if n, err := a.store.BackfillPassageMeta(ctx); err != nil {
		if ctx.Err() == nil {
			a.log.Error("upgrade: filling passage dates and authors failed; it is retried on the next start", "error", err)
		}
		return
	} else if n > 0 {
		a.log.Info("upgrade: filled passage dates and authors", "passages", n, "took", time.Since(start))
	}
	if err := a.engine.Upgrade(ctx, a.cfg.Tenant); err != nil && ctx.Err() == nil {
		a.log.Error("upgrade: rebuilding passages failed; it is retried on the next start", "error", err)
	}
}

func serve(ctx context.Context) error {
	if err := isolatePDF(); err != nil {
		return err
	}
	a, err := open(ctx)
	if err != nil {
		return err
	}
	defer a.store.Close()
	srv := &http.Server{
		Addr: a.cfg.Addr,
		Handler: api.New(api.Deps{Engine: a.engine, Runner: a.runner, Secrets: a.secrets, Log: a.log, Tenant: a.cfg.Tenant,
			SearchLogDays: a.cfg.SearchLogDays}),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      6 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	go a.upgrade(ctx)
	go a.runner.Run(ctx)
	if a.mirror != nil {
		go a.engine.RunMirror(ctx, a.mirror)
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	a.log.Info("quarry listening", "addr", a.cfg.Addr, "search", a.engine.Index.Name(), "embedder", a.engine.Embedder.Model(), "version", version)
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
	a, err := open(ctx)
	if err != nil {
		return err
	}
	defer a.store.Close()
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

func rebuild(ctx context.Context) error {
	a, err := open(ctx)
	if err != nil {
		return err
	}
	defer a.store.Close()
	if a.mirror == nil {
		return errors.New("rebuild-index is for QUARRY_SEARCH=typesense; the Postgres index is always current")
	}
	if err := a.mirror.Reset(ctx); err != nil {
		return err
	}
	if err := a.store.EnqueueAll(ctx); err != nil {
		return err
	}
	start := time.Now()
	if err := a.engine.SyncMirror(ctx, a.mirror); err != nil {
		return err
	}
	a.log.Info("index rebuilt", "took", time.Since(start))
	return nil
}
