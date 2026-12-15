// Command quarry runs the Quarry server and its admin tasks.
//
//	quarry serve                 run the API and sync runner
//	quarry token create -kind service [-principal email] [-sources a,b] [-label text]
//	quarry healthcheck           exit 0 if the server on QUARRY_ADDR is ready
//	quarry version               also --version or -v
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
	"github.com/dholliday3/quarry/parse"
	"github.com/dholliday3/quarry/rerank"
	"github.com/dholliday3/quarry/search"
	pgsearch "github.com/dholliday3/quarry/search/postgres"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
	"github.com/dholliday3/quarry/syncer"
)

// version is set at build time: -ldflags "-X main.version=1.2.3".
var version = "dev"

// composeAdminToken is the admin token docker-compose.yml falls back to.
const composeAdminToken = "qry_local_admin_token_change_me"

// shutdownGrace is how long requests under way may take to finish once
// shutdown starts, before they are cancelled; it leaves room within
// Docker's default 10 second stop timeout for the rest of the shutdown.
const shutdownGrace = 5 * time.Second

func main() {
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	// MCP clients see the same version as quarry version.
	api.Version = version
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx, stop)
	case "token":
		err = token(ctx, os.Args[2:])
	case "healthcheck":
		err = healthcheck(ctx)
	case "extract-pdf":
		err = parse.PDFChild()
	case "version", "--version", "-version", "-v":
		fmt.Println(version)
	default:
		err = fmt.Errorf("unknown command %q; expected serve, token, healthcheck or version", cmd)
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

// open opens the database and builds the engine. serving says whether
// this is quarry serve: only serve creates a missing SQLite file, and only
// serve imports QUARRY_ADMIN_TOKEN, because importing it revokes any other
// admin token it made. A CLI command run from a shell with a stale or
// different value must not revoke the running server's admin token.
func open(ctx context.Context, serving bool) (*app, error) {
	cfg, err := config.FromEnv()
	if err != nil {
		return nil, err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return nil, fmt.Errorf("QUARRY_LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if serving && cfg.AdminToken == composeAdminToken {
		warnComposeToken(log, cfg.Addr)
	}
	st, index, closeDB, err := openDB(ctx, cfg, log, serving)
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
		// config checked that the provider is known or has a URL.
		p := rerank.Providers[cfg.RerankProvider]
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
	if serving && cfg.AdminToken != "" {
		// Importing under this label revokes the token a previous
		// QUARRY_ADMIN_TOKEN made, so changing the variable rotates it.
		if _, err := st.ImportToken(ctx, model.Token{TenantID: cfg.Tenant, Kind: model.Admin, Label: "QUARRY_ADMIN_TOKEN"}, cfg.AdminToken); err != nil {
			return nil, fmt.Errorf("QUARRY_ADMIN_TOKEN: %w", err)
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

// warnComposeToken warns about docker-compose.yml's well-known admin
// token. It warns rather than refuses: inside a container the server must
// listen on all interfaces, and only the compose file, which Quarry cannot
// see, keeps the port to the host's loopback.
func warnComposeToken(log *slog.Logger, addr string) {
	if loopback(addr) {
		log.Warn("QUARRY_ADMIN_TOKEN is the published local-trial value; set a long random one before anyone else can reach this server")
		return
	}
	log.Error("QUARRY_ADMIN_TOKEN is the published local-trial value and the server listens beyond this machine: anyone who can reach " + addr + " can administer it. Set a long random QUARRY_ADMIN_TOKEN unless the port is published only on the host's loopback, as docker-compose.yml does")
}

// loopback says whether a listen address takes connections only from this
// machine.
func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func serve(ctx context.Context, stop context.CancelFunc) error {
	if err := parse.IsolatePDF("extract-pdf"); err != nil {
		return err
	}
	a, err := open(ctx, true)
	if err != nil {
		return err
	}
	// Deferred calls run last to first: the store closes only after the
	// runner, the upgrade, the API's syncs, its requests and its search log
	// have all stopped.
	defer a.close()
	var wg sync.WaitGroup
	defer wg.Wait()
	// bg ends background work (the runner, the upgrade, syncs the API
	// starts) when shutdown starts; reqs ends requests still running once
	// their grace is over.
	bg, stopBG := context.WithCancel(ctx)
	defer stopBG()
	reqs, cancelReqs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelReqs()
	h := api.New(api.Deps{Engine: a.engine, Runner: a.runner, Secrets: a.secrets, Log: a.log, Tenant: a.cfg.Tenant,
		SearchLogDays: a.cfg.SearchLogDays, Context: bg})
	defer h.Close()
	srv := &http.Server{
		Addr:              a.cfg.Addr,
		Handler:           h,
		BaseContext:       func(net.Listener) context.Context { return reqs },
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
	wg.Go(func() { a.upgrade(bg) })
	wg.Go(func() { a.runner.Run(bg) })
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	attrs := []any{"addr", l.Addr().String(), "search", a.engine.Index.Name(), "embedder", a.engine.Embedder.Model(), "version", version}
	if a.cfg.SQLitePath != "" {
		attrs = append(attrs, "database", a.cfg.SQLitePath)
	}
	a.log.Info("quarry listening", attrs...)
	var serveErr error
	select {
	case serveErr = <-errc:
	case <-ctx.Done():
		// Restore the signals' default, so a second Ctrl-C ends the
		// process at once if shutdown hangs.
		stop()
		a.log.Info("shutting down")
	}
	stopBG()
	grace, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if err := srv.Shutdown(grace); err != nil && !errors.Is(err, http.ErrServerClosed) {
		a.log.Warn("requests still running after the shutdown grace are cancelled", "grace", shutdownGrace, "error", err)
	}
	// Cancel what is left and drop its connections; h.Close, deferred
	// above, then waits for those handlers to return.
	cancelReqs()
	srv.Close()
	return serveErr
}

// healthcheck asks the server on QUARRY_ADDR whether it is ready; it is the
// container's HEALTHCHECK, so it reads only that one setting.
func healthcheck(ctx context.Context) error {
	addr := strings.TrimSpace(os.Getenv("QUARRY_ADDR"))
	if addr == "" {
		addr = config.DefaultAddr
	}
	url, err := readyURL(addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("not ready: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", resp.Status)
	}
	return nil
}

// readyURL is the address healthcheck asks for a server listening on addr.
func readyURL(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("QUARRY_ADDR %q: %w", addr, err)
	}
	// A server listening on every interface answers on loopback. Use IPv4
	// loopback even for [::]: Go listens there on both families, and a
	// container often has no IPv6, so ::1 would fail a healthy server.
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/readyz", nil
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
