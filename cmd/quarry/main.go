// Command quarry runs the Quarry server and its admin tasks.
//
//	quarry serve [--config file]  run the API and sync runner
//	quarry token create [--config file] -kind service [-principal email] [-sources a,b] [-label text]
//	quarry settings [--config file]  print the settings in force and where each came from
//	quarry healthcheck           exit 0 if the server on server.addr is ready
//	quarry version               also --version or -v
//
// Settings come from built-in defaults, a YAML settings file (--config or
// QUARRY_CONFIG) and QUARRY_* environment variables, each overriding the
// one before; see docs/settings.md.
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
	var args []string
	if len(os.Args) > 2 {
		args = os.Args[2:]
	}
	switch cmd {
	case "serve":
		err = serve(ctx, stop, args)
	case "token":
		err = token(ctx, args)
	case "settings":
		err = showSettings(args)
	case "config":
		if len(args) == 0 || args[0] != "show" {
			err = errors.New("usage: quarry config show [--config file]")
			break
		}
		err = showSettings(args[1:])
	case "healthcheck":
		err = healthcheck(ctx, args)
	case "extract-pdf":
		err = parse.PDFChild()
	case "version", "--version", "-version", "-v":
		fmt.Println(version)
	default:
		err = fmt.Errorf("unknown command %q; expected serve, token, settings, healthcheck or version", cmd)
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

// openDB opens the database database.url names: a SQLite file, which is
// also its own search index, or Postgres with its index. Only serve
// creates a SQLite file; other commands refuse one that is missing, which
// is most often a relative path read from another directory.
func openDB(ctx context.Context, cfg config.Config, log *slog.Logger, create bool) (store.Backend, search.Index, func(), error) {
	if cfg.SQLitePath != "" {
		if !create {
			if _, err := os.Stat(cfg.SQLitePath); errors.Is(err, fs.ErrNotExist) {
				return nil, nil, nil, fmt.Errorf("database: there is no SQLite database at %s; check QUARRY_DATABASE_URL (database.url), or run quarry serve once to create it", cfg.SQLitePath)
			}
		}
		db, err := sqlite.Open(ctx, cfg.SQLitePath, sqlite.Options{ReadConns: cfg.Database.PoolSize})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("database: %w", err)
		}
		return db, db, func() { db.Close() }, nil
	}
	st, err := store.Open(ctx, cfg.Database.URL, int32(cfg.Database.PoolSize))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("database: %w", err)
	}
	index, err := pgsearch.Open(ctx, st.Pool, cfg.Search.RequireBM25)
	if err != nil {
		st.Close()
		return nil, nil, nil, err
	}
	if !index.BM25 {
		log.Warn("pg_search is not installed; keyword search uses Postgres full-text ranking, which is weaker and slower at scale")
	}
	return st, index, st.Close, nil
}

// configFlag reads --config (or -config) from a command's arguments and
// returns the rest. Without it, QUARRY_CONFIG names the file, if any.
func configFlag(args []string) (path string, rest []string, err error) {
	path = os.Getenv(config.FileEnv)
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, value, hasValue := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if !strings.HasPrefix(a, "-") || name != "config" {
			rest = append(rest, a)
			continue
		}
		if !hasValue {
			if i+1 >= len(args) {
				return "", nil, errors.New("--config needs a file")
			}
			i++
			value = args[i]
		}
		path = value
	}
	return path, rest, nil
}

// loadSettings reads the settings and makes the logger, and logs what is
// worth a warning: notes from loading, and every security setting
// loosened from its safe default.
func loadSettings(path string, serving bool) (config.Config, *slog.Logger, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return cfg, nil, err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.Server.LogLevel)); err != nil {
		return cfg, nil, fmt.Errorf("QUARRY_LOG_LEVEL (server.log_level): %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	for _, n := range cfg.Notes {
		log.Warn(n)
	}
	if serving {
		for _, o := range cfg.SecurityOptIns() {
			log.Warn("security opt-in: "+o.Message, "setting", o.Key)
		}
	}
	return cfg, log, nil
}

// open opens the database and builds the engine. serving says whether
// this is quarry serve: only serve creates a missing SQLite file, and only
// serve imports the admin token, because importing it revokes any other
// admin token it made. A CLI command run from a shell with a stale or
// different value must not revoke the running server's admin token.
func open(ctx context.Context, path string, serving bool) (*app, error) {
	cfg, log, err := loadSettings(path, serving)
	if err != nil {
		return nil, err
	}
	if serving && cfg.Auth.AdminToken == composeAdminToken {
		warnComposeToken(log, cfg.Server.Addr)
	}
	parse.SetLimits(cfg.Parse.MaxFileBytes, cfg.Parse.MaxTextBytes)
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
	tenant := cfg.Server.Tenant
	if err := st.EnsureTenant(ctx, tenant, tenant); err != nil {
		return nil, err
	}
	hashMin := cfg.Search.MinSimilarity
	if !cfg.IsSet("search.min_similarity") {
		hashMin = 0.15 // unrelated texts share a few hashed words
	}
	var emb embed.Embedder = embed.Hash{Dims: cfg.Embeddings.HashDims, MinSim: hashMin}
	if e := cfg.Embeddings; e.URL != "" {
		emb = &embed.OpenAI{BaseURL: e.URL, Name: e.Model, APIKey: e.Key,
			QueryPrefix: e.QueryPrefix, PassagePrefix: e.PassagePrefix, MinSim: cfg.Search.MinSimilarity,
			Concurrency: e.Concurrency}
		// A repeated search skips the model's round trip.
		emb = embed.CacheQueries(emb, e.QueryCacheSize, secs(e.QueryCacheTTLSecs))
	} else {
		log.Warn("no embedding model set; searches use keywords alone, and mode \"vector\" the offline hashing embedder, which finds shared words, not meaning")
	}
	var rr rerank.Reranker
	if r := cfg.Rerank; r.Provider != "" {
		// config checked that the provider is known or has a URL.
		p := rerank.Providers[r.Provider]
		if r.URL != "" {
			p.BaseURL = r.URL
		}
		if r.Model != "" {
			p.Model = r.Model
		}
		rr = &rerank.HTTP{BaseURL: p.BaseURL, Model: p.Model, APIKey: r.Key, Client: &http.Client{Timeout: secs(r.TimeoutSecs)}}
	}
	fusion, err := search.ParseFusion(cfg.Search.Fusion)
	if err != nil {
		return nil, fmt.Errorf("QUARRY_FUSION (search.fusion): %w", err)
	}
	a.engine = &engine.Engine{Store: st, Index: index, Embedder: emb, Reranker: rr, Log: log, Fusion: fusion, HybridAlpha: cfg.Search.HybridAlpha,
		KeywordOnly: cfg.Embeddings.URL == "", Calibrate: cfg.Embeddings.URL != "", KeepAll: cfg.IsSet("search.min_similarity"),
		Limits: engine.Limits{DefaultLimit: cfg.Search.DefaultLimit, MaxLimit: cfg.Search.MaxLimit, PassagesPerDoc: cfg.Search.PassagesPerDocument,
			EmbedQuery:       secs(cfg.Embeddings.QueryTimeoutSecs),
			AssistCandidates: cfg.Assist.MaxCandidates, AssistRewrite: secs(cfg.Assist.RewriteTimeoutSecs), AssistPick: secs(cfg.Assist.PickTimeoutSecs)}}
	a.engine.SetLiveCache(cfg.Fetch.CacheBytes, cfg.Fetch.CacheMaxDocumentBytes)
	if as := cfg.Assist; as.URL != "" {
		a.engine.Assist = &assist.Client{BaseURL: as.URL, Model: as.Model, APIKey: as.Key}
		a.engine.LimitAssist(as.Concurrency)
		if as.Key != "" && strings.HasPrefix(as.URL, "http://") {
			log.Warn("QUARRY_ASSIST_KEY is sent over plain http", "url", as.URL)
		}
		log.Info("LLM-assisted search available on request", "model", as.Model)
	}
	if a.secrets, err = secrets.New(st, cfg.Auth.MasterKey); err != nil {
		return nil, err
	}
	reg := connector.NewRegistry()
	all.Register(reg)
	conns := cfg.Connectors
	a.runner = &syncer.Runner{
		Engine: a.engine, Registry: reg, Secrets: a.secrets, Interval: secs(cfg.Sync.IntervalSecs), Workers: cfg.Sync.Workers,
		FetchTTL: secs(cfg.Fetch.ReaderTTLSecs),
		Env: connector.Env{HTTP: &http.Client{Timeout: secs(conns.HTTPTimeoutSecs)}, Log: log,
			AllowCustomEndpoints: conns.AllowCustomEndpoints, FilesRoot: conns.Files.Root, FilesDefaultACL: conns.Files.DefaultACL,
			PruneHours: map[string]int{"github": conns.GitHub.PruneHours, "google_drive": conns.GoogleDrive.PruneHours,
				"intercom": conns.Intercom.PruneHours, "slack": conns.Slack.PruneHours},
			IntercomConversationAccess: conns.Intercom.ConversationAccess},
	}
	a.engine.LiveFetch = a.runner.Fetcher
	if serving && cfg.Auth.AdminToken != "" {
		// Importing under this label revokes the token a previous
		// QUARRY_ADMIN_TOKEN made, so changing the variable rotates it.
		if _, err := st.ImportToken(ctx, model.Token{TenantID: tenant, Kind: model.Admin, Label: "QUARRY_ADMIN_TOKEN"}, cfg.Auth.AdminToken); err != nil {
			return nil, fmt.Errorf("QUARRY_ADMIN_TOKEN (auth.admin_token): %w", err)
		}
	}
	opened = true
	return a, nil
}

func secs(n int) time.Duration { return time.Duration(n) * time.Second }

// showSettings is quarry settings: the settings in force, where each came
// from, secrets hidden. It reads no database.
func showSettings(args []string) error {
	path, rest, err := configFlag(args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return fmt.Errorf("usage: quarry settings [--config file]")
	}
	// Settings that do not work together are still shown, with what serve
	// would say about them: the point is to see them.
	cfg, invalid := config.Load(path)
	if invalid != nil {
		if cfg, err = config.Read(path); err != nil {
			return err
		}
	}
	if err := cfg.Show(os.Stdout); err != nil {
		return err
	}
	if invalid != nil {
		fmt.Printf("\nquarry serve would refuse these settings: %v\n", invalid)
	}
	for _, n := range cfg.Notes {
		fmt.Printf("\nwarning: %s\n", n)
	}
	for _, o := range cfg.SecurityOptIns() {
		fmt.Printf("\nsecurity opt-in: %s\n", o.Message)
	}
	return nil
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
	if m, ok := a.store.(store.Meta); ok {
		start := time.Now()
		if n, err := m.IndexSpaceless(ctx); err != nil && ctx.Err() == nil {
			a.log.Error("upgrade: indexing text written without spaces, such as Japanese, failed; it is retried on the next start", "error", err)
		} else if n > 0 {
			a.log.Info("upgrade: indexed text written without spaces, such as Japanese, for keyword search", "passages", n, "took", time.Since(start))
		}
	}
	if err := a.engine.Upgrade(ctx, a.cfg.Server.Tenant); err != nil && ctx.Err() == nil {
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

func serve(ctx context.Context, stop context.CancelFunc, args []string) error {
	path, rest, err := configFlag(args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return fmt.Errorf("usage: quarry serve [--config file]")
	}
	a, err := open(ctx, path, true)
	if err != nil {
		return err
	}
	parse.SetPDFLimits(a.cfg.Parse.PDFMemoryBytes, secs(a.cfg.Parse.PDFTimeoutSecs))
	if err := parse.IsolatePDF("extract-pdf"); err != nil {
		a.close()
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
	lim := a.cfg.Limits
	h := api.New(api.Deps{Engine: a.engine, Runner: a.runner, Secrets: a.secrets, Log: a.log, Tenant: a.cfg.Server.Tenant,
		SearchLogDays: a.cfg.Search.LogDays, ChangesKeepDays: a.cfg.Changes.KeepDays, Context: bg, MaxBody: int64(lim.MaxBodyBytes),
		RequestsPerMinute: lim.RequestsPerMinute, AssistRequestsPerMinute: a.cfg.Assist.RequestsPerMinute,
		ListAllSources: a.cfg.Access.ListAllSources,
		Limits:         api.Limits{MaxQueryBytes: lim.MaxQueryBytes, MaxFilterValues: lim.MaxFilterValues, SearchBodyBytes: int64(lim.SearchBodyBytes)}})
	defer h.Close()
	srv := &http.Server{
		Addr:              a.cfg.Server.Addr,
		Handler:           h,
		BaseContext:       func(net.Listener) context.Context { return reqs },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      6 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	// Bind before starting background work, so a taken port stops the
	// server before any sync takes a lease.
	l, err := net.Listen("tcp", a.cfg.Server.Addr)
	if err != nil {
		return err
	}
	wg.Go(func() { a.upgrade(bg) })
	wg.Go(func() { a.runner.Run(bg) })
	errc := make(chan error, 1)
	a.engine.StartMeasuring()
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
	// server.shutdown_grace_secs: the default, 5 seconds, leaves room
	// within Docker's 10 second stop timeout for the rest of the shutdown.
	shutdownGrace := secs(a.cfg.Server.ShutdownGraceSecs)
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

// healthcheck asks the server on server.addr whether it is ready; it is
// the container's HEALTHCHECK, so it reads only that one setting: from
// QUARRY_ADDR, else from the settings file if there is one.
func healthcheck(ctx context.Context, args []string) error {
	path, _, err := configFlag(args)
	if err != nil {
		return err
	}
	addr := strings.TrimSpace(os.Getenv("QUARRY_ADDR"))
	if addr == "" && path != "" {
		cfg, err := config.Read(path)
		if err != nil {
			return err
		}
		addr = cfg.Server.Addr
	}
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
		return errors.New("usage: quarry token create [--config file] -kind admin|service|user|connector [-principal email] [-source id] [-sources ids or names] [-expires 90d or 2027-03-31] [-label text]")
	}
	fs := flag.NewFlagSet("token create", flag.ContinueOnError)
	cfgPath := fs.String("config", os.Getenv(config.FileEnv), "the settings file")
	kind := fs.String("kind", "", "admin, service, user or connector")
	principal := fs.String("principal", "", "the person, for user tokens")
	source := fs.String("source", "", "the push source, for connector tokens")
	sources := fs.String("sources", "", "comma-separated source ids or exact names a service or user token is limited to")
	label := fs.String("label", "", "a note on what the token is for")
	var until *time.Time
	fs.Func("expires", "when the token stops working: a number of days (90d), a date (the start of that day, UTC) or an RFC 3339 time; never without it", func(s string) error {
		at, err := model.ParseExpiry(s, time.Now())
		until = &at
		return err
	})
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
	a, err := open(ctx, *cfgPath, false)
	if err != nil {
		return err
	}
	defer a.close()
	if k == model.Connector {
		src, err := a.store.GetSource(ctx, a.cfg.Server.Tenant, *source)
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
		all, err := a.store.ListSources(ctx, a.cfg.Server.Tenant)
		if err != nil {
			return err
		}
		var unmatched string
		if scope, unmatched = model.ExactSources(all, strings.Split(*sources, ",")); unmatched != "" {
			return fmt.Errorf("no source with the id or exact name %q", unmatched)
		}
	}
	_, secret, err := a.store.CreateToken(ctx, model.Token{TenantID: a.cfg.Server.Tenant, Kind: k, Principal: *principal, SourceID: *source, Sources: scope, Label: *label, ExpiresAt: until})
	if err != nil {
		return err
	}
	fmt.Println(secret)
	return nil
}
