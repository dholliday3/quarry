// Package config reads Quarry's settings from the environment.
package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dholliday3/quarry/rerank"
)

// DefaultAddr is where the server listens unless QUARRY_ADDR says
// otherwise.
const DefaultAddr = "127.0.0.1:7700"

// maxPoolSize bounds QUARRY_DATABASE_POOL_SIZE, which is passed on as an
// int32.
const maxPoolSize = 10000

type Config struct {
	DatabaseURL  string
	DatabaseConn int32
	// SQLitePath is the database file when DatabaseURL is a sqlite: or
	// file: URL (the small tier, see docs/sqlite-tier.md); empty for
	// Postgres.
	SQLitePath string
	Addr       string
	Tenant     string
	// AdminToken, when set, is imported as an admin token on start.
	AdminToken string
	MasterKey  string
	FilesRoot  string

	EmbeddingsURL           string
	EmbeddingsKey           string
	EmbeddingsModel         string
	EmbeddingsQueryPrefix   string
	EmbeddingsPassagePrefix string
	MinSimilarity           float64
	HashDims                int
	// EmbeddingsConcurrency is how many embedding requests run at once.
	EmbeddingsConcurrency int
	// QueryCacheSize is how many query embeddings are kept (0: none);
	// QueryCacheTTL how long each is kept.
	QueryCacheSize int
	QueryCacheTTL  time.Duration

	RequireBM25 bool
	// Fusion and HybridAlpha: how hybrid search merges keyword and vector
	// results (search.Fusion), and the vector weight in score fusion.
	Fusion      string
	HybridAlpha float64
	// AssistURL, AssistModel and AssistKey set the chat model (any
	// OpenAI-compatible endpoint) for LLM-assisted search.
	AssistURL, AssistModel, AssistKey string
	// AssistConcurrency caps assisted searches running at once.
	AssistConcurrency int
	RerankProvider    string
	RerankKey         string
	RerankModel       string
	RerankURL         string
	SyncInterval      time.Duration
	SyncWorkers       int
	// SearchLogDays keeps each search this many days; 0 (the default)
	// keeps no log and deletes any kept before.
	SearchLogDays     int
	AllowCustomEndpts bool
	LogLevel          string
}

// FromEnv reads QUARRY_* variables. Every setting is listed in the README.
func FromEnv() (Config, error) {
	c := Config{
		DatabaseURL:             strings.TrimSpace(os.Getenv("QUARRY_DATABASE_URL")),
		Addr:                    env("QUARRY_ADDR", DefaultAddr),
		Tenant:                  env("QUARRY_TENANT", "default"),
		AdminToken:              os.Getenv("QUARRY_ADMIN_TOKEN"),
		MasterKey:               os.Getenv("QUARRY_MASTER_KEY"),
		FilesRoot:               os.Getenv("QUARRY_FILES_ROOT"),
		EmbeddingsURL:           strings.TrimSpace(os.Getenv("QUARRY_EMBEDDINGS_URL")),
		EmbeddingsKey:           os.Getenv("QUARRY_EMBEDDINGS_KEY"),
		EmbeddingsModel:         os.Getenv("QUARRY_EMBEDDINGS_MODEL"),
		EmbeddingsQueryPrefix:   os.Getenv("QUARRY_EMBEDDINGS_QUERY_PREFIX"),
		EmbeddingsPassagePrefix: os.Getenv("QUARRY_EMBEDDINGS_PASSAGE_PREFIX"),
		RerankProvider:          os.Getenv("QUARRY_RERANK_PROVIDER"),
		AssistURL:               strings.TrimSpace(os.Getenv("QUARRY_ASSIST_URL")),
		AssistModel:             strings.TrimSpace(os.Getenv("QUARRY_ASSIST_MODEL")),
		AssistKey:               os.Getenv("QUARRY_ASSIST_KEY"),
		RerankKey:               os.Getenv("QUARRY_RERANK_KEY"),
		RerankModel:             os.Getenv("QUARRY_RERANK_MODEL"),
		RerankURL:               strings.TrimSpace(os.Getenv("QUARRY_RERANK_URL")),
		LogLevel:                env("QUARRY_LOG_LEVEL", "info"),
	}
	var err error
	ints := []struct {
		name string
		dst  *int
		def  int
	}{{"QUARRY_HASH_DIMS", &c.HashDims, 256}, {"QUARRY_EMBEDDINGS_CONCURRENCY", &c.EmbeddingsConcurrency, 4}, {"QUARRY_QUERY_CACHE_SIZE", &c.QueryCacheSize, 2000}, {"QUARRY_ASSIST_CONCURRENCY", &c.AssistConcurrency, 4}, {"QUARRY_SYNC_WORKERS", &c.SyncWorkers, 2}, {"QUARRY_SEARCH_LOG_DAYS", &c.SearchLogDays, 0}}
	for _, i := range ints {
		if *i.dst, err = intEnv(i.name, i.def); err != nil {
			return c, err
		}
	}
	conns, err := intEnv("QUARRY_DATABASE_POOL_SIZE", 10)
	if err != nil {
		return c, err
	}
	if conns > maxPoolSize {
		return c, fmt.Errorf("QUARRY_DATABASE_POOL_SIZE must be at most %d", maxPoolSize)
	}
	c.DatabaseConn = int32(conns)
	if c.SQLitePath, err = SQLitePath(c.DatabaseURL); err != nil {
		return c, err
	}
	if c.SQLitePath != "" {
		// An absolute path, so the server and the CLI open the same file
		// from any directory, and the logs say which.
		if c.SQLitePath, err = filepath.Abs(c.SQLitePath); err != nil {
			return c, fmt.Errorf("QUARRY_DATABASE_URL: %w", err)
		}
		if strings.TrimSpace(os.Getenv("QUARRY_DATABASE_POOL_SIZE")) == "" {
			c.DatabaseConn = 0 // the SQLite default: a few read connections
		}
	}
	secs, err := intEnv("QUARRY_SYNC_INTERVAL_SECS", 900)
	if err != nil {
		return c, err
	}
	if secs == 0 {
		// The runner would read 0 as its own default, 15 minutes; say so
		// rather than quietly sync on another schedule than the one set.
		return c, fmt.Errorf("QUARRY_SYNC_INTERVAL_SECS must be 1 or more; scheduled syncs cannot be turned off, only spaced out")
	}
	c.SyncInterval = time.Duration(secs) * time.Second
	if c.MinSimilarity, err = floatEnv("QUARRY_MIN_SIMILARITY", 0); err != nil {
		return c, err
	}
	ttl, err := intEnv("QUARRY_QUERY_CACHE_TTL_SECS", 3600)
	if err != nil {
		return c, err
	}
	if ttl < 0 || c.QueryCacheSize < 0 {
		return c, fmt.Errorf("QUARRY_QUERY_CACHE_SIZE and QUARRY_QUERY_CACHE_TTL_SECS must be 0 or more")
	}
	c.QueryCacheTTL = time.Duration(ttl) * time.Second
	c.Fusion = os.Getenv("QUARRY_FUSION")
	if c.HybridAlpha, err = floatEnv("QUARRY_HYBRID_ALPHA", 0.5); err != nil {
		return c, err
	}
	if c.RequireBM25, err = boolEnv("QUARRY_SEARCH_REQUIRE_BM25", false); err != nil {
		return c, err
	}
	if c.AllowCustomEndpts, err = boolEnv("QUARRY_ALLOW_CUSTOM_ENDPOINTS", false); err != nil {
		return c, err
	}
	return c, c.validate()
}

func (c Config) validate() error {
	if (c.AssistURL == "") != (c.AssistModel == "") || (c.AssistKey != "" && c.AssistURL == "") {
		return fmt.Errorf("set both QUARRY_ASSIST_URL and QUARRY_ASSIST_MODEL (and QUARRY_ASSIST_KEY if it needs one), or none")
	}
	if err := httpURL("QUARRY_ASSIST_URL", c.AssistURL, "https://api.openai.com/v1"); err != nil {
		return err
	}
	if c.AssistURL != "" && c.AssistConcurrency < 1 {
		return fmt.Errorf("QUARRY_ASSIST_CONCURRENCY must be 1 or more")
	}
	if c.EmbeddingsConcurrency < 1 {
		return fmt.Errorf("QUARRY_EMBEDDINGS_CONCURRENCY must be 1 or more")
	}
	if c.HashDims < 1 {
		return fmt.Errorf("QUARRY_HASH_DIMS must be 1 or more")
	}
	if c.DatabaseURL == "" {
		return fmt.Errorf("QUARRY_DATABASE_URL is required")
	}
	// Typesense was removed; an install still asking for it should hear so
	// rather than quietly search in Postgres.
	if s := os.Getenv("QUARRY_SEARCH"); s != "" && s != "postgres" {
		return fmt.Errorf("QUARRY_SEARCH=%s is no longer supported: Quarry searches in its database (Postgres or SQLite); unset QUARRY_SEARCH and the QUARRY_TYPESENSE_* settings", s)
	}
	if (c.EmbeddingsURL == "") != (c.EmbeddingsModel == "") || (c.EmbeddingsKey != "" && c.EmbeddingsURL == "") {
		return fmt.Errorf("set both QUARRY_EMBEDDINGS_URL and QUARRY_EMBEDDINGS_MODEL (and QUARRY_EMBEDDINGS_KEY if it needs one), or none for the offline hashing embedder")
	}
	if err := httpURL("QUARRY_EMBEDDINGS_URL", c.EmbeddingsURL, "https://api.openai.com/v1"); err != nil {
		return err
	}
	if c.RerankProvider == "" && (c.RerankURL != "" || c.RerankKey != "" || c.RerankModel != "") {
		return fmt.Errorf("QUARRY_RERANK_URL, _KEY and _MODEL need QUARRY_RERANK_PROVIDER")
	}
	if _, known := rerank.Providers[c.RerankProvider]; c.RerankProvider != "" && !known && c.RerankURL == "" {
		return fmt.Errorf("QUARRY_RERANK_PROVIDER must be cohere, voyage or jina, or set QUARRY_RERANK_URL")
	}
	if err := httpURL("QUARRY_RERANK_URL", c.RerankURL, "https://api.cohere.com/v2"); err != nil {
		return err
	}
	if c.MinSimilarity < 0 || c.MinSimilarity >= 1 {
		return fmt.Errorf("QUARRY_MIN_SIMILARITY must be at least 0 and below 1")
	}
	if c.HybridAlpha <= 0 || c.HybridAlpha > 1 {
		return fmt.Errorf("QUARRY_HYBRID_ALPHA must be above 0 and at most 1")
	}
	if c.AdminToken != "" && len(c.AdminToken) < 24 {
		return fmt.Errorf("QUARRY_ADMIN_TOKEN must be at least 24 characters")
	}
	return nil
}

// httpURL checks that an endpoint setting, when set, is an http(s) URL
// with a host, so a typo fails at start rather than at the first request.
func httpURL(name, value, example string) error {
	if value == "" {
		return nil
	}
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return fmt.Errorf("%s must be an http(s) URL, such as %s", name, example)
	}
	return nil
}

// SQLitePath returns the file a sqlite: or file: database URL names, and
// "" for any other URL (Postgres). sqlite:///srv/quarry.db is the absolute
// path /srv/quarry.db; sqlite:quarry.db and sqlite:data/quarry.db are
// relative to the working directory; sqlite:///C:/data/quarry.db is
// C:/data/quarry.db on Windows. file: URLs are read the same way, and the
// scheme in any case.
func SQLitePath(dbURL string) (string, error) {
	scheme, rest, ok := strings.Cut(dbURL, ":")
	scheme = strings.ToLower(scheme)
	if !ok || (scheme != "sqlite" && scheme != "file") {
		return "", nil
	}
	bad := fmt.Errorf("QUARRY_DATABASE_URL %q: give a SQLite file as %s:///absolute/path.db or %s:relative/path.db", dbURL, scheme, scheme)
	if strings.ContainsAny(rest, "?#") {
		return "", bad // SQLite options such as mode=memory are not supported
	}
	if strings.HasPrefix(rest, "//") {
		host, path, _ := strings.Cut(rest[2:], "/")
		if host != "" && host != "localhost" {
			return "", bad
		}
		rest = "/" + path
	}
	path, err := url.PathUnescape(rest)
	if err != nil || path == "" || path == "/" || path == ":memory:" {
		return "", bad
	}
	if isDrive(path) {
		path = path[1:] // /C:/data/q.db is C:/data/q.db
	}
	return path, nil
}

// isDrive says whether path is a Windows drive path after a URL's slash:
// /C:/ or /C:\.
func isDrive(path string) bool {
	return len(path) >= 4 && path[0] == '/' && path[2] == ':' && (path[3] == '/' || path[3] == '\\') &&
		('a' <= path[1]|0x20 && path[1]|0x20 <= 'z')
}

func env(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

func intEnv(name string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a whole number, not %q", name, v)
	}
	return n, nil
}

func floatEnv(name string, def float64) (float64, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a number, not %q", name, v)
	}
	return f, nil
}

func boolEnv(name string, def bool) (bool, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false, not %q", name, v)
	}
	return b, nil
}
