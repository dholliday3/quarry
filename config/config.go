// Package config reads Quarry's settings from the environment.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL  string
	DatabaseConn int32
	Addr         string
	Tenant       string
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

	// Search is "postgres" or "typesense".
	Search           string
	RequireBM25      bool
	TypesenseURL     string
	TypesenseKey     string
	TypesenseCollect string
	RerankProvider   string
	RerankKey        string
	RerankModel      string
	RerankURL        string
	SyncInterval     time.Duration
	SyncWorkers      int
	// SearchLogDays keeps each search this many days; 0 (the default)
	// keeps no log and deletes any kept before.
	SearchLogDays     int
	AllowCustomEndpts bool
	LogLevel          string
}

// FromEnv reads QUARRY_* variables. Every setting is listed in the README.
func FromEnv() (Config, error) {
	c := Config{
		DatabaseURL:             os.Getenv("QUARRY_DATABASE_URL"),
		Addr:                    env("QUARRY_ADDR", "127.0.0.1:7700"),
		Tenant:                  env("QUARRY_TENANT", "default"),
		AdminToken:              os.Getenv("QUARRY_ADMIN_TOKEN"),
		MasterKey:               os.Getenv("QUARRY_MASTER_KEY"),
		FilesRoot:               os.Getenv("QUARRY_FILES_ROOT"),
		EmbeddingsURL:           os.Getenv("QUARRY_EMBEDDINGS_URL"),
		EmbeddingsKey:           os.Getenv("QUARRY_EMBEDDINGS_KEY"),
		EmbeddingsModel:         os.Getenv("QUARRY_EMBEDDINGS_MODEL"),
		EmbeddingsQueryPrefix:   os.Getenv("QUARRY_EMBEDDINGS_QUERY_PREFIX"),
		EmbeddingsPassagePrefix: os.Getenv("QUARRY_EMBEDDINGS_PASSAGE_PREFIX"),
		Search:                  env("QUARRY_SEARCH", "postgres"),
		TypesenseURL:            os.Getenv("QUARRY_TYPESENSE_URL"),
		TypesenseKey:            os.Getenv("QUARRY_TYPESENSE_KEY"),
		TypesenseCollect:        os.Getenv("QUARRY_TYPESENSE_COLLECTION"),
		RerankProvider:          os.Getenv("QUARRY_RERANK_PROVIDER"),
		RerankKey:               os.Getenv("QUARRY_RERANK_KEY"),
		RerankModel:             os.Getenv("QUARRY_RERANK_MODEL"),
		RerankURL:               os.Getenv("QUARRY_RERANK_URL"),
		LogLevel:                env("QUARRY_LOG_LEVEL", "info"),
	}
	var err error
	ints := []struct {
		name string
		dst  *int
		def  int
	}{{"QUARRY_HASH_DIMS", &c.HashDims, 256}, {"QUARRY_SYNC_WORKERS", &c.SyncWorkers, 2}, {"QUARRY_SEARCH_LOG_DAYS", &c.SearchLogDays, 0}}
	for _, i := range ints {
		if *i.dst, err = intEnv(i.name, i.def); err != nil {
			return c, err
		}
	}
	conns, err := intEnv("QUARRY_DATABASE_POOL_SIZE", 10)
	if err != nil {
		return c, err
	}
	c.DatabaseConn = int32(conns)
	secs, err := intEnv("QUARRY_SYNC_INTERVAL_SECS", 900)
	if err != nil {
		return c, err
	}
	c.SyncInterval = time.Duration(secs) * time.Second
	if c.MinSimilarity, err = floatEnv("QUARRY_MIN_SIMILARITY", 0); err != nil {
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
	if c.DatabaseURL == "" {
		return fmt.Errorf("QUARRY_DATABASE_URL is required")
	}
	switch c.Search {
	case "postgres":
	case "typesense":
		if c.TypesenseURL == "" || c.TypesenseKey == "" {
			return fmt.Errorf("QUARRY_SEARCH=typesense needs QUARRY_TYPESENSE_URL and QUARRY_TYPESENSE_KEY")
		}
	default:
		return fmt.Errorf("QUARRY_SEARCH must be postgres or typesense, not %q", c.Search)
	}
	if (c.EmbeddingsURL == "") != (c.EmbeddingsModel == "") {
		return fmt.Errorf("set both QUARRY_EMBEDDINGS_URL and QUARRY_EMBEDDINGS_MODEL, or neither for the offline hashing embedder")
	}
	if c.MinSimilarity < 0 || c.MinSimilarity >= 1 {
		return fmt.Errorf("QUARRY_MIN_SIMILARITY must be at least 0 and below 1")
	}
	if c.AdminToken != "" && len(c.AdminToken) < 24 {
		return fmt.Errorf("QUARRY_ADMIN_TOKEN must be at least 24 characters")
	}
	return nil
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
