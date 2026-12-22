package config

// Config is every setting, grouped as in the settings file. Each leaf
// field names its file key (yaml), its environment variable (env) and its
// built-in default (default); secret marks values that are redacted when
// shown and that make a readable settings file worth a warning.
//
// This struct is the one list of settings: the loader, `quarry settings`,
// the test that keeps docs/settings.md in step, and the example file all
// walk it. Add a setting here and the test says where else it must go.
type Config struct {
	Server     Server     `yaml:"server"`
	Database   Database   `yaml:"database"`
	Auth       Auth       `yaml:"auth"`
	Embeddings Embeddings `yaml:"embeddings"`
	Search     Search     `yaml:"search"`
	Changes    Changes    `yaml:"changes"`
	Assist     Assist     `yaml:"assist"`
	Rerank     Rerank     `yaml:"rerank"`
	Sync       Sync       `yaml:"sync"`
	Limits     Limits     `yaml:"limits"`
	Fetch      Fetch      `yaml:"fetch"`
	Parse      Parse      `yaml:"parse"`
	Access     Access     `yaml:"access"`
	Connectors Connectors `yaml:"connectors"`

	// SQLitePath is the database file when Database.URL is a sqlite: or
	// file: URL (the small tier, see docs/sqlite-tier.md); empty for
	// Postgres. Worked out from the URL, not set.
	SQLitePath string `yaml:"-"`
	// File is the settings file read, if any.
	File string `yaml:"-"`
	// Sources says where each setting's value came from, by file key:
	// SourceDefault, SourceFile or SourceEnv; for a value taken from a
	// setting's older name, "via " and that name's key.
	Sources map[string]string `yaml:"-"`
	// Notes are things worth a warning at start that are not errors:
	// unknown QUARRY_* variables, a readable file holding secrets.
	Notes []string `yaml:"-"`
}

type Server struct {
	Addr              string `yaml:"addr" env:"QUARRY_ADDR" default:"127.0.0.1:7700"`
	Tenant            string `yaml:"tenant" env:"QUARRY_TENANT" default:"default"`
	LogLevel          string `yaml:"log_level" env:"QUARRY_LOG_LEVEL" default:"info"`
	ShutdownGraceSecs int    `yaml:"shutdown_grace_secs" env:"QUARRY_SHUTDOWN_GRACE_SECS" default:"5"`
}

type Database struct {
	URL      string `yaml:"url" env:"QUARRY_DATABASE_URL" default:"" secret:"url"`
	PoolSize int    `yaml:"pool_size" env:"QUARRY_DATABASE_POOL_SIZE" default:"10"`
}

type Auth struct {
	AdminToken string `yaml:"admin_token" env:"QUARRY_ADMIN_TOKEN" default:"" secret:"true"`
	MasterKey  string `yaml:"master_key" env:"QUARRY_MASTER_KEY" default:"" secret:"true"`
}

type Embeddings struct {
	URL               string `yaml:"url" env:"QUARRY_EMBEDDINGS_URL" default:""`
	Model             string `yaml:"model" env:"QUARRY_EMBEDDINGS_MODEL" default:""`
	Key               string `yaml:"key" env:"QUARRY_EMBEDDINGS_KEY" default:"" secret:"true"`
	QueryPrefix       string `yaml:"query_prefix" env:"QUARRY_EMBEDDINGS_QUERY_PREFIX" default:""`
	PassagePrefix     string `yaml:"passage_prefix" env:"QUARRY_EMBEDDINGS_PASSAGE_PREFIX" default:""`
	Concurrency       int    `yaml:"concurrency" env:"QUARRY_EMBEDDINGS_CONCURRENCY" default:"4"`
	QueryTimeoutSecs  int    `yaml:"query_timeout_secs" env:"QUARRY_EMBEDDINGS_QUERY_TIMEOUT_SECS" default:"5"`
	QueryCacheSize    int    `yaml:"query_cache_size" env:"QUARRY_QUERY_CACHE_SIZE" default:"2000"`
	QueryCacheTTLSecs int    `yaml:"query_cache_ttl_secs" env:"QUARRY_QUERY_CACHE_TTL_SECS" default:"3600"`
	HashDims          int    `yaml:"hash_dims" env:"QUARRY_HASH_DIMS" default:"256"`
}

type Search struct {
	Fusion              string  `yaml:"fusion" env:"QUARRY_FUSION" default:"score"`
	HybridAlpha         float64 `yaml:"hybrid_alpha" env:"QUARRY_HYBRID_ALPHA" default:"0.5"`
	MinSimilarity       float64 `yaml:"min_similarity" env:"QUARRY_MIN_SIMILARITY" default:"0"`
	RequireBM25         bool    `yaml:"require_bm25" env:"QUARRY_SEARCH_REQUIRE_BM25" default:"false"`
	DefaultLimit        int     `yaml:"default_limit" env:"QUARRY_SEARCH_DEFAULT_LIMIT" default:"10"`
	MaxLimit            int     `yaml:"max_limit" env:"QUARRY_SEARCH_MAX_LIMIT" default:"50"`
	PassagesPerDocument int     `yaml:"passages_per_document" env:"QUARRY_SEARCH_PASSAGES_PER_DOCUMENT" default:"2"`
	LogDays             int     `yaml:"log_days" env:"QUARRY_SEARCH_LOG_DAYS" default:"0"`
}

type Changes struct {
	KeepDays int `yaml:"keep_days" env:"QUARRY_CHANGES_KEEP_DAYS" default:"30"`
}

type Assist struct {
	URL                string `yaml:"url" env:"QUARRY_ASSIST_URL" default:""`
	Model              string `yaml:"model" env:"QUARRY_ASSIST_MODEL" default:""`
	Key                string `yaml:"key" env:"QUARRY_ASSIST_KEY" default:"" secret:"true"`
	Concurrency        int    `yaml:"concurrency" env:"QUARRY_ASSIST_CONCURRENCY" default:"4"`
	RequestsPerMinute  int    `yaml:"requests_per_minute" env:"QUARRY_ASSIST_REQUESTS_PER_MINUTE" default:"0"`
	RewriteTimeoutSecs int    `yaml:"rewrite_timeout_secs" env:"QUARRY_ASSIST_REWRITE_TIMEOUT_SECS" default:"8"`
	PickTimeoutSecs    int    `yaml:"pick_timeout_secs" env:"QUARRY_ASSIST_PICK_TIMEOUT_SECS" default:"20"`
	MaxCandidates      int    `yaml:"max_candidates" env:"QUARRY_ASSIST_MAX_CANDIDATES" default:"20"`
}

type Rerank struct {
	Provider    string `yaml:"provider" env:"QUARRY_RERANK_PROVIDER" default:""`
	Key         string `yaml:"key" env:"QUARRY_RERANK_KEY" default:"" secret:"true"`
	Model       string `yaml:"model" env:"QUARRY_RERANK_MODEL" default:""`
	URL         string `yaml:"url" env:"QUARRY_RERANK_URL" default:""`
	TimeoutSecs int    `yaml:"timeout_secs" env:"QUARRY_RERANK_TIMEOUT_SECS" default:"20"`
}

type Sync struct {
	IntervalSecs int `yaml:"interval_secs" env:"QUARRY_SYNC_INTERVAL_SECS" default:"900"`
	Workers      int `yaml:"workers" env:"QUARRY_SYNC_WORKERS" default:"2"`
}

type Limits struct {
	RequestsPerMinute int `yaml:"requests_per_minute" env:"QUARRY_REQUESTS_PER_MINUTE" default:"0"`
	MaxQueryBytes     int `yaml:"max_query_bytes" env:"QUARRY_MAX_QUERY_BYTES" default:"4096"`
	MaxFilterValues   int `yaml:"max_filter_values" env:"QUARRY_MAX_FILTER_VALUES" default:"50"`
	SearchBodyBytes   int `yaml:"search_body_bytes" env:"QUARRY_SEARCH_BODY_BYTES" default:"65536"`
	MaxBodyBytes      int `yaml:"max_body_bytes" env:"QUARRY_MAX_BODY_BYTES" default:"8388608"`
}

type Fetch struct {
	CacheBytes            int `yaml:"cache_bytes" env:"QUARRY_FETCH_CACHE_BYTES" default:"67108864"`
	CacheMaxDocumentBytes int `yaml:"cache_max_document_bytes" env:"QUARRY_FETCH_CACHE_MAX_DOCUMENT_BYTES" default:"262144"`
	ReaderTTLSecs         int `yaml:"reader_ttl_secs" env:"QUARRY_FETCH_READER_TTL_SECS" default:"600"`
}

type Parse struct {
	MaxFileBytes   int `yaml:"max_file_bytes" env:"QUARRY_PARSE_MAX_FILE_BYTES" default:"26214400"`
	MaxTextBytes   int `yaml:"max_text_bytes" env:"QUARRY_PARSE_MAX_TEXT_BYTES" default:"4194304"`
	PDFMemoryBytes int `yaml:"pdf_memory_bytes" env:"QUARRY_PARSE_PDF_MEMORY_BYTES" default:"1073741824"`
	PDFTimeoutSecs int `yaml:"pdf_timeout_secs" env:"QUARRY_PARSE_PDF_TIMEOUT_SECS" default:"60"`
}

type Access struct {
	ListAllSources bool `yaml:"list_all_sources" env:"QUARRY_LIST_ALL_SOURCES" default:"false"`
}

type Connectors struct {
	AllowCustomEndpoints bool        `yaml:"allow_custom_endpoints" env:"QUARRY_ALLOW_CUSTOM_ENDPOINTS" default:"false"`
	HTTPTimeoutSecs      int         `yaml:"http_timeout_secs" env:"QUARRY_CONNECTORS_HTTP_TIMEOUT_SECS" default:"120"`
	Files                Files       `yaml:"files"`
	GitHub               GitHub      `yaml:"github"`
	GoogleDrive          GoogleDrive `yaml:"google_drive"`
	Intercom             Intercom    `yaml:"intercom"`
	Slack                Slack       `yaml:"slack"`
}

type Files struct {
	Root       string   `yaml:"root" env:"QUARRY_FILES_ROOT" default:""`
	DefaultACL []string `yaml:"default_acl" env:"QUARRY_FILES_DEFAULT_ACL" default:""`
}

// The prune_hours settings say how often sources of a kind list everything
// at the source to remove what was deleted there (docs/connectors.md,
// "Deletions and pruning"). reconcile_hours is the older name on GitHub and
// Intercom: set alone it applies as prune_hours; prune_hours wins when both
// are set.

type GitHub struct {
	PruneHours     int `yaml:"prune_hours" env:"QUARRY_GITHUB_PRUNE_HOURS" default:"6"`
	ReconcileHours int `yaml:"reconcile_hours" env:"QUARRY_GITHUB_RECONCILE_HOURS" default:""`
}

type GoogleDrive struct {
	PruneHours int `yaml:"prune_hours" env:"QUARRY_GOOGLE_DRIVE_PRUNE_HOURS" default:"24"`
}

type Intercom struct {
	ConversationAccess string `yaml:"conversation_access" env:"QUARRY_INTERCOM_CONVERSATION_ACCESS" default:"assigned"`
	PruneHours         int    `yaml:"prune_hours" env:"QUARRY_INTERCOM_PRUNE_HOURS" default:"24"`
	ReconcileHours     int    `yaml:"reconcile_hours" env:"QUARRY_INTERCOM_RECONCILE_HOURS" default:""`
}

type Slack struct {
	PruneHours int `yaml:"prune_hours" env:"QUARRY_SLACK_PRUNE_HOURS" default:"168"`
}
