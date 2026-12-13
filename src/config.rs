use std::path::PathBuf;
use std::time::Duration;

/// Runtime settings, read from `QUARRY_*` environment variables.
#[derive(Clone, Debug)]
pub struct Config {
    /// Postgres connection URL. When set, Postgres holds everything (records,
    /// sync state and the search index); otherwise SQLite and a local index
    /// live in `data_dir`.
    pub database_url: Option<String>,
    /// The admin token of the first workspace, created on first start; a
    /// random one is printed when unset. For automated setups.
    pub admin_token: Option<String>,
    /// Postgres connections per process.
    pub database_pool_size: usize,
    pub data_dir: PathBuf,
    pub addr: String,
    /// How often each source is synced.
    pub sync_interval: Duration,
    /// OpenAI-compatible embeddings endpoint, such as `https://api.openai.com/v1`.
    pub embeddings_url: Option<String>,
    pub embeddings_model: String,
    pub embeddings_key: Option<String>,
    /// Vector matches below this cosine similarity are dropped.
    pub min_similarity: f32,
    /// `cohere`, `voyage` or `jina`; no reranking when unset.
    pub rerank_provider: Option<String>,
    pub rerank_url: Option<String>,
    pub rerank_model: Option<String>,
    pub rerank_key: Option<String>,
    /// 32-byte key as 64 hex characters, for encrypting stored secrets.
    pub master_key: Option<String>,
    /// Passages per workspace above which the HNSW index is used.
    pub hnsw_threshold: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            database_url: None,
            admin_token: None,
            database_pool_size: 16,
            data_dir: PathBuf::from("./data"),
            addr: "127.0.0.1:7700".into(),
            sync_interval: Duration::from_secs(900),
            embeddings_url: None,
            embeddings_model: "text-embedding-3-small".into(),
            embeddings_key: None,
            min_similarity: 0.25,
            rerank_provider: None,
            rerank_url: None,
            rerank_model: None,
            rerank_key: None,
            master_key: None,
            hnsw_threshold: crate::index::local::vector::DEFAULT_HNSW_THRESHOLD,
        }
    }
}

impl Config {
    pub fn from_env() -> Self {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let d = Config::default();
        Config {
            database_url: var("QUARRY_DATABASE_URL"),
            admin_token: var("QUARRY_ADMIN_TOKEN"),
            database_pool_size: var("QUARRY_DATABASE_POOL_SIZE")
                .and_then(|v| v.parse().ok())
                .unwrap_or(d.database_pool_size),
            data_dir: var("QUARRY_DATA").map(PathBuf::from).unwrap_or(d.data_dir),
            addr: var("QUARRY_ADDR").unwrap_or(d.addr),
            sync_interval: var("QUARRY_SYNC_INTERVAL_SECS")
                .and_then(|v| v.parse().ok())
                .map(Duration::from_secs)
                .unwrap_or(d.sync_interval),
            embeddings_url: var("QUARRY_EMBEDDINGS_URL"),
            embeddings_model: var("QUARRY_EMBEDDINGS_MODEL").unwrap_or(d.embeddings_model),
            embeddings_key: var("QUARRY_EMBEDDINGS_KEY"),
            min_similarity: var("QUARRY_MIN_SIMILARITY")
                .and_then(|v| v.parse().ok())
                .unwrap_or(d.min_similarity),
            rerank_provider: var("QUARRY_RERANK_PROVIDER"),
            rerank_url: var("QUARRY_RERANK_URL"),
            rerank_model: var("QUARRY_RERANK_MODEL"),
            rerank_key: var("QUARRY_RERANK_KEY"),
            master_key: var("QUARRY_MASTER_KEY"),
            hnsw_threshold: var("QUARRY_HNSW_THRESHOLD")
                .and_then(|v| v.parse().ok())
                .unwrap_or(d.hnsw_threshold),
        }
    }
}
