use std::path::PathBuf;
use std::time::Duration;

/// Runtime settings, read from `QUARRY_*` environment variables.
#[derive(Clone, Debug)]
pub struct Config {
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
}

impl Config {
    pub fn from_env() -> Self {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Config {
            data_dir: var("QUARRY_DATA")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("./data")),
            addr: var("QUARRY_ADDR").unwrap_or_else(|| "127.0.0.1:7700".into()),
            sync_interval: Duration::from_secs(
                var("QUARRY_SYNC_INTERVAL_SECS")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(900),
            ),
            embeddings_url: var("QUARRY_EMBEDDINGS_URL"),
            embeddings_model: var("QUARRY_EMBEDDINGS_MODEL")
                .unwrap_or_else(|| "text-embedding-3-small".into()),
            embeddings_key: var("QUARRY_EMBEDDINGS_KEY"),
            min_similarity: var("QUARRY_MIN_SIMILARITY")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.25),
        }
    }
}
