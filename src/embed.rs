//! Embeddings: an OpenAI-compatible HTTP client, and an offline hashing
//! embedder for tests and trials with no API key.

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use serde::Deserialize;
use std::time::Duration;

pub const BATCH: usize = 64;

#[async_trait]
pub trait Embedder: Send + Sync {
    /// Recorded on every passage, so a model change can trigger a re-embed.
    fn model(&self) -> &str;
    /// Vector matches below this cosine similarity are dropped: a vector
    /// index always returns its nearest passages, related or not.
    fn min_similarity(&self) -> f32;
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>>;
}

pub fn normalize(v: &mut [f32]) {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        v.iter_mut().for_each(|x| *x /= norm);
    }
}

/// Feature hashing over lowercase words and word pairs. Deterministic, offline,
/// and good enough to exercise the pipeline; not a semantic model.
pub struct HashEmbedder {
    dims: usize,
}

impl HashEmbedder {
    pub fn new(dims: usize) -> Self {
        HashEmbedder { dims }
    }

    fn fnv1a(s: &str) -> u64 {
        let mut h: u64 = 0xcbf29ce484222325;
        for b in s.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }

    pub fn embed_one(&self, text: &str) -> Vec<f32> {
        let words: Vec<String> = text
            .split(|c: char| !c.is_alphanumeric())
            .filter(|w| !w.is_empty())
            .map(|w| w.to_lowercase())
            .collect();
        let mut v = vec![0f32; self.dims];
        let mut add = |feature: &str, weight: f32| {
            let h = Self::fnv1a(feature);
            let idx = (h % self.dims as u64) as usize;
            let sign = if (h >> 63) == 0 { 1.0 } else { -1.0 };
            v[idx] += sign * weight;
        };
        for w in &words {
            add(w, 1.0);
        }
        for pair in words.windows(2) {
            add(&format!("{} {}", pair[0], pair[1]), 0.5);
        }
        normalize(&mut v);
        v
    }
}

#[async_trait]
impl Embedder for HashEmbedder {
    fn model(&self) -> &str {
        "quarry-hash-v1"
    }
    fn min_similarity(&self) -> f32 {
        0.15
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| self.embed_one(t)).collect())
    }
}

/// Any endpoint that speaks OpenAI's `POST /embeddings`: OpenAI, Vercel AI
/// Gateway, Azure OpenAI's compatible route, Ollama, LM Studio, vLLM.
pub struct OpenAiEmbedder {
    client: reqwest::Client,
    base_url: String,
    model: String,
    api_key: Option<String>,
    min_similarity: f32,
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingItem>,
}

#[derive(Deserialize)]
struct EmbeddingItem {
    index: usize,
    embedding: Vec<f32>,
}

impl OpenAiEmbedder {
    /// `min_similarity` depends on the model; 0.25 suits OpenAI's
    /// text-embedding-3 models, where unrelated text scores about 0.1.
    pub fn new(
        base_url: &str,
        model: &str,
        api_key: Option<String>,
        min_similarity: f32,
    ) -> Result<Self> {
        Ok(OpenAiEmbedder {
            min_similarity,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()?,
            base_url: base_url.trim_end_matches('/').to_string(),
            model: model.to_string(),
            api_key,
        })
    }

    async fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let mut attempt = 0;
        loop {
            let mut req = self
                .client
                .post(format!("{}/embeddings", self.base_url))
                .json(&serde_json::json!({ "model": self.model, "input": texts }));
            if let Some(key) = &self.api_key {
                req = req.bearer_auth(key);
            }
            let resp = req.send().await.context("embeddings request")?;
            let status = resp.status();
            if (status.as_u16() == 429 || status.is_server_error()) && attempt < 3 {
                attempt += 1;
                let wait = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(1 << attempt);
                tokio::time::sleep(Duration::from_secs(wait.min(30))).await;
                continue;
            }
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                bail!(
                    "embeddings endpoint returned {status}: {}",
                    crate::util::truncate_bytes(&body, 300)
                );
            }
            let mut parsed: EmbeddingResponse = resp.json().await.context("embeddings response")?;
            if parsed.data.len() != texts.len() {
                return Err(anyhow!(
                    "embeddings endpoint returned {} vectors for {} inputs",
                    parsed.data.len(),
                    texts.len()
                ));
            }
            parsed.data.sort_by_key(|d| d.index);
            return Ok(parsed
                .data
                .into_iter()
                .map(|d| {
                    let mut v = d.embedding;
                    normalize(&mut v);
                    v
                })
                .collect());
        }
    }
}

#[async_trait]
impl Embedder for OpenAiEmbedder {
    fn model(&self) -> &str {
        &self.model
    }
    fn min_similarity(&self) -> f32 {
        self.min_similarity
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let mut out = Vec::with_capacity(texts.len());
        for batch in texts.chunks(BATCH) {
            out.extend(self.embed_batch(batch).await?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cos(a: &[f32], b: &[f32]) -> f32 {
        a.iter().zip(b).map(|(x, y)| x * y).sum()
    }

    #[test]
    fn hash_embedder_is_deterministic_and_lexical() {
        let e = HashEmbedder::new(256);
        let a = e.embed_one("refund policy for annual plans");
        assert_eq!(a, e.embed_one("refund policy for annual plans"));
        let near = e.embed_one("what is the refund policy");
        let far = e.embed_one("office wifi password rotation");
        assert!(cos(&a, &near) > cos(&a, &far));
    }
}
