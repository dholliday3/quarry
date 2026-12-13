//! Rerankers: a second, slower model that reorders the top candidates.
//!
//! Optional. Hybrid search alone is good; a cross-encoder reranker is
//! better at telling a passage that answers the question from one that only
//! shares its words. The API reranker speaks the three common shapes
//! (Cohere, Voyage, Jina); anything else can implement [`Reranker`].

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use serde::Deserialize;
use std::time::Duration;

#[async_trait]
pub trait Reranker: Send + Sync {
    /// One relevance score per document, in the documents' order.
    async fn rerank(&self, query: &str, documents: &[String]) -> Result<Vec<f32>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Provider {
    Cohere,
    Voyage,
    Jina,
}

impl Provider {
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "cohere" => Ok(Provider::Cohere),
            "voyage" | "voyageai" => Ok(Provider::Voyage),
            "jina" => Ok(Provider::Jina),
            other => bail!("unknown rerank provider {other}; expected cohere, voyage or jina"),
        }
    }

    pub fn default_url(self) -> &'static str {
        match self {
            Provider::Cohere => "https://api.cohere.com/v2/rerank",
            Provider::Voyage => "https://api.voyageai.com/v1/rerank",
            Provider::Jina => "https://api.jina.ai/v1/rerank",
        }
    }

    pub fn default_model(self) -> &'static str {
        match self {
            Provider::Cohere => "rerank-v3.5",
            Provider::Voyage => "rerank-2",
            Provider::Jina => "jina-reranker-v2-base-multilingual",
        }
    }
}

pub struct ApiReranker {
    client: reqwest::Client,
    provider: Provider,
    url: String,
    model: String,
    api_key: String,
}

#[derive(Deserialize)]
struct RerankResponse {
    #[serde(default)]
    results: Vec<Scored>,
    #[serde(default)]
    data: Vec<Scored>,
}

#[derive(Deserialize)]
struct Scored {
    index: usize,
    relevance_score: f32,
}

impl ApiReranker {
    pub fn new(
        provider: Provider,
        url: Option<String>,
        model: Option<String>,
        api_key: String,
    ) -> Result<Self> {
        Ok(ApiReranker {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .build()?,
            url: url.unwrap_or_else(|| provider.default_url().to_string()),
            model: model.unwrap_or_else(|| provider.default_model().to_string()),
            provider,
            api_key,
        })
    }
}

#[async_trait]
impl Reranker for ApiReranker {
    async fn rerank(&self, query: &str, documents: &[String]) -> Result<Vec<f32>> {
        if documents.is_empty() {
            return Ok(Vec::new());
        }
        let n = documents.len();
        let body = match self.provider {
            Provider::Voyage => {
                serde_json::json!({ "model": self.model, "query": query, "documents": documents, "top_k": n })
            }
            Provider::Cohere | Provider::Jina => {
                serde_json::json!({ "model": self.model, "query": query, "documents": documents, "top_n": n })
            }
        };
        let resp = self
            .client
            .post(&self.url)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .context("rerank request")?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            bail!(
                "rerank endpoint returned {status}: {}",
                crate::util::truncate_bytes(&text, 300)
            );
        }
        let parsed: RerankResponse = resp.json().await.context("rerank response")?;
        let scored = if parsed.results.is_empty() {
            parsed.data
        } else {
            parsed.results
        };
        let mut scores = vec![f32::NEG_INFINITY; n];
        for s in scored {
            *scores
                .get_mut(s.index)
                .ok_or_else(|| anyhow!("rerank returned index {} for {n} documents", s.index))? =
                s.relevance_score;
        }
        Ok(scores)
    }
}
