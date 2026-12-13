//! Search indexes. The store is the source of truth; an index holds what
//! search needs (passage text, vectors, ACL tokens) and can be rebuilt from
//! the store at any time.
//!
//! - `local`: Tantivy BM25 on disk plus an in-memory vector index (exact,
//!   then HNSW). For a single box with the SQLite store.
//! - `postgres`: full-text search and pgvector in the same Postgres database
//!   as the store, so Quarry processes keep no state of their own.
//!
//! Another engine (Typesense, OpenSearch, Vespa) fits behind the same trait.

pub mod local;
pub mod postgres;

use anyhow::Result;
use async_trait::async_trait;

use crate::model::IndexedPassage;

/// Filters every search applies before ranking.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    /// The caller's permission tokens. A passage is kept only if its ACL
    /// shares one. An empty set matches nothing.
    pub acl_tokens: Vec<String>,
    /// Only these sources, when set.
    pub sources: Option<Vec<String>>,
    /// Only documents updated at or after this Unix time.
    pub updated_after: Option<i64>,
}

#[async_trait]
pub trait SearchIndex: Send + Sync {
    /// Whether the tenant's index can serve now. When false, the engine
    /// calls `load` with every passage the store holds for the tenant.
    async fn is_loaded(&self, tenant_id: &str) -> Result<bool>;
    async fn load(&self, tenant_id: &str, passages: Vec<IndexedPassage>) -> Result<()>;

    /// Replace every passage of a document.
    async fn replace_document(
        &self,
        tenant_id: &str,
        document_id: &str,
        passages: &[IndexedPassage],
    ) -> Result<()>;
    async fn set_acl(&self, tenant_id: &str, document_id: &str, acl: &[String]) -> Result<()>;
    async fn delete_document(&self, tenant_id: &str, document_id: &str) -> Result<()>;
    /// Make writes since the last commit visible to search.
    async fn commit(&self, tenant_id: &str) -> Result<()>;

    /// Passage ids by keyword relevance, best first.
    async fn keyword(
        &self,
        tenant_id: &str,
        query: &str,
        filter: &Filter,
        limit: usize,
    ) -> Result<Vec<i64>>;
    /// (passage id, cosine similarity), most similar first.
    async fn vector(
        &self,
        tenant_id: &str,
        query: &[f32],
        filter: &Filter,
        limit: usize,
    ) -> Result<Vec<(i64, f32)>>;
}
