//! The store is the source of truth: tenants, tokens, sources and their sync
//! state, documents and passages, people and groups, secrets. Search indexes
//! are derived from it and can be rebuilt from it.
//!
//! Two implementations: Postgres for production (several Quarry processes can
//! share one database), and SQLite for a single box, development and tests.

pub mod postgres;
pub mod sqlite;

use anyhow::Result;
use async_trait::async_trait;
use std::time::Duration;

use crate::model::{
    ChunkRow, DocumentRecord, IndexedPassage, NewChunk, Source, Tenant, TokenKind, TokenRecord,
};
use crate::util::{random_hex, sha256_hex};

#[async_trait]
pub trait Store: Send + Sync {
    // ---- tenants ----
    async fn create_tenant(&self, name: &str) -> Result<Tenant>;
    async fn list_tenants(&self) -> Result<Vec<Tenant>>;
    /// A tenant by id or by name.
    async fn find_tenant(&self, id_or_name: &str) -> Result<Option<Tenant>>;

    // ---- tokens ----
    /// Store a token by its hash; the plain value is never stored.
    async fn insert_token(
        &self,
        tenant_id: &str,
        hash: &str,
        kind: TokenKind,
        principal: Option<&str>,
        label: Option<&str>,
    ) -> Result<()>;
    async fn lookup_token(&self, plain: &str) -> Result<Option<TokenRecord>>;

    /// Create a random token and return its plain value, shown once.
    async fn create_token(
        &self,
        tenant_id: &str,
        kind: TokenKind,
        principal: Option<&str>,
        label: Option<&str>,
    ) -> Result<String> {
        let plain = format!("qry_{}", random_hex(32));
        self.import_token(tenant_id, &plain, kind, principal, label)
            .await?;
        Ok(plain)
    }

    /// Store a token whose plain value the caller chose, such as one set in
    /// the environment for the first start.
    async fn import_token(
        &self,
        tenant_id: &str,
        plain: &str,
        kind: TokenKind,
        principal: Option<&str>,
        label: Option<&str>,
    ) -> Result<()> {
        if kind == TokenKind::User && principal.is_none() {
            anyhow::bail!("a user token needs the person's email");
        }
        if plain.len() < 24 {
            anyhow::bail!("a token needs at least 24 characters");
        }
        let principal = principal.map(|p| p.trim().to_lowercase());
        self.insert_token(
            tenant_id,
            &sha256_hex(plain),
            kind,
            principal.as_deref(),
            label,
        )
        .await
    }

    // ---- sources ----
    async fn create_source(
        &self,
        tenant_id: &str,
        kind: &str,
        name: &str,
        config: &serde_json::Value,
    ) -> Result<Source>;
    /// A source of the tenant by id or by name.
    async fn get_source(&self, tenant_id: &str, id_or_name: &str) -> Result<Option<Source>>;
    /// A source by id alone, for webhooks that authenticate by signature.
    async fn get_source_by_id(&self, id: &str) -> Result<Option<Source>>;
    async fn list_sources(&self, tenant_id: &str) -> Result<Vec<Source>>;
    async fn save_cursor(&self, source_id: &str, cursor: Option<&str>) -> Result<()>;

    // ---- sync coordination ----
    /// Take the source's sync lease for `owner` unless someone holds an
    /// unexpired one; clears any pending request. True when taken.
    async fn begin_sync(&self, source_id: &str, owner: &str, lease: Duration) -> Result<bool>;
    /// Extend a lease this owner holds. False when it was lost.
    async fn renew_sync(&self, source_id: &str, owner: &str, lease: Duration) -> Result<bool>;
    /// Release the lease and record the outcome.
    async fn end_sync(&self, source_id: &str, owner: &str, error: Option<&str>) -> Result<()>;
    /// Ask for a sync as soon as possible (a webhook, the API).
    async fn request_sync(&self, source_id: &str) -> Result<()>;
    /// Pulled sources whose lease is free and that were asked for, or whose
    /// last sync is older than `interval`.
    async fn due_sources(&self, interval: Duration) -> Result<Vec<Source>>;
    /// Record when documents were pushed to a push source.
    async fn record_push(&self, source_id: &str) -> Result<()>;

    // ---- documents and passages ----
    async fn get_document(&self, tenant_id: &str, id: &str) -> Result<Option<DocumentRecord>>;
    /// (document id, external id) for every document of a source.
    async fn document_ids(&self, source_id: &str) -> Result<Vec<(String, String)>>;
    async fn count_documents(&self, tenant_id: &str, source_id: Option<&str>) -> Result<i64>;
    /// Insert or replace a document and all its passages in one transaction,
    /// marked as not yet indexed. Returns the new passages' ids, in order.
    async fn replace_document(
        &self,
        doc: &DocumentRecord,
        chunks: &[NewChunk],
        model: &str,
    ) -> Result<Vec<i64>>;
    /// Change a document's ACL, marked as not yet indexed.
    async fn set_document_acl(&self, doc_id: &str, acl: &[String]) -> Result<()>;
    /// The search index has caught up with this document.
    async fn mark_indexed(&self, doc_id: &str) -> Result<()>;
    /// Documents written but not yet confirmed in the search index.
    async fn unindexed_documents(&self, tenant_id: &str) -> Result<Vec<String>>;
    async fn delete_document(&self, doc_id: &str) -> Result<()>;
    async fn chunks_for_document(&self, doc_id: &str) -> Result<Vec<ChunkRow>>;
    async fn get_chunks(&self, tenant_id: &str, ids: &[i64]) -> Result<Vec<ChunkRow>>;
    /// A document's passages as the search index takes them.
    async fn passages_for_document(&self, doc_id: &str) -> Result<Vec<IndexedPassage>>;
    /// Every passage of a tenant, for loading a search index.
    async fn passages_for_tenant(&self, tenant_id: &str) -> Result<Vec<IndexedPassage>>;

    // ---- people ----
    async fn upsert_principal(
        &self,
        tenant_id: &str,
        email: &str,
        name: Option<&str>,
    ) -> Result<()>;
    /// Replace the members `origin` (a source id, or "manual") reports for a group.
    async fn replace_group_members(
        &self,
        tenant_id: &str,
        group: &str,
        members: &[String],
        origin: &str,
    ) -> Result<()>;
    /// Replace the groups one person was given by hand.
    async fn set_manual_groups(
        &self,
        tenant_id: &str,
        email: &str,
        groups: &[String],
    ) -> Result<()>;
    async fn groups_for(&self, tenant_id: &str, email: &str) -> Result<Vec<String>>;

    // ---- secrets (sealed by the engine) ----
    async fn put_secret(&self, tenant_id: &str, name: &str, sealed: &[u8]) -> Result<()>;
    async fn get_secret(&self, tenant_id: &str, name: &str) -> Result<Option<Vec<u8>>>;
    async fn secret_names(&self, tenant_id: &str) -> Result<Vec<String>>;

    // ---- httpMemory partitions ----
    async fn bind_partition(
        &self,
        tenant_id: &str,
        partition: &str,
        email: &str,
        access: &str,
    ) -> Result<()>;
    async fn partition_email(&self, tenant_id: &str, partition: &str) -> Result<Option<String>>;
}
