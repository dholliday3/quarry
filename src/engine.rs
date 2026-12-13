//! The engine ties the store, the search index, the embedder and the
//! reranker together. It ingests documents (hash, chunk, embed, store, index),
//! expands people to permission tokens, and runs hybrid search. It knows no
//! storage or index engine: those sit behind `Store` and `SearchIndex`.

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::acl::{self, Principal};
use crate::chunk;
use crate::config::Config;
use crate::embed::{Embedder, HashEmbedder, OpenAiEmbedder};
use crate::index::local::LocalIndex;
use crate::index::postgres::PgIndex;
use crate::index::{Filter, SearchIndex};
use crate::model::{DocumentRecord, NewChunk, Source, document_id};
use crate::rerank::{ApiReranker, Reranker};
use crate::search::{self, SearchHit, SearchRequest};
use crate::secrets::SecretBox;
use crate::store::Store;
use crate::store::postgres::PgStore;
use crate::store::sqlite::SqliteStore;
use crate::util::{new_id, sha256_hex, truncate_bytes};

/// A document as a connector or the push API hands it in.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IncomingDocument {
    pub external_id: String,
    pub title: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub author: Option<String>,
    /// Unix seconds.
    #[serde(default)]
    pub updated_at: Option<i64>,
    /// Permission tokens; see [`crate::acl`].
    pub acl: Vec<String>,
    /// A file to extract text from when `text` is empty, such as a PDF.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<IncomingFile>,
}

/// A file pushed in whole; its extension picks the extractor.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IncomingFile {
    pub name: String,
    pub content_base64: String,
}

impl IncomingDocument {
    /// The text to index: `text`, or the text extracted from `file`.
    pub fn resolved_text(&self) -> Result<String> {
        if !self.text.trim().is_empty() {
            return Ok(self.text.clone());
        }
        let Some(file) = &self.file else {
            return Ok(String::new());
        };
        use base64::Engine as _;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(file.content_base64.trim())
            .with_context(|| format!("{}: content_base64 is not valid base64", file.name))?;
        crate::parse::extract(&file.name, &bytes)?
            .ok_or_else(|| anyhow!("{}: no extractor reads this file type", file.name))
    }
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct IngestStats {
    pub indexed: usize,
    pub unchanged: usize,
    pub acl_updated: usize,
    pub deleted: usize,
}

/// A document with its full text, after a permission check.
#[derive(Clone, Debug, Serialize)]
pub struct FetchedDocument {
    #[serde(flatten)]
    pub record: DocumentRecord,
    pub source_kind: String,
    pub source_name: String,
    pub text: String,
}

pub struct Engine {
    pub store: Arc<dyn Store>,
    pub index: Arc<dyn SearchIndex>,
    embedder: Arc<dyn Embedder>,
    reranker: Option<Arc<dyn Reranker>>,
    secrets: Option<SecretBox>,
    /// Tenants whose index is loaded and caught up with the store.
    ready: Mutex<HashSet<String>>,
    /// Serialises writes per tenant within this process, so a hash check and
    /// the write that follows it are not interleaved with another batch.
    write_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Who holds sync leases taken by this process.
    pub node_id: String,
    pub sync_interval: Duration,
}

/// The parts of an engine that tests and embedders choose.
pub struct EngineOptions {
    pub sync_interval: Duration,
    pub reranker: Option<Arc<dyn Reranker>>,
    pub master_key: Option<String>,
}

impl Default for EngineOptions {
    fn default() -> Self {
        EngineOptions {
            sync_interval: Duration::from_secs(900),
            reranker: None,
            master_key: None,
        }
    }
}

impl Engine {
    /// The engine `config` describes: Postgres when `QUARRY_DATABASE_URL` is
    /// set, otherwise SQLite and a local index in the data folder.
    pub async fn open(config: &Config) -> Result<Arc<Self>> {
        let (store, index): (Arc<dyn Store>, Arc<dyn SearchIndex>) = match &config.database_url {
            Some(url) => {
                let pool = crate::pg::connect(url, config.database_pool_size)?;
                (
                    Arc::new(PgStore::new(pool.clone()).await?),
                    Arc::new(PgIndex::new(pool).await?),
                )
            }
            None => {
                std::fs::create_dir_all(&config.data_dir)
                    .with_context(|| format!("create data folder {}", config.data_dir.display()))?;
                (
                    Arc::new(SqliteStore::open(&config.data_dir.join("quarry.db"))?),
                    Arc::new(LocalIndex::new(
                        Some(config.data_dir.clone()),
                        config.hnsw_threshold,
                    )),
                )
            }
        };
        let embedder: Arc<dyn Embedder> = match &config.embeddings_url {
            Some(url) => Arc::new(OpenAiEmbedder::new(
                url,
                &config.embeddings_model,
                config.embeddings_key.clone(),
                config.min_similarity,
            )?),
            None => {
                tracing::warn!(
                    "QUARRY_EMBEDDINGS_URL is not set: using the offline hashing embedder, which is keyword-like"
                );
                Arc::new(HashEmbedder::new(384))
            }
        };
        let reranker: Option<Arc<dyn Reranker>> = match &config.rerank_provider {
            Some(provider) => {
                let key = config.rerank_key.clone().ok_or_else(|| {
                    anyhow!("QUARRY_RERANK_KEY is required with QUARRY_RERANK_PROVIDER")
                })?;
                Some(Arc::new(ApiReranker::new(
                    crate::rerank::Provider::parse(provider)?,
                    config.rerank_url.clone(),
                    config.rerank_model.clone(),
                    key,
                )?))
            }
            None => None,
        };
        let options = EngineOptions {
            sync_interval: config.sync_interval,
            reranker,
            master_key: config.master_key.clone(),
        };
        Self::new(store, index, embedder, options)
    }

    /// SQLite and the local index, all in memory; for tests and trials.
    pub fn in_memory(embedder: Arc<dyn Embedder>, options: EngineOptions) -> Result<Arc<Self>> {
        Self::new(
            Arc::new(SqliteStore::open_in_memory()?),
            Arc::new(LocalIndex::new(
                None,
                crate::index::local::vector::DEFAULT_HNSW_THRESHOLD,
            )),
            embedder,
            options,
        )
    }

    pub fn new(
        store: Arc<dyn Store>,
        index: Arc<dyn SearchIndex>,
        embedder: Arc<dyn Embedder>,
        options: EngineOptions,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Engine {
            store,
            index,
            embedder,
            reranker: options.reranker,
            secrets: options
                .master_key
                .as_deref()
                .map(SecretBox::from_hex)
                .transpose()?,
            ready: Mutex::new(HashSet::new()),
            write_locks: Mutex::new(HashMap::new()),
            node_id: new_id("node"),
            sync_interval: options.sync_interval,
        }))
    }

    // ---- secrets ----

    /// Store a secret, encrypted, for `secret:NAME` references.
    pub async fn put_secret(&self, tenant_id: &str, name: &str, value: &str) -> Result<()> {
        let b = self
            .secrets
            .as_ref()
            .ok_or_else(|| anyhow!("set QUARRY_MASTER_KEY to store secrets"))?;
        let sealed = b.seal(value, &format!("{tenant_id}/{name}"))?;
        self.store.put_secret(tenant_id, name, &sealed).await
    }

    pub fn secrets_enabled(&self) -> bool {
        self.secrets.is_some()
    }

    /// A copy of the source with every `secret:NAME` string in its config
    /// replaced by the decrypted value. The copy lives only for the sync.
    pub async fn resolve_source(&self, source: &Source) -> Result<Source> {
        fn names(v: &serde_json::Value, out: &mut Vec<String>) {
            match v {
                serde_json::Value::String(s) => {
                    if let Some(n) = s.strip_prefix("secret:") {
                        out.push(n.to_string());
                    }
                }
                serde_json::Value::Array(a) => a.iter().for_each(|x| names(x, out)),
                serde_json::Value::Object(o) => o.values().for_each(|x| names(x, out)),
                _ => {}
            }
        }
        fn replace(v: &mut serde_json::Value, values: &HashMap<String, String>) {
            match v {
                serde_json::Value::String(s) => {
                    if let Some(value) = s.strip_prefix("secret:").and_then(|n| values.get(n)) {
                        *s = value.clone();
                    }
                }
                serde_json::Value::Array(a) => a.iter_mut().for_each(|x| replace(x, values)),
                serde_json::Value::Object(o) => o.values_mut().for_each(|x| replace(x, values)),
                _ => {}
            }
        }
        let mut wanted = Vec::new();
        names(&source.config, &mut wanted);
        let mut resolved = source.clone();
        if wanted.is_empty() {
            return Ok(resolved);
        }
        let b = self.secrets.as_ref().ok_or_else(|| {
            anyhow!(
                "source uses secret:{} but QUARRY_MASTER_KEY is not set",
                wanted[0]
            )
        })?;
        let mut values = HashMap::new();
        for name in wanted {
            let sealed = self
                .store
                .get_secret(&source.tenant_id, &name)
                .await?
                .ok_or_else(|| anyhow!("no stored secret named {name}"))?;
            let value = b.open(&sealed, &format!("{}/{name}", source.tenant_id))?;
            values.insert(name, value);
        }
        replace(&mut resolved.config, &values);
        Ok(resolved)
    }

    pub fn embedder_model(&self) -> &str {
        self.embedder.model()
    }

    // ---- index readiness ----

    fn write_lock(&self, tenant_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.write_locks
            .lock()
            .expect("write locks")
            .entry(tenant_id.to_string())
            .or_default()
            .clone()
    }

    /// Load the tenant's index if this process has not, then bring it up to
    /// date with documents the store holds but the index never confirmed
    /// (a crash between the two writes, or an index that was replaced).
    pub async fn ensure_ready(&self, tenant_id: &str) -> Result<()> {
        if self.ready.lock().expect("ready lock").contains(tenant_id) {
            return Ok(());
        }
        let lock = self.write_lock(tenant_id);
        let _guard = lock.lock().await;
        if self.ready.lock().expect("ready lock").contains(tenant_id) {
            return Ok(());
        }
        if !self.index.is_loaded(tenant_id).await? {
            let passages = self.store.passages_for_tenant(tenant_id).await?;
            self.index.load(tenant_id, passages).await?;
        }
        self.reindex_pending(tenant_id).await?;
        self.ready
            .lock()
            .expect("ready lock")
            .insert(tenant_id.to_string());
        Ok(())
    }

    /// Index every document the store marks as not yet indexed. Call with
    /// the tenant's write lock held.
    async fn reindex_pending(&self, tenant_id: &str) -> Result<usize> {
        let pending = self.store.unindexed_documents(tenant_id).await?;
        for doc_id in &pending {
            let passages = self.store.passages_for_document(doc_id).await?;
            self.index
                .replace_document(tenant_id, doc_id, &passages)
                .await?;
        }
        self.index.commit(tenant_id).await?;
        for doc_id in &pending {
            self.store.mark_indexed(doc_id).await?;
        }
        if !pending.is_empty() {
            tracing::info!(
                tenant = tenant_id,
                documents = pending.len(),
                "reindexed documents the index had not confirmed"
            );
        }
        Ok(pending.len())
    }

    // ---- people ----

    /// Expand an email (or nobody) to the permission tokens they hold.
    pub async fn principal(&self, tenant_id: &str, email: Option<&str>) -> Result<Principal> {
        let Some(email) = email.map(str::trim).filter(|e| !e.is_empty()) else {
            return Ok(Principal::anonymous());
        };
        let mut p = Principal::for_email(email);
        p.tokens
            .extend(self.store.groups_for(tenant_id, email).await?);
        Ok(p)
    }

    // ---- ingest ----

    /// Index documents for a source. Unchanged text is skipped; a changed ACL
    /// alone is applied without re-embedding. Each document is written to
    /// the store first, then the index, then marked indexed, so a crash in
    /// between is repaired by `ensure_ready`.
    pub async fn upsert_documents(
        &self,
        source: &Source,
        docs: Vec<IncomingDocument>,
    ) -> Result<IngestStats> {
        let tenant_id = source.tenant_id.as_str();
        self.ensure_ready(tenant_id).await?;
        let lock = self.write_lock(tenant_id);
        let _guard = lock.lock().await;
        let mut stats = IngestStats::default();

        struct Pending {
            record: DocumentRecord,
            passages: Vec<String>,
        }
        let mut pending: Vec<Pending> = Vec::new();
        let mut written: Vec<String> = Vec::new();

        for mut d in docs {
            d.text = d.resolved_text()?;
            let id = document_id(&source.id, &d.external_id);
            let acl = acl::normalize(&d.acl);
            if acl.is_empty() {
                tracing::warn!(source = %source.id, external_id = %d.external_id, "document has an empty ACL; nobody will see it");
            }
            let title = if d.title.trim().is_empty() {
                d.external_id.clone()
            } else {
                d.title.trim().to_string()
            };
            let content_hash = sha256_hex(&format!("{title}\u{0}{}", d.text));
            let record = DocumentRecord {
                id: id.clone(),
                tenant_id: source.tenant_id.clone(),
                source_id: source.id.clone(),
                external_id: d.external_id,
                title,
                url: d.url,
                author: d.author,
                updated_at: d.updated_at,
                content_hash,
                acl,
                indexed: false,
            };
            if let Some(existing) = self.store.get_document(tenant_id, &id).await?
                && existing.content_hash == record.content_hash
            {
                if existing.acl != record.acl {
                    self.store.set_document_acl(&id, &record.acl).await?;
                    self.index.set_acl(tenant_id, &id, &record.acl).await?;
                    // Indexes that cannot change an ACL in place rebuild the passages.
                    let passages = self.store.passages_for_document(&id).await?;
                    self.index
                        .replace_document(tenant_id, &id, &passages)
                        .await?;
                    written.push(id);
                    stats.acl_updated += 1;
                } else if !existing.indexed {
                    let passages = self.store.passages_for_document(&id).await?;
                    self.index
                        .replace_document(tenant_id, &id, &passages)
                        .await?;
                    written.push(id);
                    stats.unchanged += 1;
                } else {
                    stats.unchanged += 1;
                }
                continue;
            }
            let mut passages = chunk::chunk(&record_text(&record.title, &d.text));
            if passages.is_empty() {
                passages.push(record.title.clone());
            }
            pending.push(Pending { record, passages });
        }

        // Embed every new passage of the batch together, title first so a
        // passage keeps the context of the document it came from.
        let inputs: Vec<String> = pending
            .iter()
            .flat_map(|p| {
                p.passages
                    .iter()
                    .map(move |t| format!("{}\n{}", p.record.title, t))
            })
            .collect();
        let vectors = if inputs.is_empty() {
            Vec::new()
        } else {
            self.embedder.embed(&inputs).await?
        };
        if vectors.len() != inputs.len() {
            return Err(anyhow!(
                "embedder returned {} vectors for {} passages",
                vectors.len(),
                inputs.len()
            ));
        }

        let model = self.embedder.model().to_string();
        let mut vectors = vectors.into_iter();
        for p in pending {
            let chunks: Vec<NewChunk> = p
                .passages
                .iter()
                .enumerate()
                .map(|(i, t)| NewChunk {
                    ordinal: i as i64,
                    text: t.clone(),
                    embedding: vectors.next().expect("counted above"),
                })
                .collect();
            let ids = self
                .store
                .replace_document(&p.record, &chunks, &model)
                .await?;
            let passages: Vec<crate::model::IndexedPassage> = ids
                .iter()
                .zip(chunks)
                .map(|(id, c)| crate::model::IndexedPassage {
                    chunk_id: *id,
                    document_id: p.record.id.clone(),
                    source_id: source.id.clone(),
                    title: p.record.title.clone(),
                    text: c.text,
                    updated_at: p.record.updated_at,
                    acl: p.record.acl.clone(),
                    embedding: c.embedding,
                })
                .collect();
            self.index
                .replace_document(tenant_id, &p.record.id, &passages)
                .await?;
            written.push(p.record.id);
            stats.indexed += 1;
        }
        self.index.commit(tenant_id).await?;
        for id in &written {
            self.store.mark_indexed(id).await?;
        }
        Ok(stats)
    }

    /// Remove documents by their id at the source.
    pub async fn delete_documents(
        &self,
        source: &Source,
        external_ids: &[String],
    ) -> Result<usize> {
        let ids: Vec<String> = external_ids
            .iter()
            .map(|e| document_id(&source.id, e))
            .collect();
        self.delete_by_ids(source, &ids).await
    }

    /// Remove every document of the source whose external id is not in `keep`.
    pub async fn retain_documents(&self, source: &Source, keep: &HashSet<String>) -> Result<usize> {
        self.retain_range(source, "", None, keep).await
    }

    /// Remove every document of the source whose external id lies in
    /// `from <= id < to` (unbounded above when `to` is `None`) and is not in `keep`.
    pub async fn retain_range(
        &self,
        source: &Source,
        from: &str,
        to: Option<&str>,
        keep: &HashSet<String>,
    ) -> Result<usize> {
        let stale: Vec<String> = self
            .store
            .document_ids(&source.id)
            .await?
            .into_iter()
            .filter(|(_, ext)| {
                ext.as_str() >= from && to.is_none_or(|t| ext.as_str() < t) && !keep.contains(ext)
            })
            .map(|(id, _)| id)
            .collect();
        self.delete_by_ids(source, &stale).await
    }

    async fn delete_by_ids(&self, source: &Source, ids: &[String]) -> Result<usize> {
        if ids.is_empty() {
            return Ok(0);
        }
        let tenant_id = source.tenant_id.as_str();
        self.ensure_ready(tenant_id).await?;
        let lock = self.write_lock(tenant_id);
        let _guard = lock.lock().await;
        let mut n = 0;
        for id in ids {
            if self
                .store
                .get_document(tenant_id, id)
                .await?
                .is_some_and(|d| d.source_id == source.id)
            {
                // Store first: a leftover index entry is filtered out at
                // query time because its document no longer exists.
                self.store.delete_document(id).await?;
                self.index.delete_document(tenant_id, id).await?;
                n += 1;
            }
        }
        self.index.commit(tenant_id).await?;
        Ok(n)
    }

    // ---- read ----

    /// Hybrid search over what `principal` may see.
    pub async fn search(
        &self,
        tenant_id: &str,
        principal: &Principal,
        req: &SearchRequest,
    ) -> Result<Vec<SearchHit>> {
        let limit = req
            .limit
            .unwrap_or(search::DEFAULT_LIMIT)
            .clamp(1, search::MAX_LIMIT);
        let query = req.query.trim();
        if query.is_empty() {
            return Ok(Vec::new());
        }
        self.ensure_ready(tenant_id).await?;
        let sources = self.store.list_sources(tenant_id).await?;
        let source_filter = req.sources.as_ref().map(|wanted| {
            sources
                .iter()
                .filter(|s| {
                    wanted
                        .iter()
                        .any(|w| w == &s.id || w == &s.name || w == &s.kind)
                })
                .map(|s| s.id.clone())
                .collect::<Vec<_>>()
        });
        let filter = Filter {
            acl_tokens: principal.tokens.iter().cloned().collect(),
            sources: source_filter,
            updated_after: req.updated_after,
        };
        let keyword = self
            .index
            .keyword(tenant_id, query, &filter, search::CANDIDATES)
            .await?;
        let semantic: Vec<i64> = match self.embedder.embed(&[query.to_string()]).await {
            Ok(mut v) if !v.is_empty() => self
                .index
                .vector(tenant_id, &v.remove(0), &filter, search::CANDIDATES)
                .await?
                .into_iter()
                .filter(|(_, score)| *score >= self.embedder.min_similarity())
                .map(|(id, _)| id)
                .collect(),
            Ok(_) => Vec::new(),
            Err(e) => {
                tracing::warn!(error = %e, "query embedding failed; using keyword results only");
                Vec::new()
            }
        };
        let fused = search::reciprocal_rank_fusion(&[keyword, semantic], search::RRF_K);

        let by_id: HashMap<&str, &Source> = sources.iter().map(|s| (s.id.as_str(), s)).collect();
        let mut seen_docs = HashSet::new();
        // With a reranker, gather more candidates and let it pick the order.
        let gather = if self.reranker.is_some() {
            limit.max(search::RERANK_CANDIDATES)
        } else {
            limit
        };
        // Fetch the candidate passages in one call, then walk them in fused order.
        let wanted: Vec<i64> = fused
            .iter()
            .take(search::CANDIDATES * 2)
            .map(|(id, _)| *id)
            .collect();
        let chunks: HashMap<i64, crate::model::ChunkRow> = self
            .store
            .get_chunks(tenant_id, &wanted)
            .await?
            .into_iter()
            .map(|c| (c.id, c))
            .collect();
        let mut docs: HashMap<String, Option<DocumentRecord>> = HashMap::new();
        let mut hits = Vec::new();
        for (chunk_id, score) in fused {
            if hits.len() >= gather {
                break;
            }
            let Some(chunk) = chunks.get(&chunk_id) else {
                continue; // an index entry the store no longer has
            };
            if seen_docs.contains(&chunk.document_id) {
                continue;
            }
            if !docs.contains_key(&chunk.document_id) {
                let d = self
                    .store
                    .get_document(tenant_id, &chunk.document_id)
                    .await?;
                docs.insert(chunk.document_id.clone(), d);
            }
            let Some(doc) = docs.get(&chunk.document_id).cloned().flatten() else {
                continue;
            };
            // The index already filtered; check the record too, so a stale
            // index entry can never widen access.
            if !principal.can_see(&doc.acl) {
                continue;
            }
            seen_docs.insert(doc.id.clone());
            let source = by_id.get(doc.source_id.as_str());
            // The first passage starts with the title; the hit already shows it.
            let body = if chunk.ordinal == 0 {
                chunk
                    .text
                    .strip_prefix(doc.title.as_str())
                    .map(str::trim_start)
                    .unwrap_or(&chunk.text)
            } else {
                &chunk.text
            };
            let snippet = truncate_bytes(body, search::SNIPPET_BYTES).to_string();
            hits.push(SearchHit {
                document_id: doc.id,
                chunk_id,
                title: doc.title,
                url: doc.url,
                source_id: doc.source_id.clone(),
                source_kind: source.map(|s| s.kind.clone()).unwrap_or_default(),
                source_name: source.map(|s| s.name.clone()).unwrap_or_default(),
                snippet,
                updated_at: doc.updated_at.and_then(format_unix),
                score,
            });
        }
        if let Some(reranker) = &self.reranker
            && hits.len() > 1
        {
            let docs: Vec<String> = hits
                .iter()
                .map(|h| format!("{}\n{}", h.title, h.snippet))
                .collect();
            match reranker.rerank(query, &docs).await {
                Ok(scores) if scores.len() == hits.len() => {
                    for (h, s) in hits.iter_mut().zip(scores) {
                        h.score = s;
                    }
                    hits.sort_by(|a, b| b.score.total_cmp(&a.score));
                }
                Ok(_) => tracing::warn!(
                    "reranker returned the wrong number of scores; keeping fused order"
                ),
                Err(e) => {
                    tracing::warn!(error = %format!("{e:#}"), "rerank failed; keeping fused order")
                }
            }
        }
        hits.truncate(limit);
        Ok(hits)
    }

    /// One document's full text, if `principal` may see it.
    pub async fn fetch(
        &self,
        tenant_id: &str,
        principal: &Principal,
        document_id: &str,
    ) -> Result<Option<FetchedDocument>> {
        let Some(record) = self.store.get_document(tenant_id, document_id).await? else {
            return Ok(None);
        };
        if !principal.can_see(&record.acl) {
            return Ok(None);
        }
        let source = self.store.get_source(tenant_id, &record.source_id).await?;
        let chunks = self.store.chunks_for_document(document_id).await?;
        let mut words: Vec<String> = Vec::new();
        for (i, c) in chunks.iter().enumerate() {
            let skip = if i == 0 { 0 } else { chunk::OVERLAP_WORDS };
            words.extend(c.text.split_whitespace().skip(skip).map(str::to_string));
        }
        // The first passage starts with the title (see `record_text`).
        let mut text = words.join(" ");
        if let Some(rest) = text.strip_prefix(&record.title) {
            text = rest.trim_start().to_string();
        }
        Ok(Some(FetchedDocument {
            source_kind: source.as_ref().map(|s| s.kind.clone()).unwrap_or_default(),
            source_name: source.as_ref().map(|s| s.name.clone()).unwrap_or_default(),
            record,
            text,
        }))
    }
}

/// The text that gets chunked: the title, then the body, so a document whose
/// body never repeats its title still matches a search for it.
fn record_text(title: &str, text: &str) -> String {
    format!("{title}\n{text}")
}

pub fn format_unix(secs: i64) -> Option<String> {
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}
