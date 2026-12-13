//! The engine ties the store, the indexes and the embedder together: it
//! ingests documents, expands people to permission tokens, and searches.

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use crate::acl::{self, Principal};
use crate::chunk;
use crate::config::Config;
use crate::db::{DocumentRecord, NewChunk, Source, Store, document_id};
use crate::embed::{Embedder, HashEmbedder, OpenAiEmbedder};
use crate::index::keyword::KeywordIndex;
use crate::index::vector::{TieredIndex, VectorEntry, VectorIndex};
use crate::index::{Filter, PassageEntry};
use crate::rerank::{ApiReranker, Reranker};
use crate::search::{self, SearchHit, SearchRequest};
use crate::secrets::SecretBox;
use crate::util::{sha256_hex, truncate_bytes};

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

pub struct TenantIndex {
    pub keyword: KeywordIndex,
    pub vectors: RwLock<TieredIndex>,
}

pub struct Engine {
    pub store: Arc<Store>,
    data_dir: Option<PathBuf>,
    embedder: Arc<dyn Embedder>,
    reranker: Option<Arc<dyn Reranker>>,
    secrets: Option<SecretBox>,
    hnsw_threshold: usize,
    tenants: RwLock<HashMap<String, Arc<TenantIndex>>>,
    /// Serialises writes per tenant so two syncs never interleave a commit.
    write_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub(crate) running_syncs: Mutex<HashSet<String>>,
    /// Sources that were asked to sync while already syncing.
    pub(crate) rerun_syncs: Mutex<HashSet<String>>,
    pub sync_interval: Duration,
}

/// The parts of an engine that tests and embedders choose.
pub struct EngineOptions {
    pub sync_interval: Duration,
    pub hnsw_threshold: usize,
    pub reranker: Option<Arc<dyn Reranker>>,
    pub master_key: Option<String>,
}

impl Default for EngineOptions {
    fn default() -> Self {
        EngineOptions {
            sync_interval: Duration::from_secs(900),
            hnsw_threshold: crate::index::vector::DEFAULT_HNSW_THRESHOLD,
            reranker: None,
            master_key: None,
        }
    }
}

impl Engine {
    /// Open the data folder named in `config`, creating it if needed.
    pub fn open(config: &Config) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&config.data_dir)
            .with_context(|| format!("create data folder {}", config.data_dir.display()))?;
        let store = Store::open(&config.data_dir.join("quarry.db"))?;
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
            hnsw_threshold: config.hnsw_threshold,
            reranker,
            master_key: config.master_key.clone(),
        };
        Ok(Arc::new(Self::new(
            store,
            Some(config.data_dir.clone()),
            embedder,
            options,
        )?))
    }

    /// Everything in memory, for tests.
    pub fn in_memory(embedder: Arc<dyn Embedder>) -> Result<Arc<Self>> {
        Self::in_memory_with(embedder, EngineOptions::default())
    }

    pub fn in_memory_with(
        embedder: Arc<dyn Embedder>,
        options: EngineOptions,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self::new(
            Store::open_in_memory()?,
            None,
            embedder,
            options,
        )?))
    }

    fn new(
        store: Store,
        data_dir: Option<PathBuf>,
        embedder: Arc<dyn Embedder>,
        options: EngineOptions,
    ) -> Result<Self> {
        Ok(Engine {
            store: Arc::new(store),
            data_dir,
            embedder,
            reranker: options.reranker,
            secrets: options
                .master_key
                .as_deref()
                .map(SecretBox::from_hex)
                .transpose()?,
            hnsw_threshold: options.hnsw_threshold,
            tenants: RwLock::new(HashMap::new()),
            write_locks: Mutex::new(HashMap::new()),
            running_syncs: Mutex::new(HashSet::new()),
            rerun_syncs: Mutex::new(HashSet::new()),
            sync_interval: options.sync_interval,
        })
    }

    // ---- secrets ----

    /// Store a secret, encrypted, for `secret:NAME` references.
    pub fn put_secret(&self, tenant_id: &str, name: &str, value: &str) -> Result<()> {
        let b = self
            .secrets
            .as_ref()
            .ok_or_else(|| anyhow!("set QUARRY_MASTER_KEY to store secrets"))?;
        let sealed = b.seal(value, &format!("{tenant_id}/{name}"))?;
        self.store.put_secret(tenant_id, name, &sealed)
    }

    /// A copy of the source with every `secret:NAME` string in its config
    /// replaced by the decrypted value. The copy lives only for the sync.
    pub fn resolve_source(&self, source: &Source) -> Result<Source> {
        fn walk(
            v: &mut serde_json::Value,
            f: &dyn Fn(&str) -> Result<Option<String>>,
        ) -> Result<()> {
            match v {
                serde_json::Value::String(s) => {
                    if let Some(new) = f(s)? {
                        *s = new;
                    }
                }
                serde_json::Value::Array(a) => a.iter_mut().try_for_each(|x| walk(x, f))?,
                serde_json::Value::Object(o) => o.values_mut().try_for_each(|x| walk(x, f))?,
                _ => {}
            }
            Ok(())
        }
        let mut resolved = source.clone();
        walk(&mut resolved.config, &|s: &str| {
            let Some(name) = s.strip_prefix("secret:") else {
                return Ok(None);
            };
            let b = self
                .secrets
                .as_ref()
                .ok_or_else(|| anyhow!("source uses {s} but QUARRY_MASTER_KEY is not set"))?;
            let sealed = self
                .store
                .get_secret(&source.tenant_id, name)?
                .ok_or_else(|| anyhow!("no stored secret named {name}"))?;
            Ok(Some(
                b.open(&sealed, &format!("{}/{name}", source.tenant_id))?,
            ))
        })?;
        Ok(resolved)
    }

    pub fn embedder_model(&self) -> &str {
        self.embedder.model()
    }

    /// The tenant's indexes, opened (and the vector index loaded) on first use.
    pub fn tenant_index(&self, tenant_id: &str) -> Result<Arc<TenantIndex>> {
        if let Some(t) = self.tenants.read().expect("tenants lock").get(tenant_id) {
            return Ok(t.clone());
        }
        let mut tenants = self.tenants.write().expect("tenants lock");
        if let Some(t) = tenants.get(tenant_id) {
            return Ok(t.clone());
        }
        let keyword = match &self.data_dir {
            Some(dir) => KeywordIndex::open(&dir.join("tenants").join(tenant_id).join("keyword"))?,
            None => KeywordIndex::in_memory()?,
        };
        // The keyword index is derived data: if its folder was lost or is
        // new, rebuild it from the passages SQLite holds.
        if keyword.num_docs() == 0 {
            let passages = self.store.passages_for_tenant(tenant_id)?;
            if !passages.is_empty() {
                tracing::info!(
                    tenant = tenant_id,
                    passages = passages.len(),
                    "rebuilding the keyword index from SQLite"
                );
                keyword.add_passages(&passages)?;
                keyword.commit()?;
            }
        }
        let mut vectors = TieredIndex::new(self.hnsw_threshold);
        let mut by_doc: HashMap<String, Vec<VectorEntry>> = HashMap::new();
        for v in self.store.vectors_for_tenant(tenant_id)? {
            let acl: Arc<[String]> = v.acl.into();
            by_doc
                .entry(v.document_id.clone())
                .or_default()
                .push(VectorEntry {
                    chunk_id: v.chunk_id,
                    document_id: v.document_id,
                    source_id: v.source_id,
                    updated_at: v.updated_at,
                    acl,
                    vector: v.embedding,
                });
        }
        for (doc, entries) in by_doc {
            vectors.replace_document(&doc, entries);
        }
        let t = Arc::new(TenantIndex {
            keyword,
            vectors: RwLock::new(vectors),
        });
        tenants.insert(tenant_id.to_string(), t.clone());
        Ok(t)
    }

    fn write_lock(&self, tenant_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.write_locks
            .lock()
            .expect("write locks")
            .entry(tenant_id.to_string())
            .or_default()
            .clone()
    }

    // ---- people ----

    /// Expand an email (or nobody) to the permission tokens they hold.
    pub fn principal(&self, tenant_id: &str, email: Option<&str>) -> Result<Principal> {
        let Some(email) = email.map(str::trim).filter(|e| !e.is_empty()) else {
            return Ok(Principal::anonymous());
        };
        let mut p = Principal::for_email(email);
        p.tokens.extend(self.store.groups_for(tenant_id, email)?);
        Ok(p)
    }

    // ---- ingest ----

    /// Index documents for a source. Unchanged text is skipped; a changed ACL
    /// alone is applied without re-embedding.
    pub async fn upsert_documents(
        &self,
        source: &Source,
        docs: Vec<IncomingDocument>,
    ) -> Result<IngestStats> {
        let lock = self.write_lock(&source.tenant_id);
        let _guard = lock.lock().await;
        let tenant = self.tenant_index(&source.tenant_id)?;
        let mut stats = IngestStats::default();

        struct Pending {
            record: DocumentRecord,
            passages: Vec<String>,
        }
        let mut pending: Vec<Pending> = Vec::new();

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
            };
            if let Some(existing) = self.store.get_document(&source.tenant_id, &id)?
                && existing.content_hash == record.content_hash
            {
                if existing.acl != record.acl {
                    self.store.update_document_acl(&id, &record.acl)?;
                    let chunks = self.store.chunks_for_document(&id)?;
                    let passages: Vec<PassageEntry> = chunks
                        .into_iter()
                        .map(|c| PassageEntry {
                            chunk_id: c.id,
                            document_id: id.clone(),
                            source_id: source.id.clone(),
                            title: existing.title.clone(),
                            text: c.text,
                            updated_at: existing.updated_at,
                            acl: record.acl.clone(),
                        })
                        .collect();
                    tenant.keyword.replace_document(&id, &passages)?;
                    tenant
                        .vectors
                        .write()
                        .expect("vectors lock")
                        .set_acl(&id, &record.acl);
                    stats.acl_updated += 1;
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
            let ids = self.store.replace_document(&p.record, &chunks, &model)?;
            let acl_shared: Arc<[String]> = p.record.acl.clone().into();
            let mut passages = Vec::with_capacity(ids.len());
            let mut entries = Vec::with_capacity(ids.len());
            for (id, c) in ids.iter().zip(chunks) {
                passages.push(PassageEntry {
                    chunk_id: *id,
                    document_id: p.record.id.clone(),
                    source_id: source.id.clone(),
                    title: p.record.title.clone(),
                    text: c.text,
                    updated_at: p.record.updated_at,
                    acl: p.record.acl.clone(),
                });
                entries.push(VectorEntry {
                    chunk_id: *id,
                    document_id: p.record.id.clone(),
                    source_id: source.id.clone(),
                    updated_at: p.record.updated_at,
                    acl: acl_shared.clone(),
                    vector: c.embedding,
                });
            }
            tenant.keyword.replace_document(&p.record.id, &passages)?;
            tenant
                .vectors
                .write()
                .expect("vectors lock")
                .replace_document(&p.record.id, entries);
            stats.indexed += 1;
        }
        tenant.keyword.commit()?;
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
        let stale: Vec<String> = self
            .store
            .documents_for_source(&source.id)?
            .into_iter()
            .filter(|d| !keep.contains(&d.external_id))
            .map(|d| d.id)
            .collect();
        self.delete_by_ids(source, &stale).await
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
            .documents_for_source(&source.id)?
            .into_iter()
            .filter(|d| {
                d.external_id.as_str() >= from
                    && to.is_none_or(|t| d.external_id.as_str() < t)
                    && !keep.contains(&d.external_id)
            })
            .map(|d| d.id)
            .collect();
        self.delete_by_ids(source, &stale).await
    }

    async fn delete_by_ids(&self, source: &Source, ids: &[String]) -> Result<usize> {
        if ids.is_empty() {
            return Ok(0);
        }
        let lock = self.write_lock(&source.tenant_id);
        let _guard = lock.lock().await;
        let tenant = self.tenant_index(&source.tenant_id)?;
        let mut n = 0;
        for id in ids {
            if self
                .store
                .get_document(&source.tenant_id, id)?
                .is_some_and(|d| d.source_id == source.id)
            {
                self.store.delete_document(id)?;
                tenant.keyword.delete_document(id);
                tenant
                    .vectors
                    .write()
                    .expect("vectors lock")
                    .delete_document(id);
                n += 1;
            }
        }
        tenant.keyword.commit()?;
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
        let sources = self.store.list_sources(tenant_id)?;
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
        let tenant = self.tenant_index(tenant_id)?;

        let keyword: Vec<i64> = tenant
            .keyword
            .search(query, &filter, search::CANDIDATES)?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let semantic: Vec<i64> = match self.embedder.embed(&[query.to_string()]).await {
            Ok(mut v) if !v.is_empty() => tenant
                .vectors
                .read()
                .expect("vectors lock")
                .search(&v.remove(0), &filter, search::CANDIDATES)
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
        let mut hits = Vec::new();
        for (chunk_id, score) in fused {
            if hits.len() >= gather {
                break;
            }
            let Some(chunk) = self.store.get_chunk(tenant_id, chunk_id)? else {
                continue;
            };
            if seen_docs.contains(&chunk.document_id) {
                continue;
            }
            let Some(doc) = self.store.get_document(tenant_id, &chunk.document_id)? else {
                continue;
            };
            // The indexes already filtered; check the record too, so a stale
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
    pub fn fetch(
        &self,
        tenant_id: &str,
        principal: &Principal,
        document_id: &str,
    ) -> Result<Option<FetchedDocument>> {
        let Some(record) = self.store.get_document(tenant_id, document_id)? else {
            return Ok(None);
        };
        if !principal.can_see(&record.acl) {
            return Ok(None);
        }
        let source = self.store.get_source(tenant_id, &record.source_id)?;
        let chunks = self.store.chunks_for_document(document_id)?;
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
