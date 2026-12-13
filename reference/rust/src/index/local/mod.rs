//! The local index: Tantivy on disk (or in memory) for keywords, and an
//! in-memory vector index loaded from the store when a tenant is first used.

pub mod keyword;
pub mod vector;

use anyhow::Result;
use async_trait::async_trait;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use super::{Filter, SearchIndex};
use crate::model::IndexedPassage;
use keyword::KeywordIndex;
use vector::{TieredIndex, VectorEntry};

struct Tenant {
    keyword: KeywordIndex,
    vectors: RwLock<TieredIndex>,
}

pub struct LocalIndex {
    /// Keyword indexes live under `<dir>/tenants/<id>/keyword`; in memory when `None`.
    dir: Option<PathBuf>,
    hnsw_threshold: usize,
    tenants: RwLock<HashMap<String, Arc<Tenant>>>,
}

fn entry(p: &IndexedPassage, acl: &Arc<[String]>) -> VectorEntry {
    VectorEntry {
        chunk_id: p.chunk_id,
        document_id: p.document_id.clone(),
        source_id: p.source_id.clone(),
        updated_at: p.updated_at,
        acl: acl.clone(),
        vector: p.embedding.clone(),
    }
}

impl LocalIndex {
    pub fn new(dir: Option<PathBuf>, hnsw_threshold: usize) -> Self {
        LocalIndex {
            dir,
            hnsw_threshold,
            tenants: RwLock::new(HashMap::new()),
        }
    }

    fn tenant(&self, tenant_id: &str) -> Result<Arc<Tenant>> {
        self.tenants
            .read()
            .expect("tenants lock")
            .get(tenant_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("index for tenant {tenant_id} is not loaded"))
    }
}

#[async_trait]
impl SearchIndex for LocalIndex {
    async fn is_loaded(&self, tenant_id: &str) -> Result<bool> {
        Ok(self
            .tenants
            .read()
            .expect("tenants lock")
            .contains_key(tenant_id))
    }

    async fn load(&self, tenant_id: &str, passages: Vec<IndexedPassage>) -> Result<()> {
        let keyword = match &self.dir {
            Some(dir) => KeywordIndex::open(&dir.join("tenants").join(tenant_id).join("keyword"))?,
            None => KeywordIndex::in_memory()?,
        };
        // The keyword index persists; rebuild it only when it was lost or is new.
        if keyword.num_docs() == 0 && !passages.is_empty() {
            tracing::info!(
                tenant = tenant_id,
                passages = passages.len(),
                "rebuilding the keyword index from the store"
            );
            keyword.add_passages(&passages)?;
            keyword.commit()?;
        }
        let mut vectors = TieredIndex::new(self.hnsw_threshold);
        let mut by_doc: HashMap<&str, Vec<VectorEntry>> = HashMap::new();
        for p in passages.iter().filter(|p| !p.embedding.is_empty()) {
            let acl: Arc<[String]> = p.acl.clone().into();
            by_doc
                .entry(p.document_id.as_str())
                .or_default()
                .push(entry(p, &acl));
        }
        for (doc, entries) in by_doc {
            vectors.replace_document(doc, entries);
        }
        self.tenants.write().expect("tenants lock").insert(
            tenant_id.to_string(),
            Arc::new(Tenant {
                keyword,
                vectors: RwLock::new(vectors),
            }),
        );
        Ok(())
    }

    async fn replace_document(
        &self,
        tenant_id: &str,
        document_id: &str,
        passages: &[IndexedPassage],
    ) -> Result<()> {
        let t = self.tenant(tenant_id)?;
        t.keyword.replace_document(document_id, passages)?;
        let acl: Arc<[String]> = passages
            .first()
            .map(|p| p.acl.clone())
            .unwrap_or_default()
            .into();
        let entries = passages
            .iter()
            .filter(|p| !p.embedding.is_empty())
            .map(|p| entry(p, &acl))
            .collect();
        t.vectors
            .write()
            .expect("vectors lock")
            .replace_document(document_id, entries);
        Ok(())
    }

    async fn set_acl(&self, tenant_id: &str, document_id: &str, acl: &[String]) -> Result<()> {
        // Tantivy has no partial update; the engine follows an ACL change
        // with `replace_document`, so only the vectors change here.
        let t = self.tenant(tenant_id)?;
        t.vectors
            .write()
            .expect("vectors lock")
            .set_acl(document_id, acl);
        Ok(())
    }

    async fn delete_document(&self, tenant_id: &str, document_id: &str) -> Result<()> {
        let t = self.tenant(tenant_id)?;
        t.keyword.delete_document(document_id);
        t.vectors
            .write()
            .expect("vectors lock")
            .delete_document(document_id);
        Ok(())
    }

    async fn commit(&self, tenant_id: &str) -> Result<()> {
        self.tenant(tenant_id)?.keyword.commit()
    }

    async fn keyword(
        &self,
        tenant_id: &str,
        query: &str,
        filter: &Filter,
        limit: usize,
    ) -> Result<Vec<i64>> {
        Ok(self
            .tenant(tenant_id)?
            .keyword
            .search(query, filter, limit)?
            .into_iter()
            .map(|(id, _)| id)
            .collect())
    }

    async fn vector(
        &self,
        tenant_id: &str,
        query: &[f32],
        filter: &Filter,
        limit: usize,
    ) -> Result<Vec<(i64, f32)>> {
        Ok(self
            .tenant(tenant_id)?
            .vectors
            .read()
            .expect("vectors lock")
            .search(query, filter, limit))
    }
}
