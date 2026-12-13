//! Search inside Postgres: full-text search (a `tsvector` with the title
//! weighted above the body) and pgvector, in a `search_passages` table next
//! to the store's tables. Nothing lives in the Quarry process, so any number
//! of processes can serve searches.
//!
//! Vectors of any dimension share one column; each dimension in use gets its
//! own partial HNSW index, created the first time a vector of that size
//! arrives.

use anyhow::Result;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use std::collections::HashSet;
use std::sync::RwLock;

use super::{Filter, SearchIndex};
use crate::model::IndexedPassage;
use crate::store::postgres::join_floats;

const MIGRATION_LOCK: i64 = 0x5175_6172_7279_0002;

const SCHEMA: &str = r#"
CREATE EXTENSION IF NOT EXISTS vector;
CREATE TABLE IF NOT EXISTS search_passages (
  chunk_id BIGINT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  document_id TEXT NOT NULL,
  source_id TEXT NOT NULL,
  title TEXT NOT NULL,
  body TEXT NOT NULL,
  acl TEXT[] NOT NULL,
  updated_at BIGINT,
  dims INTEGER,
  embedding vector,
  tsv tsvector GENERATED ALWAYS AS (
    setweight(to_tsvector('english', title), 'A') || setweight(to_tsvector('english', body), 'B')
  ) STORED
);
CREATE INDEX IF NOT EXISTS search_passages_document ON search_passages(tenant_id, document_id);
CREATE INDEX IF NOT EXISTS search_passages_tsv ON search_passages USING gin(tsv);
CREATE INDEX IF NOT EXISTS search_passages_acl ON search_passages USING gin(acl);
CREATE TABLE IF NOT EXISTS search_tenants (tenant_id TEXT PRIMARY KEY);
"#;

/// Candidates HNSW considers per query; pgvector's default of 40 is too few
/// once a permission filter drops most of them.
const EF_SEARCH: i32 = 200;

pub struct PgIndex {
    pool: Pool,
    /// pgvector 0.8 can keep scanning the graph until enough rows pass the filter.
    iterative_scan: bool,
    loaded: RwLock<HashSet<String>>,
    hnsw_dims: RwLock<HashSet<usize>>,
}

impl PgIndex {
    pub async fn new(pool: Pool) -> Result<Self> {
        crate::pg::migrate(&pool, MIGRATION_LOCK, SCHEMA).await?;
        let version: String = pool
            .get()
            .await?
            .query_one(
                "SELECT extversion FROM pg_extension WHERE extname = 'vector'",
                &[],
            )
            .await?
            .get(0);
        let iterative_scan = version_at_least(&version, 0, 8);
        if !iterative_scan {
            tracing::warn!(
                pgvector = %version,
                "pgvector before 0.8 cannot rescan after filtering; narrow permissions may get fewer vector matches"
            );
        }
        Ok(PgIndex {
            pool,
            iterative_scan,
            loaded: RwLock::new(HashSet::new()),
            hnsw_dims: RwLock::new(HashSet::new()),
        })
    }

    async fn ensure_hnsw(&self, dims: usize) -> Result<()> {
        if dims == 0 || self.hnsw_dims.read().expect("dims lock").contains(&dims) {
            return Ok(());
        }
        let ddl = format!(
            "CREATE INDEX IF NOT EXISTS search_passages_hnsw_{dims} ON search_passages
             USING hnsw ((embedding::vector({dims})) vector_cosine_ops) WHERE dims = {dims}"
        );
        crate::pg::migrate(&self.pool, MIGRATION_LOCK, &ddl).await?;
        self.hnsw_dims.write().expect("dims lock").insert(dims);
        Ok(())
    }

    async fn insert(
        tx: &deadpool_postgres::Transaction<'_>,
        tenant_id: &str,
        passages: &[IndexedPassage],
    ) -> Result<()> {
        if passages.is_empty() {
            return Ok(());
        }
        let ids: Vec<i64> = passages.iter().map(|p| p.chunk_id).collect();
        let docs: Vec<&str> = passages.iter().map(|p| p.document_id.as_str()).collect();
        let sources: Vec<&str> = passages.iter().map(|p| p.source_id.as_str()).collect();
        let titles: Vec<&str> = passages.iter().map(|p| p.title.as_str()).collect();
        let bodies: Vec<&str> = passages.iter().map(|p| p.text.as_str()).collect();
        // Arrays of arrays must be rectangular, so ACLs and vectors travel as text.
        let acls: Vec<String> = passages
            .iter()
            .map(|p| serde_json::to_string(&p.acl).unwrap_or_else(|_| "[]".into()))
            .collect();
        let updated: Vec<Option<i64>> = passages.iter().map(|p| p.updated_at).collect();
        let vectors: Vec<Option<String>> = passages
            .iter()
            .map(|p| (!p.embedding.is_empty()).then(|| format!("[{}]", join_floats(&p.embedding))))
            .collect();
        tx.execute(
            "INSERT INTO search_passages (chunk_id, tenant_id, document_id, source_id, title, body, acl, updated_at, dims, embedding)
             SELECT i, $1, d, s, t, b,
                    ARRAY(SELECT jsonb_array_elements_text(a::jsonb)), u,
                    CASE WHEN v IS NULL THEN NULL ELSE vector_dims(v::vector) END, v::vector
             FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::bigint[], $9::text[])
               AS x(i, d, s, t, b, a, u, v)
             ON CONFLICT (chunk_id) DO UPDATE SET document_id = excluded.document_id, source_id = excluded.source_id,
               title = excluded.title, body = excluded.body, acl = excluded.acl, updated_at = excluded.updated_at,
               dims = excluded.dims, embedding = excluded.embedding",
            &[&tenant_id, &ids, &docs, &sources, &titles, &bodies, &acls, &updated, &vectors],
        )
        .await?;
        Ok(())
    }
}

fn version_at_least(version: &str, major: u32, minor: u32) -> bool {
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    let (a, b) = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
    (a, b) >= (major, minor)
}

#[async_trait]
impl SearchIndex for PgIndex {
    async fn is_loaded(&self, tenant_id: &str) -> Result<bool> {
        if self.loaded.read().expect("loaded lock").contains(tenant_id) {
            return Ok(true);
        }
        let found = self
            .pool
            .get()
            .await?
            .query_opt(
                "SELECT 1 FROM search_tenants WHERE tenant_id = $1",
                &[&tenant_id],
            )
            .await?
            .is_some();
        if found {
            self.loaded
                .write()
                .expect("loaded lock")
                .insert(tenant_id.to_string());
        }
        Ok(found)
    }

    async fn load(&self, tenant_id: &str, passages: Vec<IndexedPassage>) -> Result<()> {
        let dims: HashSet<usize> = passages.iter().map(|p| p.embedding.len()).collect();
        for d in dims {
            self.ensure_hnsw(d).await?;
        }
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "DELETE FROM search_passages WHERE tenant_id = $1",
            &[&tenant_id],
        )
        .await?;
        for batch in passages.chunks(500) {
            Self::insert(&tx, tenant_id, batch).await?;
        }
        tx.execute(
            "INSERT INTO search_tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&tenant_id],
        )
        .await?;
        tx.commit().await?;
        self.loaded
            .write()
            .expect("loaded lock")
            .insert(tenant_id.to_string());
        Ok(())
    }

    async fn replace_document(
        &self,
        tenant_id: &str,
        document_id: &str,
        passages: &[IndexedPassage],
    ) -> Result<()> {
        if let Some(p) = passages.first() {
            self.ensure_hnsw(p.embedding.len()).await?;
        }
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "DELETE FROM search_passages WHERE tenant_id = $1 AND document_id = $2",
            &[&tenant_id, &document_id],
        )
        .await?;
        Self::insert(&tx, tenant_id, passages).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn set_acl(&self, tenant_id: &str, document_id: &str, acl: &[String]) -> Result<()> {
        self.pool
            .get()
            .await?
            .execute(
                "UPDATE search_passages SET acl = $3 WHERE tenant_id = $1 AND document_id = $2",
                &[&tenant_id, &document_id, &acl],
            )
            .await?;
        Ok(())
    }

    async fn delete_document(&self, tenant_id: &str, document_id: &str) -> Result<()> {
        self.pool
            .get()
            .await?
            .execute(
                "DELETE FROM search_passages WHERE tenant_id = $1 AND document_id = $2",
                &[&tenant_id, &document_id],
            )
            .await?;
        Ok(())
    }

    async fn commit(&self, _tenant_id: &str) -> Result<()> {
        Ok(()) // every write is its own transaction
    }

    async fn keyword(
        &self,
        tenant_id: &str,
        query: &str,
        filter: &Filter,
        limit: usize,
    ) -> Result<Vec<i64>> {
        if filter.acl_tokens.is_empty() || query.trim().is_empty() {
            return Ok(Vec::new());
        }
        // Any of the query's words may match (like BM25), not all of them:
        // stem the query, then OR its lexemes.
        let rows = self
            .pool
            .get()
            .await?
            .query(
                "WITH q AS (
                   SELECT to_tsquery('simple', string_agg(quote_literal(l), ' | ')) AS q
                   FROM unnest(tsvector_to_array(to_tsvector('english', $2))) AS l
                 )
                 SELECT p.chunk_id FROM search_passages p, q
                 WHERE q.q IS NOT NULL AND p.tenant_id = $1 AND p.tsv @@ q.q AND p.acl && $3
                   AND ($4::text[] IS NULL OR p.source_id = ANY($4))
                   AND ($5::bigint IS NULL OR p.updated_at >= $5)
                 ORDER BY ts_rank_cd(p.tsv, q.q) DESC, p.chunk_id
                 LIMIT $6",
                &[
                    &tenant_id,
                    &query,
                    &filter.acl_tokens,
                    &filter.sources,
                    &filter.updated_after,
                    &(limit as i64),
                ],
            )
            .await?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    async fn vector(
        &self,
        tenant_id: &str,
        query: &[f32],
        filter: &Filter,
        limit: usize,
    ) -> Result<Vec<(i64, f32)>> {
        if filter.acl_tokens.is_empty() || query.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let dims = query.len();
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        tx.batch_execute(&format!("SET LOCAL hnsw.ef_search = {EF_SEARCH}"))
            .await?;
        if self.iterative_scan {
            tx.batch_execute("SET LOCAL hnsw.iterative_scan = relaxed_order")
                .await?;
        }
        // `dims` is a number we computed, so it is safe to put in the SQL; it
        // must be literal for Postgres to use the matching partial index.
        let sql = format!(
            "SELECT chunk_id, (1 - (embedding::vector({dims}) <=> $2::text::vector({dims})))::real
             FROM search_passages
             WHERE tenant_id = $1 AND dims = {dims} AND acl && $3
               AND ($4::text[] IS NULL OR source_id = ANY($4))
               AND ($5::bigint IS NULL OR updated_at >= $5)
             ORDER BY embedding::vector({dims}) <=> $2::text::vector({dims})
             LIMIT $6"
        );
        let rows = tx
            .query(
                &sql,
                &[
                    &tenant_id,
                    &format!("[{}]", join_floats(query)),
                    &filter.acl_tokens,
                    &filter.sources,
                    &filter.updated_after,
                    &(limit as i64),
                ],
            )
            .await?;
        tx.commit().await?;
        let mut out: Vec<(i64, f32)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        // relaxed_order may return rows slightly out of order.
        out.sort_by(|a, b| b.1.total_cmp(&a.1));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn versions_compare() {
        assert!(super::version_at_least("0.8.0", 0, 8));
        assert!(super::version_at_least("1.0", 0, 8));
        assert!(!super::version_at_least("0.6.2", 0, 8));
    }
}
