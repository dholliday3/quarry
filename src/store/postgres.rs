//! The Postgres store. Every Quarry process can share one database: sync
//! leases and requests live in the `sources` table, so a source syncs on one
//! process at a time and a webhook received by any process reaches it.

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use deadpool_postgres::Pool;
use std::time::Duration;
use tokio_postgres::Row;

use super::{Store, new_token};
use crate::model::{
    ChunkRow, DocumentRecord, IndexedPassage, NewChunk, Source, Tenant, TokenKind, TokenRecord,
};
use crate::util::{new_id, sha256_hex};

const MIGRATION_LOCK: i64 = 0x5175_6172_7279_0001;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS api_tokens (
  hash TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  kind TEXT NOT NULL CHECK (kind IN ('admin', 'service', 'user')),
  principal TEXT,
  label TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sources (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  name TEXT NOT NULL,
  config JSONB NOT NULL,
  cursor TEXT,
  last_sync_at TIMESTAMPTZ,
  last_error TEXT,
  lease_owner TEXT,
  lease_until TIMESTAMPTZ,
  sync_requested BOOLEAN NOT NULL DEFAULT false,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS documents (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  external_id TEXT NOT NULL,
  title TEXT NOT NULL,
  url TEXT,
  author TEXT,
  updated_at BIGINT,
  content_hash TEXT NOT NULL,
  acl TEXT[] NOT NULL,
  indexed BOOLEAN NOT NULL DEFAULT false,
  UNIQUE (source_id, external_id)
);
CREATE INDEX IF NOT EXISTS documents_tenant ON documents(tenant_id);
CREATE INDEX IF NOT EXISTS documents_unindexed ON documents(tenant_id) WHERE NOT indexed;
CREATE TABLE IF NOT EXISTS chunks (
  id BIGSERIAL PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  document_id TEXT NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  ordinal INTEGER NOT NULL,
  text TEXT NOT NULL,
  embedding REAL[],
  model TEXT
);
CREATE INDEX IF NOT EXISTS chunks_document ON chunks(document_id);
CREATE INDEX IF NOT EXISTS chunks_tenant ON chunks(tenant_id);
CREATE TABLE IF NOT EXISTS principals (
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  name TEXT,
  PRIMARY KEY (tenant_id, email)
);
CREATE TABLE IF NOT EXISTS principal_groups (
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  grp TEXT NOT NULL,
  origin TEXT NOT NULL,
  PRIMARY KEY (tenant_id, email, grp, origin)
);
CREATE INDEX IF NOT EXISTS principal_groups_grp ON principal_groups(tenant_id, grp);
CREATE TABLE IF NOT EXISTS secrets (
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  sealed BYTEA NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS partition_bindings (
  partition TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  access TEXT NOT NULL DEFAULT 'read'
);
"#;

/// Timestamps leave as RFC 3339 in UTC, to the millisecond.
const SOURCE_COLS: &str = r#"id, tenant_id, kind, name, config, cursor,
  to_char(last_sync_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
  last_error, (lease_until IS NOT NULL AND lease_until > now()), sync_requested"#;

const DOC_COLS: &str = "id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, indexed";

fn source(r: &Row) -> Source {
    Source {
        id: r.get(0),
        tenant_id: r.get(1),
        kind: r.get(2),
        name: r.get(3),
        config: r.get(4),
        cursor: r.get(5),
        last_sync_at: r.get(6),
        last_error: r.get(7),
        syncing: r.get(8),
        sync_requested: r.get(9),
    }
}

fn document(r: &Row) -> DocumentRecord {
    DocumentRecord {
        id: r.get(0),
        tenant_id: r.get(1),
        source_id: r.get(2),
        external_id: r.get(3),
        title: r.get(4),
        url: r.get(5),
        author: r.get(6),
        updated_at: r.get(7),
        content_hash: r.get(8),
        acl: r.get(9),
        indexed: r.get(10),
    }
}

fn chunk(r: &Row) -> ChunkRow {
    ChunkRow {
        id: r.get(0),
        document_id: r.get(1),
        ordinal: r.get::<_, i32>(2) as i64,
        text: r.get(3),
    }
}

fn passage(r: &Row) -> IndexedPassage {
    IndexedPassage {
        chunk_id: r.get(0),
        document_id: r.get(1),
        source_id: r.get(2),
        title: r.get(3),
        text: r.get(4),
        updated_at: r.get(5),
        acl: r.get(6),
        embedding: r.get::<_, Option<Vec<f32>>>(7).unwrap_or_default(),
    }
}

fn lease_secs(lease: Duration) -> f64 {
    lease.as_secs_f64()
}

pub struct PgStore {
    pool: Pool,
}

impl PgStore {
    /// Use `pool`, creating or updating the schema first.
    pub async fn new(pool: Pool) -> Result<Self> {
        crate::pg::migrate(&pool, MIGRATION_LOCK, SCHEMA).await?;
        Ok(PgStore { pool })
    }

    async fn client(&self) -> Result<deadpool_postgres::Object> {
        Ok(self.pool.get().await?)
    }

    async fn sources_where(
        &self,
        clause: &str,
        args: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<Source>> {
        let sql = format!("SELECT {SOURCE_COLS} FROM sources WHERE {clause} ORDER BY created_at");
        Ok(self
            .client()
            .await?
            .query(&sql, args)
            .await?
            .iter()
            .map(source)
            .collect())
    }

    async fn passages(&self, clause: &str, arg: &str) -> Result<Vec<IndexedPassage>> {
        let sql = format!(
            "SELECT c.id, c.document_id, d.source_id, d.title, c.text, d.updated_at, d.acl, c.embedding
             FROM chunks c JOIN documents d ON d.id = c.document_id
             WHERE {clause} ORDER BY c.document_id, c.ordinal"
        );
        Ok(self
            .client()
            .await?
            .query(&sql, &[&arg])
            .await?
            .iter()
            .map(passage)
            .collect())
    }
}

#[async_trait]
impl Store for PgStore {
    async fn create_tenant(&self, name: &str) -> Result<Tenant> {
        let t = Tenant {
            id: new_id("ten"),
            name: name.to_string(),
        };
        self.client()
            .await?
            .execute(
                "INSERT INTO tenants (id, name) VALUES ($1, $2)",
                &[&t.id, &t.name],
            )
            .await?;
        Ok(t)
    }

    async fn list_tenants(&self) -> Result<Vec<Tenant>> {
        Ok(self
            .client()
            .await?
            .query("SELECT id, name FROM tenants ORDER BY created_at", &[])
            .await?
            .iter()
            .map(|r| Tenant {
                id: r.get(0),
                name: r.get(1),
            })
            .collect())
    }

    async fn find_tenant(&self, id_or_name: &str) -> Result<Option<Tenant>> {
        Ok(self
            .client()
            .await?
            .query_opt(
                "SELECT id, name FROM tenants WHERE id = $1 OR name = $1",
                &[&id_or_name],
            )
            .await?
            .map(|r| Tenant {
                id: r.get(0),
                name: r.get(1),
            }))
    }

    async fn create_token(
        &self,
        tenant_id: &str,
        kind: TokenKind,
        principal: Option<&str>,
        label: Option<&str>,
    ) -> Result<String> {
        if kind == TokenKind::User && principal.is_none() {
            return Err(anyhow!("a user token needs the person's email"));
        }
        let (plain, hash) = new_token();
        let principal = principal.map(|p| p.trim().to_lowercase());
        self.client()
            .await?
            .execute(
                "INSERT INTO api_tokens (hash, tenant_id, kind, principal, label) VALUES ($1, $2, $3, $4, $5)",
                &[&hash, &tenant_id, &kind.as_str(), &principal, &label],
            )
            .await?;
        Ok(plain)
    }

    async fn lookup_token(&self, plain: &str) -> Result<Option<TokenRecord>> {
        let row = self
            .client()
            .await?
            .query_opt(
                "SELECT tenant_id, kind, principal FROM api_tokens WHERE hash = $1",
                &[&sha256_hex(plain)],
            )
            .await?;
        row.map(|r| {
            Ok(TokenRecord {
                tenant_id: r.get(0),
                kind: TokenKind::parse(r.get(1))?,
                principal: r.get(2),
            })
        })
        .transpose()
    }

    async fn create_source(
        &self,
        tenant_id: &str,
        kind: &str,
        name: &str,
        config: &serde_json::Value,
    ) -> Result<Source> {
        let id = new_id("src");
        self.client()
            .await?
            .execute(
                "INSERT INTO sources (id, tenant_id, kind, name, config) VALUES ($1, $2, $3, $4, $5)",
                &[&id, &tenant_id, &kind, &name, config],
            )
            .await?;
        self.get_source_by_id(&id)
            .await?
            .ok_or_else(|| anyhow!("source vanished"))
    }

    async fn get_source(&self, tenant_id: &str, id_or_name: &str) -> Result<Option<Source>> {
        Ok(self
            .sources_where(
                "tenant_id = $1 AND (id = $2 OR name = $2)",
                &[&tenant_id, &id_or_name],
            )
            .await?
            .pop())
    }

    async fn get_source_by_id(&self, id: &str) -> Result<Option<Source>> {
        Ok(self.sources_where("id = $1", &[&id]).await?.pop())
    }

    async fn list_sources(&self, tenant_id: &str) -> Result<Vec<Source>> {
        self.sources_where("tenant_id = $1", &[&tenant_id]).await
    }

    async fn save_cursor(&self, source_id: &str, cursor: Option<&str>) -> Result<()> {
        self.client()
            .await?
            .execute(
                "UPDATE sources SET cursor = $2 WHERE id = $1",
                &[&source_id, &cursor],
            )
            .await?;
        Ok(())
    }

    async fn begin_sync(&self, source_id: &str, owner: &str, lease: Duration) -> Result<bool> {
        let n = self
            .client()
            .await?
            .execute(
                "UPDATE sources SET lease_owner = $2, lease_until = now() + make_interval(secs => $3),
                   sync_requested = false
                 WHERE id = $1 AND (lease_until IS NULL OR lease_until <= now())",
                &[&source_id, &owner, &lease_secs(lease)],
            )
            .await?;
        Ok(n == 1)
    }

    async fn renew_sync(&self, source_id: &str, owner: &str, lease: Duration) -> Result<bool> {
        let n = self
            .client()
            .await?
            .execute(
                "UPDATE sources SET lease_until = now() + make_interval(secs => $3)
                 WHERE id = $1 AND lease_owner = $2",
                &[&source_id, &owner, &lease_secs(lease)],
            )
            .await?;
        Ok(n == 1)
    }

    async fn end_sync(&self, source_id: &str, owner: &str, error: Option<&str>) -> Result<()> {
        self.client()
            .await?
            .execute(
                "UPDATE sources SET last_sync_at = now(), last_error = $3, lease_owner = NULL, lease_until = NULL
                 WHERE id = $1 AND lease_owner = $2",
                &[&source_id, &owner, &error],
            )
            .await?;
        Ok(())
    }

    async fn request_sync(&self, source_id: &str) -> Result<()> {
        self.client()
            .await?
            .execute(
                "UPDATE sources SET sync_requested = true WHERE id = $1",
                &[&source_id],
            )
            .await?;
        Ok(())
    }

    async fn due_sources(&self, interval: Duration) -> Result<Vec<Source>> {
        self.sources_where(
            "kind <> 'push' AND (lease_until IS NULL OR lease_until <= now())
             AND (sync_requested OR last_sync_at IS NULL
                  OR last_sync_at < now() - make_interval(secs => $1))",
            &[&interval.as_secs_f64()],
        )
        .await
    }

    async fn record_push(&self, source_id: &str) -> Result<()> {
        self.client()
            .await?
            .execute(
                "UPDATE sources SET last_sync_at = now(), last_error = NULL WHERE id = $1",
                &[&source_id],
            )
            .await?;
        Ok(())
    }

    async fn get_document(&self, tenant_id: &str, id: &str) -> Result<Option<DocumentRecord>> {
        Ok(self
            .client()
            .await?
            .query_opt(
                &format!("SELECT {DOC_COLS} FROM documents WHERE tenant_id = $1 AND id = $2"),
                &[&tenant_id, &id],
            )
            .await?
            .as_ref()
            .map(document))
    }

    async fn document_ids(&self, source_id: &str) -> Result<Vec<(String, String)>> {
        Ok(self
            .client()
            .await?
            .query(
                "SELECT id, external_id FROM documents WHERE source_id = $1",
                &[&source_id],
            )
            .await?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect())
    }

    async fn count_documents(&self, tenant_id: &str, source_id: Option<&str>) -> Result<i64> {
        Ok(self
            .client()
            .await?
            .query_one(
                "SELECT COUNT(*) FROM documents WHERE tenant_id = $1 AND ($2::text IS NULL OR source_id = $2)",
                &[&tenant_id, &source_id],
            )
            .await?
            .get(0))
    }

    async fn replace_document(
        &self,
        doc: &DocumentRecord,
        chunks: &[NewChunk],
        model: &str,
    ) -> Result<Vec<i64>> {
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "INSERT INTO documents (id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, indexed)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, false)
             ON CONFLICT (id) DO UPDATE SET title = excluded.title, url = excluded.url, author = excluded.author,
               updated_at = excluded.updated_at, content_hash = excluded.content_hash, acl = excluded.acl, indexed = false",
            &[
                &doc.id,
                &doc.tenant_id,
                &doc.source_id,
                &doc.external_id,
                &doc.title,
                &doc.url,
                &doc.author,
                &doc.updated_at,
                &doc.content_hash,
                &doc.acl,
            ],
        )
        .await?;
        tx.execute("DELETE FROM chunks WHERE document_id = $1", &[&doc.id])
            .await?;
        let ordinals: Vec<i32> = chunks.iter().map(|c| c.ordinal as i32).collect();
        let texts: Vec<&str> = chunks.iter().map(|c| c.text.as_str()).collect();
        // Vectors travel as text, one per row, since Postgres has no arrays of arrays of uneven length.
        let vectors: Vec<String> = chunks
            .iter()
            .map(|c| format!("{{{}}}", join_floats(&c.embedding)))
            .collect();
        let rows = tx
            .query(
                "INSERT INTO chunks (tenant_id, document_id, ordinal, text, embedding, model)
                 SELECT $1, $2, o, t, e::real[], $6
                 FROM unnest($3::int[], $4::text[], $5::text[]) WITH ORDINALITY AS u(o, t, e, n)
                 ORDER BY n
                 RETURNING id",
                &[&doc.tenant_id, &doc.id, &ordinals, &texts, &vectors, &model],
            )
            .await?;
        tx.commit().await?;
        let mut ids: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
        // RETURNING follows insertion order, which follows `n`; sort to be sure.
        ids.sort_unstable();
        Ok(ids)
    }

    async fn set_document_acl(&self, doc_id: &str, acl: &[String]) -> Result<()> {
        self.client()
            .await?
            .execute(
                "UPDATE documents SET acl = $2, indexed = false WHERE id = $1",
                &[&doc_id, &acl],
            )
            .await?;
        Ok(())
    }

    async fn mark_indexed(&self, doc_id: &str) -> Result<()> {
        self.client()
            .await?
            .execute(
                "UPDATE documents SET indexed = true WHERE id = $1",
                &[&doc_id],
            )
            .await?;
        Ok(())
    }

    async fn unindexed_documents(&self, tenant_id: &str) -> Result<Vec<String>> {
        Ok(self
            .client()
            .await?
            .query(
                "SELECT id FROM documents WHERE tenant_id = $1 AND NOT indexed",
                &[&tenant_id],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect())
    }

    async fn delete_document(&self, doc_id: &str) -> Result<()> {
        // Passages go with it (ON DELETE CASCADE).
        self.client()
            .await?
            .execute("DELETE FROM documents WHERE id = $1", &[&doc_id])
            .await?;
        Ok(())
    }

    async fn chunks_for_document(&self, doc_id: &str) -> Result<Vec<ChunkRow>> {
        Ok(self
            .client()
            .await?
            .query(
                "SELECT id, document_id, ordinal, text FROM chunks WHERE document_id = $1 ORDER BY ordinal",
                &[&doc_id],
            )
            .await?
            .iter()
            .map(chunk)
            .collect())
    }

    async fn get_chunks(&self, tenant_id: &str, ids: &[i64]) -> Result<Vec<ChunkRow>> {
        Ok(self
            .client()
            .await?
            .query(
                "SELECT id, document_id, ordinal, text FROM chunks WHERE tenant_id = $1 AND id = ANY($2)",
                &[&tenant_id, &ids],
            )
            .await?
            .iter()
            .map(chunk)
            .collect())
    }

    async fn passages_for_document(&self, doc_id: &str) -> Result<Vec<IndexedPassage>> {
        self.passages("c.document_id = $1", doc_id).await
    }

    async fn passages_for_tenant(&self, tenant_id: &str) -> Result<Vec<IndexedPassage>> {
        self.passages("c.tenant_id = $1", tenant_id).await
    }

    async fn upsert_principal(
        &self,
        tenant_id: &str,
        email: &str,
        name: Option<&str>,
    ) -> Result<()> {
        self.client()
            .await?
            .execute(
                "INSERT INTO principals (tenant_id, email, name) VALUES ($1, $2, $3)
                 ON CONFLICT (tenant_id, email) DO UPDATE SET name = COALESCE(excluded.name, principals.name)",
                &[&tenant_id, &email.trim().to_lowercase(), &name],
            )
            .await?;
        Ok(())
    }

    async fn replace_group_members(
        &self,
        tenant_id: &str,
        group: &str,
        members: &[String],
        origin: &str,
    ) -> Result<()> {
        let members: Vec<String> = members.iter().map(|m| m.trim().to_lowercase()).collect();
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "DELETE FROM principal_groups WHERE tenant_id = $1 AND grp = $2 AND origin = $3",
            &[&tenant_id, &group, &origin],
        )
        .await?;
        tx.execute(
            "INSERT INTO principal_groups (tenant_id, email, grp, origin)
             SELECT $1, m, $3, $4 FROM unnest($2::text[]) AS m ON CONFLICT DO NOTHING",
            &[&tenant_id, &members, &group, &origin],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn set_manual_groups(
        &self,
        tenant_id: &str,
        email: &str,
        groups: &[String],
    ) -> Result<()> {
        let email = email.trim().to_lowercase();
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "DELETE FROM principal_groups WHERE tenant_id = $1 AND email = $2 AND origin = 'manual'",
            &[&tenant_id, &email],
        )
        .await?;
        tx.execute(
            "INSERT INTO principal_groups (tenant_id, email, grp, origin)
             SELECT $1, $2, g, 'manual' FROM unnest($3::text[]) AS g ON CONFLICT DO NOTHING",
            &[&tenant_id, &email, &groups],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn groups_for(&self, tenant_id: &str, email: &str) -> Result<Vec<String>> {
        Ok(self
            .client()
            .await?
            .query(
                "SELECT DISTINCT grp FROM principal_groups WHERE tenant_id = $1 AND email = $2",
                &[&tenant_id, &email.trim().to_lowercase()],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect())
    }

    async fn put_secret(&self, tenant_id: &str, name: &str, sealed: &[u8]) -> Result<()> {
        self.client()
            .await?
            .execute(
                "INSERT INTO secrets (tenant_id, name, sealed) VALUES ($1, $2, $3)
                 ON CONFLICT (tenant_id, name) DO UPDATE SET sealed = excluded.sealed, updated_at = now()",
                &[&tenant_id, &name, &sealed],
            )
            .await?;
        Ok(())
    }

    async fn get_secret(&self, tenant_id: &str, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .client()
            .await?
            .query_opt(
                "SELECT sealed FROM secrets WHERE tenant_id = $1 AND name = $2",
                &[&tenant_id, &name],
            )
            .await?
            .map(|r| r.get(0)))
    }

    async fn secret_names(&self, tenant_id: &str) -> Result<Vec<String>> {
        Ok(self
            .client()
            .await?
            .query(
                "SELECT name FROM secrets WHERE tenant_id = $1 ORDER BY name",
                &[&tenant_id],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect())
    }

    async fn bind_partition(
        &self,
        tenant_id: &str,
        partition: &str,
        email: &str,
        access: &str,
    ) -> Result<()> {
        self.client()
            .await?
            .execute(
                "INSERT INTO partition_bindings (partition, tenant_id, email, access) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (partition) DO UPDATE SET tenant_id = excluded.tenant_id, email = excluded.email,
                   access = excluded.access",
                &[&partition, &tenant_id, &email.trim().to_lowercase(), &access],
            )
            .await?;
        Ok(())
    }

    async fn partition_email(&self, tenant_id: &str, partition: &str) -> Result<Option<String>> {
        Ok(self
            .client()
            .await?
            .query_opt(
                "SELECT email FROM partition_bindings WHERE tenant_id = $1 AND partition = $2",
                &[&tenant_id, &partition],
            )
            .await?
            .map(|r| r.get(0)))
    }
}

/// Floats as Postgres array or pgvector text: `1.5,-2,0.25`.
pub(crate) fn join_floats(v: &[f32]) -> String {
    let mut s = String::with_capacity(v.len() * 10);
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        // Debug keeps full precision and prints NaN/inf in a form Postgres rejects loudly.
        s.push_str(&format!("{x:?}"));
    }
    s
}
