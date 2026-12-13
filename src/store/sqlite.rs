//! The SQLite store: one file, for a single box, development and tests.
//! Calls are short and run on the calling task under one connection lock.

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use super::{Store, new_token};
use crate::model::{
    ChunkRow, DocumentRecord, IndexedPassage, NewChunk, Source, Tenant, TokenKind, TokenRecord,
};
use crate::util::{new_id, now_rfc3339, sha256_hex};

const SCHEMA: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS api_tokens (
  hash TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  kind TEXT NOT NULL CHECK (kind IN ('admin', 'service', 'user')),
  principal TEXT,
  label TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sources (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  name TEXT NOT NULL,
  config TEXT NOT NULL,
  cursor TEXT,
  last_sync_at TEXT,
  last_error TEXT,
  lease_owner TEXT,
  lease_until INTEGER,
  sync_requested INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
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
  updated_at INTEGER,
  content_hash TEXT NOT NULL,
  acl TEXT NOT NULL,
  indexed INTEGER NOT NULL DEFAULT 0,
  UNIQUE (source_id, external_id)
);
CREATE INDEX IF NOT EXISTS documents_unindexed ON documents(tenant_id) WHERE indexed = 0;
CREATE TABLE IF NOT EXISTS chunks (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  tenant_id TEXT NOT NULL,
  document_id TEXT NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  ordinal INTEGER NOT NULL,
  text TEXT NOT NULL,
  embedding BLOB,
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
  sealed BLOB NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS partition_bindings (
  partition TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  email TEXT NOT NULL,
  access TEXT NOT NULL DEFAULT 'read'
);
"#;

fn encode_vector(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn decode_vector(b: &[u8]) -> Vec<f32> {
    let (chunks, _rest) = b.as_chunks::<4>();
    chunks.iter().map(|c| f32::from_le_bytes(*c)).collect()
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn now_rfc3339_ms() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub struct SqliteStore {
    conn: Mutex<Connection>,
}

impl SqliteStore {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open {}", path.display()))?;
        conn.execute_batch(SCHEMA)?;
        Ok(SqliteStore {
            conn: Mutex::new(conn),
        })
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(SqliteStore {
            conn: Mutex::new(conn),
        })
    }

    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().expect("sqlite mutex poisoned")
    }

    const SOURCE_COLS: &'static str = "id, tenant_id, kind, name, config, cursor, last_sync_at, last_error, \
         (lease_until IS NOT NULL AND lease_until > ?99), sync_requested";

    fn source_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Source> {
        let config: String = r.get(4)?;
        Ok(Source {
            id: r.get(0)?,
            tenant_id: r.get(1)?,
            kind: r.get(2)?,
            name: r.get(3)?,
            config: serde_json::from_str(&config).unwrap_or(serde_json::Value::Null),
            cursor: r.get(5)?,
            last_sync_at: r.get(6)?,
            last_error: r.get(7)?,
            syncing: r.get(8)?,
            sync_requested: r.get(9)?,
        })
    }

    fn sources_where(&self, clause: &str, args: &[&dyn rusqlite::ToSql]) -> Result<Vec<Source>> {
        let sql = format!(
            "SELECT {} FROM sources WHERE {clause} ORDER BY created_at",
            Self::SOURCE_COLS
        );
        let conn = self.conn();
        let mut stmt = conn.prepare(&sql)?;
        let now = now_ms();
        // ?99 is "now" for the lease check; positional arguments come first.
        let mut all: Vec<(String, &dyn rusqlite::ToSql)> = args
            .iter()
            .enumerate()
            .map(|(i, a)| (format!("?{}", i + 1), *a))
            .collect();
        all.push(("?99".into(), &now));
        let named: Vec<(&str, &dyn rusqlite::ToSql)> =
            all.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        let rows = stmt.query_map(named.as_slice(), Self::source_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    const DOC_COLS: &'static str = "id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, indexed";

    fn document_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<DocumentRecord> {
        let acl: String = r.get(9)?;
        Ok(DocumentRecord {
            id: r.get(0)?,
            tenant_id: r.get(1)?,
            source_id: r.get(2)?,
            external_id: r.get(3)?,
            title: r.get(4)?,
            url: r.get(5)?,
            author: r.get(6)?,
            updated_at: r.get(7)?,
            content_hash: r.get(8)?,
            acl: serde_json::from_str(&acl).unwrap_or_default(),
            indexed: r.get(10)?,
        })
    }

    fn passages(&self, clause: &str, arg: &str) -> Result<Vec<IndexedPassage>> {
        let conn = self.conn();
        let mut stmt = conn.prepare(&format!(
            "SELECT c.id, c.document_id, d.source_id, d.title, c.text, d.updated_at, d.acl, c.embedding
             FROM chunks c JOIN documents d ON d.id = c.document_id
             WHERE {clause} ORDER BY c.document_id, c.ordinal"
        ))?;
        let rows = stmt.query_map(params![arg], |r| {
            let acl: String = r.get(6)?;
            let blob: Option<Vec<u8>> = r.get(7)?;
            Ok(IndexedPassage {
                chunk_id: r.get(0)?,
                document_id: r.get(1)?,
                source_id: r.get(2)?,
                title: r.get(3)?,
                text: r.get(4)?,
                updated_at: r.get(5)?,
                acl: serde_json::from_str(&acl).unwrap_or_default(),
                embedding: blob.map(|b| decode_vector(&b)).unwrap_or_default(),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

fn tenant_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Tenant> {
    Ok(Tenant {
        id: r.get(0)?,
        name: r.get(1)?,
    })
}

fn chunk_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ChunkRow> {
    Ok(ChunkRow {
        id: r.get(0)?,
        document_id: r.get(1)?,
        ordinal: r.get(2)?,
        text: r.get(3)?,
    })
}

#[async_trait]
impl Store for SqliteStore {
    async fn create_tenant(&self, name: &str) -> Result<Tenant> {
        let t = Tenant {
            id: new_id("ten"),
            name: name.to_string(),
        };
        self.conn().execute(
            "INSERT INTO tenants (id, name, created_at) VALUES (?1, ?2, ?3)",
            params![t.id, t.name, now_rfc3339()],
        )?;
        Ok(t)
    }

    async fn list_tenants(&self) -> Result<Vec<Tenant>> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT id, name FROM tenants ORDER BY created_at")?;
        let rows = stmt.query_map([], tenant_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn find_tenant(&self, id_or_name: &str) -> Result<Option<Tenant>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT id, name FROM tenants WHERE id = ?1 OR name = ?1",
                params![id_or_name],
                tenant_from_row,
            )
            .optional()?)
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
        self.conn().execute(
            "INSERT INTO api_tokens (hash, tenant_id, kind, principal, label, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![hash, tenant_id, kind.as_str(), principal.map(|p| p.trim().to_lowercase()), label, now_rfc3339()],
        )?;
        Ok(plain)
    }

    async fn lookup_token(&self, plain: &str) -> Result<Option<TokenRecord>> {
        let row: Option<(String, String, Option<String>)> = self
            .conn()
            .query_row(
                "SELECT tenant_id, kind, principal FROM api_tokens WHERE hash = ?1",
                params![sha256_hex(plain)],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        row.map(|(tenant_id, kind, principal)| {
            Ok(TokenRecord {
                tenant_id,
                kind: TokenKind::parse(&kind)?,
                principal,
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
        self.conn().execute(
            "INSERT INTO sources (id, tenant_id, kind, name, config, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![id, tenant_id, kind, name, config.to_string(), now_rfc3339()],
        )?;
        self.get_source_by_id(&id)
            .await?
            .ok_or_else(|| anyhow!("source vanished"))
    }

    async fn get_source(&self, tenant_id: &str, id_or_name: &str) -> Result<Option<Source>> {
        Ok(self
            .sources_where(
                "tenant_id = ?1 AND (id = ?2 OR name = ?2)",
                &[&tenant_id, &id_or_name],
            )?
            .pop())
    }

    async fn get_source_by_id(&self, id: &str) -> Result<Option<Source>> {
        Ok(self.sources_where("id = ?1", &[&id])?.pop())
    }

    async fn list_sources(&self, tenant_id: &str) -> Result<Vec<Source>> {
        self.sources_where("tenant_id = ?1", &[&tenant_id])
    }

    async fn save_cursor(&self, source_id: &str, cursor: Option<&str>) -> Result<()> {
        self.conn().execute(
            "UPDATE sources SET cursor = ?2 WHERE id = ?1",
            params![source_id, cursor],
        )?;
        Ok(())
    }

    async fn begin_sync(&self, source_id: &str, owner: &str, lease: Duration) -> Result<bool> {
        let now = now_ms();
        let n = self.conn().execute(
            "UPDATE sources SET lease_owner = ?2, lease_until = ?3, sync_requested = 0
             WHERE id = ?1 AND (lease_until IS NULL OR lease_until <= ?4)",
            params![source_id, owner, now + lease.as_millis() as i64, now],
        )?;
        Ok(n == 1)
    }

    async fn renew_sync(&self, source_id: &str, owner: &str, lease: Duration) -> Result<bool> {
        let n = self.conn().execute(
            "UPDATE sources SET lease_until = ?3 WHERE id = ?1 AND lease_owner = ?2",
            params![source_id, owner, now_ms() + lease.as_millis() as i64],
        )?;
        Ok(n == 1)
    }

    async fn end_sync(&self, source_id: &str, owner: &str, error: Option<&str>) -> Result<()> {
        self.conn().execute(
            "UPDATE sources SET last_sync_at = ?3, last_error = ?4, lease_owner = NULL, lease_until = NULL
             WHERE id = ?1 AND lease_owner = ?2",
            params![source_id, owner, now_rfc3339_ms(), error],
        )?;
        Ok(())
    }

    async fn request_sync(&self, source_id: &str) -> Result<()> {
        self.conn().execute(
            "UPDATE sources SET sync_requested = 1 WHERE id = ?1",
            params![source_id],
        )?;
        Ok(())
    }

    async fn due_sources(&self, interval: Duration) -> Result<Vec<Source>> {
        let cutoff =
            (chrono::Utc::now() - interval).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        self.sources_where(
            "kind <> 'push' AND (lease_until IS NULL OR lease_until <= ?99)
             AND (sync_requested = 1 OR last_sync_at IS NULL OR last_sync_at < ?1)",
            &[&cutoff],
        )
    }

    async fn record_push(&self, source_id: &str) -> Result<()> {
        self.conn().execute(
            "UPDATE sources SET last_sync_at = ?2, last_error = NULL WHERE id = ?1",
            params![source_id, now_rfc3339_ms()],
        )?;
        Ok(())
    }

    async fn get_document(&self, tenant_id: &str, id: &str) -> Result<Option<DocumentRecord>> {
        let sql = format!(
            "SELECT {} FROM documents WHERE tenant_id = ?1 AND id = ?2",
            Self::DOC_COLS
        );
        Ok(self
            .conn()
            .query_row(&sql, params![tenant_id, id], Self::document_from_row)
            .optional()?)
    }

    async fn document_ids(&self, source_id: &str) -> Result<Vec<(String, String)>> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT id, external_id FROM documents WHERE source_id = ?1")?;
        let rows = stmt.query_map(params![source_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn count_documents(&self, tenant_id: &str, source_id: Option<&str>) -> Result<i64> {
        Ok(self.conn().query_row(
            "SELECT COUNT(*) FROM documents WHERE tenant_id = ?1 AND (?2 IS NULL OR source_id = ?2)",
            params![tenant_id, source_id],
            |r| r.get(0),
        )?)
    }

    async fn replace_document(
        &self,
        doc: &DocumentRecord,
        chunks: &[NewChunk],
        model: &str,
    ) -> Result<Vec<i64>> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM chunks WHERE document_id = ?1", params![doc.id])?;
        tx.execute(
            "INSERT INTO documents (id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl, indexed)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0)
             ON CONFLICT(id) DO UPDATE SET title = excluded.title, url = excluded.url, author = excluded.author,
               updated_at = excluded.updated_at, content_hash = excluded.content_hash, acl = excluded.acl, indexed = 0",
            params![
                doc.id,
                doc.tenant_id,
                doc.source_id,
                doc.external_id,
                doc.title,
                doc.url,
                doc.author,
                doc.updated_at,
                doc.content_hash,
                serde_json::to_string(&doc.acl)?
            ],
        )?;
        let mut ids = Vec::with_capacity(chunks.len());
        {
            let mut stmt = tx.prepare(
                "INSERT INTO chunks (tenant_id, document_id, ordinal, text, embedding, model) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for c in chunks {
                stmt.execute(params![
                    doc.tenant_id,
                    doc.id,
                    c.ordinal,
                    c.text,
                    encode_vector(&c.embedding),
                    model
                ])?;
                ids.push(tx.last_insert_rowid());
            }
        }
        tx.commit()?;
        Ok(ids)
    }

    async fn set_document_acl(&self, doc_id: &str, acl: &[String]) -> Result<()> {
        self.conn().execute(
            "UPDATE documents SET acl = ?2, indexed = 0 WHERE id = ?1",
            params![doc_id, serde_json::to_string(acl)?],
        )?;
        Ok(())
    }

    async fn mark_indexed(&self, doc_id: &str) -> Result<()> {
        self.conn().execute(
            "UPDATE documents SET indexed = 1 WHERE id = ?1",
            params![doc_id],
        )?;
        Ok(())
    }

    async fn unindexed_documents(&self, tenant_id: &str) -> Result<Vec<String>> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT id FROM documents WHERE tenant_id = ?1 AND indexed = 0")?;
        let rows = stmt.query_map(params![tenant_id], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn delete_document(&self, doc_id: &str) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM chunks WHERE document_id = ?1", params![doc_id])?;
        tx.execute("DELETE FROM documents WHERE id = ?1", params![doc_id])?;
        tx.commit()?;
        Ok(())
    }

    async fn chunks_for_document(&self, doc_id: &str) -> Result<Vec<ChunkRow>> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT id, document_id, ordinal, text FROM chunks WHERE document_id = ?1 ORDER BY ordinal",
        )?;
        let rows = stmt.query_map(params![doc_id], chunk_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn get_chunks(&self, tenant_id: &str, ids: &[i64]) -> Result<Vec<ChunkRow>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let marks = vec!["?"; ids.len()].join(", ");
        let conn = self.conn();
        let mut stmt = conn.prepare(&format!(
            "SELECT id, document_id, ordinal, text FROM chunks WHERE tenant_id = ? AND id IN ({marks})"
        ))?;
        let mut args: Vec<rusqlite::types::Value> = vec![tenant_id.to_string().into()];
        args.extend(ids.iter().map(|i| rusqlite::types::Value::from(*i)));
        let rows = stmt.query_map(params_from_iter(args), chunk_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn passages_for_document(&self, doc_id: &str) -> Result<Vec<IndexedPassage>> {
        self.passages("c.document_id = ?1", doc_id)
    }

    async fn passages_for_tenant(&self, tenant_id: &str) -> Result<Vec<IndexedPassage>> {
        self.passages("c.tenant_id = ?1", tenant_id)
    }

    async fn upsert_principal(
        &self,
        tenant_id: &str,
        email: &str,
        name: Option<&str>,
    ) -> Result<()> {
        self.conn().execute(
            "INSERT INTO principals (tenant_id, email, name) VALUES (?1, ?2, ?3)
             ON CONFLICT(tenant_id, email) DO UPDATE SET name = COALESCE(excluded.name, principals.name)",
            params![tenant_id, email.trim().to_lowercase(), name],
        )?;
        Ok(())
    }

    async fn replace_group_members(
        &self,
        tenant_id: &str,
        group: &str,
        members: &[String],
        origin: &str,
    ) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM principal_groups WHERE tenant_id = ?1 AND grp = ?2 AND origin = ?3",
            params![tenant_id, group, origin],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO principal_groups (tenant_id, email, grp, origin) VALUES (?1, ?2, ?3, ?4)",
            )?;
            for m in members {
                stmt.execute(params![tenant_id, m.trim().to_lowercase(), group, origin])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    async fn set_manual_groups(
        &self,
        tenant_id: &str,
        email: &str,
        groups: &[String],
    ) -> Result<()> {
        let email = email.trim().to_lowercase();
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM principal_groups WHERE tenant_id = ?1 AND email = ?2 AND origin = 'manual'",
            params![tenant_id, email],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO principal_groups (tenant_id, email, grp, origin) VALUES (?1, ?2, ?3, 'manual')",
            )?;
            for g in groups {
                stmt.execute(params![tenant_id, email, g])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    async fn groups_for(&self, tenant_id: &str, email: &str) -> Result<Vec<String>> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT DISTINCT grp FROM principal_groups WHERE tenant_id = ?1 AND email = ?2",
        )?;
        let rows = stmt.query_map(params![tenant_id, email.trim().to_lowercase()], |r| {
            r.get(0)
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn put_secret(&self, tenant_id: &str, name: &str, sealed: &[u8]) -> Result<()> {
        self.conn().execute(
            "INSERT INTO secrets (tenant_id, name, sealed, updated_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(tenant_id, name) DO UPDATE SET sealed = excluded.sealed, updated_at = excluded.updated_at",
            params![tenant_id, name, sealed, now_rfc3339()],
        )?;
        Ok(())
    }

    async fn get_secret(&self, tenant_id: &str, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT sealed FROM secrets WHERE tenant_id = ?1 AND name = ?2",
                params![tenant_id, name],
                |r| r.get(0),
            )
            .optional()?)
    }

    async fn secret_names(&self, tenant_id: &str) -> Result<Vec<String>> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT name FROM secrets WHERE tenant_id = ?1 ORDER BY name")?;
        let rows = stmt.query_map(params![tenant_id], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    async fn bind_partition(
        &self,
        tenant_id: &str,
        partition: &str,
        email: &str,
        access: &str,
    ) -> Result<()> {
        self.conn().execute(
            "INSERT INTO partition_bindings (partition, tenant_id, email, access) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(partition) DO UPDATE SET tenant_id = excluded.tenant_id, email = excluded.email, access = excluded.access",
            params![partition, tenant_id, email.trim().to_lowercase(), access],
        )?;
        Ok(())
    }

    async fn partition_email(&self, tenant_id: &str, partition: &str) -> Result<Option<String>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT email FROM partition_bindings WHERE tenant_id = ?1 AND partition = ?2",
                params![tenant_id, partition],
                |r| r.get(0),
            )
            .optional()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vectors_round_trip() {
        let v = vec![0.5f32, -1.25, 3.0];
        assert_eq!(decode_vector(&encode_vector(&v)), v);
    }
}
