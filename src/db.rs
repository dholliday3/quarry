//! SQLite store: tenants, tokens, sources, documents, passages, people and
//! partition bindings. Every query is scoped by tenant.

use anyhow::{Context, Result, anyhow};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use crate::util::{new_id, now_rfc3339, random_hex, sha256_hex};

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
  UNIQUE (source_id, external_id)
);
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
  PRIMARY KEY (tenant_id, email, grp)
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

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TokenKind {
    Admin,
    Service,
    User,
}

impl TokenKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TokenKind::Admin => "admin",
            TokenKind::Service => "service",
            TokenKind::User => "user",
        }
    }
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "admin" => Ok(TokenKind::Admin),
            "service" => Ok(TokenKind::Service),
            "user" => Ok(TokenKind::User),
            other => Err(anyhow!("unknown token kind {other}")),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Tenant {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug)]
pub struct TokenRecord {
    pub tenant_id: String,
    pub kind: TokenKind,
    pub principal: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Source {
    pub id: String,
    pub tenant_id: String,
    pub kind: String,
    pub name: String,
    pub config: serde_json::Value,
    pub cursor: Option<String>,
    pub last_sync_at: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DocumentRecord {
    pub id: String,
    pub tenant_id: String,
    pub source_id: String,
    pub external_id: String,
    pub title: String,
    pub url: Option<String>,
    pub author: Option<String>,
    /// Unix seconds.
    pub updated_at: Option<i64>,
    pub content_hash: String,
    pub acl: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct ChunkRow {
    pub id: i64,
    pub document_id: String,
    pub ordinal: i64,
    pub text: String,
}

/// A passage with what the vector index needs to filter it.
#[derive(Clone, Debug)]
pub struct StoredVector {
    pub chunk_id: i64,
    pub document_id: String,
    pub source_id: String,
    pub updated_at: Option<i64>,
    pub acl: Vec<String>,
    pub embedding: Vec<f32>,
}

pub struct NewChunk {
    pub ordinal: i64,
    pub text: String,
    pub embedding: Vec<f32>,
}

pub fn encode_vector(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

pub fn decode_vector(b: &[u8]) -> Vec<f32> {
    let (chunks, _rest) = b.as_chunks::<4>();
    chunks.iter().map(|c| f32::from_le_bytes(*c)).collect()
}

/// The stable id of a document: the same source item always gets the same id.
pub fn document_id(source_id: &str, external_id: &str) -> String {
    format!(
        "doc_{}",
        &sha256_hex(&format!("{source_id}\u{1f}{external_id}"))[..24]
    )
}

pub struct Store {
    conn: Mutex<Connection>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open {}", path.display()))?;
        conn.execute_batch(SCHEMA)?;
        Ok(Store {
            conn: Mutex::new(conn),
        })
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(Store {
            conn: Mutex::new(conn),
        })
    }

    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().expect("sqlite mutex poisoned")
    }

    // ---- tenants ----

    pub fn create_tenant(&self, name: &str) -> Result<Tenant> {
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

    pub fn list_tenants(&self) -> Result<Vec<Tenant>> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT id, name FROM tenants ORDER BY created_at")?;
        let rows = stmt.query_map([], |r| {
            Ok(Tenant {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Find a tenant by id or by name.
    pub fn find_tenant(&self, id_or_name: &str) -> Result<Option<Tenant>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT id, name FROM tenants WHERE id = ?1 OR name = ?1",
                params![id_or_name],
                |r| {
                    Ok(Tenant {
                        id: r.get(0)?,
                        name: r.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    // ---- tokens ----

    /// Create a token and return its plain value, which is never stored.
    pub fn create_token(
        &self,
        tenant_id: &str,
        kind: TokenKind,
        principal: Option<&str>,
        label: Option<&str>,
    ) -> Result<String> {
        if kind == TokenKind::User && principal.is_none() {
            return Err(anyhow!("a user token needs the person's email"));
        }
        let plain = format!("qry_{}", random_hex(32));
        self.conn().execute(
            "INSERT INTO api_tokens (hash, tenant_id, kind, principal, label, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![sha256_hex(&plain), tenant_id, kind.as_str(), principal.map(|p| p.trim().to_lowercase()), label, now_rfc3339()],
        )?;
        Ok(plain)
    }

    pub fn lookup_token(&self, plain: &str) -> Result<Option<TokenRecord>> {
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

    // ---- sources ----

    pub fn create_source(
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
        self.get_source(tenant_id, &id)?
            .ok_or_else(|| anyhow!("source vanished"))
    }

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
        })
    }

    const SOURCE_COLS: &'static str =
        "id, tenant_id, kind, name, config, cursor, last_sync_at, last_error";

    pub fn get_source(&self, tenant_id: &str, id: &str) -> Result<Option<Source>> {
        let sql = format!(
            "SELECT {} FROM sources WHERE tenant_id = ?1 AND (id = ?2 OR name = ?2)",
            Self::SOURCE_COLS
        );
        Ok(self
            .conn()
            .query_row(&sql, params![tenant_id, id], Self::source_from_row)
            .optional()?)
    }

    /// A source by id alone, for webhooks that authenticate by signature.
    pub fn get_source_by_id(&self, id: &str) -> Result<Option<Source>> {
        let sql = format!("SELECT {} FROM sources WHERE id = ?1", Self::SOURCE_COLS);
        Ok(self
            .conn()
            .query_row(&sql, params![id], Self::source_from_row)
            .optional()?)
    }

    pub fn list_sources(&self, tenant_id: &str) -> Result<Vec<Source>> {
        let sql = format!(
            "SELECT {} FROM sources WHERE tenant_id = ?1 ORDER BY created_at",
            Self::SOURCE_COLS
        );
        let conn = self.conn();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![tenant_id], Self::source_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn all_sources(&self) -> Result<Vec<Source>> {
        let sql = format!(
            "SELECT {} FROM sources ORDER BY created_at",
            Self::SOURCE_COLS
        );
        let conn = self.conn();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], Self::source_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn save_cursor(&self, source_id: &str, cursor: Option<&str>) -> Result<()> {
        self.conn().execute(
            "UPDATE sources SET cursor = ?2 WHERE id = ?1",
            params![source_id, cursor],
        )?;
        Ok(())
    }

    pub fn finish_sync(&self, source_id: &str, error: Option<&str>) -> Result<()> {
        self.conn().execute(
            "UPDATE sources SET last_sync_at = ?2, last_error = ?3 WHERE id = ?1",
            params![
                source_id,
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                error
            ],
        )?;
        Ok(())
    }

    // ---- documents and passages ----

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
        })
    }

    const DOC_COLS: &'static str =
        "id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl";

    pub fn get_document(&self, tenant_id: &str, id: &str) -> Result<Option<DocumentRecord>> {
        let sql = format!(
            "SELECT {} FROM documents WHERE tenant_id = ?1 AND id = ?2",
            Self::DOC_COLS
        );
        Ok(self
            .conn()
            .query_row(&sql, params![tenant_id, id], Self::document_from_row)
            .optional()?)
    }

    pub fn documents_for_source(&self, source_id: &str) -> Result<Vec<DocumentRecord>> {
        let sql = format!(
            "SELECT {} FROM documents WHERE source_id = ?1",
            Self::DOC_COLS
        );
        let conn = self.conn();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![source_id], Self::document_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn count_documents(&self, tenant_id: &str, source_id: Option<&str>) -> Result<i64> {
        Ok(match source_id {
            Some(s) => self.conn().query_row(
                "SELECT COUNT(*) FROM documents WHERE tenant_id = ?1 AND source_id = ?2",
                params![tenant_id, s],
                |r| r.get(0),
            )?,
            None => self.conn().query_row(
                "SELECT COUNT(*) FROM documents WHERE tenant_id = ?1",
                params![tenant_id],
                |r| r.get(0),
            )?,
        })
    }

    /// Insert or replace a document and all its passages in one transaction.
    /// Returns the new passages' ids, in order.
    pub fn replace_document(
        &self,
        doc: &DocumentRecord,
        chunks: &[NewChunk],
        model: &str,
    ) -> Result<Vec<i64>> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM chunks WHERE document_id = ?1", params![doc.id])?;
        tx.execute(
            "INSERT INTO documents (id, tenant_id, source_id, external_id, title, url, author, updated_at, content_hash, acl)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(id) DO UPDATE SET title = excluded.title, url = excluded.url, author = excluded.author,
               updated_at = excluded.updated_at, content_hash = excluded.content_hash, acl = excluded.acl",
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

    pub fn update_document_acl(&self, doc_id: &str, acl: &[String]) -> Result<()> {
        self.conn().execute(
            "UPDATE documents SET acl = ?2 WHERE id = ?1",
            params![doc_id, serde_json::to_string(acl)?],
        )?;
        Ok(())
    }

    pub fn delete_document(&self, doc_id: &str) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM chunks WHERE document_id = ?1", params![doc_id])?;
        tx.execute("DELETE FROM documents WHERE id = ?1", params![doc_id])?;
        tx.commit()?;
        Ok(())
    }

    pub fn chunks_for_document(&self, doc_id: &str) -> Result<Vec<ChunkRow>> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT id, document_id, ordinal, text FROM chunks WHERE document_id = ?1 ORDER BY ordinal")?;
        let rows = stmt.query_map(params![doc_id], |r| {
            Ok(ChunkRow {
                id: r.get(0)?,
                document_id: r.get(1)?,
                ordinal: r.get(2)?,
                text: r.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn get_chunk(&self, tenant_id: &str, chunk_id: i64) -> Result<Option<ChunkRow>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT id, document_id, ordinal, text FROM chunks WHERE tenant_id = ?1 AND id = ?2",
                params![tenant_id, chunk_id],
                |r| Ok(ChunkRow { id: r.get(0)?, document_id: r.get(1)?, ordinal: r.get(2)?, text: r.get(3)? }),
            )
            .optional()?)
    }

    /// Every passage of a tenant with its vector, for loading the vector index.
    pub fn vectors_for_tenant(&self, tenant_id: &str) -> Result<Vec<StoredVector>> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT c.id, c.document_id, d.source_id, d.updated_at, d.acl, c.embedding
             FROM chunks c JOIN documents d ON d.id = c.document_id
             WHERE c.tenant_id = ?1 AND c.embedding IS NOT NULL",
        )?;
        let rows = stmt.query_map(params![tenant_id], |r| {
            let acl: String = r.get(4)?;
            let blob: Vec<u8> = r.get(5)?;
            Ok(StoredVector {
                chunk_id: r.get(0)?,
                document_id: r.get(1)?,
                source_id: r.get(2)?,
                updated_at: r.get(3)?,
                acl: serde_json::from_str(&acl).unwrap_or_default(),
                embedding: decode_vector(&blob),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Every passage of a tenant with its document's fields, for rebuilding
    /// the keyword index.
    pub fn passages_for_tenant(&self, tenant_id: &str) -> Result<Vec<crate::index::PassageEntry>> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT c.id, c.document_id, d.source_id, d.title, c.text, d.updated_at, d.acl
             FROM chunks c JOIN documents d ON d.id = c.document_id
             WHERE c.tenant_id = ?1",
        )?;
        let rows = stmt.query_map(params![tenant_id], |r| {
            let acl: String = r.get(6)?;
            Ok(crate::index::PassageEntry {
                chunk_id: r.get(0)?,
                document_id: r.get(1)?,
                source_id: r.get(2)?,
                title: r.get(3)?,
                text: r.get(4)?,
                updated_at: r.get(5)?,
                acl: serde_json::from_str(&acl).unwrap_or_default(),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    // ---- people ----

    pub fn upsert_principal(&self, tenant_id: &str, email: &str, name: Option<&str>) -> Result<()> {
        self.conn().execute(
            "INSERT INTO principals (tenant_id, email, name) VALUES (?1, ?2, ?3)
             ON CONFLICT(tenant_id, email) DO UPDATE SET name = COALESCE(excluded.name, principals.name)",
            params![tenant_id, email.trim().to_lowercase(), name],
        )?;
        Ok(())
    }

    /// Replace the members of one group, as a source reports them.
    pub fn replace_group_members(
        &self,
        tenant_id: &str,
        group: &str,
        members: &[String],
        origin: &str,
    ) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM principal_groups WHERE tenant_id = ?1 AND grp = ?2",
            params![tenant_id, group],
        )?;
        {
            let mut stmt =
                tx.prepare("INSERT OR IGNORE INTO principal_groups (tenant_id, email, grp, origin) VALUES (?1, ?2, ?3, ?4)")?;
            for m in members {
                stmt.execute(params![tenant_id, m.trim().to_lowercase(), group, origin])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Replace the groups one person was given by hand.
    pub fn set_manual_groups(&self, tenant_id: &str, email: &str, groups: &[String]) -> Result<()> {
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

    pub fn groups_for(&self, tenant_id: &str, email: &str) -> Result<Vec<String>> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT grp FROM principal_groups WHERE tenant_id = ?1 AND email = ?2")?;
        let rows = stmt.query_map(params![tenant_id, email.trim().to_lowercase()], |r| {
            r.get(0)
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    // ---- secrets ----

    pub fn put_secret(&self, tenant_id: &str, name: &str, sealed: &[u8]) -> Result<()> {
        self.conn().execute(
            "INSERT INTO secrets (tenant_id, name, sealed, updated_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(tenant_id, name) DO UPDATE SET sealed = excluded.sealed, updated_at = excluded.updated_at",
            params![tenant_id, name, sealed, now_rfc3339()],
        )?;
        Ok(())
    }

    pub fn get_secret(&self, tenant_id: &str, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT sealed FROM secrets WHERE tenant_id = ?1 AND name = ?2",
                params![tenant_id, name],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub fn secret_names(&self, tenant_id: &str) -> Result<Vec<String>> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT name FROM secrets WHERE tenant_id = ?1 ORDER BY name")?;
        let rows = stmt.query_map(params![tenant_id], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    // ---- httpMemory partitions ----

    pub fn bind_partition(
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

    /// The person a partition acts for, only if it is bound in this tenant.
    pub fn partition_email(&self, tenant_id: &str, partition: &str) -> Result<Option<String>> {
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
    fn tokens_are_hashed_and_scoped() {
        let s = Store::open_in_memory().unwrap();
        let t = s.create_tenant("acme").unwrap();
        let tok = s
            .create_token(&t.id, TokenKind::Service, None, None)
            .unwrap();
        let rec = s.lookup_token(&tok).unwrap().unwrap();
        assert_eq!(rec.tenant_id, t.id);
        assert_eq!(rec.kind, TokenKind::Service);
        assert!(s.lookup_token("qry_nope").unwrap().is_none());
        assert!(s.create_token(&t.id, TokenKind::User, None, None).is_err());
    }

    #[test]
    fn vectors_round_trip() {
        let v = vec![0.5f32, -1.25, 3.0];
        assert_eq!(decode_vector(&encode_vector(&v)), v);
    }

    #[test]
    fn group_membership_replaces() {
        let s = Store::open_in_memory().unwrap();
        let t = s.create_tenant("acme").unwrap();
        s.replace_group_members(
            &t.id,
            "group:slack:C1",
            &["a@x.com".into(), "b@x.com".into()],
            "src",
        )
        .unwrap();
        s.replace_group_members(&t.id, "group:slack:C1", &["b@x.com".into()], "src")
            .unwrap();
        assert!(s.groups_for(&t.id, "a@x.com").unwrap().is_empty());
        assert_eq!(
            s.groups_for(&t.id, "B@x.com").unwrap(),
            vec!["group:slack:C1"]
        );
    }
}
