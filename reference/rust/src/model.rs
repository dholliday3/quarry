//! The records Quarry keeps, shared by every store and search index.

use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};

use crate::util::sha256_hex;

#[derive(Clone, Debug, Serialize)]
pub struct Tenant {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TokenKind {
    /// Manages sources, secrets and people.
    Admin,
    /// Held by a platform; searches for the person it names per request.
    Service,
    /// Bound to one person.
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
    /// RFC 3339, to the millisecond.
    pub last_sync_at: Option<String>,
    pub last_error: Option<String>,
    /// A sync holds the source's lease now.
    pub syncing: bool,
    /// Someone asked for a sync (a webhook, the API) that has not started yet.
    pub sync_requested: bool,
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
    /// The search index has this version of the document.
    #[serde(skip)]
    pub indexed: bool,
}

/// A stored passage of a document, without its vector.
#[derive(Clone, Debug)]
pub struct ChunkRow {
    pub id: i64,
    pub document_id: String,
    pub ordinal: i64,
    pub text: String,
}

/// A passage about to be stored.
pub struct NewChunk {
    pub ordinal: i64,
    pub text: String,
    pub embedding: Vec<f32>,
}

/// A passage with everything a search index needs to find and filter it.
#[derive(Clone, Debug)]
pub struct IndexedPassage {
    pub chunk_id: i64,
    pub document_id: String,
    pub source_id: String,
    pub title: String,
    pub text: String,
    pub updated_at: Option<i64>,
    pub acl: Vec<String>,
    pub embedding: Vec<f32>,
}

/// The stable id of a document: the same source item always gets the same id.
pub fn document_id(source_id: &str, external_id: &str) -> String {
    format!(
        "doc_{}",
        &sha256_hex(&format!("{source_id}\u{1f}{external_id}"))[..24]
    )
}
