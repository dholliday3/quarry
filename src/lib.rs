//! Quarry: a permission-aware knowledge layer for agents, in one binary.
//!
//! Sources are synced by connectors (or pushed in), split into passages,
//! embedded, written to a store (Postgres or SQLite) and indexed in a search
//! index (Postgres full-text and pgvector, or Tantivy and an in-memory vector
//! index). Every search is filtered by the caller's permissions before
//! ranking. Agents reach it over MCP, a plain HTTP API, or OpenComputer's
//! `httpMemory` contract.
//!
//! Layers, each depending only on those above it:
//! - `model`, `acl`, `util`: records and permission tokens.
//! - `store`, `index`: where records and search data live, behind traits.
//! - `chunk`, `parse`, `embed`, `rerank`: the ingest and ranking plug-ins.
//! - `engine`, `search`: ingest, permission expansion and hybrid search.
//! - `connectors`, `sync`: pulling sources and applying their events.
//! - `api`: HTTP, MCP and `httpMemory`.

pub mod acl;
pub mod api;
pub mod chunk;
pub mod config;
pub mod connectors;
pub mod embed;
pub mod engine;
pub mod index;
pub mod model;
pub mod parse;
pub mod pg;
pub mod rerank;
pub mod search;
pub mod secrets;
pub mod store;
pub mod sync;
pub mod util;

pub use engine::Engine;
