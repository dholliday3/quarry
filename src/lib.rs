//! Quarry: a permission-aware knowledge layer for agents, in one binary.
//!
//! Sources are synced by connectors (or pushed in), split into passages,
//! embedded, and indexed in three embedded stores: SQLite (records and
//! permissions), Tantivy (keyword) and an in-memory vector index. Every search
//! is filtered by the caller's permissions before ranking. Agents reach it over
//! MCP, a plain HTTP API, or OpenComputer's `httpMemory` contract.

pub mod acl;
pub mod api;
pub mod chunk;
pub mod config;
pub mod connectors;
pub mod db;
pub mod embed;
pub mod engine;
pub mod index;
pub mod parse;
pub mod rerank;
pub mod search;
pub mod secrets;
pub mod sync;
pub mod util;

pub use engine::Engine;
