//! Connectors pull from a source system in resumable batches.
//!
//! Each connector is a plain client of the system's REST API (or the file
//! system). It reports documents with their ACL tokens, deletions, and the
//! group memberships it can see; the sync loop applies them and saves the
//! cursor after every batch, so an interrupted sync resumes where it stopped.
//!
//! The same events can be sent over HTTP to a `push` source, so a connector
//! can live outside this binary in any language. `docs/connectors.md` is the
//! contract; `tests/conformance` holds the checks every connector passes.

pub mod files;
pub mod google;
pub mod http;
pub mod slack;

use anyhow::{Result, bail};
use async_trait::async_trait;

use crate::engine::IncomingDocument;
use crate::model::Source;

#[derive(Clone, Debug)]
pub enum Event {
    Upsert(IncomingDocument),
    /// Remove one document by its id at the source.
    Delete(String),
    /// The complete set of external ids the source has now; every other
    /// document of this source is removed.
    Retain(Vec<String>),
    /// The complete set of external ids the source has now within the range
    /// `from <= id < to` (no upper bound when `to` is `None`); every other
    /// document of this source in that range is removed. For a connector
    /// that reads one slice at a time, such as a time window of one channel.
    RetainRange {
        from: String,
        to: Option<String>,
        keep: Vec<String>,
    },
    /// The full membership of a group token, as emails.
    Group {
        group: String,
        members: Vec<String>,
    },
    /// A person the source knows, for display names.
    Person {
        email: String,
        name: Option<String>,
    },
}

#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub events: Vec<Event>,
    /// Saved after the batch is applied and handed back on the next call.
    pub cursor: Option<String>,
    /// Whether another batch follows in this run.
    pub more: bool,
}

#[async_trait]
pub trait Connector: Send + Sync {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch>;
}

/// Build the connector a source's kind names, from its stored config.
pub fn build(source: &Source) -> Result<Box<dyn Connector>> {
    match source.kind.as_str() {
        "files" => Ok(Box::new(files::FilesConnector::from_config(
            &source.config,
        )?)),
        "slack" => Ok(Box::new(slack::SlackConnector::from_config(
            &source.config,
        )?)),
        "google_drive" => Ok(Box::new(google::DriveConnector::from_config(
            &source.config,
        )?)),
        "google_groups" => Ok(Box::new(google::GroupsConnector::from_config(
            &source.config,
        )?)),
        // Documents arrive through the push API; there is nothing to pull.
        "push" => Ok(Box::new(NoopConnector)),
        other => bail!(
            "unknown source kind {other:?}; expected files, slack, google_drive, google_groups or push"
        ),
    }
}

pub struct NoopConnector;

#[async_trait]
impl Connector for NoopConnector {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch> {
        Ok(Batch {
            events: Vec::new(),
            cursor: cursor.map(str::to_string),
            more: false,
        })
    }
}
