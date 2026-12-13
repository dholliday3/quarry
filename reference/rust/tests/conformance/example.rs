//! A worked example of a new built-in connector, as `docs/connectors.md`
//! describes: "Notes", a made-up service whose API lists notes changed since
//! a version number. The connector is a plain `Connector`; the adapter runs
//! it with `sync_with`, which is what `sync_source` does once the connector
//! is registered in `connectors::build`.

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::common::TestServer;
use crate::model::*;
use crate::{Adapter, Synced};
use quarry::connectors::{Batch, Connector, Event};
use quarry::engine::IncomingDocument;
use quarry::model::Source;

// ---- the connector --------------------------------------------------------

/// One page of the Notes "API": notes changed after a version, oldest first.
struct Page {
    notes: Vec<Doc>,
    deleted: Vec<String>,
    /// The version to ask from next.
    next: u64,
    has_more: bool,
}

/// The Notes "API": in a real connector these are HTTP calls.
trait NotesApi: Send + Sync {
    fn changes(&self, after: u64, limit: usize) -> Page;
    fn teams(&self) -> Vec<(String, Vec<String>)>;
}

/// What the connector remembers between batches and runs.
#[derive(Default, Serialize, Deserialize)]
struct NotesCursor {
    version: u64,
}

pub struct NotesConnector<A> {
    api: A,
    page: usize,
}

#[async_trait]
impl<A: NotesApi> Connector for NotesConnector<A> {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch> {
        let state: NotesCursor = cursor
            .and_then(|c| serde_json::from_str(c).ok())
            .unwrap_or_default();
        let mut events = Vec::new();
        // Memberships first, so the documents below are visible right away.
        for (team, members) in self.api.teams() {
            events.push(Event::Group {
                group: format!("group:notes:{team}"),
                members,
            });
        }
        let page = self.api.changes(state.version, self.page);
        for n in page.notes {
            events.push(Event::Upsert(IncomingDocument {
                external_id: n.key.clone(),
                title: n.title.clone(),
                text: n.body.clone(),
                url: Some(format!("https://notes.example/{}", n.key)),
                author: None,
                updated_at: Some(1_765_000_000 + n.updated as i64),
                acl: match &n.audience {
                    Audience::Everyone => vec!["public".into()],
                    Audience::People(p) => p.iter().map(|e| format!("user:{e}")).collect(),
                    Audience::Team(t) => vec![format!("group:notes:{t}")],
                },
                file: None,
            }));
        }
        events.extend(page.deleted.into_iter().map(Event::Delete));
        Ok(Batch {
            events,
            // Saved once this batch is applied; a failed run resumes here.
            cursor: Some(serde_json::to_string(&NotesCursor { version: page.next })?),
            more: page.has_more,
        })
    }
}

// ---- the fake service and the adapter --------------------------------------

#[derive(Clone)]
struct FakeNotes(Shared);

impl NotesApi for FakeNotes {
    fn changes(&self, after: u64, limit: usize) -> Page {
        let m = self.0.lock().unwrap();
        let pending: Vec<&(u64, String)> = m.log.iter().filter(|(s, _)| *s > after).collect();
        let taken = &pending[..pending.len().min(limit)];
        let mut page = Page {
            notes: Vec::new(),
            deleted: Vec::new(),
            next: taken.last().map(|(s, _)| *s).unwrap_or(m.seq),
            has_more: pending.len() > limit,
        };
        for (seq, key) in taken {
            match m.docs.get(key) {
                Some(d) if d.updated == *seq => page.notes.push(d.clone()),
                Some(_) => {} // a later change to the same note follows
                None => page.deleted.push(key.clone()),
            }
        }
        page
    }

    fn teams(&self) -> Vec<(String, Vec<String>)> {
        let m = self.0.lock().unwrap();
        m.teams
            .iter()
            .map(|(t, p)| (t.clone(), p.clone()))
            .collect()
    }
}

#[derive(Default)]
pub struct Notes {
    source: Option<Source>,
}

#[async_trait]
impl Adapter for Notes {
    async fn setup(&mut self, server: &TestServer, _model: &Shared) {
        self.source = Some(
            server
                .engine
                .store
                .create_source(&server.tenant, "notes", "notes", &serde_json::json!({}))
                .await
                .unwrap(),
        );
    }

    async fn sync(&mut self, server: &TestServer, model: &Shared) -> Synced {
        let connector = NotesConnector {
            api: FakeNotes(model.clone()),
            page: 2,
        };
        quarry::sync::sync_with(&server.engine, self.source.as_ref().unwrap(), &connector)
            .await
            .unwrap()
            .into()
    }
}

// ---- resuming after a failure -------------------------------------------------

/// Fails on one call, to show a sync resumes from the last saved cursor.
struct FailOnce<C> {
    inner: C,
    fail_on: usize,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl<C: Connector> Connector for FailOnce<C> {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch> {
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if n == self.fail_on {
            anyhow::bail!("the service went away");
        }
        self.inner.next_batch(cursor).await
    }
}

#[tokio::test]
async fn a_failed_sync_resumes_from_the_last_batch() {
    let server = crate::common::start().await;
    let model: Shared = Default::default();
    {
        let mut m = model.lock().unwrap();
        for i in 0..6 {
            m.add(
                &format!("n{i}"),
                "Note",
                &format!("note number {i}"),
                Audience::Everyone,
            );
        }
    }
    let source = server
        .engine
        .store
        .create_source(&server.tenant, "notes", "notes", &serde_json::json!({}))
        .await
        .unwrap();
    let connector = FailOnce {
        inner: NotesConnector {
            api: FakeNotes(model.clone()),
            page: 2,
        },
        fail_on: 1,
        calls: Default::default(),
    };
    let err = quarry::sync::sync_with(&server.engine, &source, &connector)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("went away"));
    assert_eq!(
        server
            .engine
            .store
            .count_documents(&server.tenant, None)
            .await
            .unwrap(),
        2,
        "the first batch was kept"
    );
    let stored = server
        .engine
        .store
        .get_source(&server.tenant, &source.id)
        .await
        .unwrap()
        .unwrap();
    assert!(stored.last_error.is_some(), "the failure is recorded");

    let report = quarry::sync::sync_with(&server.engine, &source, &connector)
        .await
        .unwrap();
    assert_eq!(
        report.indexed, 4,
        "the rerun picks up after the first batch"
    );
    assert_eq!(
        server
            .engine
            .store
            .count_documents(&server.tenant, None)
            .await
            .unwrap(),
        6
    );
}
