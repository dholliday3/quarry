//! Connector conformance.
//!
//! Every connector runs the same scenario against a fake of its source
//! system: a full sync, a sync with nothing new, edits and new documents, a
//! permission change, a team membership change and a deletion. After each
//! step, the check asks Quarry, as each of four people, for a word that only
//! one document holds, and compares who finds it with who may open it in the
//! source system. A connector passes when the two always agree.
//!
//! To add a connector: write an `Adapter` that serves the `Model` in the
//! system's own terms and runs the connector (or pushes), then add one test
//! line at the bottom. `docs/connectors.md` walks through it.

#[path = "../common/mod.rs"]
mod common;
mod example;
mod files;
mod google;
mod model;
mod push;
mod slack;

use async_trait::async_trait;
use common::TestServer;
use model::*;
use quarry::search::SearchRequest;

/// What one sync did, as the adapter saw it.
#[derive(Debug, Default)]
pub struct Synced {
    pub indexed: usize,
    pub deleted: usize,
}

impl From<quarry::sync::SyncReport> for Synced {
    fn from(r: quarry::sync::SyncReport) -> Self {
        Synced {
            indexed: r.indexed,
            deleted: r.deleted,
        }
    }
}

#[async_trait]
pub trait Adapter: Send {
    /// Create the source (or sources) in Quarry and start any fake server.
    async fn setup(&mut self, server: &TestServer, model: &Shared);
    /// Bring Quarry in step with the model: run the connector, or push.
    async fn sync(&mut self, server: &TestServer, model: &Shared) -> Synced;
}

/// Who finds `word`, among the four people.
async fn who_finds(server: &TestServer, word: &str) -> Vec<String> {
    let mut out = Vec::new();
    for person in PEOPLE {
        let principal = server
            .engine
            .principal(&server.tenant, Some(person))
            .await
            .unwrap();
        let hits = server
            .engine
            .search(
                &server.tenant,
                &principal,
                &SearchRequest {
                    query: word.into(),
                    limit: Some(10),
                    sources: None,
                    updated_after: None,
                },
            )
            .await
            .unwrap();
        // The hash embedder in tests finds loose neighbours too; count only
        // hits that hold the word.
        if hits.iter().any(|h| {
            h.snippet.to_lowercase().contains(word) || h.title.to_lowercase().contains(word)
        }) {
            out.push(person.to_string());
        }
    }
    out
}

async fn expect(server: &TestServer, step: &str, word: &str, who: &[&str]) {
    let found = who_finds(server, word).await;
    let want: Vec<String> = who.iter().map(|s| s.to_string()).collect();
    assert_eq!(
        found, want,
        "after {step}: who finds {word:?} (left) differs from who may open it (right)"
    );
}

async fn count(server: &TestServer) -> i64 {
    server
        .engine
        .store
        .count_documents(&server.tenant, None)
        .await
        .unwrap()
}

pub async fn run(mut adapter: impl Adapter) {
    let server = common::start().await;
    let model: Shared = Default::default();
    {
        let mut m = model.lock().unwrap();
        m.set_team("eng", &[BOB]);
        m.add(
            "roadmap",
            "Roadmap",
            "The quarterly roadmap covers the falcon launch.",
            Audience::Everyone,
        );
        m.add(
            "salary",
            "Salary bands",
            "Compensation bands for the heron level.",
            people(&[ALICE]),
        );
        m.add(
            "incident",
            "Incident review",
            "Root cause of the osprey outage.",
            Audience::Team("eng".into()),
        );
        m.add(
            "retro",
            "Retro notes",
            "What went well in the pelican sprint.",
            people(&[BOB, CAROL]),
        );
    }
    adapter.setup(&server, &model).await;

    // 1. Full sync.
    let s = adapter.sync(&server, &model).await;
    assert_eq!(s.indexed, 4, "full sync indexes every document: {s:?}");
    assert_eq!(count(&server).await, 4);
    let step = "the full sync";
    expect(&server, step, "falcon", &[ALICE, BOB, CAROL, DAVE]).await;
    expect(&server, step, "heron", &[ALICE]).await;
    expect(&server, step, "osprey", &[BOB]).await;
    expect(&server, step, "pelican", &[BOB, CAROL]).await;
    // The full text comes back for an agent to read.
    let alice = server
        .engine
        .principal(&server.tenant, Some(ALICE))
        .await
        .unwrap();
    let hit = server
        .engine
        .search(
            &server.tenant,
            &alice,
            &SearchRequest {
                query: "heron".into(),
                limit: Some(1),
                sources: None,
                updated_after: None,
            },
        )
        .await
        .unwrap()
        .remove(0);
    let doc = server
        .engine
        .fetch(&server.tenant, &alice, &hit.document_id)
        .await
        .unwrap()
        .expect("alice can fetch what she found");
    assert!(doc.text.contains("Compensation bands for the heron level."));

    // 2. Nothing changed.
    let s = adapter.sync(&server, &model).await;
    assert_eq!(
        (s.indexed, s.deleted),
        (0, 0),
        "a sync with no changes indexes and deletes nothing: {s:?}"
    );
    assert_eq!(count(&server).await, 4);

    // 3. An edit and a new document.
    {
        let mut m = model.lock().unwrap();
        m.edit(
            "roadmap",
            "The quarterly roadmap now covers the kestrel launch.",
        );
        m.add(
            "handbook",
            "Handbook",
            "How we work, from the egret onboarding guide.",
            Audience::Everyone,
        );
    }
    adapter.sync(&server, &model).await;
    let step = "an edit and a new document";
    assert_eq!(count(&server).await, 5);
    expect(&server, step, "kestrel", &[ALICE, BOB, CAROL, DAVE]).await;
    expect(&server, step, "falcon", &[]).await;
    expect(&server, step, "egret", &[ALICE, BOB, CAROL, DAVE]).await;

    // 4. A document shared with someone else instead.
    model.lock().unwrap().share("salary", people(&[CAROL]));
    adapter.sync(&server, &model).await;
    expect(&server, "a permission change", "heron", &[CAROL]).await;

    // 5. The team changes.
    model.lock().unwrap().set_team("eng", &[DAVE]);
    adapter.sync(&server, &model).await;
    expect(&server, "a team change", "osprey", &[DAVE]).await;

    // 6. A deletion.
    model.lock().unwrap().remove("retro");
    let s = adapter.sync(&server, &model).await;
    assert!(s.deleted >= 1, "the deletion is reported: {s:?}");
    assert_eq!(count(&server).await, 4);
    expect(&server, "a deletion", "pelican", &[]).await;
    // Everything else is as it was.
    let step = "all steps";
    expect(&server, step, "kestrel", &[ALICE, BOB, CAROL, DAVE]).await;
    expect(&server, step, "heron", &[CAROL]).await;
    expect(&server, step, "osprey", &[DAVE]).await;
}

#[tokio::test]
async fn files_connector_conforms() {
    run(files::Files::default()).await;
}

#[tokio::test]
async fn slack_connector_conforms() {
    run(slack::Slack::default()).await;
}

#[tokio::test]
async fn google_drive_and_groups_connectors_conform() {
    run(google::Google::default()).await;
}

#[tokio::test]
async fn push_connector_in_python_conforms() {
    run(push::PythonPush::default()).await;
}

#[tokio::test]
async fn example_rust_connector_conforms() {
    run(example::Notes::default()).await;
}
