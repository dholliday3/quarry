//! Live checks against real services. They need accounts and keys, so they
//! are ignored by default; run them with the variables below set:
//!
//!     cargo test --test live -- --ignored
//!
//! | Test | Variables |
//! | --- | --- |
//! | embeddings | `QUARRY_LIVE_EMBEDDINGS_URL` (an OpenAI-compatible base URL, such as `https://api.openai.com/v1`), `QUARRY_LIVE_EMBEDDINGS_KEY`, `QUARRY_LIVE_EMBEDDINGS_MODEL` (default `text-embedding-3-small`) |
//! | rerank | `QUARRY_LIVE_RERANK_PROVIDER` (`cohere`, `voyage` or `jina`), `QUARRY_LIVE_RERANK_KEY` |
//! | slack | `QUARRY_LIVE_SLACK_TOKEN` (a bot token in at least one channel with messages) |
//! | google | `QUARRY_LIVE_GOOGLE_SERVICE_ACCOUNT` (path to the key JSON, with domain-wide delegation), `QUARRY_LIVE_GOOGLE_USER` (a user to crawl), `QUARRY_LIVE_GOOGLE_ADMIN` (an admin, for groups) |
//!
//! A test run without its variables fails and names what is missing.

mod common;

use std::sync::Arc;

use quarry::embed::OpenAiEmbedder;
use quarry::engine::{EngineOptions, IncomingDocument};
use quarry::rerank::{ApiReranker, Provider, Reranker};
use quarry::search::SearchRequest;
use quarry::sync::sync_source;

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name} to run this live test"))
}

fn doc(id: &str, title: &str, text: &str) -> IncomingDocument {
    IncomingDocument {
        external_id: id.into(),
        title: title.into(),
        text: text.into(),
        url: None,
        author: None,
        updated_at: None,
        acl: vec!["public".into()],
        file: None,
    }
}

#[tokio::test]
#[ignore = "needs an embeddings API key"]
async fn live_embeddings_find_meaning_without_shared_words() {
    let model = std::env::var("QUARRY_LIVE_EMBEDDINGS_MODEL")
        .unwrap_or_else(|_| "text-embedding-3-small".into());
    let embedder = OpenAiEmbedder::new(
        &var("QUARRY_LIVE_EMBEDDINGS_URL"),
        &model,
        Some(var("QUARRY_LIVE_EMBEDDINGS_KEY")),
        0.25,
    )
    .unwrap();
    let engine = common::engine_with(Arc::new(embedder), EngineOptions::default()).await;
    let tenant = engine.store.create_tenant("live").await.unwrap().id;
    let source = engine
        .store
        .create_source(&tenant, "push", "wiki", &serde_json::json!({}))
        .await
        .unwrap();
    engine
        .upsert_documents(
            &source,
            vec![
                doc(
                    "lodging",
                    "Lodging reimbursement",
                    "Accommodation is reimbursed up to 250 euros a night when travelling for work.",
                ),
                doc(
                    "garden",
                    "Office plants",
                    "The ficus in reception needs watering twice a week.",
                ),
                doc(
                    "vpn",
                    "Remote access",
                    "Connect through the corporate VPN before opening internal dashboards.",
                ),
            ],
        )
        .await
        .unwrap();
    let hits = engine
        .search(
            &tenant,
            &engine
                .principal(&tenant, Some("someone@acme.com"))
                .await
                .unwrap(),
            &SearchRequest {
                query: "how much can I spend on a hotel on a business trip".into(),
                limit: Some(3),
                sources: None,
                updated_after: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(hits[0].title, "Lodging reimbursement", "{hits:#?}");
}

#[tokio::test]
#[ignore = "needs a rerank API key"]
async fn live_rerank_puts_the_answer_first() {
    let provider = Provider::parse(&var("QUARRY_LIVE_RERANK_PROVIDER")).unwrap();
    let reranker = ApiReranker::new(provider, None, None, var("QUARRY_LIVE_RERANK_KEY")).unwrap();
    let docs = vec![
        "The cafeteria opens at eight.".to_string(),
        "To reset your password, open the account page and choose Forgot password.".to_string(),
        "Quarterly planning starts in March.".to_string(),
    ];
    let scores = reranker
        .rerank("I forgot my password, how do I get back in?", &docs)
        .await
        .unwrap();
    assert_eq!(scores.len(), 3);
    assert!(scores[1] > scores[0] && scores[1] > scores[2], "{scores:?}");
}

#[tokio::test]
#[ignore = "needs a Slack bot token"]
async fn live_slack_syncs() {
    let engine = common::engine().await;
    let tenant = engine.store.create_tenant("live").await.unwrap().id;
    let source = engine
        .store
        .create_source(
            &tenant,
            "slack",
            "slack",
            &serde_json::json!({ "token": "env:QUARRY_LIVE_SLACK_TOKEN", "include_private": true, "lookback_days": 1, "max_history_days": 30 }),
        ).await
        .unwrap();
    var("QUARRY_LIVE_SLACK_TOKEN");
    let first = sync_source(&engine, &source).await.unwrap();
    assert!(first.indexed > 0, "the bot sees messages: {first:?}");
    let again = sync_source(&engine, &source).await.unwrap();
    assert_eq!(again.indexed, 0, "nothing new on a second sync: {again:?}");
}

#[tokio::test]
#[ignore = "needs a Google service account with domain-wide delegation"]
async fn live_google_drive_and_groups_sync() {
    let key: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(var("QUARRY_LIVE_GOOGLE_SERVICE_ACCOUNT")).unwrap(),
    )
    .unwrap();
    let engine = common::engine().await;
    let tenant = engine.store.create_tenant("live").await.unwrap().id;
    let groups = engine
        .store
        .create_source(
            &tenant,
            "google_groups",
            "groups",
            &serde_json::json!({ "service_account": key, "admin": var("QUARRY_LIVE_GOOGLE_ADMIN") }),
        ).await
        .unwrap();
    let drive = engine
        .store
        .create_source(
            &tenant,
            "google_drive",
            "drive",
            &serde_json::json!({ "service_account": key, "users": [var("QUARRY_LIVE_GOOGLE_USER")] }),
        ).await
        .unwrap();
    sync_source(&engine, &groups).await.unwrap();
    let first = sync_source(&engine, &drive).await.unwrap();
    assert!(first.indexed > 0, "the user has files: {first:?}");
    let again = sync_source(&engine, &drive).await.unwrap();
    assert_eq!(again.indexed, 0, "nothing new on a second sync: {again:?}");
}
