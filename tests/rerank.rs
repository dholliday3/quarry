//! The reranker plug-in point, against a fake rerank API.

mod common;

use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::routing::post;
use serde_json::{Value, json};
use std::sync::Arc;

use quarry::embed::HashEmbedder;
use quarry::engine::{EngineOptions, IncomingDocument};
use quarry::rerank::{ApiReranker, Provider};
use quarry::search::SearchRequest;

/// Scores each document by whether it mentions "answer", in the given shape.
async fn fake(State(shape): State<&'static str>, Json(body): Json<Value>) -> Json<Value> {
    let docs = body["documents"].as_array().unwrap();
    let scored: Vec<Value> = docs
        .iter()
        .enumerate()
        .map(|(i, d)| json!({ "index": i, "relevance_score": if d.as_str().unwrap().contains("answer") { 0.9 } else { 0.1 } }))
        .collect();
    if shape == "voyage" {
        Json(json!({ "data": scored }))
    } else {
        Json(json!({ "results": scored }))
    }
}

async fn serve(shape: &'static str) -> String {
    let app = Router::new().route("/rerank", post(fake)).with_state(shape);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/rerank", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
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

async fn search_with(provider: Provider, url: Option<String>) -> Vec<String> {
    let reranker = ApiReranker::new(provider, url, None, "key".into()).unwrap();
    let engine = common::engine_with(
        Arc::new(HashEmbedder::new(256)),
        EngineOptions {
            reranker: Some(Arc::new(reranker)),
            ..Default::default()
        },
    )
    .await;
    let tenant = engine.store.create_tenant("acme").await.unwrap().id;
    let source = engine
        .store
        .create_source(&tenant, "push", "wiki", &json!({}))
        .await
        .unwrap();
    engine
        .upsert_documents(
            &source,
            vec![
                doc(
                    "a",
                    "Parking parking parking",
                    "parking parking garage parking level parking",
                ),
                doc("b", "Parking note", "the answer: visitors park on level 2"),
            ],
        )
        .await
        .unwrap();
    let anyone = engine.principal(&tenant, None).await.unwrap();
    engine
        .search(
            &tenant,
            &anyone,
            &SearchRequest {
                query: "parking".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .into_iter()
        .map(|h| h.title)
        .collect()
}

#[tokio::test]
async fn reranker_reorders_hits() {
    // Keyword ranking puts the repetitive document first; the reranker
    // prefers the one that answers.
    for (provider, shape) in [
        (Provider::Cohere, "cohere"),
        (Provider::Voyage, "voyage"),
        (Provider::Jina, "jina"),
    ] {
        let titles = search_with(provider, Some(serve(shape).await)).await;
        assert_eq!(
            titles,
            vec!["Parking note", "Parking parking parking"],
            "{shape}"
        );
    }
}

#[tokio::test]
async fn a_failing_reranker_keeps_the_fused_order() {
    let titles = search_with(Provider::Cohere, Some("http://127.0.0.1:9/rerank".into())).await;
    assert_eq!(titles.len(), 2);
    assert_eq!(titles[0], "Parking parking parking");
}
