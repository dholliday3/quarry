#![allow(dead_code)]

use std::sync::Arc;

use quarry::Engine;
use quarry::db::TokenKind;
use quarry::embed::HashEmbedder;

pub struct TestServer {
    pub base: String,
    pub engine: Arc<Engine>,
    pub tenant: String,
    pub admin: String,
    pub service: String,
    pub http: reqwest::Client,
}

pub fn engine() -> Arc<Engine> {
    Engine::in_memory(Arc::new(HashEmbedder::new(256))).unwrap()
}

pub async fn start() -> TestServer {
    let engine = engine();
    let tenant = engine.store.create_tenant("acme").unwrap().id;
    let admin = engine
        .store
        .create_token(&tenant, TokenKind::Admin, None, None)
        .unwrap();
    let service = engine
        .store
        .create_token(&tenant, TokenKind::Service, None, None)
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = quarry::api::router(engine.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    TestServer {
        base,
        engine,
        tenant,
        admin,
        service,
        http: reqwest::Client::new(),
    }
}
