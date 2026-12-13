#![allow(dead_code)]

use std::sync::Arc;

use quarry::Engine;
use quarry::embed::{Embedder, HashEmbedder};
use quarry::engine::EngineOptions;
use quarry::index::postgres::PgIndex;
use quarry::model::TokenKind;
use quarry::store::postgres::PgStore;

pub struct TestServer {
    pub base: String,
    pub engine: Arc<Engine>,
    pub tenant: String,
    pub admin: String,
    pub service: String,
    pub http: reqwest::Client,
}

/// Which backend the tests run on: Postgres when `QUARRY_TEST_DATABASE_URL`
/// is set (each test gets a schema of its own), otherwise SQLite in memory.
pub fn backend() -> &'static str {
    if test_database_url().is_some() {
        "postgres"
    } else {
        "sqlite"
    }
}

fn test_database_url() -> Option<String> {
    std::env::var("QUARRY_TEST_DATABASE_URL")
        .ok()
        .filter(|v| !v.is_empty())
}

/// A database URL whose connections see only a new, empty schema; `None`
/// when the tests run on SQLite.
pub async fn fresh_database_url() -> Option<String> {
    let base = test_database_url()?;
    let schema = format!("t_{}", quarry::util::random_hex(6));
    let (client, conn) = tokio_postgres::connect(&base, tokio_postgres::NoTls)
        .await
        .expect("connect to the test database");
    tokio::spawn(conn);
    // The vector extension lives in `public`, shared by every test schema.
    client
        .batch_execute(&format!(
            // The same lock the index migration takes, so the two never race.
            "BEGIN; SELECT pg_advisory_xact_lock({}); CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;
             COMMIT; CREATE SCHEMA {schema};",
            0x5175_6172_7279_0002_i64
        ))
        .await
        .expect("prepare a test schema");
    let sep = if base.contains('?') { '&' } else { '?' };
    Some(format!(
        "{base}{sep}options=-c%20search_path%3D{schema}%2Cpublic"
    ))
}

pub async fn engine() -> Arc<Engine> {
    engine_with(Arc::new(HashEmbedder::new(256)), EngineOptions::default()).await
}

pub async fn engine_with(embedder: Arc<dyn Embedder>, options: EngineOptions) -> Arc<Engine> {
    match fresh_database_url().await {
        Some(url) => {
            let pool = quarry::pg::connect(&url, 4).unwrap();
            Engine::new(
                Arc::new(PgStore::new(pool.clone()).await.unwrap()),
                Arc::new(PgIndex::new(pool).await.unwrap()),
                embedder,
                options,
            )
            .unwrap()
        }
        None => Engine::in_memory(embedder, options).unwrap(),
    }
}

pub async fn start() -> TestServer {
    serve(engine().await).await
}

pub async fn serve(engine: Arc<Engine>) -> TestServer {
    let tenant = engine.store.create_tenant("acme").await.unwrap().id;
    let admin = engine
        .store
        .create_token(&tenant, TokenKind::Admin, None, None)
        .await
        .unwrap();
    let service = engine
        .store
        .create_token(&tenant, TokenKind::Service, None, None)
        .await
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

/// A one-page PDF containing `text`.
pub fn pdf(text: &str) -> Vec<u8> {
    use lopdf::content::{Content, Operation};
    use lopdf::{Document, Object, Stream, dictionary};
    let mut doc = Document::with_version("1.5");
    let pages_id = doc.new_object_id();
    let font_id = doc.add_object(
        dictionary! { "Type" => "Font", "Subtype" => "Type1", "BaseFont" => "Helvetica" },
    );
    let resources_id = doc.add_object(dictionary! { "Font" => dictionary! { "F1" => font_id } });
    let content = Content {
        operations: vec![
            Operation::new("BT", vec![]),
            Operation::new("Tf", vec!["F1".into(), 12.into()]),
            Operation::new("Td", vec![72.into(), 700.into()]),
            Operation::new("Tj", vec![Object::string_literal(text)]),
            Operation::new("ET", vec![]),
        ],
    };
    let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode().unwrap()));
    let page_id = doc.add_object(
        dictionary! { "Type" => "Page", "Parent" => pages_id, "Contents" => content_id },
    );
    doc.objects.insert(
        pages_id,
        Object::Dictionary(dictionary! {
            "Type" => "Pages", "Kids" => vec![page_id.into()], "Count" => 1,
            "Resources" => resources_id, "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
        }),
    );
    let catalog_id = doc.add_object(dictionary! { "Type" => "Catalog", "Pages" => pages_id });
    doc.trailer.set("Root", catalog_id);
    let mut out = Vec::new();
    doc.save_to(&mut out).unwrap();
    out
}

/// A Word document with one paragraph per entry.
pub fn docx(paragraphs: &[&str]) -> Vec<u8> {
    use std::io::Write;
    let body: String = paragraphs
        .iter()
        .map(|p| format!("<w:p><w:r><w:t xml:space=\"preserve\">{p}</w:t></w:r></w:p>"))
        .collect();
    let xml = format!(
        "<?xml version=\"1.0\"?><w:document xmlns:w=\"http://schemas.openxmlformats.org/wordprocessingml/2006/main\"><w:body>{body}</w:body></w:document>"
    );
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    w.start_file(
        "word/document.xml",
        zip::write::SimpleFileOptions::default(),
    )
    .unwrap();
    w.write_all(xml.as_bytes()).unwrap();
    w.finish().unwrap().into_inner()
}

/// A fake service account whose key is a throwaway test key.
pub fn service_account(token_uri: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "service_account",
        "client_email": "quarry-test@example.iam.gserviceaccount.com",
        "private_key": include_str!("../fixtures/test-service-account-key.pem"),
        "token_uri": token_uri,
    })
}
