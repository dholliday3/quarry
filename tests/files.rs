mod common;

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use quarry::search::SearchRequest;
use quarry::sync::sync_source;

fn write(root: &Path, rel: &str, text: &str, age_secs: u64) {
    let p = root.join(rel);
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(&p, text).unwrap();
    let f = fs::File::options().write(true).open(&p).unwrap();
    f.set_modified(SystemTime::now() - Duration::from_secs(age_secs))
        .unwrap();
}

fn titles(hits: &[quarry::search::SearchHit]) -> Vec<String> {
    hits.iter().map(|h| h.title.clone()).collect()
}

#[tokio::test]
async fn files_sync_search_permissions_and_changes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(
        root,
        "handbook/refunds.md",
        "# Refund policy\n\nAnnual plans can be refunded within 30 days of purchase.",
        500,
    );
    write(
        root,
        "handbook/wifi.txt",
        "Office wifi: ask the front desk for the guest network.",
        500,
    );
    write(
        root,
        "leadership/.quarry-acl",
        "# leaders only\nuser:ceo@acme.com\ngroup:files:leaders\n",
        500,
    );
    write(
        root,
        "leadership/comp.md",
        "# Compensation bands 2027\n\nRefund of relocation costs is capped for senior bands.",
        500,
    );
    write(root, "notes.bin", "binary-ish", 500);

    let engine = common::engine();
    let tenant = engine.store.create_tenant("acme").unwrap().id;
    let source = engine
        .store
        .create_source(
            &tenant,
            "files",
            "handbook",
            &serde_json::json!({ "path": root, "url_prefix": "https://git.example/docs" }),
        )
        .unwrap();

    let report = sync_source(&engine, &source).await.unwrap();
    assert_eq!(report.indexed, 3, "{report:?}");

    let q = |s: &str| SearchRequest {
        query: s.into(),
        ..Default::default()
    };
    let anyone = engine.principal(&tenant, None).unwrap();
    let hits = engine.search(&tenant, &anyone, &q("refund")).await.unwrap();
    assert_eq!(titles(&hits), vec!["Refund policy"]);
    assert_eq!(
        hits[0].url.as_deref(),
        Some("https://git.example/docs/handbook/refunds.md")
    );

    let ceo = engine.principal(&tenant, Some("CEO@acme.com")).unwrap();
    let hits = engine.search(&tenant, &ceo, &q("refund")).await.unwrap();
    assert!(titles(&hits).contains(&"Compensation bands 2027".to_string()));

    // A group given by hand opens the folder to someone else.
    assert!(
        engine
            .search(
                &tenant,
                &engine.principal(&tenant, Some("bob@acme.com")).unwrap(),
                &q("compensation")
            )
            .await
            .unwrap()
            .is_empty()
    );
    engine
        .store
        .set_manual_groups(&tenant, "bob@acme.com", &["group:files:leaders".into()])
        .unwrap();
    let bob = engine.principal(&tenant, Some("bob@acme.com")).unwrap();
    assert_eq!(
        titles(
            &engine
                .search(&tenant, &bob, &q("compensation"))
                .await
                .unwrap()
        ),
        vec!["Compensation bands 2027"]
    );

    // A second run with nothing changed reads nothing.
    let report = sync_source(&engine, &source).await.unwrap();
    assert_eq!((report.indexed, report.deleted), (0, 0), "{report:?}");

    // Edit one file, delete another.
    write(
        root,
        "handbook/refunds.md",
        "# Refund policy\n\nAnnual plans can be refunded within 14 days.",
        0,
    );
    fs::remove_file(root.join("handbook/wifi.txt")).unwrap();
    let report = sync_source(&engine, &source).await.unwrap();
    assert_eq!((report.indexed, report.deleted), (1, 1), "{report:?}");
    let hits = engine
        .search(&tenant, &anyone, &q("refunded days"))
        .await
        .unwrap();
    assert!(hits[0].snippet.contains("14 days"));
    assert!(
        engine
            .search(&tenant, &anyone, &q("wifi guest network"))
            .await
            .unwrap()
            .is_empty()
    );

    // Opening the leadership folder to everyone changes the ACL only.
    write(root, "leadership/.quarry-acl", "public\n", 0);
    let report = sync_source(&engine, &source).await.unwrap();
    assert_eq!((report.indexed, report.acl_updated), (0, 1), "{report:?}");
    assert_eq!(
        titles(
            &engine
                .search(&tenant, &anyone, &q("compensation"))
                .await
                .unwrap()
        ),
        vec!["Compensation bands 2027"]
    );
}

#[tokio::test]
async fn long_documents_round_trip_through_fetch() {
    let dir = tempfile::tempdir().unwrap();
    let body: Vec<String> = (0..1200).map(|i| format!("word{i}")).collect();
    write(
        dir.path(),
        "long.md",
        &format!("# Long one\n\n{}", body.join(" ")),
        10,
    );
    let engine = common::engine();
    let tenant = engine.store.create_tenant("acme").unwrap().id;
    let source = engine
        .store
        .create_source(
            &tenant,
            "files",
            "docs",
            &serde_json::json!({ "path": dir.path() }),
        )
        .unwrap();
    sync_source(&engine, &source).await.unwrap();

    let anyone = engine.principal(&tenant, None).unwrap();
    let hits = engine
        .search(
            &tenant,
            &anyone,
            &SearchRequest {
                query: "word1100".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1, "one hit per document");
    let doc = engine
        .fetch(&tenant, &anyone, &hits[0].document_id)
        .unwrap()
        .unwrap();
    assert_eq!(doc.text, format!("# Long one {}", body.join(" ")));
    assert!(
        engine
            .store
            .chunks_for_document(&hits[0].document_id)
            .unwrap()
            .len()
            >= 3
    );
}

#[tokio::test]
async fn keyword_index_rebuilds_from_sqlite() {
    let docs = tempfile::tempdir().unwrap();
    write(
        docs.path(),
        "a.md",
        "# Expense policy\n\nMeals are covered up to 60 dollars.",
        10,
    );
    let data = tempfile::tempdir().unwrap();
    let config = quarry::config::Config {
        data_dir: data.path().to_path_buf(),
        addr: "127.0.0.1:0".into(),
        sync_interval: Duration::from_secs(900),
        embeddings_url: None,
        embeddings_model: "unused".into(),
        embeddings_key: None,
        min_similarity: 0.25,
    };
    let tenant;
    {
        let engine = quarry::Engine::open(&config).unwrap();
        tenant = engine.store.create_tenant("acme").unwrap().id;
        let source = engine
            .store
            .create_source(
                &tenant,
                "files",
                "docs",
                &serde_json::json!({ "path": docs.path() }),
            )
            .unwrap();
        sync_source(&engine, &source).await.unwrap();
    }
    // Lose the keyword index, then reopen.
    fs::remove_dir_all(data.path().join("tenants").join(&tenant).join("keyword")).unwrap();
    let engine = quarry::Engine::open(&config).unwrap();
    let anyone = engine.principal(&tenant, None).unwrap();
    let hits = engine
        .search(
            &tenant,
            &anyone,
            &SearchRequest {
                query: "meals covered".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(titles(&hits), vec!["Expense policy"]);
}
