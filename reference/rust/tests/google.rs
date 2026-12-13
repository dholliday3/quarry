//! Google Drive and Groups connectors against a fake Google API.

mod common;

use axum::Router;
use axum::extract::{Form, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine as _;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use quarry::search::SearchRequest;
use quarry::sync::sync_source;

#[derive(Clone)]
struct File {
    name: String,
    mime: String,
    /// Drive permissions as the API returns them; `None` mimics a shared drive item.
    listed_permissions: Option<Value>,
    permissions: Value,
    visible_to: Vec<&'static str>,
    content: Vec<u8>,
    trashed: bool,
}

#[derive(Default)]
struct World {
    files: Vec<(String, File)>,
    /// (sequence, file id, subject, removed for that subject)
    changes: Vec<(u64, String, &'static str, bool)>,
    seq: u64,
}

type Shared = Arc<Mutex<World>>;

fn subject(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim_start_matches("Bearer tok-")
        .to_string()
}

fn meta(id: &str, f: &File, listing: bool) -> Value {
    let mut v = json!({
        "id": id, "name": f.name, "mimeType": f.mime, "modifiedTime": "2026-12-01T10:00:00Z",
        "webViewLink": format!("https://drive.example/{id}"), "trashed": f.trashed,
        "owners": [{ "emailAddress": "ana@acme.com", "displayName": "Ana Ruiz" }],
        "size": f.content.len().to_string(),
    });
    let perms = if listing {
        f.listed_permissions.clone()
    } else {
        Some(f.permissions.clone())
    };
    if let Some(p) = perms {
        v["permissions"] = p;
    }
    v
}

async fn token(Form(form): Form<HashMap<String, String>>) -> Json {
    let assertion = form.get("assertion").expect("assertion");
    assert_eq!(
        form.get("grant_type").map(String::as_str),
        Some("urn:ietf:params:oauth:grant-type:jwt-bearer")
    );
    let payload = assertion.split('.').nth(1).expect("a JWT");
    let claims: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(claims["iss"], "quarry-test@example.iam.gserviceaccount.com");
    axum::Json(
        json!({ "access_token": format!("tok-{}", claims["sub"].as_str().unwrap()), "expires_in": 3600 }),
    )
}
type Json = axum::Json<Value>;

async fn start_token(State(w): State<Shared>) -> Json {
    axum::Json(json!({ "startPageToken": w.lock().unwrap().seq.to_string() }))
}

async fn list(State(w): State<Shared>, headers: HeaderMap) -> Json {
    let who = subject(&headers);
    let w = w.lock().unwrap();
    let files: Vec<Value> = w
        .files
        .iter()
        .filter(|(_, f)| !f.trashed && f.visible_to.contains(&who.as_str()))
        .map(|(id, f)| meta(id, f, true))
        .collect();
    axum::Json(json!({ "files": files }))
}

async fn file(
    State(w): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let who = subject(&headers);
    let w = w.lock().unwrap();
    let Some((_, f)) = w
        .files
        .iter()
        .find(|(i, f)| i == &id && f.visible_to.contains(&who.as_str()))
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if q.get("alt").map(String::as_str) == Some("media") {
        return f.content.clone().into_response();
    }
    axum::Json(meta(&id, f, false)).into_response()
}

async fn export(State(w): State<Shared>, Path(id): Path<String>) -> Response {
    let w = w.lock().unwrap();
    let (_, f) = w.files.iter().find(|(i, _)| i == &id).unwrap();
    f.content.clone().into_response()
}

async fn permissions(State(w): State<Shared>, Path(id): Path<String>) -> Json {
    let w = w.lock().unwrap();
    let (_, f) = w.files.iter().find(|(i, _)| i == &id).unwrap();
    axum::Json(json!({ "permissions": f.permissions }))
}

async fn changes(
    State(w): State<Shared>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Json {
    let who = subject(&headers);
    let from: u64 = q["pageToken"].parse().unwrap();
    let w = w.lock().unwrap();
    let out: Vec<Value> = w
        .changes
        .iter()
        .filter(|(seq, _, s, _)| *seq >= from && *s == who)
        .map(|(_, id, _, removed)| {
            let f = w.files.iter().find(|(i, _)| i == id).map(|(_, f)| f);
            match f {
                Some(f) if !*removed => {
                    json!({ "fileId": id, "removed": false, "file": meta(id, f, true) })
                }
                _ => json!({ "fileId": id, "removed": true }),
            }
        })
        .collect();
    axum::Json(json!({ "changes": out, "newStartPageToken": w.seq.to_string() }))
}

async fn groups() -> Json {
    axum::Json(json!({ "groups": [{ "email": "eng@acme.com" }, { "email": "Finance@acme.com" }] }))
}

async fn members(Path(group): Path<String>, headers: HeaderMap) -> Json {
    assert_eq!(subject(&headers), "admin@acme.com");
    match group.as_str() {
        "eng@acme.com" => axum::Json(json!({ "members": [
            { "email": "carol@acme.com", "type": "USER", "status": "ACTIVE" },
            { "email": "platform@acme.com", "type": "GROUP" },
            { "email": "gone@acme.com", "type": "USER", "status": "SUSPENDED" }
        ]})),
        _ => axum::Json(
            json!({ "members": [{ "email": "dan@acme.com", "type": "USER", "status": "ACTIVE" }] }),
        ),
    }
}

fn world() -> World {
    let file =
        |name: &str, mime: &str, perms: Value, visible: Vec<&'static str>, content: Vec<u8>| File {
            name: name.into(),
            mime: mime.into(),
            listed_permissions: Some(perms.clone()),
            permissions: perms,
            visible_to: visible,
            content,
            trashed: false,
        };
    let mut shared = file(
        "Board minutes.docx",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        json!([{ "type": "group", "emailAddress": "finance@acme.com" }]),
        vec!["ben@acme.com"],
        common::docx(&["Board approved the acquisition budget"]),
    );
    shared.listed_permissions = None;
    World {
        files: vec![
            (
                "f-roadmap".into(),
                file(
                    "Roadmap",
                    "application/vnd.google-apps.document",
                    json!([{ "type": "user", "emailAddress": "ana@acme.com" }, { "type": "group", "emailAddress": "eng@acme.com" }]),
                    vec!["ana@acme.com"],
                    b"Roadmap: ship hybrid search in Q1".to_vec(),
                ),
            ),
            (
                "f-pricing".into(),
                file(
                    "Pricing.pdf",
                    "application/pdf",
                    json!([{ "type": "domain", "domain": "acme.com" }]),
                    vec!["ana@acme.com", "ben@acme.com"],
                    common::pdf("Enterprise plan costs forty dollars per seat"),
                ),
            ),
            (
                "f-budget".into(),
                file(
                    "Budget",
                    "application/vnd.google-apps.spreadsheet",
                    json!([{ "type": "user", "emailAddress": "ben@acme.com" }]),
                    vec!["ben@acme.com"],
                    b"Item,Cost\nLaptops,12000".to_vec(),
                ),
            ),
            ("f-board".into(), shared),
            (
                "f-folder".into(),
                file(
                    "Team folder",
                    "application/vnd.google-apps.folder",
                    json!([]),
                    vec!["ana@acme.com"],
                    vec![],
                ),
            ),
        ],
        changes: Vec::new(),
        seq: 1,
    }
}

async fn fake_google() -> (String, Shared) {
    let w: Shared = Arc::new(Mutex::new(world()));
    let app = Router::new()
        .route("/token", post(token))
        .route("/drive/v3/changes/startPageToken", get(start_token))
        .route("/drive/v3/changes", get(changes))
        .route("/drive/v3/files", get(list))
        .route("/drive/v3/files/{id}", get(file))
        .route("/drive/v3/files/{id}/export", get(export))
        .route("/drive/v3/files/{id}/permissions", get(permissions))
        .route("/admin/directory/v1/groups", get(groups))
        .route("/admin/directory/v1/groups/{group}/members", get(members))
        .with_state(w.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, w)
}

#[tokio::test]
async fn drive_and_groups_with_permissions_and_changes() {
    let (base, w) = fake_google().await;
    let engine = common::engine().await;
    let tenant = engine.store.create_tenant("acme").await.unwrap().id;
    let sa = common::service_account(&format!("{base}/token"));
    let drive = engine
        .store
        .create_source(&tenant, "google_drive", "drive", &json!({ "service_account": sa, "users": ["ana@acme.com", "ben@acme.com"], "api_base": base })).await
        .unwrap();
    let groups = engine
        .store
        .create_source(
            &tenant,
            "google_groups",
            "groups",
            &json!({ "service_account": sa, "admin": "admin@acme.com", "api_base": base }),
        )
        .await
        .unwrap();

    let report = sync_source(&engine, &drive).await.unwrap();
    assert_eq!(report.batches, 2, "one batch per user: {report:?}");
    assert_eq!(
        engine.store.count_documents(&tenant, None).await.unwrap(),
        4,
        "the folder is skipped"
    );

    let q = |s: &str| SearchRequest {
        query: s.into(),
        ..Default::default()
    };
    let titles = |hits: Vec<quarry::search::SearchHit>| {
        hits.into_iter().map(|h| h.title).collect::<Vec<_>>()
    };

    // Text comes from Docs export, PDF parsing and Word parsing.
    assert_eq!(
        titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("ana@acme.com"))
                        .await
                        .unwrap(),
                    &q("hybrid search Q1")
                )
                .await
                .unwrap()
        ),
        vec!["Roadmap"]
    );
    assert_eq!(
        titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("erin@acme.com"))
                        .await
                        .unwrap(),
                    &q("enterprise plan seat")
                )
                .await
                .unwrap()
        ),
        vec!["Pricing.pdf"]
    );
    assert!(
        engine
            .search(
                &tenant,
                &engine
                    .principal(&tenant, Some("erin@other.com"))
                    .await
                    .unwrap(),
                &q("enterprise plan seat")
            )
            .await
            .unwrap()
            .is_empty()
    );
    // Ana cannot see Ben's budget; a stemming index may still match "cost"
    // in the pricing PDF she can see, so check for the budget itself.
    assert!(
        !titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("ana@acme.com"))
                        .await
                        .unwrap(),
                    &q("laptops cost")
                )
                .await
                .unwrap()
        )
        .contains(&"Budget".to_string())
    );
    // Ben can see his budget; a stemming index may also match "cost" in
    // the pricing PDF, so check the budget ranks first.
    assert_eq!(
        titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("ben@acme.com"))
                        .await
                        .unwrap(),
                    &q("laptops cost")
                )
                .await
                .unwrap()
        )
        .first()
        .map(String::as_str),
        Some("Budget")
    );

    // Group grants resolve only once the groups source has synced.
    assert!(
        engine
            .search(
                &tenant,
                &engine
                    .principal(&tenant, Some("carol@acme.com"))
                    .await
                    .unwrap(),
                &q("roadmap")
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .search(
                &tenant,
                &engine
                    .principal(&tenant, Some("dan@acme.com"))
                    .await
                    .unwrap(),
                &q("acquisition budget")
            )
            .await
            .unwrap()
            .is_empty()
    );
    sync_source(&engine, &groups).await.unwrap();
    assert_eq!(
        titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("carol@acme.com"))
                        .await
                        .unwrap(),
                    &q("roadmap")
                )
                .await
                .unwrap()
        ),
        vec!["Roadmap"]
    );
    assert_eq!(
        titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("dan@acme.com"))
                        .await
                        .unwrap(),
                    &q("acquisition budget")
                )
                .await
                .unwrap()
        ),
        vec!["Board minutes.docx"],
        "shared-drive permissions come from the permissions endpoint"
    );
    assert!(
        engine
            .search(
                &tenant,
                &engine
                    .principal(&tenant, Some("gone@acme.com"))
                    .await
                    .unwrap(),
                &q("roadmap")
            )
            .await
            .unwrap()
            .is_empty(),
        "suspended member"
    );

    // Changes: an edit, a trash, a lost share someone else still has, and a
    // lost share nobody else has.
    {
        let mut w = w.lock().unwrap();
        let seq = w.seq;
        w.files
            .iter_mut()
            .find(|(i, _)| i == "f-roadmap")
            .unwrap()
            .1
            .content = b"Roadmap: ship hybrid search in Q2".to_vec();
        w.files
            .iter_mut()
            .find(|(i, _)| i == "f-budget")
            .unwrap()
            .1
            .trashed = true;
        let pricing = &mut w
            .files
            .iter_mut()
            .find(|(i, _)| i == "f-pricing")
            .unwrap()
            .1;
        pricing.visible_to.retain(|s| *s != "ana@acme.com");
        let board = &mut w.files.iter_mut().find(|(i, _)| i == "f-board").unwrap().1;
        board.visible_to.clear();
        w.changes
            .push((seq, "f-roadmap".into(), "ana@acme.com", false));
        w.changes
            .push((seq, "f-budget".into(), "ben@acme.com", false));
        w.changes
            .push((seq, "f-pricing".into(), "ana@acme.com", true));
        w.changes
            .push((seq, "f-board".into(), "ben@acme.com", true));
        w.seq += 1;
    }
    let report = sync_source(&engine, &drive).await.unwrap();
    assert_eq!((report.indexed, report.deleted), (1, 2), "{report:?}");
    let hits = engine
        .search(
            &tenant,
            &engine
                .principal(&tenant, Some("ana@acme.com"))
                .await
                .unwrap(),
            &q("hybrid search"),
        )
        .await
        .unwrap();
    assert!(hits[0].snippet.contains("Q2"));
    // The trashed budget is gone (the pricing PDF may still match "cost").
    assert!(
        !titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("ben@acme.com"))
                        .await
                        .unwrap(),
                    &q("laptops cost")
                )
                .await
                .unwrap()
        )
        .contains(&"Budget".to_string())
    );
    assert_eq!(
        titles(
            engine
                .search(
                    &tenant,
                    &engine
                        .principal(&tenant, Some("ben@acme.com"))
                        .await
                        .unwrap(),
                    &q("enterprise plan")
                )
                .await
                .unwrap()
        ),
        vec!["Pricing.pdf"]
    );
    assert!(
        engine
            .search(
                &tenant,
                &engine
                    .principal(&tenant, Some("dan@acme.com"))
                    .await
                    .unwrap(),
                &q("acquisition budget")
            )
            .await
            .unwrap()
            .is_empty()
    );
}
