//! The Google Drive and Google Groups connectors against a fake Google API
//! that serves the model: documents are Google Docs owned by an admin who
//! is not crawled, shared with the domain, with people, or with a group;
//! teams are Google Groups. As in Drive, only the owner may read a file's
//! permissions, so the connector has to fetch them as the owner.

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Form, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine as _;
use serde_json::{Value, json};
use std::collections::HashMap;

use crate::common::TestServer;
use crate::model::*;
use crate::{Adapter, Synced};
use quarry::model::Source;

const OWNER: &str = "admin@acme.com";

#[derive(Default)]
pub struct Google {
    drive: Option<Source>,
    groups: Option<Source>,
}

fn subject(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim_start_matches("Bearer tok-")
        .to_string()
}

fn file_id(key: &str) -> String {
    format!("f_{key}")
}

fn doc_of<'a>(m: &'a Model, id: &str) -> Option<&'a Doc> {
    m.docs.get(id.strip_prefix("f_")?)
}

fn visible(m: &Model, d: &Doc, who: &str) -> bool {
    who == OWNER || m.can_open(d, who)
}

fn permissions(d: &Doc) -> Vec<Value> {
    let mut out = vec![json!({ "type": "user", "emailAddress": OWNER, "role": "owner" })];
    match &d.audience {
        Audience::Everyone => out.push(json!({ "type": "domain", "domain": DOMAIN })),
        Audience::People(p) => out.extend(
            p.iter()
                .map(|e| json!({ "type": "user", "emailAddress": e })),
        ),
        Audience::Team(t) => {
            out.push(json!({ "type": "group", "emailAddress": format!("{t}@{DOMAIN}") }))
        }
    }
    out
}

/// A file as the subject sees it: permissions only for the owner.
fn meta(d: &Doc, who: &str) -> Value {
    let mut v = json!({
        "id": file_id(&d.key), "name": d.title, "mimeType": "application/vnd.google-apps.document",
        "modifiedTime": "2026-12-01T10:00:00Z", "trashed": false,
        "webViewLink": format!("https://docs.example/{}", d.key),
        "owners": [{ "emailAddress": OWNER, "displayName": "Admin" }],
    });
    if who == OWNER {
        v["permissions"] = json!(permissions(d));
    }
    v
}

type Json = axum::Json<Value>;

async fn token(Form(form): Form<HashMap<String, String>>) -> Json {
    let payload = form["assertion"].split('.').nth(1).unwrap().to_string();
    let claims: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .unwrap(),
    )
    .unwrap();
    axum::Json(
        json!({ "access_token": format!("tok-{}", claims["sub"].as_str().unwrap()), "expires_in": 3600 }),
    )
}

async fn start_token(State(model): State<Shared>) -> Json {
    axum::Json(json!({ "startPageToken": model.lock().unwrap().seq.to_string() }))
}

async fn list(State(model): State<Shared>, headers: HeaderMap) -> Json {
    let who = subject(&headers);
    let m = model.lock().unwrap();
    let files: Vec<Value> = m
        .docs
        .values()
        .filter(|d| visible(&m, d, &who))
        .map(|d| meta(d, &who))
        .collect();
    axum::Json(json!({ "files": files }))
}

async fn file(State(model): State<Shared>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    let who = subject(&headers);
    let m = model.lock().unwrap();
    match doc_of(&m, &id).filter(|d| visible(&m, d, &who)) {
        Some(d) => axum::Json(meta(d, &who)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn export(
    State(model): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let who = subject(&headers);
    let m = model.lock().unwrap();
    match doc_of(&m, &id).filter(|d| visible(&m, d, &who)) {
        Some(d) => format!("{}\n\n{}", d.title, d.body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn file_permissions(
    State(model): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let who = subject(&headers);
    let m = model.lock().unwrap();
    match doc_of(&m, &id) {
        Some(d) if who == OWNER => {
            axum::Json(json!({ "permissions": permissions(d) })).into_response()
        }
        Some(d) if visible(&m, d, &who) => StatusCode::FORBIDDEN.into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn changes(
    State(model): State<Shared>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Json {
    let who = subject(&headers);
    let from: u64 = q["pageToken"].parse().unwrap();
    let m = model.lock().unwrap();
    let out: Vec<Value> = m
        .changed_since(from)
        .iter()
        .map(
            |key| match m.docs.get(key).filter(|d| visible(&m, d, &who)) {
                Some(d) => {
                    json!({ "fileId": file_id(key), "removed": false, "file": meta(d, &who) })
                }
                None => json!({ "fileId": file_id(key), "removed": true }),
            },
        )
        .collect();
    axum::Json(json!({ "changes": out, "newStartPageToken": m.seq.to_string() }))
}

async fn groups(State(model): State<Shared>) -> Json {
    let m = model.lock().unwrap();
    let groups: Vec<Value> = m
        .teams
        .keys()
        .map(|t| json!({ "email": format!("{t}@{DOMAIN}") }))
        .collect();
    axum::Json(json!({ "groups": groups }))
}

async fn members(State(model): State<Shared>, Path(group): Path<String>) -> Json {
    let m = model.lock().unwrap();
    let team = group.split('@').next().unwrap();
    let members: Vec<Value> = m
        .team(team)
        .iter()
        .map(|e| json!({ "email": e, "type": "USER", "status": "ACTIVE" }))
        .collect();
    axum::Json(json!({ "members": members }))
}

#[async_trait]
impl Adapter for Google {
    async fn setup(&mut self, server: &TestServer, model: &Shared) {
        let app = Router::new()
            .route("/token", post(token))
            .route("/drive/v3/changes/startPageToken", get(start_token))
            .route("/drive/v3/changes", get(changes))
            .route("/drive/v3/files", get(list))
            .route("/drive/v3/files/{id}", get(file))
            .route("/drive/v3/files/{id}/export", get(export))
            .route("/drive/v3/files/{id}/permissions", get(file_permissions))
            .route("/admin/directory/v1/groups", get(groups))
            .route("/admin/directory/v1/groups/{group}/members", get(members))
            .with_state(model.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let sa = crate::common::service_account(&format!("{base}/token"));
        let store = &server.engine.store;
        self.drive = Some(
            store
                .create_source(
                    &server.tenant,
                    "google_drive",
                    "drive",
                    &json!({ "service_account": sa, "users": PEOPLE, "api_base": base }),
                )
                .await
                .unwrap(),
        );
        self.groups = Some(
            store
                .create_source(
                    &server.tenant,
                    "google_groups",
                    "groups",
                    &json!({ "service_account": sa, "admin": OWNER, "api_base": base }),
                )
                .await
                .unwrap(),
        );
    }

    async fn sync(&mut self, server: &TestServer, _model: &Shared) -> Synced {
        let groups = quarry::sync::sync_source(&server.engine, self.groups.as_ref().unwrap())
            .await
            .unwrap();
        let drive = quarry::sync::sync_source(&server.engine, self.drive.as_ref().unwrap())
            .await
            .unwrap();
        Synced {
            indexed: groups.indexed + drive.indexed,
            deleted: groups.deleted + drive.deleted,
        }
    }
}
