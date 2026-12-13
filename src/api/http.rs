//! The `/v1` JSON API.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{ApiError, AppState, authenticate};
use crate::engine::IncomingDocument;
use crate::search::SearchRequest;

pub async fn search(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<SearchRequest>,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    let hits = state
        .engine
        .search(&caller.tenant_id, &caller.principal, &req)
        .await?;
    Ok(Json(json!({ "results": hits })))
}

pub async fn get_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    // Not found and not permitted look the same, so a caller learns nothing
    // about documents they cannot open.
    let doc = state
        .engine
        .fetch(&caller.tenant_id, &caller.principal, &id)?
        .ok_or_else(|| ApiError::not_found("document"))?;
    Ok(Json(
        serde_json::to_value(doc).map_err(anyhow::Error::from)?,
    ))
}

pub async fn list_sources(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    let admin = caller.require_admin().is_ok();
    let mut out = Vec::new();
    for s in state.engine.store.list_sources(&caller.tenant_id)? {
        let count = state
            .engine
            .store
            .count_documents(&caller.tenant_id, Some(&s.id))?;
        let mut v = json!({
            "id": s.id, "kind": s.kind, "name": s.name, "documents": count,
            "last_sync_at": s.last_sync_at, "last_error": s.last_error,
        });
        if admin {
            v["config"] = s.config;
        }
        out.push(v);
    }
    Ok(Json(json!({ "sources": out })))
}

#[derive(Deserialize)]
pub struct CreateSource {
    kind: String,
    name: String,
    #[serde(default)]
    config: Value,
}

pub async fn create_source(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateSource>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    let config = if body.config.is_null() {
        json!({})
    } else {
        body.config
    };
    let probe = crate::db::Source {
        id: String::new(),
        tenant_id: caller.tenant_id.clone(),
        kind: body.kind.clone(),
        name: body.name.clone(),
        config: config.clone(),
        cursor: None,
        last_sync_at: None,
        last_error: None,
    };
    crate::connectors::build(&probe).map_err(|e| ApiError::bad_request(format!("{e:#}")))?;
    if state
        .engine
        .store
        .get_source(&caller.tenant_id, &body.name)?
        .is_some()
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "conflict",
            "a source with that name exists",
        ));
    }
    let source =
        state
            .engine
            .store
            .create_source(&caller.tenant_id, &body.kind, &body.name, &config)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": source.id, "kind": source.kind, "name": source.name })),
    ))
}

pub async fn sync_source(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    let source = state
        .engine
        .store
        .get_source(&caller.tenant_id, &id)?
        .ok_or_else(|| ApiError::not_found("source"))?;
    let started = crate::sync::spawn_sync(state.engine.clone(), source);
    Ok((StatusCode::ACCEPTED, Json(json!({ "started": started }))))
}

#[derive(Deserialize)]
pub struct PushBody {
    #[serde(default)]
    upsert: Vec<IncomingDocument>,
    #[serde(default)]
    delete: Vec<String>,
}

pub async fn push_documents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<PushBody>,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    let source = state
        .engine
        .store
        .get_source(&caller.tenant_id, &id)?
        .ok_or_else(|| ApiError::not_found("source"))?;
    if body.upsert.iter().any(|d| d.external_id.trim().is_empty()) {
        return Err(ApiError::bad_request("every document needs an external_id"));
    }
    let mut stats = state.engine.upsert_documents(&source, body.upsert).await?;
    stats.deleted = state.engine.delete_documents(&source, &body.delete).await?;
    Ok(Json(
        serde_json::to_value(stats).map_err(anyhow::Error::from)?,
    ))
}

#[derive(Deserialize)]
pub struct PrincipalBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    groups: Vec<String>,
}

pub async fn put_principal(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(email): Path<String>,
    Json(body): Json<PrincipalBody>,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    if !email.contains('@') {
        return Err(ApiError::bad_request("expected an email address"));
    }
    state
        .engine
        .store
        .upsert_principal(&caller.tenant_id, &email, body.name.as_deref())?;
    state
        .engine
        .store
        .set_manual_groups(&caller.tenant_id, &email, &body.groups)?;
    Ok(Json(
        json!({ "email": email.to_lowercase(), "groups": body.groups }),
    ))
}

#[derive(Deserialize)]
pub struct PartitionBody {
    email: String,
    #[serde(default = "read_access")]
    access: String,
}

fn read_access() -> String {
    "read".into()
}

pub async fn put_partition(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(partition): Path<String>,
    Json(body): Json<PartitionBody>,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    if !matches!(body.access.as_str(), "read" | "read-write") {
        return Err(ApiError::bad_request("access must be read or read-write"));
    }
    state
        .engine
        .store
        .bind_partition(&caller.tenant_id, &partition, &body.email, &body.access)?;
    Ok(Json(
        json!({ "partition": partition, "email": body.email.to_lowercase(), "access": body.access }),
    ))
}

#[derive(Deserialize)]
pub struct SecretBody {
    value: String,
}

/// Store a secret for `secret:NAME` references. Values are write-only.
pub async fn put_secret(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(body): Json<SecretBody>,
) -> Result<StatusCode, ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(ApiError::bad_request(
            "secret names use letters, digits, - and _",
        ));
    }
    state
        .engine
        .put_secret(&caller.tenant_id, &name, &body.value)
        .map_err(|e| ApiError::new(StatusCode::CONFLICT, "secrets_disabled", format!("{e:#}")))?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn list_secrets(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers)?;
    caller.require_admin()?;
    Ok(Json(
        json!({ "secrets": state.engine.store.secret_names(&caller.tenant_id)? }),
    ))
}
