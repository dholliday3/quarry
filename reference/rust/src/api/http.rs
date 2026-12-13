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
    let caller = authenticate(&state, &headers).await?;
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
    let caller = authenticate(&state, &headers).await?;
    // Not found and not permitted look the same, so a caller learns nothing
    // about documents they cannot open.
    let doc = state
        .engine
        .fetch(&caller.tenant_id, &caller.principal, &id)
        .await?
        .ok_or_else(|| ApiError::not_found("document"))?;
    Ok(Json(
        serde_json::to_value(doc).map_err(anyhow::Error::from)?,
    ))
}

pub async fn list_sources(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers).await?;
    let admin = caller.require_admin().is_ok();
    let mut out = Vec::new();
    for s in state.engine.store.list_sources(&caller.tenant_id).await? {
        let count = state
            .engine
            .store
            .count_documents(&caller.tenant_id, Some(&s.id))
            .await?;
        let mut v = json!({
            "id": s.id, "kind": s.kind, "name": s.name, "documents": count,
            "last_sync_at": s.last_sync_at, "last_error": s.last_error,
            "syncing": s.syncing, "sync_requested": s.sync_requested,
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
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    let config = if body.config.is_null() {
        json!({})
    } else {
        body.config
    };
    let probe = crate::model::Source {
        id: String::new(),
        tenant_id: caller.tenant_id.clone(),
        kind: body.kind.clone(),
        name: body.name.clone(),
        config: config.clone(),
        cursor: None,
        last_sync_at: None,
        last_error: None,
        syncing: false,
        sync_requested: false,
    };
    crate::connectors::build(&probe).map_err(|e| ApiError::bad_request(format!("{e:#}")))?;
    if state
        .engine
        .store
        .get_source(&caller.tenant_id, &body.name)
        .await?
        .is_some()
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "conflict",
            "a source with that name exists",
        ));
    }
    let source = state
        .engine
        .store
        .create_source(&caller.tenant_id, &body.kind, &body.name, &config)
        .await?;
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
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    let source = state
        .engine
        .store
        .get_source(&caller.tenant_id, &id)
        .await?
        .ok_or_else(|| ApiError::not_found("source"))?;
    // Recorded in the store, so the sync runs even if one is already going.
    crate::sync::request_sync(state.engine.clone(), source).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "requested": true }))))
}

/// The push API carries the same events a built-in connector produces, so a
/// connector can run anywhere and in any language. See `docs/connectors.md`.
#[derive(Deserialize)]
pub struct PushBody {
    #[serde(default)]
    upsert: Vec<IncomingDocument>,
    #[serde(default)]
    delete: Vec<String>,
    /// Every external id the source has now; the source's other documents are removed.
    #[serde(default)]
    retain: Option<Vec<String>>,
    /// Every external id the source has now in `from <= id < to`.
    #[serde(default)]
    retain_range: Option<PushRange>,
    /// Full memberships of group tokens this source uses in its ACLs.
    #[serde(default)]
    groups: Vec<PushGroup>,
    /// Display names for people.
    #[serde(default)]
    people: Vec<PushPerson>,
}

#[derive(Deserialize)]
pub struct PushRange {
    from: String,
    #[serde(default)]
    to: Option<String>,
    keep: Vec<String>,
}

#[derive(Deserialize)]
pub struct PushGroup {
    group: String,
    members: Vec<String>,
}

#[derive(Deserialize)]
pub struct PushPerson {
    email: String,
    #[serde(default)]
    name: Option<String>,
}

pub async fn push_documents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<PushBody>,
) -> Result<Json<Value>, ApiError> {
    use crate::connectors::Event;
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    let source = state
        .engine
        .store
        .get_source(&caller.tenant_id, &id)
        .await?
        .ok_or_else(|| ApiError::not_found("source"))?;
    if body.upsert.iter().any(|d| d.external_id.trim().is_empty()) {
        return Err(ApiError::bad_request("every document needs an external_id"));
    }
    if let Some(g) = body.groups.iter().find(|g| !g.group.starts_with("group:")) {
        return Err(ApiError::bad_request(format!(
            "group {:?} must be a group token, starting with \"group:\"",
            g.group
        )));
    }
    let mut events: Vec<Event> = Vec::new();
    events.extend(body.people.into_iter().map(|p| Event::Person {
        email: p.email.trim().to_lowercase(),
        name: p.name,
    }));
    events.extend(body.groups.into_iter().map(|g| Event::Group {
        group: g.group,
        members: g.members.iter().map(|m| m.trim().to_lowercase()).collect(),
    }));
    events.extend(body.upsert.into_iter().map(Event::Upsert));
    events.extend(body.delete.into_iter().map(Event::Delete));
    if let Some(r) = body.retain_range {
        events.push(Event::RetainRange {
            from: r.from,
            to: r.to,
            keep: r.keep,
        });
    }
    if let Some(keep) = body.retain {
        events.push(Event::Retain(keep));
    }
    let report = crate::sync::apply_events(&state.engine, &source, events).await?;
    state.engine.store.record_push(&source.id).await?;
    Ok(Json(json!({
        "indexed": report.indexed,
        "unchanged": report.unchanged,
        "acl_updated": report.acl_updated,
        "deleted": report.deleted,
        "groups": report.groups,
    })))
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
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    if !email.contains('@') {
        return Err(ApiError::bad_request("expected an email address"));
    }
    state
        .engine
        .store
        .upsert_principal(&caller.tenant_id, &email, body.name.as_deref())
        .await?;
    state
        .engine
        .store
        .set_manual_groups(&caller.tenant_id, &email, &body.groups)
        .await?;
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
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    if !matches!(body.access.as_str(), "read" | "read-write") {
        return Err(ApiError::bad_request("access must be read or read-write"));
    }
    state
        .engine
        .store
        .bind_partition(&caller.tenant_id, &partition, &body.email, &body.access)
        .await?;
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
    let caller = authenticate(&state, &headers).await?;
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
        .await
        .map_err(|e| ApiError::new(StatusCode::CONFLICT, "secrets_disabled", format!("{e:#}")))?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn list_secrets(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    Ok(Json(
        json!({ "secrets": state.engine.store.secret_names(&caller.tenant_id).await? }),
    ))
}

#[derive(Deserialize)]
pub struct TokenBody {
    kind: String,
    #[serde(default)]
    principal: Option<String>,
    #[serde(default)]
    label: Option<String>,
}

/// Mint a token: `service` for a platform that names the person per
/// request, `user` bound to one person, or another `admin`.
pub async fn create_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TokenBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let caller = authenticate(&state, &headers).await?;
    caller.require_admin()?;
    let kind = crate::model::TokenKind::parse(&body.kind)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    if kind == crate::model::TokenKind::User
        && !body.principal.as_deref().is_some_and(|p| p.contains('@'))
    {
        return Err(ApiError::bad_request(
            "a user token needs principal, an email",
        ));
    }
    let token = state
        .engine
        .store
        .create_token(
            &caller.tenant_id,
            kind.clone(),
            body.principal.as_deref(),
            body.label.as_deref(),
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "token": token, "kind": kind.as_str(), "principal": body.principal })),
    ))
}
