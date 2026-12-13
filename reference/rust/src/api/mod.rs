//! The HTTP server: the `/v1` API, the MCP endpoint and OpenComputer's
//! `httpMemory` endpoint, all behind bearer tokens.

pub mod http;
pub mod mcp;
pub mod ocmemory;
pub mod webhooks;

use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use serde_json::json;
use std::sync::Arc;

use crate::acl::Principal;
use crate::engine::Engine;
use crate::model::TokenKind;

/// The header a service token uses to name the person it acts for.
pub const PRINCIPAL_HEADER: &str = "x-quarry-principal";

#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<Engine>,
}

/// Who is calling, after authentication.
#[derive(Clone, Debug)]
pub struct Caller {
    pub tenant_id: String,
    pub kind: TokenKind,
    pub principal: Principal,
}

impl Caller {
    pub fn require_admin(&self) -> Result<(), ApiError> {
        if self.kind == TokenKind::Admin {
            Ok(())
        } else {
            Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                "this needs an admin token",
            ))
        }
    }
}

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        ApiError {
            status,
            code,
            message: message.into(),
        }
    }
    pub fn not_found(what: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("{what} not found"),
        )
    }
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", message)
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error = %format!("{e:#}"), "request failed");
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal error",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            axum::Json(json!({ "error": { "code": self.code, "message": self.message } })),
        )
            .into_response()
    }
}

/// Resolve the bearer token to a tenant and a person.
///
/// A `user` token is bound to one person and ignores the principal header. A
/// `service` or `admin` token acts for the person the header names, or for
/// nobody (workspace-wide documents only) without it.
pub async fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<Caller, ApiError> {
    let unauthorized = || {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "a valid bearer token is required",
        )
    };
    let token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
        })
        .map(str::trim)
        .ok_or_else(unauthorized)?;
    let record = state
        .engine
        .store
        .lookup_token(token)
        .await?
        .ok_or_else(unauthorized)?;
    let email = match record.kind {
        TokenKind::User => record.principal.clone(),
        TokenKind::Service | TokenKind::Admin => headers
            .get(PRINCIPAL_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
    };
    let principal = state
        .engine
        .principal(&record.tenant_id, email.as_deref())
        .await?;
    Ok(Caller {
        tenant_id: record.tenant_id,
        kind: record.kind,
        principal,
    })
}

pub fn router(engine: Arc<Engine>) -> Router {
    let state = AppState { engine };
    Router::new()
        .route(
            "/healthz",
            get(|| async { axum::Json(json!({ "ok": true })) }),
        )
        .route("/v1/search", post(http::search))
        .route("/v1/documents/{id}", get(http::get_document))
        .route(
            "/v1/sources",
            get(http::list_sources).post(http::create_source),
        )
        .route("/v1/sources/{id}/sync", post(http::sync_source))
        .route("/v1/sources/{id}/documents", post(http::push_documents))
        .route("/v1/principals/{email}", put(http::put_principal))
        .route("/v1/tokens", post(http::create_token))
        .route("/v1/partitions/{partition}", put(http::put_partition))
        .route("/v1/secrets", get(http::list_secrets))
        .route("/v1/webhooks/slack/{source_id}", post(webhooks::slack))
        .route("/v1/secrets/{name}", put(http::put_secret))
        .route(
            "/mcp",
            post(mcp::handle)
                .get(mcp::not_allowed)
                .delete(mcp::not_allowed),
        )
        .route("/oc/memory", post(ocmemory::handle))
        .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(state)
}

pub async fn serve(engine: Arc<Engine>, addr: &str) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "quarry listening");
    axum::serve(listener, router(engine)).await?;
    Ok(())
}
