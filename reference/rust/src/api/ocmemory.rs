//! OpenComputer's `httpMemory` provider contract, version 1 (a preview there).
//!
//! OpenComputer POSTs `recall` before each model request and `tool` for the
//! memory tools an agent declares. Neither carries the user's identity: only
//! an opaque `partition` it derives from project, environment, resource and
//! namespace. Bind a partition to a person with `PUT /v1/partitions/{p}`; an
//! unbound partition sees only workspace-wide documents.
//!
//! Declare the tools on the OpenComputer side to match: `search` with
//! `{query, limit?}` and `fetch` with `{id}`, both `access: "read"`.

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{AppState, Caller, authenticate};
use crate::search::SearchRequest;
use crate::util::truncate_bytes;

pub const DEFAULT_MAX_BYTES: usize = 8_192;
pub const MAX_BYTES_CEILING: usize = 16_384;
/// Responses must stay under OpenComputer's 64 KiB body limit.
const RESPONSE_BUDGET: usize = 60 * 1024;
const MAX_SOURCES: usize = 100;
const RECALL_HITS: usize = 8;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryRequest {
    version: u32,
    operation: String,
    #[serde(default)]
    #[allow(dead_code)]
    operation_id: Option<String>,
    partition: String,
    #[serde(default)]
    #[allow(dead_code)]
    access: Option<String>,
    #[serde(default)]
    deadline_at: Option<String>,
    #[serde(default)]
    input: Option<RecallInput>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    tool: Option<String>,
    #[serde(default)]
    arguments: Option<Value>,
}

#[derive(Deserialize)]
pub struct RecallInput {
    #[serde(default)]
    text: Option<String>,
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({ "error": { "code": code, "message": message } })),
    )
        .into_response()
}

pub async fn handle(State(state): State<AppState>, headers: HeaderMap, body: String) -> Response {
    let service = match authenticate(&state, &headers).await {
        Ok(c) => c,
        Err(e) => return error(e.status, e.code, &e.message),
    };
    let req: MemoryRequest = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                &format!("invalid request: {e}"),
            );
        }
    };
    if req.version != 1 {
        return error(
            StatusCode::BAD_REQUEST,
            "unsupported_version",
            "only version 1 is supported",
        );
    }
    if let Some(deadline) = req
        .deadline_at
        .as_deref()
        .and_then(|d| chrono::DateTime::parse_from_rfc3339(d).ok())
        && deadline < chrono::Utc::now()
    {
        return error(
            StatusCode::BAD_REQUEST,
            "deadline_exceeded",
            "the request's deadline has passed",
        );
    }
    // The partition decides who this acts for; the token only decides the tenant.
    let email = match state
        .engine
        .store
        .partition_email(&service.tenant_id, &req.partition)
        .await
    {
        Ok(e) => e,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &e.to_string(),
            );
        }
    };
    let principal = match state
        .engine
        .principal(&service.tenant_id, email.as_deref())
        .await
    {
        Ok(p) => p,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &e.to_string(),
            );
        }
    };
    let caller = Caller {
        tenant_id: service.tenant_id,
        kind: service.kind,
        principal,
    };

    match req.operation.as_str() {
        "recall" => recall(&state, &caller, &req).await,
        "tool" => tool(&state, &caller, &req).await,
        other => error(
            StatusCode::BAD_REQUEST,
            "unsupported_operation",
            &format!("unknown operation {other}"),
        ),
    }
}

async fn recall(state: &AppState, caller: &Caller, req: &MemoryRequest) -> Response {
    let max_bytes = req
        .max_bytes
        .unwrap_or(DEFAULT_MAX_BYTES)
        .clamp(1, MAX_BYTES_CEILING);
    let query = req
        .input
        .as_ref()
        .and_then(|i| i.text.clone())
        .unwrap_or_default();
    if query.trim().is_empty() {
        return Json(json!({ "text": "", "sources": [] })).into_response();
    }
    let search = SearchRequest {
        query,
        limit: Some(RECALL_HITS),
        ..Default::default()
    };
    let hits = match state
        .engine
        .search(&caller.tenant_id, &caller.principal, &search)
        .await
    {
        Ok(h) => h,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &e.to_string(),
            );
        }
    };
    let mut text = String::new();
    let mut sources = Vec::new();
    for h in hits {
        let block = format!(
            "## {}\n{}\n{}\n\n",
            h.title,
            h.snippet.trim(),
            h.url
                .as_deref()
                .map(|u| format!("Link: {u}"))
                .unwrap_or_else(|| format!("Source: {}", h.source_name))
        );
        if text.len() + block.len() > max_bytes {
            if text.is_empty() {
                text.push_str(truncate_bytes(&block, max_bytes));
                sources.push(source(&h));
            }
            break;
        }
        text.push_str(&block);
        sources.push(source(&h));
        if sources.len() >= MAX_SOURCES {
            break;
        }
    }
    Json(json!({ "text": text.trim_end(), "sources": sources })).into_response()
}

fn source(h: &crate::search::SearchHit) -> Value {
    let mut s = json!({ "id": h.document_id, "title": truncate_bytes(&h.title, 512) });
    if let Some(u) = &h.updated_at {
        s["updatedAt"] = json!(u);
    }
    s
}

async fn tool(state: &AppState, caller: &Caller, req: &MemoryRequest) -> Response {
    let name = req.tool.as_deref().unwrap_or("");
    if !matches!(name, "search" | "fetch") {
        return error(
            StatusCode::BAD_REQUEST,
            "unknown_tool",
            &format!("unknown tool {name}; this provider serves search and fetch"),
        );
    }
    let args = req.arguments.clone().unwrap_or_else(|| json!({}));
    match super::mcp::call_tool(state, caller, name, &args).await {
        Ok((_, mut structured)) => {
            // Keep the body under the platform's limit; a long document is cut.
            if name == "fetch"
                && let Some(t) = structured.get("text").and_then(Value::as_str)
            {
                let cut = truncate_bytes(t, RESPONSE_BUDGET - 4096).to_string();
                structured["text"] = json!(cut);
            }
            let mut body = json!({ "result": structured });
            if serde_json::to_vec(&body).map(|b| b.len()).unwrap_or(0) > RESPONSE_BUDGET
                && let Some(results) = body["result"]["results"].as_array_mut()
            {
                while serde_json::to_vec(results).map(|b| b.len()).unwrap_or(0)
                    > RESPONSE_BUDGET - 1024
                    && !results.is_empty()
                {
                    results.pop();
                }
            }
            Json(body).into_response()
        }
        Err(message) => error(StatusCode::BAD_REQUEST, "tool_failed", &message),
    }
}
