//! MCP over Streamable HTTP, stateless: every `POST /mcp` carries one
//! JSON-RPC message (or a batch) and gets a JSON reply. No sessions and no
//! server-sent events, which is all a tool-only server needs.

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use super::{AppState, Caller, authenticate};
use crate::search::SearchRequest;

pub const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

const INSTRUCTIONS: &str = "Search the company's connected tools (chat, docs, tickets) with `search`, then read a whole document with `fetch` when a passage is not enough. Results only include what the person you act for can open at the source. Cite the link of anything you rely on.";

pub fn tools() -> Value {
    json!([
        {
            "name": "search",
            "title": "Search company knowledge",
            "description": "Search the company's connected sources (Slack, docs, files) for passages relevant to a question. Returns titles, links, dates and snippets, best first, limited to what the current person may see.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "What to look for, in natural language or keywords." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50, "default": 10 },
                    "source": { "type": "string", "description": "Only search one source, by name or kind (for example slack)." },
                    "updated_after": { "type": "string", "description": "Only documents updated on or after this date (YYYY-MM-DD)." }
                },
                "required": ["query"],
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "openWorldHint": false }
        },
        {
            "name": "fetch",
            "title": "Read a document",
            "description": "Read the full text of one document returned by search, by its id.",
            "inputSchema": {
                "type": "object",
                "properties": { "id": { "type": "string", "description": "The document id from a search result." } },
                "required": ["id"],
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "openWorldHint": false }
        },
        {
            "name": "list_sources",
            "title": "List connected sources",
            "description": "List the connected sources, how many documents each holds and when each last synced, so you can say what was and was not searched.",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false },
            "annotations": { "readOnlyHint": true, "openWorldHint": false }
        }
    ])
}

/// Parse a `YYYY-MM-DD` or RFC 3339 date to Unix seconds.
pub fn parse_date(s: &str) -> Option<i64> {
    if let Ok(d) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(d.timestamp());
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|d| d.and_utc().timestamp())
}

/// Run a tool. `Ok((text, structured))` on success; `Err(message)` is a tool
/// error the model should see, not a protocol error.
pub async fn call_tool(
    state: &AppState,
    caller: &Caller,
    name: &str,
    args: &Value,
) -> Result<(String, Value), String> {
    let engine = &state.engine;
    match name {
        "search" => {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .ok_or("query is required")?
                .to_string();
            let req = SearchRequest {
                query,
                limit: args
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|n| n as usize),
                sources: args
                    .get("source")
                    .and_then(Value::as_str)
                    .map(|s| vec![s.to_string()]),
                updated_after: match args.get("updated_after").and_then(Value::as_str) {
                    Some(s) => {
                        Some(parse_date(s).ok_or("updated_after must be a date like 2026-01-31")?)
                    }
                    None => None,
                },
            };
            let hits = engine
                .search(&caller.tenant_id, &caller.principal, &req)
                .await
                .map_err(|e| format!("search failed: {e}"))?;
            let text = if hits.is_empty() {
                "No results the current person can see.".to_string()
            } else {
                hits.iter()
                    .enumerate()
                    .map(|(i, h)| {
                        format!(
                            "{}. {}\n   id: {} | source: {} ({}){}{}\n   {}",
                            i + 1,
                            h.title,
                            h.document_id,
                            h.source_name,
                            h.source_kind,
                            h.updated_at
                                .as_deref()
                                .map(|u| format!(" | updated: {u}"))
                                .unwrap_or_default(),
                            h.url
                                .as_deref()
                                .map(|u| format!("\n   link: {u}"))
                                .unwrap_or_default(),
                            h.snippet.replace('\n', " ")
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n")
            };
            Ok((text, json!({ "results": hits })))
        }
        "fetch" => {
            let id = args
                .get("id")
                .and_then(Value::as_str)
                .ok_or("id is required")?;
            let doc = engine
                .fetch(&caller.tenant_id, &caller.principal, id)
                .await
                .map_err(|e| format!("fetch failed: {e}"))?
                .ok_or_else(|| format!("No document {id} that the current person can open."))?;
            let text = format!(
                "{}\n{}source: {} ({})\n\n{}",
                doc.record.title,
                doc.record
                    .url
                    .as_deref()
                    .map(|u| format!("link: {u}\n"))
                    .unwrap_or_default(),
                doc.source_name,
                doc.source_kind,
                doc.text
            );
            Ok((text, serde_json::to_value(&doc).unwrap_or(Value::Null)))
        }
        "list_sources" => {
            let sources = engine
                .store
                .list_sources(&caller.tenant_id)
                .await
                .map_err(|e| e.to_string())?;
            let mut rows = Vec::new();
            for s in sources {
                let n = engine
                    .store
                    .count_documents(&caller.tenant_id, Some(&s.id))
                    .await
                    .map_err(|e| e.to_string())?;
                rows.push(json!({ "name": s.name, "kind": s.kind, "documents": n, "last_sync_at": s.last_sync_at, "last_error": s.last_error }));
            }
            let text = if rows.is_empty() {
                "No sources are connected.".to_string()
            } else {
                rows.iter()
                    .map(|r| {
                        format!(
                            "- {} ({}): {} documents, last synced {}{}",
                            r["name"].as_str().unwrap_or(""),
                            r["kind"].as_str().unwrap_or(""),
                            r["documents"],
                            r["last_sync_at"].as_str().unwrap_or("never"),
                            r["last_error"]
                                .as_str()
                                .map(|e| format!(", last error: {e}"))
                                .unwrap_or_default()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            Ok((text, json!({ "sources": rows })))
        }
        other => Err(format!("unknown tool {other}")),
    }
}

fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

/// Handle one JSON-RPC message; `None` for a notification.
async fn dispatch(state: &AppState, caller: &Caller, msg: &Value) -> Option<Value> {
    let id = msg.get("id").cloned();
    let method = msg.get("method").and_then(Value::as_str);
    let Some(id) = id else {
        // Notifications (and stray responses) need no answer.
        return None;
    };
    let Some(method) = method else {
        return Some(rpc_error(id, -32600, "invalid request"));
    };
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    Some(match method {
        "initialize" => {
            let asked = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or("");
            let version = if PROTOCOL_VERSIONS.contains(&asked) {
                asked
            } else {
                PROTOCOL_VERSIONS[0]
            };
            rpc_result(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": "quarry", "title": "Quarry", "version": env!("CARGO_PKG_VERSION") },
                    "instructions": INSTRUCTIONS
                }),
            )
        }
        "ping" => rpc_result(id, json!({})),
        "tools/list" => rpc_result(id, json!({ "tools": tools() })),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_error(id, -32602, "params.name is required"));
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match call_tool(state, caller, name, &args).await {
                Ok((text, structured)) => rpc_result(
                    id,
                    json!({ "content": [{ "type": "text", "text": text }], "structuredContent": structured, "isError": false }),
                ),
                Err(message) => rpc_result(
                    id,
                    json!({ "content": [{ "type": "text", "text": message }], "isError": true }),
                ),
            }
        }
        "resources/list" => rpc_result(id, json!({ "resources": [] })),
        "prompts/list" => rpc_result(id, json!({ "prompts": [] })),
        _ => rpc_error(id, -32601, "method not found"),
    })
}

pub async fn handle(State(state): State<AppState>, headers: HeaderMap, body: String) -> Response {
    let caller = match authenticate(&state, &headers).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let msg: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(rpc_error(Value::Null, -32700, "parse error")),
            )
                .into_response();
        }
    };
    if let Value::Array(items) = &msg {
        let mut replies = Vec::new();
        for item in items {
            if let Some(r) = dispatch(&state, &caller, item).await {
                replies.push(r);
            }
        }
        if replies.is_empty() {
            return StatusCode::ACCEPTED.into_response();
        }
        return Json(Value::Array(replies)).into_response();
    }
    match dispatch(&state, &caller, &msg).await {
        Some(reply) => Json(reply).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

/// This server keeps no sessions and sends no server-initiated messages.
pub async fn not_allowed() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(axum::http::header::ALLOW, "POST")],
    )
        .into_response()
}
