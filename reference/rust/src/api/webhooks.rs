//! Change notifications from sources, so a sync starts within seconds
//! instead of at the next scheduled run.
//!
//! Slack's Events API: point the app's Request URL at
//! `/v1/webhooks/slack/{source_id}` and put the app's signing secret in the
//! source config as `signing_secret` (a reference such as
//! `secret:slack_signing`). Requests are authenticated by Slack's signature,
//! not a bearer token, and anything unsigned or older than five minutes is
//! refused.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;

use super::AppState;

const MAX_SKEW_SECS: i64 = 300;

fn refuse(status: StatusCode, message: &str) -> Response {
    (
        status,
        Json(json!({ "error": { "code": "webhook_refused", "message": message } })),
    )
        .into_response()
}

/// Check Slack's `v0` signature over `v0:{timestamp}:{body}`.
pub fn verify_slack(secret: &str, timestamp: &str, body: &str, signature: &str, now: i64) -> bool {
    let Ok(ts) = timestamp.parse::<i64>() else {
        return false;
    };
    if (now - ts).abs() > MAX_SKEW_SECS {
        return false;
    }
    let Some(hex_sig) = signature.strip_prefix("v0=") else {
        return false;
    };
    let Ok(expected) = hex::decode(hex_sig) else {
        return false;
    };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(format!("v0:{timestamp}:{body}").as_bytes());
    mac.verify_slice(&expected).is_ok()
}

pub fn sign_slack(secret: &str, timestamp: &str, body: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(format!("v0:{timestamp}:{body}").as_bytes());
    format!("v0={}", hex::encode(mac.finalize().into_bytes()))
}

pub async fn slack(
    State(state): State<AppState>,
    Path(source_id): Path<String>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let engine = &state.engine;
    let source = match engine.store.get_source_by_id(&source_id).await {
        Ok(Some(s)) if s.kind == "slack" => s,
        Ok(_) => return refuse(StatusCode::NOT_FOUND, "no such Slack source"),
        Err(e) => return refuse(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    let secret = match engine
        .resolve_source(&source)
        .await
        .ok()
        .and_then(|s| {
            s.config
                .get("signing_secret")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .and_then(|r| crate::secrets::resolve(&r).ok())
    {
        Some(s) => s,
        None => {
            return refuse(
                StatusCode::FORBIDDEN,
                "this source has no signing_secret configured",
            );
        }
    };
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };
    if !verify_slack(
        &secret,
        header("x-slack-request-timestamp"),
        &body,
        header("x-slack-signature"),
        chrono::Utc::now().timestamp(),
    ) {
        return refuse(StatusCode::UNAUTHORIZED, "bad or stale signature");
    }
    let event: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(_) => return refuse(StatusCode::BAD_REQUEST, "body is not JSON"),
    };
    match event.get("type").and_then(Value::as_str) {
        Some("url_verification") => {
            Json(json!({ "challenge": event.get("challenge").cloned().unwrap_or(Value::Null) }))
                .into_response()
        }
        Some("event_callback") => match crate::sync::request_sync(engine.clone(), source).await {
            Ok(()) => StatusCode::OK.into_response(),
            // Slack retries a delivery that does not get a 2xx.
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), "could not record a Slack change notice");
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        },
        _ => StatusCode::OK.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slack_signatures() {
        let now = 1_700_000_000;
        let sig = sign_slack("shh", "1700000000", "{\"a\":1}");
        assert!(verify_slack("shh", "1700000000", "{\"a\":1}", &sig, now));
        assert!(
            !verify_slack("shh", "1700000000", "{\"a\":2}", &sig, now),
            "body changed"
        );
        assert!(
            !verify_slack("other", "1700000000", "{\"a\":1}", &sig, now),
            "wrong secret"
        );
        assert!(
            !verify_slack("shh", "1700000000", "{\"a\":1}", &sig, now + 301),
            "replayed late"
        );
        assert!(!verify_slack("shh", "nope", "{}", "v0=00", now));
    }
}
