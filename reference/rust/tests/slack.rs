//! The Slack connector against a fake Slack Web API.

mod common;

use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use quarry::search::SearchRequest;
use quarry::sync::sync_source;

#[derive(Clone, Default)]
struct Fake {
    /// Fixed "now" for message times, so ids stay the same between runs.
    base: i64,
    history_calls: Arc<AtomicUsize>,
    /// Extra messages served from conversations.history for C_GEN.
    extra: Arc<std::sync::Mutex<Vec<Value>>>,
}

fn ts(base: i64, offset: i64) -> String {
    format!("{}.000100", base + offset)
}

async fn api(
    State(fake): State<Fake>,
    Path(method): Path<String>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if headers.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer xoxb-test") {
        return axum::Json(json!({ "ok": false, "error": "invalid_auth" })).into_response();
    }
    let now_ts = |offset: i64| ts(fake.base, offset);
    let page = q.get("cursor").cloned().unwrap_or_default();
    let body = match method.as_str() {
        "auth.test" => json!({ "ok": true, "url": "https://acme.slack.com/", "team_id": "T1" }),
        "users.list" if page.is_empty() => json!({ "ok": true, "members": [
            { "id": "U1", "name": "ana", "profile": { "email": "Ana@acme.com", "real_name": "Ana Ruiz" } },
            { "id": "U2", "name": "ben", "profile": { "email": "ben@acme.com", "real_name": "Ben Ode" } }
        ], "response_metadata": { "next_cursor": "p2" } }),
        "users.list" => json!({ "ok": true, "members": [
            { "id": "U3", "name": "gus", "is_restricted": true, "profile": { "email": "guest@partner.com", "real_name": "Gus Guest" } },
            { "id": "B1", "name": "bot", "is_bot": true, "profile": {} }
        ], "response_metadata": { "next_cursor": "" } }),
        "conversations.list" => json!({ "ok": true, "channels": [
            { "id": "C_GEN", "name": "general", "is_member": true },
            { "id": "C_RAND", "name": "random", "is_member": false },
            { "id": "G_EXEC", "name": "exec", "is_private": true, "is_member": true }
        ]}),
        "conversations.members" => match q.get("channel").map(String::as_str) {
            Some("G_EXEC") => json!({ "ok": true, "members": ["U2"] }),
            _ => json!({ "ok": true, "members": [] }),
        },
        "conversations.history" => {
            // The first history call is rate limited, to exercise the retry.
            if fake.history_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "0")], "").into_response();
            }
            match q.get("channel").map(String::as_str) {
                Some("C_GEN") => {
                    let mut msgs = vec![
                        json!({ "ts": now_ts(-300), "user": "U1", "text": "Where is the expense policy for travel?", "thread_ts": now_ts(-300), "reply_count": 1 }),
                        json!({ "ts": now_ts(-200), "user": "U2", "text": "Lunch is on the roof today" }),
                        json!({ "ts": now_ts(-100), "user": "U2", "subtype": "channel_join", "text": "<@U2> has joined" }),
                    ];
                    msgs.extend(fake.extra.lock().unwrap().iter().cloned());
                    json!({ "ok": true, "messages": msgs })
                }
                Some("G_EXEC") => json!({ "ok": true, "messages": [
                    { "ts": now_ts(-50), "user": "U2", "text": "Board deck: acquisition talks with Globex are confidential" }
                ]}),
                _ => json!({ "ok": false, "error": "not_in_channel" }),
            }
        }
        "conversations.replies" => json!({ "ok": true, "messages": [
            { "ts": now_ts(-300), "user": "U1", "text": "Where is the expense policy for travel?", "thread_ts": now_ts(-300) },
            { "ts": now_ts(-250), "user": "U2", "text": "<@U1> it's in the finance wiki, travel section", "thread_ts": now_ts(-300) }
        ]}),
        _ => json!({ "ok": false, "error": "unknown_method" }),
    };
    axum::Json(body).into_response()
}

async fn fake_slack() -> (String, Fake) {
    let fake = Fake {
        base: chrono::Utc::now().timestamp(),
        ..Default::default()
    };
    let app = Router::new()
        .route("/api/{method}", get(api))
        .with_state(fake.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, fake)
}

#[tokio::test]
async fn slack_threads_channels_and_permissions() {
    let (api_base, fake) = fake_slack().await;
    let engine = common::engine().await;
    let tenant = engine.store.create_tenant("acme").await.unwrap().id;
    let source = engine
        .store
        .create_source(
            &tenant,
            "slack",
            "slack",
            &json!({ "token": "xoxb-test", "api_base": api_base, "include_private": true }),
        )
        .await
        .unwrap();

    let report = sync_source(&engine, &source).await.unwrap();
    // Directory, then #general and #exec; #random is skipped (bot not in it).
    assert_eq!(report.batches, 3, "{report:?}");
    assert_eq!(report.indexed, 3, "{report:?}");
    assert_eq!(
        fake.history_calls.load(Ordering::SeqCst),
        3,
        "one 429 retried, then two channels"
    );

    let q = |s: &str| SearchRequest {
        query: s.into(),
        ..Default::default()
    };
    let ana = engine
        .principal(&tenant, Some("ana@acme.com"))
        .await
        .unwrap();
    let ben = engine
        .principal(&tenant, Some("ben@acme.com"))
        .await
        .unwrap();
    let guest = engine
        .principal(&tenant, Some("guest@partner.com"))
        .await
        .unwrap();

    // The thread is one document with its reply and a rendered mention.
    let hits = engine
        .search(&tenant, &ana, &q("expense policy travel"))
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert!(
        hits[0]
            .title
            .starts_with("#general: Where is the expense policy")
    );
    assert!(
        hits[0]
            .url
            .as_deref()
            .unwrap()
            .starts_with("https://acme.slack.com/archives/C_GEN/p")
    );
    let doc = engine
        .fetch(&tenant, &ana, &hits[0].document_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        doc.text
            .contains("Ben Ode: @Ana Ruiz it's in the finance wiki"),
        "{}",
        doc.text
    );
    assert_eq!(doc.record.author.as_deref(), Some("Ana Ruiz"));

    // Guests do not see public channels; only members see a private one.
    assert!(
        engine
            .search(&tenant, &guest, &q("expense policy"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .search(&tenant, &ana, &q("acquisition Globex"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine
            .search(&tenant, &ben, &q("acquisition Globex"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        engine
            .search(
                &tenant,
                &engine.principal(&tenant, None).await.unwrap(),
                &q("lunch roof")
            )
            .await
            .unwrap()
            .is_empty()
    );

    // Join messages are not documents.
    let joined = engine
        .search(&tenant, &ana, &q("has joined"))
        .await
        .unwrap();
    assert!(
        joined.iter().all(|h| !h.snippet.contains("has joined")),
        "{joined:?}"
    );

    // A second run picks up a new message and leaves the rest unchanged.
    fake.extra.lock().unwrap().push(json!({ "ts": ts(fake.base, -10), "user": "U1", "text": "Reminder: submit Q4 receipts by Friday" }));
    let report = sync_source(&engine, &source).await.unwrap();
    assert_eq!(report.indexed, 1, "{report:?}");
    assert_eq!(
        engine
            .search(&tenant, &ana, &q("Q4 receipts"))
            .await
            .unwrap()
            .len(),
        1
    );
    let saved = engine
        .store
        .get_source(&tenant, "slack")
        .await
        .unwrap()
        .unwrap();
    assert!(saved.last_error.is_none());
    assert!(saved.cursor.unwrap().contains("C_GEN"));
}

#[tokio::test]
async fn slack_errors_are_recorded_on_the_source() {
    let (api_base, _fake) = fake_slack().await;
    let engine = common::engine().await;
    let tenant = engine.store.create_tenant("acme").await.unwrap().id;
    let source = engine
        .store
        .create_source(
            &tenant,
            "slack",
            "slack",
            &json!({ "token": "xoxb-wrong", "api_base": api_base }),
        )
        .await
        .unwrap();
    let err = sync_source(&engine, &source).await.unwrap_err();
    assert!(format!("{err:#}").contains("invalid_auth"));
    let saved = engine
        .store
        .get_source(&tenant, "slack")
        .await
        .unwrap()
        .unwrap();
    assert!(saved.last_error.unwrap().contains("invalid_auth"));
}

#[tokio::test]
async fn slack_token_from_an_encrypted_secret() {
    let (api_base, _fake) = fake_slack().await;
    let engine = common::engine_with(
        std::sync::Arc::new(quarry::embed::HashEmbedder::new(256)),
        quarry::engine::EngineOptions {
            master_key: Some("11".repeat(32)),
            ..Default::default()
        },
    )
    .await;
    let tenant = engine.store.create_tenant("acme").await.unwrap().id;
    let source = engine
        .store
        .create_source(
            &tenant,
            "slack",
            "slack",
            &json!({ "token": "secret:slack_bot", "api_base": api_base }),
        )
        .await
        .unwrap();
    // Missing secret: the sync fails and says why.
    let err = sync_source(&engine, &source).await.unwrap_err();
    assert!(format!("{err:#}").contains("no stored secret named slack_bot"));
    engine
        .put_secret(&tenant, "slack_bot", "xoxb-test")
        .await
        .unwrap();
    let report = sync_source(&engine, &source).await.unwrap();
    assert!(report.indexed >= 1, "{report:?}");
    // The stored row never holds the token in the clear.
    let sealed = engine
        .store
        .get_secret(&tenant, "slack_bot")
        .await
        .unwrap()
        .unwrap();
    assert!(!String::from_utf8_lossy(&sealed).contains("xoxb"));
}

#[tokio::test]
async fn slack_change_events_start_a_sync() {
    let (api_base, _fake) = fake_slack().await;
    let s = common::start().await;
    let source = s
        .engine
        .store
        .create_source(
            &s.tenant,
            "slack",
            "slack",
            &json!({ "token": "xoxb-test", "api_base": api_base, "signing_secret": "shh" }),
        )
        .await
        .unwrap();
    let url = format!("{}/v1/webhooks/slack/{}", s.base, source.id);
    let post = |body: String, signed: bool| {
        let ts = chrono::Utc::now().timestamp().to_string();
        let mut req = s
            .http
            .post(&url)
            .header("content-type", "application/json")
            .body(body.clone());
        if signed {
            req = req.header("x-slack-request-timestamp", &ts).header(
                "x-slack-signature",
                quarry::api::webhooks::sign_slack("shh", &ts, &body),
            );
        }
        req.send()
    };

    let r = post(
        json!({ "type": "url_verification", "challenge": "c-123" }).to_string(),
        false,
    )
    .await
    .unwrap();
    assert_eq!(r.status(), 401);
    let r: Value = post(
        json!({ "type": "url_verification", "challenge": "c-123" }).to_string(),
        true,
    )
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(r["challenge"], "c-123");

    assert_eq!(
        s.engine
            .store
            .count_documents(&s.tenant, None)
            .await
            .unwrap(),
        0
    );
    let r = post(
        json!({ "type": "event_callback", "event": { "type": "message", "channel": "C_GEN" } })
            .to_string(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(r.status(), 200);
    for _ in 0..50 {
        if s.engine
            .store
            .count_documents(&s.tenant, None)
            .await
            .unwrap()
            >= 2
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("the change event did not start a sync");
}
