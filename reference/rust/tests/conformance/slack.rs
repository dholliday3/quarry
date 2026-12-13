//! The Slack connector against a fake Slack Web API that serves the model:
//! documents shared with everyone are threads in a public channel; those
//! shared with people or a team are threads in a private channel whose
//! members are those people or that team.

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::routing::get;
use serde_json::{Value, json};
use std::collections::HashMap;

use crate::common::TestServer;
use crate::model::*;
use crate::{Adapter, Synced};
use quarry::model::Source;

#[derive(Default)]
pub struct Slack {
    source: Option<Source>,
}

#[derive(Clone)]
struct Fake {
    model: Shared,
    /// Message times are `base + created`, so ids stay put between runs.
    base: i64,
}

fn user_id(email: &str) -> String {
    format!("U_{}", email.split('@').next().unwrap().to_uppercase())
}

/// The channel a document lives in, and whether it is private.
fn channel_of(d: &Doc) -> (String, bool) {
    match &d.audience {
        Audience::Everyone => ("C_ALL".into(), false),
        Audience::People(_) => (format!("G_{}", d.key.to_uppercase()), true),
        Audience::Team(t) => (format!("G_TEAM_{}", t.to_uppercase()), true),
    }
}

async fn api(
    State(fake): State<Fake>,
    Path(method): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> axum::Json<Value> {
    let m = fake.model.lock().unwrap();
    let mut channels: HashMap<String, (bool, Vec<String>)> = HashMap::new();
    channels.insert("C_ALL".into(), (false, Vec::new()));
    for d in m.docs.values() {
        let (id, private) = channel_of(d);
        channels.insert(id, (private, m.audience_of(&d.audience)));
    }
    let body = match method.as_str() {
        "auth.test" => json!({ "ok": true, "url": "https://acme.slack.com/", "team_id": "T1" }),
        "users.list" => json!({ "ok": true, "members": PEOPLE.iter().map(|e| json!({
            "id": user_id(e), "name": e.split('@').next().unwrap(),
            "profile": { "email": e, "real_name": e.split('@').next().unwrap() },
        })).collect::<Vec<_>>() }),
        "conversations.list" => {
            json!({ "ok": true, "channels": channels.iter().map(|(id, (private, _))| json!({
            "id": id, "name": id.to_lowercase(), "is_private": private, "is_member": true,
        })).collect::<Vec<_>>() })
        }
        "conversations.members" => {
            let ch = q.get("channel").cloned().unwrap_or_default();
            let members = channels.get(&ch).map(|c| c.1.clone()).unwrap_or_default();
            json!({ "ok": true, "members": members.iter().map(|e| user_id(e)).collect::<Vec<_>>() })
        }
        "conversations.history" => {
            let ch = q.get("channel").cloned().unwrap_or_default();
            let oldest: f64 = q.get("oldest").and_then(|o| o.parse().ok()).unwrap_or(0.0);
            let messages: Vec<Value> = m
                .docs
                .values()
                .filter(|d| channel_of(d).0 == ch)
                .map(|d| (format!("{}.000100", fake.base + d.created as i64), d))
                .filter(|(ts, _)| ts.parse::<f64>().unwrap() >= oldest)
                .map(|(ts, d)| json!({ "ts": ts, "user": user_id(ALICE), "text": d.body }))
                .collect();
            json!({ "ok": true, "messages": messages })
        }
        _ => json!({ "ok": false, "error": "unknown_method" }),
    };
    axum::Json(body)
}

#[async_trait]
impl Adapter for Slack {
    async fn setup(&mut self, server: &TestServer, model: &Shared) {
        let fake = Fake {
            model: model.clone(),
            base: chrono::Utc::now().timestamp() - 3600,
        };
        let app = Router::new()
            .route("/api/{method}", get(api))
            .with_state(fake);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_base = format!("http://{}/api", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        self.source = Some(
            server
                .engine
                .store
                .create_source(
                    &server.tenant,
                    "slack",
                    "slack",
                    &json!({ "token": "xoxb-test", "api_base": api_base, "include_private": true }),
                )
                .await
                .unwrap(),
        );
    }

    async fn sync(&mut self, server: &TestServer, _model: &Shared) -> Synced {
        quarry::sync::sync_source(&server.engine, self.source.as_ref().unwrap())
            .await
            .unwrap()
            .into()
    }
}
