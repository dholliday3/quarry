//! A connector outside Quarry: `examples/push-connector/push_connector.py`
//! reads an export of the model and pushes it to a `push` source over HTTP,
//! the way a connector in any language would.

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::common::TestServer;
use crate::model::*;
use crate::{Adapter, Synced};

#[derive(Default)]
pub struct PythonPush {
    source: Option<String>,
    dir: Option<tempfile::TempDir>,
}

fn export(m: &Model) -> Value {
    let documents: Vec<Value> = m
        .docs
        .values()
        .map(|d| {
            let audience = match &d.audience {
                Audience::Everyone => json!({ "everyone": true }),
                Audience::People(p) => json!({ "people": p }),
                Audience::Team(t) => json!({ "team": t }),
            };
            json!({ "id": d.key, "title": d.title, "text": d.body, "audience": audience,
                    "updated_at": 1_765_000_000 + d.updated })
        })
        .collect();
    json!({ "documents": documents, "teams": m.teams })
}

#[async_trait]
impl Adapter for PythonPush {
    async fn setup(&mut self, server: &TestServer, _model: &Shared) {
        let resp: Value = server
            .http
            .post(format!("{}/v1/sources", server.base))
            .bearer_auth(&server.admin)
            .json(&json!({ "kind": "push", "name": "wiki", "config": {} }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        self.source = Some(resp["id"].as_str().expect("a source id").to_string());
        self.dir = Some(tempfile::tempdir().unwrap());
    }

    async fn sync(&mut self, server: &TestServer, model: &Shared) -> Synced {
        let path = self.dir.as_ref().unwrap().path().join("export.json");
        let body = export(&model.lock().unwrap());
        std::fs::write(&path, serde_json::to_vec(&body).unwrap()).unwrap();
        let script = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../examples/push-connector/push_connector.py"
        );
        let out = tokio::process::Command::new("python3")
            .arg(script)
            .args(["--quarry", &server.base, "--token", &server.admin])
            .args(["--source", self.source.as_ref().unwrap()])
            .arg("--export")
            .arg(&path)
            .output()
            .await
            .expect("python3 runs the example push connector");
        assert!(
            out.status.success(),
            "push connector failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let totals: Value = serde_json::from_slice(&out.stdout).unwrap();
        Synced {
            indexed: totals["indexed"].as_u64().unwrap() as usize,
            deleted: totals["deleted"].as_u64().unwrap() as usize,
        }
    }
}
