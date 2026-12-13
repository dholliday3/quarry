//! End to end: run the real `quarry` binary on a fresh data folder, index a
//! small company's documents (Markdown, PDF, Word, pushed pages) with
//! permissions, and search them the three ways an agent platform would: the
//! HTTP API, MCP, and OpenComputer's httpMemory. Then restart and search again.

mod common;

use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const BIN: &str = env!("CARGO_BIN_EXE_quarry");
const GINA: &str = "gina@acme.com"; // finance
const HANA: &str = "hana@acme.com"; // HR, with her own token
const IVAN: &str = "ivan@acme.com"; // engineering
const ZOE: &str = "zoe@partner.com"; // outside the company
/// Everyone the checks search as; `None` is a caller who names nobody.
const CALLERS: [Option<&str>; 5] = [Some(GINA), Some(HANA), Some(IVAN), Some(ZOE), None];

struct Quarry {
    child: Child,
    base: String,
    admin: Option<String>,
}

async fn serve(data: &std::path::Path, db: Option<&str>) -> Quarry {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut cmd = Command::new(BIN);
    cmd.arg("serve").env("QUARRY_DATA", data);
    match db {
        Some(url) => cmd.env("QUARRY_DATABASE_URL", url),
        None => cmd.env_remove("QUARRY_DATABASE_URL"),
    };
    let mut child = cmd
        .env("QUARRY_ADDR", format!("127.0.0.1:{port}"))
        .env_remove("QUARRY_EMBEDDINGS_URL")
        .env_remove("QUARRY_RERANK_PROVIDER")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let base = format!("http://127.0.0.1:{port}");
    let http = reqwest::Client::new();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            let _ = tx.send(line);
        }
    });
    for _ in 0..200 {
        if http
            .get(format!("{base}/healthz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            let mut admin = None;
            while let Ok(line) = rx.try_recv() {
                if let Some((_, t)) = line.split_once("Admin token (shown once): ") {
                    admin = Some(t.trim().to_string());
                }
            }
            return Quarry { child, base, admin };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("quarry serve did not answer on {base}");
}

async fn cli(data: &std::path::Path, db: Option<&str>, args: &[&str]) -> String {
    let mut cmd = Command::new(BIN);
    cmd.args(args).env("QUARRY_DATA", data);
    match db {
        Some(url) => cmd.env("QUARRY_DATABASE_URL", url),
        None => cmd.env_remove("QUARRY_DATABASE_URL"),
    };
    let out = cmd.output().await.unwrap();
    assert!(
        out.status.success(),
        "quarry {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn corpus(dir: &std::path::Path) {
    let write = |path: &str, bytes: &[u8]| {
        let p = dir.join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, bytes).unwrap();
    };
    write("handbook/.quarry-acl", b"public\n");
    write(
        "handbook/expenses.md",
        b"# Expenses\n\nHotel stays are covered up to 300 dollars per night.\n",
    );
    write(
        "handbook/travel.pdf",
        &common::pdf("Travel insurance covers lost luggage abroad"),
    );
    write(
        "handbook/onboarding.docx",
        &common::docx(&["Onboarding: laptops ship on the first Monday"]),
    );
    write("finance/.quarry-acl", b"group:files:finance\n");
    write(
        "finance/forecast.md",
        b"# Q3 forecast\n\nThe Q3 revenue forecast is 4.2 million.\n",
    );
    write("hr/.quarry-acl", format!("user:{HANA}\n").as_bytes());
    write(
        "hr/reviews.md",
        b"# Reviews\n\nPerformance calibration notes for the platform team.\n",
    );
}

async fn source_status(http: &reqwest::Client, base: &str, admin: &str, id: &str) -> Value {
    let sources: Value = http
        .get(format!("{base}/v1/sources"))
        .bearer_auth(admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    sources["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == id)
        .cloned()
        .unwrap()
}

/// Wait until the source's last sync time moves past `before`.
async fn wait_for_sync(
    http: &reqwest::Client,
    base: &str,
    admin: &str,
    id: &str,
    before: &Value,
) -> Value {
    for _ in 0..400 {
        let s = source_status(http, base, admin, id).await;
        assert!(s["last_error"].is_null(), "sync failed: {s}");
        if !s["last_sync_at"].is_null() && &s["last_sync_at"] != before && s["syncing"] == false {
            return s;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("source {id} did not finish syncing");
}

struct Agent<'a> {
    q: &'a Quarry,
    http: reqwest::Client,
    service: String,
}

fn holds(v: &Value, word: &str) -> bool {
    v.as_str().is_some_and(|s| s.to_lowercase().contains(word))
}

impl Agent<'_> {
    fn post(&self, path: &str, token: &str, as_email: Option<&str>) -> reqwest::RequestBuilder {
        let mut r = self
            .http
            .post(format!("{}{path}", self.q.base))
            .bearer_auth(token);
        if let Some(e) = as_email {
            r = r.header("x-quarry-principal", e);
        }
        r
    }

    async fn http_finds(&self, as_email: Option<&str>, word: &str) -> bool {
        let r: Value = self
            .post("/v1/search", &self.service, as_email)
            .json(&json!({ "query": word, "limit": 10 }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        r["results"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| holds(&h["snippet"], word) || holds(&h["title"], word))
    }

    async fn mcp(&self, token: &str, as_email: Option<&str>, method: &str, params: Value) -> Value {
        self.post("/mcp", token, as_email)
            .header("accept", "application/json, text/event-stream")
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn mcp_search(&self, token: &str, as_email: Option<&str>, word: &str) -> Value {
        let r = self
            .mcp(
                token,
                as_email,
                "tools/call",
                json!({ "name": "search", "arguments": { "query": word, "limit": 10 } }),
            )
            .await;
        assert_eq!(r["result"]["isError"], false, "{r}");
        r["result"]["structuredContent"]["results"].clone()
    }

    async fn mcp_finds(&self, as_email: Option<&str>, word: &str) -> bool {
        self.mcp_search(&self.service, as_email, word)
            .await
            .as_array()
            .unwrap()
            .iter()
            .any(|h| holds(&h["snippet"], word) || holds(&h["title"], word))
    }

    async fn memory_finds(&self, as_email: Option<&str>, word: &str) -> bool {
        let partition = format!(
            "ocmem_v1_{}",
            as_email.unwrap_or("nobody").replace(['@', '.'], "_")
        );
        let deadline = (chrono::Utc::now() + chrono::Duration::seconds(10)).to_rfc3339();
        let r: Value = self
            .post("/oc/memory", &self.service, None)
            .json(&json!({ "version": 1, "operation": "recall", "operationId": "e2e", "partition": partition,
                           "access": "read", "deadlineAt": deadline, "input": { "text": word }, "maxBytes": 8192 }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        holds(&r["text"], word)
    }

    /// Check the same answer comes back over HTTP, MCP and httpMemory.
    async fn expect(&self, word: &str, who: &[Option<&str>]) {
        for caller in CALLERS {
            let want = who.contains(&caller);
            let got = [
                ("HTTP", self.http_finds(caller, word).await),
                ("MCP", self.mcp_finds(caller, word).await),
                ("httpMemory", self.memory_finds(caller, word).await),
            ];
            for (how, found) in got {
                assert_eq!(
                    found,
                    want,
                    "{how}: {caller:?} {} find {word:?}",
                    if want { "should" } else { "should not" }
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn agent_platform_end_to_end() {
    let data = tempfile::tempdir().unwrap();
    let docs = tempfile::tempdir().unwrap();
    corpus(docs.path());
    // Postgres when QUARRY_TEST_DATABASE_URL is set, SQLite in the data folder otherwise.
    let db = common::fresh_database_url().await;
    let db = db.as_deref();
    let q = serve(data.path(), db).await;
    let admin = q
        .admin
        .clone()
        .expect("the first start prints an admin token");
    let http = reqwest::Client::new();

    // An agent platform gets a service token; Hana gets a token of her own.
    let service = cli(data.path(), db, &["token-create", "--tenant", "default"]).await;
    let hana_token = cli(
        data.path(),
        db,
        &[
            "token-create",
            "--tenant",
            "default",
            "--kind",
            "user",
            "--principal",
            HANA,
        ],
    )
    .await;

    // Sources: the shared folder, and a wiki that pushes its pages.
    let files: Value = http
        .post(format!("{}/v1/sources", q.base))
        .bearer_auth(&admin)
        .json(
            &json!({ "kind": "files", "name": "shared-drive", "config": { "path": docs.path() } }),
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let files_id = files["id"].as_str().unwrap();
    let r = http
        .post(format!("{}/v1/sources/{files_id}/sync", q.base))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);

    let wiki: Value = http
        .post(format!("{}/v1/sources", q.base))
        .bearer_auth(&admin)
        .json(&json!({ "kind": "push", "name": "wiki" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pushed: Value = http
        .post(format!("{}/v1/sources/{}/documents", q.base, wiki["id"].as_str().unwrap()))
        .bearer_auth(&admin)
        .json(&json!({
            "groups": [{ "group": "group:wiki:eng", "members": [IVAN] }],
            "upsert": [
                { "external_id": "runbook", "title": "Database runbook", "text": "Failover: promote the replica, then repoint the app.", "acl": ["group:wiki:eng"] },
                { "external_id": "welcome", "title": "Welcome", "text": "Welcome to Acme. The office opens at eight.", "acl": ["domain:acme.com"] }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pushed["indexed"], 2, "{pushed}");

    // Finance's members come from outside the folder.
    let r = http
        .put(format!("{}/v1/principals/{GINA}", q.base))
        .bearer_auth(&admin)
        .json(&json!({ "groups": ["group:files:finance"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // OpenComputer partitions, one per person.
    for caller in CALLERS.iter().flatten() {
        let partition = format!("ocmem_v1_{}", caller.replace(['@', '.'], "_"));
        let r = http
            .put(format!("{}/v1/partitions/{partition}", q.base))
            .bearer_auth(&admin)
            .json(&json!({ "email": caller }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    // Wait for the folder's sync to finish.
    let status = wait_for_sync(&http, &q.base, &admin, files_id, &Value::Null).await;
    assert_eq!(
        status["documents"], 5,
        "the folder's five documents: {status}"
    );

    let agent = Agent {
        q: &q,
        http: http.clone(),
        service: service.clone(),
    };
    let everyone = &CALLERS[..];
    let staff = [Some(GINA), Some(HANA), Some(IVAN)];

    // MCP handshake as a client does it.
    let init = agent
        .mcp(
            &service,
            None,
            "initialize",
            json!({ "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "e2e", "version": "1" } }),
        )
        .await;
    assert_eq!(init["result"]["serverInfo"]["name"], "quarry");
    let tools = agent.mcp(&service, None, "tools/list", json!({})).await;
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["search", "fetch", "list_sources"]);

    // Who finds what, three ways.
    agent.expect("luggage", everyone).await; // PDF
    agent.expect("laptops", everyone).await; // Word
    agent.expect("hotel", everyone).await; // Markdown
    agent.expect("forecast", &[Some(GINA)]).await;
    agent.expect("calibration", &[Some(HANA)]).await;
    agent.expect("failover", &[Some(IVAN)]).await;
    agent.expect("eight", &staff).await;

    // A person's own token acts for them, whatever header comes with it.
    let hits = agent
        .mcp_search(&hana_token, Some(GINA), "calibration")
        .await;
    assert!(holds(&hits[0]["snippet"], "calibration"));
    let hits = agent.mcp_search(&hana_token, Some(GINA), "forecast").await;
    assert!(
        hits.as_array()
            .unwrap()
            .iter()
            .all(|h| !holds(&h["snippet"], "forecast"))
    );

    // Fetch: the full text for someone allowed; nothing for anyone else.
    let hits = agent.mcp_search(&service, Some(GINA), "forecast").await;
    let id = hits[0]["document_id"].as_str().unwrap().to_string();
    let fetched = agent
        .mcp(
            &service,
            Some(GINA),
            "tools/call",
            json!({ "name": "fetch", "arguments": { "id": id } }),
        )
        .await;
    assert!(holds(
        &fetched["result"]["content"][0]["text"],
        "4.2 million"
    ));
    let denied = agent
        .mcp(
            &service,
            Some(IVAN),
            "tools/call",
            json!({ "name": "fetch", "arguments": { "id": id } }),
        )
        .await;
    assert_eq!(denied["result"]["isError"], true);
    let r = http
        .get(format!("{}/v1/documents/{id}", q.base))
        .bearer_auth(&service)
        .header("x-quarry-principal", IVAN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);

    // No token, no answers.
    let r = http
        .post(format!("{}/mcp", q.base))
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // A permission change in the folder reaches search on the next sync.
    std::fs::write(
        docs.path().join("finance/.quarry-acl"),
        format!("user:{IVAN}\n"),
    )
    .unwrap();
    let before = source_status(&http, &q.base, &admin, files_id).await;
    let r = http
        .post(format!("{}/v1/sources/{files_id}/sync", q.base))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    wait_for_sync(&http, &q.base, &admin, files_id, &before["last_sync_at"]).await;

    // Restart on the same data: tokens, documents and permissions survive.
    drop(agent);
    let mut old = q;
    old.child.kill().await.unwrap();
    let q = serve(data.path(), db).await;
    assert!(q.admin.is_none(), "no new admin token on a restart");
    let agent = Agent {
        q: &q,
        http,
        service,
    };
    agent.expect("forecast", &[Some(IVAN)]).await;
    agent.expect("luggage", everyone).await;
    agent.expect("calibration", &[Some(HANA)]).await;
}
