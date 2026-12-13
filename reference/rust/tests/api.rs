mod common;

use quarry::model::TokenKind;
use serde_json::{Value, json};

async fn seed(s: &common::TestServer) -> String {
    let resp = s
        .http
        .post(format!("{}/v1/sources", s.base))
        .bearer_auth(&s.admin)
        .json(&json!({ "kind": "push", "name": "wiki" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);
    let source: Value = resp.json().await.unwrap();
    let id = source["id"].as_str().unwrap().to_string();
    let resp = s
        .http
        .post(format!("{}/v1/sources/{id}/documents", s.base))
        .bearer_auth(&s.admin)
        .json(&json!({ "upsert": [
            { "external_id": "onboarding", "title": "Onboarding checklist", "text": "Laptop setup, payroll forms and the onboarding buddy program.", "url": "https://wiki.example/onboarding", "acl": ["public"] },
            { "external_id": "layoffs", "title": "Restructuring plan", "text": "Draft restructuring plan for the payroll team. Do not share.", "acl": ["user:cfo@acme.com", "group:wiki:execs"] }
        ]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let stats: Value = resp.json().await.unwrap();
    assert_eq!(stats["indexed"], 2);
    id
}

async fn search(
    s: &common::TestServer,
    token: &str,
    as_email: Option<&str>,
    query: &str,
) -> Vec<String> {
    let mut req = s
        .http
        .post(format!("{}/v1/search", s.base))
        .bearer_auth(token)
        .json(&json!({ "query": query }));
    if let Some(e) = as_email {
        req = req.header("x-quarry-principal", e);
    }
    let body: Value = req.send().await.unwrap().json().await.unwrap();
    body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["title"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn http_api_enforces_tokens_and_permissions() {
    let s = common::start().await;
    seed(&s).await;

    // No token, a bad token, and a non-admin creating a source.
    let r = s
        .http
        .post(format!("{}/v1/search", s.base))
        .json(&json!({ "query": "payroll" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = s
        .http
        .post(format!("{}/v1/search", s.base))
        .bearer_auth("qry_nope")
        .json(&json!({ "query": "x" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = s
        .http
        .post(format!("{}/v1/sources", s.base))
        .bearer_auth(&s.service)
        .json(&json!({ "kind": "push", "name": "x" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let r = s
        .http
        .post(format!("{}/v1/sources", s.base))
        .bearer_auth(&s.admin)
        .json(&json!({ "kind": "nope", "name": "x" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // A service token sees workspace-wide documents unless it names a person.
    assert_eq!(
        search(&s, &s.service, None, "payroll").await,
        vec!["Onboarding checklist"]
    );
    let cfo = search(&s, &s.service, Some("cfo@acme.com"), "payroll").await;
    assert_eq!(cfo.len(), 2);
    assert_eq!(
        search(&s, &s.service, Some("dev@acme.com"), "restructuring").await,
        Vec::<String>::new()
    );

    // A group given by hand.
    let r = s
        .http
        .put(format!("{}/v1/principals/ann@acme.com", s.base))
        .bearer_auth(&s.admin)
        .json(&json!({ "groups": ["group:wiki:execs"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        search(&s, &s.service, Some("ann@acme.com"), "restructuring").await,
        vec!["Restructuring plan"]
    );

    // A user token is bound to its person; the header cannot change that.
    let dev = s
        .engine
        .store
        .create_token(&s.tenant, TokenKind::User, Some("dev@acme.com"), None)
        .await
        .unwrap();
    assert_eq!(
        search(&s, &dev, Some("cfo@acme.com"), "restructuring").await,
        Vec::<String>::new()
    );

    // Fetch: not permitted reads as not found.
    let hit: Value = s
        .http
        .post(format!("{}/v1/search", s.base))
        .bearer_auth(&s.service)
        .header("x-quarry-principal", "cfo@acme.com")
        .json(&json!({ "query": "restructuring" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let doc_id = hit["results"][0]["document_id"].as_str().unwrap();
    let r = s
        .http
        .get(format!("{}/v1/documents/{doc_id}", s.base))
        .bearer_auth(&dev)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    let r = s
        .http
        .get(format!("{}/v1/documents/{doc_id}", s.base))
        .bearer_auth(&s.service)
        .header("x-quarry-principal", "cfo@acme.com")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let doc: Value = r.json().await.unwrap();
    assert!(doc["text"].as_str().unwrap().contains("Do not share"));

    // Deleting through the push API.
    let sources: Value = s
        .http
        .get(format!("{}/v1/sources", s.base))
        .bearer_auth(&s.service)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        sources["sources"][0].get("config").is_none(),
        "config is for admins only"
    );
    let id = sources["sources"][0]["id"].as_str().unwrap();
    let r: Value = s
        .http
        .post(format!("{}/v1/sources/{id}/documents", s.base))
        .bearer_auth(&s.admin)
        .json(&json!({ "delete": ["layoffs"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["deleted"], 1);
    assert_eq!(
        search(&s, &s.service, Some("cfo@acme.com"), "restructuring").await,
        Vec::<String>::new()
    );
}

async fn rpc(s: &common::TestServer, as_email: Option<&str>, body: Value) -> reqwest::Response {
    let mut req = s
        .http
        .post(format!("{}/mcp", s.base))
        .bearer_auth(&s.service)
        .json(&body);
    if let Some(e) = as_email {
        req = req.header("x-quarry-principal", e);
    }
    req.send().await.unwrap()
}

#[tokio::test]
async fn mcp_lists_and_calls_tools() {
    let s = common::start().await;
    seed(&s).await;

    let init: Value = rpc(&s, None, json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "t", "version": "1" } } }))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "quarry");

    let r = rpc(
        &s,
        None,
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    assert_eq!(r.status(), 202);

    let list: Value = rpc(
        &s,
        None,
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await
    .json()
    .await
    .unwrap();
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["search", "fetch", "list_sources"]);

    let call: Value = rpc(&s, Some("cfo@acme.com"), json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": { "name": "search", "arguments": { "query": "restructuring" } } }))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(call["result"]["isError"], false);
    assert!(
        call["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Restructuring plan")
    );
    let doc_id = call["result"]["structuredContent"]["results"][0]["document_id"]
        .as_str()
        .unwrap()
        .to_string();

    let fetched: Value = rpc(&s, Some("cfo@acme.com"), json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": { "name": "fetch", "arguments": { "id": doc_id } } }))
        .await
        .json()
        .await
        .unwrap();
    assert!(
        fetched["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Do not share")
    );

    // The same fetch for someone else is a tool error, not a leak.
    let denied: Value = rpc(&s, None, json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": { "name": "fetch", "arguments": { "id": doc_id } } }))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(denied["result"]["isError"], true);

    let sources: Value = rpc(&s, None, json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": { "name": "list_sources", "arguments": {} } }))
        .await
        .json()
        .await
        .unwrap();
    assert!(
        sources["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("wiki (push): 2 documents")
    );

    let unknown: Value = rpc(
        &s,
        None,
        json!({ "jsonrpc": "2.0", "id": 7, "method": "nope" }),
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(unknown["error"]["code"], -32601);

    let r = s
        .http
        .get(format!("{}/mcp", s.base))
        .bearer_auth(&s.service)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 405);
}

async fn memory(s: &common::TestServer, body: Value) -> (u16, Value) {
    let r = s
        .http
        .post(format!("{}/oc/memory", s.base))
        .bearer_auth(&s.service)
        .json(&body)
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.json().await.unwrap())
}

fn in_ten_seconds() -> String {
    (chrono::Utc::now() + chrono::Duration::seconds(10)).to_rfc3339()
}

#[tokio::test]
async fn opencomputer_memory_recall_follows_partition_bindings() {
    let s = common::start().await;
    seed(&s).await;
    let recall = |text: &str| {
        json!({ "version": 1, "operation": "recall", "operationId": "mrq_1:knowledge", "partition": "ocmem_v1_abc",
                "access": "read", "deadlineAt": in_ten_seconds(), "input": { "text": text }, "maxBytes": 8192 })
    };

    // Unbound: workspace-wide documents only.
    let (status, body) = memory(&s, recall("payroll")).await;
    assert_eq!(status, 200);
    assert!(
        body["text"]
            .as_str()
            .unwrap()
            .contains("Onboarding checklist")
    );
    assert!(!body["text"].as_str().unwrap().contains("Restructuring"));
    assert_eq!(body["sources"].as_array().unwrap().len(), 1);

    // Bound to the CFO.
    let r = s
        .http
        .put(format!("{}/v1/partitions/ocmem_v1_abc", s.base))
        .bearer_auth(&s.admin)
        .json(&json!({ "email": "cfo@acme.com" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let (_, body) = memory(&s, recall("payroll")).await;
    assert!(
        body["text"]
            .as_str()
            .unwrap()
            .contains("Restructuring plan")
    );

    // Recall respects maxBytes.
    let mut small = recall("payroll");
    small["maxBytes"] = json!(40);
    let (_, body) = memory(&s, small).await;
    assert!(body["text"].as_str().unwrap().len() <= 40);

    // Empty input recalls nothing.
    let (_, body) = memory(&s, recall("")).await;
    assert_eq!(body, json!({ "text": "", "sources": [] }));

    // Tools.
    let (status, body) = memory(&s, json!({ "version": 1, "operation": "tool", "operationId": "t1", "partition": "ocmem_v1_abc", "access": "read",
        "deadlineAt": in_ten_seconds(), "tool": "search", "arguments": { "query": "restructuring" } })).await;
    assert_eq!(status, 200);
    assert_eq!(body["result"]["results"][0]["title"], "Restructuring plan");

    let (status, body) = memory(&s, json!({ "version": 1, "operation": "tool", "operationId": "t2", "partition": "ocmem_v1_abc", "access": "read",
        "deadlineAt": in_ten_seconds(), "tool": "remember", "arguments": {} })).await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["code"], "unknown_tool");

    // Expired deadlines and other versions are refused.
    let mut late = recall("payroll");
    late["deadlineAt"] = json!("2020-01-01T00:00:00Z");
    assert_eq!(
        memory(&s, late).await.1["error"]["code"],
        "deadline_exceeded"
    );
    let mut v2 = recall("payroll");
    v2["version"] = json!(2);
    assert_eq!(memory(&s, v2).await.0, 400);
}
