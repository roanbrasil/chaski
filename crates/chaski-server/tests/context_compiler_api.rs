//! End-to-end HTTP test for Context Engineering Compiler & Token-Budgeted Context Packs
//! (`POST /admin/v1/context/compile`, Issue #84).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn context_compiler_projects_fields_combines_memory_and_enforces_token_budget_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // 1. Seed semantic memory + saga + noisy stream events
    client
        .post(format!("{base}/admin/v1/memory"))
        .json(&json!({
            "agent_id": "support-agent",
            "content": "VIP customers get automatic refunds for duplicate charges under $500",
            "tags": ["policy"]
        }))
        .send()
        .await
        .unwrap();

    client
        .post(format!("{base}/admin/v1/sagas"))
        .json(&json!({
            "id": "saga-ctx-1",
            "name": "refund_saga",
            "steps": [{ "name": "lookup", "action": "billing.lookup" }]
        }))
        .send()
        .await
        .unwrap();

    client
        .post(format!("{base}/admin/v1/streams"))
        .json(&json!({ "namespace": "default", "name": "cases.ctx", "schemaless": true }))
        .send()
        .await
        .unwrap();

    for i in 1..=5 {
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/cases.ctx/events"
            ))
            .json(&json!({
                "id": format!("ev-{i}"),
                "type": "case.updated",
                "correlation_id": "case-77",
                "payload": {
                    "summary": format!("Customer message #{i}"),
                    "amount": 100 * i,
                    "noisy_raw_blob": "X".repeat(200)
                }
            }))
            .send()
            .await
            .unwrap();
    }

    // 2. Compile generous Context Pack with field projection stripping `noisy_raw_blob`
    let pack: Value = client
        .post(format!("{base}/admin/v1/context/compile"))
        .json(&json!({
            "namespace": "default",
            "agent_id": "support-agent",
            "saga_id": "saga-ctx-1",
            "correlation_id": "case-77",
            "streams": ["cases.ctx"],
            "project_fields": ["summary", "amount"],
            "memory_query": "duplicate charge refund policy",
            "max_tokens": 2048
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert!(pack["used_tokens"].as_u64().unwrap() <= 2048);
    assert_eq!(pack["saga"]["id"], "saga-ctx-1");
    assert_eq!(pack["memories"].as_array().unwrap().len(), 1);
    assert_eq!(pack["events"].as_array().unwrap().len(), 5);
    assert!(pack["events"][0]["payload"].get("noisy_raw_blob").is_none());
    assert!(pack["events"][0]["payload"].get("summary").is_some());

    // 3. Tight token budget enforces hard cap and drops excess events
    let tight: Value = client
        .post(format!("{base}/admin/v1/context/compile"))
        .json(&json!({
            "namespace": "default",
            "correlation_id": "case-77",
            "streams": ["cases.ctx"],
            "max_tokens": 120
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(tight["used_tokens"].as_u64().unwrap() <= 120);
    assert!(tight["dropped_events"].as_u64().unwrap() > 0);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
