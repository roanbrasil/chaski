//! End-to-end HTTP test for Agent Long-Term Vector Memory Store (`/admin/v1/memory/*`)
//! and `_sys.memory` audit stream (Issue #58).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_agents::MEMORY_AUDIT_STREAM;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn agent_vector_memory_http_upsert_search_delete_and_audit_e2e() {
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

    // 1. Upsert two memories
    let m1: Value = client
        .post(format!("{base}/admin/v1/memory"))
        .json(&json!({
            "id": "mem-1",
            "agent_id": "triage-bot",
            "session_id": "s-42",
            "content": "Customer Acme Corp prefers refunds issued via Stripe credit",
            "tags": ["acme", "billing"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(m1["id"], "mem-1");

    client
        .post(format!("{base}/admin/v1/memory"))
        .json(&json!({
            "id": "mem-2",
            "agent_id": "triage-bot",
            "session_id": "s-42",
            "content": "Database connection pool max size is 64 in us-east-1",
            "tags": ["infra"]
        }))
        .send()
        .await
        .unwrap();

    // 2. Semantic recall
    let search: Value = client
        .post(format!("{base}/admin/v1/memory/search"))
        .json(&json!({
            "agent_id": "triage-bot",
            "query": "How does Acme Corp want refunds processed?",
            "top_k": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(search["hits"][0]["entry"]["id"], "mem-1");

    // 3. Get & delete
    let fetched: Value = client
        .get(format!("{base}/admin/v1/memory/mem-1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["agent_id"], "triage-bot");

    let deleted: Value = client
        .delete(format!("{base}/admin/v1/memory/mem-1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deleted["deleted"], true);

    // 4. `_sys.memory` audit stream recorded 2 upserts + 1 delete
    let audits = srv
        .broker
        .read_events("default", MEMORY_AUDIT_STREAM, 1, 10)
        .await
        .unwrap();
    assert_eq!(audits.len(), 3);

    let _ = tx.send(());
    let _ = srv.handle.await;
}

#[tokio::test]
async fn agent_memory_survives_a_restart() {
    let dir = tempdir().unwrap();
    for start in 0..3 {
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let stop = async move { rx.await.unwrap_or(()) };
        let srv = spawn_server(cfg, stop).await.unwrap();
        let url = format!("http://{}/admin/v1/memory", srv.http_addr);
        let http = reqwest::Client::new();
        let entry = format!("{url}/m1");
        if start == 0 {
            let body = json!({ "id": "m1", "agent_id": "bot", "content": "Acme pays by card" });
            let saved = http.post(&url).json(&body).send().await.unwrap();
            assert_eq!(saved.status(), 201);
        } else if start == 1 {
            let query = json!({ "agent_id": "bot", "query": "How does Acme pay?" });
            let found = http.post(format!("{url}/search")).json(&query).send();
            let found: Value = found.await.unwrap().json().await.unwrap();
            assert_eq!(found["hits"][0]["entry"]["id"], "m1");
            assert_eq!(http.delete(&entry).send().await.unwrap().status(), 200);
        } else {
            assert_eq!(http.get(&entry).send().await.unwrap().status(), 404);
        }
        let _ = tx.send(());
        srv.handle.await.unwrap().unwrap();
    }
}
