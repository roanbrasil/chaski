//! End-to-end HTTP test for Scatter-Gather / Fan-In Barrier Coordinator
//! (`/admin/v1/gathers`, Issue #83).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn scatter_gather_http_barrier_consolidates_parallel_agents_e2e() {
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

    // 1. Register a 2-agent Fan-In barrier
    let created: Value = client
        .post(format!("{base}/admin/v1/gathers"))
        .json(&json!({
            "id": "gather-e2e-1",
            "correlation_id": "deal-77",
            "target_stream": "deals.synthesized",
            "expected_sources": ["pricing-agent", "compliance-agent"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["status"], "waiting");

    // 2. Both agents contribute independently
    client
        .post(format!("{base}/admin/v1/gathers/gather-e2e-1/contribute"))
        .json(&json!({ "source": "pricing-agent", "payload": { "discount": 0.15 } }))
        .send()
        .await
        .unwrap();

    let final_state: Value = client
        .post(format!("{base}/admin/v1/gathers/gather-e2e-1/contribute"))
        .json(&json!({ "source": "compliance-agent", "payload": { "approved": true } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(final_state["status"], "completed");
    assert_eq!(final_state["emitted_sequence"], 1);

    // 3. Verify consolidated `gather.completed` event landed on `deals.synthesized`
    let events = srv
        .broker
        .read_events("default", "deals.synthesized", 1, 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    let body: Value = serde_json::from_slice(&events[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(body["results"]["pricing-agent"]["discount"], 0.15);
    assert_eq!(body["results"]["compliance-agent"]["approved"], true);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
