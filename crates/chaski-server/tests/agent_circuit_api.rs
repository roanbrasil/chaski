//! E2E tests for Agent-Level Health Circuit Breakers & Auto-Quarantine (`#117`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn agent_circuit_breaker_quarantines_failing_agent_and_recovers() {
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

    // Register two agents offering `invoice.audit`.
    for aid in ["agent-a", "agent-b"] {
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/agents"))
                .json(&serde_json::json!({
                    "agent_id": aid,
                    "namespace": "default",
                    "name": aid,
                    "capabilities": [{ "name": "invoice.audit", "description": "Audit invoices" }],
                    "max_concurrency": 10
                }))
                .send()
                .await
                .unwrap()
                .status(),
            201
        );
    }

    // 1. Trip agent-a's circuit open after 2 failures (threshold = 2, cooldown = 60s).
    let f1: serde_json::Value = client
        .post(format!(
            "{base}/admin/v1/agents/default/agent-a/health/failure"
        ))
        .json(&serde_json::json!({ "threshold": 2, "cooldown_ms": 60000 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f1["state"], "closed");
    assert_eq!(f1["consecutive_failures"], 1);

    let f2: serde_json::Value = client
        .post(format!(
            "{base}/admin/v1/agents/default/agent-a/health/failure"
        ))
        .json(&serde_json::json!({ "threshold": 2, "cooldown_ms": 60000 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f2["state"], "open");
    assert_eq!(f2["consecutive_failures"], 2);

    // 2. Routing must skip quarantined agent-a and always pick agent-b!
    for _ in 0..3 {
        let chosen: serde_json::Value = client
            .post(format!("{base}/admin/v1/agents/route"))
            .json(&serde_json::json!({
                "namespace": "default",
                "capability": "invoice.audit",
                "strategy": "round_robin"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(chosen["agent_id"], "agent-b");
    }

    // 3. Record success (or reset) closes agent-a's circuit and restores eligibility.
    let ok_snap: serde_json::Value = client
        .post(format!(
            "{base}/admin/v1/agents/default/agent-a/health/success"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ok_snap["state"], "closed");
    assert_eq!(ok_snap["consecutive_failures"], 0);

    // With least_loaded, agent-a has 0 in_flight while agent-b has 3 -> agent-a is chosen!
    let chosen_after: serde_json::Value = client
        .post(format!("{base}/admin/v1/agents/route"))
        .json(&serde_json::json!({
            "namespace": "default",
            "capability": "invoice.audit",
            "strategy": "least_loaded"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(chosen_after["agent_id"], "agent-a");

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
