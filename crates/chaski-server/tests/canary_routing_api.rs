//! E2E tests for Weighted Canary / A/B Traffic Splitting by Agent Version (`#130`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn canary_policy_splits_capability_traffic_80_20_by_version() {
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

    // Register v1.0.0 (stable) and v2.0.0-canary agents with high concurrency.
    for (aid, ver) in [("triage-v1", "1.0.0"), ("triage-v2", "2.0.0-canary")] {
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/agents"))
                .json(&serde_json::json!({
                    "agent_id": aid,
                    "namespace": "default",
                    "version": ver,
                    "capabilities": [{ "name": "support.triage" }],
                    "max_concurrency": 100
                }))
                .send()
                .await
                .unwrap()
                .status(),
            201
        );
    }

    // Configure 80/20 canary policy (reduces via GCD to 4:1 smooth interleaving).
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/agents/canary"))
            .json(&serde_json::json!({
                "namespace": "default",
                "capability": "support.triage",
                "version_weights": { "1.0.0": 80, "2.0.0-canary": 20 }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    let mut v1_hits = 0usize;
    let mut v2_hits = 0usize;
    for _ in 0..10 {
        let chosen: serde_json::Value = client
            .post(format!("{base}/admin/v1/agents/route"))
            .json(&serde_json::json!({
                "namespace": "default",
                "capability": "support.triage"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        match chosen["agent_id"].as_str().unwrap() {
            "triage-v1" => v1_hits += 1,
            "triage-v2" => v2_hits += 1,
            other => panic!("unexpected agent {other}"),
        }
    }
    assert_eq!(v1_hits, 8);
    assert_eq!(v2_hits, 2);

    // Delete canary policy cleanly.
    assert_eq!(
        client
            .delete(format!(
                "{base}/admin/v1/agents/canary/default/support.triage"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
