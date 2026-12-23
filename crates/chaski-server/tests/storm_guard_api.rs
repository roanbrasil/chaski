#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn storm_guard_api_enforces_auth_and_quarantines_multi_agent_event_cycle() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let agent_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:storm-watcher",
            "kind": "agent",
            "namespaces": ["default"],
            "roles": ["producer", "consumer"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = agent_key["token"].as_str().unwrap().to_owned();
    let admin_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({ "subject": "human:operator", "kind": "human",
                       "namespaces": ["*"], "roles": ["admin"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Contracts, counters and logs cover all namespaces, so agents cannot reach them.
    let admin = admin_key["token"].as_str().unwrap().to_owned();
    running
        .security
        .set_enforce_mode(true, "test")
        .await
        .unwrap();

    // 1. Fail-closed: unauthenticated request must return 401.
    let unauth = client
        .get(format!("{base}/v1/events/storm/stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. agent-a -> orders.updated (Allowed, 200 OK)
    let r1 = client
        .post(format!("{base}/v1/events/storm/check"))
        .bearer_auth(&token)
        .json(&json!({
            "namespace": "default",
            "correlation_id": "corr-99",
            "event_id": "e1",
            "agent_id": "agent-a",
            "topic": "orders.updated",
            "hop_depth": 1,
            "estimated_downstream_tokens": 1500
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    // 3. agent-b -> inventory.checked (Allowed, 200 OK)
    let r2 = client
        .post(format!("{base}/v1/events/storm/check"))
        .bearer_auth(&token)
        .json(&json!({
            "namespace": "default",
            "correlation_id": "corr-99",
            "event_id": "e2",
            "agent_id": "agent-b",
            "topic": "inventory.checked",
            "hop_depth": 2,
            "estimated_downstream_tokens": 1500
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);

    // 4. agent-a loops back to orders.updated -> Quarantined (409 Conflict) with full cycle_path!
    let r3 = client
        .post(format!("{base}/v1/events/storm/check"))
        .bearer_auth(&token)
        .json(&json!({
            "namespace": "default",
            "correlation_id": "corr-99",
            "event_id": "e3",
            "agent_id": "agent-a",
            "topic": "orders.updated",
            "hop_depth": 3,
            "estimated_downstream_tokens": 4000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::CONFLICT);
    let body: Value = r3.json().await.unwrap();
    assert_eq!(body["verdict"], "quarantined");
    assert_eq!(body["violation"], "agent_topic_cycle");
    assert_eq!(
        body["cycle_path"],
        json!([
            "agent-a@orders.updated",
            "agent-b@inventory.checked",
            "agent-a@orders.updated"
        ])
    );

    // 5. Verify stats reflect quarantined loop and saved tokens.
    let stats: Value = client
        .get(format!("{base}/v1/events/storm/stats"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_checked"], 3);
    assert_eq!(stats["allowed"], 2);
    assert_eq!(stats["quarantined"], 1);
    assert_eq!(stats["tokens_saved"], 4000);

    let _ = tx.send(());
}
