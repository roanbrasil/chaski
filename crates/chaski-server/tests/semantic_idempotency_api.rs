#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn semantic_idempotency_api_enforces_auth_and_corroborates_cross_schema_events() {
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
            "subject": "agent:dedup-guard",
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
        .get(format!("{base}/v1/events/idempotency/stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. First event from supplier-a: HotelClosed
    let r1: Value = client
        .post(format!("{base}/v1/events/idempotency/evaluate"))
        .bearer_auth(&token)
        .json(&json!({
            "event_id": "A123",
            "namespace": "default",
            "source": "supplier-a",
            "event_type": "HotelClosed",
            "entity_id": "hotel:456",
            "canonical_effect": "permanently_closed",
            "intent_embedding": [1.0, 0.0, 0.0],
            "occurred_at_secs": 1_700_000_000,
            "decision_payload": { "action": "delist_poi" },
            "estimated_tokens_saved": 1200
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["outcome"], "processed_new");
    assert_eq!(r1["canonical_event_id"], "A123");

    // 3. Cross-schema event from supplier-b: PropertyStatusChanged -> IndependentCorroboration
    let r2: Value = client
        .post(format!("{base}/v1/events/idempotency/evaluate"))
        .bearer_auth(&token)
        .json(&json!({
            "event_id": "B789",
            "namespace": "default",
            "source": "supplier-b",
            "event_type": "PropertyStatusChanged",
            "entity_id": "hotel:456",
            "intent_embedding": [0.98, 0.10, 0.0],
            "occurred_at_secs": 1_700_000_250,
            "estimated_tokens_saved": 1200
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["outcome"], "independent_corroboration");
    assert_eq!(r2["canonical_event_id"], "A123");
    assert_eq!(r2["reused_decision"]["action"], "delist_poi");
    assert_eq!(r2["corroboration_count"], 1);

    // 4. Verify stats & preserved corroborating evidence record.
    let stats: Value = client
        .get(format!("{base}/v1/events/idempotency/stats"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_evaluated"], 2);
    assert_eq!(stats["processed_new"], 1);
    assert_eq!(stats["independent_corroborations"], 1);
    assert_eq!(stats["tokens_saved"], 1200);

    let records: Value = client
        .get(format!(
            "{base}/v1/events/idempotency/records?namespace=default"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(records.as_array().unwrap().len(), 1);
    assert_eq!(records[0]["corroborating_events"][0]["event_id"], "B789");

    let _ = tx.send(());
}
