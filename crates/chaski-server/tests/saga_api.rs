//! End-to-end HTTP test for Event-Sourced Saga Orchestrator (`/admin/v1/sagas/*`, Issue #72).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn saga_orchestrator_http_happy_path_and_compensation_e2e() {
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

    // 1. Start a 2-step saga
    let started: Value = client
        .post(format!("{base}/admin/v1/sagas"))
        .json(&json!({
            "id": "saga-http-1",
            "name": "order_fulfillment",
            "steps": [
                { "name": "reserve_stock", "action": "inv.reserve", "compensation": "inv.release" },
                { "name": "charge_card", "action": "pay.charge", "compensation": "pay.refund" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(started["status"], "running");

    // 2. Complete step 1, fail step 2 -> enters compensating with `reserve_stock` pending
    client
        .post(format!(
            "{base}/admin/v1/sagas/saga-http-1/step/reserve_stock/complete"
        ))
        .json(&json!({ "output": { "hold_id": "h-1" } }))
        .send()
        .await
        .unwrap();

    let failed: Value = client
        .post(format!(
            "{base}/admin/v1/sagas/saga-http-1/step/charge_card/fail"
        ))
        .json(&json!({ "reason": "insufficient funds" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(failed["status"], "compensating");
    assert_eq!(failed["pending_compensations"], json!(["reserve_stock"]));

    // 3. Complete compensation -> compensated
    let done: Value = client
        .post(format!(
            "{base}/admin/v1/sagas/saga-http-1/compensate/reserve_stock/complete"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(done["status"], "compensated");

    // 4. List & get
    let listed: Value = client
        .get(format!("{base}/admin/v1/sagas"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["sagas"].as_array().unwrap().len(), 1);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
