//! E2E tests for Two-Phase Budget Reservation & Settlement (`#97`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn budget_guard_prevents_fanout_overrun_and_settles_actual_spend() {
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

    // 1. Create budget with max_usd = 1.00, max_tokens = 1000
    let res = client
        .post(format!("{base}/admin/v1/budgets"))
        .json(&serde_json::json!({
            "budget_id": "tenant-acme",
            "namespace": "default",
            "max_usd": 1.0,
            "max_tokens": 1000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 201);

    // 2. Reserve 0.60 USD / 600 tokens -> 201 Created
    let res1 = client
        .post(format!("{base}/admin/v1/budgets/tenant-acme/reserve"))
        .json(&serde_json::json!({
            "reservation_id": "call-1",
            "estimated_usd": 0.60,
            "estimated_tokens": 600,
            "ttl_ms": 30000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res1.status(), 201);

    // 3. Parallel fan-out call trying to reserve another 0.60 USD -> 402 Payment Required!
    let res2 = client
        .post(format!("{base}/admin/v1/budgets/tenant-acme/reserve"))
        .json(&serde_json::json!({
            "reservation_id": "call-2",
            "estimated_usd": 0.60,
            "estimated_tokens": 600
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res2.status(), 402);

    // 4. Settle call-1 with actual spend of 0.25 USD / 250 tokens -> frees 0.35 USD headroom
    let settle: serde_json::Value = client
        .post(format!("{base}/admin/v1/budgets/tenant-acme/settle"))
        .json(&serde_json::json!({
            "reservation_id": "call-1",
            "actual_usd": 0.25,
            "actual_tokens": 250
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(settle["spent_tokens"], 250);
    assert_eq!(settle["active_reservations"], 0);
    assert_eq!(settle["available_tokens"], 750);

    // 5. Now call-2 (0.60 USD / 600 tokens) succeeds!
    let res2_retry = client
        .post(format!("{base}/admin/v1/budgets/tenant-acme/reserve"))
        .json(&serde_json::json!({
            "reservation_id": "call-2",
            "estimated_usd": 0.60,
            "estimated_tokens": 600
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res2_retry.status(), 201);

    // 6. Release call-2 (e.g., upstream provider error) -> restores full 750 available tokens
    let rel: serde_json::Value = client
        .post(format!("{base}/admin/v1/budgets/tenant-acme/release"))
        .json(&serde_json::json!({ "reservation_id": "call-2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rel["active_reservations"], 0);
    assert_eq!(rel["available_tokens"], 750);

    // 7. Verify `_sys.budgets` audit trail captured reserved, exceeded, settled, released
    let audit: serde_json::Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/_sys.budgets/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let types: Vec<&str> = audit["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["type"].as_str().unwrap())
        .collect();
    assert!(types.contains(&"chaski.budget.reserved"));
    assert!(types.contains(&"chaski.budget.exceeded"));
    assert!(types.contains(&"chaski.budget.settled"));
    assert!(types.contains(&"chaski.budget.released"));

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn limits_and_spend_survive_a_restart() {
    let dir = tempdir().unwrap();
    let http = reqwest::Client::new();
    for start in 0..2 {
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let stop = async move { rx.await.unwrap_or(()) };
        let srv = spawn_server(cfg, stop).await.unwrap();
        let url = format!("http://{}/admin/v1/budgets", srv.http_addr);
        let post = |path: &str, body: serde_json::Value| {
            http.post(format!("{url}{path}")).json(&body).send()
        };
        let call = serde_json::json!({ "reservation_id": "r", "estimated_tokens": 60 });
        if start == 0 {
            let budget = serde_json::json!({ "budget_id": "b", "max_tokens": 100 });
            assert_eq!(post("", budget).await.unwrap().status(), 201);
            assert_eq!(post("/b/reserve", call).await.unwrap().status(), 201);
            let used = serde_json::json!({ "reservation_id": "r", "actual_tokens": 50 });
            assert_eq!(post("/b/settle", used).await.unwrap().status(), 200);
        } else {
            assert_eq!(post("/b/reserve", call).await.unwrap().status(), 402);
        }
        let _ = tx.send(());
        srv.handle.await.unwrap().unwrap();
    }
}
