//! E2E tests for Schema-Guided Self-Correction / Reflection Loop (`#85`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn reflection_routes_invalid_payloads_to_repair_stream_and_then_dlq() {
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

    // 1. Create schema-enforced stream (`schemaless: false`).
    let res = client
        .post(format!("{base}/admin/v1/streams"))
        .json(&serde_json::json!({
            "namespace": "default",
            "name": "orders-strict",
            "partitions": 1,
            "schemaless": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 201);

    // 2. Register JSON Schema for `orders-strict-value`.
    let schema_str = serde_json::json!({
        "type": "object",
        "required": ["order_id", "amount"],
        "properties": {
            "order_id": { "type": "string" },
            "amount": { "type": "number" }
        }
    })
    .to_string();
    let res = client
        .post(format!("{base}/subjects/orders-strict-value/versions"))
        .json(&serde_json::json!({
            "schemaType": "JSON",
            "schema": schema_str
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    // 3. Register reflection policy with max_repair_attempts = 2.
    let res = client
        .post(format!("{base}/admin/v1/reflection/policies"))
        .json(&serde_json::json!({
            "namespace": "default",
            "source_stream": "orders-strict",
            "repair_stream": "orders-repair",
            "max_repair_attempts": 2,
            "dlq_stream": "orders-dlq"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 201);

    let policies: serde_json::Value = client
        .get(format!("{base}/admin/v1/reflection/policies"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(policies["policies"].as_array().unwrap().len(), 1);

    // 4. Publish malformed agent output (missing `amount`) -> 422 + routed to `orders-repair` (attempt 1).
    let res = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders-strict/events"
        ))
        .json(&serde_json::json!({
            "id": "evt-bad-1",
            "source": "agent://billing",
            "type": "order.created",
            "correlation_id": "corr-1",
            "payload": { "order_id": "ORD-1" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 422);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["reflection"]["routed_to"], "orders-repair");
    assert_eq!(body["reflection"]["attempt"], 1);
    assert_eq!(body["reflection"]["exhausted"], false);

    // Verify repair stream received structured `chaski.schema.repair_requested`.
    let repair_evts: serde_json::Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/orders-repair/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = repair_evts["events"].as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["type"], "chaski.schema.repair_requested");
    assert_eq!(arr[0]["headers"]["x-chaski-repair-attempt"], "1");
    assert_eq!(arr[0]["payload"]["attempt"], 1);
    assert_eq!(arr[0]["payload"]["rejected_payload"]["order_id"], "ORD-1");
    assert!(arr[0]["payload"]["expected_schema"]["required"].is_array());
    assert_ne!(arr[0]["payload"]["validation_error"].as_str().unwrap(), "");

    // 5. Retry attempt 2 (still invalid, passing x-chaski-repair-attempt: 1) -> attempt 2, still in repair stream.
    let res = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders-strict/events"
        ))
        .header("x-chaski-repair-attempt", "1")
        .json(&serde_json::json!({
            "id": "evt-bad-2",
            "source": "agent://billing",
            "type": "order.created",
            "payload": { "order_id": "ORD-1", "amount": "not-a-number" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 422);
    let body2: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body2["reflection"]["routed_to"], "orders-repair");
    assert_eq!(body2["reflection"]["attempt"], 2);
    assert_eq!(body2["reflection"]["exhausted"], false);

    // 6. Attempt after max_repair_attempts (x-chaski-repair-attempt: 2) -> exhausted, parked in DLQ.
    let res = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders-strict/events"
        ))
        .json(&serde_json::json!({
            "id": "evt-bad-3",
            "source": "agent://billing",
            "type": "order.created",
            "headers": { "x-chaski-repair-attempt": "2" },
            "payload": { "order_id": "ORD-1", "amount": "still-bad" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 422);
    let body3: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body3["reflection"]["routed_to"], "orders-dlq");
    assert_eq!(body3["reflection"]["exhausted"], true);

    let dlq_evts: serde_json::Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/orders-dlq/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dlq_arr = dlq_evts["events"].as_array().unwrap();
    assert_eq!(dlq_arr.len(), 1);
    assert_eq!(dlq_arr[0]["type"], "chaski.schema.repair_exhausted");
    assert_eq!(dlq_arr[0]["payload"]["exhausted"], true);

    // 7. Self-corrected payload succeeds with 202 Accepted!
    let res = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders-strict/events"
        ))
        .json(&serde_json::json!({
            "id": "evt-good-1",
            "source": "agent://billing",
            "type": "order.created",
            "payload": { "order_id": "ORD-1", "amount": 99.5 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 202);

    // 8. Delete policy cleanly.
    let del = client
        .delete(format!(
            "{base}/admin/v1/reflection/policies/default/orders-strict"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 200);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
