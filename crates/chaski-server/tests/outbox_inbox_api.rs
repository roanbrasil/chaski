//! E2E tests for Outbox Batch Flush & Consumer Inbox Deduplication (`#116`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn outbox_batch_flush_and_inbox_dedup_absorb_duplicates() {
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

    // Create stream
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({ "name": "orders.outbox" }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    // 1. Outbox batch flush: 2 new events -> published=2, deduplicated=0
    let batch = serde_json::json!({
        "events": [
            { "id": "out-1", "source": "svc://orders", "type": "order.created", "payload": { "order_id": "O-1" } },
            { "id": "out-2", "source": "svc://orders", "type": "order.created", "payload": { "order_id": "O-2" } }
        ]
    });
    let r1: serde_json::Value = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders.outbox/outbox/flush"
        ))
        .json(&batch)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["published"], 2);
    assert_eq!(r1["deduplicated"], 0);

    // 2. Relay crash & retry of the same outbox batch -> published=0, deduplicated=2!
    let r2: serde_json::Value = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders.outbox/outbox/flush"
        ))
        .json(&batch)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["published"], 0);
    assert_eq!(r2["deduplicated"], 2);

    // 3. Consumer inbox claim: first claim -> already_processed=false; second -> already_processed=true
    let c1: serde_json::Value = client
        .post(format!("{base}/admin/v1/inbox/billing-workers/claim"))
        .json(&serde_json::json!({
            "source": "svc://orders",
            "event_id": "out-1",
            "ttl_ms": 60000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c1["already_processed"], false);

    let c2: serde_json::Value = client
        .post(format!("{base}/admin/v1/inbox/billing-workers/claim"))
        .json(&serde_json::json!({
            "source": "svc://orders",
            "event_id": "out-1",
            "ttl_ms": 60000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c2["already_processed"], true);

    let stats: serde_json::Value = client
        .get(format!("{base}/admin/v1/inbox/billing-workers/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_claimed"], 1);
    assert_eq!(stats["duplicates_absorbed"], 1);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
