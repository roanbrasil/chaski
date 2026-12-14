//! End-to-end HTTP test for Event Coalescing, Debouncing & Windowed Micro-Batching
//! (`/admin/v1/windows`, Issue #82).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn coalescing_windows_http_api_filters_noise_and_emits_structured_batch_e2e() {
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

    client
        .post(format!("{base}/admin/v1/streams"))
        .json(&json!({ "namespace": "default", "name": "clicks.raw", "schemaless": true }))
        .send()
        .await
        .unwrap();

    // Create coalescing window: drop noise (action != "checkout"), batch 3 valid events per user
    let created: Value = client
        .post(format!("{base}/admin/v1/windows"))
        .json(&json!({
            "id": "checkout-funnel",
            "source_stream": "clicks.raw",
            "target_stream": "agent.checkout_batches",
            "output_event_type": "checkout.window.ready",
            "filters": [{ "path": "action", "op": "eq", "value": "checkout" }],
            "max_items": 3,
            "window_ms": 10000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["id"], "checkout-funnel");

    // Publish 3 noise events + 3 valid events for user-42
    for i in 1..=3 {
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/clicks.raw/events"
            ))
            .json(&json!({
                "id": format!("noise-{i}"),
                "type": "ui.click",
                "partition_key": "user-42",
                "payload": { "action": "hover", "seq": i }
            }))
            .send()
            .await
            .unwrap();
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/clicks.raw/events"
            ))
            .json(&json!({
                "id": format!("valid-{i}"),
                "type": "ui.click",
                "partition_key": "user-42",
                "payload": { "action": "checkout", "item": i }
            }))
            .send()
            .await
            .unwrap();
    }

    // Target stream received ONE structured coalesced batch `{ count: 3, dropped_noise: 3, items: [...] }`!
    let batches = srv
        .broker
        .read_events("default", "agent.checkout_batches", 1, 10)
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let payload: Value =
        serde_json::from_slice(&batches[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(payload["count"], 3);
    assert_eq!(payload["dropped_noise"], 3);
    assert_eq!(payload["items"].as_array().unwrap().len(), 3);

    // Window telemetry shows accepted=3, dropped_noise=3, flushed_batches=1
    let listed: Value = client
        .get(format!("{base}/admin/v1/windows"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["windows"][0]["accepted_count"], 3);
    assert_eq!(listed["windows"][0]["dropped_noise_count"], 3);
    assert_eq!(listed["windows"][0]["flushed_batches_count"], 1);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
