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
    let mut batches = Vec::new();
    for _ in 0..500 {
        let stored = srv
            .broker
            .read_events("default", "agent.checkout_batches", 1, 10)
            .await;
        batches = stored.unwrap_or_default();
        if !batches.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(batches.len(), 1);
    let payload: Value =
        serde_json::from_slice(&batches[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(payload["count"], 3);
    assert_eq!(payload["dropped_noise"], 3);
    assert_eq!(payload["items"].as_array().unwrap().len(), 3);

    // Window telemetry shows accepted=3, dropped_noise=3, flushed_batches=1
    let mut listed = Value::Null;
    for _ in 0..500 {
        let answer = client.get(format!("{base}/admin/v1/windows")).send();
        listed = answer.await.unwrap().json().await.unwrap();
        if listed["windows"][0]["flushed_batches_count"] == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(listed["windows"][0]["accepted_count"], 3);
    assert_eq!(listed["windows"][0]["dropped_noise_count"], 3);
    assert_eq!(listed["windows"][0]["flushed_batches_count"], 1);

    let _ = tx.send(());
    let _ = srv.handle.await;
}

/// Half of a batch arrives before a restart, and the names are the ones that the SDKs use.
#[tokio::test]
async fn a_window_goes_on_after_a_restart() {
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
        let base = format!("http://{}", srv.http_addr);
        let post = async |path: &str, body: Value| {
            let answer = http.post(format!("{base}{path}")).json(&body).send().await;
            let answer = answer.unwrap();
            assert!(answer.status().is_success(), "{path}: {}", answer.status());
        };
        if start == 0 {
            let stream = json!({ "name": "raw", "schemaless": true });
            post("/admin/v1/streams", stream).await;
            let window = json!({ "id": "pairs", "source_stream": "raw",
                "target_stream": "pairs", "max_events": 2, "max_wait_ms": 3_600_000 });
            post("/admin/v1/windows", window).await;
        }
        let event = json!({ "id": format!("e{start}"), "type": "t", "partition_key": "k",
            "payload": { "start": start } });
        post("/v1/namespaces/default/streams/raw/events", event).await;
        if start == 1 {
            let mut stored = Vec::new();
            for _ in 0..500 {
                let read = srv.broker.read_events("default", "pairs", 1, 10).await;
                stored = read.unwrap_or_default();
                if !stored.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert_eq!(stored.len(), 1);
            let batch = &stored[0].event.as_ref().unwrap().payload;
            let batch: Value = serde_json::from_slice(batch).unwrap();
            assert_eq!(batch["event_ids"], json!(["e0", "e1"]));
        }
        let _ = tx.send(());
        srv.handle.await.unwrap().unwrap();
    }
}
