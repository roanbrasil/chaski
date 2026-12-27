//! E2E tests for EIP Wire Tap, Message Splitter (`#161`), and Priority Channel with Aging (`#162`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use axum::http::StatusCode;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

/// Reads a stream until it holds `count` events.
async fn wait_for(client: &reqwest::Client, url: &str, count: usize) -> Value {
    for _ in 0..250 {
        let page: Value = client.get(url).send().await.unwrap().json().await.unwrap();
        if page["events"].as_array().is_some_and(|e| e.len() >= count) {
            return page;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("{url} never held {count} events");
}

#[tokio::test]
async fn eip_wiretap_splitter_and_priority_channel_e2e() {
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

    // 1. Create source stream
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&json!({ "name": "invoices.batch" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 2. Register Wire Tap (100% shadow mirror to `invoices.shadow`)
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/wiretaps"))
            .json(&json!({
                "id": "wt-shadow",
                "source_stream": "invoices.batch",
                "tap_stream": "invoices.shadow",
                "sample_rate": 1.0
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 3. Register Message Splitter (explodes `batch.items` into `invoices.single`)
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/splitters"))
            .json(&json!({
                "id": "split-invoices",
                "source_stream": "invoices.batch",
                "target_stream": "invoices.single",
                "array_field": "batch.items"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 4. Publish 1 composite batch event with 3 items
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/invoices.batch/events"
            ))
            .json(&json!({
                "event_type": "invoice.batch_uploaded",
                "correlation_id": "corr-batch-1",
                "payload": {
                    "batch": {
                        "items": [
                            { "id": "inv-1", "usd": 100 },
                            { "id": "inv-2", "usd": 250 },
                            { "id": "inv-3", "usd": 500 }
                        ]
                    }
                }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // Verify Wire Tap mirrored the original event with x-chaski-wiretap-source header
    let shadow = wait_for(
        &client,
        &format!("{base}/v1/namespaces/default/streams/invoices.shadow/events"),
        1,
    )
    .await;
    assert_eq!(shadow["events"].as_array().unwrap().len(), 1);
    assert_eq!(
        shadow["events"][0]["headers"]["x-chaski-wiretap-source"],
        "invoices.batch"
    );

    // Verify Message Splitter emitted 3 correlated child events
    let children = wait_for(
        &client,
        &format!("{base}/v1/namespaces/default/streams/invoices.single/events"),
        3,
    )
    .await;
    let arr = children["events"].as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[0]["headers"]["x-chaski-split-total"], "3");
    assert_eq!(arr[2]["headers"]["x-chaski-split-index"], "2");
    assert_eq!(arr[2]["correlation_id"], "corr-batch-1");

    // 5. Priority Channel with Anti-Starvation Aging
    assert_eq!(
        client
            .post(format!("{base}/v1/priority/triage/enqueue"))
            .json(&json!({
                "id": "aged-low",
                "priority": 2,
                "aging_interval_secs": 30.0,
                "enqueued_at_ns": 1_000_000_000_i64,
                "payload": { "ticket": "old" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/priority/triage/enqueue"))
            .json(&json!({
                "id": "urgent-fresh",
                "priority": 9,
                "aging_interval_secs": 30.0,
                "enqueued_at_ns": 601_000_000_000_i64,
                "payload": { "ticket": "urgent" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    let deq: Value = client
        .post(format!("{base}/v1/priority/triage/dequeue"))
        .json(&json!({ "limit": 2, "now_override_ns": 601_000_000_000_i64 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deq["items"][0]["id"], "aged-low");
    assert_eq!(deq["items"][1]["id"], "urgent-fresh");

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
