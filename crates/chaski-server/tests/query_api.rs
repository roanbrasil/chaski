//! End-to-end HTTP test for Stream Query & Filter Engine
//! (`POST /v1/namespaces/{ns}/streams/{stream}/query`, Issue #59).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn stream_query_http_endpoint_filters_and_aggregates_e2e() {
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
        .json(&json!({ "namespace": "default", "name": "orders.query", "schemaless": true }))
        .send()
        .await
        .unwrap();

    for (id, amount, region) in [("o1", 50, "us"), ("o2", 250, "eu"), ("o3", 500, "eu")] {
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/orders.query/events"
            ))
            .json(&json!({
                "id": id,
                "type": "order.paid",
                "payload": { "amount": amount, "region": region }
            }))
            .send()
            .await
            .unwrap();
    }

    let resp: Value = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders.query/query"
        ))
        .json(&json!({
            "event_type": "order.paid",
            "filters": [
                { "path": "amount", "op": "gte", "value": 250 }
            ],
            "group_by": "region"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(resp["scanned"], 3);
    assert_eq!(resp["matched"], 2);
    assert_eq!(resp["groups"]["eu"], 2);
    assert_eq!(resp["events"][0]["id"], "o2");
    assert_eq!(resp["events"][1]["id"], "o3");

    let _ = tx.send(());
    let _ = srv.handle.await;
}
