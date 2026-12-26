//! End-to-end HTTP test for Declarative Event Pipes (`/admin/v1/pipes`) wired to live
//! HTTP event publishing (Issue #67).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn declarative_event_pipes_auto_route_published_events_e2e() {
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

    // 1. Create source stream and a declarative pipe to a VIP stream
    client
        .post(format!("{base}/admin/v1/streams"))
        .json(&json!({ "namespace": "default", "name": "orders.all", "schemaless": true }))
        .send()
        .await
        .unwrap();

    let created: Value = client
        .post(format!("{base}/admin/v1/pipes"))
        .json(&json!({
            "id": "vip-orders-pipe",
            "namespace": "default",
            "source_stream": "orders.all",
            "target_stream": "orders.vip",
            "event_type_filter": "order.*",
            "filters": [{ "path": "amount", "op": "gt", "value": 500 }],
            "override_event_type": "order.vip_flagged",
            "add_headers": { "x-routed-by": "chaski-pipe" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["id"], "vip-orders-pipe");

    // 2. Publish 2 events: only the $900 order should be automatically piped to `orders.vip`
    client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders.all/events"
        ))
        .json(&json!({
            "id": "ord-small",
            "type": "order.created",
            "payload": { "amount": 40 }
        }))
        .send()
        .await
        .unwrap();
    client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders.all/events"
        ))
        .json(&json!({
            "id": "ord-big",
            "type": "order.created",
            "payload": { "amount": 900 }
        }))
        .send()
        .await
        .unwrap();

    // The pipe works after the publication was answered.
    let mut vip_events = Vec::new();
    for _ in 0..200 {
        let read = srv.broker.read_events("default", "orders.vip", 1, 10);
        vip_events = read.await.unwrap_or_default();
        if !vip_events.is_empty() && srv.pipes.list(None)[0].forwarded_count == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(vip_events.len(), 1);
    let ev = vip_events[0].event.as_ref().unwrap();
    assert_eq!(ev.event_type, "order.vip_flagged");
    assert_eq!(ev.causation_id, "ord-big");
    assert_eq!(
        ev.headers.get("x-routed-by").map(String::as_str),
        Some("chaski-pipe")
    );

    // 3. List shows forwarded_count=1, then delete pipe
    let listed: Value = client
        .get(format!("{base}/admin/v1/pipes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["pipes"][0]["forwarded_count"], 1);

    let del: Value = client
        .delete(format!("{base}/admin/v1/pipes/vip-orders-pipe"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del["deleted"], true);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
