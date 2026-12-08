//! Integration test verifying the embedded single-binary Web Console (`/ui`, `/ui/logo.jpg`),
//! `/admin/v1/overview`, and historical stream event listing (`GET .../events`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn embedded_web_console_and_stream_visualizer_endpoints() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        http_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = shutdown_rx.await;
    })
    .await
    .unwrap();

    let base = format!("http://{}", running.http_addr);
    let http = reqwest::Client::new();

    // 1. Embedded SPA HTML served at /ui
    let ui_resp = http.get(format!("{base}/ui")).send().await.unwrap();
    assert_eq!(ui_resp.status(), 200);
    let html = ui_resp.text().await.unwrap();
    assert!(html.contains("Chaski"));

    // 2. Embedded Chaski logo served at /ui/logo.jpg
    let logo_resp = http
        .get(format!("{base}/ui/logo.jpg"))
        .send()
        .await
        .unwrap();
    assert_eq!(logo_resp.status(), 200);
    assert!(logo_resp.bytes().await.unwrap().len() > 10_000);

    // 3. Create stream + publish event via HTTP, then inspect via GET .../events and /admin/v1/overview
    http.post(format!("{base}/admin/v1/streams"))
        .json(&serde_json::json!({
            "namespace": "default",
            "name": "console-demo",
            "partitions": 2,
            "schemaless": true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    http.post(format!(
        "{base}/v1/namespaces/default/streams/console-demo/events"
    ))
    .json(&serde_json::json!({
        "type": "agent.thought",
        "source": "chaski://planner",
        "partition_key": "task-77",
        "task_id": "task-77",
        "payload": { "step": "analyze" }
    }))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();

    let events_body: serde_json::Value = http
        .get(format!(
            "{base}/v1/namespaces/default/streams/console-demo/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(events_body["events"].as_array().unwrap().len(), 1);
    assert_eq!(events_body["events"][0]["task_id"], "task-77");
    assert_eq!(events_body["events"][0]["payload"]["step"], "analyze");

    let ov: serde_json::Value = http
        .get(format!("{base}/admin/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov["total_streams"], 1);
    assert_eq!(ov["total_messages"], 1);

    let _ = shutdown_tx.send(());
    running.handle.await.unwrap().unwrap();
}
