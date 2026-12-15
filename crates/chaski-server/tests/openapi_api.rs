//! End-to-end HTTP test for embedded `OpenAPI` 3.1 spec (`/openapi.json`) and
//! air-gap-ready interactive API Docs (`/docs`, Issue #79).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::Value;
use tempfile::tempdir;

#[tokio::test]
async fn openapi_31_spec_and_interactive_docs_e2e() {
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

    // 1. GET /openapi.json -> valid OpenAPI 3.1.0 with all core subsystems
    let spec: Value = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(spec["openapi"], "3.1.0");
    let paths = spec["paths"].as_object().unwrap();
    for expected in [
        "/admin/v1/streams",
        "/v1/namespaces/{ns}/streams/{stream}/query",
        "/admin/v1/memory/search",
        "/admin/v1/schedules",
        "/admin/v1/pipes",
        "/admin/v1/sagas",
        "/ai/v1/chat/completions",
        "/mcp",
        "/a2a",
        "/admin/v1/traces/otlp",
        "/admin/v1/cluster/status",
        "/admin/v1/windows",
        "/admin/v1/gathers",
        "/admin/v1/context/compile",
        "/admin/v1/reflection/policies",
        "/admin/v1/evals/compare",
        "/admin/v1/evals/history",
        "/admin/v1/budgets",
        "/admin/v1/budgets/{id}/reserve",
        "/v1/namespaces/{ns}/streams/{stream}/outbox/flush",
        "/admin/v1/inbox/{consumer_group}/claim",
        "/admin/v1/agents/{ns}/{agent_id}/circuit",
        "/admin/v1/webhooks",
        "/admin/v1/streams/{ns}/{name}/snapshot",
        "/admin/v1/streams/{ns}/{name}/restore",
        "/admin/v1/agents/canary",
    ] {
        assert!(
            paths.contains_key(expected),
            "missing OpenAPI path {expected}"
        );
    }

    // 2. GET /docs -> self-contained HTML explorer
    let docs_resp = client.get(format!("{base}/docs")).send().await.unwrap();
    assert_eq!(docs_resp.status(), 200);
    let html = docs_resp.text().await.unwrap();
    assert!(html.contains("Chaski API Docs"));
    assert!(html.contains("/openapi.json"));

    let _ = tx.send(());
    let _ = srv.handle.await;
}
