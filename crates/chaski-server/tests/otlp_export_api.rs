//! End-to-end HTTP test for OpenTelemetry OTLP/HTTP JSON trace export, live OTLP push,
//! and structured NDJSON audit stream export (Issue #52).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::sync::Arc;

use axum::routing::post;
use axum::{Json, Router};
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[tokio::test]
async fn otlp_trace_export_live_push_and_ndjson_audit_export_e2e() {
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

    // Create stream & publish a 2-hop causal chain with W3C traceparent
    client
        .post(format!("{base}/admin/v1/streams"))
        .json(&json!({ "namespace": "default", "name": "cases.trace", "schemaless": true }))
        .send()
        .await
        .unwrap();

    let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    client
        .post(format!(
            "{base}/v1/namespaces/default/streams/cases.trace/events"
        ))
        .json(&json!({
            "id": "ev-root",
            "type": "case.opened",
            "correlation_id": "case-42",
            "traceparent": format!("00-{trace_id}-00f067aa0ba902b7-01"),
            "payload": { "customer": "acme" }
        }))
        .send()
        .await
        .unwrap();
    client
        .post(format!(
            "{base}/v1/namespaces/default/streams/cases.trace/events"
        ))
        .json(&json!({
            "id": "ev-child",
            "type": "case.classified",
            "correlation_id": "case-42",
            "causation_id": "ev-root",
            "traceparent": format!("00-{trace_id}-b7ad6b7169203331-01"),
            "payload": { "category": "billing" }
        }))
        .send()
        .await
        .unwrap();

    // 1. GET /admin/v1/traces/otlp -> valid OTLP JSON
    let otlp: Value = client
        .get(format!(
            "{base}/admin/v1/traces/otlp?namespace=default&correlation_id=case-42"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let spans = otlp["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap();
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[0]["traceId"], trace_id);
    assert_eq!(spans[1]["traceId"], trace_id);
    assert_eq!(spans[1]["parentSpanId"], spans[0]["spanId"]);

    // 2a. SSRF egress firewall blocks private/IMDS OTLP endpoints by default
    let blocked_resp = client
        .post(format!("{base}/admin/v1/traces/otlp/push"))
        .json(&json!({
            "endpoint": "http://169.254.169.254/v1/traces",
            "namespace": "default",
            "correlation_id": "case-42"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_resp.status().as_u16(), 400);

    // 2b. Explicitly allowlist local loopback collector for this E2E test
    client
        .put(format!("{base}/admin/v1/auth/egress"))
        .json(&json!({
            "enabled": true,
            "allow_private_ips": false,
            "require_https": false,
            "allowed_hosts": ["127.0.0.1"],
            "blocked_hosts": ["metadata.google.internal"]
        }))
        .send()
        .await
        .unwrap();

    // 2c. POST /admin/v1/traces/otlp/push -> push into a real local mock OTLP collector
    let received: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&received);
    let mock_router = Router::new().route(
        "/v1/traces",
        post(move |Json(body): Json<Value>| {
            let rec = Arc::clone(&rec_clone);
            async move {
                rec.lock().await.push(body);
                axum::http::StatusCode::OK
            }
        }),
    );
    let collector_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector_addr = collector_listener.local_addr().unwrap();
    let collector_task = tokio::spawn(async move {
        let _ = axum::serve(collector_listener, mock_router).await;
    });

    let push_resp: Value = client
        .post(format!("{base}/admin/v1/traces/otlp/push"))
        .json(&json!({
            "endpoint": format!("http://{collector_addr}/v1/traces"),
            "namespace": "default",
            "correlation_id": "case-42",
            "service_name": "chaski-e2e"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(push_resp["exported_spans"], 2);
    assert_eq!(push_resp["collector_status"], 200);
    assert_eq!(received.lock().await.len(), 1);
    collector_task.abort();

    // 3. GET /admin/v1/audit/export -> valid application/x-ndjson
    let export_resp = client
        .get(format!(
            "{base}/admin/v1/audit/export?namespace=default&stream=cases.trace&from_seq=1&limit=10"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(export_resp.status(), 200);
    assert!(
        export_resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("application/x-ndjson")
    );
    let ndjson_text = export_resp.text().await.unwrap();
    let lines: Vec<Value> = ndjson_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["id"], "ev-root");
    assert_eq!(lines[1]["payload"]["category"], "billing");

    let _ = tx.send(());
    let _ = srv.handle.await;
}
