//! E2E tests for Native Outbound Webhook Push Subscriptions (`#128`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use chaski_gateway_mcp::verify_webhook_signature;
use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;
use tokio::sync::Mutex;

type ReceivedHooks = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

#[tokio::test]
async fn outbound_webhook_delivers_signed_events_and_tracks_telemetry() {
    let secret = "super-secret-webhook-key";
    let received: ReceivedHooks = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&received);

    // Spin up a real local HTTP receiver to verify push delivery + HMAC signature.
    let receiver_app = Router::new().route(
        "/hook",
        post(move |headers: HeaderMap, body: Bytes| {
            let rec = Arc::clone(&rec_clone);
            async move {
                let sig = headers
                    .get("x-chaski-signature-256")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                rec.lock().await.push((sig, body.to_vec()));
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_addr = listener.local_addr().unwrap();
    let receiver_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, receiver_app).await;
    });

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

    // Create stream + outbound webhook subscription filtered to `order.*`
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({ "name": "commerce" }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    // By default, SSRF egress firewall blocks cloud metadata & loopback targets.
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/webhooks"))
            .json(&serde_json::json!({
                "source_stream": "commerce",
                "target_url": "http://169.254.169.254/latest/meta-data/"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/webhooks"))
            .json(&serde_json::json!({
                "source_stream": "commerce",
                "target_url": format!("http://{hook_addr}/hook")
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Explicitly allowlist local loopback for this E2E test via the egress policy API.
    assert_eq!(
        client
            .put(format!("{base}/admin/v1/auth/egress"))
            .json(&serde_json::json!({
                "enabled": true,
                "allow_private_ips": false,
                "require_https": false,
                "allowed_hosts": ["127.0.0.1"]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let wh: serde_json::Value = client
        .post(format!("{base}/admin/v1/webhooks"))
        .json(&serde_json::json!({
            "id": "wh-orders",
            "namespace": "default",
            "source_stream": "commerce",
            "target_url": format!("http://{hook_addr}/hook"),
            "event_type_filter": "order.*",
            "signing_secret": secret,
            "max_retries": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wh["signed"], true);

    // Publish matching event (`order.paid`) and non-matching event (`user.login`)
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/commerce/events"
            ))
            .json(&serde_json::json!({
                "id": "evt-1",
                "type": "order.paid",
                "payload": { "order_id": "ORD-99", "total": 149.90 }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/commerce/events"
            ))
            .json(&serde_json::json!({
                "id": "evt-2",
                "type": "user.login",
                "payload": { "user": "alice" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );

    // Verify receiver got exactly 1 signed event with valid HMAC-SHA256 signature.
    let items = received.lock().await;
    assert_eq!(items.len(), 1);
    let (sig, raw_body) = &items[0];
    assert!(verify_webhook_signature(secret, sig, raw_body));
    let parsed: serde_json::Value = serde_json::from_slice(raw_body).unwrap();
    assert_eq!(parsed["type"], "order.paid");
    assert_eq!(parsed["payload"]["order_id"], "ORD-99");
    drop(items);

    // Verify telemetry in GET /admin/v1/webhooks
    let list: serde_json::Value = client
        .get(format!("{base}/admin/v1/webhooks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["webhooks"][0]["delivered_count"], 1);
    assert_eq!(list["webhooks"][0]["failed_count"], 0);
    assert_eq!(list["webhooks"][0]["last_status"], 200);

    // Delete webhook cleanly
    assert_eq!(
        client
            .delete(format!("{base}/admin/v1/webhooks/wh-orders"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    receiver_handle.abort();
    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn egress_firewall_check_and_policy_api() {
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

    let policy: serde_json::Value = client
        .get(format!("{base}/admin/v1/auth/egress"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(policy["enabled"], true);
    assert_eq!(policy["allow_private_ips"], false);

    let blocked: serde_json::Value = client
        .post(format!("{base}/admin/v1/auth/egress/check"))
        .json(&serde_json::json!({ "url": "http://169.254.169.254/latest/meta-data/" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(blocked["allowed"], false);

    let allowed: serde_json::Value = client
        .post(format!("{base}/admin/v1/auth/egress/check"))
        .json(&serde_json::json!({ "url": "https://1.1.1.1/hook" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(allowed["allowed"], true);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
