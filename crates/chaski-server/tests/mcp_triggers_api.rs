#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use chaski_gateway_mcp::verify_webhook_signature;
use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};

async fn spawn_serverless_webhook_receiver(
    secret: String,
) -> (SocketAddr, Arc<Mutex<Vec<(bool, Value)>>>) {
    let received: Arc<Mutex<Vec<(bool, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&received);

    let app = Router::new().route(
        "/hook",
        post(move |headers: HeaderMap, body: Bytes| {
            let rec = Arc::clone(&rec_clone);
            let sec = secret.clone();
            async move {
                let sig = headers
                    .get("x-chaski-signature-256")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                let valid = verify_webhook_signature(&sec, sig, &body);
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                rec.lock().await.push((valid, parsed));
                StatusCode::OK
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, received)
}

#[tokio::test]
async fn mcp_hmac_signed_serverless_webhook_and_events_poll_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };

    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();

    let mut sc = StreamConfig::new("default", "tickets");
    sc.schemaless = true;
    running.broker.create_stream(sc).unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // 1. Publish 2 events
    for (i, et) in ["ticket.opened", "ticket.closed"].into_iter().enumerate() {
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/tickets/events"
            ))
            .json(&json!({
                "type": et,
                "task_id": format!("tk-{i}"),
                "payload": { "idx": i }
            }))
            .send()
            .await
            .unwrap();
    }

    // 2. Register live HMAC-SHA256 serverless webhook trigger filtering `ticket.opened`
    let secret = "whsec_live_e2e_secret".to_owned();
    let (hook_addr, received) = spawn_serverless_webhook_receiver(secret.clone()).await;

    let reg = client
        .post(format!("{base}/admin/v1/mcp/triggers"))
        .json(&json!({
            "id": "serverless-triage",
            "namespace": "default",
            "stream": "tickets",
            "event_type_filter": ["ticket.opened"],
            "url": format!("http://{hook_addr}/hook"),
            "signing_secret": secret,
            "allow_private_urls": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), 201);

    // 3. Dispatch pending events -> 1 matching event delivered with valid HMAC signature!
    let report: Value = client
        .post(format!(
            "{base}/admin/v1/mcp/triggers/serverless-triage/dispatch"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(report["delivered_count"], 1);
    assert_eq!(report["dlq_count"], 0);
    assert_eq!(report["next_cursor"], 3);

    {
        let items = received.lock().await;
        assert_eq!(items.len(), 1);
        assert!(items[0].0, "HMAC-SHA256 webhook signature must verify!");
        assert_eq!(items[0].1["eventType"], "ticket.opened");
        assert_eq!(items[0].1["sessionContext"]["task_id"], "tk-0");
    }

    // 4. Second dispatch delivers 0 duplicates (cursor advanced)
    let report2: Value = client
        .post(format!(
            "{base}/admin/v1/mcp/triggers/serverless-triage/dispatch"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(report2["delivered_count"], 0);

    // 5. POST /mcp -> events/poll cursor pull
    let poll: Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "events/poll",
            "params": {
                "namespace": "default",
                "stream": "tickets",
                "cursor": 1,
                "limit": 10
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(poll["result"]["events"].as_array().unwrap().len(), 2);

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
