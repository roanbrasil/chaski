#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::net::SocketAddr;

use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_gateway_a2a::{A2A_PROTOCOL_VERSION, A2aRpcRequest, A2aRpcResponse};
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

async fn spawn_remote_a2a_server() -> SocketAddr {
    let app = Router::new()
        .route(
            "/.well-known/agent-card.json",
            get(|| async {
                Json(json!({
                    "protocolVersion": A2A_PROTOCOL_VERSION,
                    "name": "Remote Billing Agent",
                    "description": "External billing specialist",
                    "version": "1.0.0",
                    "supportedInterfaces": [],
                    "capabilities": {
                        "streaming": false,
                        "pushNotifications": false,
                        "stateTransitionHistory": true
                    },
                    "skills": [{
                        "id": "refund.check",
                        "name": "Refund Check",
                        "description": "Checks refund eligibility"
                    }]
                }))
            }),
        )
        .route(
            "/a2a",
            post(|Json(req): Json<A2aRpcRequest>| async move {
                Json(A2aRpcResponse::ok(
                    req.id,
                    json!({
                        "id": "remote-billing-task-1",
                        "contextId": "default",
                        "status": {
                            "state": "TASK_STATE_COMPLETED",
                            "timestampNs": 1
                        },
                        "artifacts": [],
                        "metadata": { "eligible": true }
                    }),
                ))
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

#[tokio::test]
async fn a2a_http_agent_card_rest_jsonrpc_sse_and_live_federation_e2e() {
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

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // 1. GET /.well-known/agent-card.json
    let card: Value = client
        .get(format!("{base}/.well-known/agent-card.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(card["protocolVersion"], A2A_PROTOCOL_VERSION);
    assert_eq!(card["capabilities"]["streaming"], true);

    // 2. HTTP+JSON REST: POST /a2a/v1/message:send -> GET /a2a/v1/tasks/{id} -> cancel
    let created: Value = client
        .post(format!("{base}/a2a/v1/message:send"))
        .json(&json!({
            "skill": "general.assist",
            "message": {
                "role": "user",
                "parts": [{ "text": "Hello A2A" }]
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let created = &created["task"];
    let task_id = created["id"].as_str().unwrap().to_owned();
    assert_eq!(created["status"]["state"], "TASK_STATE_SUBMITTED");
    let time = created["status"]["timestamp"].as_str().unwrap();
    assert!(time.starts_with("20") && time.ends_with('Z'), "{time}");

    // SSRF guard rejects private webhook on pushNotificationConfig
    let ssrf = client
        .post(format!(
            "{base}/a2a/v1/tasks/{task_id}/pushNotificationConfig"
        ))
        .json(&json!({ "url": "http://127.0.0.1:9999/hook" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ssrf.status(), 400);

    let canceled: Value = client
        .post(format!("{base}/a2a/v1/tasks/{task_id}:cancel"))
        .json(&json!({ "reason": "done testing" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(canceled["status"]["state"], "TASK_STATE_CANCELED");

    // 3. SSE Streaming binding: POST /a2a/v1/message:stream
    let sse_resp = client
        .post(format!("{base}/a2a/v1/message:stream"))
        .json(&json!({
            "skill": "stream.demo",
            "message": { "role": "user", "parts": [{ "text": "Stream me" }] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 200);
    let sse_body = sse_resp.text().await.unwrap();
    // No agent has this skill, so the stream ends with the task as it is.
    assert!(sse_body.contains("event: task"), "{sse_body}");
    assert!(sse_body.contains("TASK_STATE_SUBMITTED"), "{sse_body}");

    // 4. Live A2A Client Federation against a second HTTP A2A server
    let remote_addr = spawn_remote_a2a_server().await;
    let reg = client
        .post(format!("{base}/admin/v1/a2a/remotes"))
        .json(&json!({
            "name": "billing",
            "base_url": format!("http://{remote_addr}"),
            "allow_private_urls": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), 201);

    // JSON-RPC 2.0 POST /a2a targeting federated skill `a2a.billing.refund.check`
    let rpc_resp: Value = client
        .post(format!("{base}/a2a"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "message/send",
            "params": {
                "skill": "a2a.billing.refund.check",
                "message": { "role": "user", "parts": [{ "text": "Refund #123?" }] }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rpc_resp["result"]["id"], "remote-billing-task-1");
    assert_eq!(
        rpc_resp["result"]["status"]["state"],
        "TASK_STATE_COMPLETED"
    );

    let stats: Value = client
        .get(format!("{base}/admin/v1/a2a/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["remote_delegations"], 1);
    assert_eq!(stats["federated_agents"], 1);

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
