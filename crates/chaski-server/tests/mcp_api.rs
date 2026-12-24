#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::net::SocketAddr;
use std::sync::Arc;

use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use chaski_gateway_mcp::{JsonRpcRequest, JsonRpcResponse, MCP_PROTOCOL_VERSION};
use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};

async fn spawn_mock_upstream_mcp() -> (SocketAddr, Arc<Mutex<Option<String>>>) {
    let seen_auth: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen_clone = Arc::clone(&seen_auth);

    let app = Router::new().route(
        "/mcp",
        post(move |headers: HeaderMap, Json(req): Json<JsonRpcRequest>| {
            let seen = Arc::clone(&seen_clone);
            async move {
                if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
                    *seen.lock().await = Some(auth.to_owned());
                }
                let resp = match req.method.as_str() {
                    "tools/list" => JsonRpcResponse::ok(
                        req.id,
                        json!({
                            "tools": [{
                                "name": "echo_upper",
                                "description": "Uppercases input text",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": { "text": { "type": "string" } }
                                }
                            }]
                        }),
                    ),
                    "tools/call" => {
                        let text = req
                            .params
                            .as_ref()
                            .and_then(|p| p.get("arguments"))
                            .and_then(|a| a.get("text"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let upper = text.to_uppercase();
                        JsonRpcResponse::ok(
                            req.id,
                            json!({
                                "content": [{ "type": "text", "text": upper }],
                                "structuredContent": { "upper": upper },
                                "isError": false
                            }),
                        )
                    }
                    other => JsonRpcResponse::err(req.id, -32601, format!("unknown {other}")),
                };
                Json(resp)
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, seen_auth)
}

#[tokio::test]
async fn mcp_http_server_and_live_streamable_http_proxy_e2e() {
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

    let mut stream_cfg = StreamConfig::new("default", "mcp-events");
    stream_cfg.schemaless = true;
    running.broker.create_stream(stream_cfg).unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // 1. POST /mcp -> server/discover
    let disc: Value = client
        .post(format!("{base}/mcp"))
        .header("Mcp-Method", "server/discover")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(disc["result"]["supportedVersions"][0], MCP_PROTOCOL_VERSION);

    // 2. Registering a private URL without allow_private_urls is blocked by SSRF guard (400).
    let (upstream_addr, seen_auth) = spawn_mock_upstream_mcp().await;
    let ssrf_resp = client
        .post(format!("{base}/admin/v1/mcp/servers"))
        .json(&json!({
            "name": "blocked",
            "endpoint": format!("http://{upstream_addr}/mcp"),
            "allow_private_urls": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ssrf_resp.status(), 400);

    // 3. Register live upstream Streamable HTTP MCP server with auth token injection.
    let reg_resp = client
        .post(format!("{base}/admin/v1/mcp/servers"))
        .json(&json!({
            "name": "formatter",
            "endpoint": format!("http://{upstream_addr}/mcp"),
            "auth_token": "Bearer upstream-secret-token",
            "allowed_agents": ["agent-1"],
            "allow_private_urls": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg_resp.status(), 201);
    let reg_body: Value = reg_resp.json().await.unwrap();
    assert_eq!(reg_body["tools"][0]["name"], "echo_upper");
    assert_eq!(reg_body["bridged_agent_id"], "mcp-proxy:formatter");

    // 4. Call proxied tool over POST /mcp -> verifies real HTTP forwarding + auth injection!
    let call_resp: Value = client
        .post(format!("{base}/mcp"))
        .header("X-Chaski-Agent-Id", "agent-1")
        .header("Mcp-Method", "tools/call")
        .header("Mcp-Name", "formatter__echo_upper")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "formatter__echo_upper",
                "arguments": { "text": "hello chaski" },
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        call_resp["result"]["structuredContent"]["upper"],
        "HELLO CHASKI"
    );
    assert_eq!(
        seen_auth.lock().await.as_deref(),
        Some("Bearer upstream-secret-token")
    );

    // 5. Inspect /admin/v1/mcp/stats & unregister.
    let stats: Value = client
        .get(format!("{base}/admin/v1/mcp/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_tool_calls"], 1);
    assert_eq!(stats["proxied_tool_calls"], 1);

    let del = client
        .delete(format!("{base}/admin/v1/mcp/servers/formatter"))
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 204);

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
