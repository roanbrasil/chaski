//! Agents, upstream MCP servers and A2A remotes survive a restart of the server.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

const TOKEN: &str = "Bearer upstream-secret";

/// An MCP server and an A2A agent that both refuse calls without the token.
async fn upstream() -> String {
    let allowed = |headers: &HeaderMap| headers["authorization"] == TOKEN;
    let app = Router::new()
        .route(
            "/mcp",
            post(move |headers: HeaderMap, Json(call): Json<Value>| async move {
                assert!(allowed(&headers));
                let result = if call["method"] == "tools/list" {
                    json!({ "tools": [{ "name": "echo", "description": "", "inputSchema": {} }] })
                } else {
                    json!({ "content": [{ "type": "text", "text": "pong" }], "isError": false })
                };
                Json(json!({ "jsonrpc": "2.0", "id": call["id"], "result": result }))
            }),
        )
        .route(
            "/.well-known/agent-card.json",
            get(move |headers: HeaderMap| async move {
                assert!(allowed(&headers));
                Json(json!({
                    "protocol_version": "1.0", "protocolVersion": "1.0", "name": "legal",
                    "capabilities": {}, "skills": [],
                }))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{at}")
}

#[tokio::test]
async fn agents_servers_and_remotes_survive_a_restart() {
    let dir = tempdir().unwrap();
    let upstream = upstream().await;
    let http = reqwest::Client::new();
    for start in 0..3 {
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let stop = async move { rx.await.unwrap_or(()) };
        let srv = spawn_server(cfg, stop).await.unwrap();
        let base = format!("http://{}", srv.http_addr);
        let post = async |path: &str, body: Value| -> (u16, Value) {
            let answer = http.post(format!("{base}{path}")).json(&body).send().await;
            let answer = answer.unwrap();
            (
                answer.status().as_u16(),
                answer.json().await.unwrap_or_default(),
            )
        };
        let get = async |path: &str| -> Value {
            let answer = http.get(format!("{base}{path}")).send().await.unwrap();
            answer.json().await.unwrap()
        };
        let delete = async |path: &str| -> u16 {
            let answer = http.delete(format!("{base}{path}")).send().await.unwrap();
            answer.status().as_u16()
        };
        let route = json!({ "capability": "audit" });
        if start == 0 {
            for (path, body) in [
                (
                    "/admin/v1/agents",
                    json!({ "agent_id": "worker", "capabilities": [{ "name": "audit" }] }),
                ),
                (
                    "/admin/v1/agents/canary",
                    json!({ "capability": "audit", "version_weights": { "0.1.0": 1 } }),
                ),
                (
                    "/admin/v1/mcp/servers",
                    json!({ "name": "tools", "endpoint": format!("{upstream}/mcp"),
                        "auth_token": TOKEN, "allow_private_urls": true }),
                ),
                (
                    "/admin/v1/a2a/remotes",
                    json!({ "name": "legal", "base_url": upstream,
                        "auth_token": TOKEN, "allow_private_urls": true }),
                ),
            ] {
                let (status, answer) = post(path, body).await;
                assert_eq!(status, 201, "{path}: {answer}");
                assert!(!answer.to_string().contains(TOKEN), "{path}");
            }
            assert_eq!(post("/admin/v1/agents/route", route).await.0, 200);
        } else if start == 1 {
            // Nobody knows yet whether the agent is still there.
            assert_eq!(post("/admin/v1/agents/route", route.clone()).await.0, 503);
            let beat = "/admin/v1/agents/default/worker/heartbeat";
            assert_eq!(post(beat, json!({})).await.0, 200);
            assert_eq!(post("/admin/v1/agents/route", route).await.0, 200);
            let canaries = get("/admin/v1/agents/canary").await;
            assert_eq!(canaries["policies"][0]["capability"], "audit");

            let servers = get("/admin/v1/mcp/servers").await;
            let remotes = get("/admin/v1/a2a/remotes").await;
            assert!(servers.to_string().contains("\"has_auth_token\":true"));
            assert!(remotes.to_string().contains("a2a-remote:legal"));
            assert!(!format!("{servers}{remotes}").contains(TOKEN));
            let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": "tools__echo", "arguments": {} } });
            let (_, answer) = post("/mcp", call).await;
            assert!(answer.to_string().contains("pong"), "{answer}");

            assert_eq!(delete("/admin/v1/mcp/servers/tools").await, 204);
            assert_eq!(delete("/admin/v1/a2a/remotes/legal").await, 204);
        } else {
            assert_eq!(delete("/admin/v1/mcp/servers/tools").await, 404);
            assert_eq!(delete("/admin/v1/a2a/remotes/legal").await, 404);
            let agents = get("/admin/v1/agents").await;
            assert_eq!(agents["agents"].as_array().unwrap().len(), 1, "{agents}");
        }
        let _ = tx.send(());
        srv.handle.await.unwrap().unwrap();
    }
}
