//! End-to-end MCP JSON-RPC test for `chaski_saga_*`, `chaski_schedule_*`, and
//! `chaski_pipe_*` native MCP tools (Issue #80).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

async fn mcp_call(client: &reqwest::Client, base: &str, name: &str, args: Value) -> Value {
    let resp: Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": args }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn mcp_native_saga_schedule_and_pipe_tools_e2e() {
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

    // 1. Start & inspect a Saga via MCP -> also visible via REST /admin/v1/sagas/{id}
    let saga = mcp_call(
        &client,
        &base,
        "chaski_saga_start",
        json!({
            "id": "mcp-saga-1",
            "name": "refund_saga",
            "steps": [
                { "name": "lookup", "action": "billing.lookup" },
                { "name": "refund", "action": "billing.refund", "compensation": "billing.reverse" }
            ]
        }),
    )
    .await;
    assert_eq!(saga["id"], "mcp-saga-1");
    assert_eq!(saga["status"], "running");

    let fetched = mcp_call(
        &client,
        &base,
        "chaski_saga_get",
        json!({ "saga_id": "mcp-saga-1" }),
    )
    .await;
    assert_eq!(fetched["name"], "refund_saga");

    // 2. Create & list a recurring schedule via MCP
    let sched = mcp_call(
        &client,
        &base,
        "chaski_schedule_create",
        json!({
            "id": "mcp-sched-1",
            "stream": "ops.ticks",
            "event_type": "ops.heartbeat",
            "cron": "@every 60s"
        }),
    )
    .await;
    assert_eq!(sched["id"], "mcp-sched-1");
    let scheds = mcp_call(&client, &base, "chaski_schedule_list", json!({})).await;
    assert_eq!(scheds["schedules"].as_array().unwrap().len(), 1);

    // 3. Create & list a declarative Event Pipe via MCP
    let pipe = mcp_call(
        &client,
        &base,
        "chaski_pipe_create",
        json!({
            "id": "mcp-pipe-1",
            "source_stream": "raw.events",
            "target_stream": "vip.events",
            "event_type_filter": "vip.*"
        }),
    )
    .await;
    assert_eq!(pipe["id"], "mcp-pipe-1");
    let pipes = mcp_call(&client, &base, "chaski_pipe_list", json!({})).await;
    assert_eq!(pipes["pipes"].as_array().unwrap().len(), 1);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
