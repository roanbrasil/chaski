//! End-to-end MCP JSON-RPC test for `chaski_memory_upsert`, `chaski_memory_search`,
//! and `chaski_query_stream` native MCP tools (Issue #66).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn mcp_native_memory_and_stream_query_tools_e2e() {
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

    // 1. tools/list advertises all 3 new tools
    let list_resp: Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tool_names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(tool_names.contains(&"chaski_memory_upsert"));
    assert!(tool_names.contains(&"chaski_memory_search"));
    assert!(tool_names.contains(&"chaski_query_stream"));

    // 2. chaski_memory_upsert via MCP -> visible both via MCP search AND REST /admin/v1/memory/{id}
    let upsert_resp: Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "chaski_memory_upsert",
                "arguments": {
                    "id": "mcp-mem-1",
                    "agent_id": "claude-agent",
                    "content": "VIP customers get 24/7 priority Slack escalation",
                    "tags": ["vip", "support"]
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let upsert_text = upsert_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let upsert_json: Value = serde_json::from_str(upsert_text).unwrap();
    assert_eq!(upsert_json["id"], "mcp-mem-1");

    // Shared state check via REST
    let rest_mem: Value = client
        .get(format!("{base}/admin/v1/memory/mcp-mem-1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rest_mem["agent_id"], "claude-agent");

    // Search via MCP
    let search_resp: Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "chaski_memory_search",
                "arguments": {
                    "agent_id": "claude-agent",
                    "query": "priority Slack escalation for VIP",
                    "top_k": 3
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let search_json: Value = serde_json::from_str(
        search_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(search_json["hits"][0]["entry"]["id"], "mcp-mem-1");

    // 3. Publish events and query via chaski_query_stream MCP tool
    client
        .post(format!("{base}/admin/v1/streams"))
        .json(&json!({ "namespace": "default", "name": "mcp.orders", "schemaless": true }))
        .send()
        .await
        .unwrap();
    for (id, amt) in [("m1", 30), ("m2", 300), ("m3", 600)] {
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/mcp.orders/events"
            ))
            .json(&json!({
                "id": id,
                "type": "order.created",
                "payload": { "amount": amt, "tier": "vip" }
            }))
            .send()
            .await
            .unwrap();
    }

    let query_resp: Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "chaski_query_stream",
                "arguments": {
                    "namespace": "default",
                    "stream": "mcp.orders",
                    "filters": [{ "path": "amount", "op": "gt", "value": 100 }],
                    "group_by": "tier"
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let query_json: Value =
        serde_json::from_str(query_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(query_json["matched"], 2);
    assert_eq!(query_json["groups"]["vip"], 2);

    let _ = tx.send(());
    let _ = srv.handle.await;
}
