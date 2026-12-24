#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;

async fn start_test_server() -> (String, tempfile::TempDir, tokio::sync::oneshot::Sender<()>) {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        grpc_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        http_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        data_dir: dir.path().to_path_buf(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    (format!("http://{}", running.http_addr), dir, tx)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn mcp_tool_sandbox_least_privilege_and_auto_hitl_escalation_e2e() {
    let (base, _dir, shutdown) = start_test_server().await;
    let client = reqwest::Client::new();

    // 1. Register least-privilege Tool Sandbox Policy for `agent:billing-*`
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/sandbox/policies"))
            .json(&json!({
                "id": "billing-sandbox",
                "agent_pattern": "agent:billing-*",
                "allowed_tools": ["chaski.*"],
                "denied_tools": ["chaski.create_stream"],
                "hitl_cost_threshold_usd": 500.0,
                "max_calls_per_minute": 3,
                "param_predicates": [
                    {
                        "field": "env",
                        "op": "eq",
                        "value": "prod-root",
                        "action": "deny",
                        "reason": "prod-root mutations forbidden"
                    }
                ]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 2. Allowed MCP tool call (`chaski.list_streams`) -> 200 OK
    let ok_resp = client
        .post(format!("{base}/mcp"))
        .header("x-chaski-agent-id", "agent:billing-v1")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "chaski.list_streams",
                "arguments": {}
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    // 3. Denied MCP tool call (`chaski.create_stream`) -> 403 Forbidden
    let denied_resp = client
        .post(format!("{base}/mcp"))
        .header("x-chaski-agent-id", "agent:billing-v1")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "chaski.create_stream",
                "arguments": { "name": "rogue-stream" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(denied_resp.status(), StatusCode::FORBIDDEN);

    // 4. High-cost tool call (`amount_usd: 1500` >= 500) -> 202 Accepted with Auto-HITL approval
    let hitl_resp = client
        .post(format!("{base}/mcp"))
        .header("x-chaski-agent-id", "agent:billing-v1")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "chaski.publish_event",
                "arguments": { "stream": "billing.payouts", "amount_usd": 1500.0 }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(hitl_resp.status(), StatusCode::ACCEPTED);
    let hitl_body: Value = hitl_resp.json().await.unwrap();
    assert_eq!(hitl_body["result"]["status"], "hitl_approval_required");
    assert_eq!(hitl_body["result"]["risk_level"], "critical");
    let approval_id = hitl_body["result"]["approval_id"].as_str().unwrap();
    assert_ne!(approval_id, "");

    // 5. Once a person approves it, repeating the call runs it
    let granted = client
        .post(format!("{base}/admin/v1/approvals/{approval_id}/resolve"))
        .json(&json!({ "granted": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(granted.status(), StatusCode::OK);
    let run = client
        .post(format!("{base}/mcp"))
        .header("x-chaski-agent-id", "agent:billing-v1")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "chaski.publish_event",
                "arguments": { "amount_usd": 1500.0, "stream": "billing.payouts" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(run.status(), StatusCode::OK);
    let run: Value = run.json().await.unwrap();
    // The tool itself fails, because it does not exist, and the task records that.
    assert!(run["error"].is_object(), "{run}");
    let task_id = hitl_body["result"]["task_id"].as_str().unwrap();
    let task: Value = client
        .get(format!("{base}/admin/v1/tasks/{task_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(task["state"], "FAILED", "{task}");

    // 6. Rate cap enforcement: 2 more calls to `chaski.list_streams` succeed, the next is denied
    // (403). The approved call does not count, because a person allowed it.
    for req_id in [5, 6] {
        assert_eq!(
            client
                .post(format!("{base}/mcp"))
                .header("x-chaski-agent-id", "agent:billing-v1")
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "tools/call",
                    "params": { "name": "chaski.list_streams", "arguments": {} }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }
    assert_eq!(
        client
            .post(format!("{base}/mcp"))
            .header("x-chaski-agent-id", "agent:billing-v1")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": { "name": "chaski.list_streams", "arguments": {} }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    let _ = shutdown.send(());
}
