//! E2E tests for v0.8 Native MCP Tools: Eval Drift Gate & Two-Phase Budget Guard (`#106`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn mcp_eval_and_budget_tools_work_end_to_end() {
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

    // 1. Verify tools/list exposes all 4 new v0.8 tools.
    let list_res: serde_json::Value = client
        .post(format!("{base}/mcp"))
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tool_names: Vec<&str> = list_res["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    for expected in [
        "chaski_eval_compare",
        "chaski_budget_reserve",
        "chaski_budget_settle",
        "chaski_budget_release",
    ] {
        assert!(tool_names.contains(&expected), "missing tool {expected}");
    }

    // 2. Create budget via REST, then reserve & settle via MCP tools.
    let _ = client
        .post(format!("{base}/admin/v1/budgets"))
        .json(&serde_json::json!({
            "budget_id": "agent-mcp",
            "max_usd": 2.0,
            "max_tokens": 2000
        }))
        .send()
        .await
        .unwrap();

    let res_call: serde_json::Value = client
        .post(format!("{base}/mcp"))
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "chaski_budget_reserve",
                "arguments": {
                    "budget_id": "agent-mcp",
                    "reservation_id": "r1",
                    "estimated_usd": 0.5,
                    "estimated_tokens": 500
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_call["result"]["isError"], false);

    let settle_call: serde_json::Value = client
        .post(format!("{base}/mcp"))
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "chaski_budget_settle",
                "arguments": {
                    "budget_id": "agent-mcp",
                    "reservation_id": "r1",
                    "actual_usd": 0.2,
                    "actual_tokens": 200
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(settle_call["result"]["isError"], false);
    let settled_text = settle_call["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let settled: serde_json::Value = serde_json::from_str(settled_text).unwrap();
    assert_eq!(settled["spent_tokens"], 200);

    // 3. Seed baseline & candidate streams and run chaski_eval_compare via MCP.
    for st in ["mcp.base", "mcp.cand"] {
        let _ = client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({ "namespace": "default", "name": st }))
            .send()
            .await
            .unwrap();
        let _ = client
            .post(format!("{base}/v1/namespaces/default/streams/{st}/events"))
            .json(&serde_json::json!({
                "type": "result",
                "correlation_id": "k1",
                "payload": { "decision": "approve" }
            }))
            .send()
            .await
            .unwrap();
    }

    let eval_call: serde_json::Value = client
        .post(format!("{base}/mcp"))
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "chaski_eval_compare",
                "arguments": {
                    "baseline_stream": "mcp.base",
                    "candidate_stream": "mcp.cand",
                    "min_pass_rate": 1.0
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let eval_text = eval_call["result"]["content"][0]["text"].as_str().unwrap();
    let eval_json: serde_json::Value = serde_json::from_str(eval_text).unwrap();
    assert_eq!(eval_json["gate_passed"], true);
    assert_eq!(eval_json["matched_cases"], 1);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
