//! HTTP E2E integration test for Agent Registry, Tasks, Action-Bound HITL, KV & Object Store.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn agents_tasks_hitl_kv_and_objects_http_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        http_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = shutdown_rx.await;
    })
    .await
    .unwrap();

    let base = format!("http://{}", running.http_addr);
    let http = reqwest::Client::new();

    // 1. Register an agent
    http.post(format!("{base}/admin/v1/agents"))
        .json(&serde_json::json!({
            "agent_id": "refund-agent-1",
            "namespace": "default",
            "name": "Refund Specialist",
            "model": "claude-sonnet-4",
            "capabilities": [{ "name": "billing.refund", "description": "Issues customer refunds" }],
            "max_concurrency": 4
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // 2. Submit a task -> automatically routed to refund-agent-1
    let task: serde_json::Value = http
        .post(format!("{base}/admin/v1/tasks"))
        .json(&serde_json::json!({
            "namespace": "default",
            "capability": "billing.refund",
            "input": { "case_id": "c3", "amount": 480 }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let task_id = task["task_id"].as_str().unwrap();
    assert_eq!(task["assigned_agent_id"], "refund-agent-1");

    // 3. Move to WORKING, request HITL approval, then approve with matching args_sha256
    http.post(format!("{base}/admin/v1/tasks/{task_id}/transition"))
        .json(&serde_json::json!({ "state": "WORKING" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let approval: serde_json::Value = http
        .post(format!("{base}/admin/v1/tasks/{task_id}/approvals"))
        .json(&serde_json::json!({
            "action": "issue_refund",
            "args": { "invoice": "INV-3003", "amount": 480 },
            "reason": "Refund above $100 threshold"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let approval_id = approval["approval_id"].as_str().unwrap();
    let args_hash = approval["args_sha256"].as_str().unwrap();

    let resolved: serde_json::Value = http
        .post(format!("{base}/admin/v1/approvals/{approval_id}/resolve"))
        .json(&serde_json::json!({
            "granted": true,
            "decided_by": "manager-ana",
            "expected_args_sha256": args_hash
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resolved["status"], "GRANTED");

    let resumed: serde_json::Value = http
        .get(format!("{base}/admin/v1/tasks/{task_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["state"], "WORKING");

    // 4. Shared KV (CAS) & Object Store
    let kv_v1: serde_json::Value = http
        .put(format!("{base}/admin/v1/kv/default/blackboard-1"))
        .json(&serde_json::json!({ "value": { "hypothesis": "duplicate_charge" }, "expected_version": 0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(kv_v1["version"], 1);

    let obj: serde_json::Value = http
        .post(format!("{base}/admin/v1/objects"))
        .body("invoice-pdf-bytes")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sha = obj["sha256"].as_str().unwrap();
    let fetched = http
        .get(format!("{base}/admin/v1/objects/{sha}"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(fetched, "invoice-pdf-bytes");

    let _ = shutdown_tx.send(());
    running.handle.await.unwrap().unwrap();
}
