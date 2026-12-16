//! E2E tests for Event-Driven DAG Workflow Orchestrator (`#142`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use axum::http::StatusCode;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn dag_workflow_fanout_fanin_and_cycle_rejection_e2e() {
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

    // 1. Cyclic DAG is rejected with 400 Bad Request
    let cycle_resp = client
        .post(format!("{base}/admin/v1/dags"))
        .json(&json!({
            "name": "bad-cycle",
            "nodes": [
                { "id": "a", "action": "step.a", "depends_on": ["b"] },
                { "id": "b", "action": "step.b", "depends_on": ["a"] }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cycle_resp.status(), StatusCode::BAD_REQUEST);

    // 2. Valid Diamond DAG: ingest -> {web, sec} -> report
    let create_resp = client
        .post(format!("{base}/admin/v1/dags"))
        .json(&json!({
            "id": "dag-e2e-1",
            "name": "due-diligence",
            "nodes": [
                { "id": "ingest", "action": "doc.ingest", "depends_on": [] },
                { "id": "web", "action": "agent.web_search", "depends_on": ["ingest"] },
                { "id": "sec", "action": "agent.sec_filings", "depends_on": ["ingest"] },
                { "id": "report", "action": "agent.synthesize", "depends_on": ["web", "sec"] }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let dag: Value = create_resp.json().await.unwrap();
    assert_eq!(dag["ready_nodes"], json!(["ingest"]));

    // 3. Start + complete ingest -> unlocks web & sec in parallel (fan-out)
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/dags/dag-e2e-1/nodes/ingest/start"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let step1: Value = client
        .post(format!(
            "{base}/admin/v1/dags/dag-e2e-1/nodes/ingest/complete"
        ))
        .json(&json!({ "output": { "docs": 4 } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(step1["newly_ready"], json!(["web", "sec"]));

    // 4. Complete web & sec -> unlocks report (fan-in)
    let _: Value = client
        .post(format!("{base}/admin/v1/dags/dag-e2e-1/nodes/web/complete"))
        .json(&json!({ "output": { "articles": 10 } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let step3: Value = client
        .post(format!("{base}/admin/v1/dags/dag-e2e-1/nodes/sec/complete"))
        .json(&json!({ "output": { "10k": true } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(step3["newly_ready"], json!(["report"]));

    // 5. Complete report -> DAG transitions to completed
    let final_res: Value = client
        .post(format!(
            "{base}/admin/v1/dags/dag-e2e-1/nodes/report/complete"
        ))
        .json(&json!({ "output": { "verdict": "approved" } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(final_res["dag"]["status"], "completed");

    // 6. Verify failure propagation skips downstream nodes
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/dags"))
            .json(&json!({
                "id": "dag-e2e-fail",
                "name": "failing-flow",
                "nodes": [
                    { "id": "n1", "action": "step.1", "depends_on": [] },
                    { "id": "n2", "action": "step.2", "depends_on": ["n1"] }
                ]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    let failed: Value = client
        .post(format!("{base}/admin/v1/dags/dag-e2e-fail/nodes/n1/fail"))
        .json(&json!({ "reason": "upstream timeout" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["nodes"][1]["status"], "skipped");

    let list: Value = client
        .get(format!("{base}/admin/v1/dags"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["dags"].as_array().unwrap().len(), 2);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
