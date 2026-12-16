#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use chaski_server::{ServerConfig, spawn_server};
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
async fn goal_watchdog_progress_and_sla_breach_sweep() {
    let (base, _dir, shutdown) = start_test_server().await;
    let client = reqwest::Client::new();

    // 1. Create two goals: one that will be achieved, one that will breach SLA
    let g1: Value = client
        .post(format!("{base}/admin/v1/goals"))
        .json(&json!({
            "id": "goal-onboard",
            "objective": "Complete enterprise customer onboarding",
            "target_id": "dag-onboard-1",
            "deadline_ms": 60_000,
            "success_criteria": "All KYC checks green",
            "on_breach": "emit_replan"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g1["status"], "active");

    let g2: Value = client
        .post(format!("{base}/admin/v1/goals"))
        .json(&json!({
            "id": "goal-triage",
            "objective": "Resolve P1 incident within SLA",
            "target_id": "task-p1-42",
            "deadline_ms": 1_000,
            "on_breach": "escalate_hitl"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let g2_deadline = g2["deadline_at_ns"].as_i64().unwrap();

    // 2. Mark goal-onboard as achieved
    let achieved: Value = client
        .post(format!("{base}/admin/v1/goals/goal-onboard/progress"))
        .json(&json!({ "progress_pct": 100, "note": "KYC approved", "achieved": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(achieved["status"], "achieved");

    // 3. Sweep with now_override_ns past g2's deadline -> should breach g2 only
    let sweep: Value = client
        .post(format!("{base}/admin/v1/goals/sweep"))
        .json(&json!({ "now_override_ns": g2_deadline + 1_000 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sweep["breached_count"], 1);
    assert_eq!(sweep["breached_goals"][0]["id"], "goal-triage");
    assert_eq!(sweep["breached_goals"][0]["status"], "sla_breached");

    // 4. Verify _sys.goals stream recorded goal.created, goal.achieved, and goal.hitl_escalated
    let events: Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/_sys.goals/events?from=0&limit=20"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let types: Vec<&str> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["type"].as_str().or_else(|| e["event_type"].as_str()))
        .collect();
    assert!(types.contains(&"goal.created"));
    assert!(types.contains(&"goal.achieved"));
    assert!(types.contains(&"goal.hitl_escalated"));

    let _ = shutdown.send(());
}

#[tokio::test]
async fn feedback_loop_persists_to_stream_and_chaskidb_episodic_memory() {
    let (base, _dir, shutdown) = start_test_server().await;
    let client = reqwest::Client::new();

    // Submit feedback with store_in_chaskidb = true
    let fb: Value = client
        .post(format!("{base}/v1/feedback"))
        .json(&json!({
            "rating": 5,
            "lesson": "Always check pix refund idempotency key before retrying payment gateway",
            "agent_id": "billing-agent-v2",
            "prompt_ref": "billing-triage@prod",
            "tags": ["pix", "idempotency"],
            "store_in_chaskidb": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let node_id = fb["chaskidb_node_id"].as_str().unwrap();
    assert!(node_id.starts_with("lesson-fb-"));

    // Verify list feedback returns avg_rating
    let list: Value = client
        .get(format!("{base}/v1/feedback"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["count"], 1);
    assert_eq!(list["avg_rating"], 5.0);

    // Verify the episodic Lesson is immediately searchable in ChaskiDB via GraphRAG BM25
    let rag: Value = client
        .post(format!("{base}/v1/db/rag"))
        .json(&json!({
            "query": "pix refund idempotency key",
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let seeds = rag["seed_hits"].as_array().unwrap();
    assert!(
        seeds.iter().any(|s| s["node"]["id"] == node_id),
        "expected ChaskiDB RAG to retrieve lesson node {node_id}, got: {rag}"
    );

    let _ = shutdown.send(());
}

#[tokio::test]
async fn reasoning_policy_injects_directive_and_enforces_min_steps() {
    let (base, _dir, shutdown) = start_test_server().await;
    let client = reqwest::Client::new();

    // 1. Configure CoT policy with min_reasoning_steps = 2
    let policy: Value = client
        .put(format!("{base}/admin/v1/ai/reasoning-policy"))
        .json(&json!({
            "mode": "cot",
            "effort": "high",
            "min_reasoning_steps": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(policy["mode"], "cot");

    // 2. Apply policy to a prompt -> system directive + reasoning_effort injected
    let applied: Value = client
        .post(format!("{base}/admin/v1/ai/reasoning-policy/apply"))
        .json(&json!({
            "messages": [{ "role": "user", "content": "Diagnose latency spike" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(applied["reasoning_effort"], "high");
    assert_eq!(applied["messages"][0]["role"], "system");
    assert!(
        applied["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("reasoning_steps")
    );

    // 3. Candidate output with < 2 steps must be rejected with 422
    let bad_resp = client
        .post(format!("{base}/admin/v1/ai/reasoning-policy/apply"))
        .json(&json!({
            "messages": [{ "role": "user", "content": "Diagnose latency spike" }],
            "candidate_output": { "reasoning_steps": ["only one step"], "answer": "restart" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status().as_u16(), 422);

    // 4. Candidate output with >= 2 steps passes with 200
    let ok_resp = client
        .post(format!("{base}/admin/v1/ai/reasoning-policy/apply"))
        .json(&json!({
            "messages": [{ "role": "user", "content": "Diagnose latency spike" }],
            "candidate_output": {
                "reasoning_steps": ["Check p99 DB lock wait", "Correlate with deploy SHA"],
                "answer": "Rollback migration 042"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status().as_u16(), 200);

    let _ = shutdown.send(());
}
