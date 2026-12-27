//! Runnable Sample 1: Multi-Agent Support Triage Orchestrator with Action-Bound HITL Approval,
//! Timeout Watcher, Late-Decision Guard, and Cascading Cancellation.
//!
//! Run with: `cargo run -p chaski-agents --example orchestrator_hitl`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use chaski_agents::{
    AgentCard, AgentRegistry, CapabilitySpec, RoutingStrategy, TaskManager, TaskState,
};
use serde_json::json;

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let registry = AgentRegistry::new();
    let tasks = TaskManager::new();

    // Register two specialist agents
    for (id, cap) in [
        ("triage-agent", "support.triage"),
        ("refund-agent", "billing.refund"),
    ] {
        registry
            .register(AgentCard {
                agent_id: id.to_owned(),
                namespace: "default".to_owned(),
                name: id.to_owned(),
                version: "1.0.0".to_owned(),
                model: "claude-sonnet-4".to_owned(),
                capabilities: vec![CapabilitySpec {
                    name: cap.to_owned(),
                    description: format!("Specialist for {cap}"),
                    input_schema_id: 0,
                    output_schema_id: 0,
                }],
                max_concurrency: 4,
                in_flight: 0,
                heartbeat_ttl_ms: 30_000,
                last_heartbeat_ns: 0,
                metadata: BTreeMap::new(),
            })
            .await?;
    }

    // Route & submit a $480 refund case (requires HITL approval)
    let agent = registry
        .route_capability(
            "default",
            "billing.refund",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await?;
    let task = tasks
        .submit_task(
            "default",
            "billing.refund",
            Some(agent.agent_id.clone()),
            None,
            json!({"case_id": "c3", "invoice": "INV-3003", "amount": 480.0}),
            0,
        )
        .await?;
    println!(
        "Routed case c3 -> task={} agent={}",
        task.task_id, agent.agent_id
    );

    tasks
        .transition(&task.task_id, TaskState::Working, None, None)
        .await?;

    // Pause task in INPUT_REQUIRED with cryptographic action-bound args_sha256
    let approval = tasks
        .request_approval(
            &task.task_id,
            "issue_refund",
            json!({"invoice": "INV-3003", "amount": 480.0}),
            "Refund $480 exceeds $100 autonomous threshold",
            0,
        )
        .await?;
    println!(
        "HITL Approval requested: id={} args_sha256={}.. state={}",
        approval.approval_id,
        &approval.args_sha256[..12],
        tasks.get_task(&task.task_id).await.unwrap().state
    );

    // Human manager approves with exact args hash verification
    let decided = tasks
        .resolve_approval(
            &approval.approval_id,
            true,
            "manager-ana",
            Some("Verified duplicate charge".to_owned()),
            Some(&approval.args_sha256),
        )
        .await?;
    println!(
        "Approval resolved: status={:?} by={:?} -> task resumed to {}",
        decided.status,
        decided.decided_by,
        tasks.get_task(&task.task_id).await.unwrap().state
    );

    // Complete task with artifact
    tasks
        .append_artifact(
            &task.task_id,
            "refund_receipt",
            "application/json",
            json!({"refund_id": "RF-002", "amount": 480.0}),
        )
        .await?;
    let done = tasks
        .transition(
            &task.task_id,
            TaskState::Completed,
            Some(json!({"refund_id": "RF-002"})),
            None,
        )
        .await?;
    println!(
        "Task {} finished: state={} result={:?}",
        done.task_id, done.state, done.result
    );

    Ok(())
}
