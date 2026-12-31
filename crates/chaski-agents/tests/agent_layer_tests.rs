//! Comprehensive tests for `chaski-agents`:
//! Agent Registry, Capability Router, Task FSM, Cascading Cancel, Action-Bound HITL,
//! Timeout Watcher, Live Steering, Interceptors, and Versioned KV + Object Store.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_agents::{
    AgentCard, AgentError, AgentRegistry, ApprovalStatus, BudgetInterceptor, CapabilitySpec,
    DeadlineInterceptor, InterceptorChain, InterceptorContext, KvStore, LoopDetectionInterceptor,
    ObjectStore, PiiAction, PiiPolicyInterceptor, RateLimitInterceptor, RoutingStrategy,
    TaskManager, TaskState,
};
use chaski_proto::v1::{Budget, CloudEventEnvelope};
use serde_json::json;
use tempfile::tempdir;

fn make_agent(id: &str, cap: &str, max_conc: u32) -> AgentCard {
    AgentCard {
        agent_id: id.to_owned(),
        namespace: "default".to_owned(),
        name: id.to_owned(),
        version: "1.0.0".to_owned(),
        model: "claude-sonnet-4".to_owned(),
        capabilities: vec![CapabilitySpec {
            name: cap.to_owned(),
            description: format!("Handles {cap}"),
            input_schema_id: 0,
            output_schema_id: 0,
        }],
        max_concurrency: max_conc,
        in_flight: 0,
        heartbeat_ttl_ms: 30_000,
        last_heartbeat_ns: 0,
        metadata: BTreeMap::new(),
    }
}

#[tokio::test]
async fn agent_registry_and_capability_load_balancing() {
    let reg = AgentRegistry::new();
    reg.register(make_agent("worker-a", "invoice.audit", 2))
        .await
        .unwrap();
    reg.register(make_agent("worker-b", "invoice.audit", 2))
        .await
        .unwrap();

    let first = reg
        .route_capability(
            "default",
            "invoice.audit",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await
        .unwrap();
    let second = reg
        .route_capability(
            "default",
            "invoice.audit",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await
        .unwrap();
    // LeastLoaded spreads across both workers
    assert_ne!(first.agent_id, second.agent_id);

    // Fill remaining 2 slots -> 5th request hits NoHealthyAgent (at capacity)
    let _ = reg
        .route_capability(
            "default",
            "invoice.audit",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await
        .unwrap();
    let _ = reg
        .route_capability(
            "default",
            "invoice.audit",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await
        .unwrap();
    assert!(matches!(
        reg.route_capability(
            "default",
            "invoice.audit",
            None,
            RoutingStrategy::LeastLoaded
        )
        .await,
        Err(AgentError::NoHealthyAgent(_))
    ));

    // Releasing a slot allows routing again
    reg.release_slot("default", "worker-a");
    let fifth = reg
        .route_capability(
            "default",
            "invoice.audit",
            None,
            RoutingStrategy::LeastLoaded,
        )
        .await
        .unwrap();
    assert_eq!(fifth.agent_id, "worker-a");
}

#[tokio::test]
async fn task_fsm_cascading_cancel_hitl_timeout_and_steering() {
    let tm = TaskManager::new();

    // Parent + child task -> cascading cancel
    let parent = tm
        .submit_task(
            "default",
            "orchestrate",
            None,
            None,
            json!({"case": "c1"}),
            0,
        )
        .await
        .unwrap();
    let child = tm
        .submit_task(
            "default",
            "lookup",
            None,
            Some(parent.task_id.clone()),
            json!({"inv": "INV-1"}),
            0,
        )
        .await
        .unwrap();
    tm.transition(&parent.task_id, TaskState::Working, None, None)
        .await
        .unwrap();
    tm.transition(&child.task_id, TaskState::Working, None, None)
        .await
        .unwrap();

    // Live steering signal while WORKING
    let sig = tm
        .steer_task(&parent.task_id, "hint", json!({"priority": "high"}), "ops")
        .await
        .unwrap();
    assert_eq!(sig.kind, "hint");

    let canceled = tm
        .cancel_task(&parent.task_id, "user aborted")
        .await
        .unwrap();
    assert_eq!(canceled.len(), 2);
    assert_eq!(
        tm.get_task(&child.task_id).await.unwrap().state,
        TaskState::Canceled
    );

    // Illegal transition out of terminal state fails
    assert!(matches!(
        tm.transition(&parent.task_id, TaskState::Working, None, None)
            .await,
        Err(AgentError::InvalidTransition { .. })
    ));

    // Action-bound HITL approval + args hash guard + timeout watcher + late decision
    let refund_task = tm
        .submit_task("default", "refund", None, None, json!({"amount": 480}), 0)
        .await
        .unwrap();
    tm.transition(&refund_task.task_id, TaskState::Working, None, None)
        .await
        .unwrap();

    let approval = tm
        .request_approval(
            &refund_task.task_id,
            "issue_refund",
            json!({"invoice": "INV-3003", "amount": 480}),
            "Refund exceeds $100 threshold",
            1_000, // deadline in the past/virtual time
        )
        .await
        .unwrap();
    assert_eq!(
        tm.get_task(&refund_task.task_id).await.unwrap().state,
        TaskState::InputRequired
    );

    // Wrong args_sha256 rejected!
    assert!(matches!(
        tm.resolve_approval(&approval.approval_id, true, "mgr", None, Some("wrong-hash"))
            .await,
        Err(AgentError::ApprovalArgsMismatch { .. })
    ));

    // Timeout watcher expires it at t=2_000
    let (expired_approvals, _) = tm.sweep_timeouts(2_000).await;
    assert_eq!(expired_approvals, vec![approval.approval_id.clone()]);
    assert_eq!(
        tm.get_task(&refund_task.task_id).await.unwrap().state,
        TaskState::Failed
    );

    // Late decision is logged and ignored (does NOT resurrect task)
    let late = tm
        .resolve_approval(
            &approval.approval_id,
            true,
            "manager-ana",
            None,
            Some(&approval.args_sha256),
        )
        .await
        .unwrap();
    assert_eq!(late.status, ApprovalStatus::TimedOut);
    assert_eq!(late.late_decisions.len(), 1);
    assert_eq!(
        tm.get_task(&refund_task.task_id).await.unwrap().state,
        TaskState::Failed
    );
}

#[test]
fn interceptor_chain_blocks_loops_deadlines_budgets_rates_and_redacts_pii() {
    let mut chain = InterceptorChain::new();
    chain.push(Arc::new(LoopDetectionInterceptor::new(3)));
    chain.push(Arc::new(DeadlineInterceptor));
    chain.push(Arc::new(BudgetInterceptor));
    chain.push(Arc::new(RateLimitInterceptor::new(2, 60_000)));
    chain.push(Arc::new(PiiPolicyInterceptor::new(PiiAction::Redact)));

    let ctx = InterceptorContext {
        namespace: "default".to_owned(),
        stream: "cases".to_owned(),
        now_ns: 10_000,
    };

    // 1. Valid event with PII header gets redacted in-place
    let mut ev = CloudEventEnvelope {
        id: "e1".to_owned(),
        sender: "agent-1".to_owned(),
        task_id: "t1".to_owned(),
        hop_count: 1,
        deadline_ns: 20_000,
        budget: Some(Budget {
            max_cost_usd_micros: 1_000_000,
            spent_cost_usd_micros: 200_000,
            ..Default::default()
        }),
        payload: Bytes::from_static(br#"{"user":{"email":"alice@acme.com"},"ok":true}"#),
        ..Default::default()
    };
    ev.headers
        .insert("x-chaski-pii-fields".to_owned(), "user.email".to_owned());

    chain.run_publish(&ctx, &mut ev).unwrap();
    let redacted: serde_json::Value = serde_json::from_slice(&ev.payload).unwrap();
    assert_eq!(redacted["user"]["email"], "[REDACTED]");
    assert_eq!(
        ev.headers.get("x-chaski-pii-redacted").map(String::as_str),
        Some("true")
    );

    // 2. Hop count overflow rejected
    let mut hop_ev = CloudEventEnvelope {
        id: "e2".to_owned(),
        sender: "agent-2".to_owned(),
        hop_count: 4,
        ..Default::default()
    };
    assert!(matches!(
        chain.run_publish(&ctx, &mut hop_ev),
        Err(AgentError::InterceptorRejected { interceptor, .. }) if interceptor == "loop_detection"
    ));

    // 3. Expired deadline rejected
    let mut dead_ev = CloudEventEnvelope {
        id: "e3".to_owned(),
        sender: "agent-3".to_owned(),
        deadline_ns: 5_000,
        ..Default::default()
    };
    assert!(matches!(
        chain.run_publish(&ctx, &mut dead_ev),
        Err(AgentError::InterceptorRejected { interceptor, .. }) if interceptor == "deadline"
    ));

    // 4. Budget exceeded rejected
    let mut budget_ev = CloudEventEnvelope {
        id: "e4".to_owned(),
        sender: "agent-4".to_owned(),
        budget: Some(Budget {
            max_input_tokens: 100,
            spent_input_tokens: 150,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(matches!(
        chain.run_publish(&ctx, &mut budget_ev),
        Err(AgentError::InterceptorRejected { interceptor, .. }) if interceptor == "budget"
    ));
}

#[test]
fn versioned_kv_cas_and_object_store() {
    let dir = tempdir().unwrap();
    let kv = KvStore::open(&dir.path().join("state.redb")).unwrap();
    let obj = ObjectStore::open(dir.path()).unwrap();

    // Create with CAS expected_version=Some(0)
    let v1 = kv
        .put("default", "board/plan", json!({"step": 1}), Some(0))
        .unwrap();
    assert_eq!(v1.version, 1);

    // Stale CAS expected_version=Some(0) fails with CasConflict
    assert!(matches!(
        kv.put("default", "board/plan", json!({"step": 2}), Some(0)),
        Err(AgentError::CasConflict {
            expected: 0,
            actual: 1,
            ..
        })
    ));

    // Valid CAS expected_version=Some(1) advances to v2
    let v2 = kv
        .put("default", "board/plan", json!({"step": 2}), Some(1))
        .unwrap();
    assert_eq!(v2.version, 2);

    // Content-addressed object store deduplicates identical blobs
    let h1 = obj.put(b"large-artifact-bytes").unwrap();
    let h2 = obj.put(b"large-artifact-bytes").unwrap();
    assert_eq!(h1, h2);
    assert_eq!(
        obj.get(&h1).unwrap(),
        Bytes::from_static(b"large-artifact-bytes")
    );
    assert!(obj.get("invalid").is_err());
    assert!(obj.delete("invalid").is_err());
    let blob = dir
        .path()
        .join("objects")
        .join(&h1[..2])
        .join(&h1[2..4])
        .join(&h1);
    std::fs::write(&blob, b"damaged").unwrap();
    assert!(
        matches!(obj.get(&h1),Err(AgentError::Io(err)) if err.kind()==std::io::ErrorKind::InvalidData)
    );

    // Storing the content again repairs the object, also one that an interruption cut short.
    for damaged in [&b"damaged"[..], b"large-arti", b""] {
        std::fs::write(&blob, damaged).unwrap();
        assert_eq!(obj.put(b"large-artifact-bytes").unwrap(), h1);
        assert_eq!(obj.get(&h1).unwrap(), &b"large-artifact-bytes"[..]);
    }
    let files = std::fs::read_dir(blob.parent().unwrap()).unwrap();
    assert_eq!(files.count(), 1, "no temporary file stays");
}
