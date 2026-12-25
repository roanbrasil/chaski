//! Tests for the Event-Sourced [`SagaOrchestrator`] (`_sys.sagas`), reverse LIFO
//! compensation, human escalation, and crash recovery via log folding.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use chaski_agents::{
    SAGAS_STREAM, SagaOrchestrator, SagaStatus, SagaStepDef, SagaStepStatus, StartSagaRequest,
};
use chaski_core::Broker;
use serde_json::json;
use tempfile::tempdir;

fn refund_steps() -> Vec<SagaStepDef> {
    vec![
        SagaStepDef {
            name: "lookup_invoice".to_owned(),
            action: "billing.lookup_invoice".to_owned(),
            compensation: None,
            payload: json!({"invoice": "INV-1001"}),
        },
        SagaStepDef {
            name: "issue_refund".to_owned(),
            action: "billing.issue_refund".to_owned(),
            compensation: Some("billing.reverse_refund".to_owned()),
            payload: json!({"amount": 480}),
        },
        SagaStepDef {
            name: "send_reply".to_owned(),
            action: "comms.send_reply".to_owned(),
            compensation: None,
            payload: json!({"channel": "email"}),
        },
    ]
}

#[tokio::test]
async fn saga_orchestrator_compensation_escalation_and_event_sourced_crash_recovery() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let orch = SagaOrchestrator::new(Arc::clone(&broker));

    // 1. Refund saga fails on final step `send_reply` -> schedules reverse compensation for `issue_refund`
    let s1 = orch
        .start(StartSagaRequest {
            id: Some("saga-refund-1".to_owned()),
            namespace: "default".to_owned(),
            name: "refund_saga".to_owned(),
            steps: refund_steps(),
        })
        .await
        .unwrap();
    assert_eq!(s1.status, SagaStatus::Running);
    assert_eq!(s1.steps[0].status, SagaStepStatus::InProgress);

    orch.complete_step("saga-refund-1", "lookup_invoice", json!({"amount": 480}))
        .await
        .unwrap();
    orch.complete_step(
        "saga-refund-1",
        "issue_refund",
        json!({"refund_id": "rf-9"}),
    )
    .await
    .unwrap();

    // Simulate crash & fresh orchestrator folding `_sys.sagas` before final step!
    let recovered = SagaOrchestrator::new(Arc::clone(&broker));
    let count = recovered.rebuild_from_log("default").await.unwrap();
    assert_eq!(count, 1);
    let rec = recovered.get("saga-refund-1").await.unwrap();
    assert_eq!(rec.current_step_index, 2);
    assert_eq!(rec.steps[1].output, Some(json!({"refund_id": "rf-9"})));

    // Now `send_reply` fails permanently -> automatic reverse compensation for `issue_refund`
    let failing = recovered
        .fail_step("saga-refund-1", "send_reply", "SMTP 550 bounced")
        .await
        .unwrap();
    assert_eq!(failing.status, SagaStatus::Compensating);
    assert_eq!(
        failing.pending_compensations,
        vec!["issue_refund".to_owned()]
    );

    // Complete compensation -> Compensated
    let compensated = recovered
        .complete_compensation("saga-refund-1", "issue_refund")
        .await
        .unwrap();
    assert_eq!(compensated.status, SagaStatus::Compensated);
    assert_eq!(compensated.pending_compensations.len(), 0);

    // 2. Compensation failure -> Escalated to human
    recovered
        .start(StartSagaRequest {
            id: Some("saga-escalate".to_owned()),
            namespace: "default".to_owned(),
            name: "refund_saga".to_owned(),
            steps: refund_steps(),
        })
        .await
        .unwrap();
    recovered
        .complete_step("saga-escalate", "lookup_invoice", json!({}))
        .await
        .unwrap();
    recovered
        .complete_step("saga-escalate", "issue_refund", json!({}))
        .await
        .unwrap();
    recovered
        .fail_step("saga-escalate", "send_reply", "timeout")
        .await
        .unwrap();
    let escalated = recovered
        .fail_compensation("saga-escalate", "issue_refund", "gateway rejected reversal")
        .await
        .unwrap();
    assert_eq!(escalated.status, SagaStatus::Escalated);

    // Verify `_sys.sagas` persisted all transitions
    let events = broker
        .read_events("default", SAGAS_STREAM, 1, 50)
        .await
        .unwrap();
    assert_eq!(events.len(), 10);
}

#[tokio::test]
async fn a_restart_brings_back_every_saga_in_its_last_state() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let orch = SagaOrchestrator::new(Arc::clone(&broker));
    for i in 0..300 {
        let id = format!("saga-{i}");
        orch.start(StartSagaRequest {
            id: Some(id.clone()),
            namespace: if i % 3 == 0 { "team-b" } else { "default" }.to_owned(),
            name: "refund_saga".to_owned(),
            steps: refund_steps(),
        })
        .await
        .unwrap();
        for step in ["lookup_invoice", "issue_refund"] {
            orch.complete_step(&id, step, json!({})).await.unwrap();
        }
    }

    let recovered = SagaOrchestrator::new(Arc::clone(&broker));
    assert_eq!(recovered.rebuild_all().await.unwrap(), 300);
    assert_eq!(
        serde_json::to_value(recovered.list(None).await).unwrap(),
        serde_json::to_value(orch.list(None).await).unwrap()
    );
}

#[tokio::test]
async fn an_unreadable_namespace_does_not_hold_back_the_others() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let orch = SagaOrchestrator::new(Arc::clone(&broker));
    for namespace in ["a", "b", "c"] {
        orch.start(StartSagaRequest {
            id: Some(namespace.to_owned()),
            namespace: namespace.to_owned(),
            name: "refund_saga".to_owned(),
            steps: refund_steps(),
        })
        .await
        .unwrap();
    }
    // Damage the stored event of "b" while the broker has it open.
    let mut pending = vec![dir.path().to_path_buf()];
    let mut damaged = 0;
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(std::fs::read_dir(path).unwrap().map(|e| e.unwrap().path()));
        } else if path.extension().is_some_and(|e| e == "seg")
            && path.components().any(|c| c.as_os_str() == "b")
        {
            let mut bytes = std::fs::read(&path).unwrap();
            let at = bytes.windows(11).position(|w| w == b"refund_saga").unwrap();
            bytes[at] ^= 1;
            std::fs::write(&path, bytes).unwrap();
            damaged += 1;
        }
    }
    assert_eq!(damaged, 1);

    let recovered = SagaOrchestrator::new(Arc::clone(&broker));
    assert!(recovered.rebuild_from_log("b").await.is_err());
    assert_eq!(recovered.rebuild_all().await.unwrap(), 2);
    assert!(recovered.get("a").await.is_some() && recovered.get("c").await.is_some());
}
