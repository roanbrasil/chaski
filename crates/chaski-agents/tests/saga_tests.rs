//! Tests for the Event-Sourced [`SagaOrchestrator`] (`_sys.sagas`), reverse LIFO
//! compensation, human escalation, and crash recovery via log folding.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use chaski_agents::{
    SAGAS_STREAM, SagaOrchestrator, SagaStatus, SagaStepDef, SagaStepStatus, StartSagaRequest,
};
use chaski_core::Broker;
use chaski_proto::v1::CloudEventEnvelope;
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

fn refund(id: &str) -> StartSagaRequest {
    StartSagaRequest {
        id: Some(id.to_owned()),
        namespace: "default".to_owned(),
        name: "refund_saga".to_owned(),
        steps: refund_steps(),
    }
}

#[tokio::test]
async fn repeated_saga_calls_change_nothing() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let orch = SagaOrchestrator::new(Arc::clone(&broker));
    let stored = async || {
        let events = broker.read_events("default", SAGAS_STREAM, 1, 50).await;
        events.unwrap().len()
    };
    orch.start(refund("s")).await.unwrap();
    // A step that has not started cannot be completed or failed.
    for step in ["issue_refund", "send_reply"] {
        assert!(orch.complete_step("s", step, json!(0)).await.is_err());
        assert!(orch.fail_step("s", step, "no").await.is_err());
    }
    let first = orch.complete_step("s", "lookup_invoice", json!(1)).await;
    let again = orch.complete_step("s", "lookup_invoice", json!(2)).await;
    assert_eq!(json!(again.unwrap()), json!(first.unwrap()));
    let saga = orch.get("s").await.unwrap();
    assert_eq!(saga.steps[0].output, Some(json!(1)));
    assert_eq!(saga.steps[1].status, SagaStepStatus::InProgress);
    assert_eq!(saga.steps[2].status, SagaStepStatus::Pending);
    assert!(orch.fail_step("s", "lookup_invoice", "no").await.is_err());

    // The ID keeps its saga.
    assert_eq!(json!(orch.start(refund("s")).await.unwrap()), json!(saga));
    let mut other = refund("s");
    other.steps.pop();
    assert!(orch.start(other).await.is_err());
    let mut other = refund("s");
    other.namespace = "team-b".to_owned();
    assert!(orch.start(other).await.is_err());
    let mut twice = refund("twice");
    twice.steps[1].name = "lookup_invoice".to_owned();
    assert!(orch.start(twice).await.is_err());
    assert_eq!(json!(orch.get("s").await.unwrap()), json!(saga));
    assert_eq!(stored().await, 2);

    orch.complete_step("s", "issue_refund", json!(3))
        .await
        .unwrap();
    for _ in 0..2 {
        let saga = orch.fail_step("s", "send_reply", "bounced").await.unwrap();
        assert_eq!(saga.pending_compensations, ["issue_refund"]);
    }
    assert!(
        orch.complete_compensation("s", "lookup_invoice")
            .await
            .is_err()
    );
    for _ in 0..2 {
        let saga = orch.complete_compensation("s", "issue_refund").await;
        assert_eq!(saga.unwrap().status, SagaStatus::Compensated);
    }
    assert_eq!(stored().await, 5);
}

#[tokio::test]
async fn a_change_that_was_stored_but_not_answered_is_not_made_twice() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    // `behind` does not learn what `ahead` stores, like a call whose answer was an error.
    let ahead = SagaOrchestrator::new(Arc::clone(&broker));
    let behind = SagaOrchestrator::new(Arc::clone(&broker));
    behind.start(refund("s")).await.unwrap();
    ahead.rebuild_all().await.unwrap();

    ahead
        .complete_step("s", "lookup_invoice", json!(1))
        .await
        .unwrap();
    let saga = behind
        .complete_step("s", "lookup_invoice", json!(2))
        .await
        .unwrap();
    assert_eq!(json!(saga), json!(ahead.get("s").await.unwrap()));
    // The other outcome is refused instead of overwriting the stored one.
    ahead
        .complete_step("s", "issue_refund", json!(3))
        .await
        .unwrap();
    assert!(behind.fail_step("s", "issue_refund", "no").await.is_err());
    assert_eq!(
        json!(behind.get("s").await.unwrap()),
        json!(ahead.get("s").await.unwrap())
    );

    // A saga that this node does not know is not started again.
    ahead.start(refund("new")).await.unwrap();
    ahead
        .complete_step("new", "lookup_invoice", json!(1))
        .await
        .unwrap();
    let saga = behind.start(refund("new")).await.unwrap();
    assert_eq!(json!(saga), json!(ahead.get("new").await.unwrap()));

    let fresh = SagaOrchestrator::new(Arc::clone(&broker));
    fresh.rebuild_all().await.unwrap();
    assert_eq!(json!(fresh.list(None).await), json!(ahead.list(None).await));
    let events = broker.read_events("default", SAGAS_STREAM, 1, 50).await;
    assert_eq!(events.unwrap().len(), 5);
}

#[tokio::test]
async fn a_change_that_cannot_be_stored_leaves_the_saga_as_it_was() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let orch = SagaOrchestrator::new(Arc::clone(&broker));
    let before = orch.start(refund("s")).await.unwrap();
    // Something else took the ID of the next event.
    let other = CloudEventEnvelope {
        id: "saga:s:1".to_owned(),
        event_type: "other".to_owned(),
        payload: "{}".into(),
        ..Default::default()
    };
    broker
        .publish("default", SAGAS_STREAM, other)
        .await
        .unwrap();
    assert!(
        orch.complete_step("s", "lookup_invoice", json!(1))
            .await
            .is_err()
    );
    assert_eq!(json!(orch.get("s").await.unwrap()), json!(before));
}
