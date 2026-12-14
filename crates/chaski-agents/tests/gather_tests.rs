//! Tests for [`GatherCoordinator`] Scatter-Gather / Fan-In barriers and partial timeout handling.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use chaski_agents::{CreateGatherRequest, GatherCoordinator, GatherStatus};
use chaski_core::{Broker, now_ns};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn gather_coordinator_fan_in_completion_and_partial_timeout() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let coord = GatherCoordinator::new(Arc::clone(&broker));

    // 1. Named 3-agent fan-in barrier
    let g1 = coord
        .create(CreateGatherRequest {
            id: Some("report-gather-1".to_owned()),
            namespace: "default".to_owned(),
            correlation_id: "report-42".to_owned(),
            target_stream: "reports.consolidated".to_owned(),
            expected_sources: vec![
                "financial-agent".to_owned(),
                "legal-agent".to_owned(),
                "security-agent".to_owned(),
            ],
            expected_count: 0,
            timeout_ms: 0,
            emit_partial_on_timeout: true,
        })
        .await
        .unwrap();
    assert_eq!(g1.status, GatherStatus::Waiting);

    let after_1 = coord
        .contribute("report-gather-1", "financial-agent", json!({"risk": "low"}))
        .await
        .unwrap();
    assert_eq!(after_1.status, GatherStatus::Waiting);

    let after_2 = coord
        .contribute("report-gather-1", "legal-agent", json!({"clauses": 2}))
        .await
        .unwrap();
    assert_eq!(after_2.status, GatherStatus::Waiting);

    let after_3 = coord
        .contribute("report-gather-1", "security-agent", json!({"cve": 0}))
        .await
        .unwrap();
    assert_eq!(after_3.status, GatherStatus::Completed);
    assert_eq!(after_3.emitted_sequence, Some(1));

    let events = broker
        .read_events("default", "reports.consolidated", 1, 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    let ev = events[0].event.as_ref().unwrap();
    assert_eq!(ev.event_type, "gather.completed");
    let body: Value = serde_json::from_slice(&ev.payload).unwrap();
    assert_eq!(body["received_count"], 3);
    assert_eq!(body["results"]["financial-agent"]["risk"], "low");

    // 2. Partial timeout emission when one worker never responds
    let g2 = coord
        .create(CreateGatherRequest {
            id: Some("report-gather-2".to_owned()),
            namespace: "default".to_owned(),
            correlation_id: "report-99".to_owned(),
            target_stream: "reports.consolidated".to_owned(),
            expected_sources: vec!["fast-agent".to_owned(), "slow-agent".to_owned()],
            expected_count: 0,
            timeout_ms: 100,
            emit_partial_on_timeout: true,
        })
        .await
        .unwrap();
    coord
        .contribute("report-gather-2", "fast-agent", json!({"ok": true}))
        .await
        .unwrap();

    let expired = coord.sweep_timeouts(g2.created_at_ns + 500_000_000).await;
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].status, GatherStatus::TimedOutPartial);

    let events2 = broker
        .read_events("default", "reports.consolidated", 1, 10)
        .await
        .unwrap();
    assert_eq!(events2.len(), 2);
    assert_eq!(
        events2[1].event.as_ref().unwrap().event_type,
        "gather.partial_timeout"
    );
    let _ = now_ns();
}
