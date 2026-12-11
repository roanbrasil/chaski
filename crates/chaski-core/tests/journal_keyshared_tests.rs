#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use chaski_core::{Broker, BrokerError, ExecutionJournal, KeySharedDispatcher};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn idempotency_payload_hash_guard_journal_and_key_shared_dispatch() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();

    let mut cfg = StreamConfig::new("default", "payments");
    cfg.schemaless = true;
    broker.create_stream(cfg).unwrap();

    // 1. Same message_id + same payload -> deduplicated cleanly
    let first = broker
        .publish(
            "default",
            "payments",
            CloudEventEnvelope {
                id: "pay-key-1".to_owned(),
                event_type: "payment.charge".to_owned(),
                payload: Bytes::from_static(br#"{"amount":100}"#),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!first.deduplicated);

    let dup = broker
        .publish(
            "default",
            "payments",
            CloudEventEnvelope {
                id: "pay-key-1".to_owned(),
                event_type: "payment.charge".to_owned(),
                payload: Bytes::from_static(br#"{"amount":100}"#),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(dup.deduplicated);
    assert_eq!(dup.sequence, first.sequence);

    // 2. Same message_id + DIFFERENT payload -> IdempotencyConflict!
    let conflict = broker
        .publish(
            "default",
            "payments",
            CloudEventEnvelope {
                id: "pay-key-1".to_owned(),
                event_type: "payment.charge".to_owned(),
                payload: Bytes::from_static(br#"{"amount":9999}"#),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(conflict, BrokerError::IdempotencyConflict { .. }));

    // 3. Durable Execution Journal (`_sys.journal.<task_id>`) + LLM input_event_id cache
    let journal = ExecutionJournal::new(broker.clone());
    let s1 = journal
        .record_step(
            "task-42",
            "llm:classify",
            "evt-in-1",
            "llm",
            json!({"label": "urgent", "confidence": 0.97}),
        )
        .await
        .unwrap();

    // Re-recording the same step after a simulated crash returns cached step idempotently!
    let s1_replay = journal
        .record_step(
            "task-42",
            "llm:classify",
            "evt-in-1",
            "llm",
            json!({"label": "different-if-recomputed"}),
        )
        .await
        .unwrap();
    assert_eq!(s1_replay.result, s1.result);

    let by_evt = journal
        .get_by_input_event("task-42", "evt-in-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_evt.step_key, "llm:classify");

    // 4. `key_shared` dispatcher: 5 consumers > 1 partition, preserving per-key ordering!
    let ks = KeySharedDispatcher::new();
    for i in 1..=5 {
        ks.register_consumer(format!("llm-worker-{i}")).await;
    }
    assert_eq!(ks.consumer_count().await, 5);

    let owner_a = ks.try_acquire_key("customer-1").await.unwrap();
    // Same key cannot be dispatched concurrently while in-flight!
    assert!(ks.try_acquire_key("customer-1").await.is_none());
    // Different key CAN be dispatched in parallel!
    let _owner_b = ks.try_acquire_key("customer-2").await.unwrap();

    // After ack/release, `customer-1` consistently routes back to the same consumer!
    assert!(ks.release_key("customer-1").await);
    let owner_a2 = ks.try_acquire_key("customer-1").await.unwrap();
    assert_eq!(owner_a2, owner_a);
}
