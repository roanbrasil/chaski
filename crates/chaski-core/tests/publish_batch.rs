//! Events published together behave like events published one by one.
#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use chaski_core::{Broker, BrokerError};
use chaski_log::{FsyncPolicy, StreamConfig};
use chaski_proto::v1::CloudEventEnvelope;

fn event(id: &str, payload: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.into(),
        source: "test".into(),
        event_type: "test".into(),
        partition_key: id.into(),
        payload: payload.as_bytes().to_vec().into(),
        ..CloudEventEnvelope::default()
    }
}

fn events(range: std::ops::Range<u32>) -> Vec<CloudEventEnvelope> {
    range.map(|n| event(&format!("e{n}"), "x")).collect()
}

fn open(dir: &std::path::Path, partitions: u32, policy: FsyncPolicy) -> Arc<Broker> {
    let broker = Broker::open(dir).unwrap();
    let mut config = StreamConfig::new("default", "orders");
    config.partitions = partitions;
    config.schemaless = true;
    config.fsync_policy = policy;
    broker.create_stream(config).unwrap();
    broker
}

#[tokio::test(flavor = "multi_thread")]
async fn repetitions_and_conflicts_keep_their_place() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open(dir.path(), 1, FsyncPolicy::Os);
    broker
        .publish("", "orders", event("old", "x"))
        .await
        .unwrap();
    let batch = vec![
        event("a", "x"),
        event("old", "x"),
        event("a", "x"),
        event("b", "x"),
        event("a", "other"),
        event("c", "x"),
    ];
    let done = broker.publish_batch("", "orders", batch).await;
    let seen: Vec<_> = done
        .confirmed
        .iter()
        .map(|c| (c.message_id.as_str(), c.sequence, c.deduplicated))
        .collect();
    assert_eq!(
        seen,
        [
            ("a", 2, false),
            ("old", 1, true),
            ("a", 2, true),
            ("b", 3, false)
        ]
    );
    assert!(matches!(
        done.error,
        Some(BrokerError::IdempotencyConflict { .. })
    ));
    let next = broker.publish("", "orders", event("c", "x")).await.unwrap();
    assert_eq!((next.sequence, next.deduplicated), (4, false));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_batch_is_recognized_in_every_partition_and_after_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open(dir.path(), 4, FsyncPolicy::Os);
    let first = broker.publish_batch("", "orders", events(0..50)).await;
    assert!(first.error.is_none());
    assert_eq!(first.confirmed.len(), 50);
    for flush in [false, true] {
        if flush {
            broker.flush().await.unwrap();
        }
        let again = broker.publish_batch("", "orders", events(0..50)).await;
        for (one, two) in first.confirmed.iter().zip(&again.confirmed) {
            assert!(two.deduplicated);
            assert_eq!(
                (&one.message_id, one.partition, one.sequence),
                (&two.message_id, two.partition, two.sequence)
            );
        }
        assert_eq!(again.confirmed.len(), 50);
    }
    let stored = broker.read_events("", "orders", 1, 500).await.unwrap();
    assert_eq!(stored.len(), 50);
}

/// Batches with the same IDs in opposite order must neither block each other nor store twice.
#[tokio::test(flavor = "multi_thread")]
async fn batches_at_the_same_time_store_each_event_once() {
    for policy in [FsyncPolicy::Os, FsyncPolicy::Always] {
        let dir = tempfile::tempdir().unwrap();
        let broker = open(dir.path(), 1, policy);
        broker.segment_writers(2).unwrap();
        let mut tasks = Vec::new();
        for n in 0..8 {
            let broker = Arc::clone(&broker);
            let mut batch = events(0..60);
            if n % 2 == 0 {
                batch.reverse();
            }
            tasks.push(tokio::spawn(async move {
                broker.publish_batch("", "orders", batch).await
            }));
        }
        let mut stored = 0;
        for task in tasks {
            let done = tokio::time::timeout(std::time::Duration::from_secs(30), task)
                .await
                .unwrap()
                .unwrap();
            assert!(done.error.is_none());
            assert_eq!(done.confirmed.len(), 60);
            stored += done.confirmed.iter().filter(|c| !c.deduplicated).count();
        }
        assert_eq!(stored, 60);
        let read = broker.read_events("", "orders", 1, 500).await.unwrap();
        let sequences: Vec<_> = read.iter().map(|d| d.sequence).collect();
        assert_eq!(sequences, (1..=60).collect::<Vec<_>>());
    }
}
