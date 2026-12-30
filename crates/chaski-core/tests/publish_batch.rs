//! Events published together behave like events published one by one.
#![allow(clippy::unwrap_used)]
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chaski_core::{Broker, BrokerError};
use chaski_log::{
    AppendEntriesRequest, AppendEntriesResponse, FsyncPolicy, InMemoryNodeTransport,
    InMemoryRaftNetwork, LogResult, NodeId, RaftNode, RaftTransport, RequestVoteRequest,
    RequestVoteResponse, StreamConfig,
};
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

/// A network that takes its time, and counts the messages with entries.
#[derive(Debug)]
struct SlowNetwork {
    inner: InMemoryNodeTransport,
    rounds: Arc<AtomicUsize>,
}

#[async_trait]
impl RaftTransport for SlowNetwork {
    async fn request_vote(
        &self,
        target: NodeId,
        req: RequestVoteRequest,
    ) -> LogResult<RequestVoteResponse> {
        self.inner.request_vote(target, req).await
    }

    async fn append_entries(
        &self,
        target: NodeId,
        req: AppendEntriesRequest,
    ) -> LogResult<AppendEntriesResponse> {
        if target == 2 && !req.request.entries.is_empty() {
            self.rounds.fetch_add(1, Ordering::Relaxed);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        self.inner.append_entries(target, req).await
    }
}

async fn cluster(
    dir: &std::path::Path,
    partitions: u32,
) -> (Vec<(Arc<Broker>, Arc<RaftNode>)>, Arc<AtomicUsize>) {
    let network = Arc::new(InMemoryRaftNetwork::new());
    let rounds = Arc::new(AtomicUsize::new(0));
    let mut members = Vec::new();
    for id in 1..=3 {
        let transport = Arc::new(SlowNetwork {
            inner: InMemoryNodeTransport::new(id, Arc::clone(&network)),
            rounds: Arc::clone(&rounds),
        });
        let (broker, node) =
            Broker::open_quorum(&dir.join(id.to_string()), id, vec![1, 2, 3], transport)
                .await
                .unwrap();
        network.register(Arc::clone(&node)).await;
        members.push((broker, node));
    }
    assert!(members[0].1.start_election().await);
    let mut config = StreamConfig::new("default", "orders");
    config.partitions = partitions;
    config.schemaless = true;
    members[0].0.create_stream_replicated(config).await.unwrap();
    (members, rounds)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_in_a_cluster_shares_its_rounds_and_keeps_its_order() {
    let dir = tempfile::tempdir().unwrap();
    let (members, rounds) = cluster(dir.path(), 1).await;
    let leader = &members[0].0;
    leader
        .publish("", "orders", event("old", "x"))
        .await
        .unwrap();

    rounds.store(0, Ordering::Relaxed);
    let done = leader.publish_batch("", "orders", events(0..60)).await;
    assert!(done.error.is_none(), "{:?}", done.error);
    let used = rounds.load(Ordering::Relaxed);
    assert!(used < 20, "{used} rounds for 60 events");
    for (n, outcome) in done.confirmed.iter().enumerate() {
        assert_eq!(outcome.message_id, format!("e{n}"));
        assert_eq!(
            (outcome.sequence, outcome.deduplicated),
            (n as u64 + 2, false)
        );
    }
    assert_eq!(done.confirmed.len(), 60);

    // The same places for repetitions and conflicts as on a standalone broker.
    let batch = vec![
        event("a", "x"),
        event("old", "x"),
        event("a", "x"),
        event("b", "x"),
        event("e3", "other"),
        event("c", "x"),
    ];
    let done = leader.publish_batch("", "orders", batch).await;
    let seen: Vec<_> = done
        .confirmed
        .iter()
        .map(|c| (c.message_id.as_str(), c.sequence, c.deduplicated))
        .collect();
    let expected = [
        ("a", 62, false),
        ("old", 1, true),
        ("a", 62, true),
        ("b", 63, false),
    ];
    assert_eq!(seen, expected);
    assert!(matches!(
        done.error,
        Some(BrokerError::IdempotencyConflict { .. })
    ));
    // Nothing after the conflict was stored, and every member has the same events.
    members[0].1.heartbeat().await.unwrap();
    for (broker, _) in &members {
        let stored = broker.read_events("", "orders", 1, 500).await.unwrap();
        assert_eq!(stored.len(), 63);
    }
    let follower = members[1].0.publish_batch("", "orders", events(0..2)).await;
    assert!(follower.confirmed.is_empty() && follower.error.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_at_the_same_time_in_a_cluster_store_each_event_once() {
    let dir = tempfile::tempdir().unwrap();
    let (members, _) = cluster(dir.path(), 4).await;
    let mut tasks = Vec::new();
    for n in 0..6 {
        let broker = Arc::clone(&members[0].0);
        let mut batch = events(0..60);
        if n % 2 == 0 {
            batch.reverse();
        }
        tasks.push(tokio::spawn(async move {
            broker.publish_batch("", "orders", batch).await
        }));
    }
    let mut new = 0;
    for task in tasks {
        let done = task.await.unwrap();
        assert!(done.error.is_none(), "{:?}", done.error);
        assert_eq!(done.confirmed.len(), 60);
        new += done.confirmed.iter().filter(|c| !c.deduplicated).count();
    }
    assert_eq!(new, 60);
    let stored = members[0].0.read_events("", "orders", 1, 500).await;
    assert_eq!(stored.unwrap().len(), 60);
}
