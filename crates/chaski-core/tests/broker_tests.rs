//! Integration tests for `chaski-core` (idempotency, partition ordering,
//! consumer groups, visibility timeout, redelivery + DLQ, delayed delivery, TTL, request-reply).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use bytes::Bytes;
use chaski_core::{Broker, SubscriptionOptions, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use tempfile::tempdir;

fn make_event(id: &str, key: &str, payload: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        source: "chaski://test/agent".to_owned(),
        event_type: "test.event".to_owned(),
        partition_key: key.to_owned(),
        payload: Bytes::from(payload.to_owned()),
        ..Default::default()
    }
}

/// Limit for events that should arrive. One sync can take seconds on a busy disk.
const WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
async fn idempotent_publish_and_partition_ordering() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = StreamConfig::new("default", "orders");
    cfg.partitions = 4;
    broker.create_stream(cfg).unwrap();

    let first = broker
        .publish("default", "orders", make_event("msg-1", "acct-42", "first"))
        .await
        .unwrap();
    assert!(!first.deduplicated);
    assert_eq!(first.sequence, 1);

    // Duplicate message_id must return original sequence & partition.
    let dup = broker
        .publish("default", "orders", make_event("msg-1", "acct-42", "first"))
        .await
        .unwrap();
    assert!(dup.deduplicated);
    assert_eq!(dup.sequence, first.sequence);
    assert_eq!(dup.partition, first.partition);

    // Same partition key must always hash to the same partition.
    let second = broker
        .publish(
            "default",
            "orders",
            make_event("msg-2", "acct-42", "second"),
        )
        .await
        .unwrap();
    assert_eq!(second.partition, first.partition);
    assert_eq!(second.sequence, 2);
}

#[tokio::test]
async fn consumer_group_ack_nack_and_dlq() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = StreamConfig::new("default", "jobs");
    cfg.max_deliveries = 2;
    cfg.visibility_timeout_ms = 200;
    broker.create_stream(cfg).unwrap();

    broker
        .publish("default", "jobs", make_event("job-1", "k", "poison"))
        .await
        .unwrap();

    let mut rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "jobs".to_owned(),
            consumer_group: "workers".to_owned(),
            consumer_id: "w1".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 10,
            visibility_timeout_ms: 200,
            max_deliveries: 2,
        })
        .await
        .unwrap();

    // Attempt 1 -> nack with short retry delay
    let d1 = tokio::time::timeout(WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.delivery_attempt, 1);
    let nack1 = broker
        .nack(
            "default",
            "jobs",
            "workers",
            &d1.delivery_id,
            "transient",
            50,
        )
        .await
        .unwrap();
    assert!(nack1.requeued);
    assert!(!nack1.dead_lettered);

    // Attempt 2 -> nack exceeds max_deliveries=2 -> dead-lettered to jobs.dlq
    let d2 = tokio::time::timeout(WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2.delivery_attempt, 2);
    let nack2 = broker
        .nack("default", "jobs", "workers", &d2.delivery_id, "fatal", 50)
        .await
        .unwrap();
    assert!(!nack2.requeued);
    assert!(nack2.dead_lettered);

    // Verify dead-lettered message exists in jobs.dlq
    let mut dlq_rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "jobs.dlq".to_owned(),
            consumer_group: String::new(),
            consumer_id: "dlq-reader".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 10,
            visibility_timeout_ms: 0,
            max_deliveries: 1,
        })
        .await
        .unwrap();

    let dlq_msg = tokio::time::timeout(WAIT, dlq_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let dlq_env = dlq_msg.event.unwrap();
    assert_eq!(dlq_env.payload, Bytes::from_static(b"poison"));
    assert_eq!(
        dlq_env
            .headers
            .get("x-chaski-dlq-reason")
            .map(String::as_str),
        Some("fatal")
    );
}

#[tokio::test]
async fn a_delayed_event_that_cannot_be_stored_does_not_hold_up_others() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    for name in ["broken", "fine"] {
        broker
            .create_stream(StreamConfig::new("default", name))
            .unwrap();
    }
    let due = now_ns() + 5_000_000_000;
    // More than one pass handles, all due before the event of the other stream.
    for i in 0..130 {
        let mut event = make_event(&format!("broken-{i}"), "", "x");
        event.deliver_at_ns = due;
        broker.publish("default", "broken", event).await.unwrap();
    }
    let mut event = make_event("fine", "", "x");
    event.deliver_at_ns = now_ns().max(due) + 1_000_000;
    broker.publish("default", "fine", event).await.unwrap();
    broker.close(WAIT).await.unwrap();

    // A file where the partition belongs makes every append to the stream fail.
    let partition = dir.path().join("streams/default/broken/p0000");
    let aside = dir.path().join("aside");
    std::fs::rename(&partition, &aside).unwrap();
    std::fs::write(&partition, "").unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let deadline = std::time::Instant::now() + WAIT;

    let count = async |stream: &str| {
        let events = broker.read_events("default", stream, 1, 500).await;
        events.map_or(0, |events| events.len())
    };
    while count("fine").await == 0 {
        assert!(std::time::Instant::now() < deadline, "the event waits");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(broker.failing_delayed_events() > 0);
    assert_eq!(count("broken").await, 0);

    // Once the cause is gone, each event arrives once.
    std::fs::remove_file(&partition).unwrap();
    std::fs::rename(&aside, &partition).unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while broker.failing_delayed_events() > 0 || count("broken").await < 130 {
        assert!(std::time::Instant::now() < deadline, "not tried again");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count("broken").await, 130);
}

#[tokio::test]
async fn delayed_delivery_and_request_reply() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    broker
        .create_stream(StreamConfig::new("default", "rpc"))
        .unwrap();

    // Far enough ahead that a busy host stores it before it is due
    let mut delayed = make_event("delayed-1", "", "later");
    delayed.deliver_at_ns = now_ns() + 1_500_000_000;
    let out = broker.publish("default", "rpc", delayed).await.unwrap();
    assert_eq!(out.sequence, 0);

    let mut rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "rpc".to_owned(),
            consumer_group: String::new(),
            consumer_id: "sub".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 10,
            visibility_timeout_ms: 0,
            max_deliveries: 1,
        })
        .await
        .unwrap();

    let promoted = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        promoted.event.unwrap().payload,
        Bytes::from_static(b"later")
    );

    // Spawn echo responder for request-reply
    let responder_broker = broker.clone();
    tokio::spawn(async move {
        while let Some(del) = rx.recv().await {
            if let Some(req) = del.event
                && !req.reply_to.is_empty()
            {
                let mut reply = make_event("", "", "pong");
                reply.correlation_id = req.correlation_id;
                let _ = responder_broker
                    .publish("default", &req.reply_to, reply)
                    .await;
            }
        }
    });

    let reply = broker
        .request("default", "rpc", make_event("", "", "ping"), 2_000)
        .await
        .unwrap();
    assert_eq!(reply.payload, Bytes::from_static(b"pong"));
}

fn group_opts(group: &str) -> SubscriptionOptions {
    SubscriptionOptions {
        namespace: "default".into(),
        stream: "jobs".into(),
        consumer_group: group.into(),
        consumer_id: String::new(),
        start_position: StartPosition::Earliest,
        start_sequence: 1,
        start_timestamp_ns: 0,
        max_in_flight: 8,
        visibility_timeout_ms: 10000,
        max_deliveries: 3,
    }
}

#[tokio::test]
async fn ack_gaps_and_timestamp_replay() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    broker
        .create_stream(StreamConfig::new("default", "jobs"))
        .unwrap();
    for time in [10, 20, 30] {
        let mut event = make_event(&time.to_string(), "k", "test");
        event.time_ns = time;
        broker.publish("default", "jobs", event).await.unwrap();
    }
    let mut opts = group_opts("audit");
    opts.start_position = StartPosition::Timestamp;
    opts.start_timestamp_ns = 15;
    let mut rx = broker.subscribe(opts).await.unwrap();
    let a = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let b = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((a.sequence, b.sequence), (2, 3));
    let committed = || {
        broker
            .get_consumer_group("default", "jobs", "audit")
            .unwrap()
            .committed_offsets[&0]
    };
    assert!(
        broker
            .ack("default", "jobs", "audit", &b.delivery_id)
            .unwrap()
    );
    assert_eq!(committed(), 1);
    assert!(
        broker
            .ack("default", "jobs", "audit", &a.delivery_id)
            .unwrap()
    );
    assert_eq!(committed(), 3);
    let mut future = group_opts("future");
    future.start_position = StartPosition::Timestamp;
    future.start_timestamp_ns = 40;
    assert_eq!(broker.seek_group(&future, 0).await.unwrap(), 4);
}

#[tokio::test]
async fn group_balances_and_recovers_departed_members_partitions() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = StreamConfig::new("default", "jobs");
    cfg.partitions = 2;
    broker.create_stream(cfg).unwrap();
    let mut a = broker.subscribe(group_opts("billing")).await.unwrap();
    let mut b = broker.subscribe(group_opts("billing")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    for i in 0..2 {
        broker
            .publish("default", "jobs", make_event(&i.to_string(), "", "test"))
            .await
            .unwrap();
    }
    let first = tokio::time::timeout(Duration::from_secs(5), a.recv())
        .await
        .unwrap()
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(5), b.recv())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first.partition, second.partition);
    for msg in [first, second] {
        assert!(
            broker
                .ack("default", "jobs", "billing", &msg.delivery_id)
                .unwrap()
        );
    }
    drop(b);
    tokio::time::sleep(Duration::from_millis(100)).await;
    for i in 2..4 {
        broker
            .publish("default", "jobs", make_event(&i.to_string(), "", "test"))
            .await
            .unwrap();
    }
    for _ in 0..2 {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), a.recv())
                .await
                .unwrap()
                .unwrap()
                .sequence,
            2
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_retries_and_identical_schedules_in_distinct_streams() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    for name in ["jobs", "orders"] {
        broker
            .create_stream(StreamConfig::new("default", name))
            .unwrap();
    }
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let b = broker.clone();
        set.spawn(async move {
            b.publish("default", "jobs", make_event("duplicate", "k", "v"))
                .await
                .unwrap()
        });
    }
    let mut writes = 0;
    while let Some(r) = set.join_next().await {
        writes += usize::from(!r.unwrap().deduplicated);
    }
    assert_eq!(writes, 1);
    let mut event = make_event("same", "k", "v");
    event.deliver_at_ns = now_ns() + 500_000_000;
    for name in ["jobs", "orders"] {
        broker
            .publish("default", name, event.clone())
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if broker
                .read_events("default", "jobs", 1, 10)
                .await
                .unwrap()
                .len()
                == 2
                && broker
                    .read_events("default", "orders", 1, 10)
                    .await
                    .unwrap()
                    .len()
                    == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn quorum_publish_survives_leader_partition_without_local_fallback() {
    use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork};
    use std::sync::Arc;
    let root = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut brokers = Vec::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let (broker, node) = Broker::open_quorum(
            &root.path().join(id.to_string()),
            id,
            vec![1, 2, 3],
            Arc::new(InMemoryNodeTransport::new(id, network.clone())),
        )
        .await
        .unwrap();
        network.register(node.clone()).await;
        broker
            .create_stream(StreamConfig::new("default", "orders"))
            .unwrap();
        brokers.push(broker);
        nodes.push(node);
    }
    assert!(nodes[0].start_election().await);
    let send =
        |i: usize, id: &str| brokers[i].publish("default", "orders", make_event(id, "acct", id));
    assert_eq!(send(0, "first").await.unwrap().sequence, 1);
    network.isolate(1).await;
    assert!(send(0, "partitioned").await.is_err());
    assert_eq!(
        brokers[0]
            .read_events("default", "orders", 1, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(nodes[1].start_election().await);
    assert_eq!(send(1, "second").await.unwrap().sequence, 2);
    network.heal(1).await;
    assert_eq!(nodes[1].heartbeat().await.unwrap(), 3);
    for broker in brokers {
        let events = broker
            .read_events("default", "orders", 1, 10)
            .await
            .unwrap();
        assert_eq!(
            events
                .into_iter()
                .map(|e| e.event.unwrap().id)
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(broker.delete_stream("default", "orders").await.is_err());
    }
}

#[tokio::test]
async fn quorum_streams_and_receipts_reach_followers_and_survive_failover() {
    use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork};
    use std::sync::Arc;
    let root = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut brokers = Vec::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let (broker, node) = Broker::open_quorum(
            &root.path().join(id.to_string()),
            id,
            vec![1, 2, 3],
            Arc::new(InMemoryNodeTransport::new(id, network.clone())),
        )
        .await
        .unwrap();
        network.register(node.clone()).await;
        brokers.push(broker);
        nodes.push(node);
    }
    // Only the leader provisions the stream. The followers learn it from the log.
    assert!(nodes[0].start_election().await);
    brokers[0]
        .create_stream(StreamConfig::new("default", "orders"))
        .unwrap();
    let first = brokers[0]
        .publish("default", "orders", make_event("a", "acct", "one"))
        .await
        .unwrap();
    assert!(!first.deduplicated);
    // A follower refuses writes instead of storing them locally.
    assert!(
        brokers[1]
            .publish("default", "orders", make_event("b", "acct", "x"))
            .await
            .is_err()
    );
    nodes[0].heartbeat().await.unwrap();
    // The receipt is replicated: the new leader recognizes the repeat and a changed payload.
    assert!(nodes[1].start_election().await);
    let repeat = brokers[1]
        .publish("default", "orders", make_event("a", "acct", "one"))
        .await
        .unwrap();
    assert!(repeat.deduplicated);
    assert_eq!(repeat.sequence, first.sequence);
    assert!(
        brokers[1]
            .publish("default", "orders", make_event("a", "acct", "different"))
            .await
            .is_err()
    );
    assert_eq!(
        brokers[1]
            .read_events("default", "orders", 1, 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

type TestCluster = (
    tempfile::TempDir,
    std::sync::Arc<chaski_log::InMemoryRaftNetwork>,
    Vec<std::sync::Arc<Broker>>,
    Vec<std::sync::Arc<chaski_log::RaftNode>>,
);

async fn quorum_cluster() -> TestCluster {
    quorum_cluster_with(|inner| std::sync::Arc::new(inner)).await
}

async fn quorum_cluster_with(
    transport: impl Fn(
        chaski_log::InMemoryNodeTransport,
    ) -> std::sync::Arc<dyn chaski_log::RaftTransport>,
) -> TestCluster {
    use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork};
    use std::sync::Arc;
    let root = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut brokers = Vec::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let (broker, node) = Broker::open_quorum(
            &root.path().join(id.to_string()),
            id,
            vec![1, 2, 3],
            transport(InMemoryNodeTransport::new(id, network.clone())),
        )
        .await
        .unwrap();
        network.register(node.clone()).await;
        brokers.push(broker);
        nodes.push(node);
    }
    (root, network, brokers, nodes)
}

#[tokio::test]
async fn an_empty_stream_keeps_its_stream_id_after_a_change_of_leader() {
    let (_root, _network, brokers, nodes) = quorum_cluster().await;
    assert!(nodes[0].start_election().await);
    // No message is ever published to this stream.
    let created = brokers[0]
        .create_stream_replicated(StreamConfig::new("default", "idle"))
        .await
        .unwrap();
    nodes[0].heartbeat().await.unwrap();
    assert!(nodes[1].start_election().await);
    for broker in &brokers {
        let seen = broker.get_stream("default", "idle").await.unwrap();
        assert_eq!(seen.meta.stream_id, created.meta.stream_id);
    }
    // The new leader publishes into the stream it inherited, under the same identity.
    let outcome = brokers[1]
        .publish("default", "idle", make_event("x", "k", "p"))
        .await
        .unwrap();
    assert_eq!(outcome.sequence, 1);
    assert_eq!(
        brokers[1]
            .get_stream("default", "idle")
            .await
            .unwrap()
            .meta
            .stream_id,
        created.meta.stream_id
    );
}

#[tokio::test]
async fn a_stream_created_without_a_majority_is_not_left_behind() {
    let (_root, network, brokers, nodes) = quorum_cluster().await;
    assert!(nodes[0].start_election().await);
    network.isolate(1).await;
    assert!(
        brokers[0]
            .create_stream_replicated(StreamConfig::new("default", "lost"))
            .await
            .is_err()
    );
    assert!(brokers[0].get_stream("default", "lost").await.is_err());
    // A follower never accepts the creation.
    assert!(
        brokers[1]
            .create_stream_replicated(StreamConfig::new("default", "x"))
            .await
            .is_err()
    );
}

/// Lease of the consumers in the test of a change of leader.
const LEASE_MS: u64 = 10_000;

fn group_options(group: &str, consumer: &str) -> SubscriptionOptions {
    SubscriptionOptions {
        namespace: "default".to_owned(),
        stream: "jobs".to_owned(),
        consumer_group: group.to_owned(),
        consumer_id: consumer.to_owned(),
        start_position: StartPosition::Earliest,
        start_sequence: 1,
        start_timestamp_ns: 0,
        max_in_flight: 10,
        visibility_timeout_ms: LEASE_MS,
        max_deliveries: 5,
    }
}

#[tokio::test]
async fn consumer_progress_survives_a_change_of_leader_without_losing_or_repeating_acked_work() {
    let (_root, network, brokers, nodes) = quorum_cluster().await;
    assert!(nodes[0].start_election().await);
    let mut cfg = StreamConfig::new("default", "jobs");
    // Longer than a stall of a busy disk, or a lease expires and its record comes a third time.
    cfg.visibility_timeout_ms = LEASE_MS;
    brokers[0].create_stream_replicated(cfg).await.unwrap();
    for id in ["j1", "j2", "j3"] {
        brokers[0]
            .publish("default", "jobs", make_event(id, "k", id))
            .await
            .unwrap();
    }
    // A follower never hands out records.
    assert!(brokers[1].subscribe(group_options("w", "c")).await.is_err());

    let mut rx = brokers[0]
        .subscribe(group_options("w", "c1"))
        .await
        .unwrap();
    let mut seen = Vec::new();
    for _ in 0..3 {
        let d = tokio::time::timeout(Duration::from_secs(20), rx.recv())
            .await
            .unwrap()
            .unwrap();
        seen.push(d);
    }
    assert_eq!(
        seen.iter().map(|d| d.sequence).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    // Acknowledge only the first record.
    assert!(
        brokers[0]
            .ack_async("default", "jobs", "w", &seen[0].delivery_id)
            .await
            .unwrap()
    );
    drop(rx);
    nodes[0].heartbeat().await.unwrap();

    // Every member holds the same progress: cursor at 3 and two leases still pending.
    for broker in &brokers {
        let mut in_flight = broker.list_group_in_flight("default", "jobs", "w").unwrap();
        in_flight.sort_by_key(|l| l.sequence);
        assert_eq!(
            in_flight.iter().map(|l| l.sequence).collect::<Vec<_>>(),
            [2, 3]
        );
    }

    // The leader fails. The new leader redelivers 2 and 3 once, and never 1.
    network.isolate(1).await;
    assert!(nodes[1].start_election().await);
    let mut rx = brokers[1]
        .subscribe(group_options("w", "c2"))
        .await
        .unwrap();
    let mut redelivered = Vec::new();
    for _ in 0..2 {
        let d = tokio::time::timeout(Duration::from_secs(20), rx.recv())
            .await
            .expect("pending work was lost in the change of leader")
            .unwrap();
        assert_eq!(d.delivery_attempt, 2);
        redelivered.push(d);
    }
    redelivered.sort_by_key(|d| d.sequence);
    assert_eq!(
        redelivered.iter().map(|d| d.sequence).collect::<Vec<_>>(),
        [2, 3]
    );
    for d in &redelivered {
        assert!(
            brokers[1]
                .ack_async("default", "jobs", "w", &d.delivery_id)
                .await
                .unwrap()
        );
    }
    // Everything is acknowledged: nothing is delivered again.
    assert!(
        tokio::time::timeout(Duration::from_millis(LEASE_MS * 3 / 2), rx.recv())
            .await
            .is_err()
    );

    // The old leader rejoins and converges on the same empty set of leases.
    network.heal(1).await;
    nodes[1].heartbeat().await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !brokers[0]
        .list_group_in_flight("default", "jobs", "w")
        .unwrap()
        .is_empty()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "old leader never converged"
        );
        nodes[1].heartbeat().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[derive(Debug, Default)]
struct Recorder(std::sync::Mutex<Vec<(String, String)>>);

#[async_trait::async_trait]
impl chaski_core::ControlHandler for Recorder {
    async fn apply(&self, kind: &str, body: &str) -> chaski_log::LogResult<()> {
        self.0
            .lock()
            .unwrap()
            .push((kind.to_owned(), body.to_owned()));
        Ok(())
    }
}

#[tokio::test]
async fn control_plane_changes_reach_every_member_in_order_and_only_through_the_leader() {
    use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork};
    use std::sync::Arc;
    let root = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut brokers = Vec::new();
    let mut nodes = Vec::new();
    let mut recorders = Vec::new();
    for id in 1..=3 {
        let recorder = Arc::new(Recorder::default());
        let (broker, node) = Broker::open_quorum_with(
            &root.path().join(id.to_string()),
            id,
            vec![1, 2, 3],
            Arc::new(InMemoryNodeTransport::new(id, network.clone())),
            vec![("auth.".to_owned(), recorder.clone())],
        )
        .await
        .unwrap();
        network.register(node.clone()).await;
        brokers.push(broker);
        nodes.push(node);
        recorders.push(recorder);
    }
    assert!(nodes[0].start_election().await);
    for (i, body) in ["key-1", "rule-2", "key-3"].into_iter().enumerate() {
        let kind = if i == 1 { "auth.rule" } else { "auth.key" };
        assert!(
            brokers[0]
                .replicate_control(kind, body.to_owned())
                .await
                .unwrap()
        );
    }
    // A follower refuses, and a kind without a handler is rejected, not dropped.
    assert!(
        brokers[1]
            .replicate_control("auth.key", "x".into())
            .await
            .is_err()
    );
    assert!(
        brokers[0]
            .replicate_control("schema.add", "x".into())
            .await
            .is_err()
    );
    // Reserved and overlapping prefixes cannot be claimed.
    let other: Arc<dyn chaski_core::ControlHandler> = Arc::new(Recorder::default());
    assert!(
        brokers[0]
            .register_control_handler("stream.x", other.clone())
            .is_err()
    );
    assert!(
        brokers[0]
            .register_control_handler("auth.key", other)
            .is_err()
    );

    nodes[0].heartbeat().await.unwrap();
    let expected = vec![
        ("auth.key".to_owned(), "key-1".to_owned()),
        ("auth.rule".to_owned(), "rule-2".to_owned()),
        ("auth.key".to_owned(), "key-3".to_owned()),
    ];
    for recorder in &recorders {
        assert_eq!(*recorder.0.lock().unwrap(), expected);
    }
}

#[tokio::test]
async fn grouped_segment_receipts_match_data_after_reopen() {
    let root = tempdir().unwrap();
    let broker = Broker::open(root.path()).unwrap();
    assert!(broker.segment_writers(0).is_err());
    broker.segment_writers(2).unwrap();
    let mut config = StreamConfig::new("default", "batch");
    config.fsync_policy = chaski_log::FsyncPolicy::Always;
    broker.create_stream(config).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..128 {
        let b = broker.clone();
        tasks.spawn(async move {
            let id = format!("event-{i}");
            let receipt = b
                .publish("default", "batch", make_event(&id, "shared", &id))
                .await
                .unwrap();
            (receipt.sequence, id)
        });
    }
    let mut receipts = std::collections::BTreeMap::new();
    while let Some(task) = tasks.join_next().await {
        let (seq, id) = task.unwrap();
        assert!(receipts.insert(seq, id).is_none());
    }
    broker.close(Duration::from_secs(30)).await.unwrap();
    let reopened = Broker::open(root.path()).unwrap();
    for msg in reopened
        .read_events("default", "batch", 1, 256)
        .await
        .unwrap()
    {
        assert_eq!(receipts.remove(&msg.sequence), Some(msg.event.unwrap().id));
    }
    assert!(receipts.is_empty());
}

/// Hold the quorum response past the visibility timeout without slowing unrelated writes.
#[derive(Debug)]
struct SlowDelivery {
    inner: chaski_log::InMemoryNodeTransport,
    started: std::sync::Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl chaski_log::RaftTransport for SlowDelivery {
    async fn request_vote(
        &self,
        target: chaski_log::NodeId,
        req: chaski_log::RequestVoteRequest,
    ) -> chaski_log::LogResult<chaski_log::RequestVoteResponse> {
        self.inner.request_vote(target, req).await
    }
    async fn append_entries(
        &self,
        target: chaski_log::NodeId,
        req: chaski_log::AppendEntriesRequest,
    ) -> chaski_log::LogResult<chaski_log::AppendEntriesResponse> {
        if req.request.entries.iter().any(|entry| {
            matches!(entry.command.as_ref(),
            chaski_log::RaftCommand::Control { kind, body }
            if kind == "consumer.op" && body.contains("delivery_id") && !body.contains("Ack"))
        }) {
            self.started.notify_one();
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        self.inner.append_entries(target, req).await
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Ack,
    Disconnect,
    Failover,
    Retry,
    Expire,
}

async fn stalled_delivery(scenario: Scenario) {
    use std::sync::Arc;
    let started = Arc::new(tokio::sync::Notify::new());
    let (_root, network, brokers, nodes) = quorum_cluster_with(|inner| {
        Arc::new(SlowDelivery {
            inner,
            started: started.clone(),
        })
    })
    .await;
    let (broker, node) = (&brokers[0], &nodes[0]);
    assert!(node.start_election().await);
    let mut cfg = StreamConfig::new("default", "jobs");
    let limit = if scenario == Scenario::Retry { 2 } else { 1 };
    cfg.max_deliveries = limit;
    broker.create_stream_replicated(cfg).await.unwrap();
    broker
        .publish("default", "jobs", make_event("slow", "k", "slow"))
        .await
        .unwrap();
    let options = || SubscriptionOptions {
        visibility_timeout_ms: 80,
        max_deliveries: limit,
        ..group_options("slow", "worker")
    };
    let mut rx = broker.subscribe(options()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    let broker = if scenario == Scenario::Failover {
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let pending = broker
                    .list_group_in_flight("default", "jobs", "slow")
                    .unwrap();
                if let Some(reservation) = pending.first() {
                    assert_eq!((reservation.attempt, reservation.visible_at_ns), (0, 0));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        node.heartbeat().await.unwrap();
        network.isolate(1).await;
        let (next, successor) = (&brokers[1], &nodes[1]);
        assert!(successor.start_election().await);
        rx = next.subscribe(options()).await.unwrap();
        next
    } else {
        if scenario == Scenario::Disconnect {
            // The limit is one delivery, so a single lost attempt would dead-letter the record.
            for _ in 0..5 {
                drop(rx);
                rx = broker.subscribe(options()).await.unwrap();
                tokio::time::timeout(Duration::from_secs(5), started.notified())
                    .await
                    .unwrap();
            }
        }
        broker
    };
    let result = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await;
    assert!(
        broker.stream_metadata("default", "jobs.dlq").is_err(),
        "dead-lettered before delivery"
    );
    let mut delivery = result.unwrap().unwrap();
    assert_eq!(delivery.delivery_attempt, 1);
    if scenario == Scenario::Retry {
        let nack = broker
            .nack("default", "jobs", "slow", &delivery.delivery_id, "retry", 1)
            .await
            .unwrap();
        assert!(nack.requeued);
        delivery = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.delivery_attempt, 2);
    }
    if scenario == Scenario::Expire {
        assert_dead_lettered(broker).await;
        return;
    }
    assert!(
        broker
            .ack_async("default", "jobs", "slow", &delivery.delivery_id)
            .await
            .unwrap()
    );
    assert!(broker.stream_metadata("default", "jobs.dlq").is_err());
}

#[tokio::test]
async fn stalled_quorum_allows_immediate_ack() {
    stalled_delivery(Scenario::Ack).await;
}

#[tokio::test]
async fn stalled_quorum_repeated_disconnects_do_not_consume_an_attempt() {
    stalled_delivery(Scenario::Disconnect).await;
}

#[tokio::test]
async fn stalled_quorum_retry_allows_immediate_ack() {
    stalled_delivery(Scenario::Retry).await;
}

#[tokio::test]
async fn stalled_quorum_unacked_delivery_still_reaches_dlq() {
    stalled_delivery(Scenario::Expire).await;
}

#[tokio::test]
async fn stalled_quorum_recovers_unsent_reservation_on_new_leader() {
    stalled_delivery(Scenario::Failover).await;
}

async fn assert_dead_lettered(broker: &std::sync::Arc<Broker>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while broker.stream_metadata("default", "jobs.dlq").is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut dlq = broker
            .subscribe(SubscriptionOptions {
                stream: "jobs.dlq".to_owned(),
                consumer_group: String::new(),
                ..group_options("slow", "reader")
            })
            .await
            .unwrap();
        let event = dlq.recv().await.unwrap().event.unwrap();
        assert_eq!(event.payload, Bytes::from_static(b"slow"));
    })
    .await
    .unwrap();
}

/// Every message to a peer takes a while, as on a real network.
#[derive(Debug)]
struct DistantPeers(chaski_log::InMemoryNodeTransport);

#[async_trait::async_trait]
impl chaski_log::RaftTransport for DistantPeers {
    async fn request_vote(
        &self,
        target: chaski_log::NodeId,
        req: chaski_log::RequestVoteRequest,
    ) -> chaski_log::LogResult<chaski_log::RequestVoteResponse> {
        self.0.request_vote(target, req).await
    }
    async fn append_entries(
        &self,
        target: chaski_log::NodeId,
        req: chaski_log::AppendEntriesRequest,
    ) -> chaski_log::LogResult<chaski_log::AppendEntriesResponse> {
        if !req.request.entries.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.0.append_entries(target, req).await
    }
}

const EVENTS: u64 = 200;

/// A cluster over a slow network whose first member leads and holds [`EVENTS`] events in `jobs`.
async fn distant_cluster() -> TestCluster {
    let cluster = quorum_cluster_with(|inner| std::sync::Arc::new(DistantPeers(inner))).await;
    let (_, _, brokers, nodes) = &cluster;
    let broker = &brokers[0];
    assert!(nodes[0].start_election().await);
    broker
        .create_stream_replicated(StreamConfig::new("default", "jobs"))
        .await
        .unwrap();
    for n in 0..EVENTS {
        let event = make_event(&format!("e{n}"), "k", "x");
        broker.publish("default", "jobs", event).await.unwrap();
    }
    cluster
}

#[tokio::test]
async fn a_cluster_delivers_and_acknowledges_records_together() {
    let (_root, _network, brokers, _nodes) = distant_cluster().await;
    let broker = &brokers[0];
    let mut rx = broker
        .subscribe(SubscriptionOptions {
            max_in_flight: 100,
            ..group_options("g", "worker")
        })
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let mut acks = tokio::task::JoinSet::new();
    let mut last = std::collections::HashMap::new();
    for _ in 0..EVENTS {
        let d = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.delivery_attempt, 1);
        let before = last.insert(d.partition, d.sequence).unwrap_or(0);
        assert_eq!(d.sequence, before + 1);
        let broker = broker.clone();
        acks.spawn(async move {
            broker
                .ack_async("default", "jobs", "g", &d.delivery_id)
                .await
        });
    }
    while let Some(done) = acks.join_next().await {
        assert!(done.unwrap().unwrap());
    }
    // One at a time takes three messages of 20 ms per record: at least 12 seconds.
    let took = started.elapsed();
    assert!(took < Duration::from_secs(6), "took {took:?}");
    let left = broker.list_group_in_flight("default", "jobs", "g").unwrap();
    assert_eq!(left, vec![]);
}

#[tokio::test]
async fn a_cluster_redelivers_the_records_of_a_lost_consumer_together() {
    let (_root, _network, brokers, _nodes) = distant_cluster().await;
    let broker = &brokers[0];
    let options = |consumer: &str, visibility_timeout_ms| SubscriptionOptions {
        max_in_flight: 200,
        visibility_timeout_ms,
        ..group_options("g", consumer)
    };
    let mut lost = broker.subscribe(options("lost", 3_000)).await.unwrap();
    for _ in 0..EVENTS {
        let next = tokio::time::timeout(Duration::from_secs(10), lost.recv()).await;
        next.unwrap().unwrap();
    }
    drop(lost);

    let mut rx = broker.subscribe(options("next", 60_000)).await.unwrap();
    let mut seen = std::collections::HashSet::new();
    let mut first = None;
    while seen.len() < 200 {
        let next = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        let d = next.unwrap().unwrap();
        first.get_or_insert_with(std::time::Instant::now);
        assert!(d.delivery_attempt >= 2);
        assert!(seen.insert((d.partition, d.sequence)));
    }
    // One at a time takes two messages of 20 ms per record: at least 8 seconds.
    let took = first.unwrap().elapsed();
    assert!(took < Duration::from_secs(4), "took {took:?}");
}
