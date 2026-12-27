//! A cluster snapshot is one consistent state, and members start from it.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chaski_core::{
    Broker, BrokerError, ControlHandler, SubscriptionOptions, cluster_snapshot, snapshot,
};
use chaski_log::{
    InMemoryNodeTransport, InMemoryRaftNetwork, LogError, LogResult, RaftNode, StreamConfig,
};
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use tempfile::tempdir;

const PEERS: [u64; 3] = [1, 2, 3];

fn event(id: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        source: "chaski://test".to_owned(),
        event_type: "test.event".to_owned(),
        partition_key: id.to_owned(),
        payload: Bytes::from(id.to_owned()),
        ..Default::default()
    }
}

struct Member {
    broker: Arc<Broker>,
    node: Arc<RaftNode>,
}

async fn start(
    root: &Path,
    id: u64,
    network: &Arc<InMemoryRaftNetwork>,
    handlers: Vec<(String, Arc<dyn ControlHandler>)>,
) -> Member {
    let transport = Arc::new(InMemoryNodeTransport::new(id, network.clone()));
    let (broker, node) = Broker::open_quorum_with(
        &root.join(id.to_string()),
        id,
        PEERS.into(),
        transport,
        handlers,
    )
    .await
    .unwrap();
    network.register(node.clone()).await;
    Member { broker, node }
}

async fn cluster(root: &Path) -> (Arc<InMemoryRaftNetwork>, Vec<Member>) {
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut members = Vec::new();
    for id in PEERS {
        members.push(start(root, id, &network, Vec::new()).await);
    }
    (network, members)
}

fn restore(package: &Path, root: &Path, id: u64) -> LogResult<snapshot::SnapshotManifest> {
    cluster_snapshot::restore(package, &root.join(id.to_string()), id, &PEERS, &[])
}

fn subscriber(group: &str) -> SubscriptionOptions {
    SubscriptionOptions {
        namespace: "default".to_owned(),
        stream: "jobs".to_owned(),
        consumer_group: group.to_owned(),
        consumer_id: "c".to_owned(),
        start_position: StartPosition::Earliest,
        start_sequence: 1,
        start_timestamp_ns: 0,
        max_in_flight: 10,
        visibility_timeout_ms: 600_000,
        max_deliveries: 5,
    }
}

/// `(partition, sequence, id)` of every event.
async fn events(broker: &Broker) -> BTreeSet<(u32, u64, String)> {
    let read = broker.read_events("default", "jobs", 1, 100_000).await;
    read.unwrap()
        .into_iter()
        .map(|d| (d.partition, d.sequence, d.event.unwrap().id))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_taken_under_load_is_one_position_and_restarts_a_whole_cluster() {
    let root = tempdir().unwrap();
    let (_network, members) = cluster(root.path()).await;
    assert!(members[0].node.start_election().await);
    let leader = Arc::clone(&members[0].broker);
    let mut config = StreamConfig::new("default", "jobs");
    config.partitions = 4;
    leader.create_stream_replicated(config).await.unwrap();
    for i in 0..3 {
        let id = format!("first-{i}");
        leader.publish("default", "jobs", event(&id)).await.unwrap();
    }
    // One event acknowledged, two leased.
    let mut rx = leader.subscribe(subscriber("w")).await.unwrap();
    let mut leased = Vec::new();
    for _ in 0..3 {
        let next = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await;
        leased.push(next.unwrap().unwrap());
    }
    let acked = leased.remove(0);
    let ack = leader.ack_async("default", "jobs", "w", &acked.delivery_id);
    assert!(ack.await.unwrap());
    drop(rx);
    members[0].node.heartbeat().await.unwrap();

    // Writers go on while a follower writes the snapshot.
    let mut writers = tokio::task::JoinSet::new();
    for w in 0..8 {
        let leader = Arc::clone(&leader);
        writers.spawn(async move {
            for i in 0..60 {
                let id = format!("load-{w}-{i}");
                leader.publish("default", "jobs", event(&id)).await.unwrap();
            }
        });
    }
    let source = &members[1];
    while events(&source.broker).await.len() < 60 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let report = source.node.create_snapshot().await.unwrap();
    while let Some(done) = writers.join_next().await {
        done.unwrap();
    }
    members[0].node.heartbeat().await.unwrap();
    let all = events(&leader).await;
    assert_eq!(all.len(), 483);
    assert_eq!(snapshot::verify(&report.path).unwrap(), report.manifest);

    let fresh = tempdir().unwrap();
    for id in PEERS {
        restore(&report.path, fresh.path(), id).unwrap();
    }
    let (_network, restored) = cluster(fresh.path()).await;
    for member in &restored {
        let status = member.node.status().await;
        assert_eq!(status.last_applied, report.manifest.index);
    }
    let kept = events(&restored[2].broker).await;
    assert!(kept.len() >= 60 && kept.is_subset(&all));
    // Without gaps: the state of one position, not of several.
    for partition in 0..4 {
        let sequences: Vec<u64> = kept
            .iter()
            .filter(|e| e.0 == partition)
            .map(|e| e.1)
            .collect();
        let expected: Vec<u64> = (1..=sequences.len() as u64).collect();
        assert_eq!(sequences, expected);
    }

    assert!(restored[2].node.start_election().await);
    let leader = &restored[2].broker;
    let mut in_flight = leader.list_group_in_flight("default", "jobs", "w").unwrap();
    // The subscription may reserve one more event before it notices that its consumer left. Such
    // an event was not handed over, has no deadline, and goes to the next consumer.
    in_flight.retain(|lease| lease.visible_at_ns != 0);
    in_flight.sort_by(|a, b| a.delivery_id.cmp(&b.delivery_id));
    leased.sort_by(|a, b| a.delivery_id.cmp(&b.delivery_id));
    assert_eq!(
        in_flight.iter().map(|l| &l.delivery_id).collect::<Vec<_>>(),
        leased.iter().map(|d| &d.delivery_id).collect::<Vec<_>>()
    );
    // Every producer sends everything again: what the snapshot holds is not stored twice.
    for (partition, sequence, id) in &all {
        let mut unanswered = false;
        let sent = loop {
            match leader.publish("default", "jobs", event(id)).await {
                // A busy disk can use up the time for a majority. The event may still be stored,
                // so the producer sends it again.
                Err(BrokerError::Log(LogError::NoQuorum { .. })) => unanswered = true,
                sent => break sent.unwrap(),
            }
        };
        let known = kept.contains(&(*partition, *sequence, id.clone()));
        assert!(sent.deduplicated == known || unanswered, "{id}");
        if known {
            assert_eq!((sent.partition, sent.sequence), (*partition, *sequence));
        }
    }
    restored[2].node.heartbeat().await.unwrap();
    let ids = |set: &BTreeSet<(u32, u64, String)>| -> BTreeSet<String> {
        set.iter().map(|e| e.2.clone()).collect()
    };
    for member in &restored {
        let now = events(&member.broker).await;
        assert_eq!(now.len(), all.len());
        assert_eq!(ids(&now), ids(&all));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_lost_its_disk_catches_up_from_a_snapshot_after_the_log_was_purged() {
    let root = tempdir().unwrap();
    let (network, mut members) = cluster(root.path()).await;
    assert!(members[0].node.start_election().await);
    let leader = Arc::clone(&members[0].broker);
    let config = StreamConfig::new("default", "jobs");
    leader.create_stream_replicated(config).await.unwrap();
    for i in 0..20 {
        let id = format!("before-{i}");
        leader.publish("default", "jobs", event(&id)).await.unwrap();
    }
    members[0].node.heartbeat().await.unwrap();
    let report = members[1].node.create_snapshot().await.unwrap();
    // The entries up to the snapshot are gone everywhere.
    for member in &members {
        let base = member.node.compact_through(report.manifest.index).await;
        assert_eq!(base.unwrap(), report.manifest.index);
    }

    network.isolate(3).await;
    drop(members.pop());
    leader
        .publish("default", "jobs", event("after"))
        .await
        .unwrap();
    let fresh = tempdir().unwrap();
    restore(&report.path, fresh.path(), 3).unwrap();
    let restored = start(fresh.path(), 3, &network, Vec::new()).await;
    assert_eq!(events(&restored.broker).await.len(), 20);
    network.heal(3).await;

    // Another member leads, which knows nothing of what member 3 held before.
    network.isolate(1).await;
    assert!(members[1].node.start_election().await);
    network.heal(1).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while events(&restored.broker).await.len() < 21 {
        assert!(Instant::now() < deadline, "the member never caught up");
        members[1].node.heartbeat().await.unwrap();
    }
    let expected = events(&members[1].broker).await;
    assert_eq!(events(&restored.broker).await, expected);
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn segment(package: &Path) -> PathBuf {
    package.join("streams/default/jobs/p0000/00000000000000000001.seg")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_package_that_is_not_intact_and_a_directory_in_use_are_refused() {
    type Damage = fn(&Path);
    let root = tempdir().unwrap();
    let (_network, members) = cluster(root.path()).await;
    assert!(members[0].node.start_election().await);
    let leader = &members[0].broker;
    let config = StreamConfig::new("default", "jobs");
    leader.create_stream_replicated(config).await.unwrap();
    leader
        .publish("default", "jobs", event("one"))
        .await
        .unwrap();
    let report = members[0].node.create_snapshot().await.unwrap();

    let damages: [(&str, Damage); 8] = [
        ("is damaged", |p| {
            let mut bytes = std::fs::read(segment(p)).unwrap();
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
            std::fs::write(segment(p), bytes).unwrap();
        }),
        ("bytes instead of", |p| {
            let file = std::fs::OpenOptions::new().write(true).open(segment(p));
            file.unwrap().set_len(40).unwrap();
        }),
        ("is missing", |p| std::fs::remove_file(segment(p)).unwrap()),
        ("is missing", |p| {
            std::fs::remove_file(p.join("raft.json")).unwrap();
        }),
        ("unexpected file", |p| {
            std::fs::write(p.join("stores/extra.redb"), "x").unwrap();
        }),
        ("not a regular file", |p| {
            std::fs::remove_file(segment(p)).unwrap();
            std::os::unix::fs::symlink("/etc/hostname", segment(p)).unwrap();
        }),
        ("manifest is damaged", |p| {
            let path = p.join("manifest.json");
            let text = std::fs::read_to_string(&path).unwrap();
            std::fs::write(path, text.replace("\"node_id\": 1", "\"node_id\": 2")).unwrap();
        }),
        ("not complete", |p| {
            std::fs::remove_file(p.join("manifest.sha256")).unwrap();
        }),
    ];
    let work = tempdir().unwrap();
    for (n, (reason, damage)) in damages.into_iter().enumerate() {
        let package = work.path().join(format!("package-{n}"));
        copy(&report.path, &package);
        damage(&package);
        let target = work.path().join(format!("target-{n}"));
        for error in [
            snapshot::verify(&package).unwrap_err(),
            restore(&package, &target, 1).unwrap_err(),
        ] {
            assert!(error.to_string().contains(reason), "{reason}: {error}");
        }
        // Not even a part of it is left behind.
        assert!(!target.join("1").exists());
        assert!(!target.exists() || target.read_dir().unwrap().next().is_none());
    }

    // Other members, and data that is already there.
    let target = work.path().join("other");
    let refused = cluster_snapshot::restore(&report.path, &target, 4, &[1, 2], &[]);
    assert!(matches!(refused, Err(LogError::InvalidArgument(_))));
    std::fs::create_dir_all(target.join("1")).unwrap();
    std::fs::write(target.join("1/keep"), "mine").unwrap();
    let refused = restore(&report.path, &target, 1);
    assert!(matches!(refused, Err(LogError::InvalidArgument(_))));
    assert_eq!(std::fs::read(target.join("1/keep")).unwrap(), b"mine");
}

#[derive(Debug)]
struct Silent;

#[async_trait::async_trait]
impl ControlHandler for Silent {
    async fn apply(&self, _kind: &str, _body: &str) -> LogResult<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_that_cannot_be_exported_stops_the_snapshot_and_nothing_else() {
    let root = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut members = Vec::new();
    for id in PEERS {
        let handler: Arc<dyn ControlHandler> = Arc::new(Silent);
        members.push(
            start(
                root.path(),
                id,
                &network,
                vec![("auth.".to_owned(), handler)],
            )
            .await,
        );
    }
    assert!(members[0].node.start_election().await);
    let leader = &members[0].broker;
    let config = StreamConfig::new("default", "jobs");
    leader.create_stream_replicated(config).await.unwrap();
    let error = members[0].node.create_snapshot().await.unwrap_err();
    assert!(error.to_string().contains("does not support snapshots"));
    let left = root.path().join("1/quorum-v1/snapshots").read_dir();
    assert_eq!(left.unwrap().count(), 0);
    leader
        .publish("default", "jobs", event("on"))
        .await
        .unwrap();
}
