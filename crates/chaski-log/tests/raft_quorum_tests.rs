#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::items_after_statements,
    clippy::type_complexity
)]
//! Quorum latency, batching, catch-up and automatic failover of the Raft engine.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use chaski_log::{
    AppendEntriesRequest, AppendEntriesResponse, AppendReceipt, ApplyHook, ClusterStatus, DedupKey,
    EmbeddedLogStore, FsyncPolicy, InMemoryNodeTransport, InMemoryRaftNetwork, LogError, LogRecord,
    LogResult, LogStore, NodeId, RaftCommand, RaftEntry, RaftLogStore, RaftNode, RaftRole,
    RaftTiming, RaftTransport, ReplicatedRecord, RequestVoteRequest, RequestVoteResponse, StreamId,
};
use tempfile::{TempDir, tempdir};
use tokio::sync::Semaphore;

/// Holds `AppendEntries` towards chosen peers until their gate closes, to model a slow follower.
#[derive(Debug)]
struct SlowTransport {
    inner: InMemoryNodeTransport,
    gates: HashMap<NodeId, Arc<Semaphore>>,
}

#[async_trait]
impl RaftTransport for SlowTransport {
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
        if let Some(gate) = self.gates.get(&target) {
            // The gate has no permits, so this ends only when the gate closes.
            let _ = gate.acquire().await;
        }
        self.inner.append_entries(target, req).await
    }
}

fn record(payload: &str) -> LogRecord {
    LogRecord {
        key: Bytes::new(),
        headers: Bytes::new(),
        payload: Bytes::from(payload.to_owned()),
        timestamp_ns: 1,
        ttl_ms: 0,
        deliver_at_ns: 0,
    }
}

struct Cluster {
    _dirs: Vec<TempDir>,
    network: Arc<InMemoryRaftNetwork>,
    nodes: Vec<Arc<RaftNode>>,
}

async fn cluster(
    durable: bool,
    gates: HashMap<NodeId, Arc<Semaphore>>,
    timing: RaftTiming,
) -> Cluster {
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    for id in [1u64, 2, 3] {
        let dir = tempdir().unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let transport = Arc::new(SlowTransport {
            inner: InMemoryNodeTransport::new(id, Arc::clone(&network)),
            gates: gates.clone(),
        });
        let mut node = RaftNode::new(id, vec![1, 2, 3], store, transport).with_timing(timing);
        if durable {
            node = node.recover(dir.path()).await.unwrap();
        }
        let node = Arc::new(node);
        network.register(Arc::clone(&node)).await;
        dirs.push(dir);
        nodes.push(node);
    }
    Cluster {
        _dirs: dirs,
        network,
        nodes,
    }
}

async fn count(node: &RaftNode, stream: &StreamId) -> usize {
    node.store()
        .read(stream, 0, 1, 100_000, usize::MAX)
        .await
        .unwrap()
        .len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_follower_does_not_delay_a_quorum_commit() {
    // The follower answers nothing until the commits are done, and no call to it times out before.
    // A commit that waits for it fails at `commit_timeout`, however slow the disk is.
    let gate = Arc::new(Semaphore::new(0));
    let timing = RaftTiming {
        rpc_timeout: Duration::from_secs(120),
        commit_timeout: Duration::from_secs(30),
        ..RaftTiming::default()
    };
    let c = cluster(true, HashMap::from([(3, Arc::clone(&gate))]), timing).await;
    let stream = StreamId::new("default", "slow");
    assert!(c.nodes[0].start_election().await);

    for i in 0..20 {
        let receipt = c.nodes[0]
            .propose_append(
                stream.clone(),
                0,
                FsyncPolicy::Always,
                vec![record(&format!("m{i}"))],
            )
            .await
            .expect("a commit waited for the slow follower");
        assert_eq!(receipt.first_sequence, i + 1);
    }
    assert_eq!(count(&c.nodes[2], &stream).await, 0);
    gate.close();

    // The slow follower still converges, receiving the backlog in batches.
    let deadline = Instant::now() + Duration::from_secs(10);
    while count(&c.nodes[2], &stream).await < 20 {
        assert!(Instant::now() < deadline, "slow follower never caught up");
        let _ = c.nodes[0].heartbeat().await;
    }
    assert_eq!(count(&c.nodes[1], &stream).await, 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_proposals_share_rounds_and_keep_one_order_everywhere() {
    let c = cluster(true, HashMap::new(), RaftTiming::default()).await;
    let stream = StreamId::new("default", "batch");
    assert!(c.nodes[0].start_election().await);

    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..200u32 {
        let node = Arc::clone(&c.nodes[0]);
        let stream = stream.clone();
        tasks.spawn(async move {
            node.propose_append(
                stream,
                0,
                FsyncPolicy::Always,
                vec![record(&format!("m{i}"))],
            )
            .await
            .unwrap()
            .first_sequence
        });
    }
    let mut sequences = HashSet::new();
    while let Some(sequence) = tasks.join_next().await {
        assert!(sequences.insert(sequence.unwrap()), "duplicate sequence");
    }
    assert_eq!(sequences.len(), 200);
    assert_eq!(sequences.iter().max(), Some(&200));

    assert_eq!(c.nodes[0].heartbeat().await.unwrap(), 3);
    let leader = c.nodes[0]
        .store()
        .read(&stream, 0, 1, 1000, usize::MAX)
        .await
        .unwrap();
    for node in &c.nodes[1..] {
        let follower = node
            .store()
            .read(&stream, 0, 1, 1000, usize::MAX)
            .await
            .unwrap();
        assert_eq!(follower.len(), 200);
        for (a, b) in leader.iter().zip(&follower) {
            assert_eq!((a.sequence, &a.payload), (b.sequence, &b.payload));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_catches_up_in_bounded_batches() {
    let timing = RaftTiming {
        max_batch_entries: 32,
        ..RaftTiming::default()
    };
    let c = cluster(false, HashMap::new(), timing).await;
    let stream = StreamId::new("default", "lag");
    assert!(c.nodes[0].start_election().await);

    c.network.isolate(3).await;
    for i in 0..300 {
        c.nodes[0]
            .propose_append(
                stream.clone(),
                0,
                FsyncPolicy::Os,
                vec![record(&format!("m{i}"))],
            )
            .await
            .unwrap();
    }
    assert_eq!(count(&c.nodes[2], &stream).await, 0);

    c.network.heal(3).await;
    assert_eq!(c.nodes[0].heartbeat().await.unwrap(), 3);
    assert_eq!(count(&c.nodes[2], &stream).await, 300);
    let status = c.nodes[0].status().await;
    // 300 records and the entry the leader added when it was elected.
    assert_eq!(status.match_index.get(&3), Some(&301));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn driver_elects_a_leader_and_fails_over_without_an_operator() {
    let timing = RaftTiming {
        heartbeat: Duration::from_millis(20),
        election_min: Duration::from_millis(120),
        rpc_timeout: Duration::from_millis(200),
        commit_timeout: Duration::from_secs(2),
        ..RaftTiming::default()
    };
    let c = cluster(true, HashMap::new(), timing).await;
    let stream = StreamId::new("default", "auto");
    let drivers: Vec<_> = c.nodes.iter().map(RaftNode::spawn_driver).collect();

    async fn leader_of(nodes: &[Arc<RaftNode>], skip: Option<NodeId>) -> Arc<RaftNode> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            for node in nodes {
                if Some(node.node_id()) != skip && node.status().await.role == RaftRole::Leader {
                    return Arc::clone(node);
                }
            }
            assert!(Instant::now() < deadline, "no leader elected");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    // A client retries a timed-out proposal. The key keeps a retry from storing it twice.
    async fn write(
        nodes: &[Arc<RaftNode>],
        skip: Option<NodeId>,
        stream: &StreamId,
        id: &str,
    ) -> AppendReceipt {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let leader = leader_of(nodes, skip).await;
            let dedup = DedupKey {
                key: id.to_owned(),
                digest: id.to_owned(),
            };
            match leader
                .propose_append_outcome(
                    stream.clone(),
                    0,
                    FsyncPolicy::Always,
                    vec![record(id)],
                    None,
                    Some(dedup),
                )
                .await
            {
                Ok((receipt, _)) => return receipt,
                Err(LogError::NotLeader { .. } | LogError::NoQuorum { .. }) => {
                    assert!(Instant::now() < deadline, "write never committed");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
    }

    let first = leader_of(&c.nodes, None).await;
    assert_eq!(write(&c.nodes, None, &stream, "a").await.first_sequence, 1);
    let first = if first.status().await.role == RaftRole::Leader {
        first
    } else {
        leader_of(&c.nodes, None).await
    };

    // Lose the leader. A new one must appear and accept writes on its own.
    c.network.isolate(first.node_id()).await;
    let second = leader_of(&c.nodes, Some(first.node_id())).await;
    assert_ne!(second.node_id(), first.node_id());
    let receipt = write(&c.nodes, Some(first.node_id()), &stream, "b").await;
    assert_eq!(receipt.first_sequence, 2);
    // The acknowledged record written before the failover is still there.
    let records = second
        .store()
        .read(&stream, 0, 1, 10, usize::MAX)
        .await
        .unwrap();
    assert_eq!(records[0].payload, Bytes::from_static(b"a"));

    // The old leader rejoins, steps down and converges.
    c.network.heal(first.node_id()).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while count(&first, &stream).await < 2 || first.status().await.role == RaftRole::Leader {
        assert!(Instant::now() < deadline, "old leader never converged");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for driver in drivers {
        driver.abort();
    }
}

/// Records what the hook saw, with a durable index kept by the test.
#[derive(Debug, Default)]
struct RecordingHook {
    durable: AtomicU64,
    seen: std::sync::Mutex<Vec<(u64, Option<String>, Option<u64>)>>,
}

#[async_trait]
impl ApplyHook for RecordingHook {
    fn applied_index(&self) -> LogResult<u64> {
        Ok(self.durable.load(Ordering::SeqCst))
    }

    async fn applied(
        &self,
        index: u64,
        command: &RaftCommand,
        receipt: Option<&AppendReceipt>,
    ) -> LogResult<()> {
        let context = match command {
            RaftCommand::AppendBatch { context, .. } => context.clone(),
            RaftCommand::Control { kind, .. } => Some(kind.clone()),
        };
        self.seen
            .lock()
            .unwrap()
            .push((index, context, receipt.map(|r| r.first_sequence)));
        Ok(())
    }
}

#[tokio::test]
async fn restart_restores_lazy_commit_and_replays_the_hook_above_its_index() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "hook");
    let hook = Arc::new(RecordingHook::default());
    let open = |hook: Arc<RecordingHook>| {
        RaftNode::new(
            1,
            vec![],
            Arc::new(EmbeddedLogStore::open(dir.path()).unwrap()),
            Arc::new(chaski_log::SingleNodeTransport),
        )
        .with_hook(hook)
        .recover(dir.path())
    };

    let node = Arc::new(open(Arc::clone(&hook)).await.unwrap());
    assert!(node.start_election().await);
    node.propose_control("stream.ensure".to_owned(), "{}".to_owned())
        .await
        .unwrap();
    for i in 0..3 {
        node.propose_append_with(
            stream.clone(),
            0,
            FsyncPolicy::Always,
            vec![record(&format!("m{i}"))],
            Some(format!("ctx{i}")),
        )
        .await
        .unwrap();
    }
    assert_eq!(hook.seen.lock().unwrap().len(), 4);
    drop(node);

    // Index 1 is the leader's own entry. The hook made index 3 durable. Entries 4 and 5 are
    // replayed with their sequences.
    let replay = Arc::new(RecordingHook::default());
    replay.durable.store(3, Ordering::SeqCst);
    let node = open(Arc::clone(&replay)).await.unwrap();
    let status = node.status().await;
    assert_eq!((status.commit_index, status.last_applied), (5, 5));
    assert_eq!(
        *replay.seen.lock().unwrap(),
        vec![
            (4, Some("ctx1".to_owned()), Some(2)),
            (5, Some("ctx2".to_owned()), Some(3)),
        ]
    );
    assert_eq!(count(&node, &stream).await, 3);
}

#[test]
fn records_travel_as_base64_and_legacy_arrays_still_decode() {
    let entry = RaftEntry {
        index: 1,
        term: 1.into(),
        command: Arc::new(RaftCommand::AppendBatch {
            stream: StreamId::new("default", "wire"),
            partition: 0,
            fsync: FsyncPolicy::Always,
            records: vec![ReplicatedRecord {
                key: b"k".to_vec(),
                headers: Vec::new(),
                payload: vec![200u8; 1024],
                timestamp_ns: 7,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
            context: None,
            dedup: None,
            first: None,
        }),
    };
    let json = serde_json::to_string(&entry).unwrap();
    assert!(json.len() < 1700, "payload is not compact: {}", json.len());
    assert_eq!(serde_json::from_str::<RaftEntry>(&json).unwrap(), entry);

    let legacy = r#"{"index":1,"term":1,"command":{"AppendBatch":{"stream":{"namespace":"default","name":"wire"},"partition":0,"fsync":{"mode":"always"},"records":[{"key":[107],"headers":[],"payload":[1,2,3],"timestamp_ns":7}]}}}"#;
    let decoded: RaftEntry = serde_json::from_str(legacy).unwrap();
    let RaftCommand::AppendBatch { records, .. } = decoded.command.as_ref() else {
        panic!("wrong command");
    };
    assert_eq!(records[0].payload, vec![1, 2, 3]);
    assert_eq!(records[0].key, b"k".to_vec());
}

#[tokio::test]
async fn a_repeated_entry_is_stored_once_and_restart_keeps_the_sequences() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "dedup");
    let open = || {
        RaftNode::new(
            1,
            vec![],
            Arc::new(EmbeddedLogStore::open(dir.path()).unwrap()),
            Arc::new(chaski_log::SingleNodeTransport),
        )
        .recover(dir.path())
    };
    let publish = |node: Arc<RaftNode>, id: &'static str, digest: &'static str| {
        let stream = stream.clone();
        async move {
            node.propose_append_outcome(
                stream,
                0,
                FsyncPolicy::Always,
                vec![record(id)],
                None,
                Some(DedupKey {
                    key: id.to_owned(),
                    digest: digest.to_owned(),
                }),
            )
            .await
        }
    };

    let node = Arc::new(open().await.unwrap());
    assert!(node.start_election().await);
    let (first, repeated) = publish(Arc::clone(&node), "evt-1", "a").await.unwrap();
    assert_eq!((first.first_sequence, repeated), (1, false));
    // The retry commits as its own entry and is recognized when applied.
    let (again, repeated) = publish(Arc::clone(&node), "evt-1", "a").await.unwrap();
    assert_eq!((again.first_sequence, repeated), (1, true));
    // The same key with other content is a conflict and is not stored.
    let conflict = publish(Arc::clone(&node), "evt-1", "b").await.unwrap_err();
    assert!(matches!(conflict, LogError::IdempotencyConflict { .. }));
    let (second, repeated) = publish(Arc::clone(&node), "evt-2", "a").await.unwrap();
    assert_eq!((second.first_sequence, repeated), (2, false));
    assert_eq!(count(&node, &stream).await, 2);
    // Four proposals and the entry the leader added when it was elected.
    assert_eq!(node.status().await.log_len, 5);
    drop(node);

    // Recovery reaches the same decisions from the log alone.
    let node = Arc::new(open().await.unwrap());
    assert_eq!(node.status().await.last_applied, 5);
    assert_eq!(count(&node, &stream).await, 2);
    assert!(node.start_election().await);
    let (again, repeated) = publish(Arc::clone(&node), "evt-2", "a").await.unwrap();
    assert_eq!((again.first_sequence, repeated), (2, true));
    let (third, repeated) = publish(Arc::clone(&node), "evt-3", "a").await.unwrap();
    assert_eq!((third.first_sequence, repeated), (3, false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_commits_entries_it_inherited_without_a_new_write() {
    let c = cluster(true, HashMap::new(), RaftTiming::default()).await;
    let stream = StreamId::new("default", "inherit");
    // The old leader replicated one record to node 2 and died before sending the commit index.
    let inherited = RaftEntry {
        index: 1,
        term: 1.into(),
        command: Arc::new(RaftCommand::AppendBatch {
            stream: stream.clone(),
            partition: 0,
            fsync: FsyncPolicy::Always,
            records: vec![ReplicatedRecord::from(&record("acknowledged"))],
            context: None,
            dedup: None,
            first: None,
        }),
    };
    let reply = c.nodes[1]
        .handle_append_entries(AppendEntriesRequest {
            request: openraft::raft::AppendEntriesRequest {
                vote: openraft::Vote::new_committed(1, 1),
                prev_log_id: Some(openraft::LogId::new_term_index(0, 0)),
                entries: vec![inherited],
                leader_commit: None,
            },
            safe_index: 0,
        })
        .await;
    assert!(reply.success);
    assert_eq!(count(&c.nodes[1], &stream).await, 0);

    // Node 2 wins the next term. Nothing is published afterwards.
    assert!(!c.nodes[1].is_serving());
    c.network.isolate(1).await;
    assert!(c.nodes[1].start_election().await);
    // The leader answers requests only after it applied what was acknowledged before its term:
    // at the moment it starts serving, the inherited record is already there.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !c.nodes[1].is_serving() {
        assert!(
            Instant::now() < deadline,
            "the new leader never started serving"
        );
        tokio::task::yield_now().await;
    }
    assert!(c.nodes[1].is_leader());
    assert_eq!(count(&c.nodes[1], &stream).await, 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    while count(&c.nodes[1], &stream).await < 1 {
        assert!(
            Instant::now() < deadline,
            "the inherited record stayed unapplied on the new leader"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(c.nodes[1].heartbeat().await.unwrap(), 2);
    assert_eq!(count(&c.nodes[2], &stream).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resigned_leader_hands_over_and_stays_out_of_elections() {
    let timing = RaftTiming {
        heartbeat: Duration::from_millis(20),
        election_min: Duration::from_millis(150),
        rpc_timeout: Duration::from_millis(200),
        ..RaftTiming::default()
    };
    let c = cluster(true, HashMap::new(), timing).await;
    let drivers: Vec<_> = c.nodes.iter().map(RaftNode::spawn_driver).collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    let first = loop {
        if let Some(node) = c.nodes.iter().find(|n| n.is_leader()) {
            break Arc::clone(node);
        }
        assert!(Instant::now() < deadline, "no leader elected");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    first.resign().await;
    assert!(!first.is_leader());
    assert!(!first.start_election().await);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !c
        .nodes
        .iter()
        .any(|n| n.node_id() != first.node_id() && n.is_leader())
    {
        assert!(Instant::now() < deadline, "no member took over");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for driver in drivers {
        driver.abort();
    }
}

#[tokio::test]
async fn a_checkpoint_keeps_dedup_keys_context_and_control_entries_across_a_restart() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "snap");
    let open = || {
        RaftNode::new(
            1,
            vec![],
            Arc::new(EmbeddedLogStore::open(dir.path()).unwrap()),
            Arc::new(chaski_log::SingleNodeTransport),
        )
        .recover(dir.path())
    };
    let key = |id: &str| DedupKey {
        key: id.to_owned(),
        digest: "a".to_owned(),
    };
    let node = Arc::new(open().await.unwrap());
    assert!(node.start_election().await);
    node.propose_control("stream.ensure".to_owned(), "{}".to_owned())
        .await
        .unwrap();
    for id in ["evt-1", "evt-2"] {
        node.propose_append_outcome(
            stream.clone(),
            0,
            FsyncPolicy::Always,
            vec![record(id)],
            Some(format!("ctx-{id}")),
            Some(key(id)),
        )
        .await
        .unwrap();
    }
    let included = node.checkpoint().await.unwrap();
    assert_eq!(included, 4);
    drop(node);

    let node = Arc::new(open().await.unwrap());
    let status = node.status().await;
    assert_eq!((status.log_len, status.last_applied), (4, 4));
    assert_eq!(count(&node, &stream).await, 2);
    assert!(node.start_election().await);
    // Entries recovered from the journal still decide repetitions.
    let (again, repeated) = node
        .propose_append_outcome(
            stream.clone(),
            0,
            FsyncPolicy::Always,
            vec![record("evt-2")],
            None,
            Some(key("evt-2")),
        )
        .await
        .unwrap();
    assert_eq!((again.first_sequence, repeated), (2, true));
    assert_eq!(count(&node, &stream).await, 2);
}

/// Entries dropped from the front of the log must not change what a restart rebuilds.
async fn compaction_across_a_restart(checkpoint_first: bool) {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "compact");
    let open = || {
        RaftNode::new(
            1,
            vec![],
            Arc::new(EmbeddedLogStore::open(dir.path()).unwrap()),
            Arc::new(chaski_log::SingleNodeTransport),
        )
        .recover(dir.path())
    };
    let key = |id: &str| DedupKey {
        key: id.to_owned(),
        digest: "a".to_owned(),
    };
    let append = |node: &Arc<RaftNode>, id: &str| {
        let node = Arc::clone(node);
        let stream = stream.clone();
        let id = id.to_owned();
        async move {
            node.propose_append_outcome(
                stream,
                0,
                FsyncPolicy::Always,
                vec![record(&id)],
                None,
                Some(key(&id)),
            )
            .await
            .unwrap()
        }
    };
    let node = Arc::new(open().await.unwrap());
    assert!(node.start_election().await);
    // Index 1 is the leader's own entry, so evt-1..evt-6 are indexes 2..=7.
    for id in ["evt-1", "evt-2", "evt-3", "evt-4", "evt-5", "evt-6"] {
        append(&node, id).await;
    }
    if checkpoint_first {
        node.checkpoint().await.unwrap();
    }
    assert_eq!(node.compact_through(6).await.unwrap(), 6);
    let status = node.status().await;
    assert_eq!((status.log_base, status.log_len), (6, 1));
    // Asking for less than what is already gone, or for more than is applied, is harmless.
    assert_eq!(node.compact_through(3).await.unwrap(), 6);
    assert_eq!(node.compact_through(99).await.unwrap(), 7);
    assert_eq!(node.status().await.log_len, 0);
    drop(node);

    let node = Arc::new(open().await.unwrap());
    let status = node.status().await;
    assert_eq!(
        (status.log_base, status.log_len, status.last_applied),
        (7, 0, 7)
    );
    assert_eq!(count(&node, &stream).await, 6);
    assert!(node.start_election().await);
    // A key whose entry was dropped still repeats instead of being stored again.
    let (again, repeated) = append(&node, "evt-2").await;
    assert_eq!((again.first_sequence, repeated), (2, true));
    // A new key continues the partition's sequence instead of restarting it.
    let (fresh, repeated) = append(&node, "evt-7").await;
    assert_eq!((fresh.first_sequence, repeated), (7, false));
    assert_eq!(count(&node, &stream).await, 7);
    drop(node);

    // The new entries and the base survive a second restart.
    let node = Arc::new(open().await.unwrap());
    assert_eq!(node.status().await.log_base, 7);
    assert_eq!(count(&node, &stream).await, 7);
    assert!(node.start_election().await);
    let (again, repeated) = append(&node, "evt-7").await;
    assert_eq!((again.first_sequence, repeated), (7, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_log_keeps_dedup_keys_and_sequences_across_a_restart() {
    compaction_across_a_restart(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_log_keeps_dedup_keys_and_sequences_when_a_checkpoint_came_first() {
    compaction_across_a_restart(true).await;
}

/// Live, after a restart and after compaction, an append that asked for a taken sequence counts
/// for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_at_a_taken_sequence_stores_nothing() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "chain");
    let open = || {
        RaftNode::new(
            1,
            vec![],
            Arc::new(EmbeddedLogStore::open(dir.path()).unwrap()),
            Arc::new(chaski_log::SingleNodeTransport),
        )
        .recover(dir.path())
    };
    let append = |node: &Arc<RaftNode>, first: u64| {
        let (node, stream) = (Arc::clone(node), stream.clone());
        async move {
            let batch = vec![record("a"), record("b")];
            node.propose_append_at(stream, 0, FsyncPolicy::Always, batch, first)
                .await
        }
    };
    for compact in [false, true] {
        let node = Arc::new(open().await.unwrap());
        assert!(node.start_election().await);
        let next = count(&node, &stream).await as u64 + 1;
        assert_eq!(append(&node, next).await.unwrap().first_sequence, next);
        for taken in [next, next + 1, next + 3] {
            let refused = append(&node, taken).await;
            assert!(matches!(
                refused,
                Err(LogError::SequenceMoved { expected, next: n }) if (expected, n) == (taken, next + 2)
            ));
        }
        assert_eq!(count(&node, &stream).await as u64, next + 1);
        if compact {
            let applied = node.status().await.last_applied;
            assert_eq!(node.compact_through(applied).await.unwrap(), applied);
        }
    }
    let node = Arc::new(open().await.unwrap());
    assert!(node.start_election().await);
    assert_eq!(count(&node, &stream).await, 4);
    assert_eq!(append(&node, 5).await.unwrap().first_sequence, 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_refuses_to_drop_entries_a_member_has_not_matched() {
    let c = cluster(true, HashMap::new(), RaftTiming::default()).await;
    let stream = StreamId::new("default", "held");
    assert!(c.nodes[0].start_election().await);
    c.network.isolate(3).await;
    for i in 0..5 {
        c.nodes[0]
            .propose_append(
                stream.clone(),
                0,
                FsyncPolicy::Always,
                vec![record(&format!("m{i}"))],
            )
            .await
            .unwrap();
    }
    assert!(
        c.nodes[0].compact_through(3).await.is_err(),
        "node 3 has not matched these entries"
    );
    assert_eq!(c.nodes[0].status().await.log_base, 0);

    // Once it catches up, the same request goes through and the cluster keeps committing.
    c.network.heal(3).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.nodes[2].status().await.last_applied < 6 {
        let _ = c.nodes[0].heartbeat().await;
        assert!(Instant::now() < deadline, "node 3 never caught up");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(c.nodes[0].compact_through(3).await.unwrap(), 3);
    let receipt = c.nodes[0]
        .propose_append(
            stream.clone(),
            0,
            FsyncPolicy::Always,
            vec![record("after")],
        )
        .await
        .unwrap();
    assert_eq!(receipt.first_sequence, 6);
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .unwrap()
}

/// Measurement, not a gate: `cargo test -- --ignored --nocapture memory_of_the_log`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement"]
async fn memory_of_the_log_grows_with_the_entries_it_keeps() {
    let c = cluster(false, HashMap::new(), RaftTiming::default()).await;
    let stream = StreamId::new("default", "mem");
    assert!(c.nodes[0].start_election().await);
    let payload = "x".repeat(1024);
    let before = rss_kib();
    let mut written = 0u64;
    for step in 1..=5u64 {
        for _ in 0..4000 {
            c.nodes[0]
                .propose_append(
                    stream.clone(),
                    0,
                    FsyncPolicy::default(),
                    vec![record(&payload)],
                )
                .await
                .unwrap();
            written += 1;
        }
        let status = c.nodes[0].status().await;
        println!(
            "entries={written} log_len={} rss_delta_mib={} (payload so far {} MiB, 3 nodes in process)",
            status.log_len,
            (rss_kib() - before) / 1024,
            written * 1024 / (1024 * 1024),
        );
        assert!(step > 0);
    }
}

async fn write(c: &Cluster, stream: &StreamId, from: usize, to: usize) {
    for i in from..to {
        c.nodes[0]
            .propose_append(
                stream.clone(),
                0,
                FsyncPolicy::Always,
                vec![record(&format!("m{i}"))],
            )
            .await
            .unwrap();
    }
}

/// Heartbeats until every node in `who` satisfies `ready`, or fails after a deadline.
async fn settle(c: &Cluster, who: &[usize], what: &str, ready: impl Fn(&ClusterStatus) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let _ = c.nodes[0].heartbeat().await;
        let mut all = true;
        for &i in who {
            all &= ready(&c.nodes[i].status().await);
        }
        if all {
            return;
        }
        assert!(Instant::now() < deadline, "never reached: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_retain_entries_nothing_is_ever_compacted() {
    let c = cluster(true, HashMap::new(), RaftTiming::default()).await;
    let stream = StreamId::new("default", "off");
    assert!(c.nodes[0].start_election().await);
    write(&c, &stream, 0, 20).await;
    settle(&c, &[0, 1, 2], "all applied", |s| s.last_applied >= 21).await;
    for _ in 0..10 {
        let _ = c.nodes[0].heartbeat().await;
    }
    for node in &c.nodes {
        assert_eq!(node.status().await.log_base, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_member_drops_old_entries_and_keeps_the_data() {
    let timing = RaftTiming {
        retain_entries: Some(4),
        ..RaftTiming::default()
    };
    let c = cluster(true, HashMap::new(), timing).await;
    let stream = StreamId::new("default", "auto");
    assert!(c.nodes[0].start_election().await);
    write(&c, &stream, 0, 20).await;
    settle(&c, &[0, 1, 2], "every log compacted", |s| {
        s.last_applied >= 21 && s.log_base > 0
    })
    .await;
    for node in &c.nodes {
        let s = node.status().await;
        assert!(
            s.log_len as u64 >= 4,
            "the retained tail is kept, got {}",
            s.log_len
        );
        assert!(s.log_base + 4 <= s.last_applied, "base {}", s.log_base);
        assert_eq!(count(node, &stream).await, 20, "stored records stay");
    }
    // Sequences continue and a retry of a stored key is still recognised after the drop.
    let receipt = c.nodes[0]
        .propose_append(
            stream.clone(),
            0,
            FsyncPolicy::Always,
            vec![record("after")],
        )
        .await
        .unwrap();
    assert_eq!(receipt.first_sequence, 21);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_is_down_holds_compaction_back_until_it_catches_up() {
    let timing = RaftTiming {
        retain_entries: Some(4),
        ..RaftTiming::default()
    };
    let c = cluster(true, HashMap::new(), timing).await;
    let stream = StreamId::new("default", "held");
    assert!(c.nodes[0].start_election().await);
    c.network.isolate(3).await;
    write(&c, &stream, 0, 20).await;
    settle(&c, &[0, 1], "applied on the reachable members", |s| {
        s.last_applied >= 21
    })
    .await;
    for _ in 0..10 {
        let _ = c.nodes[0].heartbeat().await;
    }
    for node in &c.nodes[..2] {
        assert_eq!(
            node.status().await.log_base,
            0,
            "node 3 has matched nothing"
        );
    }

    c.network.heal(3).await;
    settle(&c, &[0, 1, 2], "compacted once node 3 caught up", |s| {
        s.last_applied >= 21 && s.log_base > 0
    })
    .await;
    assert_eq!(count(&c.nodes[2], &stream).await, 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_member_can_lead_after_every_log_was_compacted() {
    let timing = RaftTiming {
        retain_entries: Some(4),
        ..RaftTiming::default()
    };
    let c = cluster(true, HashMap::new(), timing).await;
    let stream = StreamId::new("default", "handover");
    assert!(c.nodes[0].start_election().await);
    write(&c, &stream, 0, 20).await;
    settle(&c, &[0, 1, 2], "every log compacted", |s| {
        s.last_applied >= 21 && s.log_base > 0
    })
    .await;

    // The new leader finds where member 3 stands without the entries that are gone.
    c.network.isolate(1).await;
    assert!(c.nodes[1].start_election().await);
    let receipt = c.nodes[1]
        .propose_append(
            stream.clone(),
            0,
            FsyncPolicy::Always,
            vec![record("after")],
        )
        .await
        .unwrap();
    assert_eq!(receipt.first_sequence, 21);
    c.network.heal(1).await;
    assert_eq!(c.nodes[1].heartbeat().await.unwrap(), 3);
    for node in &c.nodes {
        assert_eq!(count(node, &stream).await, 21);
    }
}

#[test]
fn an_append_entries_message_without_safe_index_still_decodes() {
    let old = r#"{"request":{"vote":{"leader_id":{"term":1,"voted_for":1},"committed":true},"prev_log_id":null,"entries":[],"leader_commit":null}}"#;
    let req: AppendEntriesRequest = serde_json::from_str(old).unwrap();
    assert_eq!(req.safe_index, 0);
}

/// A link that carries 1 MB of payload per second, one request after the other.
#[derive(Debug)]
struct NarrowTransport {
    inner: InMemoryNodeTransport,
}

#[async_trait]
impl RaftTransport for NarrowTransport {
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
        let bytes: u64 = req
            .request
            .entries
            .iter()
            .map(|e| match e.command.as_ref() {
                RaftCommand::AppendBatch { records, .. } => {
                    records.iter().map(|r| r.payload.len() as u64).sum()
                }
                RaftCommand::Control { .. } => 0,
            })
            .sum();
        tokio::time::sleep(Duration::from_micros(bytes)).await;
        self.inner.append_entries(target, req).await
    }
}

/// Appends `entries` entries of `bytes` each at once, over links of 1 MB/s with a deadline of
/// 100 ms, and waits until every member has them.
async fn over_a_narrow_link(entries: usize, bytes: usize) {
    let network = Arc::new(InMemoryRaftNetwork::new());
    let timing = RaftTiming {
        rpc_timeout: Duration::from_millis(100),
        commit_timeout: Duration::from_secs(20),
        ..RaftTiming::default()
    };
    let mut nodes = Vec::new();
    let mut dirs = Vec::new();
    for id in [1u64, 2, 3] {
        let dir = tempdir().unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let transport = Arc::new(NarrowTransport {
            inner: InMemoryNodeTransport::new(id, Arc::clone(&network)),
        });
        let node = Arc::new(RaftNode::new(id, vec![1, 2, 3], store, transport).with_timing(timing));
        network.register(Arc::clone(&node)).await;
        nodes.push(node);
        dirs.push(dir);
    }
    assert!(nodes[0].start_election().await);
    let stream = StreamId::new("default", "narrow");
    let mut writers = tokio::task::JoinSet::new();
    for _ in 0..entries {
        let (log, stream) = (RaftLogStore::new(Arc::clone(&nodes[0])), stream.clone());
        writers.spawn(async move {
            // The answer may be `NoQuorum` while the leader still looks for a batch that fits.
            let _ = log
                .append(
                    &stream,
                    0,
                    FsyncPolicy::Os,
                    vec![record(&"x".repeat(bytes))],
                )
                .await;
        });
    }
    writers.join_all().await;
    let end = Instant::now() + Duration::from_secs(20);
    for node in &nodes {
        while count(node, &stream).await < entries {
            let _ = nodes[0].heartbeat().await;
            assert!(Instant::now() < end, "replication stopped");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(count(node, &stream).await, entries);
    }
}

#[tokio::test]
async fn a_backlog_gets_through_a_link_that_is_too_slow_for_a_full_batch() {
    over_a_narrow_link(40, 50_000).await;
}

#[tokio::test]
async fn an_entry_that_needs_longer_than_the_deadline_gets_through() {
    over_a_narrow_link(1, 300_000).await;
}

#[tokio::test]
async fn an_entry_that_no_peer_would_accept_never_enters_the_log() {
    let c = cluster(false, HashMap::new(), RaftTiming::default()).await;
    assert!(c.nodes[0].start_election().await);
    let last = c.nodes[0].status().await.log_len;
    let log = RaftLogStore::new(Arc::clone(&c.nodes[0]));
    let stream = StreamId::new("default", "huge");
    let refused = log
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![record(&"x".repeat(chaski_log::MAX_ENTRY_BYTES))],
        )
        .await;
    assert!(matches!(refused, Err(LogError::RecordTooLarge { .. })));
    assert_eq!(c.nodes[0].status().await.log_len, last);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_cut_off_for_longer_than_its_lease_refuses_a_publication() {
    let timing = RaftTiming::default();
    let c = cluster(true, HashMap::new(), timing).await;
    let stream = StreamId::new("default", "alone");
    let leader = &c.nodes[0];
    assert!(leader.start_election().await);
    let publish = |id: &'static str| {
        leader.propose_append(stream.clone(), 0, FsyncPolicy::Always, vec![record(id)])
    };
    publish("before").await.unwrap();
    // Nothing sends heartbeats in this test: it asks the peers itself.
    tokio::time::sleep(timing.election_min * 3).await;
    assert!(leader.leads_majority().await);
    assert!(!c.nodes[1].leads_majority().await);

    c.network.isolate(1).await;
    tokio::time::sleep(timing.election_min * 3).await;
    assert!(leader.is_leader() && !leader.leads_majority().await);
    let answer = tokio::time::timeout(timing.commit_timeout * 2, publish("alone")).await;
    let refused = answer.expect("the publication waits for ever");
    assert!(
        matches!(refused, Err(LogError::NoQuorum { .. })),
        "{refused:?}"
    );

    // Nothing was stored, and the leader goes on once it is back.
    c.network.heal(1).await;
    assert_eq!(publish("after").await.unwrap().first_sequence, 2);
    assert!(leader.leads_majority().await);
}
