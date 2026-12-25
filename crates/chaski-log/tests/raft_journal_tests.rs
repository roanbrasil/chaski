#![allow(clippy::unwrap_used, clippy::expect_used)]
//! Storage faults, data of the engine that preceded openraft, and entries larger than the cache.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use chaski_log::{
    AppendReceipt, ApplyHook, EmbeddedLogStore, FsyncPolicy, InMemoryNodeTransport,
    InMemoryRaftNetwork, LogError, LogRecord, LogResult, LogStore, RaftCommand, RaftNode,
    RaftTiming, SingleNodeTransport, StreamId,
};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use tempfile::tempdir;

const OLD_LOG: TableDefinition<'_, u64, &str> = TableDefinition::new("consensus_v1");
const OLD_PAGES: TableDefinition<'_, u64, &[u8]> = TableDefinition::new("raft_snapshot_v1");

fn record(payload: Vec<u8>) -> LogRecord {
    LogRecord {
        key: Bytes::new(),
        headers: Bytes::new(),
        payload: Bytes::from(payload),
        timestamp_ns: 1,
        ttl_ms: 0,
        deliver_at_ns: 0,
    }
}

async fn open(dir: &Path) -> LogResult<RaftNode> {
    let store = Arc::new(EmbeddedLogStore::open(dir)?);
    RaftNode::new(1, vec![], store, Arc::new(SingleNodeTransport))
        .recover(dir)
        .await
}

/// Writes what the previous engine left behind after `entries`.
fn old_journal(dir: &Path, header: &str, entries: &[&str]) {
    let db = redb::Database::create(dir.join("consensus.redb")).unwrap();
    let tx = db.begin_write().unwrap();
    {
        let mut log = tx.open_table(OLD_LOG).unwrap();
        log.insert(0, header).unwrap();
        for (i, entry) in (1..).zip(entries) {
            log.insert(i, *entry).unwrap();
        }
        tx.open_table(OLD_PAGES).unwrap();
    }
    tx.commit().unwrap();
}

#[tokio::test]
async fn a_log_of_the_previous_engine_is_refused_and_left_untouched() {
    let dir = tempdir().unwrap();
    let entry =
        r#"{"index":1,"term":3,"command":{"Control":{"kind":"stream.ensure","body":"{}"}}}"#;
    EmbeddedLogStore::open(dir.path()).unwrap();
    old_journal(dir.path(), "[1,[],3,1,1]", &[entry]);
    for _ in 0..2 {
        let refused = open(dir.path()).await.unwrap_err().to_string();
        assert!(refused.contains("earlier Chaski version"), "{refused}");
    }
    let db = redb::Database::create(dir.path().join("consensus.redb")).unwrap();
    let tx = db.begin_read().unwrap();
    let log = tx.open_table(OLD_LOG).unwrap();
    assert_eq!(log.get(0).unwrap().unwrap().value(), "[1,[],3,1,1]");
    assert_eq!(log.get(1).unwrap().unwrap().value(), entry);
}

#[tokio::test]
async fn a_previous_journal_without_entries_hands_over_its_term_and_vote() {
    let dir = tempdir().unwrap();
    EmbeddedLogStore::open(dir.path()).unwrap();
    // Every standalone server of the previous version has one: it elected itself and wrote nothing.
    old_journal(dir.path(), "[1,[],4,1,0]", &[]);
    let node = Arc::new(open(dir.path()).await.unwrap());
    assert_eq!(node.current_term(), 4);
    let vote = chaski_log::RequestVoteRequest::new(4, 2, 9, 4);
    assert!(!node.handle_request_vote(vote).await.vote_granted);
    assert!(node.start_election().await);
    assert_eq!(node.current_term(), 5);
    drop(node);
    assert_eq!(open(dir.path()).await.unwrap().current_term(), 5);
}

#[tokio::test]
async fn applied_data_without_a_journal_is_refused() {
    let dir = tempdir().unwrap();
    let node = Arc::new(open(dir.path()).await.unwrap());
    assert!(node.start_election().await);
    let stream = StreamId::new("default", "lost");
    node.propose_append(stream, 0, FsyncPolicy::Always, vec![record(vec![1])])
        .await
        .unwrap();
    drop(node);
    tokio::time::sleep(Duration::from_millis(200)).await;
    std::fs::remove_file(dir.path().join("consensus.redb")).unwrap();
    let refused = open(dir.path()).await.unwrap_err().to_string();
    assert!(refused.contains("missing consensus journal"), "{refused}");
}

/// Fails to apply once told to.
#[derive(Debug, Default)]
struct BrokenHook(AtomicBool);

#[async_trait]
impl ApplyHook for BrokenHook {
    async fn applied(
        &self,
        _index: u64,
        _command: &RaftCommand,
        _receipt: Option<&AppendReceipt>,
    ) -> LogResult<()> {
        if self.0.load(Ordering::SeqCst) {
            return Err(LogError::Raft("disk is gone".to_owned()));
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_with_a_storage_fault_stops_leading_and_another_member_takes_over() {
    let timing = RaftTiming {
        heartbeat: Duration::from_millis(20),
        election_min: Duration::from_millis(150),
        ..RaftTiming::default()
    };
    let network = Arc::new(InMemoryRaftNetwork::new());
    let hook = Arc::new(BrokenHook::default());
    let (mut dirs, mut nodes) = (Vec::new(), Vec::new());
    for id in 1..=3u64 {
        let dir = tempdir().unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let transport = Arc::new(InMemoryNodeTransport::new(id, Arc::clone(&network)));
        let mut node = RaftNode::new(id, vec![1, 2, 3], store, transport).with_timing(timing);
        if id == 1 {
            node = node.with_hook(hook.clone());
        }
        let node = Arc::new(node.recover(dir.path()).await.unwrap());
        network.register(Arc::clone(&node)).await;
        nodes.push(node);
        dirs.push(dir);
    }
    assert!(nodes[0].start_election().await);
    let drivers: Vec<_> = nodes.iter().map(RaftNode::spawn_driver).collect();
    let stream = StreamId::new("default", "fault");
    let write = |node: &Arc<RaftNode>, byte: u8| {
        let (node, stream) = (Arc::clone(node), stream.clone());
        async move {
            node.propose_append(stream, 0, FsyncPolicy::Always, vec![record(vec![byte])])
                .await
        }
    };
    write(&nodes[0], 1).await.unwrap();

    hook.0.store(true, Ordering::SeqCst);
    assert!(write(&nodes[0], 2).await.is_err());
    assert!(!nodes[0].is_leader() && !nodes[0].is_serving());
    assert!(!nodes[0].start_election().await);
    let deadline = Instant::now() + Duration::from_secs(20);
    let next = loop {
        if let Some(node) = nodes[1..].iter().find(|n| n.is_serving()) {
            break node;
        }
        assert!(Instant::now() < deadline, "no healthy member took over");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // The entry had reached the quorum, so the new leader has it.
    let kept = next
        .store()
        .read(&stream, 0, 1, 10, usize::MAX)
        .await
        .unwrap();
    assert_eq!(kept.len(), 2);
    for driver in drivers {
        driver.abort();
    }
}

#[tokio::test]
async fn control_kinds_of_the_consensus_layer_are_reserved() {
    let dir = tempdir().unwrap();
    let node = Arc::new(open(dir.path()).await.unwrap());
    assert!(node.start_election().await);
    let refused = node
        .propose_control("raft.membership".to_owned(), "{}".to_owned())
        .await;
    assert!(matches!(refused, Err(LogError::InvalidArgument(_))));
}

async fn member(id: u64, dir: &Path, network: &Arc<InMemoryRaftNetwork>) -> Arc<RaftNode> {
    let store = Arc::new(EmbeddedLogStore::open(dir).unwrap());
    let transport = Arc::new(InMemoryNodeTransport::new(id, Arc::clone(network)));
    let node = RaftNode::new(id, vec![1, 2, 3], store, transport)
        .recover(dir)
        .await
        .unwrap();
    let node = Arc::new(node);
    network.register(Arc::clone(&node)).await;
    node
}

/// Writes five records on three members, optionally purges them, and starts the cluster again
/// with member 3 on an empty directory. Returns what member 3 applied, and what the leader did.
async fn restart_with_an_empty_member(purge: bool) -> (u64, u64) {
    let stream = StreamId::new("default", "wiped");
    let mut dirs: Vec<_> = (0..3).map(|_| tempdir().unwrap()).collect();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut nodes = Vec::new();
    for (id, dir) in (1..).zip(&dirs) {
        nodes.push(member(id, dir.path(), &network).await);
    }
    assert!(nodes[0].start_election().await);
    for byte in 0..5 {
        nodes[0]
            .propose_append(stream.clone(), 0, FsyncPolicy::Os, vec![record(vec![byte])])
            .await
            .unwrap();
    }
    assert_eq!(nodes[0].heartbeat().await.unwrap(), 3);
    if purge {
        for node in &nodes {
            assert_eq!(node.compact_through(4).await.unwrap(), 4);
        }
    }
    // The network holds the nodes and each node holds the network. Stand-ins free the nodes.
    let spare = tempdir().unwrap();
    for id in 1..=3 {
        let store = Arc::new(EmbeddedLogStore::open(spare.path()).unwrap());
        let stand_in = RaftNode::new(id, vec![], store, Arc::new(SingleNodeTransport));
        network.register(Arc::new(stand_in)).await;
    }
    drop((nodes, network));
    dirs[2] = tempdir().unwrap();

    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut nodes = Vec::new();
    for (id, dir) in (1..).zip(&dirs) {
        nodes.push(member(id, dir.path(), &network).await);
    }
    assert!(nodes[0].start_election().await);
    nodes[0]
        .propose_append(stream.clone(), 0, FsyncPolicy::Os, vec![record(vec![9])])
        .await
        .unwrap();
    let _ = nodes[0].heartbeat().await.unwrap();
    let read = nodes[2].store().read(&stream, 0, 1, 10, usize::MAX).await;
    assert_eq!(read.map_or(0, |r| r.len()), if purge { 0 } else { 6 });
    (
        nodes[2].status().await.last_applied,
        nodes[0].status().await.last_applied,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_member_gets_the_whole_log_from_the_next_leader() {
    let (member, leader) = restart_with_an_empty_member(false).await;
    assert_eq!(member, leader);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_needs_purged_entries_stays_behind_and_the_others_go_on() {
    let (member, leader) = restart_with_an_empty_member(true).await;
    assert_eq!(member, 0);
    assert_eq!(leader, 8);
}
