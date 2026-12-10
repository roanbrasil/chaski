//! Runnable Phase 10 sample: 3-Node Raft Consensus Cluster with Quorum Replication,
//! Leader Isolation, Automatic Failover, Split-Brain Protection, and Partition Heal Catch-Up.
//!
//! Run with:
//! `cargo run -p chaski-log --example raft_cluster_demo`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use bytes::Bytes;
use chaski_log::{
    EmbeddedLogStore, FsyncPolicy, InMemoryNodeTransport, InMemoryRaftNetwork, LogRecord, LogStore,
    RaftLogStore, RaftNode, StreamId,
};
use tempfile::tempdir;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();

    for id in [1u64, 2, 3] {
        let dir = tempdir()?;
        let store = Arc::new(EmbeddedLogStore::open(dir.path())?);
        let transport = Arc::new(InMemoryNodeTransport::new(id, Arc::clone(&network)));
        let node = Arc::new(RaftNode::new(id, vec![1, 2, 3], store, transport));
        network.register(Arc::clone(&node)).await;
        dirs.push(dir);
        nodes.push(node);
    }

    let stream = StreamId::new("default", "agent.tasks");

    // 1. Elect Node 1 as Leader
    nodes[0].start_election().await;
    println!(
        "1. Elected Node 1 -> role={:?} term={}",
        nodes[0].status().await.role,
        nodes[0].current_term()
    );

    // 2. Replicate a write across all 3 nodes via RaftLogStore
    let log1 = RaftLogStore::new(Arc::clone(&nodes[0]));
    let r1 = log1
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"task-1"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"{\"step\":\"started\"}"),
                timestamp_ns: 1,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await?;
    println!(
        "2. Quorum append on Node 1 -> term={} seq={}",
        r1.raft_term, r1.first_sequence
    );

    // 3. Isolate Node 1 -> split-brain write rejected!
    network.isolate(1).await;
    let split = log1
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"split"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"blocked"),
                timestamp_ns: 2,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await;
    println!(
        "3. Isolated Node 1 write rejected -> {}",
        split.unwrap_err()
    );

    // 4. Node 2 takes over as Leader in term 2 and commits a write
    nodes[1].start_election().await;
    let log2 = RaftLogStore::new(Arc::clone(&nodes[1]));
    let r2 = log2
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"task-2"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"{\"step\":\"failover-ok\"}"),
                timestamp_ns: 3,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await?;
    println!(
        "4. Failover Leader Node 2 committed -> term={} seq={}",
        r2.raft_term, r2.first_sequence
    );

    // 5. Heal partition -> Node 1 steps down to Follower and catches up
    network.heal(1).await;
    nodes[1].heartbeat().await?;
    let n1_status = nodes[0].status().await;
    let n1_count = nodes[0]
        .store()
        .read(&stream, 0, 1, 10, 1024 * 1024)
        .await?
        .len();
    println!(
        "5. Partition healed -> Node 1 role={:?} leader={:?} term={} durable_records={n1_count}",
        n1_status.role, n1_status.leader_id, n1_status.current_term
    );

    drop(dirs);
    Ok(())
}
