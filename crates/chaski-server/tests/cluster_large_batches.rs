//! Entries and backlogs larger than the default body limit of the HTTP server reach every member.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chaski_log::{FsyncPolicy, LogRecord, LogStore, RaftLogStore, StreamId};
use chaski_server::{ClusterConfig, RunningServer, ServerConfig, spawn_quorum_server};
use tempfile::{TempDir, tempdir};

fn record(bytes: usize) -> LogRecord {
    LogRecord {
        key: Bytes::new(),
        headers: Bytes::new(),
        payload: Bytes::from(vec![b'x'; bytes]),
        timestamp_ns: 1,
        ttl_ms: 0,
        deliver_at_ns: 0,
    }
}

async fn cluster() -> (Vec<TempDir>, Vec<RunningServer>) {
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    for node_id in 1..=3u64 {
        let dir = tempdir().unwrap();
        let peers: BTreeMap<_, _> = (1..=3)
            .filter(|id| *id != node_id)
            .map(|id| (id, String::new()))
            .collect();
        let node = spawn_quorum_server(
            ServerConfig {
                data_dir: dir.path().to_path_buf(),
                grpc_addr: "127.0.0.1:0".parse().unwrap(),
                http_addr: "127.0.0.1:0".parse().unwrap(),
            },
            ClusterConfig {
                node_id,
                peers,
                auto_elect_standalone: false,
                auto_elect: false,
                shared_secret: None,
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        dirs.push(dir);
        nodes.push(node);
    }
    for from in &nodes {
        for (id, to) in (1u64..).zip(&nodes) {
            let transport = from.raft_transport.as_ref().unwrap();
            transport
                .set_peer(id, format!("http://{}", to.http_addr))
                .await;
        }
    }
    assert!(nodes[0].raft_node.start_election().await);
    (dirs, nodes)
}

async fn stored_everywhere(nodes: &[RunningServer], stream: &StreamId, expected: usize) {
    let end = Instant::now() + Duration::from_secs(30);
    for node in nodes {
        loop {
            let _ = nodes[0].raft_node.heartbeat().await;
            let store = node.raft_node.store();
            let held = store
                .read(stream, 0, 1, 1_000, usize::MAX)
                .await
                .map_or(0, |r| r.len());
            if held == expected {
                break;
            }
            assert!(Instant::now() < end, "{held} of {expected} records");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_large_entry_reaches_every_member() {
    let (_dirs, nodes) = cluster().await;
    let log = RaftLogStore::new(Arc::clone(&nodes[0].raft_node));
    let stream = StreamId::new("default", "large");
    log.append(&stream, 0, FsyncPolicy::Os, vec![record(3 * 1024 * 1024)])
        .await
        .unwrap();
    stored_everywhere(&nodes, &stream, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_of_ordinary_entries_reaches_every_member() {
    let (_dirs, nodes) = cluster().await;
    let log = Arc::new(RaftLogStore::new(Arc::clone(&nodes[0].raft_node)));
    let stream = StreamId::new("default", "backlog");
    let mut writers = tokio::task::JoinSet::new();
    for _ in 0..100 {
        let (log, stream) = (Arc::clone(&log), stream.clone());
        writers.spawn(async move {
            log.append(&stream, 0, FsyncPolicy::Os, vec![record(64 * 1024)])
                .await
        });
    }
    while let Some(done) = writers.join_next().await {
        done.unwrap().unwrap();
    }
    stored_everywhere(&nodes, &stream, 100).await;
}
