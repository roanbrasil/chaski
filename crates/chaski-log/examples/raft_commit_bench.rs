#![allow(clippy::unwrap_used, clippy::expect_used, clippy::cast_precision_loss)]
//! Quorum commit latency and throughput of three durable nodes in one process.
//!
//! `raft_commit_bench <data-dir> [seconds-per-step]` prints one line per writer count.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chaski_log::{
    EmbeddedLogStore, FsyncPolicy, InMemoryNodeTransport, InMemoryRaftNetwork, LogRecord, RaftNode,
    StreamId,
};

fn percentile(sorted: &[Duration], q: f64) -> f64 {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let at = ((sorted.len() - 1) as f64 * q) as usize;
    sorted[at].as_secs_f64() * 1000.0
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let root = std::path::PathBuf::from(args.next().expect("data directory"));
    let seconds: u64 = args.next().map_or(4, |s| s.parse().unwrap());
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let dir = root.join(format!("n{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(EmbeddedLogStore::open(&dir).unwrap());
        let transport = Arc::new(InMemoryNodeTransport::new(id, Arc::clone(&network)));
        let node = RaftNode::new(id, vec![1, 2, 3], store, transport)
            .recover(&dir)
            .await
            .unwrap();
        let node = Arc::new(node);
        network.register(Arc::clone(&node)).await;
        nodes.push(node);
    }
    assert!(nodes[0].start_election().await);
    let payload = Bytes::from(vec![7u8; 1024]);
    for writers in [1usize, 16, 64] {
        let started = Instant::now();
        let end = started + Duration::from_secs(seconds);
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..writers {
            let node = Arc::clone(&nodes[0]);
            let payload = payload.clone();
            tasks.spawn(async move {
                let stream = StreamId::new("default", "bench");
                let mut took = Vec::new();
                while Instant::now() < end {
                    let record = LogRecord {
                        key: Bytes::new(),
                        headers: Bytes::new(),
                        payload: payload.clone(),
                        timestamp_ns: 1,
                        ttl_ms: 0,
                        deliver_at_ns: 0,
                    };
                    let at = Instant::now();
                    node.propose_append(stream.clone(), 0, FsyncPolicy::Always, vec![record])
                        .await
                        .unwrap();
                    took.push(at.elapsed());
                }
                took
            });
        }
        let mut all = Vec::new();
        while let Some(part) = tasks.join_next().await {
            all.extend(part.unwrap());
        }
        let rate = all.len() as f64 / started.elapsed().as_secs_f64();
        all.sort_unstable();
        println!(
            "writers={writers} commits={} rate={rate:.0}/s p50={:.2}ms p99={:.2}ms",
            all.len(),
            percentile(&all, 0.5),
            percentile(&all, 0.99),
        );
    }
}
