//! How long a cluster snapshot holds up writers.
//!
//! Three quorum members in one process, on the disk of the directory given first:
//! `cargo run --release -p chaski-core --example snapshot_pause -- /path/on/disk 50000 64`
//! (events, partitions).
#![allow(clippy::unwrap_used, clippy::print_stdout)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use chaski_core::Broker;
use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork, StreamConfig};
use chaski_proto::v1::CloudEventEnvelope;

const WRITERS: usize = 256;

fn event(id: String) -> CloudEventEnvelope {
    CloudEventEnvelope {
        source: "chaski://bench".into(),
        event_type: "bench".into(),
        partition_key: id.clone(),
        payload: Bytes::from(vec![7; 1024]),
        id,
        ..Default::default()
    }
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let dir = tempfile::tempdir_in(args.next().unwrap()).unwrap();
    let events: usize = args.next().unwrap().parse().unwrap();
    let partitions: u32 = args.next().unwrap().parse().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut members = Vec::new();
    for id in 1..=3 {
        let transport = Arc::new(InMemoryNodeTransport::new(id, network.clone()));
        let root = dir.path().join(id.to_string());
        let member = Broker::open_quorum(&root, id, vec![1, 2, 3], transport).await;
        let (broker, node) = member.unwrap();
        network.register(node.clone()).await;
        members.push((broker, node));
    }
    assert!(members[0].1.start_election().await);
    let leader = Arc::clone(&members[0].0);
    let mut config = StreamConfig::new("default", "bench");
    config.partitions = partitions;
    leader.create_stream_replicated(config).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for w in 0..WRITERS {
        let leader = Arc::clone(&leader);
        tasks.spawn(async move {
            for i in 0..events / WRITERS {
                // A busy disk can hold up the majority. The ID keeps a repeated event out.
                let event = event(format!("{w}-{i}"));
                while leader
                    .publish("default", "bench", event.clone())
                    .await
                    .is_err()
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    members[0].1.heartbeat().await.unwrap();

    println!("events partitions member paused_ms total_ms package_mib slowest_publish_ms");
    for (name, member) in [("none", None), ("follower", Some(1)), ("leader", Some(0))] {
        for round in 0..3 {
            let stop = Arc::new(AtomicBool::new(false));
            let writer = tokio::spawn({
                let (leader, stop) = (Arc::clone(&leader), Arc::clone(&stop));
                async move {
                    let mut slowest = Duration::ZERO;
                    let mut n = 0;
                    while !stop.load(Ordering::Relaxed) {
                        let started = Instant::now();
                        let event = event(format!("probe-{name}-{round}-{n}"));
                        leader.publish("default", "bench", event).await.unwrap();
                        slowest = slowest.max(started.elapsed());
                        n += 1;
                    }
                    slowest
                }
            });
            tokio::time::sleep(Duration::from_millis(300)).await;
            let started = Instant::now();
            let mut report = None;
            if let Some(i) = member {
                report = Some(members[i].1.create_snapshot().await.unwrap());
            } else {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let total = started.elapsed().as_millis();
            stop.store(true, Ordering::Relaxed);
            let slowest = writer.await.unwrap().as_secs_f64() * 1e3;
            let paused = report
                .as_ref()
                .map_or(0.0, |r| r.paused.as_secs_f64() * 1e3);
            let mib = report.map_or(0, |r| r.manifest.total_bytes() >> 20);
            println!("{events} {partitions} {name} {paused:.1} {total} {mib} {slowest:.1}");
        }
    }
}
