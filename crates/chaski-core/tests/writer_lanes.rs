#![allow(clippy::unwrap_used, clippy::expect_used)]
//! Streams that share a writer lane do not hold each other up.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use chaski_core::Broker;
use chaski_log::{FsyncPolicy, StreamConfig};
use chaski_proto::v1::CloudEventEnvelope;
use tempfile::tempdir;
use tokio::task::JoinSet;

const BUSY: u64 = 64;

/// A broker with one lane, so all streams share it.
fn one_lane(root: &std::path::Path, streams: &[&str]) -> Arc<Broker> {
    let broker = Broker::open(root).unwrap();
    broker.segment_writers(1).unwrap();
    for stream in streams {
        let mut config = StreamConfig::new("default", *stream);
        config.schemaless = true;
        config.partitions = 1;
        config.fsync_policy = FsyncPolicy::Always;
        broker.create_stream(config).unwrap();
    }
    broker
}

fn event(id: String) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id,
        source: "test".into(),
        event_type: "test".into(),
        payload: b"{}".to_vec().into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_stream_does_not_starve_a_quiet_one() {
    let root = tempdir().unwrap();
    let broker = one_lane(root.path(), &["busy", "quiet"]);
    let (stop, done) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let mut writers = JoinSet::new();
    for writer in 0..BUSY {
        let (broker, stop, done) = (Arc::clone(&broker), Arc::clone(&stop), Arc::clone(&done));
        writers.spawn(async move {
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                let event = event(format!("{writer}-{n}"));
                broker.publish("default", "busy", event).await.unwrap();
                done.fetch_add(1, Ordering::Relaxed);
                n += 1;
            }
            n
        });
    }
    while done.load(Ordering::Relaxed) < BUSY {
        tokio::task::yield_now().await;
    }
    let mut last = 0;
    for n in 0..50 {
        let before = done.load(Ordering::Relaxed);
        let publish = broker.publish("default", "quiet", event(n.to_string()));
        let receipt = tokio::time::timeout(Duration::from_secs(60), publish);
        let receipt = receipt.await.expect("the quiet stream starves").unwrap();
        assert_eq!(receipt.sequence, n + 1);
        assert!(receipt.timestamp_ns > last, "every event has its own time");
        last = receipt.timestamp_ns;
        // What is left of the window that is being written, and the next one.
        let passed = done.load(Ordering::Relaxed) - before;
        assert!(passed <= 4 * BUSY, "{passed} events went first");
    }
    stop.store(true, Ordering::Relaxed);
    let total: u64 = writers.join_all().await.into_iter().sum();
    broker.close(Duration::from_secs(30)).await.unwrap();

    let broker = Broker::open(root.path()).unwrap();
    let mut next = vec![0; usize::try_from(BUSY).unwrap()];
    let (mut from, mut stored) = (1, 0);
    loop {
        let page = broker.read_events("default", "busy", from, 1000).await;
        let page = page.unwrap();
        let Some(end) = page.last() else { break };
        from = end.sequence + 1;
        for message in page {
            stored += 1;
            assert_eq!(message.sequence, stored);
            let id = message.event.unwrap().id;
            let (writer, n) = id.split_once('-').unwrap();
            let next = &mut next[writer.parse::<usize>().unwrap()];
            assert_eq!(n.parse::<u64>().unwrap(), *next, "order of one writer");
            *next += 1;
        }
    }
    assert_eq!(stored, total);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_stream_does_not_stop_the_others() {
    let root = tempdir().unwrap();
    let broker = one_lane(root.path(), &["broken", "healthy"]);
    let blocker = broken_partition(root.path());
    let mut writers = JoinSet::new();
    for n in 0..200 {
        let broker = Arc::clone(&broker);
        let stream = if n % 2 == 0 { "broken" } else { "healthy" };
        writers.spawn(async move {
            let result = broker.publish("default", stream, event(n.to_string()));
            (stream, result.await)
        });
    }
    let mut sequences = Vec::new();
    while let Some(result) = writers.join_next().await {
        let (stream, result) = result.unwrap();
        assert_eq!(result.is_ok(), stream == "healthy", "{stream}: {result:?}");
        sequences.extend(result.map(|receipt| receipt.sequence));
    }
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=100).collect::<Vec<_>>());

    // The refused events were not stored, and can be published once the cause is gone.
    std::fs::remove_file(blocker).unwrap();
    let receipt = broker.publish("default", "broken", event("0".into())).await;
    let receipt = receipt.unwrap();
    assert_eq!((receipt.sequence, receipt.deduplicated), (1, false));
}

/// Puts a file where the directory of the partition belongs, so its first append fails.
fn broken_partition(root: &std::path::Path) -> std::path::PathBuf {
    let partition = root.join("streams/default/broken/p0000");
    let _ = std::fs::remove_dir_all(&partition);
    std::fs::create_dir_all(partition.parent().unwrap()).unwrap();
    std::fs::write(&partition, "").unwrap();
    partition
}
