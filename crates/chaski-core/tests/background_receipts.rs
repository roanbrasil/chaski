//! Receipts, groups and the log agree after a crash.
#![allow(clippy::unwrap_used)]
use std::path::Path;

use chaski_core::Broker;
use chaski_log::{MetaStore, StreamConfig};
use chaski_proto::v1::CloudEventEnvelope;

fn event(id: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.into(),
        source: "test".into(),
        event_type: "test".into(),
        payload: id.as_bytes().to_vec().into(),
        ..CloudEventEnvelope::default()
    }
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

fn stream(broker: &Broker) {
    let mut config = StreamConfig::new("default", "orders");
    config.partitions = 1;
    config.schemaless = true;
    broker.create_stream(config).unwrap();
}

/// The files as another process would find them after this one was killed.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_broker_still_deduplicates() {
    let dir = tempfile::tempdir().unwrap();
    let (live, crashed) = (dir.path().join("live"), dir.path().join("crashed"));
    let broker = Broker::open(&live).unwrap();
    stream(&broker);
    for n in 0..300 {
        let sent = broker.publish("", "orders", event(&format!("e{n}"))).await;
        assert!(!sent.unwrap().deduplicated);
    }
    copy(&live, &crashed);

    let broker = Broker::open(&crashed).unwrap();
    for n in 0..300 {
        let again = broker.publish("", "orders", event(&format!("e{n}"))).await;
        let again = again.unwrap();
        assert!(again.deduplicated, "e{n} was stored twice");
        assert_eq!(again.sequence, n + 1);
    }
    let mut changed = event("e7");
    changed.payload = b"other".to_vec().into();
    assert!(broker.publish("", "orders", changed).await.is_err());
}

/// Metadata reached the disk, the newest events did not.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_event_can_be_published_again() {
    let dir = tempfile::tempdir().unwrap();
    for attempt in 0..50 {
        let root = dir.path().join(attempt.to_string());
        if lose_newest_event(&root).await {
            return;
        }
    }
    panic!("the background sync always came first");
}

/// Returns `false` if the event was synced before the copy, so nothing was lost.
async fn lose_newest_event(root: &Path) -> bool {
    let (live, crashed) = (root.join("live"), root.join("crashed"));
    let broker = Broker::open(&live).unwrap();
    stream(&broker);
    broker.publish("", "orders", event("kept")).await.unwrap();
    broker.flush().await.unwrap();
    let streams = root.join("streams");
    copy(&live.join("streams"), &streams);
    broker.publish("", "orders", event("lost")).await.unwrap();
    // A durable commit in the same database carries the receipt to the disk, still noted.
    broker
        .create_stream(StreamConfig::new("default", "other"))
        .unwrap();
    copy(&live, &crashed);
    std::fs::remove_dir_all(crashed.join("streams")).unwrap();
    copy(&streams, &crashed.join("streams"));
    let stored = MetaStore::open(&crashed.join("meta.redb")).unwrap();
    if stored.unsettled_partitions().unwrap().is_empty() {
        return false;
    }
    drop(stored);

    let broker = Broker::open(&crashed).unwrap();
    let kept = broker.publish("", "orders", event("kept")).await.unwrap();
    assert!(kept.deduplicated);
    let lost = broker.publish("", "orders", event("lost")).await.unwrap();
    assert!(
        !lost.deduplicated,
        "the event is gone, its receipt must be too"
    );
    assert_eq!(lost.sequence, 2);
    true
}

/// The events of a synced stream reached the disk, their receipts did not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synced_events_rebuild_their_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let (live, crashed) = (dir.path().join("live"), dir.path().join("crashed"));
    let broker = Broker::open(&live).unwrap();
    broker.segment_writers(2).unwrap();
    let mut config = StreamConfig::new("default", "orders");
    config.fsync_policy = chaski_log::FsyncPolicy::Always;
    broker.create_stream(config).unwrap();
    broker.publish("", "orders", event("first")).await.unwrap();
    broker.flush().await.unwrap();
    copy(&live, &crashed);

    let sent = (0..400).map(|n| {
        let broker = std::sync::Arc::clone(&broker);
        tokio::spawn(async move { broker.publish("", "orders", event(&format!("e{n}"))).await })
    });
    let mut sequences = Vec::new();
    for sent in sent.collect::<Vec<_>>() {
        sequences.push(sent.await.unwrap().unwrap().sequence);
    }
    std::fs::remove_dir_all(crashed.join("streams")).unwrap();
    copy(&live.join("streams"), &crashed.join("streams"));

    let broker = Broker::open(&crashed).unwrap();
    for (n, sequence) in sequences.into_iter().enumerate() {
        let again = broker.publish("", "orders", event(&format!("e{n}"))).await;
        let again = again.unwrap();
        assert!(again.deduplicated, "e{n} was stored twice");
        assert_eq!(again.sequence, sequence);
    }
}
