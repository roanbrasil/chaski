//! Receipts, groups and the log agree after a crash.
#![allow(clippy::unwrap_used)]
use std::path::Path;
use std::time::Duration;

use chaski_core::Broker;
use chaski_log::meta::batch::CommitQueue;
use chaski_log::{IdempotencyRecord, MetaStore, StreamConfig};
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

/// Under load, and in earlier versions, a receipt reaches the disk before its event, with a note.
#[tokio::test(flavor = "multi_thread")]
async fn a_noted_receipt_goes_away_with_its_event() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    stream(&broker);
    broker.publish("", "orders", event("kept")).await.unwrap();
    broker.flush().await.unwrap();
    drop(broker);

    let id = StreamConfig::new("default", "orders").id();
    let store = loop {
        // Background tasks of the closed broker may hold the file for a moment.
        match MetaStore::open(&dir.path().join("meta.redb")) {
            Ok(store) => break std::sync::Arc::new(store),
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
        }
    };
    let queue = CommitQueue::start(&store).unwrap();
    let lost = IdempotencyRecord {
        partition: 0,
        sequence: 2,
        timestamp_ns: 1,
        payload_sha256: String::new(),
    };
    queue.publish(&id, "lost", &lost, false).await.unwrap();
    queue.settle(Vec::new()).await.unwrap();
    assert!(store.get_idempotency(&id, "lost").unwrap().is_some());
    drop((queue, store));

    let broker = loop {
        match Broker::open(dir.path()) {
            Ok(broker) => break broker,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
        }
    };
    let again = broker.publish("", "orders", event("lost")).await.unwrap();
    assert!(!again.deduplicated, "the receipt outlived its event");
    assert_eq!(again.sequence, 2);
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
    // A durable commit in the same database carries every stored receipt to the disk.
    broker
        .create_stream(StreamConfig::new("default", "other"))
        .unwrap();
    copy(&live, &crashed);
    std::fs::remove_dir_all(crashed.join("streams")).unwrap();
    copy(&streams, &crashed.join("streams"));
    let stored = MetaStore::open(&crashed.join("meta.redb")).unwrap();
    let id = StreamConfig::new("default", "orders").id();
    if stored.get_idempotency(&id, "lost").unwrap().is_some() {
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

/// The log went on for more than one segment after the last receipt reached the disk.
#[tokio::test(flavor = "multi_thread")]
async fn receipts_are_rebuilt_from_several_segments() {
    let large = |n: usize| CloudEventEnvelope {
        payload: vec![b'x'; 1 << 20].into(),
        ..event(&format!("e{n}"))
    };
    for lightweight in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let [live, crashed] = ["live", "crashed"].map(|name| dir.path().join(name));
        // The lightweight round has its metadata on a volume of its own.
        let open = |root: &Path| {
            let metadata = lightweight.then(|| root.join("metadata"));
            Broker::open_profile(root.join("data"), lightweight, metadata.as_deref()).unwrap()
        };
        if lightweight {
            let volumes = [live.join("data"), live.join("metadata")];
            for volume in &volumes {
                std::fs::create_dir_all(volume).unwrap();
            }
            chaski_core::volumes::initialize(&volumes[0], &volumes[1]).unwrap();
        }
        let broker = open(&live);
        stream(&broker);
        broker.publish("", "orders", event("first")).await.unwrap();
        broker.flush().await.unwrap();
        copy(&live, &crashed);
        for n in 0..70 {
            broker.publish("", "orders", large(n)).await.unwrap();
            if n == 65 {
                // A segment grows past its limit while the disk is behind. Now it can close.
                broker.flush().await.unwrap();
            }
        }
        let streams = crashed.join("data/streams");
        std::fs::remove_dir_all(&streams).unwrap();
        copy(&live.join("data/streams"), &streams);
        drop(broker);
        let segments = std::fs::read_dir(streams.join("default/orders/p0000")).unwrap();
        let segments = segments.filter(|f| {
            let path = f.as_ref().unwrap().path();
            path.extension().is_some_and(|e| e == "seg")
        });
        assert!(segments.count() > 1);

        let broker = open(&crashed);
        for n in 0..70 {
            let again = broker.publish("", "orders", large(n)).await.unwrap();
            assert!(again.deduplicated, "e{n} was stored twice");
            assert_eq!(again.sequence, n as u64 + 2);
        }
    }
}

#[tokio::test]
async fn unreadable_stream_refuses_even_known_ids_then_retries_after_repair() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let crashed = dir.path().join("crashed");
    let original = Broker::open(&live).unwrap();
    stream(&original);
    let mut other = StreamConfig::new("default", "other");
    other.schemaless = true;
    original.create_stream(other).unwrap();
    original
        .publish("", "orders", event("known"))
        .await
        .unwrap();
    original.flush().await.unwrap();
    copy(&live, &crashed);
    let partition = crashed.join("streams/default/orders/p0000");
    let saved = dir.path().join("saved");
    std::fs::rename(&partition, &saved).unwrap();
    std::fs::write(&partition, b"unavailable").unwrap();
    let broker = Broker::open(&crashed).unwrap();
    assert!(broker.publish("", "orders", event("known")).await.is_err());
    assert!(broker.publish("", "other", event("ok")).await.is_ok());
    std::fs::remove_file(&partition).unwrap();
    std::fs::rename(saved, partition).unwrap();
    assert!(
        broker
            .publish("", "orders", event("known"))
            .await
            .unwrap()
            .deduplicated
    );
}

/// A log from an earlier version has no settled position. Its events may all have expired.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_whose_events_expired_accepts_new_ones_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut config = StreamConfig::new("default", "orders");
    config.retention_max_age_ms = 1;
    broker.create_stream(config).unwrap();
    // Not settled yet, as if the process had stopped here.
    broker.publish("", "orders", event("old")).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    broker.maintain_streams().await.unwrap();
    let crashed = dir.path().join("crashed");
    std::fs::create_dir(&crashed).unwrap();
    std::fs::copy(dir.path().join("meta.redb"), crashed.join("meta.redb")).unwrap();
    copy(&dir.path().join("streams"), &crashed.join("streams"));

    let broker = Broker::open(&crashed).unwrap();
    let left = broker.read_events("", "orders", 1, 9).await.unwrap();
    assert_eq!(left.len(), 0);
    let sent = broker.publish("", "orders", event("new")).await.unwrap();
    assert_eq!(sent.sequence, 2);
    let again = broker.publish("", "orders", event("old")).await.unwrap();
    assert!(again.deduplicated, "the receipt went with the event");
}

/// Compaction removes events that the log could otherwise rebuild receipts from.
#[tokio::test(flavor = "multi_thread")]
async fn a_compacted_event_is_still_deduplicated_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let (live, crashed) = (dir.path().join("live"), dir.path().join("crashed"));
    let broker = Broker::open(&live).unwrap();
    stream(&broker);
    let keyed = |id| CloudEventEnvelope {
        partition_key: "k".into(),
        ..event(id)
    };
    for id in ["first", "second"] {
        broker.publish("", "orders", keyed(id)).await.unwrap();
    }
    let stats = broker.compact_stream("", "orders").await.unwrap();
    assert_eq!(stats.records_removed, 1);
    copy(&live, &crashed);

    let broker = Broker::open(&crashed).unwrap();
    for id in ["first", "second"] {
        let again = broker.publish("", "orders", keyed(id)).await.unwrap();
        assert!(again.deduplicated, "{id} was stored twice");
    }
}

/// A partition that cannot be synced makes every flush fail. The other streams must still expire.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn retention_goes_on_when_receipts_cannot_be_stored() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    for name in ["broken", "orders"] {
        let mut config = StreamConfig::new("default", name);
        config.partitions = 1;
        config.retention_max_age_ms = 1;
        broker.create_stream(config).unwrap();
    }
    broker.publish("", "broken", event("a")).await.unwrap();
    // Files can be created in a directory without read access, but it cannot be opened to sync it.
    let stream = dir.path().join("streams/default/broken");
    let partition = std::fs::read_dir(stream).unwrap().next().unwrap();
    let partition = partition.unwrap().path();
    let access = |mode| std::fs::set_permissions(&partition, PermissionsExt::from_mode(mode));
    access(0o300).unwrap();
    if std::fs::File::open(&partition).is_ok() {
        return; // root ignores permissions
    }
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(broker.maintain_streams().await.is_err());
    access(0o700).unwrap();
    assert!(broker.flush().await.is_err());

    broker.publish("", "orders", event("old")).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(broker.maintain_streams().await.is_err());
    let left = broker.read_events("", "orders", 1, 9).await.unwrap();
    assert_eq!(left.len(), 0);
}

/// Drops `call` after its first step, as a server does with the request of a client that left.
/// Returns `false` if the call was already done.
async fn cancel(call: impl Future) -> bool {
    let mut call = Box::pin(call);
    let done = std::future::poll_fn(|cx| std::task::Poll::Ready(call.as_mut().poll(cx))).await;
    done.is_pending()
}

/// Compaction removes an event soon after its flush was cancelled.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_flush_loses_no_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let mut cancelled = 0;
    for round in 0..10 {
        let live = dir.path().join(format!("live-{round}"));
        let crashed = dir.path().join(format!("crashed-{round}"));
        let broker = Broker::open(&live).unwrap();
        stream(&broker);
        let keyed = |id| CloudEventEnvelope {
            partition_key: "k".into(),
            ..event(id)
        };
        for id in ["first", "second"] {
            broker.publish("", "orders", keyed(id)).await.unwrap();
        }
        // The disk works in another thread, so a flush can be over at its first poll.
        cancelled += u32::from(cancel(broker.flush()).await);
        let stats = broker.compact_stream("", "orders").await.unwrap();
        assert_eq!(stats.records_removed, 1);
        copy(&live, &crashed);
        broker.close(Duration::from_secs(10)).await.unwrap();

        for after in [crashed, live] {
            let broker = Broker::open(&after).unwrap();
            let again = broker.publish("", "orders", keyed("first")).await.unwrap();
            assert!(again.deduplicated, "stored twice in {}", after.display());
        }
    }
    assert!(cancelled > 0, "nothing was cancelled");
}

/// A client that gives up and tries again must not store its event twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_publication_is_recognized_when_repeated() {
    let dir = tempfile::tempdir().unwrap();
    for (name, lanes) in [("lanes", true), ("no-lanes", false)] {
        let broker = Broker::open(dir.path().join(name)).unwrap();
        if lanes {
            broker.segment_writers(2).unwrap();
        }
        let mut config = StreamConfig::new("default", "orders");
        config.partitions = 1;
        config.schemaless = true;
        config.fsync_policy = chaski_log::FsyncPolicy::Always;
        broker.create_stream(config).unwrap();
        broker.publish("", "orders", event("e0")).await.unwrap();
        let mut cancelled = 0;
        for n in 0..20 {
            let id = format!("one-{n}");
            cancelled += u32::from(cancel(broker.publish("", "orders", event(&id))).await);
            broker.publish("", "orders", event(&id)).await.unwrap();

            let batch = || (0..3).map(|e| event(&format!("batch-{n}-{e}"))).collect();
            cancelled += u32::from(cancel(broker.publish_batch("", "orders", batch())).await);
            let again = broker.publish_batch("", "orders", batch()).await;
            assert!(again.error.is_none() && again.confirmed.len() == 3);
        }
        let stored = broker.read_events("", "orders", 1, 200).await.unwrap();
        assert_eq!(stored.len(), 81, "{name}");
        assert!(cancelled > 0 || !lanes, "nothing was cancelled");
        println!("{name}: {cancelled} cancelled");
    }
}

/// Clients that leave must not get around the limit. Background work needs this thread, so
/// nothing completes between the two attempts.
#[tokio::test]
async fn a_cancelled_publication_keeps_its_place_until_it_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    broker.segment_writers(1).unwrap();
    broker.limit_ingress(1).unwrap();
    let mut config = StreamConfig::new("default", "orders");
    config.schemaless = true;
    config.fsync_policy = chaski_log::FsyncPolicy::Always;
    broker.create_stream(config).unwrap();
    broker.publish("", "orders", event("e0")).await.unwrap();

    let mut expected = 1;
    for batch in [false, true] {
        // The log writer is another thread, so a publication can be over at its first poll.
        let mut cancelled = false;
        for attempt in 0..100 {
            // Renews the cooperative budget of tokio. Without it, a long series of attempts is
            // interrupted before the publication begins, and that one keeps no place.
            tokio::task::yield_now().await;
            let slot = broker.admit_publish().await.unwrap();
            let new = |n| event(&format!("{batch}-{attempt}-{n}"));
            cancelled = if batch {
                expected += 2;
                let events = vec![new(0), new(1)];
                cancel(broker.publish_batch_admitted(slot, "", "orders", events)).await
            } else {
                expected += 1;
                cancel(broker.publish_admitted(slot, "", "orders", new(0))).await
            };
            if cancelled {
                break;
            }
        }
        assert!(cancelled, "nothing was cancelled");
        assert!(broker.admit_publish().await.is_err());
        tokio::time::timeout(Duration::from_secs(10), async {
            while broker.admit_publish().await.is_err() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
    let stored = broker.read_events("", "orders", 1, 500).await.unwrap();
    assert_eq!(stored.len(), expected);
}

/// A background round may be storing receipts when the flush starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_leaves_every_receipt_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let broker = Broker::open(&live).unwrap();
    stream(&broker);
    let id = StreamConfig::new("default", "orders").id();
    for round in 0..20 {
        let ids: Vec<_> = (0..50).map(|n| format!("{round}-{n}")).collect();
        for id in &ids {
            broker.publish("", "orders", event(id)).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_micros(500 * round)).await;
        broker.flush().await.unwrap();

        let stopped = dir.path().join(format!("stopped-{round}"));
        copy(&live, &stopped);
        let meta = MetaStore::open(&stopped.join("meta.redb")).unwrap();
        for message in &ids {
            let receipt = meta.get_idempotency(&id, message).unwrap();
            assert!(receipt.is_some(), "{message} has no receipt");
        }
    }
}
