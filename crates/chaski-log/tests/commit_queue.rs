//! Concurrent dispatch must produce one lease and one successful ACK.
#![allow(clippy::unwrap_used)]
use chaski_log::{
    IdempotencyRecord, InFlightRecord, MetaStore, StreamId, meta::batch::CommitQueue,
};
use std::sync::Arc;

#[tokio::test]
async fn concurrent_dispatch_and_ack_preserve_one_cursor_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.redb");
    let stream = StreamId::new("default", "queue");
    let db = Arc::new(MetaStore::open(&path).unwrap());
    db.set_cursor(&stream, "workers", 0, 0).unwrap();
    let queue = CommitQueue::start(&db).unwrap();
    let a = InFlightRecord {
        delivery_id: "a".into(),
        partition: 0,
        sequence: 1,
        consumer_id: "worker".into(),
        attempt: 1,
        visible_at_ns: 1000,
    };
    let b = InFlightRecord {
        delivery_id: "b".into(),
        ..a.clone()
    };
    let (left, right) = tokio::join!(
        queue.dispatch(&stream, "workers", 0, &a),
        queue.dispatch(&stream, "workers", 0, &b)
    );
    assert_ne!(left.unwrap(), right.unwrap());
    let leases = db.list_in_flight(&stream, "workers").unwrap();
    assert_eq!(leases.len(), 1);
    let key = &leases[0].delivery_id;
    let (left, right) = tokio::join!(
        queue.ack(&stream, "workers", key),
        queue.ack(&stream, "workers", key)
    );
    assert_ne!(left.unwrap(), right.unwrap());
    drop(queue);
    drop(db);
    let db = MetaStore::open(&path).unwrap();
    assert_eq!(db.get_cursor(&stream, "workers", 0).unwrap(), Some(1));
    assert_eq!(db.list_in_flight(&stream, "workers").unwrap().len(), 0);
}

#[test]
fn a_group_reads_only_its_own_leases_and_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let db = MetaStore::open(&dir.path().join("meta.redb")).unwrap();
    let stream = StreamId::new("default", "queue");
    let lease = |id: &str| InFlightRecord {
        delivery_id: id.into(),
        partition: 0,
        sequence: 1,
        consumer_id: "worker".into(),
        attempt: 1,
        visible_at_ns: 1000,
    };
    let groups = ["a", "a-b", "a/b", "ab", "b"];
    let streams = ["queu", "queue", "queue-2", "queue2"];
    for (n, name) in streams.iter().enumerate() {
        let stream = StreamId::new("default", *name);
        for (g, group) in groups.iter().enumerate() {
            db.put_in_flight(&stream, group, &lease(&format!("{name}-{g}")))
                .unwrap();
            db.set_cursor(&stream, group, 0, (n * 10 + g) as u64)
                .unwrap();
        }
    }
    for (g, group) in groups.iter().enumerate() {
        assert_eq!(
            db.list_in_flight(&stream, group).unwrap(),
            [lease(&format!("queue-{g}"))]
        );
    }
    let cursors = db.list_consumer_group_cursors(&stream).unwrap();
    let cursors: Vec<_> = cursors.iter().map(|(g, c)| (g.as_str(), c[&0])).collect();
    assert_eq!(
        cursors,
        [("a", 10), ("a-b", 11), ("a/b", 12), ("ab", 13), ("b", 14)]
    );
}

#[tokio::test]
async fn ack_receipt_is_atomic_scoped_and_survives_reopen() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("meta.redb");
    let db = Arc::new(MetaStore::open(&path).unwrap());
    db.prepare_ack_index().unwrap();
    let stream = StreamId::new("default", "orders");
    let lease = InFlightRecord {
        delivery_id: "original".into(),
        partition: 0,
        sequence: 42,
        consumer_id: "reader".into(),
        attempt: 2,
        visible_at_ns: 1000,
    };
    db.put_in_flight(&stream, "g", &lease).unwrap();
    let queue = CommitQueue::start(&db).unwrap();
    // A missing stream forces receipt creation to fail after lease removal.
    assert!(
        queue
            .ack_with_receipt(&stream, "g", "original", 1)
            .await
            .is_err()
    );
    assert_eq!(
        db.list_in_flight(&stream, "g").unwrap(),
        vec![lease.clone()]
    );
    let id = db
        .create_stream(chaski_log::StreamConfig::new("default", "orders"), 1)
        .unwrap()
        .stream_id;
    let (a, b) = tokio::join!(
        queue.ack_with_receipt(&stream, "g", "original", 2),
        queue.ack_with_receipt(&stream, "g", "original", 3)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    let first = db.ack_receipt(&id, "g", 0, 42).unwrap().unwrap();
    assert_eq!(first["delivery_id"], "original");
    assert_eq!(first["attempt"], 2);
    assert!(db.ack_receipt(&id, "other", 0, 42).unwrap().is_none());
    assert!(
        db.ack_receipt("new-incarnation", "g", 0, 42)
            .unwrap()
            .is_none()
    );
    let replay = InFlightRecord {
        delivery_id: "replay".into(),
        ..lease
    };
    db.put_in_flight(&stream, "g", &replay).unwrap();
    assert!(db.ack_with_receipt(&stream, "g", "replay", 4).unwrap());
    drop(queue);
    drop(db);
    let db = MetaStore::open(&path).unwrap();
    assert_eq!(db.ack_receipt(&id, "g", 0, 42).unwrap(), Some(first));
    db.expire_ack_page(2, None).unwrap();
    assert!(db.ack_receipt(&id, "g", 0, 42).unwrap().is_some());
    db.expire_ack_page(5, None).unwrap();
    assert!(db.ack_receipt(&id, "g", 0, 42).unwrap().is_none());
    assert_eq!(db.list_in_flight(&stream, "g").unwrap(), vec![]);
}

#[tokio::test]
async fn recreated_stream_cannot_inherit_pending_receipts() {
    use chaski_log::{IdempotencyRecord, StreamConfig, meta::settle::partition_key};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(MetaStore::open(&dir.path().join("meta.redb")).unwrap());
    let queue = CommitQueue::start(&db).unwrap();
    let config = StreamConfig::new("default", "reuse");
    let stream = config.id();
    let key = partition_key(&stream, 0);
    let publish = |seq| {
        let queue = &queue;
        let stream = &stream;
        async move {
            queue
                .publish(
                    stream,
                    "item",
                    &IdempotencyRecord {
                        partition: 0,
                        sequence: seq,
                        timestamp_ns: 1,
                        payload_sha256: String::new(),
                    },
                    false,
                )
                .await
                .unwrap();
        }
    };
    db.create_stream(config.clone(), 1).unwrap();
    publish(2).await;
    queue.settle(queue.take_unsettled()).await.unwrap();
    assert_eq!(db.settled(&key).unwrap(), Some(0));
    db.delete_stream(&stream).unwrap();
    db.create_stream(config.clone(), 2).unwrap();
    publish(1).await;
    queue.settle(queue.take_unsettled()).await.unwrap();
    assert_eq!(db.settled(&key).unwrap(), Some(1));

    publish(2).await;
    let old = queue.take_unsettled();
    db.delete_stream(&stream).unwrap();
    db.create_stream(config, 3).unwrap();
    publish(2).await;
    let stale = IdempotencyRecord {
        partition: 0,
        sequence: 2,
        timestamp_ns: 2,
        payload_sha256: String::new(),
    };
    assert!(
        queue
            .publish_for(&stream, "stale", &stale, Some(&old[0].stream_id))
            .await
            .is_err()
    );
    assert!(db.get_idempotency(&stream, "stale").unwrap().is_none());
    queue.settle(old).await.unwrap();
    assert_eq!(db.unsettled_partitions().unwrap(), vec![key]);

    // Deleting the stream after its event was read does not fail the publication.
    let current = db.get_stream(&stream).unwrap().unwrap().stream_id;
    db.delete_stream(&stream).unwrap();
    queue
        .publish_for(&stream, "late", &stale, Some(&current))
        .await
        .unwrap();
    assert!(db.get_idempotency(&stream, "late").unwrap().is_none());
}

#[tokio::test]
async fn held_receipts_are_visible_until_stored_and_end_with_their_stream() {
    use chaski_log::{IdempotencyRecord, StreamConfig, meta::settle::partition_key};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(MetaStore::open(&dir.path().join("meta.redb")).unwrap());
    let queue = CommitQueue::start(&db).unwrap();
    let config = StreamConfig::new("default", "held");
    let stream = config.id();
    let key = partition_key(&stream, 0);
    let first = db.create_stream(config.clone(), 1).unwrap().stream_id;
    let receipt = |sequence| IdempotencyRecord {
        partition: 0,
        sequence,
        timestamp_ns: 1,
        payload_sha256: "00".repeat(32),
    };
    let get = |id: &str| db.get_idempotency(&stream, id).unwrap();

    let epoch = db.stream_epoch();
    assert!(db.hold_receipts(&stream, &first, &[("a".into(), receipt(1))], epoch));
    assert!(db.hold_receipts(&stream, &first, &[("b".into(), receipt(2))], epoch));
    assert_eq!(get("a").unwrap().sequence, 1);
    // A failed sync gives them back.
    let held = db.take_held();
    assert_eq!(held.len(), 2);
    db.keep_held(held);
    assert_eq!(db.settled(&key).unwrap(), Some(0));
    queue.store(db.take_held()).await.unwrap();
    assert_eq!(db.settled(&key).unwrap(), Some(2));
    assert_eq!(get("b").unwrap().sequence, 2);
    assert_eq!(db.take_held().len(), 0);
    assert_eq!(db.unsettled_partitions().unwrap(), Vec::<String>::new());

    // Receipts of a deleted stream never reach the one that takes its name.
    assert!(db.hold_receipts(&stream, &first, &[("c".into(), receipt(3))], epoch));
    let late = db.take_held();
    db.delete_stream(&stream).unwrap();
    assert!(!db.hold_receipts(&stream, &first, &[("d".into(), receipt(4))], epoch));
    db.create_stream(config, 2).unwrap();
    queue.store(late).await.unwrap();
    for id in ["a", "b", "c", "d"] {
        assert!(get(id).is_none(), "{id}");
    }
    assert_eq!(db.settled(&key).unwrap(), Some(0));
}

/// What a crash at this moment would leave of the store.
fn after_a_crash(path: &std::path::Path) -> MetaStore {
    let copy = path.with_extension("crashed");
    std::fs::copy(path, &copy).unwrap();
    MetaStore::open(&copy).unwrap()
}

#[test]
fn journaled_group_changes_reach_the_disk_with_the_next_durable_commit() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("meta.redb");
    let db = MetaStore::open(&path).unwrap();
    let stream = StreamId::new("default", "orders");
    db.set_cursor(&stream, "g", 0, 1).unwrap();
    db.journal_groups();
    let lease = InFlightRecord {
        delivery_id: "a".into(),
        partition: 0,
        sequence: 2,
        consumer_id: "reader".into(),
        attempt: 1,
        visible_at_ns: 1000,
    };
    assert!(
        db.dispatch(&stream, "g", 0, Some(1), 2, Some(&lease))
            .unwrap()
    );
    assert_eq!(db.get_cursor(&stream, "g", 0).unwrap(), Some(2));

    // The journal replays this one: the marker behind it is not on the disk either.
    let crashed = after_a_crash(&path);
    assert_eq!(crashed.get_cursor(&stream, "g", 0).unwrap(), Some(1));
    assert_eq!(crashed.list_in_flight(&stream, "g").unwrap(), vec![]);
    drop(crashed);

    let marker = IdempotencyRecord {
        partition: 0,
        sequence: 7,
        timestamp_ns: 0,
        payload_sha256: String::new(),
    };
    db.put_idempotency(&stream, "marker", &marker).unwrap();
    let crashed = after_a_crash(&path);
    assert_eq!(crashed.get_cursor(&stream, "g", 0).unwrap(), Some(2));
    assert_eq!(crashed.list_in_flight(&stream, "g").unwrap(), vec![lease]);
}
