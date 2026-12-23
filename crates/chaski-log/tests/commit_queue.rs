//! Concurrent dispatch must produce one lease and one successful ACK.
#![allow(clippy::unwrap_used)]
use chaski_log::{InFlightRecord, MetaStore, StreamId, meta::batch::CommitQueue};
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
