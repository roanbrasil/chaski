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
