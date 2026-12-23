//! Forks share history with their source and nothing else.
#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use chaski_core::{Broker, BrokerError, ForkRequest, Promotion};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;

fn event(id: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.into(),
        source: "test".into(),
        event_type: format!("type.{id}"),
        payload: id.as_bytes().to_vec().into(),
        ..CloudEventEnvelope::default()
    }
}

async fn publish(broker: &Broker, stream: &str, id: &str) -> (u64, bool) {
    let sent = broker.publish("", stream, event(id)).await.unwrap();
    (sent.sequence, sent.deduplicated)
}

async fn ids(broker: &Broker, stream: &str) -> Vec<String> {
    let events = broker.read_events("", stream, 1, 500).await.unwrap();
    events.into_iter().map(|d| d.event.unwrap().id).collect()
}

async fn fork(broker: &Broker, source: &str, name: &str, at: Option<u64>) {
    let request = ForkRequest {
        name: name.into(),
        at_sequence: at,
        ttl_seconds: 0,
    };
    broker.fork_stream("", source, request).await.unwrap();
}

async fn promote(broker: &Broker, name: &str) -> Result<Promotion, BrokerError> {
    let changes = broker.fork_changes("", name).await?;
    broker.promote_fork("", name, changes).await
}

/// Opens the same data again. A background task can hold the dropped broker for a moment.
async fn reopen(dir: &std::path::Path) -> Arc<Broker> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match Broker::open(dir) {
            Err(error)
                if error.to_string().contains("already open")
                    && std::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            opened => return opened.unwrap(),
        }
    }
}

async fn with_source(dir: &std::path::Path) -> Arc<Broker> {
    let broker = Broker::open(dir).unwrap();
    broker
        .create_stream(StreamConfig::new("default", "main"))
        .unwrap();
    for id in ["a", "b", "c"] {
        publish(&broker, "main", id).await;
    }
    broker
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_is_isolated_and_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let broker = with_source(dir.path()).await;
    fork(&broker, "main", "try", Some(2)).await;
    // "b" is inherited. "c" came after the cut, so the fork may decide it differently.
    assert_eq!(publish(&broker, "try", "b").await, (2, true));
    let mut other = event("c");
    other.payload = b"another decision".to_vec().into();
    let sent = broker.publish("", "try", other).await.unwrap();
    assert!(!sent.deduplicated);
    fork(&broker, "try", "nested", None).await;
    assert_eq!(publish(&broker, "nested", "a").await, (1, true));
    publish(&broker, "nested", "d").await;
    publish(&broker, "main", "e").await;
    broker
        .close(std::time::Duration::from_secs(30))
        .await
        .unwrap();

    let broker = reopen(dir.path()).await;
    assert_eq!(ids(&broker, "main").await, ["a", "b", "c", "e"]);
    assert_eq!(ids(&broker, "try").await, ["a", "b", "c"]);
    assert_eq!(ids(&broker, "nested").await, ["a", "b", "c", "d"]);
    assert_eq!(publish(&broker, "nested", "a").await, (1, true));
    assert_eq!(publish(&broker, "nested", "d").await, (4, true));
    // Deleting the source leaves its forks readable.
    broker.delete_stream("", "main").await.unwrap();
    assert_eq!(ids(&broker, "nested").await, ["a", "b", "c", "d"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_promotion_is_repeatable_and_refuses_a_changed_source() {
    let dir = tempfile::tempdir().unwrap();
    let broker = with_source(dir.path()).await;
    fork(&broker, "main", "good", None).await;
    fork(&broker, "main", "late", None).await;
    publish(&broker, "good", "x").await;
    publish(&broker, "late", "z").await;
    let result = |promoted, already_present| Promotion {
        promoted,
        already_present,
    };
    assert_eq!(promote(&broker, "good").await.unwrap(), result(1, 0));
    publish(&broker, "good", "y").await;
    assert_eq!(promote(&broker, "good").await.unwrap(), result(1, 1));
    assert_eq!(promote(&broker, "good").await.unwrap(), result(0, 2));
    assert_eq!(ids(&broker, "main").await, ["a", "b", "c", "x", "y"]);
    assert_eq!(publish(&broker, "main", "x").await, (4, true));

    let refused = promote(&broker, "late").await.unwrap_err();
    assert!(matches!(refused, BrokerError::ForkConflict { .. }));
    assert_eq!(ids(&broker, "main").await.len(), 5);
}

/// Writers race with a promotion: it is applied as a whole and in one piece, or not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_publications_never_split_a_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let broker = with_source(dir.path()).await;
    for round in 0..20 {
        let name = format!("fork-{round}");
        fork(&broker, "main", &name, None).await;
        let mine: Vec<_> = (0..5).map(|n| format!("p{round}-{n}")).collect();
        for id in &mine {
            publish(&broker, &name, id).await;
        }
        let writer = Arc::clone(&broker);
        let other = format!("w{round}");
        let writing = tokio::spawn(async move { publish(&writer, "main", &other).await });
        let outcome = promote(&broker, &name).await;
        writing.await.unwrap();
        let events = ids(&broker, "main").await;
        let position = events.iter().position(|id| *id == mine[0]);
        match outcome {
            Ok(_) => assert_eq!(events[position.unwrap()..][..5], mine),
            Err(BrokerError::ForkConflict { .. }) => assert_eq!(position, None),
            Err(other) => panic!("{other}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_forks_leave_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let broker = with_source(dir.path()).await;
    for (source, name, at) in [
        ("main", "main", None),
        ("main", "../x", None),
        ("main", "_sys.x", None),
        ("main", "x", Some(0)),
        ("main", "x", Some(4)),
        ("absent", "x", None),
    ] {
        let request = ForkRequest {
            name: name.into(),
            at_sequence: at,
            ttl_seconds: 0,
        };
        let refused = broker.fork_stream("", source, request).await;
        assert!(refused.is_err(), "{source} {name} {at:?}");
    }
    assert_eq!(broker.list_streams("").await.unwrap().len(), 1);
    assert!(promote(&broker, "main").await.is_err());
    let left = std::fs::read_dir(dir.path().join("pending-forks"));
    assert_eq!(left.map_or(0, Iterator::count), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_with_a_lifetime_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let broker = with_source(dir.path()).await;
    for (name, ttl_seconds) in [("short", 1), ("long", 3600), ("kept", 0)] {
        let request = ForkRequest {
            name: name.into(),
            at_sequence: None,
            ttl_seconds,
        };
        broker.fork_stream("", "main", request).await.unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    broker.maintain_streams().await.unwrap();
    assert!(broker.get_stream("", "short").await.is_err());
    for name in ["main", "long", "kept"] {
        assert_eq!(ids(&broker, name).await.len(), 3);
    }
}

/// The process stopped between creating the stream and moving its files.
#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_fork_is_completed() {
    let dir = tempfile::tempdir().unwrap();
    let broker = with_source(dir.path()).await;
    fork(&broker, "main", "try", None).await;
    let id = broker.stream_metadata("", "try").unwrap().stream_id;
    broker
        .close(std::time::Duration::from_secs(30))
        .await
        .unwrap();
    let pending = dir.path().join("pending-forks");
    let placed = dir.path().join("streams/default/try");
    std::fs::rename(&placed, pending.join(&id)).unwrap();
    std::fs::create_dir(pending.join("never-registered")).unwrap();

    let broker = reopen(dir.path()).await;
    assert_eq!(ids(&broker, "try").await, ["a", "b", "c"]);
    assert_eq!(std::fs::read_dir(pending).unwrap().count(), 0);
}
