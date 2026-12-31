//! Request and reply leaves no stream behind, on a standalone broker and in a quorum cluster.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use chaski_core::{Broker, BrokerError};
use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork, StreamConfig};
use chaski_proto::v1::CloudEventEnvelope;
use tempfile::tempdir;

fn event(id: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        source: "chaski://test".to_owned(),
        event_type: "test.event".to_owned(),
        payload: id.to_owned().into(),
        ..Default::default()
    }
}

/// Waits for the request `id` in the stream `calls` and returns the address for replies.
async fn address(broker: &Broker, id: &str) -> String {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let page = broker.read_events("default", "calls", 1, 500).await;
            let found = page.unwrap().into_iter().find_map(|delivery| {
                let event = delivery.event.unwrap();
                (event.id == id).then_some(event.reply_to)
            });
            if let Some(address) = found {
                return address;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the request does not arrive")
}

async fn no_stream_remains(broker: &Arc<Broker>) {
    let mut config = StreamConfig::new("default", "calls");
    config.schemaless = true;
    broker.create_stream(config).unwrap();
    let request = |id: &'static str, stream: &'static str, timeout_ms| {
        let broker = Arc::clone(broker);
        async move {
            broker
                .request("default", stream, event(id), timeout_ms)
                .await
        }
    };

    // Answers.
    for id in ["r1", "r2", "r3"] {
        let call = tokio::spawn(request(id, "calls", 30_000));
        let to = address(broker, id).await;
        assert!(to.starts_with("_reply."), "{to}");
        let done = broker.publish("default", &to, event("pong")).await.unwrap();
        assert_eq!((done.sequence, done.deduplicated), (1, false));
        assert_eq!(call.await.unwrap().unwrap().id, "pong");
        // Too late: nobody waits any more.
        let late = broker.publish("default", &to, event("late")).await;
        assert!(matches!(late, Err(BrokerError::StreamNotFound { .. })));
    }
    // A time limit, an error and a caller that goes away.
    let silent = request("silent", "calls", 50).await;
    assert!(matches!(silent, Err(BrokerError::Timeout(50))));
    let nowhere = request("nowhere", "missing", 50).await;
    assert!(matches!(nowhere, Err(BrokerError::StreamNotFound { .. })));
    let call = tokio::spawn(request("left", "calls", 30_000));
    let to = address(broker, "left").await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    let late = broker.publish("default", &to, event("late")).await;
    assert!(matches!(late, Err(BrokerError::StreamNotFound { .. })));

    // Several replies, one of them published twice, some of them together.
    let mut replies = broker
        .request_stream("default", "calls", event("many"), 30_000)
        .await
        .unwrap();
    let to = address(broker, "many").await;
    broker.publish("default", &to, event("a")).await.unwrap();
    let again = broker.publish("default", &to, event("a")).await.unwrap();
    assert_eq!((again.sequence, again.deduplicated), (1, true));
    let mut other = event("a");
    other.payload = "changed".into();
    let conflict = broker.publish("default", &to, other).await;
    assert!(matches!(
        conflict,
        Err(BrokerError::IdempotencyConflict { .. })
    ));
    let mut last = event("c");
    last.headers.insert("x-chaski-final".into(), "true".into());
    let batch = broker
        .publish_batch("default", &to, vec![event("b"), last])
        .await;
    assert!(batch.error.is_none());
    assert_eq!(batch.confirmed.len(), 2);
    let mut got = Vec::new();
    while let Some((reply, last)) = replies.recv().await {
        got.push((reply.id, last));
    }
    let expected = [("a", false), ("b", false), ("c", true)];
    assert_eq!(got, expected.map(|(id, last)| (id.to_owned(), last)));

    let streams = broker.list_streams("").await.unwrap();
    let names: Vec<_> = streams.iter().map(|s| &s.meta.config.name).collect();
    assert_eq!(names, ["calls"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_leave_no_stream_behind() {
    let dir = tempdir().unwrap();
    no_stream_remains(&Broker::open(dir.path()).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_leave_no_stream_behind_in_a_cluster() {
    let dir = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut members = Vec::new();
    for id in 1..=3 {
        let transport = Arc::new(InMemoryNodeTransport::new(id, Arc::clone(&network)));
        let root = dir.path().join(id.to_string());
        let (broker, node) = Broker::open_quorum(&root, id, vec![1, 2, 3], transport)
            .await
            .unwrap();
        network.register(Arc::clone(&node)).await;
        members.push((broker, node));
    }
    assert!(members[0].1.start_election().await);
    no_stream_remains(&members[0].0).await;
    for (broker, _) in &members[1..] {
        let streams = broker.list_streams("").await.unwrap();
        assert!(
            streams
                .iter()
                .all(|s| !s.meta.config.name.starts_with("_reply."))
        );
    }
}
