//! A closed broker can be opened again in the same process.
#![allow(clippy::unwrap_used)]
use std::sync::Arc;
use std::time::Duration;

use chaski_core::Broker;
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;

const WAIT: Duration = Duration::from_secs(30);

fn event(id: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.into(),
        source: "test".into(),
        event_type: "test".into(),
        payload: id.as_bytes().to_vec().into(),
        ..CloudEventEnvelope::default()
    }
}

fn stream(broker: &Broker) {
    let mut config = StreamConfig::new("default", "jobs");
    config.partitions = 1;
    config.schemaless = true;
    broker.create_stream(config).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_broker_can_be_opened_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut broker = Broker::open(dir.path()).unwrap();
    stream(&broker);
    for n in 0..100_u64 {
        let id = format!("e{n}");
        assert!(
            !broker
                .publish("", "jobs", event(&id))
                .await
                .unwrap()
                .deduplicated
        );
        // Close at different moments of the background tasks.
        tokio::time::sleep(Duration::from_micros(n * 997 % 60_000)).await;
        broker.close(WAIT).await.unwrap();
        broker = Broker::open(dir.path()).unwrap();
        assert!(
            broker
                .publish("", "jobs", event(&id))
                .await
                .unwrap()
                .deduplicated
        );
    }
    assert_eq!(
        broker.read_events("", "jobs", 1, 200).await.unwrap().len(),
        100
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_in_use_is_not_closed() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    stream(&broker);
    let refused = Arc::clone(&broker).close(Duration::from_millis(100)).await;
    assert!(refused.unwrap_err().to_string().contains("still in use"));
    broker.publish("", "jobs", event("later")).await.unwrap();
    broker.close(WAIT).await.unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    assert_eq!(
        broker.read_events("", "jobs", 1, 10).await.unwrap().len(),
        1
    );
}
