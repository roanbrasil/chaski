//! The limit for chains of events that cause each other: what counts, and that it holds.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chaski_core::{
    Broker, BrokerError, CHAIN_LENGTH_HEADER, CreatePipeRequest, EventPipeEngine, PublishOutcome,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::json;
use tempfile::tempdir;

fn open(dir: &Path, limit: u32) -> Arc<Broker> {
    let broker = Broker::open(dir).unwrap();
    if limit > 0 {
        broker.limit_chains(limit).unwrap();
    }
    for name in ["asks", "answers"] {
        let mut cfg = StreamConfig::new("default", name);
        cfg.schemaless = true;
        cfg.partitions = 3;
        let _ = broker.create_stream(cfg);
    }
    broker
}

fn event(id: &str, cause: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        event_type: "talk".to_owned(),
        causation_id: cause.to_owned(),
        payload: id.to_owned().into(),
        ..Default::default()
    }
}

/// The agents take turns. Each answers the last event in its own stream.
async fn answer(broker: &Broker, i: u32) -> Result<PublishOutcome, BrokerError> {
    let stream = ["asks", "answers"][i as usize % 2];
    let cause = i.checked_sub(1).map(|i| format!("e{i}"));
    let event = event(&format!("e{i}"), &cause.unwrap_or_default());
    broker.publish("default", stream, event).await
}

async fn stored(broker: &Broker, stream: &str) -> Vec<CloudEventEnvelope> {
    let all = broker.read_all_events("default", stream, 1000).await;
    let events = all.map(|all| all.events).unwrap_or_default();
    events.into_iter().filter_map(|d| d.event).collect()
}

fn length(event: &CloudEventEnvelope) -> Option<&str> {
    event.headers.get(CHAIN_LENGTH_HEADER).map(String::as_str)
}

#[tokio::test]
async fn two_agents_that_answer_each_other_are_stopped_also_after_a_restart() {
    let dir = tempdir().unwrap();
    {
        let broker = open(dir.path(), 5);
        for i in 0..4 {
            answer(&broker, i).await.unwrap();
        }
        broker.flush().await.unwrap();
    }
    let broker = open(dir.path(), 5);
    for i in 4..6 {
        answer(&broker, i).await.unwrap();
    }
    for _ in 0..2 {
        let refused = answer(&broker, 6).await.unwrap_err();
        assert!(
            matches!(&refused, BrokerError::ChainTooLong { causation_id, limit: 5, .. } if causation_id == "e5"),
            "{refused}"
        );
    }
    assert_eq!(broker.chain_metrics(), Some((5, 2)));
    assert_eq!(stored(&broker, "asks").await.len(), 3);
    // Sending an event that was accepted once more is no new link.
    assert!(answer(&broker, 5).await.unwrap().deduplicated);
    // Others go on.
    let other = event("other", "");
    broker.publish("default", "asks", other).await.unwrap();
}

#[tokio::test]
async fn a_publisher_cannot_choose_the_length() {
    let dir = tempdir().unwrap();
    let broker = open(dir.path(), 2);
    for i in 0..3 {
        answer(&broker, i).await.unwrap();
    }
    let mut reset = event("reset", "e2");
    let header = CHAIN_LENGTH_HEADER.to_owned();
    reset.headers.insert(header.clone(), "0".to_owned());
    let refused = broker.publish("default", "asks", reset).await;
    assert!(matches!(refused, Err(BrokerError::ChainTooLong { .. })));

    // Nobody can end the chain of others with a length of their own.
    let mut forged = event("forged", "");
    forged.headers.insert(header, "900".to_owned());
    broker.publish("default", "asks", forged).await.unwrap();
    let next = event("next", "forged");
    broker.publish("default", "asks", next).await.unwrap();
    // A cause that is not known begins a chain.
    let lost = event("lost", "nobody-knows-it");
    broker.publish("default", "asks", lost).await.unwrap();
    let asks = stored(&broker, "asks").await;
    let of = |id: &str| length(asks.iter().find(|e| e.id == id).unwrap());
    assert_eq!(of("forged"), None);
    assert_eq!((of("next"), of("lost")), (Some("1"), Some("1")));
}

#[tokio::test]
async fn events_of_one_batch_can_cause_each_other() {
    let dir = tempdir().unwrap();
    let broker = open(dir.path(), 3);
    let batch: Vec<_> = (0..6)
        .map(|i: u32| {
            let cause = i.checked_sub(1).map(|i| format!("e{i}"));
            event(&format!("e{i}"), &cause.unwrap_or_default())
        })
        .collect();
    let done = broker.publish_batch("default", "asks", batch).await;
    assert_eq!(done.confirmed.len(), 4);
    assert!(matches!(done.error, Some(BrokerError::ChainTooLong { .. })));
    assert_eq!(stored(&broker, "asks").await.len(), 4);
}

/// Two pipes that feed each other. The event at the end is kept for a person to look at.
#[tokio::test]
async fn pipes_put_the_end_of_a_chain_into_the_dead_letters() {
    let dir = tempdir().unwrap();
    let broker = open(dir.path(), 4);
    let pipes = EventPipeEngine::new(Arc::clone(&broker));
    pipes.start();
    for (from, to) in [("asks", "answers"), ("answers", "asks")] {
        let pipe: CreatePipeRequest = serde_json::from_value(json!({
            "source_stream": from, "target_stream": to, "max_hops": 1000
        }))
        .unwrap();
        pipes.create(pipe).await.unwrap();
    }
    broker
        .publish("default", "asks", event("e0", ""))
        .await
        .unwrap();
    for _ in 0..500 {
        if !stored(&broker, "asks.dlq").await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let dead = stored(&broker, "asks.dlq").await;
    assert_eq!(dead.len(), 1);
    let reason = &dead[0].headers["x-chaski-dlq-reason"];
    assert!(reason.contains("more than 4 events led to it"), "{reason}");
    assert_eq!(stored(&broker, "asks").await.len(), 3);
    assert_eq!(stored(&broker, "answers").await.len(), 2);
}

#[tokio::test]
async fn without_a_limit_nothing_changes() {
    let dir = tempdir().unwrap();
    let broker = open(dir.path(), 0);
    for i in 0..40 {
        answer(&broker, i).await.unwrap();
    }
    let answers = stored(&broker, "answers").await;
    assert_eq!(answers.len(), 20);
    assert!(answers.iter().all(|e| length(e).is_none()));
    assert_eq!(broker.chain_metrics(), None);
    assert!(broker.limit_chains(0).is_err());
}
