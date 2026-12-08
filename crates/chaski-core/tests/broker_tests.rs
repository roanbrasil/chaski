//! Integration tests for `chaski-core` (idempotency, partition ordering,
//! consumer groups, visibility timeout, redelivery + DLQ, delayed delivery, TTL, request-reply).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use bytes::Bytes;
use chaski_core::{Broker, SubscriptionOptions, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use tempfile::tempdir;

fn make_event(id: &str, key: &str, payload: &str) -> CloudEventEnvelope {
    CloudEventEnvelope {
        id: id.to_owned(),
        source: "chaski://test/agent".to_owned(),
        event_type: "test.event".to_owned(),
        partition_key: key.to_owned(),
        payload: Bytes::from(payload.to_owned()),
        ..Default::default()
    }
}

#[tokio::test]
async fn idempotent_publish_and_partition_ordering() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = StreamConfig::new("default", "orders");
    cfg.partitions = 4;
    broker.create_stream(cfg).unwrap();

    let first = broker
        .publish("default", "orders", make_event("msg-1", "acct-42", "first"))
        .await
        .unwrap();
    assert!(!first.deduplicated);
    assert_eq!(first.sequence, 1);

    // Duplicate message_id must return original sequence & partition.
    let dup = broker
        .publish("default", "orders", make_event("msg-1", "acct-42", "first"))
        .await
        .unwrap();
    assert!(dup.deduplicated);
    assert_eq!(dup.sequence, first.sequence);
    assert_eq!(dup.partition, first.partition);

    // Same partition key must always hash to the same partition.
    let second = broker
        .publish(
            "default",
            "orders",
            make_event("msg-2", "acct-42", "second"),
        )
        .await
        .unwrap();
    assert_eq!(second.partition, first.partition);
    assert_eq!(second.sequence, 2);
}

#[tokio::test]
async fn consumer_group_ack_nack_and_dlq() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = StreamConfig::new("default", "jobs");
    cfg.max_deliveries = 2;
    cfg.visibility_timeout_ms = 200;
    broker.create_stream(cfg).unwrap();

    broker
        .publish("default", "jobs", make_event("job-1", "k", "poison"))
        .await
        .unwrap();

    let mut rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "jobs".to_owned(),
            consumer_group: "workers".to_owned(),
            consumer_id: "w1".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 10,
            visibility_timeout_ms: 200,
            max_deliveries: 2,
        })
        .await
        .unwrap();

    // Attempt 1 -> nack with short retry delay
    let d1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.delivery_attempt, 1);
    let nack1 = broker
        .nack(
            "default",
            "jobs",
            "workers",
            &d1.delivery_id,
            "transient",
            50,
        )
        .await
        .unwrap();
    assert!(nack1.requeued);
    assert!(!nack1.dead_lettered);

    // Attempt 2 -> nack exceeds max_deliveries=2 -> dead-lettered to jobs.dlq
    let d2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2.delivery_attempt, 2);
    let nack2 = broker
        .nack("default", "jobs", "workers", &d2.delivery_id, "fatal", 50)
        .await
        .unwrap();
    assert!(!nack2.requeued);
    assert!(nack2.dead_lettered);

    // Verify dead-lettered message exists in jobs.dlq
    let mut dlq_rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "jobs.dlq".to_owned(),
            consumer_group: String::new(),
            consumer_id: "dlq-reader".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 10,
            visibility_timeout_ms: 0,
            max_deliveries: 1,
        })
        .await
        .unwrap();

    let dlq_msg = tokio::time::timeout(Duration::from_secs(2), dlq_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let dlq_env = dlq_msg.event.unwrap();
    assert_eq!(dlq_env.payload, Bytes::from_static(b"poison"));
    assert_eq!(
        dlq_env
            .headers
            .get("x-chaski-dlq-reason")
            .map(String::as_str),
        Some("fatal")
    );
}

#[tokio::test]
async fn delayed_delivery_and_request_reply() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    broker
        .create_stream(StreamConfig::new("default", "rpc"))
        .unwrap();

    // Delayed event 120ms in the future
    let mut delayed = make_event("delayed-1", "", "later");
    delayed.deliver_at_ns = now_ns() + 120_000_000;
    let out = broker.publish("default", "rpc", delayed).await.unwrap();
    assert_eq!(out.sequence, 0);

    let mut rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "rpc".to_owned(),
            consumer_group: String::new(),
            consumer_id: "sub".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 10,
            visibility_timeout_ms: 0,
            max_deliveries: 1,
        })
        .await
        .unwrap();

    let promoted = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        promoted.event.unwrap().payload,
        Bytes::from_static(b"later")
    );

    // Spawn echo responder for request-reply
    let responder_broker = broker.clone();
    tokio::spawn(async move {
        while let Some(del) = rx.recv().await {
            if let Some(req) = del.event
                && !req.reply_to.is_empty()
            {
                let mut reply = make_event("", "", "pong");
                reply.correlation_id = req.correlation_id;
                let _ = responder_broker
                    .publish("default", &req.reply_to, reply)
                    .await;
            }
        }
    });

    let reply = broker
        .request("default", "rpc", make_event("", "", "ping"), 2_000)
        .await
        .unwrap();
    assert_eq!(reply.payload, Bytes::from_static(b"pong"));
}
