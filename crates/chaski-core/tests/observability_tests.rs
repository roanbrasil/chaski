#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::HashMap;

use bytes::Bytes;
use chaski_core::{
    Broker, SubscriptionOptions, build_causation_graph, diff_event_traces, inspect_dlq,
    redrive_dlq, replay_stream,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn causation_graph_orphan_detection_replay_diff_and_dlq_redrive() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();

    for name in ["orders", "orders.shadow", "orders.diverged"] {
        let mut cfg = StreamConfig::new("default", name);
        cfg.schemaless = true;
        cfg.max_deliveries = 1;
        broker.create_stream(cfg).unwrap();
    }

    // 1. Publish a 3-step causal chain + 1 orphan event (pointing to missing parent)
    let e1 = broker
        .publish(
            "default",
            "orders",
            CloudEventEnvelope {
                id: "evt-root-1".to_owned(),
                event_type: "order.created".to_owned(),
                task_id: "task-1".to_owned(),
                correlation_id: "corr-1".to_owned(),
                payload: Bytes::from(serde_json::to_vec(&json!({"amount": 100})).unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let e2 = broker
        .publish(
            "default",
            "orders",
            CloudEventEnvelope {
                id: "evt-child-2".to_owned(),
                event_type: "order.scored".to_owned(),
                task_id: "task-1".to_owned(),
                correlation_id: "corr-1".to_owned(),
                causation_id: e1.message_id.clone(),
                payload: Bytes::from(serde_json::to_vec(&json!({"risk": 0.12})).unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let _e3 = broker
        .publish(
            "default",
            "orders",
            CloudEventEnvelope {
                id: "evt-leaf-3".to_owned(),
                event_type: "order.approved".to_owned(),
                task_id: "task-1".to_owned(),
                correlation_id: "corr-1".to_owned(),
                causation_id: e2.message_id.clone(),
                payload: Bytes::from(serde_json::to_vec(&json!({"approved": true})).unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let _orphan = broker
        .publish(
            "default",
            "orders",
            CloudEventEnvelope {
                id: "evt-orphan-4".to_owned(),
                event_type: "order.alert".to_owned(),
                task_id: "task-1".to_owned(),
                correlation_id: "corr-1".to_owned(),
                causation_id: "missing-parent-999".to_owned(),
                payload: Bytes::from(serde_json::to_vec(&json!({"note": "dangling"})).unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let graph = build_causation_graph(&broker, "default", Some("task-1"), None, 100)
        .await
        .unwrap();
    assert_eq!(graph.nodes.len(), 4);
    assert_eq!(graph.edges.len(), 2);
    assert_eq!(graph.root_ids, vec!["evt-root-1".to_owned()]);
    assert_eq!(graph.orphan_ids, vec!["evt-orphan-4".to_owned()]);
    assert_eq!(graph.max_depth, 3);

    // 2. Replay `orders` -> `orders.shadow` and verify identical diff
    let replayed = replay_stream(&broker, "default", "orders", "orders.shadow", 1, 100)
        .await
        .unwrap();
    assert_eq!((replayed.replayed, replayed.complete), (4, true));

    let baseline = broker
        .read_events("default", "orders", 1, 100)
        .await
        .unwrap();
    let shadow = broker
        .read_events("default", "orders.shadow", 1, 100)
        .await
        .unwrap();
    let identical_diff = diff_event_traces(&baseline, &shadow);
    assert!(identical_diff.identical);
    assert_eq!(identical_diff.matched_count, 4);

    // 3. Publish a diverged candidate and verify field-level diff catches regression
    broker
        .publish(
            "default",
            "orders.diverged",
            CloudEventEnvelope {
                event_type: "order.created".to_owned(),
                payload: Bytes::from(serde_json::to_vec(&json!({"amount": 999})).unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let diverged = broker
        .read_events("default", "orders.diverged", 1, 100)
        .await
        .unwrap();
    let reg_diff = diff_event_traces(&baseline, &diverged);
    assert!(!reg_diff.identical);
    assert_eq!(reg_diff.divergences[0].kind, "payload_changed");
    assert_eq!(
        reg_diff.divergences[0].changed_fields,
        vec!["amount".to_owned()]
    );

    // 4. Dead-letter a message via nack (max_deliveries=1), inspect DLQ, and redrive!
    let mut rx = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "orders".to_owned(),
            consumer_group: "billing-workers".to_owned(),
            consumer_id: "w-1".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 1,
            visibility_timeout_ms: 5_000,
            max_deliveries: 1,
        })
        .await
        .unwrap();
    let deliv = rx.recv().await.unwrap();
    let nack = broker
        .nack(
            "default",
            "orders",
            "billing-workers",
            &deliv.delivery_id,
            "downstream timeout",
            0,
        )
        .await
        .unwrap();
    assert!(nack.dead_lettered);
    drop(rx);

    let dlq_entries = inspect_dlq(&broker, "default", "orders", Some("billing-workers"), 50)
        .await
        .unwrap();
    assert_eq!(dlq_entries.len(), 1);
    assert_eq!(dlq_entries[0].reason, "downstream timeout");

    let redrive = redrive_dlq(
        &broker,
        "default",
        "orders",
        Some("billing-workers"),
        &[],
        50,
    )
    .await
    .unwrap();
    assert_eq!(redrive.redriven_count, 1);

    let after = broker
        .read_events("default", "orders", 1, 100)
        .await
        .unwrap();
    assert_eq!(after.len(), 5);
    let last_headers: &HashMap<String, String> =
        &after.last().unwrap().event.as_ref().unwrap().headers;
    assert_eq!(
        last_headers
            .get("x-chaski-redriven-from-dlq-seq")
            .map(String::as_str),
        Some("1")
    );
}
