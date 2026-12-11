//! Tests for the Stream Query, Filter, and Aggregation Engine (`query_stream`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use chaski_core::{Broker, FieldFilter, FilterOp, StreamQuery, query_stream};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn stream_query_filters_nested_json_ranges_and_groups() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = StreamConfig::new("default", "billing.cases");
    cfg.schemaless = true;
    broker.create_stream(cfg).unwrap();

    for (id, et, sender, payload) in [
        (
            "e1",
            "refund.requested",
            "triage",
            json!({"amount": 49, "category": "billing", "customer": {"tier": "pro"}}),
        ),
        (
            "e2",
            "refund.requested",
            "triage",
            json!({"amount": 480, "category": "billing", "customer": {"tier": "enterprise"}}),
        ),
        (
            "e3",
            "refund.requested",
            "triage",
            json!({"amount": 150, "category": "billing", "customer": {"tier": "enterprise"}}),
        ),
        (
            "e4",
            "ticket.opened",
            "intake",
            json!({"amount": 0, "category": "technical", "customer": {"tier": "enterprise"}}),
        ),
    ] {
        broker
            .publish(
                "default",
                "billing.cases",
                CloudEventEnvelope {
                    id: id.to_owned(),
                    event_type: et.to_owned(),
                    sender: sender.to_owned(),
                    payload: Bytes::from(serde_json::to_vec(&payload).unwrap()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    // 1. Numeric gt + nested path eq + group_by
    let q = StreamQuery {
        event_type: Some("refund.requested".to_owned()),
        filters: vec![
            FieldFilter {
                path: "payload.amount".to_owned(),
                op: FilterOp::Gt,
                value: json!(100),
            },
            FieldFilter {
                path: "customer.tier".to_owned(),
                op: FilterOp::Eq,
                value: json!("enterprise"),
            },
        ],
        group_by: Some("payload.category".to_owned()),
        ..Default::default()
    };
    let res = query_stream(&broker, "default", "billing.cases", &q)
        .await
        .unwrap();
    assert_eq!(res.scanned, 4);
    assert_eq!(res.matched, 2);
    assert_eq!(res.events[0].id, "e2");
    assert_eq!(res.events[1].id, "e3");
    assert_eq!(res.groups.as_ref().unwrap().get("billing"), Some(&2));

    // 2. Group all events by event_type
    let q2 = StreamQuery {
        group_by: Some("event_type".to_owned()),
        ..Default::default()
    };
    let res2 = query_stream(&broker, "default", "billing.cases", &q2)
        .await
        .unwrap();
    assert_eq!(res2.matched, 4);
    assert_eq!(
        res2.groups.as_ref().unwrap().get("refund.requested"),
        Some(&3)
    );
    assert_eq!(res2.groups.as_ref().unwrap().get("ticket.opened"), Some(&1));
}
