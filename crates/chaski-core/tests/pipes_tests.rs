//! Unit & integration tests for Declarative Event Pipes (`EventPipeEngine`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_core::{Broker, CreatePipeRequest, EventPipeEngine, FieldFilter, FilterOp};
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn event_pipes_route_wildcard_filter_enrich_and_block_loops() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let engine = EventPipeEngine::new(Arc::clone(&broker));

    // Self-loop pipe is rejected
    assert!(
        engine
            .create(CreatePipeRequest {
                id: None,
                namespace: "default".to_owned(),
                source_stream: "orders".to_owned(),
                target_stream: "orders".to_owned(),
                event_type_filter: None,
                filters: vec![],
                override_event_type: None,
                add_headers: BTreeMap::new(),
                max_hops: 4,
            })
            .await
            .is_err()
    );

    let pipe = engine
        .create(CreatePipeRequest {
            id: Some("high-value-billing".to_owned()),
            namespace: "default".to_owned(),
            source_stream: "intake.cases".to_owned(),
            target_stream: "escalation.high_value".to_owned(),
            event_type_filter: Some("billing.*".to_owned()),
            filters: vec![FieldFilter {
                path: "amount".to_owned(),
                op: FilterOp::Gte,
                value: json!(200),
            }],
            override_event_type: Some("escalation.triggered".to_owned()),
            add_headers: BTreeMap::from([("x-tier".to_owned(), "vip".to_owned())]),
            max_hops: 2,
        })
        .await
        .unwrap();
    assert_eq!(pipe.id, "high-value-billing");

    // 1. Matching high-value billing event -> forwarded with causation_id + headers
    let matched = CloudEventEnvelope {
        id: "ev-100".to_owned(),
        event_type: "billing.refund.requested".to_owned(),
        correlation_id: "case-100".to_owned(),
        hop_count: 0,
        payload: Bytes::from(serde_json::to_vec(&json!({"amount": 480})).unwrap()),
        ..Default::default()
    };
    let out1 = engine
        .route_event("default", "intake.cases", &matched)
        .await;
    assert_eq!(out1.len(), 1);
    assert_eq!(out1[0].derived_event_id, "pipe:high-value-billing:ev-100");

    // 2. Low-value billing event -> filtered out
    let low = CloudEventEnvelope {
        id: "ev-101".to_owned(),
        event_type: "billing.refund.requested".to_owned(),
        hop_count: 0,
        payload: Bytes::from(serde_json::to_vec(&json!({"amount": 25})).unwrap()),
        ..Default::default()
    };
    assert!(
        engine
            .route_event("default", "intake.cases", &low)
            .await
            .is_empty()
    );

    // 3. Hop-count ceiling reached -> blocked by anti-loop guard
    let looped = CloudEventEnvelope {
        id: "ev-102".to_owned(),
        event_type: "billing.refund.requested".to_owned(),
        hop_count: 2,
        payload: Bytes::from(serde_json::to_vec(&json!({"amount": 999})).unwrap()),
        ..Default::default()
    };
    assert!(
        engine
            .route_event("default", "intake.cases", &looped)
            .await
            .is_empty()
    );

    let forwarded = broker
        .read_events("default", "escalation.high_value", 1, 10)
        .await
        .unwrap();
    assert_eq!(forwarded.len(), 1);
    let ev = forwarded[0].event.as_ref().unwrap();
    assert_eq!(ev.event_type, "escalation.triggered");
    assert_eq!(ev.causation_id, "ev-100");
    assert_eq!(ev.hop_count, 1);
    assert_eq!(ev.headers.get("x-tier").map(String::as_str), Some("vip"));
}
