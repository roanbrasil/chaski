//! Unit & integration tests for [`CoalescingWindowEngine`]:
//! Funnel -> Partition -> Pre-LLM Noise Filter -> Structured Coalesced Batch.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::sync::Arc;

use bytes::Bytes;
use chaski_core::{Broker, CoalescingWindowEngine, CreateWindowRequest, FieldFilter, FilterOp};
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn coalescing_window_filters_noise_dedups_and_flushes_structured_batches() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let engine = CoalescingWindowEngine::new(Arc::clone(&broker));

    let rule = engine
        .create(CreateWindowRequest {
            id: Some("telemetry-funnel".to_owned()),
            namespace: "default".to_owned(),
            source_stream: "raw.telemetry".to_owned(),
            target_stream: "agent.context_batches".to_owned(),
            output_event_type: "telemetry.batch.ready".to_owned(),
            event_type_filter: Some("sensor.*".to_owned()),
            filters: vec![FieldFilter {
                path: "severity".to_owned(),
                op: FilterOp::Eq,
                value: json!("high"),
            }],
            dedup_by_field: Some("sensor_id".to_owned()),
            max_items: 3,
            window_ms: 5_000,
            debounce: false,
        })
        .await
        .unwrap();
    assert_eq!(rule.id, "telemetry-funnel");

    let send = |id: &str, key: &str, et: &str, payload: Value| CloudEventEnvelope {
        id: id.to_owned(),
        event_type: et.to_owned(),
        partition_key: key.to_owned(),
        payload: Bytes::from(serde_json::to_vec(&payload).unwrap()),
        ..Default::default()
    };

    // 2 noise events (red cubes: severity=low or wrong type) -> dropped!
    assert!(
        engine
            .ingest_event(
                "default",
                "raw.telemetry",
                &send(
                    "n1",
                    "rack-1",
                    "sensor.temp",
                    json!({"sensor_id": "s0", "severity": "low"})
                )
            )
            .await
            .is_empty()
    );
    assert!(
        engine
            .ingest_event(
                "default",
                "raw.telemetry",
                &send(
                    "n2",
                    "rack-1",
                    "debug.ping",
                    json!({"sensor_id": "s0", "severity": "high"})
                )
            )
            .await
            .is_empty()
    );

    // 3 green cubes for rack-1 (plus 1 duplicate sensor_id="s1" collapsed last-write-wins!)
    assert!(
        engine
            .ingest_event(
                "default",
                "raw.telemetry",
                &send(
                    "g1",
                    "rack-1",
                    "sensor.temp",
                    json!({"sensor_id": "s1", "severity": "high", "temp": 85})
                )
            )
            .await
            .is_empty()
    );
    assert!(
        engine
            .ingest_event(
                "default",
                "raw.telemetry",
                &send(
                    "g1-dup",
                    "rack-1",
                    "sensor.temp",
                    json!({"sensor_id": "s1", "severity": "high", "temp": 92})
                )
            )
            .await
            .is_empty()
    );
    assert!(
        engine
            .ingest_event(
                "default",
                "raw.telemetry",
                &send(
                    "g2",
                    "rack-1",
                    "sensor.temp",
                    json!({"sensor_id": "s2", "severity": "high", "temp": 88})
                )
            )
            .await
            .is_empty()
    );

    // 3rd unique green cube hits max_items=3 -> immediate structured batch flush!
    let flushed = engine
        .ingest_event(
            "default",
            "raw.telemetry",
            &send(
                "g3",
                "rack-1",
                "sensor.temp",
                json!({"sensor_id": "s3", "severity": "high", "temp": 95}),
            ),
        )
        .await;
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].item_count, 3);
    assert_eq!(flushed[0].dropped_noise, 2);
    assert_eq!(flushed[0].deduplicated, 1);

    let out = broker
        .read_events("default", "agent.context_batches", 1, 10)
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    let batch: Value = serde_json::from_slice(&out[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(batch["count"], 3);
    assert_eq!(batch["dropped_noise"], 2);
    assert_eq!(batch["deduplicated"], 1);
    // s1 was updated last-write-wins to temp=92!
    assert_eq!(batch["items"][0]["temp"], 92);
}
