//! Runnable Phase 8 sample: Causation Graph, Orphan Detector, Replay Regression Diff,
//! and DLQ Triage / Redrive.
//!
//! Run with:
//! `cargo run -p chaski-core --example observability_replay_demo`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use bytes::Bytes;
use chaski_core::{
    Broker, SubscriptionOptions, build_causation_graph, diff_event_traces, inspect_dlq,
    redrive_dlq, replay_stream,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, StartPosition};
use serde_json::json;
use tempfile::tempdir;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let broker = Broker::open(dir.path())?;

    for name in ["claims", "claims.replay", "claims.v2"] {
        let mut cfg = StreamConfig::new("default", name);
        cfg.schemaless = true;
        cfg.max_deliveries = 1;
        broker.create_stream(cfg)?;
    }

    // 1. Publish causal workflow + 1 orphan event
    let e1 = broker
        .publish(
            "default",
            "claims",
            CloudEventEnvelope {
                id: "claim-1".to_owned(),
                event_type: "claim.submitted".to_owned(),
                task_id: "case-42".to_owned(),
                payload: Bytes::from(serde_json::to_vec(&json!({"amount": 2500}))?),
                ..Default::default()
            },
        )
        .await?;

    let _e2 = broker
        .publish(
            "default",
            "claims",
            CloudEventEnvelope {
                id: "claim-2".to_owned(),
                event_type: "claim.approved".to_owned(),
                task_id: "case-42".to_owned(),
                causation_id: e1.message_id,
                payload: Bytes::from(serde_json::to_vec(&json!({"payout": 2500}))?),
                ..Default::default()
            },
        )
        .await?;

    let _orphan = broker
        .publish(
            "default",
            "claims",
            CloudEventEnvelope {
                id: "claim-orphan".to_owned(),
                event_type: "claim.escalated".to_owned(),
                task_id: "case-42".to_owned(),
                causation_id: "missing-event-id".to_owned(),
                payload: Bytes::from(serde_json::to_vec(&json!({"reason": "manual"}))?),
                ..Default::default()
            },
        )
        .await?;

    let graph = build_causation_graph(&broker, "default", Some("case-42"), None, 100).await?;
    println!(
        "1. Causation Graph -> nodes={} edges={} max_depth={} orphans={:?}",
        graph.nodes.len(),
        graph.edges.len(),
        graph.max_depth,
        graph.orphan_ids
    );

    // 2. Replay & regression diff
    let replayed = replay_stream(&broker, "default", "claims", "claims.replay", 1, 100).await?;
    let base = broker.read_events("default", "claims", 1, 100).await?;
    let shadow = broker
        .read_events("default", "claims.replay", 1, 100)
        .await?;
    let diff_ok = diff_event_traces(&base, &shadow);
    println!(
        "2. Replayed {} events -> identical={} matched={}",
        replayed.replayed, diff_ok.identical, diff_ok.matched_count
    );

    broker
        .publish(
            "default",
            "claims.v2",
            CloudEventEnvelope {
                event_type: "claim.submitted".to_owned(),
                payload: Bytes::from(serde_json::to_vec(&json!({"amount": 9999}))?),
                ..Default::default()
            },
        )
        .await?;
    let v2 = broker.read_events("default", "claims.v2", 1, 100).await?;
    let diff_reg = diff_event_traces(&base, &v2);
    println!(
        "3. Regression diff vs claims.v2 -> identical={} first_divergence={:?}",
        diff_reg.identical, diff_reg.divergences[0]
    );

    // 3. DLQ triage & redrive
    let mut sub = broker
        .subscribe(SubscriptionOptions {
            namespace: "default".to_owned(),
            stream: "claims".to_owned(),
            consumer_group: "payout-workers".to_owned(),
            consumer_id: "pw-1".to_owned(),
            start_position: StartPosition::Earliest,
            start_sequence: 1,
            start_timestamp_ns: 0,
            max_in_flight: 1,
            visibility_timeout_ms: 5_000,
            max_deliveries: 1,
        })
        .await?;
    let deliv = sub.recv().await.unwrap();
    broker
        .nack(
            "default",
            "claims",
            "payout-workers",
            &deliv.delivery_id,
            "bank api 503",
            0,
        )
        .await?;
    drop(sub);

    let dlq = inspect_dlq(&broker, "default", "claims", Some("payout-workers"), 20).await?;
    println!(
        "4. DLQ triage -> {} dead-lettered event(s), reason='{}'",
        dlq.len(),
        dlq[0].reason
    );

    let redrive = redrive_dlq(
        &broker,
        "default",
        "claims",
        Some("payout-workers"),
        &[],
        20,
    )
    .await?;
    println!(
        "5. DLQ redrive -> redriven_count={} back into '{}'",
        redrive.redriven_count, redrive.target_stream
    );

    Ok(())
}
