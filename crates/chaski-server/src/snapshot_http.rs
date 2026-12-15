//! Stream Snapshots & Point-in-Time Portable Restore API (`#129`).
//!
//! - `GET /admin/v1/streams/{ns}/{name}/snapshot` — Exports stream events as portable NDJSON
//!   (`application/x-ndjson`) preserving `CloudEvents` metadata, headers, and payload.
//! - `POST /admin/v1/streams/{ns}/{name}/restore` — Restores NDJSON snapshot lines into a target
//!   stream (auto-creating schemaless if missing) with per-line idempotency counts.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chaski_core::{Broker, BrokerError};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct SnapshotState {
    broker: Arc<Broker>,
}

/// Builds the stream snapshot & restore router.
pub fn build_snapshot_router(broker: Arc<Broker>) -> Router {
    let state = SnapshotState { broker };
    Router::new()
        .route(
            "/admin/v1/streams/{ns}/{name}/snapshot",
            get(export_snapshot),
        )
        .route(
            "/admin/v1/streams/{ns}/{name}/restore",
            post(restore_snapshot),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct SnapshotQuery {
    #[serde(default = "default_from")]
    from_sequence: u64,
    #[serde(default = "default_limit")]
    limit: usize,
}

const fn default_from() -> u64 {
    1
}

const fn default_limit() -> usize {
    10_000
}

#[derive(Debug, Serialize, Deserialize)]
struct SnapshotRecord {
    id: String,
    #[serde(default)]
    source: String,
    #[serde(default, rename = "type")]
    event_type: String,
    #[serde(default)]
    partition_key: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    correlation_id: String,
    #[serde(default)]
    causation_id: String,
    #[serde(default)]
    traceparent: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    payload: serde_json::Value,
}

async fn export_snapshot(
    State(state): State<SnapshotState>,
    Path((ns, name)): Path<(String, String)>,
    Query(q): Query<SnapshotQuery>,
) -> Response {
    let deliveries = match state
        .broker
        .read_events(&ns, &name, q.from_sequence, q.limit.clamp(1, 50_000))
        .await
    {
        Ok(d) => d,
        Err(BrokerError::StreamNotFound { .. }) => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": format!("stream '{ns}/{name}' not found") })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };

    let mut ndjson = String::new();
    for d in deliveries {
        let Some(env) = d.event else {
            continue;
        };
        let payload =
            serde_json::from_slice::<serde_json::Value>(&env.payload).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&env.payload).into_owned())
            });
        let rec = SnapshotRecord {
            id: env.id,
            source: env.source,
            event_type: env.event_type,
            partition_key: env.partition_key,
            task_id: env.task_id,
            correlation_id: env.correlation_id,
            causation_id: env.causation_id,
            traceparent: env.traceparent,
            headers: env.headers,
            payload,
        };
        if let Ok(line) = serde_json::to_string(&rec) {
            ndjson.push_str(&line);
            ndjson.push('\n');
        }
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        ndjson,
    )
        .into_response()
}

async fn restore_snapshot(
    State(state): State<SnapshotState>,
    Path((ns, name)): Path<(String, String)>,
    body: String,
) -> (StatusCode, Json<serde_json::Value>) {
    // Ensure target stream exists (schemaless) so restore works seamlessly on fresh nodes.
    let mut cfg = StreamConfig::new(ns.clone(), name.clone());
    cfg.schemaless = true;
    let _ = state.broker.create_stream(cfg);

    let mut restored = 0usize;
    let mut deduplicated = 0usize;
    let mut failed = 0usize;

    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(rec) = serde_json::from_str::<SnapshotRecord>(line) else {
            failed = failed.saturating_add(1);
            continue;
        };
        let Ok(payload_bytes) = serde_json::to_vec(&rec.payload) else {
            failed = failed.saturating_add(1);
            continue;
        };
        let env = CloudEventEnvelope {
            id: rec.id,
            source: rec.source,
            event_type: rec.event_type,
            datacontenttype: "application/json".to_owned(),
            partition_key: rec.partition_key,
            task_id: rec.task_id,
            correlation_id: rec.correlation_id,
            causation_id: rec.causation_id,
            traceparent: rec.traceparent,
            headers: rec.headers,
            payload: Bytes::from(payload_bytes),
            ..Default::default()
        };
        match state.broker.publish(&ns, &name, env).await {
            Ok(out) => {
                if out.deduplicated {
                    deduplicated = deduplicated.saturating_add(1);
                } else {
                    restored = restored.saturating_add(1);
                }
            }
            Err(_) => {
                failed = failed.saturating_add(1);
            }
        }
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "namespace": ns,
            "stream": name,
            "restored": restored,
            "deduplicated": deduplicated,
            "failed": failed,
        })),
    )
}
