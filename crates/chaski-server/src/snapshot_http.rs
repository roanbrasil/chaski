//! Stream Snapshots & Point-in-Time Portable Restore API (`#129`).
//!
//! - `GET /admin/v1/streams/{ns}/{name}/snapshot` — Exports stream events as portable NDJSON
//!   (`application/x-ndjson`) preserving `CloudEvents` metadata, headers, and payload.
//! - `POST /admin/v1/streams/{ns}/{name}/restore` — Restores NDJSON snapshot lines into a target
//!   stream (auto-creating schemaless if missing) with per-line idempotency counts.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::{Bytes, BytesMut};
use chaski_core::{Broker, BrokerError};
use chaski_log::StreamConfig;
use chaski_proto::v1::{CloudEventEnvelope, Delivery};
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use crate::ndjson;

/// Longest line that a restore accepts.
const MAX_LINE_BYTES: usize = 64 * 1024 * 1024;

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
    /// Everything when absent.
    #[serde(default)]
    limit: Option<usize>,
}

const fn default_from() -> u64 {
    1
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
    let scan = match state
        .broker
        .scan_events(&ns, &name, |_| q.from_sequence)
        .await
    {
        Ok(scan) => scan,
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
    ndjson::export(Arc::clone(&state.broker), scan, q.limit, snapshot_line)
}

fn snapshot_line(d: Delivery) -> Option<String> {
    let env = d.event?;
    let payload = serde_json::from_slice(&env.payload).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&env.payload).into_owned())
    });
    serde_json::to_string(&SnapshotRecord {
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
    })
    .ok()
}

/// Restores the lines as they arrive, so a snapshot can be larger than the memory.
async fn restore_snapshot(
    State(state): State<SnapshotState>,
    Path((ns, name)): Path<(String, String)>,
    body: Body,
) -> (StatusCode, Json<serde_json::Value>) {
    // Ensure target stream exists (schemaless) so restore works seamlessly on fresh nodes.
    let mut cfg = StreamConfig::new(ns.clone(), name.clone());
    cfg.schemaless = true;
    let _ = state.broker.create_stream(cfg);

    let mut report = RestoreReport::default();
    let mut chunks = body.into_data_stream();
    let mut buffer = BytesMut::new();
    let mut problem = None;
    while let Some(chunk) = chunks.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => {
                problem = Some((StatusCode::BAD_REQUEST, format!("upload failed: {err}")));
                break;
            }
        };
        // Only the new bytes can hold the end of the line that is still open.
        let mut searched = buffer.len();
        buffer.extend_from_slice(&chunk);
        while let Some(end) = buffer[searched..].iter().position(|b| *b == b'\n') {
            let line = buffer.split_to(searched + end + 1);
            searched = 0;
            restore_line(&state.broker, &ns, &name, &line, &mut report).await;
        }
        if buffer.len() > MAX_LINE_BYTES {
            let text = format!("a line is longer than {MAX_LINE_BYTES} bytes");
            problem = Some((StatusCode::PAYLOAD_TOO_LARGE, text));
            break;
        }
    }
    if problem.is_none() {
        restore_line(&state.broker, &ns, &name, &buffer, &mut report).await;
    }

    let mut answer = serde_json::json!({
        "namespace": ns,
        "stream": name,
        "restored": report.restored,
        "deduplicated": report.deduplicated,
        "failed": report.failed,
    });
    let status = problem.map_or(StatusCode::OK, |(status, text)| {
        answer["error"] = text.into();
        status
    });
    (status, Json(answer))
}

#[derive(Debug, Default)]
struct RestoreReport {
    restored: usize,
    deduplicated: usize,
    failed: usize,
}

async fn restore_line(
    broker: &Broker,
    ns: &str,
    name: &str,
    line: &[u8],
    report: &mut RestoreReport,
) {
    let line = line.trim_ascii();
    if line.is_empty() {
        return;
    }
    let Ok(rec) = serde_json::from_slice::<SnapshotRecord>(line) else {
        report.failed += 1;
        return;
    };
    let Ok(payload) = serde_json::to_vec(&rec.payload) else {
        report.failed += 1;
        return;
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
        payload: Bytes::from(payload),
        ..Default::default()
    };
    match broker.publish(ns, name, env).await {
        Ok(out) if out.deduplicated => report.deduplicated += 1,
        Ok(_) => report.restored += 1,
        Err(_) => report.failed += 1,
    }
}
