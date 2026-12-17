//! HTTP API for Outbox Batch Flush & Consumer Inbox Deduplication (`#116`).
//!
//! - `POST /v1/namespaces/{ns}/streams/{stream}/outbox/flush` — Idempotent batch publish of outbox rows
//! - `POST /admin/v1/inbox/{consumer_group}/claim` — Atomic `(source, event_id)` deduplication claim
//! - `GET /admin/v1/inbox/{consumer_group}/stats` — Live deduplication telemetry

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chaski_core::{Broker, DurableInbox, InboxClaimRequest, InboxClaimResponse, InboxStats};
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct InboxState {
    broker: Arc<Broker>,
    inbox: Arc<DurableInbox>,
}

/// Builds the outbox batch flush & consumer inbox deduplication router.
pub fn build_inbox_router(broker: Arc<Broker>, inbox: Arc<DurableInbox>) -> Router {
    let state = InboxState { broker, inbox };
    Router::new()
        .route(
            "/v1/namespaces/{ns}/streams/{stream}/outbox/flush",
            post(outbox_flush),
        )
        .route("/admin/v1/inbox/{consumer_group}/claim", post(inbox_claim))
        .route("/admin/v1/inbox/{consumer_group}/stats", get(inbox_stats))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct OutboxEventItem {
    #[serde(default)]
    id: String,
    #[serde(default)]
    source: String,
    #[serde(default, rename = "type", alias = "event_type")]
    event_type: String,
    #[serde(default)]
    partition_key: String,
    #[serde(default)]
    correlation_id: String,
    #[serde(default)]
    causation_id: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    payload: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct OutboxFlushRequest {
    events: Vec<OutboxEventItem>,
}

#[derive(Debug, Serialize)]
struct OutboxFlushItemResult {
    index: usize,
    message_id: String,
    status: String,
    sequence: Option<u64>,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct OutboxFlushResponse {
    total: usize,
    published: usize,
    deduplicated: usize,
    failed: usize,
    results: Vec<OutboxFlushItemResult>,
}

async fn outbox_flush(
    State(state): State<InboxState>,
    Path((ns, stream)): Path<(String, String)>,
    Json(body): Json<OutboxFlushRequest>,
) -> (StatusCode, Json<OutboxFlushResponse>) {
    let total = body.events.len();
    let mut published = 0usize;
    let mut deduplicated = 0usize;
    let mut failed = 0usize;
    let mut results = Vec::with_capacity(total);

    for (index, item) in body.events.into_iter().enumerate() {
        let payload_bytes = match serde_json::to_vec(&item.payload) {
            Ok(b) => b,
            Err(e) => {
                failed = failed.saturating_add(1);
                results.push(OutboxFlushItemResult {
                    index,
                    message_id: item.id,
                    status: "error".to_owned(),
                    sequence: None,
                    error: Some(e.to_string()),
                });
                continue;
            }
        };

        let env = CloudEventEnvelope {
            id: item.id.clone(),
            source: item.source,
            event_type: item.event_type,
            datacontenttype: "application/json".to_owned(),
            partition_key: item.partition_key,
            correlation_id: item.correlation_id,
            causation_id: item.causation_id,
            headers: item.headers,
            payload: Bytes::from(payload_bytes),
            ..Default::default()
        };

        match state.broker.publish(&ns, &stream, env).await {
            Ok(out) => {
                if out.deduplicated {
                    deduplicated = deduplicated.saturating_add(1);
                } else {
                    published = published.saturating_add(1);
                }
                results.push(OutboxFlushItemResult {
                    index,
                    message_id: out.message_id,
                    status: if out.deduplicated {
                        "deduplicated".to_owned()
                    } else {
                        "published".to_owned()
                    },
                    sequence: Some(out.sequence),
                    error: None,
                });
            }
            Err(e) => {
                failed = failed.saturating_add(1);
                results.push(OutboxFlushItemResult {
                    index,
                    message_id: item.id,
                    status: "error".to_owned(),
                    sequence: None,
                    error: Some(e.to_string()),
                });
            }
        }
    }

    (
        StatusCode::OK,
        Json(OutboxFlushResponse {
            total,
            published,
            deduplicated,
            failed,
            results,
        }),
    )
}

async fn inbox_claim(
    State(state): State<InboxState>,
    Path(consumer_group): Path<String>,
    Json(req): Json<InboxClaimRequest>,
) -> Result<Json<InboxClaimResponse>, StatusCode> {
    tokio::task::spawn_blocking(move || state.inbox.claim(&consumer_group, &req))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map(Json)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

async fn inbox_stats(
    State(state): State<InboxState>,
    Path(consumer_group): Path<String>,
) -> Result<Json<InboxStats>, StatusCode> {
    tokio::task::spawn_blocking(move || state.inbox.stats(&consumer_group))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map(Json)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}
