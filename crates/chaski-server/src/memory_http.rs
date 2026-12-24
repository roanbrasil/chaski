//! Admin REST API for Agent Long-Term Vector Memory Store (`/admin/v1/memory/*`).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chaski_agents::{
    MEMORY_AUDIT_STREAM, MemorySearchQuery, UpsertMemoryRequest, VectorMemoryStore,
};
use chaski_core::{Broker, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::Serialize;
use serde_json::json;

#[derive(Clone)]
struct MemoryState {
    broker: Arc<Broker>,
    memory: Arc<VectorMemoryStore>,
}

use crate::agents_http::AgentHttpError;

/// Builds the `/admin/v1/memory/*` REST router.
pub fn build_memory_router(broker: Arc<Broker>, memory: Arc<VectorMemoryStore>) -> Router {
    let state = MemoryState { broker, memory };
    Router::new()
        .route("/admin/v1/memory", post(upsert_memory))
        .route("/admin/v1/memory/search", post(search_memory))
        .route(
            "/admin/v1/memory/{id}",
            get(get_memory).delete(delete_memory),
        )
        .with_state(state)
}

async fn upsert_memory(
    State(state): State<MemoryState>,
    Json(req): Json<UpsertMemoryRequest>,
) -> Response {
    if req.agent_id.trim().is_empty() || req.content.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "agent_id and content are required" })),
        )
            .into_response();
    }
    let entry = match state.memory.upsert(req).await {
        Ok(entry) => entry,
        Err(err) => return AgentHttpError::from(err).into_response(),
    };
    emit_memory_audit(
        &state.broker,
        &entry.namespace,
        "chaski.memory.upserted",
        &entry.agent_id,
        &entry,
    )
    .await;
    (StatusCode::CREATED, Json(json!(entry))).into_response()
}

async fn search_memory(
    State(state): State<MemoryState>,
    Json(query): Json<MemorySearchQuery>,
) -> impl IntoResponse {
    let hits = state.memory.search(&query, now_ns());
    (
        StatusCode::OK,
        Json(json!({
            "query": query.query,
            "count": hits.len(),
            "hits": hits,
        })),
    )
}

async fn get_memory(State(state): State<MemoryState>, Path(id): Path<String>) -> impl IntoResponse {
    match state.memory.get(&id) {
        Some(entry) => (StatusCode::OK, Json(json!(entry))),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("memory '{id}' not found") })),
        ),
    }
}

async fn delete_memory(State(state): State<MemoryState>, Path(id): Path<String>) -> Response {
    match state.memory.delete(&id).await {
        Err(err) => AgentHttpError::from(err).into_response(),
        Ok(Some(removed)) => {
            emit_memory_audit(
                &state.broker,
                &removed.namespace,
                "chaski.memory.deleted",
                &removed.agent_id,
                &json!({ "id": removed.id, "agent_id": removed.agent_id }),
            )
            .await;
            (StatusCode::OK, Json(json!({ "deleted": true, "id": id }))).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("memory '{id}' not found") })),
        )
            .into_response(),
    }
}

async fn emit_memory_audit<T: Serialize>(
    broker: &Broker,
    namespace: &str,
    event_type: &str,
    agent_id: &str,
    body: &T,
) {
    if broker
        .get_stream(namespace, MEMORY_AUDIT_STREAM)
        .await
        .is_err()
    {
        let mut cfg = StreamConfig::new(namespace, MEMORY_AUDIT_STREAM);
        cfg.schemaless = true;
        let _ = broker.create_stream(cfg);
    }
    if let Ok(bytes) = serde_json::to_vec(body) {
        let env = CloudEventEnvelope {
            source: "chaski://memory".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: agent_id.to_owned(),
            sender: agent_id.to_owned(),
            time_ns: now_ns(),
            payload: Bytes::from(bytes),
            ..Default::default()
        };
        let _ = broker.publish(namespace, MEMORY_AUDIT_STREAM, env).await;
    }
}
