//! Context Engineering Compiler & Token-Budgeted Context Packs
//! (`POST /admin/v1/context/compile`, Issue #84).
//!
//! Treats the LLM context window as finite, broker-managed RAM: assembles a lean,
//! deterministic context pack from Task/Saga state, top-K semantic memories, and
//! field-projected stream events while strictly respecting `max_tokens`.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use chaski_agents::{MemorySearchQuery, SagaOrchestrator, TaskManager, VectorMemoryStore};
use chaski_core::{Broker, StreamQuery, normalize_namespace, now_ns, query_stream};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Clone)]
struct ContextState {
    broker: Arc<Broker>,
    memory: Arc<VectorMemoryStore>,
    tasks: Arc<TaskManager>,
    sagas: Arc<SagaOrchestrator>,
}

/// Builds the `/admin/v1/context/compile` REST router.
pub fn build_context_router(
    broker: Arc<Broker>,
    memory: Arc<VectorMemoryStore>,
    tasks: Arc<TaskManager>,
    sagas: Arc<SagaOrchestrator>,
) -> Router {
    let state = ContextState {
        broker,
        memory,
        tasks,
        sagas,
    };
    Router::new()
        .route("/admin/v1/context/compile", post(compile_context))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct CompileContextRequest {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    saga_id: Option<String>,
    #[serde(default)]
    correlation_id: Option<String>,
    #[serde(default)]
    streams: Vec<String>,
    #[serde(default)]
    project_fields: Vec<String>,
    #[serde(default)]
    memory_query: Option<String>,
    #[serde(default = "default_top_k")]
    memory_top_k: usize,
    #[serde(default = "default_max_tokens")]
    max_tokens: usize,
}

const fn default_top_k() -> usize {
    5
}

const fn default_max_tokens() -> usize {
    2_048
}

#[derive(Debug, Serialize)]
struct TokenAccounting {
    state: usize,
    memories: usize,
    events: usize,
}

fn estimate_tokens(v: &Value) -> usize {
    let s = serde_json::to_string(v).unwrap_or_default();
    s.len().div_ceil(4).max(1)
}

fn project_payload(payload: &Value, fields: &[String]) -> Value {
    if fields.is_empty() {
        return payload.clone();
    }
    let Some(obj) = payload.as_object() else {
        return payload.clone();
    };
    let mut out = Map::new();
    for f in fields {
        if let Some(v) = obj.get(f) {
            out.insert(f.clone(), v.clone());
        }
    }
    Value::Object(out)
}

#[allow(clippy::too_many_lines)]
async fn compile_context(
    State(state): State<ContextState>,
    Json(req): Json<CompileContextRequest>,
) -> impl IntoResponse {
    let ns = normalize_namespace(&req.namespace);
    let max_tokens = req.max_tokens.max(16);
    let mut remaining = max_tokens;
    let mut accounting = TokenAccounting {
        state: 0,
        memories: 0,
        events: 0,
    };

    // 1. Task & Saga state snapshot (highest priority)
    let mut task_val = Value::Null;
    if let Some(tid) = req.task_id.as_deref().filter(|s| !s.is_empty())
        && let Some(t) = state.tasks.get_task(tid).await
    {
        let v = serde_json::to_value(t).unwrap_or(Value::Null);
        let cost = estimate_tokens(&v);
        if cost <= remaining {
            remaining = remaining.saturating_sub(cost);
            accounting.state = accounting.state.saturating_add(cost);
            task_val = v;
        }
    }

    let mut saga_val = Value::Null;
    if let Some(sid) = req.saga_id.as_deref().filter(|s| !s.is_empty())
        && let Some(s) = state.sagas.get(sid).await
    {
        let v = serde_json::to_value(s).unwrap_or(Value::Null);
        let cost = estimate_tokens(&v);
        if cost <= remaining {
            remaining = remaining.saturating_sub(cost);
            accounting.state = accounting.state.saturating_add(cost);
            saga_val = v;
        }
    }

    // 2. Top-K Semantic Memories (ordered by cosine similarity)
    let mut memories = Vec::new();
    let mut dropped_memories = 0usize;
    if let Some(q) = req.memory_query.as_deref().filter(|s| !s.trim().is_empty()) {
        let hits = state
            .memory
            .search(
                &MemorySearchQuery {
                    namespace: ns.clone(),
                    agent_id: req.agent_id.clone(),
                    session_id: None,
                    query: q.to_owned(),
                    required_tags: Vec::new(),
                    top_k: req.memory_top_k.max(1),
                    min_similarity: 0.01,
                },
                now_ns(),
            )
            .await;
        for h in hits {
            let item = json!({
                "id": h.entry.id,
                "score": h.score,
                "tags": h.entry.tags,
                "content": h.entry.content,
            });
            let cost = estimate_tokens(&item);
            if cost <= remaining {
                remaining = remaining.saturating_sub(cost);
                accounting.memories = accounting.memories.saturating_add(cost);
                memories.push(item);
            } else {
                dropped_memories = dropped_memories.saturating_add(1);
            }
        }
    }

    // 3. Projected high-signal events from requested streams (newest first so recent context wins)
    let mut raw_events = Vec::new();
    for stream in &req.streams {
        let q = StreamQuery {
            task_id: req.task_id.clone().filter(|s| !s.is_empty()),
            correlation_id: req.correlation_id.clone().filter(|s| !s.is_empty()),
            limit: 200,
            ..Default::default()
        };
        if let Ok(res) = query_stream(&state.broker, &ns, stream, &q).await {
            for ev in res.events {
                raw_events.push((ev.time_ns, stream.clone(), ev));
            }
        }
    }
    raw_events.sort_by_key(|a| std::cmp::Reverse(a.0));

    let mut events = Vec::new();
    let mut dropped_events = 0usize;
    for (_, stream, ev) in raw_events {
        let item = json!({
            "stream": stream,
            "sequence": ev.sequence,
            "id": ev.id,
            "type": ev.event_type,
            "payload": project_payload(&ev.payload, &req.project_fields),
        });
        let cost = estimate_tokens(&item);
        if cost <= remaining {
            remaining = remaining.saturating_sub(cost);
            accounting.events = accounting.events.saturating_add(cost);
            events.push(item);
        } else {
            dropped_events = dropped_events.saturating_add(1);
        }
    }

    let used_tokens = max_tokens.saturating_sub(remaining);
    (
        StatusCode::OK,
        Json(json!({
            "namespace": ns,
            "max_tokens": max_tokens,
            "used_tokens": used_tokens,
            "remaining_tokens": remaining,
            "tokens_by_section": accounting,
            "dropped_memories": dropped_memories,
            "dropped_events": dropped_events,
            "task": task_val,
            "saga": saga_val,
            "memories": memories,
            "events": events,
        })),
    )
}
