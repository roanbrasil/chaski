//! Unified Agentic Guarded Publish Pipeline (`POST /v1/events/guarded-publish`).
//!
//! Connects Chaski's AI-Native governance engines directly ahead of `Broker::publish`:
//! 1. Permission to publish this event type to the stream,
//! 2. **Event Storm Prevention** ([`EventStormGuard`]) — blocks multi-agent causal cycles (`409`),
//! 3. **Semantic Idempotency & Multi-Source Corroboration** ([`SemanticIdempotencyEngine`]) —
//!    reuses prior decisions without republishing (`200`),
//! 4. **Runtime Semantic Contract Drift** ([`SemanticDriftDetector`]) — observes or blocks (`422`),
//! 5. **Admission** — the guardrail, provenance and PII checks of every other publish,
//! 6. **Broker Persistence** ([`Broker::publish`]) — durably appends approved events (`201`).

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use bytes::Bytes;
use chaski_agents::{
    CausalEventStep, EventStormGuard, IdempotencyOutcome, SemanticEventCandidate,
    SemanticIdempotencyEngine, StormVerdict,
};
use chaski_auth::SecurityManager;
use chaski_core::{Broker, normalize_namespace};
use chaski_gateway_ai::{EventDrivenSemanticCache, KnowledgeChangeEvent, KnowledgeChangeKind};
use chaski_proto::v1::CloudEventEnvelope;
use chaski_schema::SemanticDriftDetector;
use serde::Deserialize;

use crate::boundary::{Caller, auth_error_response};
use crate::http::{HttpError, ingest_error_response};

#[derive(Clone)]
struct GuardedPublishState {
    broker: Arc<Broker>,
    security: Arc<SecurityManager>,
    storm_guard: Arc<EventStormGuard>,
    idempotency: Arc<SemanticIdempotencyEngine>,
    drift_detector: Arc<SemanticDriftDetector>,
    semantic_cache: Arc<EventDrivenSemanticCache>,
}

/// Builds the `/v1/events/guarded-publish` router sharing the live governance engines.
pub fn build_agentic_publish_router(
    broker: Arc<Broker>,
    security: Arc<SecurityManager>,
    storm_guard: Arc<EventStormGuard>,
    idempotency: Arc<SemanticIdempotencyEngine>,
    drift_detector: Arc<SemanticDriftDetector>,
    semantic_cache: Arc<EventDrivenSemanticCache>,
) -> Router {
    let state = GuardedPublishState {
        broker,
        security,
        storm_guard,
        idempotency,
        drift_detector,
        semantic_cache,
    };

    Router::new()
        .route("/v1/events/guarded-publish", post(guarded_publish))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct GuardedPublishRequest {
    #[serde(default = "default_namespace")]
    namespace: String,
    stream: String,
    event_type: String,
    #[serde(default)]
    event_id: Option<String>,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    correlation_id: Option<String>,
    /// ID of the event that this one answers or follows from.
    #[serde(default)]
    causation_id: String,
    #[serde(default)]
    hop_depth: u32,
    #[serde(default)]
    entity_id: Option<String>,
    #[serde(default)]
    canonical_effect: String,
    #[serde(default)]
    intent_embedding: Vec<f32>,
    /// Model and revision that produced `intent_embedding`.
    #[serde(default)]
    embedding_model: Option<String>,
    #[serde(default)]
    occurred_at_secs: Option<u64>,
    #[serde(default)]
    decision_payload: Option<serde_json::Value>,
    #[serde(default)]
    estimated_tokens_saved: u64,
    #[serde(default)]
    drift_subject: Option<String>,
    #[serde(default)]
    block_on_drift: bool,
    /// Optional automatic CDC cache-invalidation kind (`entity_created`, `entity_updated`,
    /// `entity_deleted`, `policy_changed`). When set alongside `entity_id`, publishing triggers
    /// `EventDrivenSemanticCache::on_knowledge_event` automatically.
    #[serde(default)]
    cdc_kind: Option<KnowledgeChangeKind>,
    #[serde(default)]
    changed_fields: HashSet<String>,
    #[serde(default)]
    topic_tags: HashSet<String>,
    #[serde(default)]
    geo_point: Option<(f64, f64)>,
    payload: serde_json::Value,
}

fn default_namespace() -> String {
    "default".to_owned()
}

#[allow(clippy::too_many_lines)]
async fn guarded_publish(
    Extension(caller): Extension<Caller>,
    State(state): State<GuardedPublishState>,
    Json(mut req): Json<GuardedPublishRequest>,
) -> Response {
    // 1. Permission first: a refused caller must not leave traces in the engines below.
    let ns = normalize_namespace(&req.namespace);
    req.namespace.clone_from(&ns);
    if let Err(err) = caller
        .check_event_types(&ns, &req.stream, &BTreeSet::from([req.event_type.clone()]))
        .await
    {
        return auth_error_response(&err);
    }
    let principal = caller.principal();
    let effective_agent = if state.security.is_enforcing() {
        principal.subject.clone()
    } else {
        req.agent_id
            .clone()
            .unwrap_or_else(|| principal.subject.clone())
    };
    let event_id = req
        .event_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());

    // 2. Event Storm Prevention (multi-agent causal cycle & fan-out guard).
    let storm_verdict = if let Some(ref corr_id) = req.correlation_id {
        let verdict = state.storm_guard.check_and_record(&CausalEventStep {
            namespace: req.namespace.clone(),
            correlation_id: corr_id.clone(),
            event_id: event_id.clone(),
            agent_id: effective_agent.clone(),
            topic: req.stream.clone(),
            hop_depth: req.hop_depth,
            estimated_downstream_tokens: req.estimated_tokens_saved,
        });
        if let StormVerdict::Quarantined { .. } = verdict {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({
                    "published": false,
                    "blocked_by": "event_storm_guard",
                    "storm_verdict": verdict,
                })),
            )
                .into_response();
        }
        Some(verdict)
    } else {
        None
    };

    // 3. Semantic Contract Drift observation (optional blocking gate).
    let drift_subject = req.drift_subject.as_deref().unwrap_or(&req.stream);
    let drift_report = state
        .drift_detector
        .observe_event(drift_subject, &req.payload);
    if drift_report.drift_detected && req.block_on_drift {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(serde_json::json!({
                "published": false,
                "blocked_by": "semantic_contract_drift",
                "drift_report": drift_report,
            })),
        )
            .into_response();
    }

    // 4. Semantic Idempotency & Multi-Source Corroboration.
    let idempotency_eval = if let Some(ref entity_id) = req.entity_id {
        let now_secs = req.occurred_at_secs.unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
        });
        let eval = state.idempotency.evaluate(SemanticEventCandidate {
            event_id: event_id.clone(),
            namespace: req.namespace.clone(),
            source: req
                .source
                .clone()
                .unwrap_or_else(|| effective_agent.clone()),
            event_type: req.event_type.clone(),
            entity_id: entity_id.clone(),
            canonical_effect: req.canonical_effect.clone(),
            intent_embedding: req.intent_embedding.clone(),
            embedding_model: req.embedding_model.clone(),
            occurred_at_secs: now_secs,
            decision_payload: req.decision_payload.clone(),
            estimated_tokens_saved: req.estimated_tokens_saved,
        });
        if eval.outcome != IdempotencyOutcome::ProcessedNew {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "published": false,
                    "suppressed_by": "semantic_idempotency",
                    "idempotency": eval,
                    "storm_verdict": storm_verdict,
                    "drift_report": drift_report,
                })),
            )
                .into_response();
        }
        Some(eval)
    } else {
        None
    };

    // 5. Durable Broker publication.
    let payload_bytes = match serde_json::to_vec(&req.payload) {
        Ok(b) => Bytes::from(b),
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    let mut env = CloudEventEnvelope {
        id: event_id.clone(),
        source: req
            .source
            .clone()
            .unwrap_or_else(|| effective_agent.clone()),
        event_type: req.event_type.clone(),
        datacontenttype: "application/json".to_owned(),
        sender: effective_agent,
        correlation_id: req.correlation_id.unwrap_or_default(),
        causation_id: req.causation_id,
        payload: payload_bytes,
        ..Default::default()
    };

    // A refused or failed event did not happen, so a retry must not count as its duplicate.
    let forget = || {
        if idempotency_eval.is_some() {
            state.idempotency.forget(&ns, &event_id);
        }
    };
    if let Err(err) = state
        .security
        .admit_event(&principal, &ns, &req.stream, &mut env, true)
        .await
    {
        forget();
        return ingest_error_response(&err);
    }
    match state.broker.publish(&req.namespace, &req.stream, env).await {
        Ok(ack) => {
            // 6. Automatic CDC -> EventDrivenSemanticCache invalidation when cdc_kind + entity_id are set.
            let cache_invalidation =
                if let (Some(kind), Some(entity_id)) = (req.cdc_kind, req.entity_id.as_ref()) {
                    let event = KnowledgeChangeEvent {
                        event_id: ack.message_id.clone(),
                        namespace: req.namespace.clone(),
                        kind,
                        entity_id: entity_id.clone(),
                        changed_fields: req.changed_fields,
                        topic_tags: req.topic_tags,
                        geo_point: req.geo_point,
                        event_embedding: if req.intent_embedding.is_empty() {
                            None
                        } else {
                            Some(req.intent_embedding)
                        },
                        embedding_model: req.embedding_model,
                    };
                    Some(state.semantic_cache.on_knowledge_event(&event).await)
                } else {
                    None
                };

            (
                StatusCode::CREATED,
                Json(serde_json::json!({
                    "published": true,
                    "event_id": ack.message_id,
                    "partition": ack.partition,
                    "sequence": ack.sequence,
                    "storm_verdict": storm_verdict,
                    "idempotency": idempotency_eval,
                    "drift_report": drift_report,
                    "cache_invalidation": cache_invalidation,
                })),
            )
                .into_response()
        }
        Err(err) => {
            forget();
            HttpError(err).into_response()
        }
    }
}
