//! Native Signed HTTP Webhook Ingest (`/v1/ingest/webhooks/{source}`) and Admin configuration
//! (`/admin/v1/ingest/webhooks`) for zero-glue enterprise event ingestion (Stripe, GitHub, Jira, Slack).

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_auth::{Principal, PrincipalKind, SecurityManager};
use chaski_core::{Broker, BrokerResult, Durable, normalize_namespace};
use chaski_gateway_mcp::verify_webhook_signature;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;

/// Configuration for an external signed webhook ingest source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookIngestSource {
    /// Logical source slug (e.g. `"stripe"`, `"github"`, `"jira"`).
    pub source: String,
    /// Target tenant namespace.
    #[serde(default = "default_ns")]
    pub namespace: String,
    /// Target Chaski stream.
    pub stream: String,
    /// Default `CloudEvents` `event_type` stamped onto ingested events.
    #[serde(default = "default_event_type")]
    pub event_type: String,
    /// HMAC-SHA256 shared secret for verifying `X-Chaski-Signature-256` (redacted on list).
    #[serde(default, skip_serializing)]
    pub signing_secret: String,
    /// Signature HTTP header name (defaults to `"x-chaski-signature-256"`).
    #[serde(default = "default_sig_header")]
    pub signature_header: String,
    /// Priority lane stamped into `x-chaski-priority` (`high`, `normal`, `low`).
    #[serde(default = "default_priority")]
    pub priority: String,
}

fn default_ns() -> String {
    "default".to_owned()
}

fn default_event_type() -> String {
    "webhook.received".to_owned()
}

fn default_sig_header() -> String {
    "x-chaski-signature-256".to_owned()
}

fn default_priority() -> String {
    "normal".to_owned()
}

#[derive(Clone)]
struct IngestState {
    broker: Arc<Broker>,
    security: Arc<SecurityManager>,
    sources: Arc<RwLock<HashMap<String, StoredSource>>>,
    durable: Durable,
}

/// Saved form of a source. The secret is a separate field because the public form never
/// serializes it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSource {
    source: WebhookIngestSource,
    signing_secret: String,
}

impl IngestState {
    async fn change<T>(
        &self,
        change: impl FnOnce(&mut HashMap<String, StoredSource>) -> T + Send,
    ) -> Result<T, Response> {
        let mut sources = self.sources.write().await;
        let mut next = sources.clone();
        let out = change(&mut next);
        self.durable
            .save(&next)
            .map_err(|e| crate::http::HttpError(e).into_response())?;
        *sources = next;
        drop(sources);
        Ok(out)
    }
}

/// Builds the `/v1/ingest/webhooks/{source}` and `/admin/v1/ingest/webhooks` router.
///
/// # Errors
/// Returns an error if the sources saved in `durable` cannot be read.
pub fn build_ingest_router(
    broker: Arc<Broker>,
    security: Arc<SecurityManager>,
    durable: Durable,
) -> BrokerResult<Router> {
    let state = IngestState {
        broker,
        security,
        sources: Arc::new(RwLock::new(durable.load()?)),
        durable,
    };

    Ok(Router::new()
        .route("/v1/ingest/webhooks/{source}", post(ingest_webhook))
        .route(
            "/admin/v1/ingest/webhooks",
            get(list_sources).post(register_source),
        )
        .route("/admin/v1/ingest/webhooks/{source}", delete(delete_source))
        .with_state(state))
}

async fn register_source(
    State(state): State<IngestState>,
    Json(mut cfg): Json<WebhookIngestSource>,
) -> Response {
    if cfg.source.trim().is_empty() || cfg.stream.trim().is_empty() || cfg.signing_secret.is_empty()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "source, stream, and signing_secret are required" })),
        )
            .into_response();
    }
    cfg.namespace = normalize_namespace(&cfg.namespace);
    cfg.signature_header = cfg.signature_header.to_ascii_lowercase();
    let summary = serde_json::to_value(&cfg).unwrap_or_default();
    let stored = StoredSource {
        signing_secret: cfg.signing_secret.clone(),
        source: cfg,
    };
    if let Err(response) = state
        .change(|sources| sources.insert(stored.source.source.clone(), stored))
        .await
    {
        return response;
    }
    (StatusCode::CREATED, Json(summary)).into_response()
}

async fn list_sources(State(state): State<IngestState>) -> Json<Value> {
    let guard = state.sources.read().await;
    let mut list: Vec<&WebhookIngestSource> = guard.values().map(|s| &s.source).collect();
    list.sort_by(|a, b| a.source.cmp(&b.source));
    Json(json!({ "sources": list }))
}

async fn delete_source(
    State(state): State<IngestState>,
    Path(source): Path<String>,
) -> Result<StatusCode, Response> {
    let removed = state
        .change(|sources| sources.remove(&source).is_some())
        .await?;
    Ok(if removed {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    })
}

async fn ingest_webhook(
    State(state): State<IngestState>,
    Path(source): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let stored = state.sources.read().await.get(&source).cloned();
    let Some(StoredSource {
        source: cfg,
        signing_secret,
    }) = stored
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("unknown webhook source '{source}'") })),
        )
            .into_response();
    };

    let sig = headers
        .get(cfg.signature_header.as_str())
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !verify_webhook_signature(&signing_secret, sig, &body) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid HMAC-SHA256 webhook signature" })),
        )
            .into_response();
    }

    let mut env_headers = HashMap::new();
    env_headers.insert("x-chaski-webhook-source".to_owned(), cfg.source.clone());
    env_headers.insert("x-chaski-priority".to_owned(), cfg.priority.clone());

    // The MAC covers the timestamp and the body, so a replayed request keeps its event ID and is
    // deduplicated.
    let mac = sig
        .rsplit(',')
        .find_map(|part| part.trim().strip_prefix("v1="))
        .unwrap_or_default();
    let mut env = CloudEventEnvelope {
        id: format!("webhook-{}-{mac}", cfg.source),
        source: format!("webhook://{}", cfg.source),
        specversion: "1.0".to_owned(),
        event_type: cfg.event_type.clone(),
        datacontenttype: "application/json".to_owned(),
        payload: body,
        headers: env_headers,
        ..CloudEventEnvelope::default()
    };

    // The signature proves the sender, and an administrator chose the stream and event type.
    let principal = Principal {
        subject: format!("webhook:{}", cfg.source),
        kind: PrincipalKind::Admin,
        namespaces: vec![cfg.namespace.clone()],
        roles: Vec::new(),
        auth_method: "webhook_hmac".to_owned(),
    };
    if let Err(err) = state
        .security
        .admit_event(&principal, &cfg.namespace, &cfg.stream, &mut env, false)
        .await
    {
        return crate::http::ingest_error_response(&err);
    }

    match state.broker.publish(&cfg.namespace, &cfg.stream, env).await {
        Ok(out) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "source": cfg.source,
                "stream": cfg.stream,
                "message_id": out.message_id,
                "sequence": out.sequence,
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}
