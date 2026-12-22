//! Native Outbound Webhook Push Subscriptions (`#128`).
//!
//! - `GET /admin/v1/webhooks` — List outbound webhook subscriptions & live delivery stats
//! - `POST /admin/v1/webhooks` — Create an outbound HTTP push subscription on a stream
//! - `DELETE /admin/v1/webhooks/{id}` — Remove an outbound webhook subscription

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use axum::{Json, Router};
use chaski_auth::{EgressFirewall, SecurityStore};
use chaski_core::{normalize_namespace, now_ns};
use chaski_gateway_mcp::sign_webhook_payload;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

/// Request body to register an outbound HTTP push webhook subscription.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateOutboundWebhookRequest {
    /// Optional subscription ID (auto-generated if omitted).
    #[serde(default)]
    pub id: String,
    /// Namespace of the source stream (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream to subscribe to.
    pub source_stream: String,
    /// Target HTTP(S) URL receiving `POST` deliveries.
    pub target_url: String,
    /// Optional `event_type` filter (exact match or wildcard prefix like `"order.*"`).
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Optional HMAC-SHA256 signing secret (stamps `X-Chaski-Signature-256`).
    #[serde(default)]
    pub signing_secret: String,
    /// Maximum retry attempts on non-2xx / network errors (defaults to `3`).
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Per-attempt HTTP timeout in milliseconds (defaults to `5_000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

const fn default_max_retries() -> u32 {
    3
}

const fn default_timeout_ms() -> u64 {
    5_000
}

const STORE_KEY_WEBHOOKS: &str = "webhooks.rules";

/// Public snapshot of an outbound webhook subscription (secret redacted).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundWebhookRule {
    /// Subscription identifier.
    pub id: String,
    /// Source namespace.
    pub namespace: String,
    /// Source stream.
    pub source_stream: String,
    /// Target HTTP(S) endpoint.
    pub target_url: String,
    /// Optional `event_type` filter.
    pub event_type_filter: Option<String>,
    /// Whether HMAC-SHA256 signing is enabled.
    pub signed: bool,
    /// Configured maximum retries.
    pub max_retries: u32,
    /// Per-attempt timeout in milliseconds.
    pub timeout_ms: u64,
    /// Cumulative successful 2xx deliveries.
    pub delivered_count: u64,
    /// Cumulative permanently failed deliveries.
    pub failed_count: u64,
    /// Last HTTP status code observed, if any.
    pub last_status: Option<u16>,
    /// Last delivery error message, if any.
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredWebhook {
    rule: OutboundWebhookRule,
    signing_secret: String,
}

/// Engine managing outbound HTTP push subscriptions and delivering events with HMAC-SHA256 signing.
#[derive(Debug)]
pub struct OutboundWebhookEngine {
    client: reqwest::Client,
    egress: Arc<EgressFirewall>,
    store: Option<Arc<SecurityStore>>,
    rules: RwLock<HashMap<String, StoredWebhook>>,
    seq: std::sync::atomic::AtomicU64,
}

impl Default for OutboundWebhookEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboundWebhookEngine {
    /// Creates a new [`OutboundWebhookEngine`] with default SSRF egress protection.
    #[must_use]
    pub fn new() -> Self {
        Self::with_egress(Arc::new(EgressFirewall::default()))
    }

    /// Creates a new [`OutboundWebhookEngine`] backed by a shared [`EgressFirewall`].
    #[must_use]
    pub fn with_egress(egress: Arc<EgressFirewall>) -> Self {
        Self::with_egress_and_store(egress, None)
    }

    /// Creates a new [`OutboundWebhookEngine`] backed by a shared [`EgressFirewall`]
    /// and an optional durable [`SecurityStore`] so subscriptions survive restarts.
    #[must_use]
    pub fn with_egress_and_store(
        egress: Arc<EgressFirewall>,
        store: Option<Arc<SecurityStore>>,
    ) -> Self {
        // Disable automatic HTTP redirects to prevent SSRF bypass via 3xx Location headers.
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let mut initial = HashMap::new();
        let mut max_seq = 0u64;
        if let Some(st) = &store
            && let Some(saved) = st.get_json::<Vec<StoredWebhook>>(STORE_KEY_WEBHOOKS)
        {
            for item in saved {
                if let Some(num) = item
                    .rule
                    .id
                    .strip_prefix("wh-")
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    max_seq = max_seq.max(num);
                }
                initial.insert(item.rule.id.clone(), item);
            }
        }
        Self {
            client,
            egress,
            store,
            rules: RwLock::new(initial),
            seq: std::sync::atomic::AtomicU64::new(max_seq.saturating_add(1)),
        }
    }

    fn persist_rules(&self, map: &HashMap<String, StoredWebhook>) {
        if let Some(st) = &self.store {
            let snapshot: Vec<StoredWebhook> = map.values().cloned().collect();
            let _ = st.put_json(STORE_KEY_WEBHOOKS, &snapshot);
        }
    }

    /// Registers a new outbound webhook subscription.
    ///
    /// # Errors
    /// Returns an error message if `source_stream` or `target_url` is invalid or blocked by SSRF policy.
    pub async fn create(
        &self,
        req: CreateOutboundWebhookRequest,
    ) -> Result<OutboundWebhookRule, String> {
        if req.source_stream.trim().is_empty() {
            return Err("source_stream must not be empty".to_owned());
        }
        self.egress
            .validate_url(&req.target_url)
            .await
            .map_err(|e| e.to_string())?;
        let id = if req.id.trim().is_empty() {
            let n = self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            format!("wh-{n}")
        } else {
            req.id.trim().to_owned()
        };
        let ns = normalize_namespace(&req.namespace);
        let rule = OutboundWebhookRule {
            id: id.clone(),
            namespace: ns,
            source_stream: req.source_stream,
            target_url: req.target_url,
            event_type_filter: req.event_type_filter.filter(|s| !s.trim().is_empty()),
            signed: !req.signing_secret.is_empty(),
            max_retries: req.max_retries.clamp(1, 10),
            timeout_ms: req.timeout_ms.clamp(100, 60_000),
            delivered_count: 0,
            failed_count: 0,
            last_status: None,
            last_error: None,
        };
        {
            let mut map = self.rules.write().await;
            map.insert(
                id,
                StoredWebhook {
                    rule: rule.clone(),
                    signing_secret: req.signing_secret,
                },
            );
            self.persist_rules(&map);
        }
        Ok(rule)
    }

    /// Lists all outbound webhook subscriptions sorted by `id`.
    pub async fn list(&self) -> Vec<OutboundWebhookRule> {
        let mut out: Vec<OutboundWebhookRule> = self
            .rules
            .read()
            .await
            .values()
            .map(|s| s.rule.clone())
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes an outbound webhook subscription by `id`.
    pub async fn delete(&self, id: &str) -> bool {
        let mut map = self.rules.write().await;
        let removed = map.remove(id).is_some();
        if removed {
            self.persist_rules(&map);
        }
        removed
    }

    /// Validates `target_url` via the SSRF egress firewall and returns an HTTP client
    /// pinned to the validated [`std::net::SocketAddr`]s (no second DNS lookup, no redirects).
    async fn build_pinned_client(&self, target_url: &str) -> Result<reqwest::Client, String> {
        let validated = self
            .egress
            .validate_url(target_url)
            .await
            .map_err(|v| v.to_string())?;
        let pinned_addrs = validated.socket_addrs();
        if !pinned_addrs.is_empty() && validated.host.parse::<std::net::IpAddr>().is_err() {
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .resolve_to_addrs(&validated.host, &pinned_addrs)
                .build()
                .map_err(|e| format!("pinned client error: {e}"))
        } else {
            Ok(self.client.clone())
        }
    }

    /// Dispatches a published event to all matching outbound webhook subscriptions.
    pub async fn dispatch_event(&self, namespace: &str, stream: &str, env: &CloudEventEnvelope) {
        let ns = normalize_namespace(namespace);
        let matching: Vec<StoredWebhook> = {
            let guard = self.rules.read().await;
            guard
                .values()
                .filter(|s| {
                    s.rule.namespace == ns
                        && s.rule.source_stream == stream
                        && matches_event_type(s.rule.event_type_filter.as_deref(), &env.event_type)
                })
                .cloned()
                .collect()
        };

        if matching.is_empty() {
            return;
        }

        let payload_val =
            serde_json::from_slice::<serde_json::Value>(&env.payload).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&env.payload).into_owned())
            });
        let body = serde_json::json!({
            "id": env.id,
            "source": env.source,
            "type": env.event_type,
            "namespace": ns,
            "stream": stream,
            "partition_key": env.partition_key,
            "correlation_id": env.correlation_id,
            "causation_id": env.causation_id,
            "traceparent": env.traceparent,
            "headers": env.headers,
            "payload": payload_val,
        });
        let Ok(body_bytes) = serde_json::to_vec(&body) else {
            return;
        };

        for target in matching {
            let mut last_status = None;
            let mut last_err = None;
            let mut delivered = false;

            let dispatch_client = match self.build_pinned_client(&target.rule.target_url).await {
                Ok(c) => c,
                Err(err_msg) => {
                    let mut guard = self.rules.write().await;
                    if let Some(stored) = guard.get_mut(&target.rule.id) {
                        stored.rule.last_status = None;
                        stored.rule.last_error = Some(err_msg);
                        stored.rule.failed_count = stored.rule.failed_count.saturating_add(1);
                    }
                    continue;
                }
            };

            for attempt in 1..=target.rule.max_retries {
                let mut req = dispatch_client
                    .post(&target.rule.target_url)
                    .timeout(Duration::from_millis(target.rule.timeout_ms))
                    .header("content-type", "application/json")
                    .header("x-chaski-webhook-id", &target.rule.id)
                    .header("x-chaski-event-id", &env.id)
                    .header("x-chaski-event-type", &env.event_type)
                    .body(body_bytes.clone());

                if !target.signing_secret.is_empty() {
                    let ts_secs = u64::try_from(now_ns() / 1_000_000_000).unwrap_or(0);
                    let sig = sign_webhook_payload(&target.signing_secret, ts_secs, &body_bytes);
                    req = req.header("x-chaski-signature-256", sig);
                }

                match req.send().await {
                    Ok(resp) => {
                        let code = resp.status().as_u16();
                        last_status = Some(code);
                        if resp.status().is_success() {
                            delivered = true;
                            last_err = None;
                            break;
                        }
                        last_err = Some(format!("HTTP {code}"));
                    }
                    Err(e) => {
                        last_err = Some(e.to_string());
                    }
                }

                if attempt < target.rule.max_retries {
                    let backoff_ms = 50u64.saturating_mul(1u64 << attempt.min(5));
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                }
            }

            let mut guard = self.rules.write().await;
            if let Some(stored) = guard.get_mut(&target.rule.id) {
                stored.rule.last_status = last_status;
                stored.rule.last_error = last_err;
                if delivered {
                    stored.rule.delivered_count = stored.rule.delivered_count.saturating_add(1);
                } else {
                    stored.rule.failed_count = stored.rule.failed_count.saturating_add(1);
                }
            }
        }
    }
}

fn matches_event_type(filter: Option<&str>, event_type: &str) -> bool {
    let Some(pat) = filter else {
        return true;
    };
    if let Some(prefix) = pat.strip_suffix('*') {
        event_type.starts_with(prefix)
    } else {
        event_type == pat
    }
}

#[derive(Clone)]
struct WebhooksState {
    engine: Arc<OutboundWebhookEngine>,
}

/// Builds the `/admin/v1/webhooks` REST router.
pub fn build_webhooks_router(engine: Arc<OutboundWebhookEngine>) -> Router {
    let state = WebhooksState { engine };
    Router::new()
        .route(
            "/admin/v1/webhooks",
            get(list_webhooks).post(create_webhook),
        )
        .route("/admin/v1/webhooks/{id}", delete(delete_webhook))
        .with_state(state)
}

async fn list_webhooks(State(state): State<WebhooksState>) -> impl IntoResponse {
    let webhooks = state.engine.list().await;
    (
        StatusCode::OK,
        Json(serde_json::json!({ "webhooks": webhooks })),
    )
}

async fn create_webhook(
    State(state): State<WebhooksState>,
    Json(req): Json<CreateOutboundWebhookRequest>,
) -> Result<(StatusCode, Json<OutboundWebhookRule>), Response> {
    state
        .engine
        .create(req)
        .await
        .map(|rule| (StatusCode::CREATED, Json(rule)))
        .map_err(|msg| {
            let status = if msg.starts_with("SSRF blocked")
                || msg.starts_with("egress host")
                || msg.starts_with("HTTPS is required")
            {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_REQUEST
            };
            (status, Json(serde_json::json!({ "error": msg }))).into_response()
        })
}

async fn delete_webhook(
    State(state): State<WebhooksState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let deleted = state.engine.delete(&id).await;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    (status, Json(serde_json::json!({ "deleted": deleted })))
}
