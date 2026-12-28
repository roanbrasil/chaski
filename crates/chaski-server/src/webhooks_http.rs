//! Native Outbound Webhook Push Subscriptions (`#128`).
//!
//! - `GET /admin/v1/webhooks` — List outbound webhook subscriptions & live delivery stats
//! - `POST /admin/v1/webhooks` — Create an outbound HTTP push subscription on a stream
//! - `DELETE /admin/v1/webhooks/{id}` — Remove an outbound webhook subscription

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use axum::{Json, Router};
use chaski_auth::EgressFirewall;
use chaski_core::runner::{self, Failure, Pass, Source, Worker};
use chaski_core::{
    Broker, BrokerError, BrokerResult, Durable, Registry, normalize_namespace, now_ns,
};
use chaski_gateway_mcp::sign_webhook_payload;
use chaski_log::StreamId;
use chaski_proto::v1::CloudEventEnvelope;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

/// Deliveries of a webhook at the same time.
const AT_ONCE: usize = 16;
/// How long an event that the target answers with an error of its own holds up the ones behind it.
const GIVE_UP: Duration = Duration::from_secs(15 * 60);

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
    /// Attempts in quick succession before a pause or the dead letters (defaults to `3`).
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
    /// Attempts in quick succession before a pause or the dead letters.
    pub max_retries: u32,
    /// Per-attempt timeout in milliseconds.
    pub timeout_ms: u64,
    /// Cumulative successful 2xx deliveries.
    pub delivered_count: u64,
    /// Events that the target refused for good. They are in the dead letters of the source.
    pub failed_count: u64,
    /// Events that retention removed before they were delivered, or that cannot be read.
    #[serde(default)]
    pub missed_count: u64,
    /// Last HTTP status code observed, if any.
    pub last_status: Option<u16>,
    /// Why an event waits for another attempt.
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredWebhook {
    rule: OutboundWebhookRule,
    signing_secret: String,
    /// `false` for a webhook of a version that did not keep a position. It starts with new events.
    #[serde(default)]
    has_position: bool,
}

impl StoredWebhook {
    fn source(&self) -> Source {
        Source {
            stream: StreamId::new(&self.rule.namespace, &self.rule.source_stream),
            group: format!("webhook:{}", self.rule.id),
        }
    }
}

/// What is known about the events behind the position of a webhook. Lost at a restart.
#[derive(Debug, Default)]
struct Progress {
    /// Delivered, while an earlier event of the partition still waits.
    ahead: HashSet<String>,
    /// When the target first answered with an error of its own.
    refused: HashMap<String, Instant>,
}

/// Why a webhook subscription was not changed.
#[derive(Debug, thiserror::Error)]
pub enum WebhookError {
    /// The request is invalid or its target is not allowed.
    #[error("{0}")]
    Rejected(String),
    /// The change could not be saved, for example on a member that is not the leader.
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Engine managing outbound HTTP push subscriptions and delivering events with HMAC-SHA256 signing.
#[derive(Debug)]
pub struct OutboundWebhookEngine {
    broker: Arc<Broker>,
    egress: Arc<EgressFirewall>,
    rules: Registry<StoredWebhook>,
    progress: Mutex<HashMap<String, Progress>>,
    created: Arc<Notify>,
}

impl OutboundWebhookEngine {
    /// Creates a new [`OutboundWebhookEngine`] that delivers events of `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>, egress: Arc<EgressFirewall>) -> Self {
        Self {
            broker,
            egress,
            rules: Registry::default(),
            progress: Mutex::default(),
            created: Arc::default(),
        }
    }

    /// Restores the subscriptions saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns an error if saved subscriptions cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.rules = Registry::open(durable)?;
        Ok(self)
    }

    /// Starts to deliver events, until the engine is dropped. Call it once.
    pub fn start(self: &Arc<Self>) {
        runner::supervise(
            self,
            Arc::clone(&self.created),
            |engine| engine.rules.read(|rules| rules.keys().cloned().collect()),
            |engine, id| Deliveries {
                engine,
                id,
                webhook: OnceLock::new(),
            },
        );
    }

    fn progress(&self) -> MutexGuard<'_, HashMap<String, Progress>> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registers a new outbound webhook subscription. It gets the events stored from now on.
    ///
    /// # Errors
    /// Returns an error if `source_stream` or `target_url` is invalid or blocked by SSRF policy, or
    /// if the subscription cannot be saved.
    pub async fn create(
        &self,
        req: CreateOutboundWebhookRequest,
    ) -> Result<OutboundWebhookRule, WebhookError> {
        if req.source_stream.trim().is_empty() {
            return Err(WebhookError::Rejected(
                "source_stream must not be empty".to_owned(),
            ));
        }
        self.egress
            .validate_url(&req.target_url)
            .await
            .map_err(|e| WebhookError::Rejected(e.to_string()))?;
        self.broker.ready_leader().await?;
        let id = if req.id.trim().is_empty() {
            format!("wh-{}", uuid::Uuid::now_v7().simple())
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
            missed_count: 0,
            last_status: None,
            last_error: None,
        };
        let stored = StoredWebhook {
            rule: rule.clone(),
            signing_secret: req.signing_secret,
            has_position: true,
        };
        // One that replaces a webhook of the same source goes on where that one stopped.
        let source = stored.source();
        let goes_on = self
            .rules
            .get(&id)
            .is_some_and(|old| old.has_position && old.source().stream == source.stream);
        if !goes_on {
            self.broker.start_at_end(&source).await?;
            // It is about events of another stream.
            self.progress().remove(&id);
        }
        let saved = self.rules.change(|rules| Ok(rules.insert(id, stored)));
        saved.await?;
        self.created.notify_one();
        Ok(rule)
    }

    /// Lists all outbound webhook subscriptions sorted by `id`.
    pub fn list(&self) -> Vec<OutboundWebhookRule> {
        let mut out: Vec<OutboundWebhookRule> = self
            .rules
            .read(|rules| rules.values().map(|s| s.rule.clone()).collect());
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes an outbound webhook subscription by `id`.
    ///
    /// # Errors
    /// Returns an error if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        let removed = self.rules.change(|rules| Ok(rules.remove(id).is_some()));
        removed.await
    }
}

/// One pass of a webhook.
struct Deliveries {
    engine: Arc<OutboundWebhookEngine>,
    id: String,
    /// The webhook of this pass. One that replaces it counts from the next pass.
    webhook: OnceLock<StoredWebhook>,
}

impl Deliveries {
    /// Delivers one event, with a few attempts in quick succession.
    async fn deliver(
        &self,
        client: &reqwest::Client,
        webhook: &StoredWebhook,
        env: &CloudEventEnvelope,
    ) -> Result<(), Failure> {
        let rule = &webhook.rule;
        let body = body(rule, env)?;
        let mut attempt = 1;
        loop {
            let mut req = client
                .post(&rule.target_url)
                .timeout(Duration::from_millis(rule.timeout_ms))
                .header("content-type", "application/json")
                .header("x-chaski-webhook-id", &rule.id)
                .header("x-chaski-event-id", &env.id)
                .header("x-chaski-event-type", &env.event_type)
                .body(body.clone());
            if !webhook.signing_secret.is_empty() {
                let ts_secs = u64::try_from(now_ns() / 1_000_000_000).unwrap_or(0);
                let sig = sign_webhook_payload(&webhook.signing_secret, ts_secs, &body);
                req = req.header("x-chaski-signature-256", sig);
            }
            let answer = req.send().await.map(|answer| answer.status());
            if let Ok(status) = answer {
                self.engine.rules.note(&self.id, |stored| {
                    stored.rule.last_status = Some(status.as_u16());
                });
                if status.is_success() {
                    return Ok(());
                }
            }
            if attempt >= rule.max_retries {
                return Err(self.failure(&env.id, answer));
            }
            tokio::time::sleep(Duration::from_millis(50 << attempt.min(5))).await;
            attempt += 1;
        }
    }

    /// Whether an event that was not delivered can be delivered later.
    fn failure(&self, event: &str, answer: reqwest::Result<StatusCode>) -> Failure {
        let status = match answer {
            Ok(status) => status,
            // The address can hold a secret, and this text goes to the log.
            Err(err) => {
                return Failure::Later(BrokerError::Delivery(err.without_url().to_string()));
            }
        };
        let why = BrokerError::Delivery(format!("the target answered HTTP {}", status.as_u16()));
        match status {
            StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_EARLY
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => Failure::Later(why),
            status if status.is_server_error() => {
                let mut progress = self.engine.progress();
                let refused = &mut progress.entry(self.id.clone()).or_default().refused;
                let first = refused.entry(event.to_owned()).or_insert_with(Instant::now);
                if first.elapsed() < GIVE_UP {
                    Failure::Later(why)
                } else {
                    Failure::Never(why)
                }
            }
            _ => Failure::Never(why),
        }
    }
}

#[async_trait::async_trait]
impl Worker for Deliveries {
    fn broker(&self) -> &Arc<Broker> {
        &self.engine.broker
    }

    async fn source(&self) -> BrokerResult<Option<Source>> {
        let rules = &self.engine.rules;
        let Some(webhook) = rules.get(&self.id) else {
            self.engine.progress().remove(&self.id);
            return Ok(None);
        };
        let source = webhook.source();
        if !webhook.has_position && self.broker().accepts_writes() {
            self.broker().start_at_end(&source).await?;
            rules
                .change(|rules| {
                    if let Some(webhook) = rules.get_mut(&self.id) {
                        webhook.has_position = true;
                    }
                    Ok(())
                })
                .await?;
        }
        let _ = self.webhook.set(webhook);
        Ok(Some(source))
    }

    fn chunk(&self) -> usize {
        AT_ONCE
    }

    async fn work(
        &self,
        _partition: u32,
        events: Vec<(u64, CloudEventEnvelope)>,
    ) -> Result<(), (usize, Failure)> {
        let Some(webhook) = self.webhook.get() else {
            return Ok(());
        };
        let rule = &webhook.rule;
        // Events with the same key stay in order. The others do not wait for each other.
        let mut groups: HashMap<String, Vec<(usize, &CloudEventEnvelope)>> = HashMap::new();
        {
            let progress = self.engine.progress();
            let ahead = progress.get(&self.id).map(|p| &p.ahead);
            for (place, (_, event)) in events.iter().enumerate() {
                if matches_event_type(rule.event_type_filter.as_deref(), &event.event_type)
                    && !ahead.is_some_and(|ahead| ahead.contains(&event.id))
                {
                    let key = if event.partition_key.is_empty() {
                        format!("place:{place}")
                    } else {
                        format!("key:{}", event.partition_key)
                    };
                    groups.entry(key).or_default().push((place, event));
                }
            }
        }
        let mut delivered = Vec::new();
        let mut failed: Option<(usize, Failure)> = None;
        if let Some(first) = groups.values().filter_map(|g| g.first()).map(|e| e.0).min() {
            let timeout = Duration::from_millis(rule.timeout_ms);
            let client = self.engine.egress.client_for(&rule.target_url, timeout);
            // The policy or the name service can allow the target again.
            let client = client.await.map_err(|err| {
                (
                    first,
                    Failure::Later(BrokerError::Delivery(err.to_string())),
                )
            })?;
            let client = &client;
            let done = join_all(groups.into_values().map(|group| async move {
                let mut done = Vec::new();
                for (place, event) in group {
                    if let Err(failure) = self.deliver(client, webhook, event).await {
                        return (done, Some((place, failure)));
                    }
                    done.push(place);
                }
                (done, None)
            }));
            for (done, failure) in done.await {
                delivered.extend(done);
                if let Some(failure) = failure
                    && failed.as_ref().is_none_or(|first| failure.0 < first.0)
                {
                    failed = Some(failure);
                }
            }
        }
        // The runner goes on behind `end`. What was delivered after it must not be sent again.
        let end = failed.as_ref().map_or(events.len(), |(place, _)| *place);
        let mut progress = self.engine.progress();
        let progress = progress.entry(self.id.clone()).or_default();
        for place in &delivered {
            progress.refused.remove(&events[*place].1.id);
            if *place > end {
                progress.ahead.insert(events[*place].1.id.clone());
            }
        }
        for event in &events[..end] {
            progress.ahead.remove(&event.1.id);
        }
        if let Some((place, Failure::Never(_))) = &failed {
            progress.refused.remove(&events[*place].1.id);
        }
        if !delivered.is_empty() {
            self.engine.rules.note(&self.id, |stored| {
                let count = &mut stored.rule.delivered_count;
                *count = count.saturating_add(delivered.len() as u64);
            });
        }
        failed.map_or(Ok(()), Err)
    }

    fn finished(&self, pass: Result<&Pass, &BrokerError>) {
        let (rejected, missed, failed) = match pass {
            Ok(pass) => (pass.rejected, pass.missed, pass.failed.clone()),
            Err(err) => (0, 0, Some(err.to_string())),
        };
        let known = self.engine.rules.get(&self.id);
        if rejected == 0 && missed == 0 && known.is_none_or(|k| k.rule.last_error == failed) {
            return;
        }
        self.engine.rules.note(&self.id, |stored| {
            let rule = &mut stored.rule;
            rule.failed_count = rule.failed_count.saturating_add(rejected);
            rule.missed_count = rule.missed_count.saturating_add(missed);
            rule.last_error = failed;
        });
    }
}

/// The JSON document that the target gets.
fn body(rule: &OutboundWebhookRule, env: &CloudEventEnvelope) -> Result<Vec<u8>, Failure> {
    let payload = serde_json::from_slice::<serde_json::Value>(&env.payload).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&env.payload).into_owned())
    });
    serde_json::to_vec(&serde_json::json!({
        "id": env.id,
        "source": env.source,
        "type": env.event_type,
        "namespace": rule.namespace,
        "stream": rule.source_stream,
        "partition_key": env.partition_key,
        "correlation_id": env.correlation_id,
        "causation_id": env.causation_id,
        "traceparent": env.traceparent,
        "headers": env.headers,
        "payload": payload,
    }))
    .map_err(|err| Failure::Never(BrokerError::InvalidArgument(err.to_string())))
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
    let webhooks = state.engine.list();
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
        .map_err(|error| {
            let msg = match error {
                WebhookError::Broker(error) => {
                    return crate::http::HttpError(error).into_response();
                }
                WebhookError::Rejected(msg) => msg,
            };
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
    match state.engine.delete(&id).await {
        Ok(deleted) => {
            let status = if deleted {
                StatusCode::OK
            } else {
                StatusCode::NOT_FOUND
            };
            (status, Json(serde_json::json!({ "deleted": deleted }))).into_response()
        }
        Err(error) => crate::http::HttpError(error).into_response(),
    }
}
