//! Declarative Stream-to-Stream Event Pipes & Routing Rules.
//!
//! Routes events from a `source_stream` to one or more `target_stream`s based on
//! `event_type` filters (exact or prefix wildcard like `"billing.*"`) and JSON payload
//! predicates ([`FieldFilter`]), while preserving `causation_id`, `correlation_id`,
//! `traceparent`, deterministic derived IDs, and anti-loop `max_hops` enforcement.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::broker::Broker;
use crate::durable::Durable;
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};
use crate::query::{FieldFilter, eval_field_filter};

/// Request to register a declarative stream-to-stream event pipe.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreatePipeRequest {
    /// Optional caller-supplied pipe ID; defaults to `pipe-<UUIDv7>`.
    #[serde(default)]
    pub id: Option<String>,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream to watch.
    pub source_stream: String,
    /// Destination stream to forward matching events into.
    pub target_stream: String,
    /// Optional `event_type` matcher (exact or trailing wildcard e.g. `"billing.*"`).
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Optional JSON payload predicates (logical AND).
    #[serde(default)]
    pub filters: Vec<FieldFilter>,
    /// Optional override for `event_type` on forwarded events.
    #[serde(default)]
    pub override_event_type: Option<String>,
    /// Extra headers stamped onto every forwarded event.
    #[serde(default)]
    pub add_headers: BTreeMap<String, String>,
    /// Anti-loop hop ceiling (defaults to `4`).
    #[serde(default = "default_max_hops")]
    pub max_hops: u32,
}

const fn default_max_hops() -> u32 {
    4
}

/// Stored declarative event pipe rule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventPipeRule {
    /// Unique pipe ID.
    pub id: String,
    /// Namespace.
    pub namespace: String,
    /// Source stream name.
    pub source_stream: String,
    /// Target stream name.
    pub target_stream: String,
    /// Optional `event_type` filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_type_filter: Option<String>,
    /// JSON payload predicates.
    pub filters: Vec<FieldFilter>,
    /// Optional destination `event_type` override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub override_event_type: Option<String>,
    /// Extra headers added to forwarded events.
    pub add_headers: BTreeMap<String, String>,
    /// Anti-loop hop limit.
    pub max_hops: u32,
    /// Whether the pipe is active.
    pub enabled: bool,
    /// Cumulative count of forwarded events.
    pub forwarded_count: u64,
}

/// Outcome of forwarding one event through a matching pipe.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipeForwardOutcome {
    /// Pipe ID that matched.
    pub pipe_id: String,
    /// Destination stream.
    pub target_stream: String,
    /// Derived deterministic event ID.
    pub derived_event_id: String,
    /// Assigned log sequence on the target stream.
    pub sequence: u64,
}

/// Thread-safe declarative stream-to-stream Event Pipe engine.
pub struct EventPipeEngine {
    broker: Arc<Broker>,
    pipes: RwLock<HashMap<String, EventPipeRule>>,
    durable: Durable,
}

impl std::fmt::Debug for EventPipeEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventPipeEngine").finish_non_exhaustive()
    }
}

impl EventPipeEngine {
    /// Creates a new [`EventPipeEngine`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            pipes: RwLock::new(HashMap::new()),
            durable: Durable::default(),
        }
    }

    /// Restores the pipes saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved pipes cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.pipes = RwLock::new(durable.load()?);
        self.durable = durable;
        Ok(self)
    }

    /// Registers a new declarative event pipe.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if streams are empty or form a direct self-loop.
    pub async fn create(&self, req: CreatePipeRequest) -> BrokerResult<EventPipeRule> {
        if req.source_stream.trim().is_empty() || req.target_stream.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "source_stream and target_stream must not be empty".to_owned(),
            ));
        }
        if req.source_stream == req.target_stream {
            return Err(BrokerError::InvalidArgument(
                "source_stream and target_stream must differ to prevent self-loops".to_owned(),
            ));
        }
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("pipe-{}", Uuid::now_v7()));
        let rule = EventPipeRule {
            id: id.clone(),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            target_stream: req.target_stream,
            event_type_filter: req.event_type_filter,
            filters: req.filters,
            override_event_type: req.override_event_type,
            add_headers: req.add_headers,
            max_hops: req.max_hops.max(1),
            enabled: true,
            forwarded_count: 0,
        };
        let mut pipes = self.pipes.write().await;
        let mut next = pipes.clone();
        next.insert(id, rule.clone());
        self.durable.save(&next)?;
        *pipes = next;
        drop(pipes);
        Ok(rule)
    }

    /// Lists all registered pipes, optionally filtered by `namespace`.
    pub async fn list(&self, namespace: Option<&str>) -> Vec<EventPipeRule> {
        let map = self.pipes.read().await;
        let mut out: Vec<EventPipeRule> = map
            .values()
            .filter(|p| namespace.is_none_or(|ns| p.namespace == ns))
            .cloned()
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a pipe by ID, returning `true` if it existed.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        let mut pipes = self.pipes.write().await;
        let mut next = pipes.clone();
        if next.remove(id).is_none() {
            return Ok(false);
        }
        self.durable.save(&next)?;
        *pipes = next;
        drop(pipes);
        Ok(true)
    }

    /// Evaluates all enabled pipes matching `(namespace, source_stream)` against `env`,
    /// forwarding matching events to their target streams while enforcing `max_hops`.
    pub async fn route_event(
        &self,
        namespace: &str,
        source_stream: &str,
        env: &CloudEventEnvelope,
    ) -> Vec<PipeForwardOutcome> {
        let ns = normalize_namespace(namespace);
        let candidates: Vec<EventPipeRule> = {
            let map = self.pipes.read().await;
            map.values()
                .filter(|r| r.enabled && r.namespace == ns && r.source_stream == source_stream)
                .cloned()
                .collect()
        };
        if candidates.is_empty() {
            return Vec::new();
        }

        let payload_json: Value = serde_json::from_slice(&env.payload)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&env.payload).into_owned()));

        let mut outcomes = Vec::new();
        for rule in candidates {
            // Anti-loop protection
            if env.hop_count >= rule.max_hops {
                continue;
            }
            if let Some(et_filter) = rule.event_type_filter.as_deref()
                && !matches_event_type(et_filter, &env.event_type)
            {
                continue;
            }
            if !rule
                .filters
                .iter()
                .all(|f| eval_field_filter(&payload_json, f))
            {
                continue;
            }

            if self
                .broker
                .get_stream(&ns, &rule.target_stream)
                .await
                .is_err()
            {
                let mut cfg = StreamConfig::new(&ns, &rule.target_stream);
                cfg.schemaless = true;
                let _ = self.broker.create_stream(cfg);
            }

            let derived_id = format!("pipe:{}:{}", rule.id, env.id);
            let mut headers = env.headers.clone();
            for (k, v) in &rule.add_headers {
                headers.insert(k.clone(), v.clone());
            }
            headers.insert("x-chaski-pipe-id".to_owned(), rule.id.clone());

            let derived = CloudEventEnvelope {
                id: derived_id.clone(),
                source: format!("chaski://pipe/{}", rule.id),
                event_type: rule
                    .override_event_type
                    .clone()
                    .unwrap_or_else(|| env.event_type.clone()),
                datacontenttype: env.datacontenttype.clone(),
                partition_key: env.partition_key.clone(),
                task_id: env.task_id.clone(),
                correlation_id: if env.correlation_id.is_empty() {
                    env.id.clone()
                } else {
                    env.correlation_id.clone()
                },
                causation_id: env.id.clone(),
                sender: env.sender.clone(),
                hop_count: env.hop_count.saturating_add(1),
                traceparent: env.traceparent.clone(),
                time_ns: now_ns(),
                headers,
                payload: env.payload.clone(),
                ..Default::default()
            };

            if let Ok(out) = self.broker.publish(&ns, &rule.target_stream, derived).await {
                if let Some(stored) = self.pipes.write().await.get_mut(&rule.id) {
                    stored.forwarded_count = stored.forwarded_count.saturating_add(1);
                }
                outcomes.push(PipeForwardOutcome {
                    pipe_id: rule.id,
                    target_stream: rule.target_stream,
                    derived_event_id: derived_id,
                    sequence: out.sequence,
                });
            }
        }
        outcomes
    }
}

fn matches_event_type(pattern: &str, actual: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        actual.starts_with(prefix)
    } else {
        actual == pattern
    }
}
