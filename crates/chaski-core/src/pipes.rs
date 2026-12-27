//! Declarative Stream-to-Stream Event Pipes & Routing Rules.
//!
//! Routes events from a `source_stream` to one or more `target_stream`s based on
//! `event_type` filters (exact or prefix wildcard like `"billing.*"`) and JSON payload
//! predicates ([`FieldFilter`]), while preserving `causation_id`, `correlation_id`,
//! `traceparent`, deterministic derived IDs, and anti-loop `max_hops` enforcement.
//!
//! A pipe reads the log of its source stream, so it sees every event, whoever published it. The
//! consumer group `pipe:<id>` keeps its position.

use std::collections::BTreeMap;
use std::sync::Arc;

use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::broker::Broker;
use crate::durable::Durable;
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::BrokerResult;
use crate::forward::{Progress, Rule, Rules, matches_event_type};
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
    /// How the pipe gets on.
    #[serde(flatten)]
    pub progress: Progress,
}

/// Thread-safe declarative stream-to-stream Event Pipe engine.
pub struct EventPipeEngine {
    pipes: Arc<Rules<EventPipeRule>>,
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
            pipes: Arc::new(Rules::new(broker)),
        }
    }

    /// Restores the pipes saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`](crate::BrokerError::ControlPlane) if saved pipes cannot be read.
    pub fn with_durable(self, durable: Durable) -> BrokerResult<Self> {
        let pipes = Rules::new(Arc::clone(self.pipes.broker())).with_durable(durable)?;
        Ok(Self {
            pipes: Arc::new(pipes),
        })
    }

    /// Starts to forward events, until the engine is dropped. Call it once.
    pub fn start(&self) {
        self.pipes.start();
    }

    /// Registers a new declarative event pipe. It forwards the events stored from now on.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`](crate::BrokerError::InvalidArgument) if streams are empty or form a direct self-loop.
    pub async fn create(&self, req: CreatePipeRequest) -> BrokerResult<EventPipeRule> {
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("pipe-{}", Uuid::now_v7()));
        let rule = EventPipeRule {
            id,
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
            progress: Progress::default(),
        };
        self.pipes.create(rule).await
    }

    /// Lists all registered pipes, optionally filtered by `namespace`.
    #[must_use]
    pub fn list(&self, namespace: Option<&str>) -> Vec<EventPipeRule> {
        self.pipes.list(namespace)
    }

    /// Deletes a pipe by ID, returning `true` if it existed.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`](crate::BrokerError::ControlPlane) if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        self.pipes.delete(id).await
    }
}

impl EventPipeRule {
    /// The copy of `env` for the target stream, if it matches.
    fn copy(&self, env: CloudEventEnvelope) -> Option<CloudEventEnvelope> {
        // Anti-loop protection
        if env.hop_count >= self.max_hops {
            return None;
        }
        if !matches_event_type(self.event_type_filter.as_deref(), &env.event_type) {
            return None;
        }
        if !self.filters.is_empty() {
            let payload: Value = serde_json::from_slice(&env.payload).unwrap_or_else(|_| {
                Value::String(String::from_utf8_lossy(&env.payload).into_owned())
            });
            if !self.filters.iter().all(|f| eval_field_filter(&payload, f)) {
                return None;
            }
        }
        let mut headers = env.headers;
        headers.extend(self.add_headers.clone());
        headers.insert("x-chaski-pipe-id".to_owned(), self.id.clone());
        Some(CloudEventEnvelope {
            // The same event has the same ID each time, so the broker recognizes a repetition.
            id: format!("{}:{}", self.name(), env.id),
            source: format!("chaski://pipe/{}", self.id),
            event_type: self.override_event_type.clone().unwrap_or(env.event_type),
            datacontenttype: env.datacontenttype,
            partition_key: env.partition_key,
            task_id: env.task_id,
            correlation_id: if env.correlation_id.is_empty() {
                env.id.clone()
            } else {
                env.correlation_id
            },
            causation_id: env.id,
            sender: env.sender,
            hop_count: env.hop_count.saturating_add(1),
            traceparent: env.traceparent,
            time_ns: now_ns(),
            headers,
            payload: env.payload,
            ..Default::default()
        })
    }
}

impl Rule for EventPipeRule {
    const KIND: &'static str = "pipe";

    fn id(&self) -> &str {
        &self.id
    }

    fn namespace(&self) -> &str {
        &self.namespace
    }

    fn source_stream(&self) -> &str {
        &self.source_stream
    }

    fn target_stream(&self) -> &str {
        &self.target_stream
    }

    fn results(&self, event: CloudEventEnvelope) -> Vec<CloudEventEnvelope> {
        if self.enabled {
            self.copy(event).into_iter().collect()
        } else {
            Vec::new()
        }
    }

    fn count(&mut self, _events: u64, results: u64) {
        self.forwarded_count = self.forwarded_count.saturating_add(results);
    }

    fn progress(&mut self) -> &mut Progress {
        &mut self.progress
    }
}
