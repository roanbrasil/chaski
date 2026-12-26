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
use std::sync::{Arc, OnceLock};

use chaski_log::StreamId;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::broker::Broker;
use crate::durable::{Durable, Registry};
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};
use crate::query::{FieldFilter, eval_field_filter};
use crate::runner::{self, Failure, Pass, Source, Worker};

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
    /// Events that the target stream can never accept. They are in the dead letters of the source.
    #[serde(default)]
    pub rejected_count: u64,
    /// Events that retention removed before the pipe read them, or that it cannot read.
    #[serde(default)]
    pub missed_count: u64,
    /// Why the pipe is waiting to try an event again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// `false` for a pipe of a version that did not keep a position. It starts with new events.
    #[serde(default)]
    pub has_position: bool,
}

/// Thread-safe declarative stream-to-stream Event Pipe engine.
pub struct EventPipeEngine {
    broker: Arc<Broker>,
    pipes: Registry<EventPipeRule>,
    created: Arc<Notify>,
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
            pipes: Registry::default(),
            created: Arc::default(),
        }
    }

    /// Restores the pipes saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved pipes cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.pipes = Registry::open(durable)?;
        Ok(self)
    }

    /// Starts to forward events, until the engine is dropped. Call it once.
    pub fn start(self: &Arc<Self>) {
        runner::supervise(
            self,
            Arc::clone(&self.created),
            |engine| engine.pipes.read(|pipes| pipes.keys().cloned().collect()),
            |engine, id| Pipe {
                engine,
                id,
                rule: OnceLock::new(),
            },
        );
    }

    /// Registers a new declarative event pipe. It forwards the events stored from now on.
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
        self.broker.ready_leader().await?;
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
            rejected_count: 0,
            missed_count: 0,
            last_error: None,
            has_position: true,
        };
        // A pipe that replaces one of the same source goes on where that one stopped.
        let source = rule.source();
        let goes_on = self
            .pipes
            .get(&id)
            .is_some_and(|old| old.has_position && old.source().stream == source.stream);
        if !goes_on {
            self.broker.start_at_end(&source).await?;
        }
        self.pipes
            .change(|pipes| Ok(pipes.insert(id, rule.clone())))
            .await?;
        self.created.notify_one();
        Ok(rule)
    }

    /// Lists all registered pipes, optionally filtered by `namespace`.
    pub fn list(&self, namespace: Option<&str>) -> Vec<EventPipeRule> {
        let mut out = self.select(|p| namespace.is_none_or(|ns| p.namespace == ns));
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a pipe by ID, returning `true` if it existed.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        self.pipes
            .change(|pipes| Ok(pipes.remove(id).is_some()))
            .await
    }

    fn select(&self, keep: impl Fn(&EventPipeRule) -> bool) -> Vec<EventPipeRule> {
        self.pipes
            .read(|pipes| pipes.values().filter(|p| keep(p)).cloned().collect())
    }
}

impl EventPipeRule {
    /// The copy of `env` for the target stream, if it matches.
    fn copy(&self, env: CloudEventEnvelope) -> Option<CloudEventEnvelope> {
        // Anti-loop protection
        if env.hop_count >= self.max_hops {
            return None;
        }
        if let Some(filter) = self.event_type_filter.as_deref()
            && !matches_event_type(filter, &env.event_type)
        {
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
            id: format!("pipe:{}:{}", self.id, env.id),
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

    fn source(&self) -> Source {
        Source {
            stream: StreamId::new(&self.namespace, &self.source_stream),
            group: format!("pipe:{}", self.id),
        }
    }
}

/// One pass of a pipe.
struct Pipe {
    engine: Arc<EventPipeEngine>,
    id: String,
    /// The rule of this pass. A new rule counts from the next one.
    rule: OnceLock<EventPipeRule>,
}

#[async_trait::async_trait]
impl Worker for Pipe {
    fn broker(&self) -> &Arc<Broker> {
        &self.engine.broker
    }

    async fn source(&self) -> BrokerResult<Option<Source>> {
        let pipes = &self.engine.pipes;
        let Some(rule) = pipes.get(&self.id) else {
            return Ok(None);
        };
        let source = rule.source();
        if !rule.has_position && self.broker().accepts_writes() {
            self.broker().start_at_end(&source).await?;
            pipes
                .change(|pipes| {
                    if let Some(rule) = pipes.get_mut(&self.id) {
                        rule.has_position = true;
                    }
                    Ok(())
                })
                .await?;
        }
        let _ = self.rule.set(rule);
        Ok(Some(source))
    }

    async fn work(&self, events: Vec<CloudEventEnvelope>) -> Result<(), (usize, Failure)> {
        let Some(rule) = self.rule.get().filter(|r| r.enabled) else {
            return Ok(());
        };
        let copies = events.into_iter().enumerate();
        let (places, copies): (Vec<_>, Vec<_>) = copies
            .filter_map(|(place, event)| Some((place, rule.copy(event)?)))
            .unzip();
        let Some(first) = places.first() else {
            return Ok(());
        };
        let (ns, target) = (&rule.namespace, &rule.target_stream);
        if let Err(err) = self.broker().ensure_stream(ns, target).await {
            return Err((*first, err.into()));
        }
        let stored = self.broker().publish_batch(ns, target, copies).await;
        let new = stored.confirmed.iter().filter(|c| !c.deduplicated).count() as u64;
        if new > 0 {
            self.engine.pipes.note(&self.id, |rule| {
                rule.forwarded_count = rule.forwarded_count.saturating_add(new);
            });
        }
        match stored.error {
            None => Ok(()),
            Some(err) => {
                let failed = stored.confirmed.len().min(places.len() - 1);
                Err((places[failed], err.into()))
            }
        }
    }

    fn finished(&self, pass: Result<&Pass, &BrokerError>) {
        let (rejected, missed, failed) = match pass {
            Ok(pass) => (pass.rejected, pass.missed, pass.failed.clone()),
            Err(err) => (0, 0, Some(err.to_string())),
        };
        let known = self.engine.pipes.get(&self.id).and_then(|r| r.last_error);
        if rejected == 0 && missed == 0 && failed == known {
            return;
        }
        self.engine.pipes.note(&self.id, |rule| {
            rule.rejected_count = rule.rejected_count.saturating_add(rejected);
            rule.missed_count = rule.missed_count.saturating_add(missed);
            rule.last_error = failed;
        });
    }
}

fn matches_event_type(pattern: &str, actual: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        actual.starts_with(prefix)
    } else {
        actual == pattern
    }
}
