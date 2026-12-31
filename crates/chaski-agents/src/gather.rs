//! Scatter-Gather / Fan-In Barrier Coordinator for parallel multi-agent subtasks.
//!
//! Coordinates parallel worker agents sharing a `correlation_id`: collects partial
//! contributions until all `expected_sources` (or `expected_count`) arrive—or a deadline
//! expires—and automatically emits a single consolidated `gather.completed` (or
//! `gather.partial_timeout`) `CloudEvent` into `target_stream`.
//!
//! Contributions are saved before they are acknowledged. A result that could not be stored, or a
//! deadline that passed while the broker was stopped, is handled by the next sweep. The ID of the
//! result is fixed, so it is stored once.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use chaski_core::{
    Broker, BrokerError, BrokerResult, Durable, Registry, normalize_namespace, now_ns,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::warn;
use uuid::Uuid;

use crate::saved::forget_finished;

/// Wait before a result that could not be stored is tried again.
const RETRY: Duration = Duration::from_secs(5);

/// Request to register a Scatter-Gather / Fan-In barrier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateGatherRequest {
    /// Optional caller-supplied gather ID; defaults to `gather-<UUIDv7>`.
    #[serde(default)]
    pub id: Option<String>,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Shared correlation ID linking scattered subtasks.
    pub correlation_id: String,
    /// Destination stream where the consolidated gather event will be published.
    pub target_stream: String,
    /// Optional list of named participant sources that must all contribute.
    #[serde(default)]
    pub expected_sources: Vec<String>,
    /// Expected number of distinct contributions (used when `expected_sources` is empty).
    #[serde(default)]
    pub expected_count: usize,
    /// Optional timeout in milliseconds (0 = no deadline).
    #[serde(default)]
    pub timeout_ms: u64,
    /// When `true`, emit a `gather.partial_timeout` event with whatever arrived so far.
    #[serde(default = "default_true")]
    pub emit_partial_on_timeout: bool,
}

const fn default_true() -> bool {
    true
}

/// Lifecycle state of a [`GatherBarrier`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatherStatus {
    /// Waiting for remaining contributions.
    Waiting,
    /// All expected contributions arrived and consolidated event was emitted.
    Completed,
    /// Deadline expired; partial results were emitted.
    TimedOutPartial,
    /// Deadline expired without emitting partial results.
    TimedOutFailed,
}

/// Materialized state of a Scatter-Gather / Fan-In barrier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatherBarrier {
    /// Unique gather barrier ID.
    pub id: String,
    /// Namespace.
    pub namespace: String,
    /// Shared correlation ID.
    pub correlation_id: String,
    /// Target stream for the consolidated result.
    pub target_stream: String,
    /// Named expected sources (if specified).
    pub expected_sources: Vec<String>,
    /// Minimum count of contributions required.
    pub expected_count: usize,
    /// Collected contributions keyed by source agent/worker ID.
    pub contributions: BTreeMap<String, Value>,
    /// Current barrier status.
    pub status: GatherStatus,
    /// Whether partial results are emitted on timeout.
    pub emit_partial_on_timeout: bool,
    /// Creation timestamp in nanoseconds.
    pub created_at_ns: i64,
    /// Optional deadline timestamp in nanoseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ns: Option<i64>,
    /// Sequence assigned on `target_stream` once emitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub emitted_sequence: Option<u64>,
}

impl GatherBarrier {
    /// The event that this barrier still has to store.
    fn owed(&self) -> Option<&'static str> {
        match self.status {
            _ if self.emitted_sequence.is_some() => None,
            GatherStatus::Completed => Some("gather.completed"),
            GatherStatus::TimedOutPartial => Some("gather.partial_timeout"),
            GatherStatus::Waiting | GatherStatus::TimedOutFailed => None,
        }
    }

    fn overdue(&self, now: i64) -> bool {
        self.status == GatherStatus::Waiting && self.deadline_ns.is_some_and(|at| at <= now)
    }

    /// When a barrier with nothing left to do was created.
    fn finished(&self) -> Option<i64> {
        (self.status != GatherStatus::Waiting && self.owed().is_none())
            .then_some(self.created_at_ns)
    }

    fn same_definition(&self, other: &Self) -> bool {
        let timeout = |b: &Self| b.deadline_ns.map(|at| at.saturating_sub(b.created_at_ns));
        self.namespace == other.namespace
            && self.correlation_id == other.correlation_id
            && self.target_stream == other.target_stream
            && self.expected_sources == other.expected_sources
            && self.expected_count == other.expected_count
            && self.emit_partial_on_timeout == other.emit_partial_on_timeout
            && timeout(self) == timeout(other)
    }
}

/// Thread-safe Scatter-Gather / Fan-In Barrier Coordinator.
pub struct GatherCoordinator {
    broker: Arc<Broker>,
    barriers: Registry<GatherBarrier>,
    /// When to try the results that could not be stored again.
    retries: Mutex<HashMap<String, Instant>>,
}

impl std::fmt::Debug for GatherCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatherCoordinator").finish_non_exhaustive()
    }
}

impl GatherCoordinator {
    /// Creates a new [`GatherCoordinator`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            barriers: Registry::default(),
            retries: Mutex::default(),
        }
    }

    /// Restores the barriers saved in `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved barriers cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.barriers = Registry::open(durable)?;
        Ok(self)
    }

    /// Registers a new Scatter-Gather barrier. An `id` that exists with the same definition
    /// returns the existing barrier.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if `correlation_id`, `target_stream`, or quorum is
    /// invalid, or if `id` belongs to another barrier. Also fails if it cannot be saved.
    pub async fn create(&self, req: CreateGatherRequest) -> BrokerResult<GatherBarrier> {
        if req.correlation_id.trim().is_empty() || req.target_stream.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "correlation_id and target_stream are required".to_owned(),
            ));
        }
        let expected_count = if req.expected_sources.is_empty() {
            req.expected_count
        } else {
            req.expected_sources.len()
        };
        if expected_count == 0 {
            return Err(BrokerError::InvalidArgument(
                "expected_sources or expected_count > 0 is required".to_owned(),
            ));
        }

        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("gather-{}", Uuid::now_v7()));
        let now = now_ns();
        let deadline_ns = (req.timeout_ms > 0).then(|| {
            let delta = i64::try_from(req.timeout_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
            now.saturating_add(delta)
        });

        let barrier = GatherBarrier {
            id: id.clone(),
            namespace: normalize_namespace(&req.namespace),
            correlation_id: req.correlation_id,
            target_stream: req.target_stream,
            expected_sources: req.expected_sources,
            expected_count,
            contributions: BTreeMap::new(),
            status: GatherStatus::Waiting,
            emit_partial_on_timeout: req.emit_partial_on_timeout,
            created_at_ns: now,
            deadline_ns,
            emitted_sequence: None,
        };
        self.barriers
            .change(|all| {
                if let Some(existing) = all.get(&id) {
                    return if existing.same_definition(&barrier) {
                        Ok(existing.clone())
                    } else {
                        Err(BrokerError::InvalidArgument(format!(
                            "gather '{id}' already exists with another definition"
                        )))
                    };
                }
                forget_finished(all, GatherBarrier::finished);
                all.insert(id, barrier.clone());
                Ok(barrier)
            })
            .await
    }

    /// Lists all gather barriers, optionally filtered by `namespace`.
    #[must_use]
    pub fn list(&self, namespace: Option<&str>) -> Vec<GatherBarrier> {
        let mut out = self.select(|b| namespace.is_none_or(|ns| b.namespace == ns));
        out.sort_by_key(|b| b.created_at_ns);
        out
    }

    /// Retrieves a gather barrier by ID.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<GatherBarrier> {
        self.barriers.get(id)
    }

    fn select(&self, wanted: impl Fn(&GatherBarrier) -> bool) -> Vec<GatherBarrier> {
        self.barriers
            .read(|all| all.values().filter(|b| wanted(b)).cloned().collect())
    }

    /// Records a worker contribution from `source`. When the barrier reaches quorum,
    /// transitions to `Completed` and emits `gather.completed` into `target_stream`. If the event
    /// cannot be stored now, `emitted_sequence` stays empty and it is tried again later. A barrier
    /// that is no longer waiting is returned unchanged.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the barrier is missing. Also fails if the
    /// contribution cannot be saved.
    pub async fn contribute(
        &self,
        gather_id: &str,
        source: impl Into<String>,
        payload: Value,
    ) -> BrokerResult<GatherBarrier> {
        let source = source.into();
        if source.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "contribution source must not be empty".to_owned(),
            ));
        }

        let barrier = self
            .barriers
            .change(|all| {
                let b = all.get_mut(gather_id).ok_or_else(|| {
                    BrokerError::InvalidArgument(format!("gather '{gather_id}' not found"))
                })?;
                if b.status != GatherStatus::Waiting {
                    return Ok(b.clone());
                }
                b.contributions.insert(source, payload);
                let done = if b.expected_sources.is_empty() {
                    b.contributions.len() >= b.expected_count
                } else {
                    b.expected_sources
                        .iter()
                        .all(|s| b.contributions.contains_key(s))
                };
                if done {
                    b.status = GatherStatus::Completed;
                }
                Ok(b.clone())
            })
            .await?;
        Ok(self.settle(barrier).await)
    }

    /// Resolves the `Waiting` barriers whose deadline passed before `current_ns`, and stores the
    /// results that are still missing. Returns the barriers that this call resolved. Does nothing
    /// on a member that is not the leader.
    pub async fn sweep_timeouts(&self, current_ns: i64) -> Vec<GatherBarrier> {
        if !self.broker.accepts_writes() {
            return Vec::new();
        }
        let owed = self.select(|b| b.owed().is_some());
        for barrier in owed {
            if self.may_try(&barrier.id) {
                self.settle(barrier).await;
            }
        }

        if self.select(|b| b.overdue(current_ns)).is_empty() {
            return Vec::new();
        }
        let expired = self
            .barriers
            .change(|all| {
                let mut out = Vec::new();
                for b in all.values_mut().filter(|b| b.overdue(current_ns)) {
                    b.status = if b.emit_partial_on_timeout {
                        GatherStatus::TimedOutPartial
                    } else {
                        GatherStatus::TimedOutFailed
                    };
                    out.push(b.clone());
                }
                Ok(out)
            })
            .await;
        let expired = match expired {
            Ok(expired) => expired,
            Err(err) => {
                warn!(error = %err, "could not save the timeouts of gather barriers");
                return Vec::new();
            }
        };
        let mut resolved = Vec::with_capacity(expired.len());
        for barrier in expired {
            resolved.push(self.settle(barrier).await);
        }
        resolved
    }

    fn may_try(&self, id: &str) -> bool {
        let retries = self.retries.lock().unwrap_or_else(PoisonError::into_inner);
        retries.get(id).is_none_or(|at| *at <= Instant::now())
    }

    /// Stores the event that `barrier` owes, if any, and notes its sequence.
    async fn settle(&self, mut barrier: GatherBarrier) -> GatherBarrier {
        let Some(event_type) = barrier.owed() else {
            return barrier;
        };
        let stored = match self.emit_consolidated(&barrier, event_type).await {
            Ok(sequence) => {
                barrier.emitted_sequence = Some(sequence);
                self.barriers
                    .change(|all| {
                        if let Some(b) = all.get_mut(&barrier.id) {
                            b.emitted_sequence = Some(sequence);
                        }
                        Ok(())
                    })
                    .await
            }
            Err(err) => Err(err),
        };
        let mut retries = self.retries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Err(err) = stored {
            warn!(gather = %barrier.id, error = %err, "could not store the result of a gather barrier");
            retries.insert(barrier.id.clone(), Instant::now() + RETRY);
        } else {
            retries.remove(&barrier.id);
        }
        drop(retries);
        barrier
    }

    async fn emit_consolidated(
        &self,
        barrier: &GatherBarrier,
        event_type: &str,
    ) -> BrokerResult<u64> {
        if self
            .broker
            .get_stream(&barrier.namespace, &barrier.target_stream)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(&barrier.namespace, &barrier.target_stream);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }
        let missing: Vec<&String> = barrier
            .expected_sources
            .iter()
            .filter(|s| !barrier.contributions.contains_key(*s))
            .collect();
        let body = json!({
            "gather_id": barrier.id,
            "correlation_id": barrier.correlation_id,
            "status": barrier.status,
            "received_count": barrier.contributions.len(),
            "expected_count": barrier.expected_count,
            "missing_sources": missing,
            "results": barrier.contributions,
        });
        let payload =
            serde_json::to_vec(&body).map_err(|e| BrokerError::InvalidArgument(e.to_string()))?;
        let env = CloudEventEnvelope {
            // A barrier ID can be used again after the finished barrier was forgotten.
            id: format!("gather-out-{}-{}", barrier.id, barrier.created_at_ns),
            source: "chaski://gather-coordinator".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: barrier.correlation_id.clone(),
            correlation_id: barrier.correlation_id.clone(),
            sender: "system:gather".to_owned(),
            time_ns: now_ns(),
            payload: Bytes::from(payload),
            ..Default::default()
        };
        let out = self
            .broker
            .publish(&barrier.namespace, &barrier.target_stream, env)
            .await?;
        Ok(out.sequence)
    }
}
