//! Scatter-Gather / Fan-In Barrier Coordinator for parallel multi-agent subtasks.
//!
//! Coordinates parallel worker agents sharing a `correlation_id`: collects partial
//! contributions until all `expected_sources` (or `expected_count`) arrive—or a deadline
//! expires—and automatically emits a single consolidated `gather.completed` (or
//! `gather.partial_timeout`) `CloudEvent` into `target_stream`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use bytes::Bytes;
use chaski_core::{Broker, BrokerError, BrokerResult, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use uuid::Uuid;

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

/// Thread-safe Scatter-Gather / Fan-In Barrier Coordinator.
pub struct GatherCoordinator {
    broker: Arc<Broker>,
    barriers: RwLock<HashMap<String, GatherBarrier>>,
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
            barriers: RwLock::new(HashMap::new()),
        }
    }

    /// Registers a new Scatter-Gather barrier.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if `correlation_id`, `target_stream`, or quorum is invalid.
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
        self.barriers.write().await.insert(id, barrier.clone());
        Ok(barrier)
    }

    /// Lists all gather barriers, optionally filtered by `namespace`.
    pub async fn list(&self, namespace: Option<&str>) -> Vec<GatherBarrier> {
        let map = self.barriers.read().await;
        let mut out: Vec<GatherBarrier> = map
            .values()
            .filter(|b| namespace.is_none_or(|ns| b.namespace == ns))
            .cloned()
            .collect();
        out.sort_by_key(|b| b.created_at_ns);
        out
    }

    /// Retrieves a gather barrier by ID.
    pub async fn get(&self, id: &str) -> Option<GatherBarrier> {
        self.barriers.read().await.get(id).cloned()
    }

    /// Records a worker contribution from `source`. When the barrier reaches quorum,
    /// transitions to `Completed` and emits `gather.completed` into `target_stream`.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the barrier is missing or already terminal.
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

        let (should_emit, mut snapshot) = {
            let mut map = self.barriers.write().await;
            let b = map.get_mut(gather_id).ok_or_else(|| {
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
            (done, b.clone())
        };

        if should_emit {
            let seq = self
                .emit_consolidated(&snapshot, "gather.completed")
                .await?;
            snapshot.emitted_sequence = Some(seq);
            if let Some(b) = self.barriers.write().await.get_mut(gather_id) {
                b.emitted_sequence = Some(seq);
            }
        }
        Ok(snapshot)
    }

    /// Evaluates deadlines at `current_ns`, resolving expired `Waiting` barriers.
    pub async fn sweep_timeouts(&self, current_ns: i64) -> Vec<GatherBarrier> {
        let expired: Vec<GatherBarrier> = {
            let mut map = self.barriers.write().await;
            let mut out = Vec::new();
            for b in map.values_mut() {
                if b.status == GatherStatus::Waiting
                    && b.deadline_ns.is_some_and(|dl| dl <= current_ns)
                {
                    b.status = if b.emit_partial_on_timeout {
                        GatherStatus::TimedOutPartial
                    } else {
                        GatherStatus::TimedOutFailed
                    };
                    out.push(b.clone());
                }
            }
            out
        };

        let mut resolved = Vec::with_capacity(expired.len());
        for mut b in expired {
            if b.status == GatherStatus::TimedOutPartial
                && let Ok(seq) = self.emit_consolidated(&b, "gather.partial_timeout").await
            {
                b.emitted_sequence = Some(seq);
                if let Some(stored) = self.barriers.write().await.get_mut(&b.id) {
                    stored.emitted_sequence = Some(seq);
                }
            }
            resolved.push(b);
        }
        resolved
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
            id: format!("gather-out-{}", barrier.id),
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
