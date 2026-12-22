//! Event Coalescing, Debouncing & Windowed Micro-Batching Engine.
//!
//! Implements the **Funnel -> Partition -> Pre-LLM Noise Filter -> Structured Coalesced Batch**
//! pattern: high-frequency raw events are partitioned by key, irrelevant noise events are
//! filtered out deterministically, and valid events within a count/time/debounce window are
//! merged into a single structured JSON envelope `{ window_id, key, count, dropped_noise, items }`
//! before waking downstream AI agents.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::broker::Broker;
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};
use crate::query::{FieldFilter, eval_field_filter};

/// Request to create a coalescing/debouncing micro-batch window over a stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWindowRequest {
    /// Optional caller-supplied window ID; defaults to `win-<UUIDv7>`.
    #[serde(default)]
    pub id: Option<String>,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream to ingest raw events from.
    pub source_stream: String,
    /// Target stream to publish coalesced structured batches into.
    pub target_stream: String,
    /// `CloudEvents` `type` for emitted batches (defaults to `"chaski.window.flushed"`).
    #[serde(default = "default_output_event_type")]
    pub output_event_type: String,
    /// Optional `event_type` matcher (exact or trailing wildcard e.g. `"sensor.*"`).
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Pre-LLM noise filters (JSON payload predicates, logical AND). Non-matching events are dropped.
    #[serde(default)]
    pub filters: Vec<FieldFilter>,
    /// Optional dotted JSON field used to deduplicate items within the same window (last-write-wins).
    #[serde(default)]
    pub dedup_by_field: Option<String>,
    /// Flush a partition bucket immediately once it reaches `max_items` valid events (default `10`).
    #[serde(default = "default_max_items")]
    pub max_items: usize,
    /// Time window duration in milliseconds (default `5000`).
    #[serde(default = "default_window_ms")]
    pub window_ms: u64,
    /// When `true`, resets the flush timer on each valid event (debounce / quiet-period mode).
    #[serde(default)]
    pub debounce: bool,
}

fn default_output_event_type() -> String {
    "chaski.window.flushed".to_owned()
}

const fn default_max_items() -> usize {
    10
}

const fn default_window_ms() -> u64 {
    5_000
}

/// Public view of a registered coalescing window rule and its live counters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoalescingWindowRule {
    /// Unique window ID.
    pub id: String,
    /// Namespace.
    pub namespace: String,
    /// Source stream.
    pub source_stream: String,
    /// Target stream.
    pub target_stream: String,
    /// Emitted batch `event_type`.
    pub output_event_type: String,
    /// Optional `event_type` filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_type_filter: Option<String>,
    /// Pre-LLM noise filters.
    pub filters: Vec<FieldFilter>,
    /// Optional intra-window dedup field.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedup_by_field: Option<String>,
    /// Count flush threshold.
    pub max_items: usize,
    /// Time/debounce flush interval in milliseconds.
    pub window_ms: u64,
    /// Debounce mode flag.
    pub debounce: bool,
    /// Cumulative valid events accepted.
    pub accepted_count: u64,
    /// Cumulative noise events filtered out.
    pub dropped_noise_count: u64,
    /// Cumulative coalesced batches emitted.
    pub flushed_batches_count: u64,
    /// Currently buffered items across all partition keys.
    pub pending_items: usize,
}

/// Receipt emitted when a coalesced batch is flushed to `target_stream`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushedBatch {
    /// Window ID.
    pub window_id: String,
    /// Partition/correlation key of this bucket.
    pub key: String,
    /// Target stream name.
    pub target_stream: String,
    /// Number of valid items included in this batch.
    pub item_count: usize,
    /// Number of noise events dropped for this key during the window.
    pub dropped_noise: u64,
    /// Number of intra-window duplicates collapsed.
    pub deduplicated: u64,
    /// Assigned log sequence on `target_stream`.
    pub sequence: u64,
}

#[derive(Debug, Clone)]
struct PartitionBucket {
    items: Vec<(String, Value)>, // (event_id, payload)
    dedup_keys: Vec<Option<String>>,
    dropped_noise: u64,
    deduplicated: u64,
    flush_at_ns: i64,
    last_traceparent: String,
    last_correlation_id: String,
}

#[derive(Debug)]
struct WindowState {
    rule: CoalescingWindowRule,
    buckets: HashMap<String, PartitionBucket>,
}

/// Thread-safe Event Coalescing, Debouncing & Micro-Batching Engine.
pub struct CoalescingWindowEngine {
    broker: Arc<Broker>,
    windows: RwLock<HashMap<String, WindowState>>,
}

impl std::fmt::Debug for CoalescingWindowEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoalescingWindowEngine")
            .finish_non_exhaustive()
    }
}

impl CoalescingWindowEngine {
    /// Creates a new [`CoalescingWindowEngine`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            windows: RwLock::new(HashMap::new()),
        }
    }

    /// Registers a new coalescing/debouncing window rule.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if streams are empty or identical.
    pub async fn create(&self, req: CreateWindowRequest) -> BrokerResult<CoalescingWindowRule> {
        if req.source_stream.trim().is_empty() || req.target_stream.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "source_stream and target_stream must not be empty".to_owned(),
            ));
        }
        if req.source_stream == req.target_stream {
            return Err(BrokerError::InvalidArgument(
                "source_stream and target_stream must differ".to_owned(),
            ));
        }
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("win-{}", Uuid::now_v7()));
        let rule = CoalescingWindowRule {
            id: id.clone(),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            target_stream: req.target_stream,
            output_event_type: if req.output_event_type.trim().is_empty() {
                default_output_event_type()
            } else {
                req.output_event_type
            },
            event_type_filter: req.event_type_filter,
            filters: req.filters,
            dedup_by_field: req.dedup_by_field,
            max_items: req.max_items.max(1),
            window_ms: req.window_ms.max(10),
            debounce: req.debounce,
            accepted_count: 0,
            dropped_noise_count: 0,
            flushed_batches_count: 0,
            pending_items: 0,
        };
        self.windows.write().await.insert(
            id,
            WindowState {
                rule: rule.clone(),
                buckets: HashMap::new(),
            },
        );
        Ok(rule)
    }

    /// Lists all registered windows, optionally filtered by `namespace`.
    pub async fn list(&self, namespace: Option<&str>) -> Vec<CoalescingWindowRule> {
        let map = self.windows.read().await;
        let mut out: Vec<CoalescingWindowRule> = map
            .values()
            .filter(|w| namespace.is_none_or(|ns| w.rule.namespace == ns))
            .map(|w| {
                let mut r = w.rule.clone();
                r.pending_items = w.buckets.values().map(|b| b.items.len()).sum();
                r
            })
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a window rule by ID.
    pub async fn delete(&self, id: &str) -> bool {
        self.windows.write().await.remove(id).is_some()
    }

    /// Ingests one raw event from `(namespace, source_stream)` into all matching windows,
    /// filtering noise and immediately flushing any partition bucket that hits `max_items`.
    pub async fn ingest_event(
        &self,
        namespace: &str,
        source_stream: &str,
        env: &CloudEventEnvelope,
    ) -> Vec<FlushedBatch> {
        let ns = normalize_namespace(namespace);
        let payload_json: Value = serde_json::from_slice(&env.payload)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&env.payload).into_owned()));
        let key = if !env.partition_key.is_empty() {
            env.partition_key.clone()
        } else if !env.correlation_id.is_empty() {
            env.correlation_id.clone()
        } else {
            "_default".to_owned()
        };
        let now = now_ns();

        let ready_to_flush: Vec<(CoalescingWindowRule, String, PartitionBucket)> = {
            let mut map = self.windows.write().await;
            let mut ready = Vec::new();
            for st in map.values_mut() {
                if st.rule.namespace != ns || st.rule.source_stream != source_stream {
                    continue;
                }
                let window_ns =
                    i64::try_from(st.rule.window_ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);

                // Pre-LLM noise filter (red cubes dropped!)
                let type_ok = st
                    .rule
                    .event_type_filter
                    .as_deref()
                    .is_none_or(|pat| matches_event_type(pat, &env.event_type));
                let filters_ok = st
                    .rule
                    .filters
                    .iter()
                    .all(|f| eval_field_filter(&payload_json, f));

                let bucket = st
                    .buckets
                    .entry(key.clone())
                    .or_insert_with(|| PartitionBucket {
                        items: Vec::new(),
                        dedup_keys: Vec::new(),
                        dropped_noise: 0,
                        deduplicated: 0,
                        flush_at_ns: now.saturating_add(window_ns),
                        last_traceparent: String::new(),
                        last_correlation_id: String::new(),
                    });

                if !type_ok || !filters_ok {
                    bucket.dropped_noise = bucket.dropped_noise.saturating_add(1);
                    st.rule.dropped_noise_count = st.rule.dropped_noise_count.saturating_add(1);
                    continue;
                }

                // Valid green cube!
                st.rule.accepted_count = st.rule.accepted_count.saturating_add(1);
                if st.rule.debounce {
                    bucket.flush_at_ns = now.saturating_add(window_ns);
                }
                if !env.traceparent.is_empty() {
                    bucket.last_traceparent.clone_from(&env.traceparent);
                }
                if !env.correlation_id.is_empty() {
                    bucket.last_correlation_id.clone_from(&env.correlation_id);
                }

                // Optional intra-window deduplication (last-write-wins)
                let dedup_key = st
                    .rule
                    .dedup_by_field
                    .as_deref()
                    .and_then(|path| resolve_simple_path(&payload_json, path));
                if let Some(dk) = &dedup_key
                    && let Some(pos) = bucket
                        .dedup_keys
                        .iter()
                        .position(|existing| existing.as_deref() == Some(dk.as_str()))
                {
                    bucket.items[pos] = (env.id.clone(), payload_json.clone());
                    bucket.deduplicated = bucket.deduplicated.saturating_add(1);
                } else {
                    bucket.items.push((env.id.clone(), payload_json.clone()));
                    bucket.dedup_keys.push(dedup_key);
                }

                if bucket.items.len() >= st.rule.max_items
                    && let Some(popped) = st.buckets.remove(&key)
                {
                    st.rule.flushed_batches_count = st.rule.flushed_batches_count.saturating_add(1);
                    ready.push((st.rule.clone(), key.clone(), popped));
                }
            }
            ready
        };

        self.publish_batches(ready_to_flush).await
    }

    /// Flushes all partition buckets whose time/debounce deadline has expired at `current_ns`.
    pub async fn tick_flush(&self, current_ns: i64) -> Vec<FlushedBatch> {
        // A clustered follower cannot publish. Keep the state for the leader.
        if !self.broker.accepts_writes() {
            return Vec::new();
        }
        let expired: Vec<(CoalescingWindowRule, String, PartitionBucket)> = {
            let mut map = self.windows.write().await;
            let mut due = Vec::new();
            for st in map.values_mut() {
                let expired_keys: Vec<String> = st
                    .buckets
                    .iter()
                    .filter(|(_, b)| b.flush_at_ns <= current_ns)
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in expired_keys {
                    if let Some(b) = st.buckets.remove(&k)
                        && !b.items.is_empty()
                    {
                        st.rule.flushed_batches_count =
                            st.rule.flushed_batches_count.saturating_add(1);
                        due.push((st.rule.clone(), k, b));
                    }
                }
            }
            due
        };

        self.publish_batches(expired).await
    }

    /// Manually flushes all non-empty buckets for window `id`.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if window `id` does not exist.
    pub async fn flush_window(&self, id: &str) -> BrokerResult<Vec<FlushedBatch>> {
        let ready: Vec<(CoalescingWindowRule, String, PartitionBucket)> = {
            let mut map = self.windows.write().await;
            let st = map
                .get_mut(id)
                .ok_or_else(|| BrokerError::InvalidArgument(format!("window '{id}' not found")))?;
            let keys: Vec<String> = st.buckets.keys().cloned().collect();
            let mut out = Vec::new();
            for k in keys {
                if let Some(b) = st.buckets.remove(&k)
                    && !b.items.is_empty()
                {
                    st.rule.flushed_batches_count = st.rule.flushed_batches_count.saturating_add(1);
                    out.push((st.rule.clone(), k, b));
                }
            }
            out
        };
        Ok(self.publish_batches(ready).await)
    }

    async fn publish_batches(
        &self,
        batches: Vec<(CoalescingWindowRule, String, PartitionBucket)>,
    ) -> Vec<FlushedBatch> {
        let mut flushed = Vec::with_capacity(batches.len());
        for (rule, key, bucket) in batches {
            if self
                .broker
                .get_stream(&rule.namespace, &rule.target_stream)
                .await
                .is_err()
            {
                let mut cfg = StreamConfig::new(&rule.namespace, &rule.target_stream);
                cfg.schemaless = true;
                let _ = self.broker.create_stream(cfg);
            }

            let event_ids: Vec<String> = bucket.items.iter().map(|(id, _)| id.clone()).collect();
            let items: Vec<Value> = bucket.items.into_iter().map(|(_, v)| v).collect();
            let item_count = items.len();

            let body = json!({
                "window_id": rule.id,
                "key": key,
                "count": item_count,
                "dropped_noise": bucket.dropped_noise,
                "deduplicated": bucket.deduplicated,
                "event_ids": event_ids,
                "items": items,
            });
            let payload_bytes = serde_json::to_vec(&body).unwrap_or_default();
            let env = CloudEventEnvelope {
                id: format!("batch-{}-{}", rule.id, Uuid::now_v7()),
                source: format!("chaski://window/{}", rule.id),
                event_type: rule.output_event_type.clone(),
                datacontenttype: "application/json".to_owned(),
                partition_key: key.clone(),
                correlation_id: if bucket.last_correlation_id.is_empty() {
                    key.clone()
                } else {
                    bucket.last_correlation_id
                },
                sender: "system:window".to_owned(),
                traceparent: bucket.last_traceparent,
                time_ns: now_ns(),
                payload: Bytes::from(payload_bytes),
                ..Default::default()
            };

            if let Ok(out) = self
                .broker
                .publish(&rule.namespace, &rule.target_stream, env)
                .await
            {
                flushed.push(FlushedBatch {
                    window_id: rule.id,
                    key,
                    target_stream: rule.target_stream,
                    item_count,
                    dropped_noise: bucket.dropped_noise,
                    deduplicated: bucket.deduplicated,
                    sequence: out.sequence,
                });
            }
        }
        flushed
    }
}

fn matches_event_type(pattern: &str, actual: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        actual.starts_with(prefix)
    } else {
        actual == pattern
    }
}

fn resolve_simple_path(root: &Value, raw_path: &str) -> Option<String> {
    let trimmed = raw_path.strip_prefix("payload.").unwrap_or(raw_path);
    let mut cur = root;
    for part in trimmed.split('.').filter(|p| !p.is_empty()) {
        cur = cur.get(part)?;
    }
    match cur {
        Value::String(s) => Some(s.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}
