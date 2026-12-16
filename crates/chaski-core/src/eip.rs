//! Enterprise Integration Patterns (`#161`, `#162`):
//! - **Wire Tap (Shadow Mirroring)**: silently copy `100%` or `sample_rate` of events from a
//!   source stream to a shadow/audit/eval stream without affecting production consumers.
//! - **Message Splitter**: explode a batch/document event's JSON array field into $N$ child
//!   events stamped with shared `correlation_id`, `x-chaski-split-index`, and `x-chaski-split-total`.
//! - **Priority Channel with Anti-Starvation Aging**: priority-ordered dispatch (`1..=10`) whose
//!   effective priority grows with age so lower-priority tasks never starve under high load.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use twox_hash::XxHash3_64;
use uuid::Uuid;

use crate::broker::Broker;
use crate::envelope::{normalize_namespace, now_ns};

// ---------------------------------------------------------------------------
// 1. Wire Tap (Shadow Mirroring)
// ---------------------------------------------------------------------------

/// Request to create a declarative Wire Tap (shadow mirror) rule.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateWireTapRequest {
    /// Optional rule ID (auto-generated if omitted).
    #[serde(default)]
    pub id: String,
    /// Source namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream to tap.
    pub source_stream: String,
    /// Shadow destination stream receiving mirrored events.
    pub tap_stream: String,
    /// Optional `event_type` filter (exact or wildcard prefix `"order.*"`).
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Deterministic sampling rate in `0.0..=1.0` (defaults to `1.0` = 100% mirror).
    #[serde(default = "default_sample_rate")]
    pub sample_rate: f64,
}

const fn default_sample_rate() -> f64 {
    1.0
}

/// Active Wire Tap rule and live telemetry.
#[derive(Debug, Clone, Serialize)]
pub struct WireTapRule {
    /// Rule identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Source stream.
    pub source_stream: String,
    /// Shadow destination stream.
    pub tap_stream: String,
    /// Optional `event_type` filter.
    pub event_type_filter: Option<String>,
    /// Sampling rate (`0.0..=1.0`).
    pub sample_rate: f64,
    /// Cumulative mirrored events.
    pub tapped_count: u64,
}

/// Engine managing silent shadow-mirroring Wire Tap rules.
#[derive(Debug)]
pub struct WireTapEngine {
    broker: Arc<Broker>,
    rules: RwLock<HashMap<String, WireTapRule>>,
    seq: AtomicU64,
}

impl WireTapEngine {
    /// Creates a new [`WireTapEngine`].
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            rules: RwLock::new(HashMap::new()),
            seq: AtomicU64::new(1),
        }
    }

    /// Registers a new Wire Tap rule.
    ///
    /// # Errors
    /// Returns an error message if stream names are empty or identical.
    pub async fn create(&self, req: CreateWireTapRequest) -> Result<WireTapRule, String> {
        if req.source_stream.trim().is_empty() || req.tap_stream.trim().is_empty() {
            return Err("source_stream and tap_stream must not be empty".to_owned());
        }
        if req.source_stream == req.tap_stream {
            return Err("tap_stream must differ from source_stream".to_owned());
        }
        let id = if req.id.trim().is_empty() {
            format!("wt-{}", self.seq.fetch_add(1, Ordering::Relaxed))
        } else {
            req.id.trim().to_owned()
        };
        let rule = WireTapRule {
            id: id.clone(),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            tap_stream: req.tap_stream,
            event_type_filter: req.event_type_filter.filter(|s| !s.trim().is_empty()),
            sample_rate: req.sample_rate.clamp(0.0, 1.0),
            tapped_count: 0,
        };
        self.rules.write().await.insert(id, rule.clone());
        Ok(rule)
    }

    /// Lists all Wire Tap rules sorted by `id`.
    pub async fn list(&self) -> Vec<WireTapRule> {
        let mut out: Vec<WireTapRule> = self.rules.read().await.values().cloned().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a Wire Tap rule by `id`.
    pub async fn delete(&self, id: &str) -> bool {
        self.rules.write().await.remove(id).is_some()
    }

    /// Mirrors `env` to all matching shadow tap streams (respecting deterministic `sample_rate`).
    pub async fn tap_event(&self, namespace: &str, stream: &str, env: &CloudEventEnvelope) {
        let ns = normalize_namespace(namespace);
        let matching: Vec<WireTapRule> = {
            let guard = self.rules.read().await;
            guard
                .values()
                .filter(|r| {
                    r.namespace == ns
                        && r.source_stream == stream
                        && matches_event_filter(r.event_type_filter.as_deref(), &env.event_type)
                })
                .cloned()
                .collect()
        };

        for rule in matching {
            if !should_sample(&env.id, rule.sample_rate) {
                continue;
            }
            if self.broker.get_stream(&ns, &rule.tap_stream).await.is_err() {
                let mut cfg = StreamConfig::new(&ns, &rule.tap_stream);
                cfg.schemaless = true;
                let _ = self.broker.create_stream(cfg);
            }
            let mut copy = env.clone();
            copy.id = Uuid::now_v7().to_string();
            copy.headers
                .insert("x-chaski-wiretap-source".to_owned(), stream.to_owned());
            copy.headers
                .insert("x-chaski-wiretap-rule".to_owned(), rule.id.clone());
            copy.headers
                .insert("x-chaski-wiretap-origin-id".to_owned(), env.id.clone());

            if self
                .broker
                .publish(&ns, &rule.tap_stream, copy)
                .await
                .is_ok()
            {
                let mut guard = self.rules.write().await;
                if let Some(stored) = guard.get_mut(&rule.id) {
                    stored.tapped_count = stored.tapped_count.saturating_add(1);
                }
            }
        }
    }
}

fn should_sample(event_id: &str, sample_rate: f64) -> bool {
    if sample_rate >= 1.0 {
        return true;
    }
    if sample_rate <= 0.0 {
        return false;
    }
    let hash = XxHash3_64::oneshot(event_id.as_bytes());
    #[allow(clippy::cast_precision_loss)]
    let unit = (hash % 10_000) as f64 / 10_000.0;
    unit < sample_rate
}

// ---------------------------------------------------------------------------
// 2. Message Splitter
// ---------------------------------------------------------------------------

/// Request to create a declarative Message Splitter rule.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateSplitterRequest {
    /// Optional rule ID (auto-generated if omitted).
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream containing batch/composite events.
    pub source_stream: String,
    /// Target stream receiving individual split child events.
    pub target_stream: String,
    /// Dot-path to a JSON array field inside the event payload (e.g. `"items"` or `"batch.docs"`).
    pub array_field: String,
    /// Optional `event_type` filter on source events.
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Optional override `event_type` for child events (defaults to `<source_type>.item`).
    #[serde(default)]
    pub child_event_type: Option<String>,
}

/// Active Message Splitter rule and telemetry.
#[derive(Debug, Clone, Serialize)]
pub struct SplitterRule {
    /// Rule identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Source stream.
    pub source_stream: String,
    /// Target stream.
    pub target_stream: String,
    /// Dot-path to JSON array field.
    pub array_field: String,
    /// Optional `event_type` filter.
    pub event_type_filter: Option<String>,
    /// Optional child `event_type`.
    pub child_event_type: Option<String>,
    /// Cumulative parent events split.
    pub split_parents: u64,
    /// Cumulative child events emitted.
    pub emitted_children: u64,
}

/// Engine managing EIP Message Splitter rules for parallel fan-out + `GatherBarrier` fan-in.
#[derive(Debug)]
pub struct MessageSplitterEngine {
    broker: Arc<Broker>,
    rules: RwLock<HashMap<String, SplitterRule>>,
    seq: AtomicU64,
}

impl MessageSplitterEngine {
    /// Creates a new [`MessageSplitterEngine`].
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            rules: RwLock::new(HashMap::new()),
            seq: AtomicU64::new(1),
        }
    }

    /// Registers a new Message Splitter rule.
    ///
    /// # Errors
    /// Returns an error message if stream names or `array_field` are invalid.
    pub async fn create(&self, req: CreateSplitterRequest) -> Result<SplitterRule, String> {
        if req.source_stream.trim().is_empty()
            || req.target_stream.trim().is_empty()
            || req.array_field.trim().is_empty()
        {
            return Err("source_stream, target_stream, and array_field are required".to_owned());
        }
        if req.source_stream == req.target_stream {
            return Err("target_stream must differ from source_stream".to_owned());
        }
        let id = if req.id.trim().is_empty() {
            format!("split-{}", self.seq.fetch_add(1, Ordering::Relaxed))
        } else {
            req.id.trim().to_owned()
        };
        let rule = SplitterRule {
            id: id.clone(),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            target_stream: req.target_stream,
            array_field: req.array_field.trim().to_owned(),
            event_type_filter: req.event_type_filter.filter(|s| !s.trim().is_empty()),
            child_event_type: req.child_event_type.filter(|s| !s.trim().is_empty()),
            split_parents: 0,
            emitted_children: 0,
        };
        self.rules.write().await.insert(id, rule.clone());
        Ok(rule)
    }

    /// Lists all Message Splitter rules sorted by `id`.
    pub async fn list(&self) -> Vec<SplitterRule> {
        let mut out: Vec<SplitterRule> = self.rules.read().await.values().cloned().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a Message Splitter rule by `id`.
    pub async fn delete(&self, id: &str) -> bool {
        self.rules.write().await.remove(id).is_some()
    }

    /// Splits a matching composite event into $N$ correlated child events.
    pub async fn split_event(&self, namespace: &str, stream: &str, env: &CloudEventEnvelope) {
        let ns = normalize_namespace(namespace);
        let matching: Vec<SplitterRule> = {
            let guard = self.rules.read().await;
            guard
                .values()
                .filter(|r| {
                    r.namespace == ns
                        && r.source_stream == stream
                        && matches_event_filter(r.event_type_filter.as_deref(), &env.event_type)
                })
                .cloned()
                .collect()
        };

        if matching.is_empty() {
            return;
        }
        let Ok(payload_val) = serde_json::from_slice::<Value>(&env.payload) else {
            return;
        };

        for rule in matching {
            let Some(items) =
                resolve_dot_path(&payload_val, &rule.array_field).and_then(Value::as_array)
            else {
                continue;
            };
            if items.is_empty() {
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

            let corr_id = if env.correlation_id.is_empty() {
                env.id.clone()
            } else {
                env.correlation_id.clone()
            };
            let total = items.len();
            let child_type = rule
                .child_event_type
                .clone()
                .unwrap_or_else(|| format!("{}.item", env.event_type));
            let mut emitted = 0u64;

            for (idx, item) in items.iter().enumerate() {
                let child_payload = json!({
                    "item": item,
                    "split_index": idx,
                    "split_total": total,
                    "parent_event_id": env.id,
                });
                let Ok(bytes) = serde_json::to_vec(&child_payload) else {
                    continue;
                };
                let mut headers = env.headers.clone();
                headers.insert("x-chaski-split-index".to_owned(), idx.to_string());
                headers.insert("x-chaski-split-total".to_owned(), total.to_string());
                headers.insert("x-chaski-split-parent-id".to_owned(), env.id.clone());

                let child_env = CloudEventEnvelope {
                    id: Uuid::now_v7().to_string(),
                    source: "chaski://eip/splitter".to_owned(),
                    event_type: child_type.clone(),
                    datacontenttype: "application/json".to_owned(),
                    partition_key: format!("{corr_id}-{idx}"),
                    correlation_id: corr_id.clone(),
                    causation_id: env.id.clone(),
                    traceparent: env.traceparent.clone(),
                    headers,
                    payload: bytes.into(),
                    time_ns: now_ns(),
                    ..Default::default()
                };
                if self
                    .broker
                    .publish(&ns, &rule.target_stream, child_env)
                    .await
                    .is_ok()
                {
                    emitted += 1;
                }
            }

            if emitted > 0 {
                let mut guard = self.rules.write().await;
                if let Some(stored) = guard.get_mut(&rule.id) {
                    stored.split_parents = stored.split_parents.saturating_add(1);
                    stored.emitted_children = stored.emitted_children.saturating_add(emitted);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Priority Channel with Anti-Starvation Aging
// ---------------------------------------------------------------------------

/// Request to enqueue a prioritized item into a Priority Channel.
#[derive(Debug, Clone, Deserialize)]
pub struct PriorityEnqueueRequest {
    /// Optional explicit item ID (auto-generated `UUIDv7` if omitted).
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Base priority (`1` = lowest, `10` = highest, defaults to `5`).
    #[serde(default = "default_priority")]
    pub priority: u8,
    /// Arbitrary JSON payload.
    pub payload: Value,
    /// Optional aging interval in seconds (how many seconds of waiting adds `+1.0` effective
    /// priority to prevent starvation; defaults to `30.0`).
    #[serde(default = "default_aging_secs")]
    pub aging_interval_secs: f64,
    /// Optional override enqueue timestamp for deterministic testing.
    #[serde(default)]
    pub enqueued_at_ns: Option<i64>,
}

const fn default_priority() -> u8 {
    5
}

const fn default_aging_secs() -> f64 {
    30.0
}

/// An item stored inside a Priority Channel.
#[derive(Debug, Clone, Serialize)]
pub struct PriorityItem {
    /// Item identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Channel name.
    pub channel: String,
    /// Base priority (`1..=10`).
    pub priority: u8,
    /// Computed effective priority including anti-starvation aging at dequeue/inspect time.
    pub effective_priority: f64,
    /// Enqueue timestamp (nanoseconds).
    pub enqueued_at_ns: i64,
    /// Aging interval in seconds.
    pub aging_interval_secs: f64,
    /// Item payload.
    pub payload: Value,
}

/// Statistics for a Priority Channel.
#[derive(Debug, Clone, Serialize)]
pub struct PriorityChannelStats {
    /// Tenant namespace.
    pub namespace: String,
    /// Channel name.
    pub channel: String,
    /// Items currently queued.
    pub depth: usize,
    /// Highest effective priority currently in queue.
    pub max_effective_priority: f64,
}

/// Thread-safe Priority Channel engine with anti-starvation aging (`#162`).
#[derive(Debug, Default)]
pub struct PriorityQueueEngine {
    /// Keyed by `(namespace, channel)`.
    queues: RwLock<HashMap<(String, String), Vec<PriorityItem>>>,
}

impl PriorityQueueEngine {
    /// Creates a new [`PriorityQueueEngine`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueues a prioritized item into `(namespace, channel)`.
    pub async fn enqueue(&self, channel: &str, req: PriorityEnqueueRequest) -> PriorityItem {
        let ns = normalize_namespace(&req.namespace);
        let id = if req.id.trim().is_empty() {
            format!("prio-{}", Uuid::now_v7())
        } else {
            req.id.trim().to_owned()
        };
        let prio = req.priority.clamp(1, 10);
        let aging = req.aging_interval_secs.max(0.001);
        let ts = req.enqueued_at_ns.unwrap_or_else(now_ns);
        let item = PriorityItem {
            id,
            namespace: ns.clone(),
            channel: channel.to_owned(),
            priority: prio,
            effective_priority: f64::from(prio),
            enqueued_at_ns: ts,
            aging_interval_secs: aging,
            payload: req.payload,
        };
        self.queues
            .write()
            .await
            .entry((ns, channel.to_owned()))
            .or_default()
            .push(item.clone());
        item
    }

    /// Dequeues up to `limit` items ordered by **effective priority** (base priority + age boost),
    /// ensuring urgent work goes first while older normal tasks never starve.
    pub async fn dequeue(
        &self,
        namespace: &str,
        channel: &str,
        limit: usize,
        now_override_ns: Option<i64>,
    ) -> Vec<PriorityItem> {
        let ns = normalize_namespace(namespace);
        let now = now_override_ns.unwrap_or_else(now_ns);
        let take_n = limit.clamp(1, 100);

        let mut guard = self.queues.write().await;
        let Some(items) = guard.get_mut(&(ns, channel.to_owned())) else {
            return Vec::new();
        };
        for item in items.iter_mut() {
            item.effective_priority = compute_effective_priority(item, now);
        }
        items.sort_by(|a, b| {
            b.effective_priority
                .total_cmp(&a.effective_priority)
                .then_with(|| a.enqueued_at_ns.cmp(&b.enqueued_at_ns))
        });
        let drain_count = take_n.min(items.len());
        items.drain(0..drain_count).collect()
    }

    /// Returns queue depth and top effective priority for `(namespace, channel)`.
    pub async fn stats(&self, namespace: &str, channel: &str) -> PriorityChannelStats {
        let ns = normalize_namespace(namespace);
        let now = now_ns();
        let guard = self.queues.read().await;
        let items = guard.get(&(ns.clone(), channel.to_owned()));
        let depth = items.map_or(0, Vec::len);
        let max_effective_priority = items.map_or(0.0, |list| {
            list.iter()
                .map(|it| compute_effective_priority(it, now))
                .fold(0.0_f64, f64::max)
        });
        PriorityChannelStats {
            namespace: ns,
            channel: channel.to_owned(),
            depth,
            max_effective_priority,
        }
    }
}

fn compute_effective_priority(item: &PriorityItem, now_ns: i64) -> f64 {
    let age_ns = now_ns.saturating_sub(item.enqueued_at_ns).max(0);
    #[allow(clippy::cast_precision_loss)]
    let age_secs = age_ns as f64 / 1_000_000_000.0;
    f64::from(item.priority) + (age_secs / item.aging_interval_secs)
}

fn matches_event_filter(filter: Option<&str>, event_type: &str) -> bool {
    let Some(pat) = filter else {
        return true;
    };
    if let Some(prefix) = pat.strip_suffix('*') {
        event_type.starts_with(prefix)
    } else {
        event_type == pat
    }
}

fn resolve_dot_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut curr = root;
    for seg in path.split('.') {
        curr = curr.get(seg)?;
    }
    Some(curr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn priority_queue_respects_priority_and_anti_starvation_aging() {
        let pq = PriorityQueueEngine::new();
        // Low-priority item enqueued 600 seconds ago (aging=30s -> +20 boost => eff=22!)
        pq.enqueue(
            "triage",
            PriorityEnqueueRequest {
                id: "old-low".to_owned(),
                namespace: "default".to_owned(),
                priority: 2,
                payload: json!({ "kind": "old" }),
                aging_interval_secs: 30.0,
                enqueued_at_ns: Some(1_000_000_000),
            },
        )
        .await;
        // Fresh high-priority item (eff=9)
        pq.enqueue(
            "triage",
            PriorityEnqueueRequest {
                id: "fresh-high".to_owned(),
                namespace: "default".to_owned(),
                priority: 9,
                payload: json!({ "kind": "urgent" }),
                aging_interval_secs: 30.0,
                enqueued_at_ns: Some(601_000_000_000),
            },
        )
        .await;
        // Fresh normal item (eff=5)
        pq.enqueue(
            "triage",
            PriorityEnqueueRequest {
                id: "fresh-normal".to_owned(),
                namespace: "default".to_owned(),
                priority: 5,
                payload: json!({ "kind": "normal" }),
                aging_interval_secs: 30.0,
                enqueued_at_ns: Some(601_000_000_000),
            },
        )
        .await;

        let batch = pq
            .dequeue("default", "triage", 3, Some(601_000_000_000))
            .await;
        let ids: Vec<&str> = batch.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids, vec!["old-low", "fresh-high", "fresh-normal"]);
    }
}
