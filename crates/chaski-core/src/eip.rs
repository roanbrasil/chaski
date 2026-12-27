//! Enterprise Integration Patterns (`#161`, `#162`):
//! - **Wire Tap (Shadow Mirroring)**: silently copy `100%` or `sample_rate` of events from a
//!   source stream to a shadow/audit/eval stream without affecting production consumers.
//! - **Message Splitter**: explode a batch/document event's JSON array field into $N$ child
//!   events stamped with shared `correlation_id`, `x-chaski-split-index`, and `x-chaski-split-total`.
//!   Both read the log of their source stream, and consumer groups (`tap:<id>`, `split:<id>`) keep
//!   their positions.
//! - **Priority Channel with Anti-Starvation Aging**: priority-ordered dispatch (`1..=10`) whose
//!   effective priority grows with age so lower-priority tasks never starve under high load.

use std::collections::HashMap;
use std::sync::Arc;

use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use twox_hash::XxHash3_64;
use uuid::Uuid;

use crate::broker::Broker;
use crate::durable::Durable;
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};
use crate::forward::{Progress, Rule, Rules, matches_event_type};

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
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// How the rule gets on.
    #[serde(flatten)]
    pub progress: Progress,
}

/// Engine managing silent shadow-mirroring Wire Tap rules.
pub struct WireTapEngine {
    rules: Arc<Rules<WireTapRule>>,
}

impl std::fmt::Debug for WireTapEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WireTapEngine").finish_non_exhaustive()
    }
}

impl WireTapEngine {
    /// Creates a new [`WireTapEngine`].
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            rules: Arc::new(Rules::new(broker)),
        }
    }

    /// Restores the rules saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved rules cannot be read.
    pub fn with_durable(self, durable: Durable) -> BrokerResult<Self> {
        let rules = Rules::new(Arc::clone(self.rules.broker())).with_durable(durable)?;
        Ok(Self {
            rules: Arc::new(rules),
        })
    }

    /// Starts to mirror events, until the engine is dropped. Call it once.
    pub fn start(&self) {
        self.rules.start();
    }

    /// Registers a new Wire Tap rule. It mirrors the events stored from now on.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if stream names are empty or identical.
    pub async fn create(&self, req: CreateWireTapRequest) -> BrokerResult<WireTapRule> {
        let rule = WireTapRule {
            id: id_or_new(&req.id, "wt"),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            tap_stream: req.tap_stream,
            event_type_filter: req.event_type_filter.filter(|s| !s.trim().is_empty()),
            sample_rate: req.sample_rate.clamp(0.0, 1.0),
            tapped_count: 0,
            progress: Progress::default(),
        };
        self.rules.create(rule).await
    }

    /// Lists all rules sorted by `id`.
    #[must_use]
    pub fn list(&self) -> Vec<WireTapRule> {
        self.rules.list(None)
    }

    /// Deletes a rule by `id`. Returns whether it existed.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        self.rules.delete(id).await
    }
}

impl Rule for WireTapRule {
    const KIND: &'static str = "tap";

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
        &self.tap_stream
    }

    fn results(&self, event: CloudEventEnvelope) -> Vec<CloudEventEnvelope> {
        if self.made(&event)
            || !matches_event_type(self.event_type_filter.as_deref(), &event.event_type)
            || !should_sample(&event.id, self.sample_rate)
        {
            return Vec::new();
        }
        let mut copy = event;
        let origin = std::mem::take(&mut copy.id);
        copy.id = format!("{}:{origin}", self.name());
        for (name, value) in [
            ("source", self.source_stream.clone()),
            ("rule", self.id.clone()),
            ("origin-id", origin),
        ] {
            copy.headers
                .insert(format!("x-chaski-wiretap-{name}"), value);
        }
        vec![copy]
    }

    fn count(&mut self, _events: u64, results: u64) {
        self.tapped_count = self.tapped_count.saturating_add(results);
    }

    fn progress(&mut self) -> &mut Progress {
        &mut self.progress
    }
}

fn id_or_new(id: &str, prefix: &str) -> String {
    match id.trim() {
        "" => format!("{prefix}-{}", Uuid::now_v7()),
        id => id.to_owned(),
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
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// How the rule gets on.
    #[serde(flatten)]
    pub progress: Progress,
}

/// Engine managing EIP Message Splitter rules for parallel fan-out + `GatherBarrier` fan-in.
pub struct MessageSplitterEngine {
    rules: Arc<Rules<SplitterRule>>,
}

impl std::fmt::Debug for MessageSplitterEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageSplitterEngine")
            .finish_non_exhaustive()
    }
}

impl MessageSplitterEngine {
    /// Creates a new [`MessageSplitterEngine`].
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            rules: Arc::new(Rules::new(broker)),
        }
    }

    /// Restores the rules saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved rules cannot be read.
    pub fn with_durable(self, durable: Durable) -> BrokerResult<Self> {
        let rules = Rules::new(Arc::clone(self.rules.broker())).with_durable(durable)?;
        Ok(Self {
            rules: Arc::new(rules),
        })
    }

    /// Starts to split events, until the engine is dropped. Call it once.
    pub fn start(&self) {
        self.rules.start();
    }

    /// Registers a new Message Splitter rule. It splits the events stored from now on.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if stream names or `array_field` are invalid.
    pub async fn create(&self, req: CreateSplitterRequest) -> BrokerResult<SplitterRule> {
        if req.array_field.trim().is_empty() {
            return Err(BrokerError::InvalidArgument(
                "array_field must not be empty".to_owned(),
            ));
        }
        let rule = SplitterRule {
            id: id_or_new(&req.id, "split"),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            target_stream: req.target_stream,
            array_field: req.array_field.trim().to_owned(),
            event_type_filter: req.event_type_filter.filter(|s| !s.trim().is_empty()),
            child_event_type: req.child_event_type.filter(|s| !s.trim().is_empty()),
            split_parents: 0,
            emitted_children: 0,
            progress: Progress::default(),
        };
        self.rules.create(rule).await
    }

    /// Lists all rules sorted by `id`.
    #[must_use]
    pub fn list(&self) -> Vec<SplitterRule> {
        self.rules.list(None)
    }

    /// Deletes a rule by `id`. Returns whether it existed.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        self.rules.delete(id).await
    }
}

impl Rule for SplitterRule {
    const KIND: &'static str = "split";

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
        if self.made(&event)
            || !matches_event_type(self.event_type_filter.as_deref(), &event.event_type)
        {
            return Vec::new();
        }
        let Ok(payload) = serde_json::from_slice::<Value>(&event.payload) else {
            return Vec::new();
        };
        let Some(items) = resolve_dot_path(&payload, &self.array_field).and_then(Value::as_array)
        else {
            return Vec::new();
        };
        let correlation_id = if event.correlation_id.is_empty() {
            &event.id
        } else {
            &event.correlation_id
        };
        let event_type = self
            .child_event_type
            .clone()
            .unwrap_or_else(|| format!("{}.item", event.event_type));
        let total = items.len();
        let child = |(index, item): (usize, &Value)| {
            let payload = json!({
                "item": item,
                "split_index": index,
                "split_total": total,
                "parent_event_id": event.id,
            });
            let mut headers = event.headers.clone();
            headers.insert("x-chaski-split-index".to_owned(), index.to_string());
            headers.insert("x-chaski-split-total".to_owned(), total.to_string());
            headers.insert("x-chaski-split-parent-id".to_owned(), event.id.clone());
            CloudEventEnvelope {
                id: format!("{}:{}:{index}", self.name(), event.id),
                source: "chaski://eip/splitter".to_owned(),
                event_type: event_type.clone(),
                datacontenttype: "application/json".to_owned(),
                partition_key: format!("{correlation_id}-{index}"),
                correlation_id: correlation_id.clone(),
                causation_id: event.id.clone(),
                traceparent: event.traceparent.clone(),
                headers,
                payload: payload.to_string().into(),
                time_ns: now_ns(),
                ..Default::default()
            }
        };
        items.iter().enumerate().map(child).collect()
    }

    fn count(&mut self, events: u64, results: u64) {
        self.split_parents = self.split_parents.saturating_add(events);
        self.emitted_children = self.emitted_children.saturating_add(results);
    }

    fn progress(&mut self) -> &mut Progress {
        &mut self.progress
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
