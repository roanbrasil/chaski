//! Structured Stream Query, Filter, and Aggregation Engine.
//!
//! Enables rich ad-hoc querying over any Chaski event stream by envelope attributes,
//! time range, nested JSON payload predicates (`eq`, `neq`, `gt`, `gte`, `lt`, `lte`,
//! `contains`, `exists`), and optional `group_by` aggregations.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::broker::{Broker, MAX_READ_BYTES};
use crate::error::BrokerResult;

/// Comparison operator for a JSON payload field predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    /// Exact JSON value equality.
    Eq,
    /// JSON value inequality.
    Neq,
    /// Numeric strictly greater than.
    Gt,
    /// Numeric greater than or equal.
    Gte,
    /// Numeric strictly less than.
    Lt,
    /// Numeric less than or equal.
    Lte,
    /// Substring match (for strings) or element membership (for arrays).
    Contains,
    /// Field path exists and is non-null.
    Exists,
}

/// Predicate evaluated against a dotted path inside an event's JSON payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldFilter {
    /// Dotted JSON field path (e.g. `"amount"`, `"customer.tier"`, or `"payload.amount"`).
    pub path: String,
    /// Comparison operator.
    pub op: FilterOp,
    /// Right-hand comparison value (ignored for [`FilterOp::Exists`]).
    #[serde(default)]
    pub value: Value,
}

/// Structured query request over a single Chaski stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamQuery {
    /// First sequence number to scan (defaults to `1`).
    #[serde(default = "default_from_seq")]
    pub from_seq: u64,
    /// Maximum number of log events to scan (defaults to `5000`, capped at `50000`).
    #[serde(default = "default_scan_limit")]
    pub scan_limit: usize,
    /// Maximum number of matching events to return (defaults to `100`).
    #[serde(default = "default_result_limit")]
    pub limit: usize,
    /// Optional exact match on `event_type`.
    #[serde(default)]
    pub event_type: Option<String>,
    /// Optional exact match on `sender`.
    #[serde(default)]
    pub sender: Option<String>,
    /// Optional exact match on `task_id`.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Optional exact match on `correlation_id`.
    #[serde(default)]
    pub correlation_id: Option<String>,
    /// Optional inclusive lower bound on `time_ns`.
    #[serde(default)]
    pub since_ns: Option<i64>,
    /// Optional inclusive upper bound on `time_ns`.
    #[serde(default)]
    pub until_ns: Option<i64>,
    /// JSON payload predicates (all must match — logical AND).
    #[serde(default)]
    pub filters: Vec<FieldFilter>,
    /// Optional field to group matched counts by (`"event_type"`, `"sender"`, `"task_id"`,
    /// `"correlation_id"`, or a dotted payload path like `"category"` / `"payload.category"`).
    #[serde(default)]
    pub group_by: Option<String>,
}

const fn default_from_seq() -> u64 {
    1
}

const fn default_scan_limit() -> usize {
    5_000
}

const fn default_result_limit() -> usize {
    100
}

impl Default for StreamQuery {
    fn default() -> Self {
        Self {
            from_seq: 1,
            scan_limit: 5_000,
            limit: 100,
            event_type: None,
            sender: None,
            task_id: None,
            correlation_id: None,
            since_ns: None,
            until_ns: None,
            filters: Vec::new(),
            group_by: None,
        }
    }
}

/// Event item returned by [`query_stream`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueriedEvent {
    /// Partition number.
    pub partition: u32,
    /// Log sequence number.
    pub sequence: u64,
    /// `CloudEvents` ID.
    pub id: String,
    /// `CloudEvents` type.
    pub event_type: String,
    /// Verified or declared sender.
    pub sender: String,
    /// Task ID.
    pub task_id: String,
    /// Correlation ID.
    pub correlation_id: String,
    /// Event timestamp in nanoseconds.
    pub time_ns: i64,
    /// Immutable schema registry ID recorded when this event was published (`0` if schemaless).
    /// Allows MCP and HTTP replay consumers to decode historical events against their original
    /// schema via `GET /schemas/ids/{id}` instead of assuming the latest registered version.
    #[serde(default)]
    pub schema_id: u32,
    /// Parsed JSON payload (or UTF-8 string fallback).
    pub payload: Value,
}

/// Response returned by [`query_stream`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamQueryResponse {
    /// Total events scanned from the stream.
    pub scanned: usize,
    /// `true` if the scan reached the end of the stream. Otherwise `matched`, `events` and `groups`
    /// cover only the scanned events. Raise `scan_limit`, or go on from a later `from_seq`.
    #[serde(default)]
    pub complete: bool,
    /// Total events matching all query criteria.
    pub matched: usize,
    /// Up to `query.limit` matching events.
    pub events: Vec<QueriedEvent>,
    /// Optional count-per-bucket aggregation when `group_by` is requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub groups: Option<BTreeMap<String, u64>>,
}

/// Executes a structured [`StreamQuery`] over `namespace/stream`.
///
/// # Errors
/// Returns [`crate::BrokerError`] if the stream does not exist or cannot be read.
pub async fn query_stream(
    broker: &Broker,
    namespace: &str,
    stream: &str,
    query: &StreamQuery,
) -> BrokerResult<StreamQueryResponse> {
    let budget = query.scan_limit.clamp(1, 50_000);
    let mut log = broker
        .scan_events(namespace, stream, |_| query.from_seq)
        .await?;

    let mut scanned = 0usize;
    let mut matched = 0usize;
    let mut events = Earliest::new(query.limit);
    let mut groups: Option<BTreeMap<String, u64>> =
        query.group_by.as_ref().map(|_| BTreeMap::new());

    while scanned < budget
        && let Some(page) = log.next_page(broker, budget - scanned).await?
    {
        scanned += page.len();
        for d in page {
            let Some(ev) = d.event else { continue };
            if let Some(et) = &query.event_type
                && ev.event_type != *et
            {
                continue;
            }
            if let Some(sender) = &query.sender
                && ev.sender != *sender
            {
                continue;
            }
            if let Some(tid) = &query.task_id
                && ev.task_id != *tid
            {
                continue;
            }
            if let Some(cid) = &query.correlation_id
                && ev.correlation_id != *cid
            {
                continue;
            }
            if let Some(since) = query.since_ns
                && ev.time_ns < since
            {
                continue;
            }
            if let Some(until) = query.until_ns
                && ev.time_ns > until
            {
                continue;
            }

            let payload: Value = serde_json::from_slice(&ev.payload).unwrap_or_else(|_| {
                Value::String(String::from_utf8_lossy(&ev.payload).into_owned())
            });

            if !query.filters.iter().all(|f| eval_field_filter(&payload, f)) {
                continue;
            }

            matched = matched.saturating_add(1);

            if let (Some(group_field), Some(buckets)) = (query.group_by.as_deref(), groups.as_mut())
            {
                let key = match group_field {
                    "event_type" | "type" => ev.event_type.clone(),
                    "sender" => ev.sender.clone(),
                    "task_id" => ev.task_id.clone(),
                    "correlation_id" => ev.correlation_id.clone(),
                    other => resolve_path(&payload, other)
                        .map_or_else(|| "<null>".to_owned(), value_to_bucket_key),
                };
                *buckets.entry(key).or_insert(0) += 1;
            }

            if query.limit > 0 {
                let event = QueriedEvent {
                    partition: d.partition,
                    sequence: d.sequence,
                    id: ev.id,
                    event_type: ev.event_type,
                    sender: ev.sender,
                    task_id: ev.task_id,
                    correlation_id: ev.correlation_id,
                    time_ns: ev.time_ns,
                    schema_id: ev.schema_id,
                    payload,
                };
                events.push(event, ev.payload.len());
            }
        }
    }

    Ok(StreamQueryResponse {
        scanned,
        complete: log.is_done(),
        matched,
        events: events.finish(),
        groups,
    })
}

/// Keeps the earliest `limit` events, within the payload size of one read.
struct Earliest {
    limit: usize,
    bytes: usize,
    events: Vec<(usize, QueriedEvent)>,
}

impl Earliest {
    const fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            events: Vec::new(),
        }
    }

    fn push(&mut self, event: QueriedEvent, size: usize) {
        self.bytes += size;
        self.events.push((size, event));
        // Trimming at twice the size keeps the sorting cheap.
        if self.events.len() / 2 >= self.limit || self.bytes / 2 >= MAX_READ_BYTES {
            self.trim();
        }
    }

    fn trim(&mut self) {
        self.events
            .sort_by_key(|(_, e)| (e.time_ns, e.partition, e.sequence));
        let mut bytes = 0;
        let mut kept = 0;
        for (size, _) in self.events.iter().take(self.limit) {
            if bytes >= MAX_READ_BYTES {
                break;
            }
            bytes += size;
            kept += 1;
        }
        self.events.truncate(kept);
        self.bytes = bytes;
    }

    fn finish(mut self) -> Vec<QueriedEvent> {
        self.trim();
        self.events.into_iter().map(|(_, e)| e).collect()
    }
}

fn resolve_path<'a>(root: &'a Value, raw_path: &str) -> Option<&'a Value> {
    let trimmed = raw_path.strip_prefix("payload.").unwrap_or(raw_path);
    let mut cur = root;
    for part in trimmed.split('.').filter(|p| !p.is_empty()) {
        cur = cur.get(part)?;
    }
    Some(cur)
}

/// Evaluates a single [`FieldFilter`] against a parsed JSON payload.
#[must_use]
pub fn eval_field_filter(payload: &Value, filter: &FieldFilter) -> bool {
    let target = resolve_path(payload, &filter.path);
    match filter.op {
        FilterOp::Exists => target.is_some_and(|v| !v.is_null()),
        FilterOp::Eq => target.is_some_and(|v| values_equal(v, &filter.value)),
        FilterOp::Neq => target.is_none_or(|v| !values_equal(v, &filter.value)),
        FilterOp::Gt => compare_numbers(target, &filter.value).is_some_and(|(a, b)| a > b),
        FilterOp::Gte => compare_numbers(target, &filter.value).is_some_and(|(a, b)| a >= b),
        FilterOp::Lt => compare_numbers(target, &filter.value).is_some_and(|(a, b)| a < b),
        FilterOp::Lte => compare_numbers(target, &filter.value).is_some_and(|(a, b)| a <= b),
        FilterOp::Contains => match (target, &filter.value) {
            (Some(Value::String(hay)), Value::String(needle)) => hay.contains(needle.as_str()),
            (Some(Value::Array(items)), needle) => items.iter().any(|i| values_equal(i, needle)),
            _ => false,
        },
    }
}

fn values_equal(a: &Value, b: &Value) -> bool {
    if a == b {
        return true;
    }
    // Allow 100 == 100.0 numeric comparison
    if let (Some(fa), Some(fb)) = (a.as_f64(), b.as_f64()) {
        return (fa - fb).abs() <= f64::EPSILON;
    }
    false
}

fn compare_numbers(a: Option<&Value>, b: &Value) -> Option<(f64, f64)> {
    Some((a?.as_f64()?, b.as_f64()?))
}

fn value_to_bucket_key(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "<null>".to_owned(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use chaski_log::StreamConfig;
    use chaski_proto::v1::CloudEventEnvelope;
    use tempfile::tempdir;

    #[tokio::test]
    async fn query_stream_preserves_original_schema_id_per_event()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let broker = Broker::open(dir.path())?;
        let mut cfg = StreamConfig::new("default", "orders");
        cfg.schemaless = true;
        broker.create_stream(cfg)?;

        for (id, schema_id, payload) in [
            ("ev-v1", 1_u32, r#"{"total":10}"#),
            ("ev-v2", 2_u32, r#"{"total":10,"currency":"CAD"}"#),
        ] {
            broker
                .publish(
                    "default",
                    "orders",
                    CloudEventEnvelope {
                        id: id.to_owned(),
                        source: "test".to_owned(),
                        event_type: "order.created".to_owned(),
                        datacontenttype: "application/json".to_owned(),
                        schema_id,
                        payload: Bytes::from_static(payload.as_bytes()),
                        ..Default::default()
                    },
                )
                .await?;
        }

        let res = query_stream(&broker, "default", "orders", &StreamQuery::default()).await?;
        assert_eq!(res.events.len(), 2);
        assert_eq!(res.events[0].id, "ev-v1");
        assert_eq!(res.events[0].schema_id, 1);
        assert_eq!(res.events[1].id, "ev-v2");
        assert_eq!(res.events[1].schema_id, 2);
        Ok(())
    }
}
