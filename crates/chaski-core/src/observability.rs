//! Causation Graph builder, Orphan Causation Detector, Replay Regression Diff Harness,
//! and Per-Group DLQ Triage / Redrive helpers.

use std::collections::{HashMap, HashSet};

use chaski_proto::v1::{CloudEventEnvelope, Delivery};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::broker::{Broker, MAX_READ_BYTES};
use crate::envelope::normalize_namespace;
use crate::error::{BrokerError, BrokerResult};
use crate::scan::{payload_len, sort_by_time};

/// Single event node in a [`CausationGraph`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausationNode {
    /// `CloudEvents` message ID.
    pub event_id: String,
    /// Namespace containing the event.
    pub namespace: String,
    /// Stream name.
    pub stream: String,
    /// Log sequence number.
    pub sequence: u64,
    /// `CloudEvents` `event_type`.
    pub event_type: String,
    /// Verified or declared sender.
    pub sender: String,
    /// Associated task ID.
    pub task_id: String,
    /// Correlation ID.
    pub correlation_id: String,
    /// Parent event ID (`causation_id`).
    pub causation_id: String,
    /// W3C `traceparent`.
    pub traceparent: String,
    /// Event timestamp in nanoseconds.
    pub timestamp_ns: i64,
    /// `true` if this node has no `causation_id`.
    pub is_root: bool,
    /// `true` if `causation_id` is non-empty but points to a missing event ID.
    pub is_orphan: bool,
}

/// Directed edge between two events in a [`CausationGraph`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausationEdge {
    /// Upstream cause event ID.
    pub from_event_id: String,
    /// Downstream effect event ID.
    pub to_event_id: String,
    /// Relationship type (`"causation"`).
    pub kind: String,
}

/// Causation DAG reconstructed from event envelopes across streams.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausationGraph {
    /// Ordered event nodes.
    pub nodes: Vec<CausationNode>,
    /// Directed cause -> effect edges.
    pub edges: Vec<CausationEdge>,
    /// Event IDs with no `causation_id`.
    pub root_ids: Vec<String>,
    /// Event IDs whose `causation_id` could not be resolved.
    pub orphan_ids: Vec<String>,
    /// Maximum causal chain depth.
    pub max_depth: usize,
    /// `false` if a stream has events that were not read. Orphans may then have a parent there.
    pub complete: bool,
}

/// Events of each stream that a graph may read to find those that match.
const MAX_GRAPH_SCAN: usize = 50_000;

/// Builds a [`CausationGraph`] across all streams matching optional `namespace`, `task_id`,
/// and `correlation_id` filters.
///
/// Takes the first `per_stream_limit` matching events of each stream, 500 at most, among its first
/// 50,000 events. [`CausationGraph::complete`] tells whether that covered everything.
///
/// # Errors
/// Returns [`crate::BrokerError`] on storage failure.
pub async fn build_causation_graph(
    broker: &Broker,
    namespace: &str,
    task_id_filter: Option<&str>,
    correlation_id_filter: Option<&str>,
    per_stream_limit: usize,
) -> BrokerResult<CausationGraph> {
    let streams = broker.list_streams(namespace).await?;
    let limit = per_stream_limit.clamp(1, 500);
    let mut complete = true;
    let mut raw_nodes: Vec<CausationNode> = Vec::new();

    for summary in streams {
        let ns = &summary.meta.config.namespace;
        let name = &summary.meta.config.name;
        if name.starts_with("_sys.") || name.starts_with("_reply.") {
            continue;
        }
        let Ok(mut scan) = broker.scan_events(ns, name, |_| 1).await else {
            complete = false;
            continue;
        };
        let full = raw_nodes.len() + limit;
        let mut read = 0;
        while raw_nodes.len() < full && read < MAX_GRAPH_SCAN {
            let page = match scan.next_page(broker, usize::MAX).await {
                Ok(Some(page)) => page,
                Ok(None) => break,
                Err(_) => {
                    complete = false;
                    break;
                }
            };
            read += page.len();
            for d in page {
                let Some(env) = d.event else {
                    continue;
                };
                if let Some(tid) = task_id_filter
                    && !tid.is_empty()
                    && env.task_id != tid
                {
                    continue;
                }
                if let Some(cid) = correlation_id_filter
                    && !cid.is_empty()
                    && env.correlation_id != cid
                {
                    continue;
                }
                if raw_nodes.len() == full {
                    complete = false;
                    break;
                }
                raw_nodes.push(CausationNode {
                    event_id: env.id,
                    namespace: ns.clone(),
                    stream: name.clone(),
                    sequence: d.sequence,
                    event_type: env.event_type,
                    sender: env.sender,
                    task_id: env.task_id,
                    correlation_id: env.correlation_id,
                    causation_id: env.causation_id,
                    traceparent: env.traceparent,
                    timestamp_ns: env.time_ns,
                    is_root: false,
                    is_orphan: false,
                });
            }
        }
        complete &= scan.is_done();
    }

    let mut graph = assemble_causation_graph(raw_nodes);
    graph.complete = complete;
    Ok(graph)
}

/// Pure function assembling a [`CausationGraph`] from a list of [`CausationNode`]s.
#[must_use]
pub fn assemble_causation_graph(mut nodes: Vec<CausationNode>) -> CausationGraph {
    nodes.sort_by_key(|n| (n.timestamp_ns, n.sequence));
    let known_ids: HashSet<String> = nodes.iter().map(|n| n.event_id.clone()).collect();

    let mut edges = Vec::new();
    let mut root_ids = Vec::new();
    let mut orphan_ids = Vec::new();
    let mut children: HashMap<String, Vec<String>> = HashMap::new();

    for node in &mut nodes {
        if node.causation_id.is_empty() {
            node.is_root = true;
            root_ids.push(node.event_id.clone());
        } else if known_ids.contains(&node.causation_id) {
            edges.push(CausationEdge {
                from_event_id: node.causation_id.clone(),
                to_event_id: node.event_id.clone(),
                kind: "causation".to_owned(),
            });
            children
                .entry(node.causation_id.clone())
                .or_default()
                .push(node.event_id.clone());
        } else {
            node.is_orphan = true;
            orphan_ids.push(node.event_id.clone());
        }
    }

    // Compute max causal depth via iterative DFS (bounded against accidental cycles).
    let mut max_depth = usize::from(!nodes.is_empty());
    let start_ids: Vec<String> = root_ids.iter().chain(orphan_ids.iter()).cloned().collect();
    for start in start_ids {
        let mut stack = vec![(start, 1usize)];
        let mut visited = HashSet::new();
        while let Some((curr, depth)) = stack.pop() {
            if !visited.insert(curr.clone()) {
                continue;
            }
            if depth > max_depth {
                max_depth = depth;
            }
            if let Some(nexts) = children.get(&curr) {
                for n in nexts {
                    stack.push((n.clone(), depth + 1));
                }
            }
        }
    }

    CausationGraph {
        nodes,
        edges,
        root_ids,
        orphan_ids,
        max_depth,
        complete: true,
    }
}

/// Difference detected at a single position during replay regression comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventDiffItem {
    /// 0-based event index in the trace.
    pub index: usize,
    /// Kind of divergence (`"added"`, `"removed"`, `"type_mismatch"`, `"payload_changed"`).
    pub kind: String,
    /// Baseline event type (if present).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub baseline_type: Option<String>,
    /// Candidate event type (if present).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub candidate_type: Option<String>,
    /// Changed JSON top-level keys (for `"payload_changed"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_fields: Vec<String>,
}

/// Regression diff report produced by comparing a baseline trace against a replayed candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayDiffReport {
    /// `true` if baseline and candidate match in event count, order, types, and JSON payloads.
    pub identical: bool,
    /// Number of events in the baseline trace.
    pub baseline_count: usize,
    /// Number of events in the candidate trace.
    pub candidate_count: usize,
    /// Number of events that matched identically.
    pub matched_count: usize,
    /// Detailed list of divergences.
    pub divergences: Vec<EventDiffItem>,
}

/// Compares `baseline` deliveries against `candidate` deliveries for replay regression testing.
#[must_use]
pub fn diff_event_traces(baseline: &[Delivery], candidate: &[Delivery]) -> ReplayDiffReport {
    let max_len = baseline.len().max(candidate.len());
    let mut divergences = Vec::new();
    let mut matched_count = 0usize;

    for i in 0..max_len {
        let b_env = baseline.get(i).and_then(|d| d.event.as_ref());
        let c_env = candidate.get(i).and_then(|d| d.event.as_ref());
        match (b_env, c_env) {
            (Some(b), Some(c)) => {
                if b.event_type != c.event_type {
                    divergences.push(EventDiffItem {
                        index: i,
                        kind: "type_mismatch".to_owned(),
                        baseline_type: Some(b.event_type.clone()),
                        candidate_type: Some(c.event_type.clone()),
                        changed_fields: Vec::new(),
                    });
                    continue;
                }
                let b_json: Value = serde_json::from_slice(&b.payload)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&b.payload).into()));
                let c_json: Value = serde_json::from_slice(&c.payload)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&c.payload).into()));
                if b_json == c_json {
                    matched_count += 1;
                } else {
                    let changed_fields = diff_json_keys(&b_json, &c_json);
                    divergences.push(EventDiffItem {
                        index: i,
                        kind: "payload_changed".to_owned(),
                        baseline_type: Some(b.event_type.clone()),
                        candidate_type: Some(c.event_type.clone()),
                        changed_fields,
                    });
                }
            }
            (Some(b), None) => {
                divergences.push(EventDiffItem {
                    index: i,
                    kind: "removed".to_owned(),
                    baseline_type: Some(b.event_type.clone()),
                    candidate_type: None,
                    changed_fields: Vec::new(),
                });
            }
            (None, Some(c)) => {
                divergences.push(EventDiffItem {
                    index: i,
                    kind: "added".to_owned(),
                    baseline_type: None,
                    candidate_type: Some(c.event_type.clone()),
                    changed_fields: Vec::new(),
                });
            }
            (None, None) => {}
        }
    }

    ReplayDiffReport {
        identical: divergences.is_empty(),
        baseline_count: baseline.len(),
        candidate_count: candidate.len(),
        matched_count,
        divergences,
    }
}

fn diff_json_keys(a: &Value, b: &Value) -> Vec<String> {
    let (Some(ao), Some(bo)) = (a.as_object(), b.as_object()) else {
        return vec!["$root".to_owned()];
    };
    let mut keys: HashSet<&String> = ao.keys().collect();
    keys.extend(bo.keys());
    let mut changed: Vec<String> = keys
        .into_iter()
        .filter(|k| ao.get(*k) != bo.get(*k))
        .cloned()
        .collect();
    changed.sort();
    changed
}

/// Result of [`replay_stream`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayOutcome {
    /// Events copied.
    pub replayed: usize,
    /// `false` if the limit left events of the source out.
    pub complete: bool,
}

/// Replays events from `source_stream` into `target_stream` (assigning fresh IDs while stamping
/// `x-chaski-replayed-from` headers) for deterministic shadow/regression testing. Copies up to
/// `limit` events, in log order within each partition.
///
/// # Errors
/// Returns [`crate::BrokerError`] on read/publish failure.
pub async fn replay_stream(
    broker: &Broker,
    namespace: &str,
    source_stream: &str,
    target_stream: &str,
    from_sequence: u64,
    limit: usize,
) -> BrokerResult<ReplayOutcome> {
    let ns = normalize_namespace(namespace);
    let limit = limit.max(1);
    let mut scan = broker
        .scan_events(&ns, source_stream, |_| from_sequence)
        .await?;
    let mut replayed = 0usize;
    while replayed < limit
        && let Some(page) = scan.next_page(broker, limit - replayed).await?
    {
        for d in page {
            let Some(mut env) = d.event else {
                continue;
            };
            let orig_id = env.id.clone();
            env.id = Uuid::now_v7().to_string();
            env.headers.insert(
                "x-chaski-replayed-from-stream".to_owned(),
                source_stream.to_owned(),
            );
            env.headers
                .insert("x-chaski-replayed-from-id".to_owned(), orig_id);
            env.headers.insert(
                "x-chaski-replayed-from-seq".to_owned(),
                d.sequence.to_string(),
            );
            broker.publish(&ns, target_stream, env).await?;
            replayed += 1;
        }
    }
    Ok(ReplayOutcome {
        replayed,
        complete: scan.is_done(),
    })
}

/// Single dead-lettered event summary returned by [`inspect_dlq`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqEntry {
    /// Sequence number inside `<stream>.dlq`.
    pub dlq_sequence: u64,
    /// Event ID.
    pub event_id: String,
    /// `CloudEvents` `event_type`.
    pub event_type: String,
    /// Consumer group that dead-lettered this message.
    pub consumer_group: String,
    /// Failure reason recorded on nack/DLQ.
    pub reason: String,
    /// Original stream name.
    pub source_stream: String,
    /// Decoded JSON payload (or UTF-8 string fallback).
    pub payload: Value,
    /// Timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

/// Result of redriving messages from `<stream>.dlq` back into `<stream>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedriveReport {
    /// Target stream that received the redriven events.
    pub target_stream: String,
    /// DLQ stream read from.
    pub dlq_stream: String,
    /// Number of events redriven.
    pub redriven_count: usize,
    /// New message IDs published to `target_stream`.
    pub message_ids: Vec<String>,
}

/// Inspects dead-lettered events in `<stream>.dlq`, optionally filtering by `consumer_group`.
///
/// # Errors
/// Returns [`crate::BrokerError`] on storage error (returns empty `Vec` if DLQ stream does not exist yet).
pub async fn inspect_dlq(
    broker: &Broker,
    namespace: &str,
    stream: &str,
    consumer_group: Option<&str>,
    limit: usize,
) -> BrokerResult<Vec<DlqEntry>> {
    let ns = normalize_namespace(namespace);
    let dlq_name = format!("{stream}.dlq");
    let deliveries = dead_letters(broker, &ns, &dlq_name, consumer_group, &[], limit).await?;

    let mut out = Vec::new();
    for d in deliveries {
        let Some(env) = d.event else {
            continue;
        };
        let group = env
            .headers
            .get("x-chaski-dlq-group")
            .cloned()
            .unwrap_or_default();
        let reason = env
            .headers
            .get("x-chaski-dlq-reason")
            .cloned()
            .unwrap_or_default();
        let payload: Value = serde_json::from_slice(&env.payload)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&env.payload).into()));
        out.push(DlqEntry {
            dlq_sequence: d.sequence,
            event_id: env.id,
            event_type: env.event_type,
            consumer_group: group,
            reason,
            source_stream: stream.to_owned(),
            payload,
            timestamp_ns: env.time_ns,
        });
    }
    Ok(out)
}

/// Finds the first `limit` dead-lettered events that match the filters, sorted by time. The whole
/// DLQ is searched, so an event is found however many came before it.
async fn dead_letters(
    broker: &Broker,
    namespace: &str,
    dlq: &str,
    group: Option<&str>,
    sequences: &[u64],
    limit: usize,
) -> BrokerResult<Vec<Delivery>> {
    let limit = limit.clamp(1, 500);
    let sequences: HashSet<u64> = sequences.iter().copied().collect();
    let group = group.filter(|g| !g.is_empty());
    let mut scan = match broker.scan_events(namespace, dlq, |_| 1).await {
        Ok(scan) => scan,
        Err(BrokerError::StreamNotFound { .. }) => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let mut found = Vec::new();
    let mut bytes = 0;
    while found.len() < limit
        && bytes < MAX_READ_BYTES
        && let Some(page) = scan.next_page(broker, usize::MAX).await?
    {
        for d in page {
            let of_group = group.is_none_or(|g| {
                let headers = d.event.as_ref().map(|e| &e.headers);
                headers
                    .and_then(|h| h.get("x-chaski-dlq-group"))
                    .is_some_and(|v| v == g)
            });
            let wanted = sequences.is_empty() || sequences.contains(&d.sequence);
            if of_group && wanted && found.len() < limit && bytes < MAX_READ_BYTES {
                bytes += payload_len(&d);
                found.push(d);
            }
        }
    }
    sort_by_time(&mut found);
    Ok(found)
}

/// Redrives dead-lettered events from `<stream>.dlq` back into `<stream>`.
///
/// Optionally filters by `consumer_group` and/or specific `dlq_sequences`.
///
/// # Errors
/// Returns [`crate::BrokerError`] if publishing back to `<stream>` fails.
pub async fn redrive_dlq(
    broker: &Broker,
    namespace: &str,
    stream: &str,
    consumer_group: Option<&str>,
    dlq_sequences: &[u64],
    limit: usize,
) -> BrokerResult<RedriveReport> {
    let ns = normalize_namespace(namespace);
    let dlq_name = format!("{stream}.dlq");
    let deliveries =
        dead_letters(broker, &ns, &dlq_name, consumer_group, dlq_sequences, limit).await?;

    let mut message_ids = Vec::new();

    for d in deliveries {
        let Some(env) = d.event else {
            continue;
        };
        let mut clean_headers = env.headers.clone();
        clean_headers.remove("x-chaski-dlq-reason");
        clean_headers.remove("x-chaski-dlq-group");
        clean_headers.remove("x-chaski-dlq-source");
        clean_headers.insert(
            "x-chaski-redriven-from-dlq-seq".to_owned(),
            d.sequence.to_string(),
        );

        let fresh = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            time_ns: 0,
            headers: clean_headers,
            ..env
        };
        let outcome = broker.publish(&ns, stream, fresh).await?;
        message_ids.push(outcome.message_id);
    }

    Ok(RedriveReport {
        target_stream: stream.to_owned(),
        dlq_stream: dlq_name,
        redriven_count: message_ids.len(),
        message_ids,
    })
}
