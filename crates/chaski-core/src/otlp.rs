//! Native OpenTelemetry OTLP/HTTP JSON trace conversion & structured NDJSON audit export.
//!
//! Converts Chaski [`CausationGraph`] DAGs into valid `opentelemetry.proto.trace.v1.TracesData`
//! JSON payloads (compatible with Jaeger, Grafana Tempo, and any OTLP/HTTP collector) and
//! exports audit or domain streams as newline-delimited JSON (`application/x-ndjson`) for SIEMs.

use std::fmt::Write as _;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::broker::Broker;
use crate::error::BrokerResult;
use crate::observability::{CausationGraph, CausationNode};

/// Converts a Chaski [`CausationGraph`] into an OpenTelemetry OTLP/HTTP JSON `TracesData` object.
///
/// - Uses the W3C `traceparent` (`00-<32hex>-<16hex>-<flags>`) when present on an event, or
///   deterministically derives a 32-hex `traceId` from `correlation_id`/`task_id` and a 16-hex
///   `spanId` from `event_id`.
/// - Links child spans via `parentSpanId` derived from `causation_id`.
#[must_use]
pub fn causation_graph_to_otlp_json(graph: &CausationGraph, service_name: &str) -> Value {
    let mut spans = Vec::with_capacity(graph.nodes.len());
    for node in &graph.nodes {
        let (trace_id, span_id) = extract_or_derive_ids(node);
        let parent_span_id = if node.causation_id.is_empty() {
            String::new()
        } else {
            derive_hex(&node.causation_id, 16)
        };
        let start_ns = u64::try_from(node.timestamp_ns.max(0)).unwrap_or(0);
        // Represent discrete event emission as a 1ms span if no duration is recorded.
        let end_ns = start_ns.saturating_add(1_000_000);

        let mut attrs = vec![
            otlp_str_attr("chaski.namespace", &node.namespace),
            otlp_str_attr("chaski.stream", &node.stream),
            otlp_str_attr("chaski.event_id", &node.event_id),
            otlp_str_attr("chaski.event_type", &node.event_type),
            otlp_str_attr("chaski.sender", &node.sender),
            otlp_int_attr("chaski.sequence", node.sequence),
            otlp_bool_attr("chaski.is_orphan", node.is_orphan),
        ];
        if !node.task_id.is_empty() {
            attrs.push(otlp_str_attr("chaski.task_id", &node.task_id));
        }
        if !node.correlation_id.is_empty() {
            attrs.push(otlp_str_attr("chaski.correlation_id", &node.correlation_id));
        }
        if !node.causation_id.is_empty() {
            attrs.push(otlp_str_attr("chaski.causation_id", &node.causation_id));
        }

        let mut span = json!({
            "traceId": trace_id,
            "spanId": span_id,
            "name": format!("{} ({})", node.event_type, node.stream),
            "kind": 4, // SPAN_KIND_PRODUCER
            "startTimeUnixNano": start_ns.to_string(),
            "endTimeUnixNano": end_ns.to_string(),
            "attributes": attrs,
            "status": {
                "code": if node.is_orphan { 2 } else { 1 }
            }
        });
        if !parent_span_id.is_empty()
            && let Some(obj) = span.as_object_mut()
        {
            obj.insert("parentSpanId".to_owned(), Value::String(parent_span_id));
        }
        spans.push(span);
    }

    json!({
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        otlp_str_attr("service.name", service_name),
                        otlp_str_attr("telemetry.sdk.name", "chaski"),
                        otlp_str_attr("telemetry.sdk.language", "rust"),
                    ]
                },
                "scopeSpans": [
                    {
                        "scope": {
                            "name": "chaski.causation",
                            "version": env!("CARGO_PKG_VERSION"),
                        },
                        "spans": spans
                    }
                ]
            }
        ]
    })
}

/// Exports events from `namespace/stream` as newline-delimited JSON (`NDJSON`) suitable for
/// SIEM ingestion, compliance archives, or analytics pipelines.
///
/// # Errors
/// Returns [`crate::BrokerError`] if the stream does not exist or cannot be read.
pub async fn export_stream_ndjson(
    broker: &Broker,
    namespace: &str,
    stream: &str,
    from_seq: u64,
    limit: usize,
) -> BrokerResult<String> {
    let deliveries = broker
        .read_events(namespace, stream, from_seq.max(1), limit.clamp(1, 10_000))
        .await?;
    let mut out = String::new();
    for d in deliveries {
        let Some(ev) = d.event else { continue };
        let payload_json: Value = serde_json::from_slice(&ev.payload)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&ev.payload).into_owned()));
        let record = json!({
            "namespace": d.namespace,
            "stream": d.stream,
            "partition": d.partition,
            "sequence": d.sequence,
            "id": ev.id,
            "source": ev.source,
            "type": ev.event_type,
            "sender": ev.sender,
            "task_id": ev.task_id,
            "correlation_id": ev.correlation_id,
            "causation_id": ev.causation_id,
            "traceparent": ev.traceparent,
            "time_ns": ev.time_ns,
            "payload": payload_json,
        });
        if let Ok(line) = serde_json::to_string(&record) {
            out.push_str(&line);
            out.push('\n');
        }
    }
    Ok(out)
}

fn extract_or_derive_ids(node: &CausationNode) -> (String, String) {
    let parts: Vec<&str> = node.traceparent.split('-').collect();
    let trace_id = if parts.len() == 4
        && parts[1].len() == 32
        && parts[1].chars().all(|c| c.is_ascii_hexdigit())
    {
        parts[1].to_ascii_lowercase()
    } else {
        let seed = if !node.correlation_id.is_empty() {
            node.correlation_id.as_str()
        } else if !node.task_id.is_empty() {
            node.task_id.as_str()
        } else {
            node.event_id.as_str()
        };
        derive_hex(seed, 32)
    };

    let span_id = derive_hex(&node.event_id, 16);
    (trace_id, span_id)
}

fn derive_hex(input: &str, hex_len: usize) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut out = String::with_capacity(hex_len);
    for b in digest {
        if out.len() >= hex_len {
            break;
        }
        let _ = write!(&mut out, "{b:02x}");
    }
    out.truncate(hex_len);
    out
}

fn otlp_str_attr(key: &str, val: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": val } })
}

fn otlp_int_attr(key: &str, val: u64) -> Value {
    json!({ "key": key, "value": { "intValue": val.to_string() } })
}

fn otlp_bool_attr(key: &str, val: bool) -> Value {
    json!({ "key": key, "value": { "boolValue": val } })
}
