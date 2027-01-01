//! Agentic Evaluation & Regression Replay Harness (Baseline vs Candidate Drift Gate).
//!
//! Compares a `baseline_stream` against a `candidate_stream` grouped by case key
//! (`correlation_id`, falling back to `partition_key` or event `id`), detects semantic
//! drift at the field level, computes a `pass_rate` against `min_pass_rate` for CI/CD
//! release gating, and records every evaluation run to `_sys.evals`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use bytes::Bytes;
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::Broker;
use crate::envelope::{normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};

/// System audit stream storing completed evaluation reports.
pub const EVALS_AUDIT_STREAM: &str = "_sys.evals";

/// Event type emitted on [`EVALS_AUDIT_STREAM`] after each evaluation comparison.
pub const EVAL_COMPLETED_EVENT_TYPE: &str = "chaski.eval.completed";

/// Request payload for comparing a baseline stream against a candidate stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCompareRequest {
    /// Namespace containing both streams (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Optional human-readable name for this evaluation run.
    #[serde(default)]
    pub name: String,
    /// Reference (golden/baseline) stream name.
    pub baseline_stream: String,
    /// Candidate agent output stream name.
    pub candidate_stream: String,
    /// Optional `event_type` filter (only events matching this type are compared).
    #[serde(default)]
    pub event_type: Option<String>,
    /// Optional allowlist of top-level JSON payload fields to compare.
    /// When empty, all top-level fields (minus `ignore_fields`) are compared.
    #[serde(default)]
    pub compare_fields: Vec<String>,
    /// Top-level JSON payload fields to ignore during drift comparison (e.g. `latency_ms`).
    #[serde(default)]
    pub ignore_fields: Vec<String>,
    /// Distinguish missing top-level fields from explicit nulls. Defaults to false.
    #[serde(default)]
    pub strict_presence: bool,
    /// Minimum required `pass_rate` in `[0.0, 1.0]` for `gate_passed` to be `true`.
    #[serde(default = "default_min_pass_rate")]
    pub min_pass_rate: f64,
    /// Maximum number of events scanned per stream (defaults to `10_000`).
    #[serde(default = "default_eval_limit")]
    pub limit: usize,
}

const fn default_min_pass_rate() -> f64 {
    1.0
}

const fn default_eval_limit() -> usize {
    10_000
}

/// Single field-level difference between baseline and candidate payloads.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FieldDiff {
    /// Name of the drifted field.
    pub field: String,
    /// Value observed in the baseline stream (or `null` if absent).
    pub baseline: serde_json::Value,
    /// Value observed in the candidate stream (or `null` if absent).
    pub candidate: serde_json::Value,
}

/// Per-case drift record reported in [`EvalReport`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaseDrift {
    /// Case identifier (`correlation_id`, `partition_key`, or event `id`).
    pub case_key: String,
    /// Classification: `"drifted"`, `"missing_in_candidate"`, or `"extra_in_candidate"`.
    pub kind: String,
    /// Baseline payload (when present).
    pub baseline_payload: Option<serde_json::Value>,
    /// Candidate payload (when present).
    pub candidate_payload: Option<serde_json::Value>,
    /// Field-level differences when `kind == "drifted"`.
    pub changed_fields: Vec<FieldDiff>,
}

/// Full regression evaluation report returned by [`run_eval_compare`] and archived on `_sys.evals`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalReport {
    /// Unique identifier for this evaluation run.
    pub eval_id: String,
    /// Evaluation run name.
    pub name: String,
    /// Namespace evaluated.
    pub namespace: String,
    /// Baseline stream name.
    pub baseline_stream: String,
    /// Candidate stream name.
    pub candidate_stream: String,
    /// Total baseline cases evaluated.
    pub total_cases: usize,
    /// Number of baseline cases whose candidate output matched without drift.
    pub matched_cases: usize,
    /// Number of baseline cases present in candidate with payload drift.
    pub drifted_cases: usize,
    /// Number of baseline cases missing in the candidate stream.
    pub missing_in_candidate: usize,
    /// Number of extra cases present only in the candidate stream.
    pub extra_in_candidate: usize,
    /// Ratio `matched_cases / total_cases` (`1.0` when `total_cases == 0`).
    pub pass_rate: f64,
    /// Configured CI gate threshold.
    pub min_pass_rate: f64,
    /// `true` when `pass_rate >= min_pass_rate`.
    pub gate_passed: bool,
    /// `false` if `limit` left events out of the comparison. Cases can then look missing or extra.
    #[serde(default)]
    pub complete: bool,
    /// Detailed list of drifted, missing, and extra cases.
    pub drifts: Vec<CaseDrift>,
    /// Timestamp (nanoseconds since epoch) when the evaluation completed.
    pub evaluated_at_ns: i64,
}

/// Executes a baseline-vs-candidate regression evaluation and records the result on `_sys.evals`.
///
/// # Errors
/// Returns [`BrokerError`] if either stream cannot be read or arguments are invalid.
pub async fn run_eval_compare(
    broker: &Broker,
    req: &EvalCompareRequest,
) -> BrokerResult<EvalReport> {
    let report = compare_streams(broker, req).await?;
    archive_report(broker, &report).await;
    Ok(report)
}

/// Compares the streams without archiving the report, for callers that may only read.
///
/// # Errors
/// Returns [`BrokerError`] if streams are missing or requests are invalid.
#[allow(clippy::cast_precision_loss, clippy::too_many_lines)]
pub async fn compare_streams(
    broker: &Broker,
    req: &EvalCompareRequest,
) -> BrokerResult<EvalReport> {
    if req.baseline_stream.trim().is_empty() || req.candidate_stream.trim().is_empty() {
        return Err(BrokerError::InvalidArgument(
            "baseline_stream and candidate_stream must not be empty".to_owned(),
        ));
    }
    if !(0.0..=1.0).contains(&req.min_pass_rate) {
        return Err(BrokerError::InvalidArgument(
            "min_pass_rate must be between 0.0 and 1.0".to_owned(),
        ));
    }

    let ns = normalize_namespace(&req.namespace);
    let limit = req.limit.clamp(1, 50_000);

    let (baseline_map, all_baseline) = load_case_map(
        broker,
        &ns,
        &req.baseline_stream,
        req.event_type.as_deref(),
        limit,
    )
    .await?;
    let (candidate_map, all_candidate) = load_case_map(
        broker,
        &ns,
        &req.candidate_stream,
        req.event_type.as_deref(),
        limit,
    )
    .await?;

    let ignore_set: BTreeSet<&str> = req.ignore_fields.iter().map(String::as_str).collect();
    let compare_set: BTreeSet<&str> = req.compare_fields.iter().map(String::as_str).collect();

    let total_cases = baseline_map.len();
    let mut matched_cases = 0usize;
    let mut drifted_cases = 0usize;
    let mut missing_in_candidate = 0usize;
    let mut extra_in_candidate = 0usize;
    let mut drifts = Vec::new();

    for (case_key, base_val) in &baseline_map {
        let Some(cand_val) = candidate_map.get(case_key) else {
            missing_in_candidate = missing_in_candidate.saturating_add(1);
            drifts.push(CaseDrift {
                case_key: case_key.clone(),
                kind: "missing_in_candidate".to_owned(),
                baseline_payload: Some(base_val.clone()),
                candidate_payload: None,
                changed_fields: Vec::new(),
            });
            continue;
        };

        let diffs = diff_payloads(
            base_val,
            cand_val,
            &compare_set,
            &ignore_set,
            req.strict_presence,
        );
        if diffs.is_empty() {
            matched_cases = matched_cases.saturating_add(1);
        } else {
            drifted_cases = drifted_cases.saturating_add(1);
            drifts.push(CaseDrift {
                case_key: case_key.clone(),
                kind: "drifted".to_owned(),
                baseline_payload: Some(base_val.clone()),
                candidate_payload: Some(cand_val.clone()),
                changed_fields: diffs,
            });
        }
    }

    for (case_key, cand_val) in &candidate_map {
        if !baseline_map.contains_key(case_key) {
            extra_in_candidate = extra_in_candidate.saturating_add(1);
            drifts.push(CaseDrift {
                case_key: case_key.clone(),
                kind: "extra_in_candidate".to_owned(),
                baseline_payload: None,
                candidate_payload: Some(cand_val.clone()),
                changed_fields: Vec::new(),
            });
        }
    }

    if total_cases == 0 {
        return Err(BrokerError::InvalidArgument(
            "baseline has no cases after filtering".to_owned(),
        ));
    }
    let pass_rate = matched_cases as f64 / total_cases as f64;
    let gate_passed = pass_rate >= req.min_pass_rate;

    let eval_id = format!("eval-{}", Uuid::now_v7());
    let name = if req.name.trim().is_empty() {
        format!("{} vs {}", req.baseline_stream, req.candidate_stream)
    } else {
        req.name.clone()
    };

    let report = EvalReport {
        eval_id,
        name,
        namespace: ns.clone(),
        baseline_stream: req.baseline_stream.clone(),
        candidate_stream: req.candidate_stream.clone(),
        total_cases,
        matched_cases,
        drifted_cases,
        missing_in_candidate,
        extra_in_candidate,
        pass_rate,
        min_pass_rate: req.min_pass_rate,
        gate_passed,
        complete: all_baseline && all_candidate,
        drifts,
        evaluated_at_ns: now_ns(),
    };

    Ok(report)
}

/// Persists the report to `_sys.evals`.
async fn archive_report(broker: &Broker, report: &EvalReport) {
    let mut cfg = StreamConfig::new(report.namespace.clone(), EVALS_AUDIT_STREAM.to_owned());
    cfg.schemaless = true;
    let _ = broker.create_stream(cfg);

    if let Ok(bytes) = serde_json::to_vec(report) {
        let env = CloudEventEnvelope {
            id: report.eval_id.clone(),
            source: "chaski://eval-harness".to_owned(),
            event_type: EVAL_COMPLETED_EVENT_TYPE.to_owned(),
            datacontenttype: "application/json".to_owned(),
            payload: Bytes::from(bytes),
            ..Default::default()
        };
        let _ = broker
            .publish(&report.namespace, EVALS_AUDIT_STREAM, env)
            .await;
    }
}

/// Lists the newest `limit` [`EvalReport`]s persisted on `_sys.evals` (most recent last).
///
/// # Errors
/// Returns [`BrokerError`] on storage read failure.
pub async fn list_eval_history(
    broker: &Broker,
    namespace: &str,
    limit: usize,
) -> BrokerResult<Vec<EvalReport>> {
    let ns = normalize_namespace(namespace);
    let limit = limit.clamp(1, 1000);
    let mut scan = match broker.scan_events(&ns, EVALS_AUDIT_STREAM, |_| 1).await {
        Ok(scan) => scan,
        Err(BrokerError::StreamNotFound { .. }) => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };

    let mut reports = VecDeque::new();
    while let Some(page) = scan.next_page(broker, usize::MAX).await? {
        for env in page.into_iter().filter_map(|d| d.event) {
            if let Ok(rep) = serde_json::from_slice::<EvalReport>(&env.payload) {
                if reports.len() == limit {
                    reports.pop_front();
                }
                reports.push_back(rep);
            }
        }
    }
    Ok(reports.into())
}

/// Reads the cases of a stream, and whether `limit` allowed all of them.
async fn load_case_map(
    broker: &Broker,
    ns: &str,
    stream: &str,
    event_type: Option<&str>,
    limit: usize,
) -> BrokerResult<(BTreeMap<String, serde_json::Value>, bool)> {
    let stored = broker.read_all_events(ns, stream, limit).await?;
    let mut map = BTreeMap::new();
    for d in stored.events {
        let Some(env) = d.event else {
            continue;
        };
        if let Some(expected_et) = event_type
            && !expected_et.is_empty()
            && env.event_type != expected_et
        {
            continue;
        }
        let key = if !env.correlation_id.is_empty() {
            env.correlation_id.clone()
        } else if !env.partition_key.is_empty() {
            env.partition_key.clone()
        } else {
            env.id.clone()
        };
        let payload =
            serde_json::from_slice::<serde_json::Value>(&env.payload).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&env.payload).into_owned())
            });
        map.insert(key, payload);
    }
    Ok((map, stored.complete))
}

fn diff_payloads(
    baseline: &serde_json::Value,
    candidate: &serde_json::Value,
    compare_set: &BTreeSet<&str>,
    ignore_set: &BTreeSet<&str>,
    strict_presence: bool,
) -> Vec<FieldDiff> {
    if let (Some(base_obj), Some(cand_obj)) = (baseline.as_object(), candidate.as_object()) {
        let keys: BTreeSet<&str> = if compare_set.is_empty() {
            base_obj
                .keys()
                .chain(cand_obj.keys())
                .map(String::as_str)
                .filter(|k| !ignore_set.contains(k))
                .collect()
        } else {
            compare_set
                .iter()
                .copied()
                .filter(|k| !ignore_set.contains(k))
                .collect()
        };

        let mut diffs = Vec::new();
        for key in keys {
            let b = base_obj.get(key).unwrap_or(&serde_json::Value::Null);
            let c = cand_obj.get(key).unwrap_or(&serde_json::Value::Null);
            if b != c
                || (strict_presence && base_obj.contains_key(key) != cand_obj.contains_key(key))
            {
                diffs.push(FieldDiff {
                    field: key.to_owned(),
                    baseline: b.clone(),
                    candidate: c.clone(),
                });
            }
        }
        diffs
    } else if baseline != candidate {
        vec![FieldDiff {
            field: "$".to_owned(),
            baseline: baseline.clone(),
            candidate: candidate.clone(),
        }]
    } else {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn presence_checks_are_opt_in_and_respect_filters() {
        let empty = BTreeSet::new();
        let amount = BTreeSet::from(["amount"]);
        let a = json!({"amount": null});
        let b = json!({});
        for (left, right) in [(&a, &b), (&b, &a)] {
            assert_eq!(diff_payloads(left, right, &empty, &empty, false).len(), 0);
            assert_eq!(diff_payloads(left, right, &amount, &empty, true).len(), 1);
            assert_eq!(diff_payloads(left, right, &empty, &amount, true).len(), 0);
        }
        assert_eq!(diff_payloads(&a, &a, &empty, &empty, true).len(), 0);
    }
}
