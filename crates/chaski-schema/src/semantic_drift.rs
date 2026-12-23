//! Semantic Contract Drift Detection for Event-Driven Agentic Architectures.
//!
//! Traditional Schema Registries only validate **structural compatibility** (field names, JSON/Avro
//! types, required keys). A producer can emit an event with an identical schema—e.g.
//! `{"status": "ACTIVE", "confidence": 0.85}`—while silently changing the business meaning of
//! `"ACTIVE"` (from *"establishment operating"* to *"record enabled in CRM"*) or the semantics of
//! `"confidence"` (from *"geocoding confidence"* to *"category classification confidence"*).
//!
//! [`SemanticDriftDetector`] registers versioned [`SemanticContract`] specifications alongside
//! structural schemas and detects:
//! - **Semantic drift** (meaning embedding cosine shift, enum definition change, or unit change on
//!   a structurally identical contract),
//! - **Policy drift** (governance/business rule version change),
//! - **Runtime data drift** (live payloads violating expected numeric bounds or governed enum sets).

use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

/// Category of contract or runtime drift detected by [`SemanticDriftDetector`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftDimension {
    /// Structural schema difference.
    Schema,
    /// Business meaning, enum semantics, or measurement unit changed.
    Semantic,
    /// Live payload distribution or value bounds drifted from contract expectations.
    Data,
    /// Governance, compliance, or decision policy version changed.
    Policy,
}

/// Severity classification for a detected drift finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftSeverity {
    /// No drift detected.
    None,
    /// Informational / non-breaking shift.
    Low,
    /// Moderate shift that warrants agent review.
    Medium,
    /// High-risk shift likely to cause misinterpretation by consumer agents.
    High,
    /// Breaking semantic/unit/enum drift on a structurally compatible contract.
    Critical,
}

/// Semantic contract specification for a single event field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldSemanticSpec {
    /// Dot-separated JSON field path (e.g. `"status"`, `"confidence"`, `"location.accuracy"`).
    pub field_path: String,
    /// Human- and agent-readable business definition of the field.
    pub business_meaning: String,
    /// Optional normalized semantic embedding vector representing `business_meaning`.
    #[serde(default)]
    pub meaning_embedding: Vec<f32>,
    /// Optional measurement unit (e.g. `"meters"`, `"USD"`, `"probability_0_to_1"`).
    #[serde(default)]
    pub unit: Option<String>,
    /// Optional mapping of enum values to their semantic definitions.
    #[serde(default)]
    pub enum_meanings: BTreeMap<String, String>,
    /// Optional expected inclusive numeric bounds `(min, max)` for runtime data-drift checks.
    #[serde(default)]
    pub expected_range: Option<(f64, f64)>,
}

/// Versioned semantic contract bound to a Schema Registry subject.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SemanticContract {
    /// Schema Registry subject (e.g. `"poi.status.changed"`).
    pub subject: String,
    /// Monotonic contract version.
    pub version: u32,
    /// Fingerprint of the underlying structural schema (e.g. JSON Schema SHA-256).
    #[serde(default)]
    pub structural_schema_fingerprint: String,
    /// Governance or business policy version governing this contract.
    #[serde(default)]
    pub policy_version: String,
    /// Semantic field specifications keyed by `field_path`.
    #[serde(default)]
    pub fields: BTreeMap<String, FieldSemanticSpec>,
}

/// Single drift finding emitted during contract evolution or runtime payload inspection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldDriftFinding {
    /// Affected field path (or `"$contract"` for contract-wide policy changes).
    pub field_path: String,
    /// Drift category.
    pub dimension: DriftDimension,
    /// Severity level.
    pub severity: DriftSeverity,
    /// Cosine similarity between baseline and candidate meaning embeddings, when available.
    #[serde(default)]
    pub cosine_similarity: Option<f32>,
    /// Human-readable explanation for governance & audit trails.
    pub reason: String,
    /// True when a traditional structural schema registry would still consider this compatible.
    pub structurally_compatible: bool,
}

/// Comparison report between two versions of a [`SemanticContract`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SemanticDriftReport {
    /// Subject evaluated.
    pub subject: String,
    /// Baseline contract version.
    pub baseline_version: u32,
    /// Candidate contract version.
    pub candidate_version: u32,
    /// True if both versions share the same non-empty `structural_schema_fingerprint`.
    pub structurally_identical: bool,
    /// True if any finding has severity `High` or `Critical`.
    pub breaking_semantic_drift: bool,
    /// Highest severity across all findings.
    pub max_severity: DriftSeverity,
    /// Detailed findings.
    pub findings: Vec<FieldDriftFinding>,
}

/// Runtime data-drift evaluation of a single live event payload against the active contract.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeObservationReport {
    /// Subject evaluated.
    pub subject: String,
    /// Active contract version used (or `None` if no contract is registered).
    pub contract_version: Option<u32>,
    /// True if any runtime drift finding was detected.
    pub drift_detected: bool,
    /// Findings for this payload.
    pub findings: Vec<FieldDriftFinding>,
}

/// Operational metrics for semantic contract drift detection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticDriftStats {
    /// Distinct subjects with registered semantic contracts.
    pub subjects_tracked: usize,
    /// Total semantic contract versions registered.
    pub contracts_registered: u64,
    /// Contract evolutions flagged with breaking semantic drift.
    pub breaking_drifts_detected: u64,
    /// Total runtime payloads inspected.
    pub runtime_events_observed: u64,
    /// Runtime payloads exhibiting data/enum drift.
    pub runtime_drifts_detected: u64,
}

/// Registry and detector for Semantic Contract Drift and Runtime Data Drift.
#[derive(Debug)]
pub struct SemanticDriftDetector {
    contracts: RwLock<HashMap<String, Vec<SemanticContract>>>,
    similarity_threshold: f32,
    contracts_registered: AtomicU64,
    breaking_drifts_detected: AtomicU64,
    runtime_events_observed: AtomicU64,
    runtime_drifts_detected: AtomicU64,
}

impl Default for SemanticDriftDetector {
    fn default() -> Self {
        Self::new(0.85)
    }
}

impl SemanticDriftDetector {
    /// Creates a new [`SemanticDriftDetector`] with the given cosine similarity threshold
    /// below which a field's `meaning_embedding` shift is flagged as semantic drift.
    #[must_use]
    pub fn new(similarity_threshold: f32) -> Self {
        Self {
            contracts: RwLock::new(HashMap::new()),
            similarity_threshold: similarity_threshold.clamp(0.0, 1.0),
            contracts_registered: AtomicU64::new(0),
            breaking_drifts_detected: AtomicU64::new(0),
            runtime_events_observed: AtomicU64::new(0),
            runtime_drifts_detected: AtomicU64::new(0),
        }
    }

    /// Registers a [`SemanticContract`] version. If a previous version exists for the same
    /// `subject`, compares the new version against the latest baseline and returns a
    /// [`SemanticDriftReport`].
    pub fn register_contract(&self, contract: SemanticContract) -> Option<SemanticDriftReport> {
        let mut guard = self
            .contracts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let history = guard.entry(contract.subject.clone()).or_default();
        let report = history
            .last()
            .map(|baseline| self.compare_contracts(baseline, &contract));
        history.push(contract);
        self.contracts_registered.fetch_add(1, Ordering::Relaxed);
        if let Some(ref r) = report
            && r.breaking_semantic_drift
        {
            self.breaking_drifts_detected
                .fetch_add(1, Ordering::Relaxed);
        }
        report
    }

    /// Returns all registered contract versions for `subject`.
    #[must_use]
    pub fn list_contracts(&self, subject: &str) -> Vec<SemanticContract> {
        let guard = self
            .contracts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(subject).cloned().unwrap_or_default()
    }

    /// Compares a `baseline` and `candidate` [`SemanticContract`] and returns a detailed
    /// [`SemanticDriftReport`].
    #[must_use]
    pub fn compare_contracts(
        &self,
        baseline: &SemanticContract,
        candidate: &SemanticContract,
    ) -> SemanticDriftReport {
        let structurally_identical = !baseline.structural_schema_fingerprint.is_empty()
            && baseline.structural_schema_fingerprint == candidate.structural_schema_fingerprint;
        let mut findings = Vec::new();

        if !baseline.policy_version.is_empty()
            && !candidate.policy_version.is_empty()
            && baseline.policy_version != candidate.policy_version
        {
            findings.push(FieldDriftFinding {
                field_path: "$contract".to_owned(),
                dimension: DriftDimension::Policy,
                severity: DriftSeverity::High,
                cosine_similarity: None,
                reason: format!(
                    "policy version changed from '{}' to '{}'",
                    baseline.policy_version, candidate.policy_version
                ),
                structurally_compatible: structurally_identical,
            });
        }

        for (path, old_field) in &baseline.fields {
            let Some(new_field) = candidate.fields.get(path) else {
                findings.push(FieldDriftFinding {
                    field_path: path.clone(),
                    dimension: DriftDimension::Schema,
                    severity: DriftSeverity::High,
                    cosine_similarity: None,
                    reason: format!("governed field '{path}' removed from semantic contract"),
                    structurally_compatible: false,
                });
                continue;
            };
            self.compare_field(
                path,
                old_field,
                new_field,
                structurally_identical,
                &mut findings,
            );
        }

        let max_severity = findings
            .iter()
            .map(|f| f.severity)
            .max()
            .unwrap_or(DriftSeverity::None);
        let breaking_semantic_drift = max_severity >= DriftSeverity::High;

        SemanticDriftReport {
            subject: candidate.subject.clone(),
            baseline_version: baseline.version,
            candidate_version: candidate.version,
            structurally_identical,
            breaking_semantic_drift,
            max_severity,
            findings,
        }
    }

    fn compare_field(
        &self,
        path: &str,
        old_field: &FieldSemanticSpec,
        new_field: &FieldSemanticSpec,
        structurally_identical: bool,
        findings: &mut Vec<FieldDriftFinding>,
    ) {
        // 1. Measurement unit change on same field (e.g., meters -> feet, 0..1 -> 0..100).
        if old_field.unit != new_field.unit
            && (old_field.unit.is_some() || new_field.unit.is_some())
        {
            findings.push(FieldDriftFinding {
                field_path: path.to_owned(),
                dimension: DriftDimension::Semantic,
                severity: DriftSeverity::Critical,
                cosine_similarity: None,
                reason: format!(
                    "unit changed from {:?} to {:?} while field name stayed identical",
                    old_field.unit, new_field.unit
                ),
                structurally_compatible: structurally_identical,
            });
        }

        // 2. Enum symbol redefinition (same enum literal, different business meaning).
        for (symbol, old_def) in &old_field.enum_meanings {
            if let Some(new_def) = new_field.enum_meanings.get(symbol)
                && old_def.trim() != new_def.trim()
            {
                findings.push(FieldDriftFinding {
                    field_path: format!("{path}.{symbol}"),
                    dimension: DriftDimension::Semantic,
                    severity: DriftSeverity::Critical,
                    cosine_similarity: None,
                    reason: format!(
                        "enum value '{symbol}' changed meaning from '{old_def}' to '{new_def}'"
                    ),
                    structurally_compatible: structurally_identical,
                });
            }
        }

        // 3. Semantic meaning shift via embedding cosine similarity or text divergence.
        if !old_field.meaning_embedding.is_empty() && !new_field.meaning_embedding.is_empty() {
            let sim = cosine_similarity(&old_field.meaning_embedding, &new_field.meaning_embedding);
            if sim < self.similarity_threshold {
                findings.push(FieldDriftFinding {
                    field_path: path.to_owned(),
                    dimension: DriftDimension::Semantic,
                    severity: DriftSeverity::Critical,
                    cosine_similarity: Some(sim),
                    reason: format!(
                        "business meaning drifted (cosine={sim:.3} < threshold={:.3}): '{}' -> '{}'",
                        self.similarity_threshold,
                        old_field.business_meaning,
                        new_field.business_meaning
                    ),
                    structurally_compatible: structurally_identical,
                });
            }
        } else if old_field.business_meaning.trim() != new_field.business_meaning.trim() {
            findings.push(FieldDriftFinding {
                field_path: path.to_owned(),
                dimension: DriftDimension::Semantic,
                severity: DriftSeverity::High,
                cosine_similarity: None,
                reason: format!(
                    "business meaning text changed: '{}' -> '{}'",
                    old_field.business_meaning, new_field.business_meaning
                ),
                structurally_compatible: structurally_identical,
            });
        }
    }

    /// Evaluates a live event JSON payload against the latest registered [`SemanticContract`]
    /// for `subject`, detecting runtime value-bound and enum-vocabulary drift.
    pub fn observe_event(
        &self,
        subject: &str,
        payload: &serde_json::Value,
    ) -> RuntimeObservationReport {
        self.runtime_events_observed.fetch_add(1, Ordering::Relaxed);
        let latest = {
            let guard = self
                .contracts
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.get(subject).and_then(|v| v.last()).cloned()
        };

        let Some(contract) = latest else {
            return RuntimeObservationReport {
                subject: subject.to_owned(),
                contract_version: None,
                drift_detected: false,
                findings: Vec::new(),
            };
        };

        let mut findings = Vec::new();
        for (path, spec) in &contract.fields {
            let Some(val) = lookup_dot_path(payload, path) else {
                continue;
            };

            if let Some((min_v, max_v)) = spec.expected_range
                && let Some(num) = val.as_f64()
                && (num < min_v || num > max_v)
            {
                findings.push(FieldDriftFinding {
                    field_path: path.clone(),
                    dimension: DriftDimension::Data,
                    severity: DriftSeverity::High,
                    cosine_similarity: None,
                    reason: format!(
                        "runtime value {num} outside expected semantic range [{min_v}, {max_v}]"
                    ),
                    structurally_compatible: true,
                });
            }

            if !spec.enum_meanings.is_empty()
                && let Some(s) = val.as_str()
                && !spec.enum_meanings.contains_key(s)
            {
                findings.push(FieldDriftFinding {
                    field_path: path.clone(),
                    dimension: DriftDimension::Data,
                    severity: DriftSeverity::Medium,
                    cosine_similarity: None,
                    reason: format!(
                        "undocumented enum value '{s}' not present in semantic contract vocabulary"
                    ),
                    structurally_compatible: true,
                });
            }
        }

        let drift_detected = !findings.is_empty();
        if drift_detected {
            self.runtime_drifts_detected.fetch_add(1, Ordering::Relaxed);
        }

        RuntimeObservationReport {
            subject: subject.to_owned(),
            contract_version: Some(contract.version),
            drift_detected,
            findings,
        }
    }

    /// Returns aggregate operational metrics.
    #[must_use]
    pub fn stats(&self) -> SemanticDriftStats {
        let subjects_tracked = self
            .contracts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        SemanticDriftStats {
            subjects_tracked,
            contracts_registered: self.contracts_registered.load(Ordering::Relaxed),
            breaking_drifts_detected: self.breaking_drifts_detected.load(Ordering::Relaxed),
            runtime_events_observed: self.runtime_events_observed.load(Ordering::Relaxed),
            runtime_drifts_detected: self.runtime_drifts_detected.load(Ordering::Relaxed),
        }
    }
}

fn lookup_dot_path<'a>(value: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let mut dot = 0.0_f64;
    let mut na = 0.0_f64;
    let mut nb = 0.0_f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let xf = f64::from(x);
        let yf = f64::from(y);
        dot += xf * yf;
        na += xf * xf;
        nb += yf * yf;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom <= f64::EPSILON {
        0.0
    } else {
        #[allow(clippy::cast_possible_truncation)]
        {
            (dot / denom) as f32
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    #[allow(clippy::too_many_lines)]
    fn detects_silent_semantic_drift_on_structurally_identical_contract() {
        let detector = SemanticDriftDetector::default();

        // v1: { "status": "ACTIVE", "confidence": 0.85 }
        let mut fields_v1 = BTreeMap::new();
        fields_v1.insert(
            "status".to_owned(),
            FieldSemanticSpec {
                field_path: "status".to_owned(),
                business_meaning: "Establishment is physically operating".to_owned(),
                meaning_embedding: vec![1.0, 0.0, 0.0],
                unit: None,
                enum_meanings: BTreeMap::from([(
                    "ACTIVE".to_owned(),
                    "Establishment operating".to_owned(),
                )]),
                expected_range: None,
            },
        );
        fields_v1.insert(
            "confidence".to_owned(),
            FieldSemanticSpec {
                field_path: "confidence".to_owned(),
                business_meaning: "Confidence in geographic coordinates".to_owned(),
                meaning_embedding: vec![0.0, 1.0, 0.0],
                unit: Some("probability_0_to_1".to_owned()),
                enum_meanings: BTreeMap::new(),
                expected_range: Some((0.0, 1.0)),
            },
        );

        let first = detector.register_contract(SemanticContract {
            subject: "poi.status.changed".to_owned(),
            version: 1,
            structural_schema_fingerprint: "sha256:identical-json-schema".to_owned(),
            policy_version: "poi-gov-v1".to_owned(),
            fields: fields_v1,
        });
        assert!(first.is_none());

        // v2: IDENTICAL structural schema, but ACTIVE now means "CRM record enabled" and
        // confidence now means "category classification confidence" in percentage 0..100!
        let mut fields_v2 = BTreeMap::new();
        fields_v2.insert(
            "status".to_owned(),
            FieldSemanticSpec {
                field_path: "status".to_owned(),
                business_meaning: "Record enabled in internal CRM system".to_owned(),
                meaning_embedding: vec![0.1, 0.0, 0.99],
                unit: None,
                enum_meanings: BTreeMap::from([(
                    "ACTIVE".to_owned(),
                    "Record enabled in system".to_owned(),
                )]),
                expected_range: None,
            },
        );
        fields_v2.insert(
            "confidence".to_owned(),
            FieldSemanticSpec {
                field_path: "confidence".to_owned(),
                business_meaning: "Confidence in category classification".to_owned(),
                meaning_embedding: vec![0.0, 0.2, 0.98],
                unit: Some("percentage_0_to_100".to_owned()),
                enum_meanings: BTreeMap::new(),
                expected_range: Some((0.0, 100.0)),
            },
        );

        let report = detector.register_contract(SemanticContract {
            subject: "poi.status.changed".to_owned(),
            version: 2,
            structural_schema_fingerprint: "sha256:identical-json-schema".to_owned(),
            policy_version: "poi-gov-v1".to_owned(),
            fields: fields_v2,
        });
        assert!(report.is_some());
        if let Some(r) = report {
            assert!(r.structurally_identical);
            assert!(r.breaking_semantic_drift);
            assert_eq!(r.max_severity, DriftSeverity::Critical);
            assert!(r.findings.len() >= 3);
            assert!(r.findings.iter().all(|f| f.structurally_compatible));
        }

        // Runtime observation: value outside [0, 100] and unknown enum triggers Data drift.
        let obs = detector.observe_event(
            "poi.status.changed",
            &json!({ "status": "PENDING_REVIEW", "confidence": 142.5 }),
        );
        assert!(obs.drift_detected);
        assert_eq!(obs.findings.len(), 2);

        let stats = detector.stats();
        assert_eq!(stats.subjects_tracked, 1);
        assert_eq!(stats.contracts_registered, 2);
        assert_eq!(stats.breaking_drifts_detected, 1);
        assert_eq!(stats.runtime_events_observed, 1);
        assert_eq!(stats.runtime_drifts_detected, 1);
    }
}
