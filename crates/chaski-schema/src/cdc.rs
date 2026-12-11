//! Consumer-Driven Contracts (CDC), Tool Schema Registry helpers, and pluggable Schema Upcasters.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::SchemaFormat;
use crate::error::{SchemaError, SchemaResult};
use crate::json_format::JsonSchemaFormat;
use crate::registry::SchemaRegistry;
use crate::types::{ContractMetadata, RegisteredSchema, SchemaType};

/// Consumer-Driven Contract registered by a specific downstream agent for a schema `subject`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerContract {
    /// Subject name (e.g. `"orders-value"`).
    pub subject: String,
    /// Downstream agent or service ID (e.g. `"billing-agent"`).
    pub consumer_agent_id: String,
    /// Top-level JSON property names this consumer requires to exist.
    #[serde(default)]
    pub required_fields: Vec<String>,
    /// Required enum values per field name (e.g. `"status" -> ["PAID", "REFUNDED"]`).
    #[serde(default)]
    pub required_enum_values: HashMap<String, Vec<String>>,
    /// Representative payloads this consumer expects to remain valid under the candidate schema.
    #[serde(default)]
    pub example_payloads: Vec<Value>,
}

/// Per-consumer compatibility report returned when verifying a candidate schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerContractReport {
    /// Downstream consumer agent ID.
    pub consumer_agent_id: String,
    /// `true` if the candidate schema satisfies this consumer's contract.
    pub passed: bool,
    /// Breaking issues found for this specific consumer.
    pub failures: Vec<String>,
}

/// In-memory thread-safe Consumer-Driven Contract registry (keyed by `(subject, consumer_agent_id)`).
#[derive(Debug, Default)]
pub struct CdcRegistry {
    contracts: RwLock<HashMap<(String, String), ConsumerContract>>,
}

impl CdcRegistry {
    /// Creates an empty [`CdcRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or updates a [`ConsumerContract`] for `(subject, consumer_agent_id)`.
    pub fn register(&self, contract: ConsumerContract) {
        let key = (contract.subject.clone(), contract.consumer_agent_id.clone());
        let mut guard = self
            .contracts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(key, contract);
    }

    /// Lists all registered consumer contracts for `subject`.
    #[must_use]
    pub fn list_for_subject(&self, subject: &str) -> Vec<ConsumerContract> {
        let guard = self
            .contracts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out: Vec<ConsumerContract> = guard
            .values()
            .filter(|c| c.subject == subject)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.consumer_agent_id.cmp(&b.consumer_agent_id));
        out
    }

    /// Evaluates a candidate JSON Schema against all consumer contracts registered for `subject`,
    /// reporting exact per-agent `PASS` / `FAIL` results.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidSchema`] if `candidate_json_schema` is not valid JSON Schema.
    pub fn verify_candidate_json_schema(
        &self,
        subject: &str,
        candidate_json_schema: &str,
    ) -> SchemaResult<Vec<ConsumerContractReport>> {
        let parsed: Value = serde_json::from_str(candidate_json_schema)
            .map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let props = parsed.get("properties").and_then(Value::as_object);
        let contracts = self.list_for_subject(subject);

        let mut reports = Vec::with_capacity(contracts.len());
        for c in contracts {
            let mut failures = Vec::new();

            for field in &c.required_fields {
                let exists = props.is_some_and(|p| p.contains_key(field));
                if !exists {
                    failures.push(format!("missing required property '{field}'"));
                }
            }

            for (field, expected_vals) in &c.required_enum_values {
                let field_enum = props
                    .and_then(|p| p.get(field))
                    .and_then(|f| f.get("enum"))
                    .and_then(Value::as_array);
                if let Some(arr) = field_enum {
                    for req in expected_vals {
                        let found = arr.iter().any(|v| v.as_str() == Some(req.as_str()));
                        if !found {
                            failures.push(format!("enum '{field}' removed expected value '{req}'"));
                        }
                    }
                }
            }

            for (idx, example) in c.example_payloads.iter().enumerate() {
                let bytes = serde_json::to_vec(example).unwrap_or_default();
                if let Err(err) =
                    JsonSchemaFormat.validate_payload(candidate_json_schema, &[], &bytes)
                {
                    failures.push(format!("example[{idx}] failed validation: {err}"));
                }
            }

            reports.push(ConsumerContractReport {
                consumer_agent_id: c.consumer_agent_id,
                passed: failures.is_empty(),
                failures,
            });
        }

        Ok(reports)
    }
}

/// Registers versioned MCP/LLM tool `inputSchema` (and optional `outputSchema`) inside [`SchemaRegistry`].
///
/// # Errors
/// Returns [`SchemaError`] if either schema is invalid or incompatible with prior versions.
pub fn register_tool_schema(
    registry: &SchemaRegistry,
    tool_name: &str,
    input_schema: &str,
    output_schema: Option<&str>,
    owner: &str,
) -> SchemaResult<(RegisteredSchema, Option<RegisteredSchema>)> {
    let meta = ContractMetadata {
        owner: owner.to_owned(),
        description: format!("Tool schema contract for '{tool_name}'"),
        ..ContractMetadata::default()
    };
    let input_subject = format!("tool:{tool_name}:input");
    let input = registry.register(
        &input_subject,
        SchemaType::Json,
        input_schema,
        vec![],
        meta.clone(),
    )?;

    let output = if let Some(out_raw) = output_schema {
        let output_subject = format!("tool:{tool_name}:output");
        Some(registry.register(&output_subject, SchemaType::Json, out_raw, vec![], meta)?)
    } else {
        None
    };

    Ok((input, output))
}

/// Pluggable schema upcaster transforming a payload from version `v` to `v + 1` on read/replay.
pub trait Upcaster: Send + Sync + std::fmt::Debug {
    /// Subject this upcaster applies to.
    fn subject(&self) -> &str;
    /// Source schema version.
    fn source_version(&self) -> u32;
    /// Target schema version.
    fn target_version(&self) -> u32;
    /// Transforms `payload` from `source_version()` to `target_version()`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the payload cannot be upcast.
    fn upcast(&self, payload: Value) -> SchemaResult<Value>;
}

/// Composable chain of [`Upcaster`]s that upgrades historical events (`v1 -> v2 -> ... -> target`).
#[derive(Debug, Default)]
pub struct UpcasterPipeline {
    upcasters: Vec<Arc<dyn Upcaster>>,
}

impl UpcasterPipeline {
    /// Creates an empty [`UpcasterPipeline`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an [`Upcaster`] step in the pipeline.
    pub fn register(&mut self, upcaster: Arc<dyn Upcaster>) {
        self.upcasters.push(upcaster);
    }

    /// Upcasts `payload` for `subject` from `current_version` up to `target_version`.
    /// Returns `(upgraded_payload, final_version)`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if any upcaster step fails.
    pub fn upcast_to(
        &self,
        subject: &str,
        mut current_version: u32,
        target_version: u32,
        mut payload: Value,
    ) -> SchemaResult<(Value, u32)> {
        while current_version < target_version {
            let Some(step) = self
                .upcasters
                .iter()
                .find(|u| u.subject() == subject && u.source_version() == current_version)
            else {
                break;
            };
            payload = step.upcast(payload)?;
            current_version = step.target_version();
        }
        Ok((payload, current_version))
    }
}
