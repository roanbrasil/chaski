//! Core schema registry types: formats, compatibility modes, references, and contract metadata.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Supported schema format identifiers (Confluent-compatible names).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SchemaType {
    /// JSON Schema (Draft 2020-12 / Draft-07).
    Json,
    /// Apache Avro.
    Avro,
    /// Protocol Buffers (proto2/proto3).
    Protobuf,
}

impl fmt::Display for SchemaType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json => f.write_str("JSON"),
            Self::Avro => f.write_str("AVRO"),
            Self::Protobuf => f.write_str("PROTOBUF"),
        }
    }
}

impl FromStr for SchemaType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "JSON" | "JSONSCHEMA" => Ok(Self::Json),
            "AVRO" => Ok(Self::Avro),
            "PROTOBUF" | "PROTO" => Ok(Self::Protobuf),
            other => Err(format!("unsupported schema type: {other}")),
        }
    }
}

/// Confluent-compatible schema evolution compatibility modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CompatibilityMode {
    /// No compatibility checks performed.
    None,
    /// New schema can read data written with the previous version.
    #[default]
    Backward,
    /// Previous version can read data written with the new schema.
    Forward,
    /// Both backward and forward compatible with the previous version.
    Full,
    /// Backward compatible against all previous versions.
    BackwardTransitive,
    /// Forward compatible against all previous versions.
    ForwardTransitive,
    /// Full compatibility against all previous versions.
    FullTransitive,
}

impl FromStr for CompatibilityMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "NONE" => Ok(Self::None),
            "BACKWARD" => Ok(Self::Backward),
            "FORWARD" => Ok(Self::Forward),
            "FULL" => Ok(Self::Full),
            "BACKWARD_TRANSITIVE" => Ok(Self::BackwardTransitive),
            "FORWARD_TRANSITIVE" => Ok(Self::ForwardTransitive),
            "FULL_TRANSITIVE" => Ok(Self::FullTransitive),
            other => Err(format!("unsupported compatibility mode: {other}")),
        }
    }
}

/// Reference/import from one schema to another registered subject version.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SchemaReference {
    /// Import name (e.g. `"common.proto"` or `"address.json"`).
    pub name: String,
    /// Target subject in the registry.
    pub subject: String,
    /// Target version in the registry.
    pub version: u32,
}

/// Resolved schema reference ready for format compilation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedReference {
    /// Import name.
    pub name: String,
    /// Schema format of the referenced schema.
    pub schema_type: SchemaType,
    /// Raw schema text.
    pub raw_schema: String,
}

/// Governance and contract metadata attached to a schema subject/version.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractMetadata {
    /// Owning team or agent identity.
    #[serde(default)]
    pub owner: String,
    /// Human-readable description of the contract.
    #[serde(default)]
    pub description: String,
    /// Marks the contract as deprecated.
    #[serde(default)]
    pub deprecated: bool,
    /// Free-form governance tags.
    #[serde(default)]
    pub tags: Vec<String>,
    /// `JSONPath` / dot-notation field paths marked as PII.
    #[serde(default)]
    pub pii_fields: Vec<String>,
}

/// Persisted schema version entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredSchema {
    /// Global unique schema ID.
    pub id: u32,
    /// Subject name (e.g. `"orders-value"`).
    pub subject: String,
    /// 1-based monotonic version number within `subject`.
    pub version: u32,
    /// Schema format.
    pub schema_type: SchemaType,
    /// Raw schema definition string.
    pub schema: String,
    /// Referenced/imported schemas.
    #[serde(default)]
    pub references: Vec<SchemaReference>,
    /// Soft-delete flag.
    #[serde(default)]
    pub deleted: bool,
    /// Governance & PII contract metadata.
    #[serde(default)]
    pub metadata: ContractMetadata,
}

/// Result of a compatibility evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompatibilityReport {
    /// `true` if compatible under the evaluated mode.
    pub is_compatible: bool,
    /// Diagnostic messages explaining any incompatibilities.
    #[serde(default)]
    pub messages: Vec<String>,
}

impl CompatibilityReport {
    /// Constructs a compatible report.
    #[must_use]
    pub const fn compatible() -> Self {
        Self {
            is_compatible: true,
            messages: Vec::new(),
        }
    }

    /// Constructs an incompatible report with diagnostic reasons.
    #[must_use]
    pub const fn incompatible(messages: Vec<String>) -> Self {
        Self {
            is_compatible: false,
            messages,
        }
    }
}

/// Structural diff between two schema versions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDiff {
    /// Newly added fields.
    pub added_fields: Vec<String>,
    /// Removed fields.
    pub removed_fields: Vec<String>,
    /// Fields whose type or requiredness changed.
    pub changed_fields: Vec<String>,
}

/// Lint warning produced by `chaski schema lint`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LintWarning {
    /// Machine-readable rule code (e.g. `"CHASKI_LINT_001"`).
    pub code: String,
    /// Human-readable recommendation.
    pub message: String,
}
