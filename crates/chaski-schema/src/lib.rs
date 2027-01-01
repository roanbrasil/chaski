//! Pluggable contract-first Schema Registry (JSON Schema, Avro, Protobuf) for Chaski.

pub mod avro_format;
pub mod cdc;
pub mod error;
pub mod format;
mod json_compat;
pub mod json_format;
pub mod proto_format;
pub mod registry;
pub mod semantic_drift;
pub mod types;

pub use avro_format::AvroSchemaFormat;
pub use cdc::{
    CdcRegistry, ConsumerContract, ConsumerContractReport, Upcaster, UpcasterPipeline,
    register_tool_schema,
};
pub use error::{SchemaError, SchemaResult};
pub use format::SchemaFormat;
pub use json_format::JsonSchemaFormat;
pub use proto_format::ProtobufSchemaFormat;
pub use registry::SchemaRegistry;
pub use semantic_drift::{
    DriftDimension, DriftSeverity, FieldDriftFinding, FieldSemanticSpec, RuntimeObservationReport,
    SemanticContract, SemanticDriftDetector, SemanticDriftReport, SemanticDriftStats,
};
pub use types::{
    CompatibilityMode, CompatibilityReport, ContractMetadata, LintWarning, RegisteredSchema,
    ResolvedReference, SchemaDiff, SchemaReference, SchemaType,
};
