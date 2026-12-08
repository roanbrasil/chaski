//! Unified [`SchemaFormat`] trait implemented by JSON Schema, Avro, and Protobuf engines.

use crate::error::SchemaResult;
use crate::types::{CompatibilityReport, LintWarning, ResolvedReference, SchemaDiff, SchemaType};

/// Pluggable schema format backend.
pub trait SchemaFormat: Send + Sync {
    /// Format identifier handled by this backend.
    fn schema_type(&self) -> SchemaType;

    /// Parses and validates a schema definition and its resolved references.
    ///
    /// # Errors
    /// Returns [`crate::SchemaError::InvalidSchema`] if the definition is malformed.
    fn validate_definition(&self, raw: &str, refs: &[ResolvedReference]) -> SchemaResult<()>;

    /// Validates a message payload against `raw` schema (and its resolved references).
    ///
    /// # Errors
    /// Returns [`crate::SchemaError::ValidationFailed`] if the payload does not conform.
    fn validate_payload(
        &self,
        raw: &str,
        refs: &[ResolvedReference],
        payload: &[u8],
    ) -> SchemaResult<()>;

    /// Checks whether `reader_raw` can safely read data written with `writer_raw`
    /// (i.e. `BACKWARD` compatibility when `writer = old`, `reader = new`;
    /// and `FORWARD` compatibility when `writer = new`, `reader = old`).
    ///
    /// # Errors
    /// Returns [`crate::SchemaError::InvalidSchema`] if either schema fails to parse.
    fn can_read(
        &self,
        writer_raw: &str,
        writer_refs: &[ResolvedReference],
        reader_raw: &str,
        reader_refs: &[ResolvedReference],
    ) -> SchemaResult<CompatibilityReport>;

    /// Extracts field paths annotated as PII directly inside the schema definition.
    fn extract_pii_fields(&self, raw: &str) -> Vec<String>;

    /// Computes a structural field diff from `old_raw` to `new_raw`.
    ///
    /// # Errors
    /// Returns [`crate::SchemaError::InvalidSchema`] if either schema fails to parse.
    fn diff(&self, old_raw: &str, new_raw: &str) -> SchemaResult<SchemaDiff>;

    /// Lints a schema definition for best-practice contract hygiene.
    ///
    /// # Errors
    /// Returns [`crate::SchemaError::InvalidSchema`] if the schema fails to parse.
    fn lint(&self, raw: &str) -> SchemaResult<Vec<LintWarning>>;
}
