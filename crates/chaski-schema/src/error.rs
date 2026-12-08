//! Error types for `chaski-schema`.

use thiserror::Error;

/// Result alias for schema registry operations.
pub type SchemaResult<T> = Result<T, SchemaError>;

/// Errors returned by [`crate::SchemaRegistry`] and [`crate::SchemaFormat`] implementations.
#[derive(Debug, Error)]
pub enum SchemaError {
    /// Schema definition could not be parsed or compiled.
    #[error("invalid schema definition: {0}")]
    InvalidSchema(String),

    /// Payload failed validation against the schema.
    #[error("payload validation failed: {0}")]
    ValidationFailed(String),

    /// Candidate schema violates the subject's compatibility mode.
    #[error("incompatible schema: {0}")]
    IncompatibleSchema(String),

    /// Subject does not exist (or all versions were deleted).
    #[error("subject not found: {0}")]
    SubjectNotFound(String),

    /// Specific version does not exist in subject.
    #[error("version {version} not found for subject '{subject}'")]
    VersionNotFound {
        /// Subject name.
        subject: String,
        /// Version number.
        version: u32,
    },

    /// Global schema ID not found.
    #[error("schema id {0} not found")]
    SchemaNotFound(u32),

    /// Circular schema reference detected.
    #[error("circular schema reference detected: {0}")]
    ReferenceCycle(String),

    /// Underlying `redb` store error.
    #[error("schema store error: {0}")]
    Store(String),

    /// I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON serialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}
