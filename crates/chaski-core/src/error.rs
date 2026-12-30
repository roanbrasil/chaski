//! Error types for `chaski-core`.

use thiserror::Error;

/// Result alias for broker operations.
pub type BrokerResult<T> = Result<T, BrokerError>;

/// Errors returned by [`crate::Broker`].
#[derive(Debug, Error)]
pub enum BrokerError {
    /// An event could not be delivered to another system.
    #[error("delivery failed: {0}")]
    Delivery(String),

    /// Underlying storage error.
    #[error("storage error: {0}")]
    Log(#[from] chaski_log::LogError),

    /// Stream does not exist.
    #[error("stream not found: {namespace}/{name}")]
    StreamNotFound {
        /// Stream namespace.
        namespace: String,
        /// Stream name.
        name: String,
    },

    /// Stream already exists.
    #[error("stream already exists: {namespace}/{name}")]
    StreamAlreadyExists {
        /// Stream namespace.
        namespace: String,
        /// Stream name.
        name: String,
    },

    /// Control-plane state could not be saved or restored. The change was not applied.
    #[error("control-plane storage error: {0}")]
    ControlPlane(String),

    /// In-flight delivery ID was not found (already acked or expired).
    #[error("delivery not found: {0}")]
    DeliveryNotFound(String),

    /// Request-reply timed out waiting for a response.
    #[error("request timed out after {0}ms")]
    Timeout(u64),

    /// Invalid client argument.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Failed to decode protobuf envelope headers from storage.
    #[error("envelope decode error: {0}")]
    Decode(#[from] prost::DecodeError),

    /// Message payload failed broker-side schema validation.
    #[error("schema validation failed: {0}")]
    SchemaValidation(String),

    /// Idempotency key was reused with a different payload (`409 Conflict`).
    #[error(
        "idempotency conflict for message_id '{message_id}': payload_sha256 mismatch (expected {expected_sha256}, got {actual_sha256})"
    )]
    IdempotencyConflict {
        /// Reused message ID.
        message_id: String,
        /// SHA-256 of the originally committed payload.
        expected_sha256: String,
        /// SHA-256 of the conflicting payload.
        actual_sha256: String,
    },

    /// Too many events led to this one, one after the other. Trying again does not help.
    #[error(
        "event '{message_id}' was refused: more than {limit} events led to it, the last one is '{causation_id}'"
    )]
    ChainTooLong {
        /// The refused event.
        message_id: String,
        /// The stored event that it names as its cause.
        causation_id: String,
        /// The longest chain that is allowed.
        limit: u32,
    },

    /// A fork cannot be promoted, because its source changed.
    #[error("fork {fork} cannot be promoted to {source_stream}: {reason}")]
    ForkConflict {
        /// The fork.
        fork: String,
        /// The stream it came from.
        source_stream: String,
        /// What changed.
        reason: String,
    },
}
