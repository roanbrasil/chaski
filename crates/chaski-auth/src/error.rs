//! Error types for Chaski authentication, RBAC/ACL, and tamper-evident audit verification.

use thiserror::Error;

/// Convenience result alias for security operations.
pub type AuthResult<T> = Result<T, AuthError>;

/// Security and authorization errors.
#[derive(Debug, Error)]
pub enum AuthError {
    /// Missing or unrecognized credentials.
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),

    /// Caller is authenticated but lacks required RBAC/ACL permission.
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// Caller attempted to access a namespace outside its permitted scope.
    #[error("namespace violation: principal '{subject}' cannot access namespace '{namespace}'")]
    NamespaceViolation {
        /// Authenticated subject.
        subject: String,
        /// Attempted namespace.
        namespace: String,
    },

    /// Token or API key is malformed or invalid.
    #[error("invalid credential: {0}")]
    InvalidCredential(String),

    /// Token or API key has expired.
    #[error("credential expired: {0}")]
    Expired(String),

    /// Hash-chained audit log failed tamper verification.
    #[error("audit chain tampered at sequence {sequence}: {reason}")]
    AuditTampered {
        /// First sequence where hash verification failed.
        sequence: u64,
        /// Failure details.
        reason: String,
    },

    /// Dedicated audit writer queue saturated (backpressure) or durable batch write failed.
    #[error("audit unavailable: {0}")]
    AuditUnavailable(String),

    /// Invalid policy or ACL rule definition.
    #[error("invalid policy: {0}")]
    InvalidPolicy(String),

    /// Required audit persistence failed because the underlying store is full.
    #[error("audit storage capacity exhausted: {0}")]
    AuditCapacity(&'static str),

    /// Security state could not be read from or written to durable storage.
    #[error("security storage error: {0}")]
    Storage(String),

    /// The requested change would leave the broker without a usable administrator.
    #[error("refused: {0}")]
    LockedOut(String),

    /// Broker error while writing system streams (`_sys.audit.security`, `_sys.policies`, etc.).
    #[error("broker error: {0}")]
    Broker(#[from] chaski_core::BrokerError),

    /// JSON serialization error.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}
