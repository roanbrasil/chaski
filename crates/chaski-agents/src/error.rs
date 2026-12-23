//! Error types for `chaski-agents`.

use thiserror::Error;

/// Result alias for agent layer operations.
pub type AgentResult<T> = Result<T, AgentError>;

/// Errors returned by `chaski-agents` subsystems.
#[derive(Debug, Error)]
pub enum AgentError {
    /// Agent ID not found in registry.
    #[error("agent not found: {0}")]
    AgentNotFound(String),

    /// No healthy agent with available concurrency offers the requested capability.
    #[error("no healthy agent available for capability '{0}'")]
    NoHealthyAgent(String),

    /// Task ID not found.
    #[error("task not found: {0}")]
    TaskNotFound(String),

    /// Illegal Task FSM state transition.
    #[error("invalid task state transition: {from} -> {to}")]
    InvalidTransition {
        /// Current state.
        from: String,
        /// Attempted next state.
        to: String,
    },

    /// Approval ID not found.
    #[error("approval not found: {0}")]
    ApprovalNotFound(String),

    /// Approval argument hash mismatch (action-bound security violation).
    #[error("approval args hash mismatch for '{approval_id}'")]
    ApprovalArgsMismatch {
        /// Approval ID.
        approval_id: String,
    },

    /// Interceptor rejected a publish or delivery.
    #[error("interceptor '{interceptor}' rejected event: {reason}")]
    InterceptorRejected {
        /// Name of the rejecting interceptor.
        interceptor: String,
        /// Rejection reason.
        reason: String,
    },

    /// Optimistic concurrency (CAS) version conflict on KV store.
    #[error("version conflict on key '{key}': expected {expected}, actual {actual}")]
    CasConflict {
        /// KV key.
        key: String,
        /// Caller's expected version.
        expected: u64,
        /// Actual stored version.
        actual: u64,
    },

    /// Content-addressed object not found.
    #[error("object not found: {0}")]
    ObjectNotFound(String),

    /// Budget account not found.
    #[error("budget not found: {0}")]
    BudgetNotFound(String),

    /// Budget reservation not found.
    #[error("reservation not found: {0}")]
    ReservationNotFound(String),

    /// Budget limit exceeded during reservation.
    #[error("budget exceeded: {0}")]
    BudgetExceeded(String),

    /// Invalid argument or workflow validation failure.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Generic resource not found (e.g. DAG or node).
    #[error("not found: {0}")]
    NotFound(String),

    /// Underlying `redb` store error.
    #[error("state store error: {0}")]
    Store(String),

    /// The broker could not replicate the change.
    #[error(transparent)]
    Broker(#[from] chaski_core::BrokerError),

    /// Filesystem I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON serialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}
