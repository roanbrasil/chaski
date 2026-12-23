//! Error types for the A2A `v1.0` server and client federation gateway.

use thiserror::Error;

/// Convenience result alias for A2A operations.
pub type A2aResult<T> = Result<T, A2aError>;

/// Errors returned by [`crate::A2aGateway`] and [`crate::A2aClient`].
#[derive(Debug, Error)]
pub enum A2aError {
    /// Unknown JSON-RPC method.
    #[error("method not found: {0}")]
    MethodNotFound(String),

    /// Invalid or missing request parameters.
    #[error("invalid params: {0}")]
    InvalidParams(String),

    /// Referenced A2A task was not found.
    #[error("task not found: {0}")]
    TaskNotFound(String),

    /// Operation is not supported or illegal for the current task state.
    #[error("unsupported operation: {0}")]
    UnsupportedOperation(String),

    /// The client asked for a protocol version that is not offered.
    #[error("A2A version not supported: {0}")]
    VersionNotSupported(String),

    /// Webhook or federated agent URL rejected by SSRF CIDR guard.
    #[error("ssrf blocked: {0}")]
    SsrfBlocked(String),

    /// Remote A2A agent returned an error or was unreachable.
    #[error("remote a2a error ({agent}): {message}")]
    Remote {
        /// Remote agent name.
        agent: String,
        /// Error message.
        message: String,
    },

    /// Agent/task manager error.
    #[error("agent error: {0}")]
    Agent(#[from] chaski_agents::AgentError),

    /// Broker error.
    #[error("broker error: {0}")]
    Broker(#[from] chaski_core::BrokerError),

    /// JSON serialization error.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl A2aError {
    /// Maps this error to an A2A `v1.0` / JSON-RPC 2.0 error code.
    #[must_use]
    pub const fn jsonrpc_code(&self) -> i32 {
        match self {
            Self::MethodNotFound(_) => -32601,
            Self::InvalidParams(_) => -32602,
            Self::TaskNotFound(_) => -32001,
            Self::UnsupportedOperation(_) => -32004,
            Self::SsrfBlocked(_) => -32005,
            Self::VersionNotSupported(_) => -32009,
            Self::Remote { .. } => -32006,
            Self::Agent(_) | Self::Broker(_) | Self::Json(_) => -32603,
        }
    }
}
