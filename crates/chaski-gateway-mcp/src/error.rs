//! Error types for the MCP `2026-07-28` server and proxy gateway.

use thiserror::Error;

/// Convenience result alias for MCP operations.
pub type McpResult<T> = Result<T, McpError>;

/// Errors returned by [`crate::McpGateway`] and [`crate::McpProxy`].
#[derive(Debug, Error)]
pub enum McpError {
    /// Unknown JSON-RPC method.
    #[error("method not found: {0}")]
    MethodNotFound(String),

    /// Invalid or missing JSON-RPC parameters.
    #[error("invalid params: {0}")]
    InvalidParams(String),

    /// Tool or resource was not found.
    #[error("not found: {0}")]
    NotFound(String),

    /// Caller agent is not permitted to invoke this tool or upstream server.
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// Upstream server or tool rate limit exceeded.
    #[error("rate limited: {0}")]
    RateLimited(String),

    /// Upstream endpoint rejected by SSRF guard.
    #[error("ssrf blocked: {0}")]
    SsrfBlocked(String),

    /// Upstream MCP server returned an error or could not be reached.
    #[error("upstream error ({server}): {message}")]
    Upstream {
        /// Upstream server name.
        server: String,
        /// Error details.
        message: String,
    },

    /// Broker error while executing a built-in tool or reading a resource.
    #[error("broker error: {0}")]
    Broker(#[from] chaski_core::BrokerError),

    /// Agent/task manager error.
    #[error("agent error: {0}")]
    Agent(#[from] chaski_agents::AgentError),

    /// Schema registry error.
    #[error("schema error: {0}")]
    Schema(#[from] chaski_schema::SchemaError),

    /// JSON serialization/deserialization error.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl McpError {
    /// Maps this error to a standard JSON-RPC 2.0 / MCP error code.
    #[must_use]
    pub const fn jsonrpc_code(&self) -> i32 {
        match self {
            Self::MethodNotFound(_) => -32601,
            Self::InvalidParams(_) => -32602,
            Self::Forbidden(_) => -32001,
            Self::RateLimited(_) => -32002,
            Self::SsrfBlocked(_) => -32003,
            Self::Upstream { .. } => -32004,
            Self::NotFound(_) => -32005,
            Self::Broker(_) | Self::Agent(_) | Self::Schema(_) | Self::Json(_) => -32603,
        }
    }
}
