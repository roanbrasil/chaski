//! Error types for `chaski-gateway-ai`.

use thiserror::Error;

/// Result alias for AI Gateway operations.
pub type GatewayResult<T> = Result<T, GatewayError>;

/// Errors returned by [`crate::AiGateway`] and [`crate::LlmProvider`] adapters.
#[derive(Debug, Error)]
pub enum GatewayError {
    /// No provider is configured for the requested model.
    #[error("no provider configured for model '{0}'")]
    ProviderNotFound(String),

    /// Every provider in the fallback chain failed.
    #[error("all providers failed for model '{model}': {last_error}")]
    AllProvidersFailed {
        /// Requested model.
        model: String,
        /// Last encountered provider error.
        last_error: String,
    },

    /// Provider circuit breaker is currently open.
    #[error("circuit breaker open for provider '{0}'")]
    CircuitOpen(String),

    /// Virtual API key is invalid or revoked.
    #[error("unauthorized virtual key")]
    UnauthorizedKey,

    /// Agent or task budget ceiling exceeded.
    #[error("budget exceeded: {0}")]
    BudgetExceeded(String),

    /// Virtual key rate limit exceeded.
    #[error("rate limit exceeded for agent '{0}'")]
    RateLimited(String),

    /// Pre- or post-call guardrail blocked the request/response.
    #[error("guardrail '{guardrail}' blocked call: {reason}")]
    GuardrailBlocked {
        /// Guardrail name.
        guardrail: String,
        /// Blocking reason.
        reason: String,
    },

    /// Upstream provider HTTP or decoding error.
    #[error("upstream provider error: {0}")]
    Upstream(String),

    /// Another cluster member must serve this call.
    #[error("a key with a budget is served by the cluster leader only")]
    NotLeader,

    /// Invalid client request.
    #[error("invalid request: {0}")]
    InvalidRequest(String),
}
