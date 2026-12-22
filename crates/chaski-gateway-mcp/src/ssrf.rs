//! SSRF protection for upstream MCP endpoints and webhook triggers.

use chaski_auth::check_outbound_url;

use crate::error::{McpError, McpResult};

/// Validates an outbound URL at registration time.
///
/// Rejects non-HTTP(S) schemes and, unless `allow_private_urls` is `true`, local hostnames and
/// private, loopback, link-local or metadata addresses. The client built with
/// [`chaski_auth::outbound_client`] repeats the address check after DNS resolution.
///
/// # Errors
/// Returns [`McpError::SsrfBlocked`] if the URL is invalid or targets a forbidden range.
pub fn validate_upstream_url(endpoint: &str, allow_private_urls: bool) -> McpResult<()> {
    check_outbound_url(endpoint, allow_private_urls).map_err(McpError::SsrfBlocked)
}
