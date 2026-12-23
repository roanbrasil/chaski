//! SSRF protection for A2A push notification webhooks and federated remote agents.

use chaski_auth::check_outbound_url;

use crate::error::{A2aError, A2aResult};

/// Validates an outbound URL at registration time.
///
/// Rejects non-HTTP(S) schemes and, unless `allow_private_urls` is `true`, local hostnames and
/// private, loopback, link-local or metadata addresses. The client built with
/// [`chaski_auth::outbound_client`] repeats the address check after DNS resolution.
///
/// # Errors
/// Returns [`A2aError::SsrfBlocked`] if the URL is invalid or targets a forbidden range.
pub fn validate_a2a_url(endpoint: &str, allow_private_urls: bool) -> A2aResult<()> {
    check_outbound_url(endpoint, allow_private_urls).map_err(A2aError::SsrfBlocked)
}
