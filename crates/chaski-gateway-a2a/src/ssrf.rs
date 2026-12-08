//! SSRF CIDR guard for A2A push notification webhooks and federated remote agents.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::error::{A2aError, A2aResult};

/// Validates an external A2A URL (push webhook or remote agent endpoint) against SSRF rules.
///
/// Rejects non-HTTP(S) schemes and, unless `allow_private_urls` is `true`, blocks
/// `localhost`, loopback, RFC1918 private networks, link-local / cloud metadata
/// (`169.254.0.0/16`, `fe80::/10`), CGNAT (`100.64.0.0/10`), and IPv6 ULA (`fc00::/7`).
///
/// # Errors
/// Returns [`A2aError::SsrfBlocked`] if the URL is invalid or targets a forbidden range.
pub fn validate_a2a_url(endpoint: &str, allow_private_urls: bool) -> A2aResult<()> {
    let trimmed = endpoint.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .ok_or_else(|| {
            A2aError::SsrfBlocked(format!(
                "unsupported scheme in '{trimmed}' (only http:// and https:// allowed)"
            ))
        })?;

    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return Err(A2aError::SsrfBlocked(format!(
            "missing host in URL '{trimmed}'"
        )));
    }

    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = if host_port.starts_with('[') {
        host_port
            .trim_start_matches('[')
            .split(']')
            .next()
            .unwrap_or("")
    } else {
        host_port.split(':').next().unwrap_or("")
    };

    if host.is_empty() {
        return Err(A2aError::SsrfBlocked(format!(
            "empty host in URL '{trimmed}'"
        )));
    }

    if allow_private_urls {
        return Ok(());
    }

    let lower = host.to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.strip_suffix(".local").is_some()
        || lower.ends_with(".internal")
        || lower == "metadata.google.internal"
    {
        return Err(A2aError::SsrfBlocked(format!(
            "private/local hostname '{host}' is blocked by SSRF policy"
        )));
    }

    if let Ok(ip) = host.parse::<IpAddr>()
        && is_forbidden_ip(ip)
    {
        return Err(A2aError::SsrfBlocked(format!(
            "IP address '{ip}' is in a private, loopback, or link-local CIDR range"
        )));
    }

    Ok(())
}

const fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => is_forbidden_v6(v6),
    }
}

const fn is_forbidden_v4(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || (a == 100 && (b & 0b1100_0000) == 64)
}

const fn is_forbidden_v6(ip: Ipv6Addr) -> bool {
    let seg0 = ip.segments()[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || (seg0 & 0xfe00) == 0xfc00
        || (seg0 & 0xffc0) == 0xfe80
}
