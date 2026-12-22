//! SSRF protection for upstream MCP proxy endpoints.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use crate::error::{McpError, McpResult};

/// Parses `(normalized_host, port)` from an `http://` or `https://` URL.
fn extract_host_port(endpoint: &str) -> McpResult<(String, u16)> {
    let trimmed = endpoint.trim();
    let (rest, default_port) = if let Some(r) = trimmed.strip_prefix("https://") {
        (r, 443u16)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (r, 80u16)
    } else {
        return Err(McpError::SsrfBlocked(format!(
            "unsupported scheme in '{trimmed}' (only http:// and https:// allowed)"
        )));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let (host, port) = if let Some(after) = host_port.strip_prefix('[') {
        let Some((inner, rem)) = after.split_once(']') else {
            return Err(McpError::SsrfBlocked("unclosed IPv6 bracket".to_owned()));
        };
        let port = rem
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(default_port);
        (inner.to_ascii_lowercase(), port)
    } else if let Some((h, p)) = host_port.rsplit_once(':') {
        let port = p.parse::<u16>().unwrap_or(default_port);
        (h.to_ascii_lowercase(), port)
    } else {
        (host_port.to_ascii_lowercase(), default_port)
    };
    let host = host.trim_end_matches('.').to_owned();
    if host.is_empty() {
        return Err(McpError::SsrfBlocked(format!(
            "empty host in upstream URL '{trimmed}'"
        )));
    }
    Ok((host, port))
}

/// Validates `endpoint`, resolves DNS when `!allow_private_urls`, rejects any
/// forbidden/private resolved IP (blocking DNS-based SSRF such as `*.nip.io`),
/// and returns a `reqwest::Client` pinned to the validated [`SocketAddr`]s with
/// automatic HTTP redirects disabled.
///
/// # Errors
/// Returns [`McpError::SsrfBlocked`] if validation, DNS resolution, or IP checks fail.
pub async fn build_pinned_http_client(
    endpoint: &str,
    allow_private_urls: bool,
    timeout: Duration,
) -> McpResult<reqwest::Client> {
    validate_upstream_url(endpoint, allow_private_urls)?;
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());

    if !allow_private_urls {
        let (host, port) = extract_host_port(endpoint)?;
        if host.parse::<IpAddr>().is_err() {
            let addrs = tokio::net::lookup_host((host.as_str(), port))
                .await
                .map_err(|e| {
                    McpError::SsrfBlocked(format!("DNS resolution failed for '{host}': {e}"))
                })?;
            let mut pinned: Vec<SocketAddr> = Vec::new();
            for addr in addrs {
                if is_forbidden_ip(addr.ip()) {
                    return Err(McpError::SsrfBlocked(format!(
                        "SSRF blocked: host '{host}' resolved to forbidden IP {}",
                        addr.ip()
                    )));
                }
                pinned.push(addr);
            }
            if pinned.is_empty() {
                return Err(McpError::SsrfBlocked(format!(
                    "DNS lookup returned no addresses for '{host}'"
                )));
            }
            builder = builder.resolve_to_addrs(&host, &pinned);
        }
    }

    builder
        .build()
        .map_err(|e| McpError::SsrfBlocked(format!("failed to build pinned HTTP client: {e}")))
}

/// Validates an upstream MCP endpoint URL against SSRF rules.
///
/// Rejects non-HTTP(S) schemes and, unless `allow_private_urls` is `true`, blocks
/// `localhost`, loopback, RFC1918 private networks, link-local / cloud metadata
/// (`169.254.0.0/16`, `fe80::/10`), and IPv6 ULA (`fc00::/7`).
///
/// # Errors
/// Returns [`McpError::SsrfBlocked`] if the URL is invalid or targets a forbidden range.
pub fn validate_upstream_url(endpoint: &str, allow_private_urls: bool) -> McpResult<()> {
    let trimmed = endpoint.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .ok_or_else(|| {
            McpError::SsrfBlocked(format!(
                "unsupported scheme in '{trimmed}' (only http:// and https:// allowed)"
            ))
        })?;

    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return Err(McpError::SsrfBlocked(format!(
            "missing host in upstream URL '{trimmed}'"
        )));
    }

    // Strip optional userinfo (`user:pass@host`) and port.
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
        return Err(McpError::SsrfBlocked(format!(
            "empty host in upstream URL '{trimmed}'"
        )));
    }

    if allow_private_urls {
        return Ok(());
    }

    let lower = host.to_ascii_lowercase();
    let lower = lower.trim_end_matches('.');
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.strip_suffix(".local").is_some()
        || lower.ends_with(".internal")
        || lower == "metadata.google.internal"
    {
        return Err(McpError::SsrfBlocked(format!(
            "private/local hostname '{host}' is blocked by SSRF policy"
        )));
    }

    if let Ok(ip) = lower.parse::<IpAddr>()
        && is_forbidden_ip(ip)
    {
        return Err(McpError::SsrfBlocked(format!(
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
    let [a, b, c, _] = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || a == 0
        || (a == 100 && (b & 0b1100_0000) == 64)
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 240
}

const fn is_forbidden_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_forbidden_v4(v4);
    }
    let segs = ip.segments();
    if segs[0] == 0 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0 && segs[4] == 0 && segs[5] == 0
    {
        return true;
    }
    if segs[0] == 0
        && segs[1] == 0
        && segs[2] == 0
        && segs[3] == 0
        && segs[4] == 0xffff
        && segs[5] == 0
    {
        return true;
    }
    if segs[0] == 0x0064
        && segs[1] == 0xff9b
        && segs[2] == 0
        && segs[3] == 0
        && segs[4] == 0
        && segs[5] == 0
    {
        let embedded = Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            (segs[6] & 0xff) as u8,
            (segs[7] >> 8) as u8,
            (segs[7] & 0xff) as u8,
        );
        return is_forbidden_v4(embedded);
    }
    let is_nat64_local = segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0x0001;
    let is_discard = segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0;
    let is_special_2001 = segs[0] == 0x2001
        && (segs[1] == 0x0000
            || (segs[1] == 0x0002 && segs[2] == 0)
            || (segs[1] & 0xfff0) == 0x0010
            || (segs[1] & 0xfff0) == 0x0020
            || segs[1] == 0x0db8);
    let is_6to4 = segs[0] == 0x2002;
    let is_ula = (segs[0] & 0xfe00) == 0xfc00;
    let is_link_local = (segs[0] & 0xffc0) == 0xfe80;
    let is_site_local = (segs[0] & 0xffc0) == 0xfec0;
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || is_nat64_local
        || is_discard
        || is_special_2001
        || is_6to4
        || is_ula
        || is_link_local
        || is_site_local
}
