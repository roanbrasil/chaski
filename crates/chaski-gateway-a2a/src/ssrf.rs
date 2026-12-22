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
    let lower = lower.trim_end_matches('.');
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

    if let Ok(ip) = lower.parse::<IpAddr>()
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
