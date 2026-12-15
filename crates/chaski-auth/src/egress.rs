//! SSRF & Egress Firewall for outbound HTTP requests (`#147`).
//!
//! Protects outbound webhooks, MCP remote proxy calls, and A2A outbound clients
//! against Server-Side Request Forgery (SSRF) by validating URL schemes, host
//! allow/deny lists, and both literal and DNS-resolved IP addresses.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;

/// Default cloud metadata hostnames always blocked unless explicitly disabled.
const DEFAULT_BLOCKED_HOSTS: &[&str] =
    &["metadata.google.internal", "metadata.goog", "instance-data"];

/// Configurable SSRF & egress firewall policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EgressPolicy {
    /// Master switch for the egress firewall (defaults to `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// When `false` (default), blocks loopback, RFC1918 private, link-local / cloud
    /// metadata (`169.254.0.0/16`), CGNAT (`100.64.0.0/10`), multicast, and ULA IPs.
    #[serde(default)]
    pub allow_private_ips: bool,
    /// When `true`, rejects plaintext `http://` targets and requires `https://`.
    #[serde(default)]
    pub require_https: bool,
    /// Explicit host allowlist (exact host or wildcard prefix like `*.example.com`).
    /// Allowed hosts bypass private-IP checks (still subject to `blocked_hosts` and scheme checks).
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Explicit host denylist (exact host or wildcard prefix). Always takes precedence over `allowed_hosts`.
    #[serde(default = "default_blocked_hosts")]
    pub blocked_hosts: Vec<String>,
}

const fn default_true() -> bool {
    true
}

fn default_blocked_hosts() -> Vec<String> {
    DEFAULT_BLOCKED_HOSTS
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

impl Default for EgressPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            allow_private_ips: false,
            require_https: false,
            allowed_hosts: Vec::new(),
            blocked_hosts: default_blocked_hosts(),
        }
    }
}

impl EgressPolicy {
    /// Builds an [`EgressPolicy`] initialized from environment variables:
    /// - `CHASKI_ALLOW_PRIVATE_EGRESS=1|true` sets `allow_private_ips = true`
    /// - `CHASKI_EGRESS_REQUIRE_HTTPS=1|true` sets `require_https = true`
    /// - `CHASKI_EGRESS_ALLOWED_HOSTS=host1,*.example.com` populates `allowed_hosts`
    #[must_use]
    pub fn from_env() -> Self {
        let mut policy = Self::default();
        if let Ok(val) = std::env::var("CHASKI_ALLOW_PRIVATE_EGRESS") {
            policy.allow_private_ips =
                matches!(val.to_ascii_lowercase().as_str(), "1" | "true" | "yes");
        }
        if let Ok(val) = std::env::var("CHASKI_EGRESS_REQUIRE_HTTPS") {
            policy.require_https =
                matches!(val.to_ascii_lowercase().as_str(), "1" | "true" | "yes");
        }
        if let Ok(val) = std::env::var("CHASKI_EGRESS_ALLOWED_HOSTS") {
            policy.allowed_hosts = val
                .split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
        }
        policy
    }
}

/// Reason why an outbound URL was rejected by [`EgressFirewall`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EgressViolation {
    /// URL syntax is invalid or uses an unsupported scheme.
    #[error("invalid egress URL: {0}")]
    InvalidUrl(String),
    /// Plaintext HTTP was rejected because `require_https` is enabled.
    #[error("HTTPS is required by egress policy (got {0})")]
    HttpsRequired(String),
    /// Host matched the explicit denylist.
    #[error("egress host '{0}' is explicitly blocked by policy")]
    BlockedHost(String),
    /// Target resolved to (or directly specified) a forbidden/private IP range.
    #[error("SSRF blocked: host '{host}' resolved to forbidden IP {ip}")]
    ForbiddenIp {
        /// Target hostname or literal IP.
        host: String,
        /// Forbidden IP address.
        ip: IpAddr,
    },
    /// DNS lookup failed while verifying a non-allowlisted hostname.
    #[error("DNS resolution failed for egress host '{host}': {reason}")]
    DnsResolutionFailed {
        /// Target hostname.
        host: String,
        /// Underlying OS/DNS error description.
        reason: String,
    },
}

/// Parsed and validated outbound target returned by [`EgressFirewall::validate_url`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedTarget {
    /// Normalized scheme (`"http"` or `"https"`).
    pub scheme: String,
    /// Normalized lowercase host (without brackets for IPv6).
    pub host: String,
    /// Effective TCP port.
    pub port: u16,
    /// IP addresses validated for this target (may be empty if firewall is disabled or host is allowlisted).
    pub resolved_ips: Vec<IpAddr>,
}

/// Thread-safe, hot-reloadable SSRF & egress firewall.
#[derive(Debug)]
pub struct EgressFirewall {
    policy: RwLock<EgressPolicy>,
}

impl Default for EgressFirewall {
    fn default() -> Self {
        Self::new(EgressPolicy::default())
    }
}

impl EgressFirewall {
    /// Creates a new [`EgressFirewall`] with the given [`EgressPolicy`].
    #[must_use]
    pub fn new(policy: EgressPolicy) -> Self {
        Self {
            policy: RwLock::new(policy),
        }
    }

    /// Returns a snapshot of the active [`EgressPolicy`].
    pub async fn policy(&self) -> EgressPolicy {
        self.policy.read().await.clone()
    }

    /// Replaces the active [`EgressPolicy`] at runtime.
    pub async fn set_policy(&self, policy: EgressPolicy) {
        *self.policy.write().await = policy;
    }

    /// Validates an outbound HTTP(S) URL against the active [`EgressPolicy`].
    ///
    /// Checks scheme, host syntax, denylist, allowlist, literal IP ranges, and
    /// DNS-resolved IP addresses (to mitigate DNS rebinding / internal resolution).
    ///
    /// # Errors
    /// Returns [`EgressViolation`] if the target violates any policy rule.
    pub async fn validate_url(&self, raw_url: &str) -> Result<ValidatedTarget, EgressViolation> {
        let (scheme, host, port) = parse_http_url(raw_url)?;
        let policy = self.policy.read().await.clone();

        if !policy.enabled {
            return Ok(ValidatedTarget {
                scheme,
                host,
                port,
                resolved_ips: Vec::new(),
            });
        }

        if policy.require_https && scheme != "https" {
            return Err(EgressViolation::HttpsRequired(scheme));
        }

        if policy
            .blocked_hosts
            .iter()
            .any(|pattern| host_matches_pattern(&host, pattern))
        {
            return Err(EgressViolation::BlockedHost(host));
        }

        if policy
            .allowed_hosts
            .iter()
            .any(|pattern| host_matches_pattern(&host, pattern))
        {
            return Ok(ValidatedTarget {
                scheme,
                host,
                port,
                resolved_ips: Vec::new(),
            });
        }

        if policy.allow_private_ips {
            return Ok(ValidatedTarget {
                scheme,
                host,
                port,
                resolved_ips: Vec::new(),
            });
        }

        // Literal IP check (fast path, no DNS lookup required).
        if let Ok(ip) = host.parse::<IpAddr>() {
            if is_forbidden_ip(ip) {
                return Err(EgressViolation::ForbiddenIp { host, ip });
            }
            return Ok(ValidatedTarget {
                scheme,
                host,
                port,
                resolved_ips: vec![ip],
            });
        }

        // Reject common localhost aliases even if /etc/hosts is unusual.
        if host == "localhost" || host.ends_with(".localhost") {
            return Err(EgressViolation::ForbiddenIp {
                host,
                ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            });
        }

        // Resolve DNS and ensure EVERY resolved IP is public/routable.
        let addrs = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map_err(|e| EgressViolation::DnsResolutionFailed {
                host: host.clone(),
                reason: e.to_string(),
            })?;

        let mut resolved = Vec::new();
        for addr in addrs {
            let ip = addr.ip();
            if is_forbidden_ip(ip) {
                return Err(EgressViolation::ForbiddenIp {
                    host: host.clone(),
                    ip,
                });
            }
            resolved.push(ip);
        }

        if resolved.is_empty() {
            return Err(EgressViolation::DnsResolutionFailed {
                host,
                reason: "DNS lookup returned no addresses".to_owned(),
            });
        }

        Ok(ValidatedTarget {
            scheme,
            host,
            port,
            resolved_ips: resolved,
        })
    }
}

/// Returns `true` if `ip` belongs to a non-public / SSRF-sensitive range:
/// - IPv4: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10` (CGNAT), `127.0.0.0/8`,
///   `169.254.0.0/16` (link-local / cloud metadata), `172.16.0.0/12`,
///   `192.168.0.0/16`, `224.0.0.0/4` (multicast), `240.0.0.0/4` (reserved/broadcast).
/// - IPv6: `::`, `::1`, `fc00::/7` (ULA), `fe80::/10` (link-local), `ff00::/8` (multicast),
///   and IPv4-mapped IPv6 (`::ffff:0:0/96`) whose embedded IPv4 is forbidden.
#[must_use]
pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

const fn is_forbidden_ipv4(v4: Ipv4Addr) -> bool {
    let [a, b, _, _] = v4.octets();
    v4.is_private()
        || v4.is_loopback()
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_multicast()
        || v4.is_unspecified()
        || a == 0 // 0.0.0.0/8 ("this network")
        || (a == 100 && (b & 0b1100_0000) == 64) // 100.64.0.0/10 CGNAT / Tailscale
        || a >= 240 // 240.0.0.0/4 reserved
}

const fn is_forbidden_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(v4) = v6.to_ipv4_mapped() {
        return is_forbidden_ipv4(v4);
    }
    let segs = v6.segments();
    let is_ula = (segs[0] & 0xfe00) == 0xfc00; // fc00::/7
    let is_link_local = (segs[0] & 0xffc0) == 0xfe80; // fe80::/10
    v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() || is_ula || is_link_local
}

/// Checks whether a normalized lowercase hostname matches a pattern
/// (`"example.com"` exact or `"*.example.com"` subdomain suffix).
#[must_use]
pub fn host_matches_pattern(host: &str, pattern: &str) -> bool {
    let p = pattern.trim().to_ascii_lowercase();
    if p.is_empty() {
        return false;
    }
    if let Some(suffix) = p.strip_prefix("*.") {
        host == suffix || host.ends_with(&format!(".{suffix}"))
    } else {
        host == p
    }
}

/// Parses an `http://` or `https://` URL into `(scheme, lowercase_host, port)`.
fn parse_http_url(raw: &str) -> Result<(String, String, u16), EgressViolation> {
    let trimmed = raw.trim();
    if trimmed.chars().any(char::is_control) {
        return Err(EgressViolation::InvalidUrl(
            "URL contains control characters".to_owned(),
        ));
    }
    let (scheme, rest, default_port) = if let Some(r) = trimmed.strip_prefix("https://") {
        ("https".to_owned(), r, 443_u16)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        ("http".to_owned(), r, 80_u16)
    } else {
        return Err(EgressViolation::InvalidUrl(
            "URL must start with http:// or https://".to_owned(),
        ));
    };

    // Authority ends at '/', '?', or '#'.
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err(EgressViolation::InvalidUrl("missing host".to_owned()));
    }

    // Strip optional userinfo (`user:pass@host`).
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);

    let (host, port) = if let Some(after_open) = host_port.strip_prefix('[') {
        // Bracketed IPv6 literal: `[::1]` or `[::1]:8080`
        let Some((ipv6_inner, remainder)) = after_open.split_once(']') else {
            return Err(EgressViolation::InvalidUrl(
                "unclosed IPv6 bracket".to_owned(),
            ));
        };
        let port = if remainder.is_empty() {
            default_port
        } else if let Some(p_str) = remainder.strip_prefix(':') {
            p_str
                .parse::<u16>()
                .map_err(|_| EgressViolation::InvalidUrl(format!("invalid port '{p_str}'")))?
        } else {
            return Err(EgressViolation::InvalidUrl(
                "unexpected characters after IPv6 host".to_owned(),
            ));
        };
        (ipv6_inner.to_ascii_lowercase(), port)
    } else if let Some((h, p_str)) = host_port.rsplit_once(':') {
        let port = p_str
            .parse::<u16>()
            .map_err(|_| EgressViolation::InvalidUrl(format!("invalid port '{p_str}'")))?;
        (h.to_ascii_lowercase(), port)
    } else {
        (host_port.to_ascii_lowercase(), default_port)
    };

    if host.is_empty() {
        return Err(EgressViolation::InvalidUrl("empty host".to_owned()));
    }

    Ok((scheme, host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forbidden_ipv4_and_ipv6_ranges_are_detected() {
        let blocked = [
            "127.0.0.1",
            "127.255.255.254",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.1.10",
            "169.254.169.254", // AWS/GCP/Azure IMDS
            "100.64.0.1",      // CGNAT
            "0.0.0.0",
            "224.0.0.1",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.5",
        ];
        for raw in blocked {
            let ip: IpAddr = raw
                .parse()
                .unwrap_or_else(|e| panic!("bad test ip {raw}: {e}"));
            assert!(is_forbidden_ip(ip), "expected {raw} to be forbidden");
        }

        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "2606:4700:4700::1111",
        ];
        for raw in allowed {
            let ip: IpAddr = raw
                .parse()
                .unwrap_or_else(|e| panic!("bad test ip {raw}: {e}"));
            assert!(!is_forbidden_ip(ip), "expected {raw} to be allowed");
        }
    }

    #[tokio::test]
    async fn firewall_blocks_ssrf_targets_and_honors_allowlist() {
        let fw = EgressFirewall::default();

        // Cloud metadata & private ranges blocked by default
        assert!(matches!(
            fw.validate_url("http://169.254.169.254/latest/meta-data/")
                .await,
            Err(EgressViolation::ForbiddenIp { .. })
        ));
        assert!(matches!(
            fw.validate_url("http://127.0.0.1:8080/hook").await,
            Err(EgressViolation::ForbiddenIp { .. })
        ));
        assert!(matches!(
            fw.validate_url("http://[::1]:8080/hook").await,
            Err(EgressViolation::ForbiddenIp { .. })
        ));
        assert!(matches!(
            fw.validate_url("http://localhost:9000/hook").await,
            Err(EgressViolation::ForbiddenIp { .. })
        ));
        assert!(matches!(
            fw.validate_url("http://metadata.google.internal/computeMetadata/v1/")
                .await,
            Err(EgressViolation::BlockedHost(_))
        ));

        // Public literal IP allowed
        let ok = fw.validate_url("https://1.1.1.1/webhook").await;
        assert!(ok.is_ok(), "public IP should pass: {ok:?}");

        // Allowlist overrides private IP check, while denylist still wins
        fw.set_policy(EgressPolicy {
            enabled: true,
            allow_private_ips: false,
            require_https: true,
            allowed_hosts: vec!["127.0.0.1".to_owned(), "*.corp.example".to_owned()],
            blocked_hosts: vec!["evil.corp.example".to_owned()],
        })
        .await;

        assert!(matches!(
            fw.validate_url("http://127.0.0.1:8080/hook").await,
            Err(EgressViolation::HttpsRequired(_))
        ));
        assert!(fw.validate_url("https://127.0.0.1:8080/hook").await.is_ok());
        assert!(
            fw.validate_url("https://hooks.corp.example/v1")
                .await
                .is_ok()
        );
        assert!(matches!(
            fw.validate_url("https://evil.corp.example/v1").await,
            Err(EgressViolation::BlockedHost(_))
        ));
    }
}
