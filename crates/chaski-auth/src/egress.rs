//! SSRF & Egress Firewall for outbound HTTP requests (`#147`).
//!
//! Protects outbound webhooks, MCP remote proxy calls, and A2A outbound clients
//! against Server-Side Request Forgery (SSRF) by validating URL schemes, host
//! allow/deny lists, and both literal and DNS-resolved IP addresses.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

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
    /// Normalized lowercase host (without brackets for IPv6 or trailing DNS dot).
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

impl EgressFirewall {
    /// Validates `raw_url` and returns the client to call it with.
    ///
    /// The client checks the address again when it connects, so a DNS answer that changes after
    /// the validation cannot lead inside the network. It never follows redirects.
    ///
    /// # Errors
    /// Returns [`EgressViolation`] if the target violates any policy rule.
    pub async fn client_for(
        &self,
        raw_url: &str,
        timeout: Duration,
    ) -> Result<reqwest::Client, EgressViolation> {
        let target = self.validate_url(raw_url).await?;
        // Without resolved addresses, the policy lets this host be private.
        let allow_private = target.resolved_ips.is_empty();
        outbound_client(timeout, allow_private)
            .map_err(|e| EgressViolation::InvalidUrl(format!("HTTP client error: {e}")))
    }
}

/// Checks the target exactly as the HTTP client will interpret it.
///
/// Parsing with the client's own URL type matters: `http://0x7f.1/` and `http://2130706433/` look
/// like hostnames to a string check but dial `127.0.0.1`. Hostnames are checked again after DNS
/// resolution by [`outbound_client`].
///
/// # Errors
/// Returns a description of the violated rule.
pub fn check_outbound_url(raw_url: &str, allow_private: bool) -> Result<(), String> {
    let url = reqwest::Url::parse(raw_url.trim()).map_err(|e| format!("invalid URL: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "unsupported scheme '{}' (only http:// and https:// allowed)",
            url.scheme()
        ));
    }
    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "missing host in URL".to_owned())?;
    if allow_private {
        return Ok(());
    }
    let name = host.trim_end_matches('.').to_ascii_lowercase();
    if name == "localhost"
        || [".localhost", ".local", ".internal"]
            .iter()
            .any(|suffix| name.ends_with(suffix))
    {
        return Err(format!("private/local hostname '{host}' is blocked"));
    }
    match name.trim_matches(['[', ']']).parse::<IpAddr>() {
        Ok(ip) if is_forbidden_ip(ip) => Err(format!(
            "IP address '{ip}' is in a private, loopback, or link-local range"
        )),
        _ => Ok(()),
    }
}

/// Resolver that refuses hostnames pointing at non-public addresses.
#[derive(Debug)]
struct PublicResolver;

impl reqwest::dns::Resolve for PublicResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let host = name.as_str().to_owned();
            let addrs: Vec<SocketAddr> =
                tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
            if let Some(addr) = addrs.iter().find(|a| is_forbidden_ip(a.ip())) {
                return Err(
                    format!("'{host}' resolves to non-public address {}", addr.ip()).into(),
                );
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Builds an HTTP client for operator- or agent-supplied URLs.
///
/// Redirects are never followed. Unless `allow_private` is set, addresses are checked when the
/// connection is made, so a hostname cannot pass registration and later point inside the network.
///
/// # Errors
/// Returns the client construction error.
pub fn outbound_client(timeout: Duration, allow_private: bool) -> reqwest::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if !allow_private {
        // A proxy would resolve the name itself and skip the check.
        builder = builder.dns_resolver(Arc::new(PublicResolver)).no_proxy();
    }
    builder.build()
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
    let [a, b, c, _] = v4.octets();
    v4.is_private()
        || v4.is_loopback()
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_multicast()
        || v4.is_unspecified()
        || a == 0 // 0.0.0.0/8 ("this network")
        || (a == 100 && (b & 0b1100_0000) == 64) // 100.64.0.0/10 CGNAT / Tailscale (RFC 6598)
        || (a == 192 && b == 0 && c == 0) // 192.0.0.0/24 IETF Protocol Assignments (RFC 6890)
        || (a == 192 && b == 0 && c == 2) // 192.0.2.0/24 TEST-NET-1 (RFC 5737)
        || (a == 192 && b == 88 && c == 99) // 192.88.99.0/24 deprecated 6to4 relay (RFC 7526)
        || (a == 198 && (b == 18 || b == 19)) // 198.18.0.0/15 benchmarking (RFC 2544)
        || (a == 198 && b == 51 && c == 100) // 198.51.100.0/24 TEST-NET-2 (RFC 5737)
        || (a == 203 && b == 0 && c == 113) // 203.0.113.0/24 TEST-NET-3 (RFC 5737)
        || a >= 240 // 240.0.0.0/4 reserved + 255.255.255.255
}

const fn is_forbidden_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(v4) = v6.to_ipv4_mapped() {
        return is_forbidden_ipv4(v4);
    }
    let segs = v6.segments();
    // IPv4-compatible IPv6 `::/96` (deprecated RFC 4291, e.g. `::127.0.0.1`).
    if segs[0] == 0 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0 && segs[4] == 0 && segs[5] == 0
    {
        return true;
    }
    // IPv4-translated `::ffff:0:0:0/96` (RFC 2765).
    if segs[0] == 0
        && segs[1] == 0
        && segs[2] == 0
        && segs[3] == 0
        && segs[4] == 0xffff
        && segs[5] == 0
    {
        return true;
    }
    // NAT64 Well-Known Prefix `64:ff9b::/96` (RFC 6052) embeds IPv4 in last 32 bits.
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
        return is_forbidden_ipv4(embedded);
    }
    // NAT64 Local-Use Prefix `64:ff9b:1::/48` (RFC 8215).
    let is_nat64_local = segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0x0001;
    // Discard-only `100::/64` (RFC 6666).
    let is_discard = segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0;
    // Teredo `2001::/32` (RFC 4380), Benchmarking `2001:2::/48` (RFC 5180),
    // ORCHID/ORCHIDv2 `2001:10::/28` & `2001:20::/28`, Documentation `2001:db8::/32` (RFC 3849).
    let is_special_2001 = segs[0] == 0x2001
        && (segs[1] == 0x0000
            || (segs[1] == 0x0002 && segs[2] == 0)
            || (segs[1] & 0xfff0) == 0x0010
            || (segs[1] & 0xfff0) == 0x0020
            || segs[1] == 0x0db8);
    // 6to4 `2002::/16` (RFC 3056, embeds IPv4 in segs[1..=2]).
    let is_6to4 = segs[0] == 0x2002;
    let is_ula = (segs[0] & 0xfe00) == 0xfc00; // fc00::/7
    let is_link_local = (segs[0] & 0xffc0) == 0xfe80; // fe80::/10
    let is_site_local = (segs[0] & 0xffc0) == 0xfec0; // fec0::/10 deprecated site-local
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || is_nat64_local
        || is_discard
        || is_special_2001
        || is_6to4
        || is_ula
        || is_link_local
        || is_site_local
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
///
/// Uses the HTTP client's own parser: any difference between what is checked and what is dialed
/// is a way around the firewall (`http://169.254.169.254\\@example.com/`, `http://0x7f.1/`).
fn parse_http_url(raw: &str) -> Result<(String, String, u16), EgressViolation> {
    let trimmed = raw.trim();
    if trimmed.chars().any(char::is_control) {
        return Err(EgressViolation::InvalidUrl(
            "URL contains control characters".to_owned(),
        ));
    }
    let url =
        reqwest::Url::parse(trimmed).map_err(|e| EgressViolation::InvalidUrl(e.to_string()))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(EgressViolation::InvalidUrl(
            "URL must start with http:// or https://".to_owned(),
        ));
    }
    // Normalize the trailing DNS root dot (e.g. `localhost.` / `metadata.google.internal.`).
    let host = url
        .host_str()
        .unwrap_or_default()
        .trim_matches(['[', ']'])
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if host.is_empty() {
        return Err(EgressViolation::InvalidUrl("empty host".to_owned()));
    }
    let port = url
        .port_or_known_default()
        .ok_or_else(|| EgressViolation::InvalidUrl("missing port".to_owned()))?;
    Ok((url.scheme().to_owned(), host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_checked_host_is_the_dialed_host() {
        let firewall = EgressFirewall::default();
        for url in [
            r"http://169.254.169.254\@1.1.1.1/",
            r"http://127.0.0.1:8080\@example.com/",
            r"http:\\127.0.0.1/",
            "http://0x7f.1/",
            "http://2130706433/",
            "http://127.0.0.1./",
            "http://user:secret@127.0.0.1/",
            "http://[::ffff:127.0.0.1]/",
            "HTTP://LOCALHOST./",
        ] {
            assert!(firewall.validate_url(url).await.is_err(), "{url}");
            assert!(
                firewall
                    .client_for(url, Duration::from_secs(1))
                    .await
                    .is_err(),
                "{url}"
            );
        }
        let target = firewall.validate_url(r"http://1.1.1.1\@127.0.0.1/").await;
        assert!(target.is_ok_and(|t| t.host == "1.1.1.1"));
    }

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
            "192.0.0.1",       // RFC 6890 IETF protocol assignments
            "192.0.2.1",       // RFC 5737 TEST-NET-1
            "192.88.99.1",     // RFC 7526 deprecated 6to4 relay
            "198.18.0.1",      // RFC 2544 benchmarking
            "198.19.255.254",  // RFC 2544 benchmarking
            "198.51.100.1",    // RFC 5737 TEST-NET-2
            "203.0.113.1",     // RFC 5737 TEST-NET-3
            "240.0.0.1",       // Class E reserved
            "255.255.255.255", // Broadcast
            "::1",
            "::",
            "::127.0.0.1",              // IPv4-compatible IPv6
            "::ffff:0:127.0.0.1",       // IPv4-translated
            "64:ff9b::169.254.169.254", // NAT64 -> IMDS
            "64:ff9b::127.0.0.1",       // NAT64 -> loopback
            "64:ff9b:1::1",             // NAT64 local-use
            "100::1",                   // Discard-only
            "2001::1",                  // Teredo
            "2001:2::1",                // Benchmarking
            "2001:10::1",               // ORCHID
            "2001:20::1",               // ORCHIDv2
            "2001:db8::1",              // Documentation
            "2002:7f00:0001::1",        // 6to4 -> 127.0.0.1
            "2002:a9fe:a9fe::1",        // 6to4 -> 169.254.169.254
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1", // Deprecated site-local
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
