# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `1.3.x` (current `main`) | :white_check_mark: |
| `< 1.3.0` | :x: |

## Reporting a Vulnerability

We appreciate responsible disclosure from security researchers and welcome contributions.

**Please report security vulnerabilities privately via [GitHub Private Vulnerability Reporting](https://github.com/roanbrasil/chaski/security/advisories/new)** rather than opening a public issue.

If you cannot use GitHub Advisories, you may also open a draft advisory or contact the maintainer directly, and we will acknowledge receipt within **48 hours** and aim to provide a fix or mitigation plan within **7 days**.

### What to Include
- Affected component/file (e.g. `chaski-auth`, `chaski-server`, `chaski-gateway-mcp`, `chaski-gateway-a2a`)
- Reproduction steps or proof-of-concept
- Potential impact and any suggested remediation (PRs are always welcome!)

## Security Controls in Chaski
- **Memory safety**: `#![deny(unsafe_code)]` enforced workspace-wide.
- **SSRF / Egress Firewall**: DNS resolution + IP pinning (`resolve_to_addrs`), automatic redirect blocking (`redirect::Policy::none()`), RFC 6890 / IPv6 special-range filtering (`::ffff:0:0/96`, `::/96`, `64:ff9b::/96`, `2002::/16`, `2001::/32`, `198.18.0.0/15`, TEST-NETs, trailing-dot normalization) across outbound webhooks and OTLP push.
- **Zero-Trust Identity & Provenance**: Ed25519 event signing, attenuated delegation chains, constant-time token/HMAC verification (`subtle`), AES-256-GCM PII envelope encryption with crypto-shredding, and least-privilege MCP tool sandboxing.
- **Cluster Transport Auth**: Set `CHASKI_RAFT_SHARED_SECRET` to enforce constant-time authentication on `/internal/raft/{vote,append}` RPCs.
- **Supply Chain**: Automated `cargo-deny` license & RUSTSEC advisory auditing and CodeQL SAST in CI.
