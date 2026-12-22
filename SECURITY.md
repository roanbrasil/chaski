# Chaski security

Use a private maintainer channel for security reports. If GitHub private vulnerability reporting is available, use the repository Security tab. Include the affected version, deployment profile, affected boundary and a sanitized description of expected and observed behavior. Keep tokens, keys, customer events and sensitive logs out of public issues.

Read the [production controls and research notes](docs/guides/enterprise-readiness.md) before exposing a broker. Default development startup does not require authentication on a new data directory. The restricted profile requires loopback listeners and one administrator credential. Operate it behind a trusted TLS proxy and restrict access to the host. No certification, support window or guaranteed remediation time is implied.
