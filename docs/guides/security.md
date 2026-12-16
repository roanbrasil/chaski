# Zero-Trust Security, Privacy & Governance

Chaski embeds defense-in-depth controls directly in the data plane and control plane — zero external sidecars required.

## 1. AuthN, RBAC/ACL & Tamper-Evident Audit
- Salted API keys (`chk_ak_*`), HS256 JWT, and mTLS/SPIFFE identity extraction with broker-stamped verified sender headers.
- Namespace isolation and per-event-type ACLs (blocking agents from forging `approval.decided` or writing `_sys.*`).
- Hash-chained `_sys.audit.security` stream verifiable via `GET /admin/v1/auth/audit/verify`.

## 2. SSRF Egress Firewall & Data-Plane Guardrails
- **SSRF Egress Firewall** (`/admin/v1/auth/egress`): blocks private CIDRs, loopback, link-local, and cloud IMDS (`169.254.169.254`) on outbound webhooks (with redirects disabled) and MCP upstream registrations.
- **Secret Redaction & Prompt-Injection Guardrails** (`/admin/v1/auth/guardrails`): scans event payloads on ingest to redact leaked credentials (AWS, OpenAI, Stripe, GitHub, PEM keys, JWTs) and block indirect prompt-injection attacks.

## 3. Ed25519 Event Provenance & Delegation Chains (Confused Deputy Prevention)
- Register/revoke per-agent Ed25519 public keys (`/admin/v1/auth/provenance/keys`, backed by pure-Rust `ed25519-compact`).
- Verify `chaski_signer` + `chaski_signature` over canonical envelope hashes on ingest and stamp `x-chaski-provenance-verified: true`.
- Verify multi-hop signed delegation chains (`chaski_delegation_chain`: `principal -> agent A -> agent B`) with **strict scope attenuation** — blocking privilege escalation (*Confused Deputy* attacks).

## 4. PII Field-Level Envelope Encryption (`AES-256-GCM`) & Crypto-Shredding (LGPD/GDPR)
- Automatically discovers `pii: true` / `x-pii: true` fields from Schema Registry JSON Schemas (or `x-chaski-pii-fields` header).
- Envelope-encrypts PII fields per data subject using per-subject 256-bit DEKs wrapped by a 256-bit Master KEK (`CHASKI_MASTER_KEK_B64`), preserving string type (`chaski:enc:v1|...`) so JSON Schema validation remains green.
- Authorized readers decrypt transparently via `?decrypt_pii=true`.
- **Right to Erasure (`DELETE /v1/privacy/subjects/{id}/keys`)**: permanently destroys the subject's DEK so historical append-only log segments return `[CRYPTO-SHREDDED]` forever without rewriting immutable logs, and blocks new PII ingestion (`410 Gone`).

## 5. Policy-as-Code Least-Privilege Tool Sandboxing & Auto-HITL Escalation
- Declarative policies (`/admin/v1/auth/sandbox/policies`) restrict MCP `tools/call` per `agent_pattern` using `allowed_tools`, `denied_tools`, `allowed_streams`, parameter predicates (`eq`, `gt`, `contains`, `prefix`), sliding-window `max_calls_per_minute`, `hitl_risk_tools`, and `hitl_cost_threshold_usd`.
- Denied calls return `403 Forbidden`; high-risk or high-cost calls automatically create an Action-Bound HITL approval in `TaskManager` and return `202 Accepted` (`status: "hitl_approval_required"`).

## 6. AI-Native Governance (`AGENTS.md` & `AgBOM`)
- **AAIF `AGENTS.md`**: served live at `GET /AGENTS.md` so coding and runtime agents discover rules and endpoints automatically.
- **CSA/OWASP `AgBOM`**: live Agent Bill of Materials at `GET /agbom.json` and `GET /admin/v1/agents/{id}/agbom`.
