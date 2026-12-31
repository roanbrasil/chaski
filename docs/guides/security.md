# Zero-Trust Security, Privacy & Governance

Chaski embeds defense-in-depth controls directly in the data plane and control plane — zero external sidecars required.

## 0. Open and closed brokers

A broker is **open** or **closed**, and the same rule covers HTTP, SSE, WebSocket, gRPC, MCP and A2A.

| | Open (development) | Closed |
|---|---|---|
| How | No administrator token, enforcement off | `CHASKI_STREAM_ADMIN_TOKEN` or `_FILE` set, or enforcement turned on |
| Network | Loopback only, unless `CHASKI_ALLOW_INSECURE_LISTEN=true` | Any address, behind a TLS proxy |
| Requests without a credential | Accepted | `401`, except `/healthz`, `/readyz`, `/writez` and the console page |
| Routes without an explicit rule | Accepted | Global administrator only |

With an administrator token, enforcement cannot be turned off while the broker runs. Without one, `POST /admin/v1/auth/enforce` needs a global administrator key, and the choice survives restarts. If you lose that key, restart with `CHASKI_STREAM_ADMIN_TOKEN` to get back in.

### Which credential to use

| Credential | Use it for | Limits |
|---|---|---|
| Administrator token | Operating the broker | Does not read or publish events |
| API key `chk_ak_*` or JWT | Agents, services, and operators using the console | Its namespaces and roles, on every protocol |
| Stream grant | One producer or one consumer group on one stream | HTTP events, subscriptions and gRPC |
| AI Gateway key `chk_*` | `/ai/v1/*` | Budget, models and request rate |
| Webhook signing secret | `/v1/ingest/webhooks/{source}` | The stream and event type registered for that source |

Issue an agent key and publish with it:

```bash
curl -fsS http://127.0.0.1:8080/admin/v1/auth/keys \
  -H "Authorization: Bearer $CHASKI_STREAM_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"subject":"agent:billing","kind":"agent","namespaces":["default"],"roles":["agent"]}'
```

The token is shown once. The broker stores only its hash. Revoking a key also closes its open subscriptions at the next delivery or acknowledgement.

Prometheus needs a key of its own. This one can read `/metrics` and nothing else:

```bash
curl -fsS http://127.0.0.1:8080/admin/v1/auth/keys \
  -H "Authorization: Bearer $CHASKI_STREAM_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"subject":"service:prometheus","kind":"service","namespaces":["default"],"roles":["metrics"]}'
```

Save the token to a file that the Prometheus user can read, set `CHASKI_METRICS_KEY_FILE` to its path and run `docker compose up prometheus`.

### Environment variables

| Variable | Effect |
|---|---|
| `CHASKI_STREAM_ADMIN_TOKEN` or `CHASKI_STREAM_ADMIN_TOKEN_FILE` | Administrator token, at least 32 visible ASCII characters. Set only one |
| `CHASKI_MASTER_KEK_B64` or `CHASKI_MASTER_KEK_FILE` | 32-byte key, in base64, that protects PII keys. Set only one |
| `CHASKI_ALLOW_INSECURE_LISTEN` | `true` lets an open broker listen beyond loopback, for isolated networks only |
| `CHASKI_MTLS_PROXY_SECRET` | At least 32 characters. The client certificate header counts only when the proxy also sends this value in `x-chaski-proxy-secret` |
| `CHASKI_RAFT_SHARED_SECRET` | Required by the experimental cluster outside an open loopback setup |
| `CHASKI_CLUSTER_NODE_ID`, `CHASKI_CLUSTER_PEERS` | This node's number and the peers of the experimental cluster, as `2=http://host:port,3=http://host:port` |
| `CHASKI_CLUSTER_QUORUM` | `true` replicates the record log across those peers. Required with `CHASKI_CLUSTER_PEERS`; the broker refuses to start without it |
| `CHASKI_CLUSTER_CLIENT_HTTP`, `CHASKI_CLUSTER_CLIENT_GRPC` | Addresses at which clients reach the members of a quorum cluster, this one included, as `1=https://host:port,2=https://host:port`. Give every member the same lists. See [the leader's address](enterprise-readiness.md#find-the-leader). Default empty |

## 1. AuthN, RBAC/ACL & Tamper-Evident Audit
- API keys (`chk_ak_*`), HS256 JWT, and client certificate subjects vouched for by a trusted proxy, with broker-stamped verified sender headers.
- Namespace isolation and per-event-type ACLs (blocking agents from forging `approval.decided` or writing `_sys.*`).
- Hash-chained `_sys.audit.security` stream verifiable via `GET /admin/v1/auth/audit/verify`. The check covers the whole chain and continues across restarts. It cannot prove that the newest entries were not cut off, so export the head hash to another system.

## 2. SSRF Egress Firewall & Data-Plane Guardrails
- **SSRF Egress Firewall** (`/admin/v1/auth/egress`): blocks private CIDRs, loopback, link-local, and cloud IMDS (`169.254.169.254`) on outbound webhooks (with redirects disabled), MCP upstreams and triggers, and A2A remotes and push notifications. Names are resolved when dialing, so a DNS answer cannot redirect a request to a private address.
- **Secret Redaction & Prompt-Injection Guardrails** (`/admin/v1/auth/guardrails`): scans event payloads on ingest to redact leaked credentials (AWS, OpenAI, Stripe, GitHub, PEM keys, JWTs) and block indirect prompt-injection attacks.

## 3. Ed25519 Event Provenance & Delegation Chains (Confused Deputy Prevention)
- Register/revoke per-agent Ed25519 public keys (`/admin/v1/auth/provenance/keys`, backed by pure-Rust `ed25519-compact`).
- Verify `chaski_signer` + `chaski_signature` over canonical envelope hashes on ingest and stamp `x-chaski-provenance-verified: true`.
- Verify multi-hop signed delegation chains (`chaski_delegation_chain`: `principal -> agent A -> agent B`) with **strict scope attenuation** — blocking privilege escalation (*Confused Deputy* attacks).

## 4. PII Field-Level Envelope Encryption (`AES-256-GCM`) & Crypto-Shredding (LGPD/GDPR)
- Automatically discovers `pii: true` / `x-pii: true` fields from Schema Registry JSON Schemas (or `x-chaski-pii-fields` header).
- Envelope-encrypts PII fields per data subject using per-subject 256-bit DEKs wrapped by a 256-bit Master KEK (`CHASKI_MASTER_KEK_B64`), preserving string type (`chaski:enc:v1|...`) so JSON Schema validation remains green.
- Global administrators decrypt with `?decrypt_pii=true`.
- A closed broker without a master key refuses events that contain declared PII. An open broker creates a local key in `security.redb`, which protects nothing if someone copies the data directory.
- The broker refuses to start when the configured key does not open the stored subject keys.
- **Right to Erasure (`DELETE /v1/privacy/subjects/{id}/keys`)**: permanently destroys the subject's DEK so historical append-only log segments return `[CRYPTO-SHREDDED]` forever without rewriting immutable logs, and blocks new PII ingestion (`410 Gone`).

## 5. Policy-as-Code Least-Privilege Tool Sandboxing & Auto-HITL Escalation
- Declarative policies (`/admin/v1/auth/sandbox/policies`) restrict MCP `tools/call` per `agent_pattern` using `allowed_tools`, `denied_tools`, `allowed_streams`, parameter predicates (`eq`, `gt`, `contains`, `prefix`), sliding-window `max_calls_per_minute`, `hitl_risk_tools`, and `hitl_cost_threshold_usd`.
- Policies apply to the authenticated agent. Leaving out `X-Chaski-Agent-Id` does not skip them.
- Denied calls return `403 Forbidden`; high-risk or high-cost calls automatically create an Action-Bound HITL approval in `TaskManager` and return `202 Accepted` (`status: "hitl_approval_required"`). Once a person approves the call, repeating it runs it once. See [actions that need approval](tasks.md#actions-that-need-approval).

## 6. AI-Native Governance (`AGENTS.md` & `AgBOM`)
- **AAIF `AGENTS.md`**: served live at `GET /AGENTS.md` so coding and runtime agents discover rules and endpoints automatically.
- **CSA/OWASP `AgBOM`**: live Agent Bill of Materials at `GET /agbom.json` and `GET /admin/v1/agents/{id}/agbom`.
