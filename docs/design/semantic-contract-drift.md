# Semantic Contract Drift Detection

Chaski extends contract-first Schema Registry governance with **Semantic Contract Drift Detection** in `crates/chaski-schema/src/semantic_drift.rs` and exposes it via `/v1/schemas/drift/*` (`crates/chaski-server/src/semantic_drift_http.rs`).

## Why Structural Compatibility Is Not Enough for AI Agents

A conventional Schema Registry validates structural compatibility (field names, JSON/Avro/Protobuf types). However, an event payload can remain **100% structurally identical** while breaking downstream AI agents:

```json
{ "status": "ACTIVE", "confidence": 0.85 }
```

| Field | v1 Business Meaning | v2 Business Meaning | Structural Registry | Semantic Drift Detector |
|---|---|---|---|---|
| `status = "ACTIVE"` | Establishment is physically operating | CRM record enabled in backoffice | Compatible | **Critical Semantic Drift** |
| `confidence` | Geocoding coordinate confidence (`0..1`) | Category classification confidence (`0..100%`) | Compatible | **Critical Semantic + Unit Drift** |

## Drift Dimensions Governed

- **Schema Drift:** Governed fields removed from the semantic contract.
- **Semantic Drift:** Embedding cosine shift below threshold (`0.85` default), enum symbol redefinition, or measurement unit change on an unchanged field name.
- **Policy Drift:** Contract governance/business rule `policy_version` evolution.
- **Runtime Data Drift:** Live event payloads violating expected numeric bounds (`expected_range`) or emitting undocumented enum literals.

## HTTP API (`/v1/schemas/drift/*`)

All endpoints are fail-closed under `SecurityManager` when `enforce_mode` is active (`401 Unauthorized` for anonymous requests).

| Method & Path | Purpose |
|---|---|
| `POST /v1/schemas/drift/contracts` | Register a versioned `SemanticContract` and automatically receive a `SemanticDriftReport` against the previous version. |
| `GET /v1/schemas/drift/contracts/{subject}` | List registered semantic contract versions for a subject. |
| `POST /v1/schemas/drift/observe` | Inspect a live JSON event payload against the active contract for runtime data/enum drift. |
| `GET /v1/schemas/drift/stats` | Retrieve `SemanticDriftStats` (`subjects_tracked`, `contracts_registered`, `breaking_drifts_detected`, `runtime_events_observed`, `runtime_drifts_detected`). |
