# Semantic Idempotency & Event Deduplication

Chaski provides **Semantic Idempotency & Multi-Source Event Deduplication** in `crates/chaski-agents/src/semantic_idempotency.rs` and exposes it over HTTP at `/v1/events/idempotency/*` (`crates/chaski-server/src/semantic_idempotency_http.rs`).

## Problem Statement

Conventional brokers deduplicate only by exact `event_id`. In multi-provider Event-Driven Agentic Architectures, two structurally different events can describe the exact same real-world occurrence:

```json
{ "eventId": "A123", "type": "HotelClosed", "hotelId": "456" }
{ "eventId": "B789", "type": "PropertyStatusChanged", "propertyId": "456", "status": "PERMANENTLY_CLOSED" }
```

Processing both wastes LLM tokens and risks duplicate side effects, yet blindly dropping the second event destroys independent corroboration evidence.

## How `SemanticIdempotencyEngine` Resolves It

For each inbound `SemanticEventCandidate`, the engine correlates `(namespace, entity_id)`, `temporal_window_secs`, `canonical_effect`, and cosine similarity of `intent_embedding`:

| Outcome | Condition | Behavior |
|---|---|---|
| `processed_new` | No equivalent event in temporal window | Execute agent workflow and store canonical `decision_payload`. |
| `exact_duplicate` | Same `(namespace, event_id)` already seen | Suppress re-execution and return cached decision. |
| `semantic_duplicate` | Different `event_id`, **same source**, same entity & intent in window | Suppress re-execution, link event ID, reuse cached decision. |
| `independent_corroboration` | Different `event_id`, **distinct independent source**, same entity & intent in window | Reuse cached decision (saving tokens) while preserving the event as independent corroborating evidence. |

Events arriving outside `temporal_window_secs` (or with a distinct semantic effect) are treated as legitimate new occurrences (`processed_new`).

## HTTP API (`/v1/events/idempotency/*`)

All endpoints are fail-closed under `SecurityManager` when `enforce_mode` is enabled (`401 Unauthorized` without valid auth).

| Method & Path | Purpose |
|---|---|
| `POST /v1/events/idempotency/evaluate` | Evaluate an inbound `SemanticEventCandidate` and return an `IdempotencyEvaluation`. |
| `GET /v1/events/idempotency/records?namespace=...` | List canonical `IdempotencyRecord`s and their attached `corroborating_events`. |
| `GET /v1/events/idempotency/stats` | Retrieve `SemanticIdempotencyStats` (`total_evaluated`, `processed_new`, `exact_duplicates`, `semantic_duplicates`, `independent_corroborations`, `tokens_saved`). |
