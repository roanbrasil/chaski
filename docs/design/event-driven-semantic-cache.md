# Event-Driven Semantic Cache Invalidation & Evidence-Audited Decision Replay

Chaski implements **Event-Driven Semantic Cache Invalidation** in `crates/chaski-gateway-ai/src/semantic_invalidation.rs` and exposes it over HTTP at `/v1/ai/cache/*` (`crates/chaski-server/src/semantic_cache_http.rs`).

## Problem Statement

Traditional semantic caches reuse LLM/agent decisions based solely on query embedding similarity (often with a fixed TTL). In dynamic knowledge environments, two failure modes arise:

1. **False invalidations (over-invalidation):** Updating an irrelevant attribute (e.g., a hotel's phone number) invalidates a cached geographic ranking even though the answer did not change.
2. **Implicit staleness (missed invalidations):** A **new entity** is created inside the spatial or semantic scope of a cached query (e.g., a new 4-star hotel opens near Montreal Airport YUL). Because that entity did not exist when the answer was computed, it does not appear in the cache entry's explicit dependency list — yet it invalidates the cached top-$K$ answer.

Formally, given a query $q$, knowledge state $D_t$, and inbound domain event $e$ producing $D_{t+1}$, the invalidator estimates whether:

$$d\big(F(q, D_t),\, F(q, D_{t+1})\big) > \delta$$

without re-executing the full agentic workflow, minimizing total cost:

$$J = C_r N_r + C_e N_e + C_m$$

where $C_r N_r$ is recomputation cost, $C_e N_e$ is stale-decision error cost, and $C_m$ is maintenance overhead.

## Architecture & Invalidation Rules

`EventDrivenSemanticCache` evaluates each inbound `KnowledgeChangeEvent` (`entity_created`, `entity_updated`, `entity_deleted`, `policy_changed`) strictly within the event's tenant `namespace`:

| Mechanism | Trigger | Example |
|---|---|---|
| **Explicit dependency + field filter** | `entity_id ∈ entry.entity_deps` AND (`changed_fields ∩ relevant_fields ≠ ∅` or `entity_deleted`) | Hotel category/coordinates change -> **invalidated**. Hotel phone update -> **preserved** (zero false invalidation). |
| **Implicit spatial + topic scope** | `entity_created` with `geo_point ∈ entry.spatial_scope` AND overlapping `topic_tags` | New hotel opens near Montreal Airport (YUL) -> **invalidated**. New hotel in Tokyo -> **preserved**. |
| **Implicit semantic impact** | `entity_created` with `cosine(event_embedding, query_embedding) ≥ δ` (when no spatial bbox contradicts) | New domain fact semantically impacting a cached decision -> **invalidated**. |
| **Policy invalidation** | `policy_changed` matching `topic_tags` or explicit deps | Ranking/compliance policy update -> **invalidated**. |

Every lookup appends a `DecisionEvidenceRecord` capturing `query_sha256`, `cache_hit`, `matched_entry_id`, `similarity`, `model_version`, `embedding_model`, `evidence_ids`, and `invalidation_epoch` for reproducible semantic replay and governance audits.

## Changing the embedding model

Similarity has no meaning between vectors of different models, even when their dimensions match. Set `embedding_model` to the model and its revision (for example `bge-m3@r2`) on entries, lookups and events.

- A lookup considers only entries with the same `embedding_model`. After a change of model the old entries stop matching at once, and both generations can stay cached during a rollout.
- An `entity_created` event whose vector comes from another model cannot show that an entry is unaffected. If the topics overlap and no spatial scope decides, the entry is invalidated. Entries or events without topic tags count as overlapping.
- Requests without `embedding_model` match only entries without it. Chaski cannot tell which model produced those vectors, so clients that never declare it are not protected.

`model_version` describes the model that wrote the answer. It is recorded and never compared.

## HTTP API (`/v1/ai/cache/*`)

All endpoints are fail-closed under `SecurityManager` when `enforce_mode` is enabled (`401 Unauthorized` without a valid API key / JWT / mTLS principal).

| Method & Path | Purpose |
|---|---|
| `POST /v1/ai/cache/entries` | Store a `GroundedCacheEntry` with `entity_deps`, `relevant_fields`, `topic_tags`, `spatial_scope`, and `evidence_ids`. |
| `POST /v1/ai/cache/lookup` | Semantic cosine-similarity lookup within `namespace`; records a `DecisionEvidenceRecord` and increments `tokens_saved` on hit. |
| `POST /v1/ai/cache/events` | Apply a `KnowledgeChangeEvent` and return an `InvalidationReport` (`explicit_invalidated`, `implicit_invalidated`, `entries_preserved`). |
| `GET /v1/ai/cache/stats` | Retrieve `SemanticInvalidationStats` (`hits`, `misses`, `explicit_invalidations`, `implicit_invalidations`, `events_ignored`, `tokens_saved`, `invalidation_epoch`, `embedding_model_rejections`). |
| `GET /v1/ai/cache/decisions` | Retrieve the reproducible `DecisionEvidenceRecord` audit log. |

## Scientific Foundations

- **Dar et al. (VLDB 1996)** — *Semantic Data Caching and Replacement* (semantic region descriptions and incremental remainder queries).
- **Blanco et al. (SIGIR 2010)** — *Caching Search Engine Results over Incremental Indices* (newly inserted items invalidating cached top-$K$ rankings).
- **Zhang, Wornow & Olukotun (NeurIPS 2025)** — *Agentic Plan Caching*.
- **Schroeder et al. (ICLR 2026)** — *vCache* (statistical error bounds for semantic caches).
- **GroundedCache (2026)** & **CacheSense (2026)** — evidence-grounded revalidation and selective invalidation under evolving documents.
