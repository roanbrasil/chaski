# Semantic Event Architecture — Future Design & Capabilities

This document captures high-leverage architectural ideas from **Semantic Publish/Subscribe**, **Event-Driven Semantic Caching**, **Information-Theoretic Context Selection**, and **Distributed Multi-Agent Consistency**, mapped directly onto existing **CHASKI** subsystems for future product evolution.

---

## 1. Current Baseline in CHASKI vs. Evolution Targets

| Capability | Already in CHASKI | Proposed Next Evolution |
| :--- | :--- | :--- |
| **Semantic Caching** | `InMemorySemanticCache` in `chaski-gateway-ai` (similarity + TTL) | **Event-Driven Selective Invalidation** (explicit + implicit predicate dependencies) |
| **Semantic Routing** | `CosineSemanticRouter` in `chaski-agents` + `EventPipeEngine` | **Tiered Adaptive Semantic Router** with routing-decision cache & subscription-aware invalidation |
| **Deduplication / Idempotency** | `event_id` + exact payload-hash guard & `InboxStore` | **Semantic Idempotency** across heterogeneous schemas/sources (preserving independent evidence) |
| **Backpressure & Coalescing** | `CoalescingWindowEngine` + `PriorityQueueEngine` (anti-starvation aging) | **Semantic-Aware Backpressure** (supersede latest-state updates while preserving audit events) |
| **Drift Governance** | Schema Registry (JSON/Avro/Protobuf) + `Eval Drift Gate` (`_sys.evals`) | **Semantic Contract Drift Detection** on structurally compatible schemas |
| **Context Engineering** | `Context Compiler` + `ChaskiDB` `GraphRAG` (`HNSW v2`, `MMR`, `HippoRAG PPR`, `max_tokens`) | **Minimum Sufficient Context** (marginal information gain / submodular early stopping) |
| **Multi-Agent Memory** | `ChaskiDB` bi-temporal edges (`valid_from_ns` / `valid_to_ns`, `supersede_edge`) | **Causal Consistency** (Vector Clocks / MVCC snapshots across concurrent agents) |

---

## 2. Event-Driven Semantic Cache Invalidation

### Problem
TTL-based semantic caches serve stale answers whenever underlying knowledge changes before expiration — and global invalidation destroys valid cache entries. The hardest case is **implicit dependencies**: a *newly created entity* (e.g., a new hotel near an airport, or a new compliance rule) did not exist when the cached answer was computed, so it is absent from any explicit entity-ID dependency list, yet it invalidates the cached top-$k$ result.

### Target Architecture in CHASKI
1. **Dependency Metadata per Cache Entry:**
   Store structured dependencies alongside each cached AI Gateway / `ChaskiDB` response:
   ```json
   {
     "entities": ["poi-A", "poi-B", "poi-C"],
     "attributes": ["coordinates", "stars", "status"],
     "predicates": { "stars": 4, "status": "OPEN" },
     "geo_bounds": { "center": [45.47, -73.74], "max_distance_m": 3000 },
     "schema_version": 7
   }
   ```
2. **Hybrid Impact Evaluation on Stream Events:**
   - **Deterministic filter:** check if an incoming event (`INSERT`/`UPDATE`/`DELETE`) matches `entities` or satisfies `predicates` + `geo_bounds` (catching newly inserted entities automatically).
   - **Probabilistic impact model:** for natural-language or subjective queries, estimate $p = P(\text{invalid} \mid e, q, D_t)$ using semantic similarity, attribute overlap, graph proximity in `ChaskiDB`, and source confidence.
3. **Cost-Risk Revalidation Policy:**
   Invalidate / revalidate only when expected stale-decision risk exceeds recomputation cost:
   $$p \cdot C_w > C_r \iff p > \frac{C_r}{C_w}$$
   where $C_r$ is revalidation cost and $C_w$ is the business cost of acting on a stale answer.

```mermaid
flowchart LR
    Ev["Stream Event (INSERT / UPDATE / DELETE)"] --> Match["Dependency Matcher\n(Entities + Predicates + Geo/Time)"]
    Match -->|No overlap| Keep["Keep Cache Entry"]
    Match -->|Candidate match| Score["Impact Estimator\nP(invalid | e, q, Dt)"]
    Score -->|"p > Cr / Cw"| Inv["Selective Invalidate / Revalidate"]
    Score -->|"p <= Cr / Cw"| Keep
```

---

## 3. Tiered Adaptive Semantic Event Routing (with Decision Cache)

### Problem
Evaluating every incoming event against every agent subscription using embeddings or an LLM scales as $O(|E| \times |A|)$, quickly becoming a latency and cost bottleneck.

### Target Architecture in CHASKI
Extend `CosineSemanticRouter` and `EventPipeEngine` into a **4-tier cost-aware router**:

1. **Tier 0 — Exact & Parameterized Pattern Cache:** reuse prior routing decisions for structurally/semantically recurring event templates (sub-millisecond).
2. **Tier 1 — Deterministic Rule / Predicate Engine:** fast exact/glob/JSON-path evaluation when formal predicates exist.
3. **Tier 2 — HNSW Semantic Subscription Cache (`ChaskiDB`):** approximate nearest-neighbor matching between event embeddings and natural-language agent subscriptions.
4. **Tier 3 — LLM Classifier Fallback:** invoked only for ambiguous, low-confidence, or novel events (and cached back into Tier 0/2).

**Subscription-Change Invalidation:** whenever an agent updates its natural-language subscription or capability metadata, invalidate only the cached routing entries bound to that agent.

---

## 4. Semantic Idempotency & Cross-Source Deduplication

### Problem
Exact `event_id` + payload-hash deduplication cannot detect when heterogeneous producers report the same real-world fact with different schemas (e.g., `HotelClosed` vs. `PropertyStatusChanged { status: "PERMANENTLY_CLOSED" }`).

### Target Architecture in CHASKI
Optional semantic deduplication layer in `InboxStore` / ingest scoring candidate pairs within a sliding time window:
$$S = w_1 S_{\text{entity}} + w_2 S_{\text{intent}} + w_3 S_{\text{time}} + w_4 S_{\text{effect}}$$

- **Avoid duplicate workflow execution** when $S \ge \tau$ (reusing prior validation/action results).
- **Preserve independent provenance:** still link both raw events as corroborating evidence nodes/edges in `ChaskiDB` rather than discarding audit history, and distinguish true duplicates from contradictions (e.g., *temporarily closed* vs. *permanently closed*).

---

## 5. Semantic-Aware Backpressure & State Coalescing

### Problem
Under event bursts ($\lambda > c\mu$), autonomous LLM consumers fall behind. Traditional drop/delay backpressure treats all events equally.

### Target Architecture in CHASKI
Enhance `CoalescingWindowEngine` and `PriorityQueueEngine` with per-subscription **coalescing semantics**:
- **Latest-State Mode (`supersede`):** collapse consecutive updates to the same entity/attribute (e.g., 5 phone updates in 10s) into the latest state, reducing effective arrival rate $\lambda_{\text{effective}} = \lambda(1 - r)$.
- **Audit Mode (`preserve_all`):** never coalesce events for compliance, billing, or audit consumers.
- **Urgency Priority:** combine with existing `PriorityQueueEngine` anti-starvation aging.

---

## 6. Semantic Contract Drift Detection

### Problem
A payload can remain 100% structurally compatible in Schema Registry (`{ "status": "ACTIVE", "confidence": 0.85 }`) while its business semantics silently change (e.g., `ACTIVE` shifting from *"physically operating"* to *"billing record enabled"*).

### Target Architecture in CHASKI
Extend `Eval Drift Gate` (`_sys.evals`) and `chaski-schema` to track **behavioral and value-distribution drift** alongside structural compatibility:
- Monitor enum/score distributions and downstream agent decision divergence per schema subject.
- Emit drift alerts on `_sys.evals` when consumer behavior shifts despite zero structural schema changes.

---

## 7. Minimum Sufficient Context & Multi-Agent Causal Consistency

- **Minimum Sufficient Context (Information Bottleneck):** extend `Context Compiler` + `ChaskiDB` `GraphRAG` (currently using `HNSW` + `BM25 RRF` + `MMR` + `HippoRAG PPR` + `max_tokens`) with marginal-gain early stopping so context packing stops adding chunks once incremental information gain drops below a configurable threshold — saving tokens without sacrificing decision accuracy.
- **Multi-Agent Causal Consistency:** attach logical clocks / MVCC snapshot versions (`at_time_ns` + causal version vectors) to `ChaskiDB` reads and `_sys.tasks` handoffs so concurrent agents detect stale reads and conflicting fact updates automatically.
- **Agentic Plan Caching:** cache validated DAG workflow templates in `_sys.dags` and selectively invalidate cached plans when underlying MCP tool schemas or policies change.

---

## 8. Semantic Broker Positioning & Comparative Matrix

Literature on **Semantic Message Brokers / Semantic Publish-Subscribe** evolved across three waves — none of which yet unifies semantic routing with a production durable log, Schema Registry, contract evolution, and cryptographic governance:

| Approach | Latency | Determinism | Delivery & Audit Guarantees | Contract / Governance Fit | Notable Works |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Topic / Exact Filter** (Kafka, NATS, RabbitMQ) | Sub-ms | 100% deterministic | Strong (durable log, offsets, DLQ) | High (Schema Registry + ACLs), zero semantic matching | Kafka, NATS, **LLM-X** (Lorenzoni, workshop paper, 2026) |
| **Wave 1: Ontology-Based Pub/Sub** | Low–Medium | Deterministic (within ontology) | Moderate | Rigid ontology maintenance; poor fit for free-form LLM payloads | **S-ToPSS** (Petrovic, VLDB 2003 demo), Wang (Middleware 2004) |
| **Wave 2: Vector / Embedding Pub/Sub** | Sub-ms – few ms (`HNSW`) | Approximate (recall trade-off, e.g., ~50% in pure P2P) | Weak unless paired with durable log | Strong when combined with policy predicates (EU AI Act / GDPR) | **OpenPubSub** (Zaarour, IEEE IoT 2022), **DISPS** (Yao, ICDE 2026), **AIngram** (preprint, 2026) |
| **Wave 3: LLM-in-the-Loop Router** | High (100ms–2s) | Non-deterministic | Hard to audit/replay without decision logs | High expressiveness, prohibitive cost at high event volume | **Neural Router** (preprint, 2026), **UAPS** (Guo, IEEE JCC 2026), **Federation of Agents** (NeurIPS 2025) |
| **CHASKI Governed Hybrid** (Target) | Sub-ms (Tier 0–2), fallback Tier 3 | **Deterministic contracts + bounded semantic matching** | **Strong** (durable log, Ed25519 provenance, hash-chained audit, DLQ) | **Full**: Schema Registry (JSON/Avro/Protobuf) + Policy Predicates + PII Crypto-Shredding + Tool Sandbox | **CHASKI** |

The latency column gives expected orders of magnitude, not measurements. The CHASKI row is a design target.

### Key Engineering Takeaway for CHASKI
Purely approximate semantic matching introduces non-determinism (recall drops and unpredictable fan-out), which undermines **delivery guarantees, compliance auditing, and contract compatibility**. CHASKI's unique positioning is **deterministic governance first** (Schema Registry, RBAC/ACL, Ed25519 provenance, policy predicates, tamper-evident audit) combined with **cost-aware, auditable hybrid semantic routing and caching** (`HNSW v2` + predicate filters + logged routing decisions).

---

## References
- Petrovic, M., Burcea, I., & Jacobsen, H.-A. (2003), *S-ToPSS: Semantic Toronto Publish/Subscribe System*, VLDB.
- Wang, J., Jin, B., & Li, J. (2004), *An Ontology-Based Publish/Subscribe System*, Middleware (LNCS).
- Dar et al. (1996), *Semantic Data Caching and Replacement*, VLDB.
- Iwerks, Samet & Smith (2003), *Continuous K-Nearest Neighbor Queries for Continuously Moving Points with Updates*, VLDB.
- Blanco et al. (2010), *Caching Search Engine Results over Incremental Indices*, SIGIR.
- Zaarour, T., Bhattacharya, A., & Curry, E. (2022), *OpenPubSub: Supporting Large Semantic Content Spaces in Peer-to-Peer Publish/Subscribe Systems for the Internet of Multimedia Things*, IEEE Internet of Things Journal. [doi:10.1109/jiot.2022.3158088](https://doi.org/10.1109/jiot.2022.3158088)
- Isahagian, V., Muthusamy, V., & Slominski, A. (2023), *Publish-subscribe with large language models*, Middleware Demos, Posters and Doctoral Symposium. [doi:10.1145/3626564.3629099](https://doi.org/10.1145/3626564.3629099)
- Rasmussen et al. (2025), *Zep: A Temporal Knowledge Graph Architecture for Agent Memory*.
- Zhang, Wornow & Olukotun (2025), *Agentic Plan Caching*, NeurIPS.
- *Federation of Agents* (2025), NeurIPS (MQTT pub/sub + HNSW agent matching).
- Yao, Y., Chen, L., & Shang, S. (2026), *Semantic Publish/Subscribe Over Evolving Topics* (DISPS), IEEE ICDE. [doi:10.1109/ICDE65706.2026.00103](https://doi.org/10.1109/ICDE65706.2026.00103)
- Guo, Y. (2026), *Boosting LLM Serving in Computility Networks Via a Publish-Subscribe Framework* (UAPS), IEEE JCC. [doi:10.1109/JCC72984.2026.00022](https://doi.org/10.1109/JCC72984.2026.00022)
- Lorenzoni, G., Alencar, P., & Cowan, D. (2026), *LLM-X: A Scalable Negotiation-Oriented Exchange for Communication Among Personal LLM Agents*, International Workshop on Agentic Engineering. [doi:10.1145/3786167.3788429](https://doi.org/10.1145/3786167.3788429)
- Schroeder et al. (2026), *vCache: Verified Semantic Prompt Caching*, ICLR.
- Dang, S., et al. (2026), *CacheSense: Freshness-Aware Semantic Caching with Selective Invalidation for LLM-Serving Backends*, CAIBDA. [doi:10.1109/CAIBDA70336.2026.11621808](https://doi.org/10.1109/CAIBDA70336.2026.11621808)
- Johnson, S. (2026, preprint), *Governance-Aware Vector Subscriptions for Multi-Agent Knowledge Ecosystems* (AIngram). [arXiv:2603.20833](https://arxiv.org/abs/2603.20833)
- *GroundedCache* (2026), *TRACE* (2026), *Neural Router* (2026), *DKC-LLM* (IEEE Access 2026).
