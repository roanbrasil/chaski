# Architecture & Workflow Diagrams Gallery

Visual reference of Chaski's internal pipelines, security boundaries, `ChaskiDB` GraphRAG engine, and agentic orchestration patterns.

---

## 1. End-to-End EDAA Broker Topology

```mermaid
flowchart TB
    subgraph Clients["Producers, Consumers & AI Agents"]
        Py["Python SDK"]
        TS["TypeScript SDK"]
        MCPClient["MCP 2026-07-28 Clients"]
        A2AAgent["A2A v1.0 Peer Agents"]
    end

    subgraph Chaski["CHASKI Single Binary (Rust)"]
        HTTP["HTTP / SSE / WS / gRPC"]
        Sec["Zero-Trust Layer\nRBAC • Ed25519 • Guardrails • PII AES-GCM • Tool Sandbox"]
        Log["Durable Segmented Log + Schema Registry + Raft"]
        EIP["EIP Engine\nPipes • Wire Tap • Splitter • Priority Queue • Windows"]
        Orch["Agentic Orchestrator\nDAGs • Sagas • Prompts • Gather • Goals • HITL • Budgets"]
        Conn["Chaski Connect\nStreaming RAG • Enricher • Iceberg/Lance Sink"]
        DB["ChaskiDB (redb)\nHNSW SQ8 + BM25 + Temporal Graph + HippoRAG PPR"]
        UI["Embedded Web Console (/ui) + OpenAPI/AsyncAPI/LLMAPI"]
    end

    Clients --> HTTP --> Sec --> Log
    Log --> EIP
    Log --> Orch
    Log --> Conn <--> DB
    Chaski --> UI
```

---

## 2. Zero-Trust Ingest & PII Crypto-Shredding Pipeline

```mermaid
sequenceDiagram
    participant Agent as AI Agent
    participant Ingress as Chaski Ingest (/events)
    participant Guard as Guardrails & Ed25519
    participant Privacy as PII AES-256-GCM Engine
    participant Log as Immutable Segmented Log

    Agent->>Ingress: POST event (chaski_signer, chaski_signature, delegation_chain)
    Ingress->>Guard: Authenticate + RBAC + Secret Redaction + Prompt-Injection Check
    Guard->>Guard: Verify Ed25519 signature & attenuated delegation chain
    alt Invalid signature or Confused Deputy escalation
        Guard-->>Agent: 403 Forbidden (+ Audit Entry)
    end
    Guard->>Privacy: Discover Schema `pii: true` fields
    Privacy->>Privacy: Encrypt PII with per-subject DEK (wrapped by Master KEK)
    Privacy->>Log: Append ciphertext envelope (`chaski:enc:v1|...`)
    Log-->>Agent: 202 Accepted
    Note over Privacy,Log: Later: DELETE /v1/privacy/subjects/{id}/keys destroys DEK -> reads return [CRYPTO-SHREDDED]
```

---

## 3. ChaskiDB Hybrid Vector (HNSW v2) + HippoRAG GraphRAG

```mermaid
flowchart LR
    Query["Agent Query\n(query + PropertyFilters + mmr_lambda)"]
    Query --> HNSW["Pure-Rust HNSW v2\nSQ8 Quantized Prefilter + f32 Rescore"]
    Query --> BM25["Lexical BM25 Index"]
    HNSW --> RRF["Reciprocal Rank Fusion (RRF)"]
    BM25 --> RRF
    RRF --> MMR["MMR Diversity Reranking"]
    MMR --> Seeds["Top-K Anchor Nodes"]
    Seeds --> BFS["Bi-Temporal Subgraph Expansion\n(at_time_ns)"]
    BFS --> PPR["HippoRAG Personalized PageRank"]
    PPR --> Out["Token-Budgeted Context + QueryTrace + /v1/db/metrics"]
```

---

## 4. Chaski Connect: Streaming RAG & Lakehouse Sinks

```mermaid
flowchart LR
    Stream["Source Stream (e.g. kb.updates / orders)"] --> Sink1["chaski_db_sink\nAuto-Index + Chunking"]
    Stream --> Enrich["graph_rag_enricher\nStream-Graph Join"]
    Stream --> Lake["lakehouse_sink\nMicro-Batch Buffer"]

    Sink1 --> ChaskiDB["ChaskiDB"]
    ChaskiDB -.->|Live Context| Enrich
    Enrich --> Target["Enriched Stream"]
    Lake --> Iceberg["Apache Iceberg v2 / Lance / NDJSON\n(<data_dir>/lakehouse/<table>/)"]
```

---

## 5. Policy-as-Code MCP Tool Sandboxing & Auto-HITL Escalation

```mermaid
flowchart TD
    Call["MCP tools/call\n(x-chaski-agent-id + tool + arguments)"] --> Eval["ToolSandboxEngine"]
    Eval -->|denied_tools / outside allowed_tools / rate cap| Deny["403 Forbidden\n+ Audit Entry"]
    Eval -->|hitl_risk_tools / cost >= threshold / predicate| HITL["Create Action-Bound HITL Approval\nin TaskManager"]
    HITL --> Resp202["202 Accepted\nstatus: hitl_approval_required + approval_id"]
    Eval -->|Allowed| Exec["Execute Native or Upstream MCP Tool\n(SSRF Egress Protected)"]
    Exec --> Resp200["200 OK JSON-RPC Result"]
```

---

## 6. Embedded Web Console Screenshots

| Streams & Live Tail | Pipes & Event-Sourced Sagas |
| :---: | :---: |
| ![Streams Live Tail](assets/screenshots/01-streams-live-tail.png) | ![Pipes & Sagas](assets/screenshots/02-pipes-sagas.png) |

| Agentic Patterns & Context Compiler | Eval Drift Gate & Two-Phase Budgets |
| :---: | :---: |
| ![Patterns & Context](assets/screenshots/03-patterns-context.png) | ![Evals & Budgets](assets/screenshots/04-evals-budgets.png) |

| Webhooks & Canary Routing | Interactive OpenAPI 3.1 Docs |
| :---: | :---: |
| ![Webhooks & Canary](assets/screenshots/05-webhooks-canary.png) | ![OpenAPI Docs](assets/screenshots/06-openapi-docs.png) |

| ChaskiDB & GraphRAG Studio | DAGs, Prompts & Chaski Connect |
| :---: | :---: |
| ![ChaskiDB & GraphRAG](assets/screenshots/07-chaskidb-graphrag.png) | ![DAGs, Prompts & Connect](assets/screenshots/08-dags-prompts-connect.png) |

| Enterprise Security & AAIF Discovery Hub |
| :---: |
| ![Security & Discovery Hub](assets/screenshots/09-security-discovery.png) |
