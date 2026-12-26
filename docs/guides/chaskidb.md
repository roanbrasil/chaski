# ChaskiDB & Chaski Connect

**ChaskiDB** is an embedded, `redb`-backed **Hybrid Vector + BM25 + Temporal Knowledge Graph** database built directly into the Chaski binary (`crates/chaski-db`).

## Vector & GraphRAG Architecture

- **Pure-Rust HNSW v2**: multi-layer $O(\log N)$ ANN search with Algorithm 4 Diversity Pruning, pre-normalized L2 Cosine vectors, **SQ8 (`i8`) scalar quantization** with two-stage `f32` rescoring, pre-filtered traversal, and **MMR (`mmr_lambda`)** diversity reranking.
- **Hybrid Fusion**: Reciprocal Rank Fusion (RRF) combining HNSW dense vector similarity + lexical BM25.
- **Temporal Knowledge Graph**: bi-temporal edges (`valid_from_ns` / `valid_to_ns`), `supersede_edge`, `merge_nodes`, N-hop BFS traversal, and **HippoRAG Personalized PageRank (PPR)** + Label Propagation communities.
- **Plug-and-Play Observability**: every `/v1/db/rag` response includes a structured `QueryTrace` (`latency_ms`, `expanded_nodes`, `estimated_tokens`, `traceparent`) and Prometheus metrics at `/v1/db/metrics` (also merged into `/metrics`).

```mermaid
flowchart LR
    Q["Query + Filters + mmr_lambda"] --> HNSW["HNSW v2 (SQ8 + f32 rescore)"]
    Q --> BM25["Lexical BM25 Index"]
    HNSW --> RRF["Reciprocal Rank Fusion + MMR"]
    BM25 --> RRF
    RRF --> Seeds["Anchor Seed Nodes"]
    Seeds --> Graph["Temporal Subgraph + HippoRAG PPR"]
    Graph --> Ctx["Token-Budgeted GraphRAG Context + QueryTrace"]
```

---

## Using ChaskiDB

=== "Python SDK"

    ```python
    client.db_upsert_node(
        "policy-pix",
        kind="Policy",
        label="PIX Refund SLA",
        content="Enterprise accounts receive instant PIX refunds within 24h.",
        properties={"tier": "enterprise"},
    )
    client.db_upsert_node("svc-pix", kind="Service", label="PIX Gateway", content="Handles idempotent refunds.")
    client.db_upsert_edge("policy-pix", "svc-pix", "EXECUTED_BY")

    rag = client.db_rag("instant PIX refund", top_k=3, use_ppr=True, mmr_lambda=0.7)
    print(rag["context_text"])
    print(rag["trace"])
    ```

=== "TypeScript SDK"

    ```ts
    await client.dbUpsertNode({
      id: "policy-pix",
      kind: "Policy",
      label: "PIX Refund SLA",
      content: "Enterprise accounts receive instant PIX refunds within 24h.",
      properties: { tier: "enterprise" },
    });
    await client.dbUpsertEdge({
      from_id: "policy-pix",
      to_id: "svc-pix",
      relation: "EXECUTED_BY",
    });

    const rag = await client.dbRag({
      query: "instant PIX refund",
      top_k: 3,
      use_ppr: true,
      mmr_lambda: 0.7,
    });
    console.log(rag.context_text);
    ```

---

## Chaski Connect (Streaming RAG & Lakehouse Sinks)

**Chaski Connect** bridges real-time event streams with `ChaskiDB` and Open Lakehouse formats (Kafka Streams / Connect style):

1. **`chaski_db_sink` (Streaming RAG)**: automatically indexes incoming stream events into `ChaskiDB` nodes (with optional document chunking and parent edge linking).
2. **`graph_rag_enricher` (Stream-Graph Join)**: enriches incoming events with live `ChaskiDB` GraphRAG context and publishes the enriched event to a target stream.
3. **`lakehouse_sink` (Apache Iceberg v2 / Lance / NDJSON)**: writes a data file and an Iceberg/Lance metadata manifest under `<data_dir>/lakehouse/<namespace>/<table>/` once `batch_size` events wait. File numbers only go up, also after a restart and when a loader takes files away. The `last-batch` file in the table directory keeps the last number. After a crash during a write, a data file without a manifest can be incomplete.

How connectors work:

- A connector reads the log of its source stream, from the events stored after it was created. It sees every event, published over HTTP, gRPC, MCP or by a schedule, and works after the producer has its answer.
- The consumer group `connect:<id>` keeps its position. Connectors are saved, and go on there after a restart.
- `buffered_events` counts the events that the connector has not read yet. They wait in the log, not in memory. `POST /admin/v1/connectors/{id}/flush` writes the waiting events of a `lakehouse_sink` now. If nothing matches, `records_written` is `0` and there is no new file.
- If the work fails, for example because the disk is full, the connector tries again with pauses of up to 30 seconds. `last_error` shows the reason.
- An event that can never be worked on goes to `<source stream>.dlq`. `rejected_count` counts these events.
- If retention removes events before the connector reads them, `missed_count` counts them. Keep events longer than the longest stop that you expect. It also counts events that cannot be read.
- After you delete a connector, its consumer group stays in the list of consumers.
- After a crash, some events are read again. Nodes, edges and enriched events are stored once even so. **A `lakehouse_sink` can write the same events into two files. Remove repetitions by `event_id` when you load them.**
- An event goes through at most 8 pipes and enrichers, so that a loop ends.
- In a cluster, the leader does the work. Lakehouse files and `ChaskiDB` stay on the disk of the member that was the leader then. When the leader changes during a batch, the same events can be in files on two members.

```python
client.create_connector({
    "id": "kb-streaming-rag",
    "kind": "chaski_db_sink",
    "source_stream": "kb.updates",
    "entity_kind": "KnowledgeArticle",
    "id_field": "id",
    "label_field": "title",
    "content_field": "content",
})
```
