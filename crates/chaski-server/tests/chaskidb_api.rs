//! E2E tests for **`ChaskiDB`** (`/v1/db/*`: Hybrid Vector + BM25 + Temporal Knowledge Graph + `GraphRAG`, `#160`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use axum::http::StatusCode;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn chaskidb_hybrid_search_temporal_graph_and_graphrag_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // 1. Upsert 3 nodes: Customer -> Contract -> SLA Policy
    for node in [
        json!({
            "id": "cust-globex",
            "kind": "Customer",
            "label": "Globex Industries",
            "content": "Global manufacturing customer with platinum support plan",
            "valid_from_ns": 100
        }),
        json!({
            "id": "contract-2026",
            "kind": "Contract",
            "label": "Globex 2026 MSA",
            "content": "Master service agreement covering mission-critical event brokers",
            "valid_from_ns": 100
        }),
        json!({
            "id": "sla-platinum",
            "kind": "Policy",
            "label": "Platinum SLA",
            "content": "15-minute response time and automatic credit refund on P1 outage",
            "valid_from_ns": 100
        }),
    ] {
        assert_eq!(
            client
                .post(format!("{base}/v1/db/nodes"))
                .json(&node)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
    }

    // 2. Link edges: cust-globex -[SIGNED]-> contract-2026 -[INCLUDES]-> sla-platinum
    assert_eq!(
        client
            .post(format!("{base}/v1/db/edges"))
            .json(&json!({
                "from_id": "cust-globex",
                "to_id": "contract-2026",
                "relation": "SIGNED",
                "valid_from_ns": 100
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/db/edges"))
            .json(&json!({
                "from_id": "contract-2026",
                "to_id": "sla-platinum",
                "relation": "INCLUDES",
                "valid_from_ns": 100
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 3. Hybrid Vector + BM25 Search (RRF)
    let search: Value = client
        .post(format!("{base}/v1/db/search"))
        .json(&json!({
            "query": "Globex Industries platinum support",
            "top_k": 2,
            "at_time_ns": 200
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(search["hits"][0]["node"]["id"], "cust-globex");

    // 4. Multi-hop shortest path (2 hops: cust-globex -> contract-2026 -> sla-platinum)
    let path: Value = client
        .get(format!(
            "{base}/v1/db/path?from=cust-globex&to=sla-platinum&at_time_ns=200"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(path["found"], true);
    assert_eq!(
        path["path"],
        json!(["cust-globex", "contract-2026", "sla-platinum"])
    );

    // 5. Hybrid GraphRAG (vector+BM25 anchor -> 2-hop graph expansion -> token-budgeted context)
    let rag: Value = client
        .post(format!("{base}/v1/db/rag"))
        .json(&json!({
            "query": "Globex Industries",
            "top_k": 1,
            "max_hops": 2,
            "max_tokens": 800,
            "at_time_ns": 200
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ctx = rag["context_text"].as_str().unwrap();
    assert!(ctx.contains("Globex Industries"));
    assert!(ctx.contains("Globex 2026 MSA"));
    assert!(ctx.contains("Platinum SLA"));
    assert!(ctx.contains("SIGNED"));
    assert!(ctx.contains("INCLUDES"));

    // 6. Stats & delete
    let stats: Value = client
        .get(format!("{base}/v1/db/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_nodes"], 3);
    assert_eq!(stats["total_edges"], 2);

    assert_eq!(
        client
            .delete(format!("{base}/v1/db/nodes/contract-2026"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let after: Value = client
        .get(format!("{base}/v1/db/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after["total_nodes"], 2);
    assert_eq!(after["total_edges"], 0);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn chaskidb_v2_ingest_supersede_ppr_snapshot_and_prometheus_observability_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // 1. Auto-chunking document ingest
    let ing: Value = client
        .post(format!("{base}/v1/db/ingest"))
        .json(&json!({
            "id": "policy-doc",
            "title": "Security Runbook",
            "text": "Always validate SSRF egress rules before dispatching webhooks. ".repeat(14),
            "chunk_size": 150,
            "chunk_overlap": 25,
            "properties": { "team": "secops" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let chunk_ids = ing["chunk_ids"].as_array().unwrap();
    assert!(chunk_ids.len() >= 3);

    // 2. Hybrid GraphRAG with HippoRAG PPR + metadata filter + traceparent
    let rag: Value = client
        .post(format!("{base}/v1/db/rag"))
        .json(&json!({
            "query": "SSRF egress rules webhooks",
            "filters": [{ "field": "team", "op": "eq", "value": "secops" }],
            "top_k": 2,
            "max_hops": 2,
            "use_ppr": true,
            "max_tokens": 500,
            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rag["trace"]["ppr_enabled"], true);
    assert!(rag["ppr_scores"].as_object().unwrap().len() >= 2);
    assert!(
        rag["context_text"]
            .as_str()
            .unwrap()
            .contains("Security Runbook")
    );

    // 3. Communities & Portable NDJSON snapshot export/restore
    let comms: Value = client
        .get(format!("{base}/v1/db/communities"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(comms["communities"].as_array().unwrap().len(), 0);

    let snap = client
        .get(format!("{base}/v1/db/snapshot?namespace=default"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let restored: Value = client
        .post(format!("{base}/v1/db/restore"))
        .body(snap)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(restored["nodes_restored"].as_u64().unwrap() >= 4);

    // 4. Plug-and-play observability: global /metrics includes ChaskiDB Prometheus metrics
    let prom = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom.contains("chaski_db_nodes_total"));
    assert!(prom.contains("chaski_db_hnsw_vectors_total"));
    assert!(prom.contains("chaski_db_queries_total{op=\"graphrag\"} 1"));
    assert!(prom.contains("chaski_db_rag_tokens_total"));

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
