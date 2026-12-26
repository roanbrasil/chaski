//! E2E tests for **Chaski Connect** (`#171`), AAIF `AGENTS.md`, and CSA **`AgBOM`**.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use axum::http::StatusCode;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn chaski_connect_streaming_rag_enricher_iceberg_sink_and_agbom_e2e() {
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

    // 1. Create source streams
    for name in ["crm.customers", "tickets.raw"] {
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/streams"))
                .json(&json!({ "name": name }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
    }

    // 2. Register ChaskiDbSink (Streaming RAG: crm.customers -> ChaskiDB)
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/connectors"))
            .json(&json!({
                "id": "conn-crm-rag",
                "source_stream": "crm.customers",
                "kind": "chaski_db_sink",
                "entity_kind": "Customer",
                "id_field": "customer_id",
                "label_field": "name",
                "content_field": "notes"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 3. Register GraphRagEnricher (tickets.raw -> ChaskiDB GraphRAG -> tickets.enriched)
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/connectors"))
            .json(&json!({
                "id": "conn-ticket-enricher",
                "source_stream": "tickets.raw",
                "kind": "graph_rag_enricher",
                "target_stream": "tickets.enriched",
                "query_field": "summary",
                "top_k": 2,
                "max_hops": 2,
                "max_tokens": 500
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 4. Register Apache Iceberg LakehouseSink on tickets.raw
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/connectors"))
            .json(&json!({
                "id": "conn-iceberg",
                "source_stream": "tickets.raw",
                "kind": "lakehouse_sink",
                "table_name": "support_tickets",
                "format": "iceberg",
                "batch_size": 50
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 5. Publish customer event -> automatically indexed into ChaskiDB
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/crm.customers/events"
            ))
            .json(&json!({
                "event_type": "customer.updated",
                "payload": {
                    "customer_id": "cust-initech",
                    "name": "Initech Corp",
                    "notes": "Enterprise platinum SLA with instant refund approval"
                }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // Connectors work after the publication was answered.
    let eventually = async |path: &str, done: &dyn Fn(&Value) -> bool| {
        for _ in 0..200 {
            let response = client.get(format!("{base}{path}")).send().await.unwrap();
            if let Ok(body) = response.json::<Value>().await
                && done(&body)
            {
                return body;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("{path} never had the result");
    };
    let node = eventually("/v1/db/nodes/cust-initech", &|b| b["label"].is_string()).await;
    assert_eq!(node["label"], "Initech Corp");

    // 6. Publish ticket event -> automatically enriched with ChaskiDB GraphRAG & buffered in Iceberg sink
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/tickets.raw/events"
            ))
            .json(&json!({
                "event_type": "ticket.opened",
                "payload": {
                    "ticket_id": "T-900",
                    "summary": "Initech Corp refund request"
                }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    let enriched_events = eventually(
        "/v1/namespaces/default/streams/tickets.enriched/events",
        &|b| b["events"][0].is_object(),
    )
    .await;
    let ctx_text = enriched_events["events"][0]["payload"]["_chaskidb_context"]["context_text"]
        .as_str()
        .unwrap();
    assert!(ctx_text.contains("Initech Corp"));

    // 7. Flush Iceberg sink and verify Apache Iceberg v2 metadata manifest on disk
    let flush: Value = client
        .post(format!("{base}/admin/v1/connectors/conn-iceberg/flush"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(flush["records_written"], 1);
    let manifest_path = flush["manifest_file"].as_str().unwrap();
    let manifest_raw = std::fs::read_to_string(manifest_path).unwrap();
    let manifest_json: Value = serde_json::from_str(&manifest_raw).unwrap();
    assert_eq!(manifest_json["format-version"], 2);
    assert_eq!(
        manifest_json["snapshots"][0]["summary"]["added-records"],
        "1"
    );

    // 8. Verify AAIF /AGENTS.md and CSA AgBOM endpoints
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/agents"))
            .json(&json!({
                "agent_id": "triage-1",
                "name": "Triage Agent",
                "capabilities": [{ "name": "support.triage", "version": "1.0.0" }]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    let agents_md = client
        .get(format!("{base}/AGENTS.md"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(agents_md.contains("# AGENTS.md"));
    assert!(agents_md.contains("/agbom.json"));

    let fleet_agbom: Value = client
        .get(format!("{base}/agbom.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fleet_agbom["agbom_version"], "1.0.0");
    assert_eq!(fleet_agbom["agents"].as_array().unwrap().len(), 1);
    assert!(
        fleet_agbom["knowledge_store"]["total_nodes"]
            .as_u64()
            .unwrap()
            >= 1
    );

    let agent_agbom: Value = client
        .get(format!("{base}/admin/v1/agents/triage-1/agbom"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(agent_agbom["agent"]["agent_id"], "triage-1");

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
