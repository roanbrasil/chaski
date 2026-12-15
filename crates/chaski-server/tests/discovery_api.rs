//! E2E tests for Native `AsyncAPI` 3.0 (`#152`) and LLMAPI / `llms.txt` (`#153`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use axum::http::StatusCode;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn asyncapi_30_import_export_and_llmapi_discovery_e2e() {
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

    // 1. Import an AsyncAPI 3.0 spec with 2 channels + inline JSON Schema
    let asyncapi_doc = json!({
        "asyncapi": "3.0.0",
        "info": { "title": "Commerce Agents", "version": "1.0.0" },
        "channels": {
            "orders/created": {
                "x-chaski-partitions": 2,
                "messages": {
                    "OrderCreated": {
                        "payload": {
                            "type": "object",
                            "required": ["order_id", "amount"],
                            "properties": {
                                "order_id": { "type": "string" },
                                "amount": { "type": "number" }
                            }
                        }
                    }
                }
            },
            "support.tickets": {
                "messages": {}
            }
        }
    });

    let import_resp = client
        .post(format!("{base}/v1/asyncapi/import"))
        .json(&asyncapi_doc)
        .send()
        .await
        .unwrap();
    assert_eq!(import_resp.status(), StatusCode::OK);
    let report: Value = import_resp.json().await.unwrap();
    assert_eq!(report["asyncapi_version"], "3.0.0");
    let created = report["streams_created"].as_array().unwrap();
    assert_eq!(created.len(), 2);
    assert!(
        report["schemas_registered"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "orders.created-value")
    );

    // Second import is idempotent
    let import_again: Value = client
        .post(format!("{base}/v1/asyncapi/import"))
        .json(&asyncapi_doc)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(import_again["streams_created"].as_array().unwrap().len(), 0);
    assert_eq!(
        import_again["streams_existing"].as_array().unwrap().len(),
        2
    );

    // 2. Export live AsyncAPI 3.0.0 spec
    let exported: Value = client
        .get(format!("{base}/asyncapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exported["asyncapi"], "3.0.0");
    assert!(exported["channels"]["orders.created"].is_object());
    assert!(exported["channels"]["support.tickets"].is_object());
    assert_eq!(
        exported["operations"]["publish_orders_created"]["action"],
        "send"
    );
    assert_eq!(
        exported["operations"]["subscribe_orders_created"]["action"],
        "receive"
    );
    assert!(exported["components"]["schemas"]["orders.created-value"].is_object());

    // 3. Register an agent and verify unified LLMAPI 1.0 manifest
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/agents"))
            .json(&json!({
                "agent_id": "billing-agent",
                "name": "Billing Agent",
                "capabilities": [{ "name": "billing.refund", "version": "1.0.0" }]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    let llmapi: Value = client
        .get(format!("{base}/llmapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(llmapi["llmapi"], "1.0.0");
    assert!(
        llmapi["specs"]["asyncapi"]
            .as_str()
            .unwrap()
            .ends_with("/asyncapi.json")
    );
    assert!(
        llmapi["specs"]["llms_txt"]
            .as_str()
            .unwrap()
            .ends_with("/llms.txt")
    );
    assert!(llmapi["tools"].as_array().unwrap().len() >= 15);
    assert_eq!(llmapi["agents"].as_array().unwrap().len(), 1);
    assert!(llmapi["channels"].as_array().unwrap().len() >= 2);
    assert_eq!(llmapi["security"]["egress_firewall"]["enabled"], true);

    // 4. Verify /llms.txt and /llms-full.txt Markdown discovery
    let llms_txt_resp = client.get(format!("{base}/llms.txt")).send().await.unwrap();
    assert_eq!(llms_txt_resp.status(), StatusCode::OK);
    let llms_txt = llms_txt_resp.text().await.unwrap();
    assert!(llms_txt.contains("# Chaski"));
    assert!(llms_txt.contains("/asyncapi.json"));
    assert!(llms_txt.contains("/llmapi.json"));
    assert!(llms_txt.contains("orders.created"));
    assert!(llms_txt.contains("billing-agent"));

    let llms_full_resp = client
        .get(format!("{base}/llms-full.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(llms_full_resp.status(), StatusCode::OK);
    let llms_full = llms_full_resp.text().await.unwrap();
    assert!(llms_full.contains("## MCP Tools Catalog"));
    assert!(llms_full.contains("orders.created-value"));

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
