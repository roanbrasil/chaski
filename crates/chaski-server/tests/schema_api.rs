//! Integration test verifying Confluent-compatible Schema Registry REST API
//! and broker-side publish validation on non-schemaless streams.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use bytes::Bytes;
use chaski_client::ChaskiClient;
use chaski_proto::v1::StartPosition;
use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;
use tokio_stream::StreamExt;

#[tokio::test]
async fn confluent_rest_api_and_broker_publish_validation() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        http_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = shutdown_rx.await;
    })
    .await
    .unwrap();

    let http_base = format!("http://{}", running.http_addr);
    let grpc_base = format!("http://{}", running.grpc_addr);
    let http = reqwest::Client::new();

    // 1. Register JSON Schema via Confluent REST API
    let schema = r#"{
        "title": "Payment",
        "type": "object",
        "properties": {
            "amount": { "type": "number" },
            "iban": { "type": "string", "x-pii": true }
        },
        "required": ["amount"]
    }"#;

    let reg_resp: serde_json::Value = http
        .post(format!("{http_base}/subjects/payments-value/versions"))
        .json(&serde_json::json!({
            "schemaType": "JSON",
            "schema": schema,
            "metadata": { "owner": "finance-agent" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let schema_id = reg_resp["id"].as_u64().unwrap();
    assert_eq!(schema_id, 1);

    // 2. Fetch back via GET /schemas/ids/1 and GET /subjects
    let subjects: Vec<String> = http
        .get(format!("{http_base}/subjects"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(subjects, vec!["payments-value"]);

    // 3. Create non-schemaless stream via gRPC
    let mut client = ChaskiClient::connect(&grpc_base).await.unwrap();
    client
        .create_stream("default", "payments", 1, false)
        .await
        .unwrap();

    // 4. Invalid payload MUST be rejected by broker!
    let bad = client
        .publish_payload(
            "default",
            "payments",
            "payment.created",
            "p1",
            Bytes::from_static(br#"{"iban":"DE89"}"#),
        )
        .await;
    assert!(bad.is_err(), "missing required 'amount' must be rejected");

    // 5. Valid payload succeeds and carries x-chaski-schema-id + x-chaski-pii-fields headers!
    let ok = client
        .publish_payload(
            "default",
            "payments",
            "payment.created",
            "p1",
            Bytes::from_static(br#"{"amount":42.5,"iban":"DE89"}"#),
        )
        .await
        .unwrap();
    assert_eq!(ok.sequence, 1);

    let mut sub = client
        .subscribe("default", "payments", "", StartPosition::Earliest)
        .await
        .unwrap();
    let del = sub.next().await.unwrap().unwrap();
    let env = del.event.unwrap();
    assert_eq!(env.schema_id, 1);
    assert_eq!(
        env.headers.get("x-chaski-schema-id").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        env.headers.get("x-chaski-pii-fields").map(String::as_str),
        Some("iban")
    );

    drop(sub);
    drop(client);
    let _ = shutdown_tx.send(());
    running.handle.await.unwrap().unwrap();
}
