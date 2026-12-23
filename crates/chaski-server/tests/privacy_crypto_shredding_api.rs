#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use chaski_auth::{PII_ENCRYPTED_HEADER, SHREDDED_PLACEHOLDER, STRING_ENVELOPE_PREFIX};
use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;

async fn start_test_server() -> (String, tempfile::TempDir, tokio::sync::oneshot::Sender<()>) {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        grpc_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        http_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        data_dir: dir.path().to_path_buf(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    (format!("http://{}", running.http_addr), dir, tx)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn schema_pii_envelope_encryption_and_crypto_shredding_e2e() {
    let (base, _dir, shutdown) = start_test_server().await;
    let client = reqwest::Client::new();

    // 1. Register JSON Schema with `pii: true` fields (`email` and `customer.cpf`)
    let schema_str = json!({
        "type": "object",
        "required": ["order_id", "email"],
        "properties": {
            "order_id": { "type": "string" },
            "email": { "type": "string", "pii": true },
            "customer": {
                "type": "object",
                "properties": {
                    "cpf": { "type": "string", "x-pii": true }
                }
            }
        }
    })
    .to_string();

    assert_eq!(
        client
            .post(format!("{base}/subjects/customers-value/versions"))
            .json(&json!({ "schemaType": "JSON", "schema": schema_str }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 2. Create stream (schema validation enabled!)
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&json!({ "namespace": "default", "name": "customers", "partitions": 1, "schemaless": false }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 3. Publish event for subject `cust-42` (partition_key) -> PII auto-encrypted with AES-256-GCM
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/customers/events"
            ))
            .json(&json!({
                "event_type": "customer.registered",
                "partition_key": "cust-42",
                "payload": {
                    "order_id": "ord-100",
                    "email": "alice@example.com",
                    "customer": { "cpf": "123.456.789-00" }
                }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // 4. Raw log read MUST contain ciphertext (never plaintext PII!)
    let raw: Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/customers/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ev0 = &raw["events"][0];
    assert_eq!(ev0["headers"][PII_ENCRYPTED_HEADER], "true");
    assert_eq!(ev0["payload"]["order_id"], "ord-100");
    assert!(
        ev0["payload"]["email"]
            .as_str()
            .unwrap()
            .starts_with(STRING_ENVELOPE_PREFIX)
    );
    assert!(
        ev0["payload"]["customer"]["cpf"]
            .as_str()
            .unwrap()
            .starts_with(STRING_ENVELOPE_PREFIX)
    );

    // A fork validates and encrypts like its source, also after a promotion
    let post = async |path: &str, body: Value| {
        let url = format!("{base}{path}");
        let response = client.post(url).json(&body).send().await.unwrap();
        (response.status(), response.json::<Value>().await.unwrap())
    };
    let streams = "/admin/v1/streams/default";
    let (status, body) = post(
        &format!("{streams}/customers/forks"),
        json!({ "name": "trial" }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let events = "/v1/namespaces/default/streams/trial/events";
    let invalid = json!({ "event_type": "customer.registered", "payload": { "email": 1 } });
    assert_eq!(
        post(events, invalid).await.0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let customer = json!({ "event_type": "customer.registered", "partition_key": "cust-43",
                           "payload": { "order_id": "ord-101", "email": "bob@example.com" } });
    let (status, body) = post(events, customer).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = post(&format!("{streams}/trial/promote"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for (stream, query, plain) in [
        ("trial", "", false),
        ("customers", "", false),
        ("customers", "?decrypt_pii=true", true),
    ] {
        let url = format!("{base}/v1/namespaces/default/streams/{stream}/events{query}");
        let read: Value = client.get(url).send().await.unwrap().json().await.unwrap();
        let email = read["events"][1]["payload"]["email"].as_str().unwrap();
        assert_eq!(
            email == "bob@example.com",
            plain,
            "{stream}{query}: {email}"
        );
        assert_eq!(email.starts_with(STRING_ENVELOPE_PREFIX), !plain);
    }

    // 5. Authorized read with `?decrypt_pii=true` transparently restores plaintext
    let dec: Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/customers/events?decrypt_pii=true"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dec["events"][0]["payload"]["email"], "alice@example.com");
    assert_eq!(
        dec["events"][0]["payload"]["customer"]["cpf"],
        "123.456.789-00"
    );

    // 6. LGPD/GDPR Crypto-Shredding: DELETE /v1/privacy/subjects/cust-42/keys
    let shred: Value = client
        .delete(format!("{base}/v1/privacy/subjects/cust-42/keys"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(shred["shredded"], true);

    // 7. Read again with `?decrypt_pii=true` -> historical PII is permanently unreadable
    let after: Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/customers/events?decrypt_pii=true"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after["events"][0]["payload"]["order_id"], "ord-100");
    assert_eq!(after["events"][0]["payload"]["email"], SHREDDED_PLACEHOLDER);
    assert_eq!(
        after["events"][0]["payload"]["customer"]["cpf"],
        SHREDDED_PLACEHOLDER
    );

    // 8. Attempting to ingest new PII for shredded subject returns 410 Gone
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/customers/events"
            ))
            .json(&json!({
                "event_type": "customer.updated",
                "partition_key": "cust-42",
                "payload": { "order_id": "ord-101", "email": "alice@example.com" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::GONE
    );

    let _ = shutdown.send(());
}
