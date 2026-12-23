#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::time::Duration;

use bytes::Bytes;
use chaski_log::StreamConfig;
use chaski_proto::v1::broker_service_client::BrokerServiceClient;
use chaski_proto::v1::{CloudEventEnvelope, PublishRequest, SubscribeRequest};
use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;
use tonic::metadata::MetadataValue;

#[tokio::test]
async fn ghsa_ghjw_49jf_g3wc_enforce_admin_read_and_mtls_spoof() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();

    let mut sc = StreamConfig::new("default", "orders");
    sc.schemaless = true;
    running.broker.create_stream(sc).unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // Bootstrap admin and agent keys before enabling enforce
    let admin_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "admin:root",
            "kind": "admin",
            "namespaces": ["*"],
            "roles": ["admin"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let admin_token = admin_key["token"].as_str().unwrap().to_owned();

    let agent_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:worker-1",
            "kind": "agent",
            "namespaces": ["default"],
            "roles": ["agent"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let agent_token = agent_key["token"].as_str().unwrap().to_owned();

    // Enable enforce
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/enforce"))
            .header("Authorization", format!("Bearer {admin_token}"))
            .json(&json!({ "enforce": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1. Unauthenticated /admin/v1/auth/keys -> 401
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/keys"))
            .json(&json!({
                "subject": "admin:rogue",
                "kind": "admin",
                "namespaces": ["*"],
                "roles": ["admin"]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // 2. Non-admin agent trying to disable enforce -> 403
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/enforce"))
            .header("Authorization", format!("Bearer {agent_token}"))
            .json(&json!({ "enforce": false }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // 3. Unauthenticated GET /events -> 401
    assert_eq!(
        client
            .get(format!(
                "{base}/v1/namespaces/default/streams/orders/events"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // 4. Spoofed X-Client-Cert-Subject header -> 401 on publish & admin
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/orders/events"
            ))
            .header("X-Client-Cert-Subject", "CN=admin:forged")
            .json(&json!({
                "event_type": "order.created",
                "payload": { "forged": true }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/enforce"))
            .header("X-Client-Cert-Subject", "CN=admin:forged")
            .json(&json!({ "enforce": false }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let _ = tx.send(());
    running
        .stopped(std::time::Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn ghsa_f3f6_x7cm_78vq_policy_and_audit_chain_survive_restart() {
    let dir = tempdir().unwrap();
    let client = reqwest::Client::new();

    // --- Boot 1 ---
    let (admin_token, agent_token) = {
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = oneshot::channel::<()>();
        let running = spawn_server(cfg, async move {
            let _ = rx.await;
        })
        .await
        .unwrap();

        let mut sc = StreamConfig::new("default", "orders");
        sc.schemaless = true;
        running.broker.create_stream(sc).unwrap();

        let base = format!("http://{}", running.http_addr);

        let admin_key: Value = client
            .post(format!("{base}/admin/v1/auth/keys"))
            .json(&json!({
                "subject": "admin:root",
                "kind": "admin",
                "namespaces": ["*"],
                "roles": ["admin"]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let admin_token = admin_key["token"].as_str().unwrap().to_owned();

        let agent_key: Value = client
            .post(format!("{base}/admin/v1/auth/keys"))
            .json(&json!({
                "subject": "agent:bot-1",
                "kind": "agent",
                "namespaces": ["default"],
                "roles": ["agent"]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_token = agent_key["token"].as_str().unwrap().to_owned();

        // Add custom RBAC deny rule
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/auth/policies"))
                .json(&json!({
                    "actor": "admin:root",
                    "reason": "Block deletes",
                    "rule": {
                        "id": "deny-order-delete",
                        "effect": "deny",
                        "subjects": ["agent:*"],
                        "actions": ["publish"],
                        "namespaces": ["default"],
                        "streams": ["orders"],
                        "event_types": ["order.deleted"]
                    }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Enable enforce
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/auth/enforce"))
                .header("Authorization", format!("Bearer {admin_token}"))
                .json(&json!({ "enforce": true }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Publish one allowed event in Boot 1 (creates audit entries)
        assert_eq!(
            client
                .post(format!(
                    "{base}/v1/namespaces/default/streams/orders/events"
                ))
                .header("Authorization", format!("Bearer {agent_token}"))
                .json(&json!({
                    "event_type": "order.created",
                    "payload": { "boot": 1 }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );

        let _ = tx.send(());
        running
            .stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
        (admin_token, agent_token)
    };

    // --- Boot 2 (same data_dir) ---
    {
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = oneshot::channel::<()>();
        let running = spawn_server(cfg, async move {
            let _ = rx.await;
        })
        .await
        .unwrap();

        let base = format!("http://{}", running.http_addr);

        // Enforce mode must still be active -> unauthenticated publish rejected
        assert_eq!(
            client
                .post(format!(
                    "{base}/v1/namespaces/default/streams/orders/events"
                ))
                .json(&json!({
                    "event_type": "order.created",
                    "payload": { "boot": 2 }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        // Persisted agent key still works for allowed event
        assert_eq!(
            client
                .post(format!(
                    "{base}/v1/namespaces/default/streams/orders/events"
                ))
                .header("Authorization", format!("Bearer {agent_token}"))
                .json(&json!({
                    "event_type": "order.created",
                    "payload": { "boot": 2 }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );

        // Persisted RBAC deny rule still blocks order.deleted
        assert_eq!(
            client
                .post(format!(
                    "{base}/v1/namespaces/default/streams/orders/events"
                ))
                .header("Authorization", format!("Bearer {agent_token}"))
                .json(&json!({
                    "event_type": "order.deleted",
                    "payload": { "boot": 2 }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );

        // Audit chain must be valid (no false "tampered" after restart!)
        let verify: Value = client
            .get(format!("{base}/admin/v1/auth/audit/verify"))
            .header("Authorization", format!("Bearer {admin_token}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(verify["valid"], true, "audit verify response: {verify}");
        assert!(verify["entries_checked"].as_u64().unwrap() >= 3);

        let _ = tx.send(());
        running
            .stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn ghsa_x6xw_95pq_r77w_grpc_security_parity() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();

    // Schemaless stream for guardrail testing
    let mut sc_orders = StreamConfig::new("default", "orders");
    sc_orders.schemaless = true;
    running.broker.create_stream(sc_orders).unwrap();

    // Schema-backed stream with PII field `ssn`
    let mut sc_patients = StreamConfig::new("default", "patients");
    sc_patients.schemaless = true;
    running.broker.create_stream(sc_patients).unwrap();

    let base = format!("http://{}", running.http_addr);
    let http = reqwest::Client::new();

    // Register PII schema for `patients`
    let schema_str = json!({
        "type": "object",
        "properties": {
            "subject_id": { "type": "string" },
            "ssn": { "type": "string", "pii": true }
        }
    })
    .to_string();
    assert_eq!(
        http.post(format!("{base}/subjects/patients-value/versions"))
            .json(&json!({ "schemaType": "JSON", "schema": schema_str }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Configure strict Data-Plane Guardrails (block leaked secrets)
    assert_eq!(
        http.put(format!("{base}/admin/v1/auth/guardrails"))
            .json(&json!({
                "secret_mode": "block",
                "prompt_injection_mode": "block",
                "exempt_streams": []
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Bootstrap admin & agent keys and turn on enforce
    let admin_key: Value = http
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "admin:root",
            "kind": "admin",
            "namespaces": ["*"],
            "roles": ["admin"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let admin_token = admin_key["token"].as_str().unwrap().to_owned();

    let agent_key: Value = http
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:grpc-worker",
            "kind": "agent",
            "namespaces": ["default"],
            "roles": ["agent"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let agent_token = agent_key["token"].as_str().unwrap().to_owned();

    assert_eq!(
        http.post(format!("{base}/admin/v1/auth/enforce"))
            .header("Authorization", format!("Bearer {admin_token}"))
            .json(&json!({ "enforce": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let mut grpc = BrokerServiceClient::connect(format!("http://{}", running.grpc_addr))
        .await
        .unwrap();

    // 1. Unauthenticated gRPC Publish -> UNAUTHENTICATED
    let unauth_err = grpc
        .publish(PublishRequest {
            namespace: "default".into(),
            stream: "orders".into(),
            event: Some(CloudEventEnvelope {
                event_type: "order.created".into(),
                payload: Bytes::from_static(br#"{"id":"1"}"#),
                ..Default::default()
            }),
        })
        .await
        .unwrap_err();
    assert_eq!(unauth_err.code(), tonic::Code::Unauthenticated);

    // 2. Unauthenticated gRPC Subscribe -> UNAUTHENTICATED
    let sub_err = grpc
        .subscribe(SubscribeRequest {
            namespace: "default".into(),
            stream: "orders".into(),
            start_sequence: 1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(sub_err.code(), tonic::Code::Unauthenticated);

    // 3. Authenticated gRPC Publish with leaked OpenAI secret -> FAILED_PRECONDITION (blocked!)
    let mut secret_req = tonic::Request::new(PublishRequest {
        namespace: "default".into(),
        stream: "orders".into(),
        event: Some(CloudEventEnvelope {
            event_type: "order.created".into(),
            payload: Bytes::from_static(
                br#"{"note":"leaked key sk-proj-1234567890abcdef1234567890abcdef"}"#,
            ),
            ..Default::default()
        }),
    });
    secret_req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {agent_token}")).unwrap(),
    );
    let guardrail_err = grpc.publish(secret_req).await.unwrap_err();
    assert_eq!(guardrail_err.code(), tonic::Code::InvalidArgument);

    // 4. Authenticated gRPC Publish with PII field `ssn` -> stored encrypted, NOT plaintext!
    let mut pii_req = tonic::Request::new(PublishRequest {
        namespace: "default".into(),
        stream: "patients".into(),
        event: Some(CloudEventEnvelope {
            event_type: "patient.registered".into(),
            partition_key: "patient-42".into(),
            payload: Bytes::from_static(br#"{"subject_id":"patient-42","ssn":"123-45-6789"}"#),
            ..Default::default()
        }),
    });
    pii_req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {agent_token}")).unwrap(),
    );
    grpc.publish(pii_req).await.unwrap();

    let stored = running
        .broker
        .read_events("default", "patients", 1, 10)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    let raw_payload =
        String::from_utf8(stored[0].event.as_ref().unwrap().payload.to_vec()).unwrap();
    assert!(
        !raw_payload.contains("123-45-6789"),
        "PII was stored in plaintext over gRPC: {raw_payload}"
    );
    assert!(
        raw_payload.contains("chaski:enc:v1|"),
        "expected encrypted PII envelope, got: {raw_payload}"
    );

    let _ = tx.send(());
    running
        .stopped(std::time::Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn ghsa_6966_wvfp_63vr_mcp_sandbox_enforced_without_agent_header() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // Register wildcard sandbox policy denying `chaski.create_stream`
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/sandbox/policies"))
            .json(&json!({
                "id": "global-deny-create",
                "agent_pattern": "*",
                "allowed_tools": ["chaski.*"],
                "denied_tools": ["chaski.create_stream"]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // Call `tools/call` WITHOUT `X-Chaski-Agent-Id` -> must STILL be denied (403)!
    let resp = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "chaski.create_stream",
                "arguments": { "name": "bypass-stream" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let _ = tx.send(());
    running
        .stopped(std::time::Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn ghsa_xc7m_2c3m_68m6_ssrf_blocks_names_and_addresses_that_reach_private_networks() {
    for url in [
        "http://localhost:8080/mcp",
        "http://[::ffff:127.0.0.1]:8080/mcp",
        "http://192.0.2.1:8080/mcp",
        "http://0x7f.1:8080/mcp",
        "http://2130706433:8080/mcp",
        "http://169.254.169.254/latest/meta-data",
        "file:///etc/passwd",
    ] {
        assert!(
            chaski_auth::check_outbound_url(url, false).is_err(),
            "{url} must be refused"
        );
    }

    // A public-looking name is resolved when dialing, so DNS cannot point it at this machine.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://localhost:{}/",
        listener.local_addr().unwrap().port()
    );
    let accepted = tokio::spawn(async move { listener.accept().await.is_ok() });
    let client = chaski_auth::outbound_client(Duration::from_secs(2), false).unwrap();
    assert!(client.get(&url).send().await.is_err());
    assert!(!accepted.is_finished(), "the private address was dialed");
    accepted.abort();
}
