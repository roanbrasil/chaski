#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chaski_auth::{
    DELEGATION_CHAIN_HEADER, EFFECTIVE_SCOPES_HEADER, SIGNATURE_HEADER, SIGNER_HEADER,
    VERIFIED_PROVENANCE_HEADER, sign_delegation_link, sign_event_envelope,
};
use chaski_server::{ServerConfig, spawn_server};
use ed25519_compact::{KeyPair, SecretKey, Seed};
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

fn make_key(seed: u8) -> (SecretKey, String) {
    let kp = KeyPair::from_seed(Seed::new([seed; 32]));
    let pk = B64.encode(kp.pk.as_ref());
    (kp.sk, pk)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn ed25519_event_provenance_and_delegation_chain_e2e() {
    let (base, _dir, shutdown) = start_test_server().await;
    let client = reqwest::Client::new();

    // Create stream
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&json!({ "namespace": "default", "name": "orders", "partitions": 1, "schemaless": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // Register Ed25519 keys for root principal, planner agent, and worker agent
    let (sk_root, pk_root) = make_key(11);
    let (sk_planner, pk_planner) = make_key(22);
    let (sk_worker, pk_worker) = make_key(33);

    for (id, pk) in [
        ("principal:alice", pk_root),
        ("agent:planner", pk_planner),
        ("agent:worker", pk_worker),
    ] {
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/auth/provenance/keys"))
                .json(&json!({ "agent_id": id, "public_key_b64": pk }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
    }

    // Require signed events
    assert_eq!(
        client
            .put(format!("{base}/admin/v1/auth/provenance/policy"))
            .json(&json!({ "require_signed": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Unsigned event must be rejected with 403
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/orders/events"
            ))
            .json(&json!({
                "event_type": "orders.read",
                "partition_key": "ord-1",
                "payload": { "order_id": "ord-1" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Build valid attenuated delegation chain:
    // principal:alice (orders.*) -> agent:planner (orders.read, orders.create) -> agent:worker (orders.read)
    let link1 = sign_delegation_link(
        &sk_root,
        "principal:alice",
        "agent:planner",
        vec!["orders.*".to_owned()],
        0,
    );
    let link2 = sign_delegation_link(
        &sk_planner,
        "agent:planner",
        "agent:worker",
        vec!["orders.read".to_owned()],
        0,
    );
    let chain_json = serde_json::to_string(&vec![link1.clone(), link2]).unwrap();

    // Sign event as agent:worker
    let payload_val = json!({ "order_id": "ord-1" });
    let payload_bytes = serde_json::to_vec(&payload_val).unwrap();
    let sig = sign_event_envelope(
        &sk_worker,
        "default",
        "orders",
        "orders.read",
        "ord-1",
        &payload_bytes,
    );

    // Valid signed + delegated event succeeds with 202
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/orders/events"
            ))
            .json(&json!({
                "event_type": "orders.read",
                "partition_key": "ord-1",
                "headers": {
                    SIGNER_HEADER: "agent:worker",
                    SIGNATURE_HEADER: sig,
                    DELEGATION_CHAIN_HEADER: chain_json
                },
                "payload": payload_val
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // Verify stored event has broker-stamped provenance headers
    let events: Value = client
        .get(format!(
            "{base}/v1/namespaces/default/streams/orders/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        events["events"][0]["headers"][VERIFIED_PROVENANCE_HEADER],
        "true"
    );
    assert_eq!(
        events["events"][0]["headers"][EFFECTIVE_SCOPES_HEADER],
        "orders.read"
    );

    // Tampered payload with same signature -> 403
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/orders/events"
            ))
            .json(&json!({
                "event_type": "orders.read",
                "partition_key": "ord-1",
                "headers": {
                    SIGNER_HEADER: "agent:worker",
                    SIGNATURE_HEADER: sig
                },
                "payload": { "order_id": "ord-999-tampered" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Confused deputy attempt: planner tries to escalate to `admin.delete` -> 403
    let bad_link2 = sign_delegation_link(
        &sk_planner,
        "agent:planner",
        "agent:worker",
        vec!["admin.delete".to_owned()],
        0,
    );
    let verify_bad = client
        .post(format!("{base}/admin/v1/auth/provenance/verify-delegation"))
        .json(&json!({
            "chain": [link1, bad_link2],
            "expected_leaf": "agent:worker",
            "required_scope": "admin.delete"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(verify_bad.status(), StatusCode::FORBIDDEN);

    // Revoke agent:worker key -> valid signature now rejected with 403
    assert_eq!(
        client
            .delete(format!("{base}/admin/v1/auth/provenance/keys/agent:worker"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/orders/events"
            ))
            .json(&json!({
                "event_type": "orders.read",
                "partition_key": "ord-1",
                "headers": {
                    SIGNER_HEADER: "agent:worker",
                    SIGNATURE_HEADER: sig
                },
                "payload": payload_val
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    let _ = shutdown.send(());
}
