#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chaski_auth::{SHREDDED_PLACEHOLDER, SIGNATURE_HEADER, SIGNER_HEADER, sign_event_envelope};
use chaski_server::{RunningServer, ServerConfig, spawn_server};
use ed25519_compact::{KeyPair, Seed};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;

async fn boot_server(dir: &Path) -> (String, RunningServer, tokio::sync::oneshot::Sender<()>) {
    let cfg = ServerConfig {
        grpc_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        http_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        data_dir: dir.to_path_buf(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let running = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", running.http_addr);
    (base, running, tx)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn security_state_keys_deks_shredding_and_policies_survive_full_restart() {
    let dir = tempdir().unwrap();
    let client = reqwest::Client::new();

    let kp = KeyPair::from_seed(Seed::new([42u8; 32]));
    let pk_b64 = B64.encode(kp.pk.as_ref());

    // ===================== BOOT #1 =====================
    let encrypted_active: Value;
    let encrypted_shredded: Value;
    {
        let (base, srv, shutdown) = boot_server(dir.path()).await;

        // 1. Register Ed25519 key + require_signed = true
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/auth/provenance/keys"))
                .json(&json!({ "agent_id": "agent:persist", "public_key_b64": pk_b64 }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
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

        // 2. Encrypt PII for two subjects, shred one of them
        let e1: Value = client
            .post(format!("{base}/v1/privacy/encrypt"))
            .json(&json!({
                "subject_id": "cust-active",
                "pii_fields": ["email"],
                "payload": { "email": "active@chaski.dev" }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        encrypted_active = e1["payload"].clone();

        let e2: Value = client
            .post(format!("{base}/v1/privacy/encrypt"))
            .json(&json!({
                "subject_id": "cust-shredded",
                "pii_fields": ["email"],
                "payload": { "email": "forgotten@chaski.dev" }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        encrypted_shredded = e2["payload"].clone();

        assert_eq!(
            client
                .delete(format!("{base}/v1/privacy/subjects/cust-shredded/keys"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // 3. Create Tool Sandbox Policy + update Egress & Guardrails
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/auth/sandbox/policies"))
                .json(&json!({
                    "id": "persist-sandbox",
                    "agent_pattern": "agent:persist",
                    "denied_tools": ["chaski.create_stream"]
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        assert_eq!(
            client
                .put(format!("{base}/admin/v1/auth/egress"))
                .json(&json!({
                    "enabled": true,
                    "allow_private_ips": false,
                    "require_https": true,
                    "allowed_hosts": ["hooks.chaski.dev"]
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .put(format!("{base}/admin/v1/auth/guardrails"))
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

        // Create stream for post-restart signed publish verification
        assert_eq!(
            client
                .post(format!("{base}/admin/v1/streams"))
                .json(&json!({ "namespace": "default", "name": "persist-events", "partitions": 1, "schemaless": true }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );

        // Full graceful shutdown of Server #1
        let _ = shutdown.send(());
        srv.stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
    }

    // ===================== BOOT #2 (SAME DATA DIR) =====================
    {
        let (base, srv, shutdown) = boot_server(dir.path()).await;

        // 1. Ed25519 key & require_signed survived restart
        let p_pol: Value = client
            .get(format!("{base}/admin/v1/auth/provenance/policy"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(p_pol["require_signed"], true);

        let payload_val = json!({ "ok": true });
        let payload_bytes = serde_json::to_vec(&payload_val).unwrap();
        let sig = sign_event_envelope(
            &kp.sk,
            "default",
            "persist-events",
            "boot.verified",
            "k1",
            &payload_bytes,
        );
        assert_eq!(
            client
                .post(format!(
                    "{base}/v1/namespaces/default/streams/persist-events/events"
                ))
                .json(&json!({
                    "event_type": "boot.verified",
                    "partition_key": "k1",
                    "headers": { SIGNER_HEADER: "agent:persist", SIGNATURE_HEADER: sig },
                    "payload": payload_val
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );

        // 2. Active subject PII STILL decrypts (KEK + wrapped DEK persisted!)
        let dec1: Value = client
            .post(format!("{base}/v1/privacy/decrypt"))
            .json(&json!({ "payload": encrypted_active }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dec1["payload"]["email"], "active@chaski.dev");

        // 3. Shredded subject remains permanently [CRYPTO-SHREDDED] after restart!
        let dec2: Value = client
            .post(format!("{base}/v1/privacy/decrypt"))
            .json(&json!({ "payload": encrypted_shredded }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dec2["payload"]["email"], SHREDDED_PLACEHOLDER);

        // 4. Tool Sandbox policy survived restart
        let sb_eval: Value = client
            .post(format!("{base}/admin/v1/auth/sandbox/evaluate"))
            .json(&json!({
                "agent_id": "agent:persist",
                "tool_name": "chaski.create_stream",
                "arguments": {}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sb_eval["decision"], "deny");

        // 5. Egress & Guardrails policies survived restart
        let eg: Value = client
            .get(format!("{base}/admin/v1/auth/egress"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(eg["require_https"], true);
        assert_eq!(eg["allowed_hosts"][0], "hooks.chaski.dev");

        let gr: Value = client
            .get(format!("{base}/admin/v1/auth/guardrails"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(gr["policy"]["secret_mode"], "block");

        let _ = shutdown.send(());
        srv.stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
    }
}
