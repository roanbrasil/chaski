#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chaski_auth::{CommerceAgreement, CommerceMandate, EvidenceBundle};
use chaski_core::now_ns;
use chaski_server::{ServerConfig, spawn_server};
use ed25519_compact::{KeyPair, Seed};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

fn kp(seed: u8) -> KeyPair {
    KeyPair::from_seed(Seed::new([seed; 32]))
}

#[tokio::test]
async fn commerce_mandate_agreement_and_evidence_bundle_http_e2e() {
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

    // Bootstrap admin & agent keys and enable enforce mode
    let ak: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "admin:ops",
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
    let admin_tok = ak["token"].as_str().unwrap().to_owned();

    let bk: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .header("Authorization", format!("Bearer {admin_tok}"))
        .json(&json!({
            "subject": "agent:buyer-acme",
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
    let buyer_tok = bk["token"].as_str().unwrap().to_owned();

    assert_eq!(
        client
            .post(format!("{base}/admin/v1/auth/enforce"))
            .header("Authorization", format!("Bearer {admin_tok}"))
            .json(&json!({ "enforce": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let treasury = kp(11);
    let buyer = kp(12);
    let seller = kp(13);
    let buyer_pk = B64.encode(buyer.pk.as_ref());
    let seller_pk = B64.encode(seller.pk.as_ref());

    let mut mandate = CommerceMandate {
        mandate_id: "mnd-http-1".to_owned(),
        issuer: "org:acme-treasury".to_owned(),
        delegate_agent: "agent:buyer-acme".to_owned(),
        currency: "USD".to_owned(),
        max_amount_minor: 50_000,
        allowed_vendors: vec!["agent:seller-cloud-b".to_owned()],
        allowed_skus: vec!["gpu-h100-hours".to_owned()],
        expires_at_ns: now_ns() + 3_600_000_000_000,
        issuer_public_key_b64: String::new(),
        signature_b64: String::new(),
    };
    mandate.sign(&treasury);

    let mut agreement = CommerceAgreement {
        agreement_id: String::new(),
        rfq_id: "rfq-http-1".to_owned(),
        mandate_id: "mnd-http-1".to_owned(),
        buyer_agent: "agent:buyer-acme".to_owned(),
        seller_agent: "agent:seller-cloud-b".to_owned(),
        item_sku: "gpu-h100-hours".to_owned(),
        quantity: 100,
        currency: "USD".to_owned(),
        total_amount_minor: 21_500,
        sla_hours: 12,
        hitl_approval_id: None,
        buyer_signature_b64: String::new(),
        seller_signature_b64: String::new(),
    };
    agreement.cosign(&buyer, &seller);

    // 1. Unauthenticated request blocked under enforce -> 401
    assert_eq!(
        client
            .post(format!("{base}/v1/commerce/mandates/verify"))
            .json(&json!({ "mandate": mandate }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // 2. Authenticated mandate verification -> 200
    let mv: Value = client
        .post(format!("{base}/v1/commerce/mandates/verify"))
        .header("Authorization", format!("Bearer {buyer_tok}"))
        .json(&json!({ "mandate": mandate }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mv["verified"], true);

    // 3. Authenticated agreement verification -> 200
    let av: Value = client
        .post(format!("{base}/v1/commerce/agreements/verify"))
        .header("Authorization", format!("Bearer {buyer_tok}"))
        .json(&json!({
            "mandate": mandate,
            "agreement": agreement,
            "buyer_public_key_b64": buyer_pk,
            "seller_public_key_b64": seller_pk,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(av["verified"], true);

    // 4. Over-cap agreement -> 403 Forbidden
    let mut over_cap = agreement.clone();
    over_cap.total_amount_minor = 75_000;
    over_cap.cosign(&buyer, &seller);
    assert_eq!(
        client
            .post(format!("{base}/v1/commerce/agreements/verify"))
            .header("Authorization", format!("Bearer {buyer_tok}"))
            .json(&json!({
                "mandate": mandate,
                "agreement": over_cap,
                "buyer_public_key_b64": buyer_pk,
                "seller_public_key_b64": seller_pk,
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // 5. Build self-verifying EvidenceBundle anchored to real `_sys.audit.security` head hash -> 201
    let build_resp = client
        .post(format!("{base}/v1/commerce/evidence/build"))
        .header("Authorization", format!("Bearer {buyer_tok}"))
        .json(&json!({
            "mandate": mandate,
            "agreement": agreement,
            "buyer_public_key_b64": buyer_pk,
            "seller_public_key_b64": seller_pk,
            "rail_receipt": { "rail": "x402-usdc", "tx_hash": "0xdeadbeef1234" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(build_resp.status(), StatusCode::CREATED);
    let mut bundle: EvidenceBundle = build_resp.json().await.unwrap();
    assert_eq!(bundle.bundle_sha256.len(), 64);
    assert_eq!(bundle.audit_head_hash.len(), 64);

    // 6. Verify EvidenceBundle -> 200, then tamper rail_receipt -> 401
    let ev_ok: Value = client
        .post(format!("{base}/v1/commerce/evidence/verify"))
        .header("Authorization", format!("Bearer {buyer_tok}"))
        .json(&json!({
            "bundle": bundle,
            "buyer_public_key_b64": buyer_pk,
            "seller_public_key_b64": seller_pk,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ev_ok["verified"], true);

    bundle.rail_receipt = json!({ "rail": "x402-usdc", "tx_hash": "0xforged" });
    assert_eq!(
        client
            .post(format!("{base}/v1/commerce/evidence/verify"))
            .header("Authorization", format!("Bearer {buyer_tok}"))
            .json(&json!({
                "bundle": bundle,
                "buyer_public_key_b64": buyer_pk,
                "seller_public_key_b64": seller_pk,
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
