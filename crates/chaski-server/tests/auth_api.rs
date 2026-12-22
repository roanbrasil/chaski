#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn zero_trust_auth_per_event_acl_live_policy_and_audit_verify_e2e() {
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

    // Create streams in `default` and `prod`
    for (ns, name) in [
        ("default", "orders"),
        ("default", "approvals"),
        ("prod", "orders"),
    ] {
        let mut sc = StreamConfig::new(ns, name);
        sc.schemaless = true;
        running.broker.create_stream(sc).unwrap();
    }

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // 0. Bootstrap an admin key before enabling strict Zero-Trust enforcement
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

    // 1. Enable strict Zero-Trust enforcement mode
    let enf: Value = client
        .post(format!("{base}/admin/v1/auth/enforce"))
        .header("Authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "enforce": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(enf["enforce_mode"], true);

    // 1b. Unauthenticated admin mutations must now be rejected with 401
    let unauth_admin = client
        .post(format!("{base}/admin/v1/auth/enforce"))
        .json(&json!({ "enforce": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_admin.status(), 401);

    // 2. Unauthenticated publish -> 401 Unauthorized
    let unauth = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders/events"
        ))
        .json(&json!({
            "event_type": "order.created",
            "payload": { "id": "o-1" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // 3. Issue API keys for `agent:bot-1` and `human:alice` (approver)
    let bot_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .header("Authorization", format!("Bearer {admin_token}"))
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
    let bot_token = bot_key["token"].as_str().unwrap().to_owned();
    let bot_key_id = bot_key["record"]["key_id"].as_str().unwrap().to_owned();

    let alice_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .header("Authorization", format!("Bearer {admin_token}"))
        .json(&json!({
            "subject": "human:alice",
            "kind": "human",
            "namespaces": ["default"],
            "roles": ["approver"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let alice_token = alice_key["token"].as_str().unwrap().to_owned();

    // 4. `agent:bot-1` publishes `order.created` -> 202 Accepted + verified sender stamped!
    let ok_pub = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders/events"
        ))
        .header("Authorization", format!("Bearer {bot_token}"))
        .json(&json!({
            "event_type": "order.created",
            "payload": { "id": "o-100" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_pub.status(), 202);

    let stored = running
        .broker
        .read_events("default", "orders", 1, 10)
        .await
        .unwrap();
    assert_eq!(stored[0].event.as_ref().unwrap().sender, "agent:bot-1");

    // 5. `agent:bot-1` tries to forge `approval.decided` -> 403 Forbidden!
    let forged = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/approvals/events"
        ))
        .header("Authorization", format!("Bearer {bot_token}"))
        .json(&json!({
            "event_type": "approval.decided",
            "payload": { "approved": true }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), 403);

    // 6. `agent:bot-1` tries to publish into `prod` namespace -> 403 Forbidden!
    let cross_ns = client
        .post(format!("{base}/v1/namespaces/prod/streams/orders/events"))
        .header("Authorization", format!("Bearer {bot_token}"))
        .json(&json!({
            "event_type": "order.created",
            "payload": { "id": "o-prod" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cross_ns.status(), 403);

    // 7. `human:alice` CAN publish `approval.decided` -> 202 Accepted!
    let human_ok = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/approvals/events"
        ))
        .header("Authorization", format!("Bearer {alice_token}"))
        .json(&json!({
            "event_type": "approval.decided",
            "payload": { "approved": true, "approver": "alice" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(human_ok.status(), 202);

    // 8. Live Policy-as-Events: block `order.deleted` at runtime without restart!
    let pol = client
        .post(format!("{base}/admin/v1/auth/policies"))
        .header("Authorization", format!("Bearer {admin_token}"))
        .json(&json!({
            "actor": "human:alice",
            "reason": "Freeze order deletions",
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
        .unwrap();
    assert_eq!(pol.status(), 200);

    let blocked_del = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders/events"
        ))
        .header("Authorization", format!("Bearer {bot_token}"))
        .json(&json!({
            "event_type": "order.deleted",
            "payload": { "id": "o-100" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_del.status(), 403);

    // 9. Verify tamper-evident hash chain via `/admin/v1/auth/audit/verify`
    let verify: Value = client
        .get(format!("{base}/admin/v1/auth/audit/verify"))
        .header("Authorization", format!("Bearer {admin_token}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(verify["valid"], true);
    assert!(verify["entries_checked"].as_u64().unwrap() >= 5);

    // 10. Revoke `agent:bot-1` key -> subsequent publish returns 401 Unauthorized
    let rev = client
        .delete(format!("{base}/admin/v1/auth/keys/{bot_key_id}"))
        .header("Authorization", format!("Bearer {admin_token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(rev.status(), 204);

    let after_revoke = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/orders/events"
        ))
        .header("Authorization", format!("Bearer {bot_token}"))
        .json(&json!({
            "event_type": "order.created",
            "payload": { "id": "o-101" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(after_revoke.status(), 401);

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
