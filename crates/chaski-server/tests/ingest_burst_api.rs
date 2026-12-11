#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_gateway_mcp::sign_webhook_payload;
use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn token_storm_priority_shedding_and_signed_webhook_ingest_e2e() {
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

    let mut sc = StreamConfig::new("default", "stripe.events");
    sc.schemaless = true;
    running.broker.create_stream(sc).unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // 1. Configure Token-Storm Burst Limiter: soft=10 tokens (shed LOW), hard=10000
    let burst: Value = client
        .post(format!("{base}/admin/v1/ai/burst"))
        .json(&json!({
            "window_secs": 60,
            "soft_limit_tokens": 10,
            "hard_limit_tokens": 10000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(burst["state"], "normal");

    // 2. Make one NORMAL AI chat call -> burns >10 tokens, tripping soft limit
    let r1 = client
        .post(format!("{base}/ai/v1/chat/completions"))
        .header("X-Chaski-Priority", "normal")
        .json(&json!({
            "model": "chaski-echo",
            "messages": [{ "role": "user", "content": "Burn enough tokens to trigger the soft limit" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);

    // 3. LOW priority call is shed with 429 Too Many Requests!
    let low = client
        .post(format!("{base}/ai/v1/chat/completions"))
        .header("X-Chaski-Priority", "low")
        .json(&json!({
            "model": "chaski-echo",
            "messages": [{ "role": "user", "content": "low priority background job" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(low.status(), 429);

    // 4. HIGH priority call STILL passes even during token storm!
    let high = client
        .post(format!("{base}/ai/v1/chat/completions"))
        .header("X-Chaski-Priority", "high")
        .json(&json!({
            "model": "chaski-echo",
            "messages": [{ "role": "user", "content": "urgent HITL escalation" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(high.status(), 200);

    let snap: Value = client
        .get(format!("{base}/admin/v1/ai/burst"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap["state"], "shedding_low");
    assert_eq!(snap["shed_total"], 1);

    // 5. Register signed Webhook Ingest source ("stripe")
    let secret = "whsec_stripe_e2e";
    let reg = client
        .post(format!("{base}/admin/v1/ingest/webhooks"))
        .json(&json!({
            "source": "stripe",
            "namespace": "default",
            "stream": "stripe.events",
            "event_type": "stripe.invoice.paid",
            "signing_secret": secret,
            "priority": "high"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), 201);

    // 6. Unsigned/bad signature -> 401 Unauthorized
    let body = br#"{"invoice_id":"in_123","amount":4900}"#;
    let bad = client
        .post(format!("{base}/v1/ingest/webhooks/stripe"))
        .header("X-Chaski-Signature-256", "t=1,v1=deadbeef")
        .body(body.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 401);

    // 7. Valid HMAC-SHA256 signature -> 202 Accepted & persisted in `stripe.events`!
    let sig = sign_webhook_payload(secret, 1_765_000_000, body);
    let good = client
        .post(format!("{base}/v1/ingest/webhooks/stripe"))
        .header("X-Chaski-Signature-256", sig)
        .body(body.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(good.status(), 202);

    let stored = running
        .broker
        .read_events("default", "stripe.events", 1, 10)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    let env = stored[0].event.as_ref().unwrap();
    assert_eq!(env.event_type, "stripe.invoice.paid");
    assert_eq!(
        env.headers
            .get("x-chaski-webhook-source")
            .map(String::as_str),
        Some("stripe")
    );
    assert_eq!(
        env.headers.get("x-chaski-priority").map(String::as_str),
        Some("high")
    );

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
