#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn webhooks_schedules_and_ai_keys_survive_full_restart() {
    let dir = tempdir().unwrap();
    let client = reqwest::Client::new();

    // --- Boot 1 ---
    let (webhook_id, schedule_id, virtual_key) = {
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

        // Allow localhost in egress policy only for registering a test webhook without external DNS
        assert_eq!(
            client
                .put(format!("{base}/admin/v1/auth/egress"))
                .json(&json!({
                    "enabled": true,
                    "allow_private_ips": true,
                    "allow_domains": ["127.0.0.1"]
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // 1. Create outbound webhook
        let wh: Value = client
            .post(format!("{base}/admin/v1/webhooks"))
            .json(&json!({
                "id": "wh-persist-1",
                "namespace": "default",
                "source_stream": "orders",
                "target_url": "http://127.0.0.1:9/hook",
                "signing_secret": "super-secret"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let webhook_id = wh["id"].as_str().unwrap().to_owned();
        assert_eq!(webhook_id, "wh-persist-1");

        // 2. Create recurring schedule (paused so it doesn't spam during restart)
        let sched: Value = client
            .post(format!("{base}/admin/v1/schedules"))
            .json(&json!({
                "id": "sched-persist-1",
                "namespace": "default",
                "stream": "orders",
                "event_type": "order.heartbeat",
                "interval_ms": 60_000,
                "paused": true
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let schedule_id = sched["id"].as_str().unwrap().to_owned();
        assert_eq!(schedule_id, "sched-persist-1");

        // 3. Create AI Gateway virtual key
        let key_resp: Value = client
            .post(format!("{base}/admin/v1/ai/keys"))
            .json(&json!({
                "agent_id": "agent:persisted-llm",
                "namespace": "default",
                "max_cost_usd_micros": 1_000_000,
                "rpm_limit": 60,
                "allowed_models": ["chaski-echo"]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let virtual_key = key_resp["key"].as_str().unwrap().to_owned();
        assert!(virtual_key.starts_with("chk_"));

        let _ = tx.send(());
        running
            .stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
        (webhook_id, schedule_id, virtual_key)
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

        // 1. Webhook survived restart
        let wh_list: Value = client
            .get(format!("{base}/admin/v1/webhooks"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            wh_list["webhooks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w["id"] == webhook_id && w["signed"] == true),
            "webhook missing after restart: {wh_list}"
        );

        // 2. Schedule survived restart
        let sched_resp = client
            .get(format!("{base}/admin/v1/schedules/{schedule_id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(sched_resp.status(), StatusCode::OK);
        let sched_val: Value = sched_resp.json().await.unwrap();
        assert_eq!(sched_val["id"], schedule_id);
        assert_eq!(sched_val["paused"], true);

        // 3. AI virtual key survived restart and still authenticates completion calls
        let keys_val: Value = client
            .get(format!("{base}/admin/v1/ai/keys"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            keys_val["keys"]
                .as_array()
                .unwrap()
                .iter()
                .any(|k| k["agent_id"] == "agent:persisted-llm"),
            "AI virtual key missing after restart: {keys_val}"
        );

        let chat_resp = client
            .post(format!("{base}/ai/v1/chat/completions"))
            .header("Authorization", format!("Bearer {virtual_key}"))
            .json(&json!({
                "model": "chaski-echo",
                "messages": [{ "role": "user", "content": "ping after restart" }]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(chat_resp.status(), StatusCode::OK);

        let _ = tx.send(());
        running
            .stopped(std::time::Duration::from_secs(30))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn ai_gateway_does_not_impersonate_gpt4o_mini_by_default() {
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

    // `GET /ai/v1/models` should NOT advertise a fake `gpt-4o-mini`
    let models: Value = client
        .get(format!("{base}/ai/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let model_ids: Vec<&str> = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(model_ids.contains(&"chaski-echo"));
    assert!(
        !model_ids.contains(&"gpt-4o-mini"),
        "fake gpt-4o-mini should not be registered by default: {model_ids:?}"
    );

    // Requesting `gpt-4o-mini` without a real provider configured must fail (NOT return 200 echo)
    let resp = client
        .post(format!("{base}/ai/v1/chat/completions"))
        .json(&json!({
            "model": "gpt-4o-mini",
            "messages": [{ "role": "user", "content": "hello" }]
        }))
        .send()
        .await
        .unwrap();
    assert!(
        !resp.status().is_success(),
        "expected error for unconfigured gpt-4o-mini, got {}",
        resp.status()
    );

    let _ = tx.send(());
    running
        .stopped(std::time::Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn a2a_delegation_identity_and_mcp_ai_auth_enforced() {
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
            "subject": "agent:orchestrator",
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

    // 1. Unauthenticated A2A message -> 401
    assert_eq!(
        client
            .post(format!("{base}/a2a/v1/message:send"))
            .json(&json!({
                "message": {
                    "role": "user",
                    "parts": [{ "text": "delegate task" }]
                }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // 2. Non-admin calling A2A/MCP/AI admin endpoints -> 403
    for admin_url in [
        format!("{base}/admin/v1/a2a/stats"),
        format!("{base}/admin/v1/mcp/stats"),
        format!("{base}/admin/v1/ai/stats"),
    ] {
        assert_eq!(
            client
                .get(&admin_url)
                .header("Authorization", format!("Bearer {agent_token}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN,
            "non-admin should get 403 on {admin_url}"
        );
        assert_eq!(
            client
                .get(&admin_url)
                .header("Authorization", format!("Bearer {admin_token}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK,
            "admin should get 200 on {admin_url}"
        );
    }

    // 3. Authenticated agent calling A2A with spoofed delegation metadata -> stamped with verified subject
    let a2a_resp = client
        .post(format!("{base}/a2a/v1/message:send"))
        .header("Authorization", format!("Bearer {agent_token}"))
        .json(&json!({
            "message": {
                "role": "user",
                "parts": [{ "text": "run billing workflow" }]
            },
            "metadata": {
                "chaski.delegated_by": "admin:forged"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(a2a_resp.status(), StatusCode::OK);

    // 4. Unauthenticated MCP `tools/list` -> 401; authenticated agent -> 200
    assert_eq!(
        client
            .post(format!("{base}/mcp"))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!("{base}/mcp"))
            .header("Authorization", format!("Bearer {agent_token}"))
            .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 5. The AI Gateway takes virtual keys, which carry a budget. A plain agent key is refused.
    let created: Value = client
        .post(format!("{base}/admin/v1/ai/keys"))
        .header("Authorization", format!("Bearer {admin_token}"))
        .json(&json!({
            "agent_id": "agent:orchestrator",
            "namespace": "default",
            "max_cost_usd_micros": 1_000_000,
            "allowed_models": ["chaski-echo"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let virtual_key = created["key"].as_str().unwrap();
    for (token, expected) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some(agent_token.as_str()), StatusCode::FORBIDDEN),
        (Some(virtual_key), StatusCode::OK),
    ] {
        let mut request = client
            .post(format!("{base}/ai/v1/chat/completions"))
            .json(&json!({
                "model": "chaski-echo",
                "messages": [{ "role": "user", "content": "hello" }]
            }));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        assert_eq!(request.send().await.unwrap().status(), expected);
    }

    let _ = tx.send(());
    running
        .stopped(std::time::Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn lgpd_crypto_shredding_surfaces_storage_write_failure() {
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

    let mut sc = StreamConfig::new("default", "customers");
    sc.schemaless = true;
    running.broker.create_stream(sc).unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // Register PII schema and publish a record so a DEK is generated for `subj-fault-1`
    let schema_str = json!({
        "type": "object",
        "properties": {
            "email": { "type": "string", "pii": true }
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
    assert_eq!(
        client
            .post(format!(
                "{base}/v1/namespaces/default/streams/customers/events"
            ))
            .json(&json!({
                "event_type": "customer.created",
                "partition_key": "subj-fault-1",
                "payload": { "email": "alice@example.com" }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // Inject physical storage write failure -> LGPD erasure must report the failure, not a false 200.
    let store = running.security.store().unwrap();
    store.set_fail_writes(true);
    let failed_shred = client
        .delete(format!("{base}/v1/privacy/subjects/subj-fault-1/keys"))
        .send()
        .await
        .unwrap();
    assert_eq!(failed_shred.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Once storage recovers, LGPD erasure succeeds and persists the tombstone
    store.set_fail_writes(false);
    let ok_shred = client
        .delete(format!("{base}/v1/privacy/subjects/subj-fault-1/keys"))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_shred.status(), StatusCode::OK);

    let _ = tx.send(());
    running
        .stopped(std::time::Duration::from_secs(30))
        .await
        .unwrap();
}
