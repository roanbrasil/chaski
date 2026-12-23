//! HTTP E2E integration test for OpenAI-compatible AI Gateway (`/ai/v1/*`) & `/admin/v1/ai/*`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn openai_compatible_ai_gateway_http_and_sse_e2e() {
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

    let base = format!("http://{}", running.http_addr);
    let http = reqwest::Client::new();

    // 1. GET /ai/v1/models
    let models: serde_json::Value = http
        .get(format!("{base}/ai/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(models["data"].as_array().unwrap().len() >= 2);

    // 2. Issue virtual key via /admin/v1/ai/keys
    let key_resp: serde_json::Value = http
        .post(format!("{base}/admin/v1/ai/keys"))
        .json(&serde_json::json!({
            "agent_id": "triage-agent",
            "max_cost_usd_micros": 1_000_000,
            "rpm_limit": 60
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let vkey = key_resp["key"].as_str().unwrap();

    // 3. Non-streaming chat completion with PII redaction + JSON response_format
    let chat: serde_json::Value = http
        .post(format!("{base}/ai/v1/chat/completions"))
        .bearer_auth(vkey)
        .header("X-Chaski-Task-Id", "task-ai-1")
        .json(&serde_json::json!({
            "model": "chaski-echo",
            "temperature": 0.0,
            "response_format": { "type": "json_object" },
            "messages": [{ "role": "user", "content": "Refund bob@acme.com" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let content = chat["choices"][0]["message"]["content"].as_str().unwrap();
    assert!(content.contains("[REDACTED_EMAIL]"));

    // 4. Streaming SSE chat completion
    let sse_text = http
        .post(format!("{base}/ai/v1/chat/completions"))
        .bearer_auth(vkey)
        .json(&serde_json::json!({
            "model": "chaski-echo",
            "stream": true,
            "messages": [{ "role": "user", "content": "stream test" }]
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(sse_text.contains("chat.completion.chunk"));
    assert!(sse_text.contains("[DONE]"));

    // 5. Verify stats & _sys.audit.llm
    let stats: serde_json::Value = http
        .get(format!("{base}/admin/v1/ai/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_calls"], 2);

    let _ = shutdown_tx.send(());
    running.handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn pricing_overrides_fallback_and_cache() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_owned(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", server.http_addr);
    let path = format!("{base}/admin/v1/ai/pricing");
    let client = reqwest::Client::new();
    for (name, input, output) in [("*", 2, 4), ("chaski-echo", 5, 7)] {
        client
            .put(&path)
            .json(&serde_json::json!({"model":name,"pricing":{
                "input_per_1m_usd_micros": input * 1_000_000,
                "output_per_1m_usd_micros": output * 1_000_000
            }}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let mut total = 0;
    for (model, input, output) in [
        ("chaski-echo-alt", 2u64, 4u64),
        ("chaski-echo", 5, 7),
        ("chaski-echo", 0, 0),
    ] {
        let chat: serde_json::Value = client.post(format!("{base}/ai/v1/chat/completions")).json(&serde_json::json!({
            "model":model,"temperature":0.0,"messages":[{"role":"user","content":format!("demo {model}")}]
        })).send().await.unwrap().json().await.unwrap();
        total += chat["usage"]["prompt_tokens"].as_u64().unwrap() * input
            + chat["usage"]["completion_tokens"].as_u64().unwrap() * output;
        assert_eq!(server.ai_gateway.stats().await.total_cost_usd_micros, total);
    }
    let stats = server.ai_gateway.stats().await;
    assert_eq!(stats.cache_hits, 1);
    assert!(
        stats
            .recent_audits
            .iter()
            .any(|a| a.served_model == "chaski-echo")
    );
    let invalid = client.put(&path).json(&serde_json::json!({"model":"bad","pricing":{"input_per_1m_usd_micros":-1,"output_per_1m_usd_micros":0}})).send().await.unwrap();
    assert_eq!(invalid.status(), 400);
    // Only an explicit `null` removes a price.
    let missing = serde_json::json!({"model":"chaski-echo"});
    let missing = client.put(&path).json(&missing).send().await.unwrap();
    assert_eq!(missing.status(), 400);
    assert!(server.ai_gateway.prices().contains_key("chaski-echo"));
    client
        .put(&path)
        .json(&serde_json::json!({"model":"chaski-echo","pricing":null}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(!server.ai_gateway.prices().contains_key("chaski-echo"));
    let _ = tx.send(());
    server.handle.await.unwrap().unwrap();
}
