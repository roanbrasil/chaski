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
