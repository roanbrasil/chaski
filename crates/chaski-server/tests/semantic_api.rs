//! End-to-end HTTP test for Semantic Routing (`/admin/v1/agents/route/semantic`) and
//! AI Gateway Semantic Cache hits.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn semantic_routing_and_ai_semantic_cache_e2e() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let base = format!("http://{}", srv.http_addr);
    let client = reqwest::Client::new();

    // Register two specialized agents
    for (id, cap, desc) in [
        (
            "billing-agent",
            "billing.refund",
            "Processes customer refunds and duplicate invoice billing charges",
        ),
        (
            "sre-agent",
            "infra.outage",
            "Investigates production Kubernetes outages and 500 errors",
        ),
    ] {
        let resp = client
            .post(format!("{base}/admin/v1/agents"))
            .json(&json!({
                "agent_id": id,
                "namespace": "default",
                "name": id,
                "model": "gpt-4o-mini",
                "capabilities": [{ "name": cap, "description": desc }]
            }))
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
    }

    // Semantic route by natural-language intent
    let routed: serde_json::Value = client
        .post(format!("{base}/admin/v1/agents/route/semantic"))
        .json(&json!({
            "namespace": "default",
            "intent": "Customer wants a refund for duplicate invoice charge",
            "min_similarity": 0.1
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(routed["selected_agent_id"], "billing-agent");
    assert_eq!(routed["matches"].as_array().unwrap().len(), 2);

    // Semantic cache hit on AI Gateway with non-zero temperature
    let call1: serde_json::Value = client
        .post(format!("{base}/ai/v1/chat/completions"))
        .json(&json!({
            "model": "chaski-echo",
            "temperature": 0.3,
            "messages": [{"role": "user", "content": "Explain Chaski event broker architecture"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let call2: serde_json::Value = client
        .post(format!("{base}/ai/v1/chat/completions"))
        .json(&json!({
            "model": "chaski-echo",
            "temperature": 0.3,
            "messages": [{"role": "user", "content": "Explain Chaski event broker architecture!"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        call1["id"], call2["id"],
        "paraphrase should hit semantic cache"
    );

    let _ = tx.send(());
    let _ = srv.handle.await;
}
