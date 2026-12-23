#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn context_selector_api_enforces_auth_and_compresses_context_with_early_stop() {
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

    let agent_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:context-optimizer",
            "kind": "agent",
            "namespaces": ["default"],
            "roles": ["producer", "consumer"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = agent_key["token"].as_str().unwrap().to_owned();
    let admin_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({ "subject": "human:operator", "kind": "human",
                       "namespaces": ["*"], "roles": ["admin"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Contracts, counters and logs cover all namespaces, so agents cannot reach them.
    let admin = admin_key["token"].as_str().unwrap().to_owned();
    running
        .security
        .set_enforce_mode(true, "test")
        .await
        .unwrap();

    // 1. Fail-closed: anonymous access must return 401.
    let unauth = client
        .get(format!("{base}/v1/context/selector/stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Select minimum sufficient context out of 25,300 candidate tokens.
    let res: Value = client
        .post(format!("{base}/v1/context/select"))
        .bearer_auth(&token)
        .json(&json!({
            "query_embedding": [1.0, 0.0, 0.0],
            "token_budget": 1500,
            "max_error_epsilon": 0.15,
            "redundancy_lambda": 0.65,
            "min_relevance": 0.30,
            "candidates": [
                {
                    "chunk_id": "c-core",
                    "content": "Hotel A is 1km from YUL, 4 stars, open.",
                    "token_count": 300,
                    "embedding": [0.99, 0.05, 0.0],
                    "entity_ids": ["poi:hotel-a"],
                    "reliability": 1.0
                },
                {
                    "chunk_id": "c-dup",
                    "content": "Verbose duplicate description of Hotel A...",
                    "token_count": 5000,
                    "embedding": [0.98, 0.06, 0.0],
                    "entity_ids": ["poi:hotel-a"],
                    "reliability": 1.0
                },
                {
                    "chunk_id": "c-noise",
                    "content": "Unrelated legal text...",
                    "token_count": 20000,
                    "embedding": [0.0, 0.0, 1.0],
                    "entity_ids": [],
                    "reliability": 1.0
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res["selected"].as_array().unwrap().len(), 1);
    assert_eq!(res["selected"][0]["chunk_id"], "c-core");
    assert_eq!(res["selected_tokens"], 300);
    assert_eq!(res["tokens_saved"], 25000);
    assert_eq!(res["stopped_early"], true);

    // 3. Stats reflect cumulative token savings.
    let stats: Value = client
        .get(format!("{base}/v1/context/selector/stats"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["selections_executed"], 1);
    assert_eq!(stats["total_tokens_saved"], 25000);
    assert_eq!(stats["early_stops"], 1);

    let _ = tx.send(());
}
