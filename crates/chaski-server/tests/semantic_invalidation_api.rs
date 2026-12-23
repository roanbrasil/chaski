#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn semantic_cache_invalidation_api_enforces_auth_and_handles_implicit_spatial_events() {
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

    // Create an agent API key and enable enforce mode.
    let agent_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:geo-validator",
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
    let agent_token = agent_key["token"].as_str().unwrap().to_owned();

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

    // 1. Fail-closed: unauthenticated request must return 401.
    let unauth = client
        .get(format!("{base}/v1/ai/cache/stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Insert grounded cache entry for Montreal Airport (YUL) hotels.
    let ins = client
        .post(format!("{base}/v1/ai/cache/entries"))
        .bearer_auth(&agent_token)
        .json(&json!({
            "query": "top 3 four-star hotels near Montreal Airport",
            "entry_id": "cache-yul-hotels",
            "namespace": "default",
            "query_sha256": "",
            "query_embedding": [1.0, 0.0, 0.0],
            "answer": { "hotels": ["hotel-a", "hotel-b", "hotel-c"] },
            "model_version": "bge-m3+gpt-4o-2026",
            "estimated_tokens": 1800,
            "entity_deps": ["poi:hotel-a", "poi:hotel-b", "poi:hotel-c"],
            "relevant_fields": ["category", "coordinates", "status"],
            "topic_tags": ["hotel"],
            "spatial_scope": {
                "min_lat": 45.40,
                "max_lat": 45.55,
                "min_lon": -73.85,
                "max_lon": -73.65
            },
            "evidence_ids": ["ev-osm-1", "ev-osm-2"],
            "inserted_epoch": 0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ins.status(), StatusCode::CREATED);

    // 3. Semantic lookup hits and saves tokens.
    let hit: Value = client
        .post(format!("{base}/v1/ai/cache/lookup"))
        .bearer_auth(&agent_token)
        .json(&json!({
            "namespace": "default",
            "query": "nearest 4-star hotels to YUL",
            "query_embedding": [0.99, 0.05, 0.0]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hit["hit"], true);
    assert_eq!(hit["entry"]["entry_id"], "cache-yul-hotels");

    // 4. Irrelevant phone change on hotel-a -> preserved (zero false invalidations).
    let r_phone: Value = client
        .post(format!("{base}/v1/ai/cache/events"))
        .bearer_auth(&agent_token)
        .json(&json!({
            "event_id": "evt-phone-1",
            "namespace": "default",
            "kind": "entity_updated",
            "entity_id": "poi:hotel-a",
            "changed_fields": ["phone"],
            "topic_tags": ["hotel"],
            "geo_point": [45.47, -73.74]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r_phone["entries_preserved"], 1);
    assert_eq!(r_phone["explicit_invalidated"], json!([]));

    // 5. New hotel opens near Montreal Airport -> implicit invalidation!
    let r_new: Value = client
        .post(format!("{base}/v1/ai/cache/events"))
        .bearer_auth(&agent_token)
        .json(&json!({
            "event_id": "evt-yul-new",
            "namespace": "default",
            "kind": "entity_created",
            "entity_id": "poi:hotel-yul-new",
            "topic_tags": ["hotel"],
            "geo_point": [45.468, -73.745],
            "event_embedding": [0.95, 0.1, 0.0]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r_new["implicit_invalidated"], json!(["cache-yul-hotels"]));

    // 6. Lookup now misses cleanly instead of serving stale answer.
    let miss: Value = client
        .post(format!("{base}/v1/ai/cache/lookup"))
        .bearer_auth(&agent_token)
        .json(&json!({
            "namespace": "default",
            "query": "nearest 4-star hotels to YUL",
            "query_embedding": [0.99, 0.05, 0.0]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(miss["hit"], false);

    // 7. Stats & decision audit log reflect exact scientific metrics.
    let stats: Value = client
        .get(format!("{base}/v1/ai/cache/stats"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["hits"], 1);
    assert_eq!(stats["misses"], 1);
    assert_eq!(stats["implicit_invalidations"], 1);
    assert_eq!(stats["events_ignored"], 1);
    assert_eq!(stats["tokens_saved"], 1800);

    let decisions: Value = client
        .get(format!("{base}/v1/ai/cache/decisions"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(decisions.as_array().unwrap().len(), 2);

    let _ = tx.send(());
}
