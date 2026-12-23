#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn guarded_publish_enforces_auth_storm_drift_idempotency_and_persists_to_broker() {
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

    let mut sc = StreamConfig::new("default", "poi.events");
    sc.schemaless = true;
    running.broker.create_stream(sc).unwrap();

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let agent_key: Value = client
        .post(format!("{base}/admin/v1/auth/keys"))
        .json(&json!({
            "subject": "agent:geo-worker",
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

    // 1. Fail-closed: anonymous guarded publish must return 401.
    let unauth = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .json(&json!({
            "stream": "poi.events",
            "event_type": "HotelClosed",
            "payload": { "status": "CLOSED", "confidence": 0.9 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Register a SemanticContract for `poi.events` via the shared drift detector.
    let reg = client
        .post(format!("{base}/v1/schemas/drift/contracts"))
        .bearer_auth(&admin)
        .json(&json!({
            "subject": "poi.events",
            "version": 1,
            "structural_schema_fingerprint": "sha256:poi-v1",
            "policy_version": "gov-1",
            "fields": {
                "confidence": {
                    "field_path": "confidence",
                    "business_meaning": "Geocoding confidence",
                    "expected_range": [0.0, 1.0]
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), StatusCode::CREATED);

    // 3. Valid event -> passes Storm + Drift + Idempotency and persists to Broker (201 Created).
    let pub1 = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .bearer_auth(&token)
        .json(&json!({
            "stream": "poi.events",
            "event_type": "HotelClosed",
            "event_id": "A123",
            "agent_id": "agent-a",
            "source": "supplier-a",
            "correlation_id": "corr-1",
            "hop_depth": 1,
            "entity_id": "hotel:456",
            "canonical_effect": "permanently_closed",
            "intent_embedding": [1.0, 0.0, 0.0],
            "occurred_at_secs": 1_700_000_000,
            "decision_payload": { "action": "delist_poi" },
            "estimated_tokens_saved": 1500,
            "block_on_drift": true,
            "payload": { "status": "CLOSED", "confidence": 0.95 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pub1.status(), StatusCode::CREATED);
    let b1: Value = pub1.json().await.unwrap();
    assert_eq!(b1["published"], true);
    assert_eq!(b1["event_id"], "A123");

    // 4. Cross-schema event from supplier-b -> suppressed by Semantic Idempotency (200 OK),
    //    reuses prior decision without duplicating in Broker!
    let pub2 = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .bearer_auth(&token)
        .json(&json!({
            "stream": "poi.events",
            "event_type": "PropertyStatusChanged",
            "event_id": "B789",
            "agent_id": "agent-b",
            "source": "supplier-b",
            "correlation_id": "corr-2",
            "hop_depth": 1,
            "entity_id": "hotel:456",
            "intent_embedding": [0.98, 0.10, 0.0],
            "occurred_at_secs": 1_700_000_100,
            "estimated_tokens_saved": 1500,
            "block_on_drift": true,
            "payload": { "status": "PERMANENTLY_CLOSED", "confidence": 0.91 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pub2.status(), StatusCode::OK);
    let b2: Value = pub2.json().await.unwrap();
    assert_eq!(b2["published"], false);
    assert_eq!(b2["suppressed_by"], "semantic_idempotency");
    assert_eq!(b2["idempotency"]["outcome"], "independent_corroboration");
    assert_eq!(b2["idempotency"]["reused_decision"]["action"], "delist_poi");

    // 5. Runtime contract drift (confidence = 140.0 outside [0, 1]) with block_on_drift -> 422!
    let pub3 = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .bearer_auth(&token)
        .json(&json!({
            "stream": "poi.events",
            "event_type": "HotelUpdated",
            "event_id": "C001",
            "agent_id": "agent-c",
            "block_on_drift": true,
            "payload": { "status": "ACTIVE", "confidence": 140.0 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pub3.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let b3: Value = pub3.json().await.unwrap();
    assert_eq!(b3["blocked_by"], "semantic_contract_drift");

    // 6. Agent-a loops back onto `poi.events` in `corr-1` -> quarantined by EventStormGuard (409)!
    let pub4 = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .bearer_auth(&token)
        .json(&json!({
            "stream": "poi.events",
            "event_type": "HotelClosed",
            "event_id": "D999",
            "agent_id": "agent-a",
            "correlation_id": "corr-1",
            "hop_depth": 2,
            "payload": { "status": "CLOSED", "confidence": 0.9 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pub4.status(), StatusCode::CONFLICT);
    let b4: Value = pub4.json().await.unwrap();
    assert_eq!(b4["blocked_by"], "event_storm_guard");

    // 7. Confirm ONLY the 1 approved event (`A123`) was persisted in the Broker stream!
    let q: Value = client
        .post(format!(
            "{base}/v1/namespaces/default/streams/poi.events/query"
        ))
        .bearer_auth(&token)
        .json(&json!({ "filters": [], "limit": 10 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let events = q["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["id"], "A123");

    // 8. Automatic CDC -> EventDrivenSemanticCache invalidation via guarded-publish + feedback.
    let ins = client
        .post(format!("{base}/v1/ai/cache/entries"))
        .bearer_auth(&token)
        .json(&json!({
            "query": "top 3 hotels near YUL",
            "entry_id": "cache-yul-cdc",
            "namespace": "default",
            "query_sha256": "",
            "query_embedding": [1.0, 0.0, 0.0],
            "answer": { "hotels": ["h1", "h2", "h3"] },
            "model_version": "v1",
            "estimated_tokens": 1800,
            "entity_deps": ["h1", "h2", "h3"],
            "relevant_fields": ["category", "coordinates"],
            "topic_tags": ["hotel"],
            "spatial_radius": {
                "center_lat": 45.4706,
                "center_lon": -73.7408,
                "radius_km": 1.0
            },
            "evidence_ids": ["ev-1"],
            "inserted_epoch": 0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ins.status(), StatusCode::CREATED);

    // Publish a new hotel within 0.3km of YUL through guarded-publish with cdc_kind=entity_created.
    let cdc_pub: Value = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .bearer_auth(&token)
        .json(&json!({
            "stream": "poi.events",
            "event_type": "HotelOpened",
            "event_id": "E-CDC-1",
            "agent_id": "agent-cdc",
            "entity_id": "poi:hotel-yul-brand-new",
            "cdc_kind": "entity_created",
            "topic_tags": ["hotel"],
            "geo_point": [45.473, -73.7408],
            "payload": { "status": "OPEN", "confidence": 0.99 }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cdc_pub["published"], true);
    assert_eq!(
        cdc_pub["cache_invalidation"]["implicit_invalidated"],
        json!(["cache-yul-cdc"])
    );

    // Online threshold adaptation endpoint works.
    let fb: Value = client
        .post(format!("{base}/v1/ai/cache/feedback"))
        .bearer_auth(&admin)
        .json(&json!({ "hit_was_correct": false }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(fb["current_similarity_threshold"].as_f64().unwrap() > 0.89);

    let _ = tx.send(());
}
