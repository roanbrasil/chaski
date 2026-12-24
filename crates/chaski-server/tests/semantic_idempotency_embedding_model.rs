//! Changing the embedding model must not make the deduplicator suppress a different event.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_log::StreamConfig;
use chaski_server::{ServerConfig, spawn_server};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

async fn publish(client: &Client, base: &str, id: &str, extra: Value) -> (StatusCode, Value) {
    let mut body = json!({
        "stream": "hotels",
        "event_type": "hotel.changed",
        "event_id": id,
        "source": "supplier-a",
        "entity_id": "hotel:456",
        "occurred_at_secs": 1_700_000_000,
        "payload": { "id": id },
    });
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let response = client
        .post(format!("{base}/v1/events/guarded-publish"))
        .json(&body)
        .send()
        .await
        .unwrap();
    (response.status(), response.json().await.unwrap())
}

#[tokio::test]
async fn vectors_of_different_models_never_suppress_an_event() {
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
    let mut stream = StreamConfig::new("default", "hotels");
    stream.schemaless = true;
    running.broker.create_stream(stream).unwrap();
    let base = format!("http://{}", running.http_addr);
    let client = Client::new();

    let (status, _) = publish(
        &client,
        &base,
        "closed-v1",
        json!({ "intent_embedding": [1.0, 0.0], "embedding_model": "model-a@1",
                "canonical_effect": "closed" }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // The same numbers from another model mean something else: the event must be stored.
    let (status, body) = publish(
        &client,
        &base,
        "renovated-v2",
        json!({ "intent_embedding": [1.0, 0.0], "embedding_model": "model-b@1" }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "event was suppressed: {body}");
    assert_eq!(body["idempotency"]["outcome"], "processed_new");

    // A vector without a declared model is not comparable with a declared one either.
    let (status, body) = publish(
        &client,
        &base,
        "undeclared",
        json!({ "intent_embedding": [1.0, 0.0] }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "event was suppressed: {body}");

    // The same model still finds duplicates, each in its own generation.
    for (id, model, original) in [
        ("again-v1", "model-a@1", "closed-v1"),
        ("again-v2", "model-b@1", "renovated-v2"),
    ] {
        let (status, body) = publish(
            &client,
            &base,
            id,
            json!({ "intent_embedding": [0.99, 0.05], "embedding_model": model }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["idempotency"]["outcome"], "semantic_duplicate");
        assert_eq!(body["idempotency"]["canonical_event_id"], original);
    }

    // The declared effect does not depend on the model, so it still matches across models.
    let (status, body) = publish(
        &client,
        &base,
        "closed-v2",
        json!({ "intent_embedding": [0.0, 1.0], "embedding_model": "model-b@1",
                "canonical_effect": "closed" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["idempotency"]["canonical_event_id"], "closed-v1");

    let counters: Value = client
        .get(format!("{base}/v1/events/idempotency/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(counters["embedding_model_rejections"].as_u64().unwrap() > 0);

    let _ = tx.send(());
}
