//! Vectors from different embedding models must never be compared by the grounded cache.
#![allow(clippy::unwrap_used)]

use chaski_server::{ServerConfig, spawn_server};
use reqwest::Client;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

async fn post(client: &Client, base: &str, path: &str, body: Value) -> Value {
    let response = client
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success(), "{}", response.status());
    response.json().await.unwrap()
}

fn entry(id: &str, model: Option<&str>) -> Value {
    let mut body = json!({
        "query": id, "entry_id": id, "namespace": "default", "query_sha256": "",
        "query_embedding": [1.0, 0.0], "answer": id, "model_version": "llm-1",
        "estimated_tokens": 1, "topic_tags": ["hotel"], "inserted_epoch": 0
    });
    if let Some(model) = model {
        body["embedding_model"] = json!(model);
    }
    body
}

#[tokio::test]
async fn vectors_of_another_embedding_model_are_never_compared() {
    let dir = tempdir().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let running = spawn_server(
        ServerConfig {
            data_dir: dir.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        },
        async move {
            let _ = rx.await;
        },
    )
    .await
    .unwrap();
    let base = format!("http://{}", running.http_addr);
    let client = Client::new();
    let lookup = |model: Option<&str>| {
        let mut body = json!({"query": "hotels", "query_embedding": [1.0, 0.0]});
        if let Some(model) = model {
            body["embedding_model"] = json!(model);
        }
        post(&client, &base, "/v1/ai/cache/lookup", body)
    };

    post(
        &client,
        &base,
        "/v1/ai/cache/entries",
        entry("old", Some("embed@1")),
    )
    .await;

    // Same dimension and identical vector, but another space or an undeclared one: a miss.
    assert_eq!(lookup(Some("embed@2")).await["hit"], false);
    assert_eq!(lookup(None).await["hit"], false);
    let hit = lookup(Some("embed@1")).await;
    assert_eq!(hit["entry"]["entry_id"], "old");

    // Each model finds its own entry while both generations are cached.
    post(
        &client,
        &base,
        "/v1/ai/cache/entries",
        entry("new", Some("embed@2")),
    )
    .await;
    assert_eq!(lookup(Some("embed@2")).await["entry"]["entry_id"], "new");
    assert_eq!(lookup(Some("embed@1")).await["entry"]["entry_id"], "old");

    // Callers that declare no model on either side keep the earlier behaviour.
    post(
        &client,
        &base,
        "/v1/ai/cache/entries",
        entry("undeclared", None),
    )
    .await;
    assert_eq!(lookup(None).await["entry"]["entry_id"], "undeclared");

    let stats: Value = client
        .get(format!("{base}/v1/ai/cache/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(stats["embedding_model_rejections"].as_u64().unwrap() > 0);

    // The event vector is orthogonal. It proves "unrelated" only within its own model, so an
    // answer of another model that shares a topic is dropped instead of served stale.
    let report = post(
        &client,
        &base,
        "/v1/ai/cache/events",
        json!({
            "event_id": "e1", "namespace": "default", "kind": "entity_created",
            "entity_id": "hotel-new", "topic_tags": ["hotel"],
            "event_embedding": [0.0, 1.0], "embedding_model": "embed@2"
        }),
    )
    .await;
    let mut dropped: Vec<_> = report["implicit_invalidated"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap())
        .collect();
    dropped.sort_unstable();
    assert_eq!(dropped, ["old", "undeclared"]);
    assert_eq!(lookup(Some("embed@2")).await["entry"]["entry_id"], "new");

    let _ = tx.send(());
}
