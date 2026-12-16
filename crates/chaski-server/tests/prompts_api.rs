//! E2E tests for Versioned Agent Prompt Registry (`#143`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use axum::http::StatusCode;
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;

#[tokio::test]
async fn prompt_registry_versioning_aliases_sha256_pinning_and_render_e2e() {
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

    // 1. Register v1 with `production` alias
    let v1_resp = client
        .post(format!("{base}/admin/v1/prompts"))
        .json(&json!({
            "name": "triage.classifier",
            "template": "Classify {{ticket}} for {{tenant}}.",
            "model_hint": "gpt-4o-mini",
            "alias": "production"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(v1_resp.status(), StatusCode::CREATED);
    let v1: Value = v1_resp.json().await.unwrap();
    assert_eq!(v1["version"], 1);
    assert_eq!(v1["variables"], json!(["tenant", "ticket"]));
    let v1_sha = v1["sha256"].as_str().unwrap().to_owned();
    assert_eq!(v1_sha.len(), 64);

    // 2. Register v2 with `canary` alias
    let v2: Value = client
        .post(format!("{base}/admin/v1/prompts"))
        .json(&json!({
            "name": "triage.classifier",
            "template": "[STRICT] Classify {{ticket}} for {{tenant}} with severity.",
            "model_hint": "gpt-4o",
            "alias": "canary"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v2["version"], 2);

    // 3. Resolve by alias and by sha256 prefix
    let prod: Value = client
        .get(format!(
            "{base}/admin/v1/prompts/triage.classifier?ref=production"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prod["version"], 1);

    let pinned: Value = client
        .get(format!(
            "{base}/admin/v1/prompts/triage.classifier?ref=sha256:{}",
            &v1_sha[..16]
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pinned["version"], 1);

    // 4. Promote production alias -> v2
    let promoted: Value = client
        .put(format!(
            "{base}/admin/v1/prompts/triage.classifier/aliases/production"
        ))
        .json(&json!({ "version": 2 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(promoted["aliases"]["production"], 2);

    // 5. Strict render fails when missing variable, succeeds when complete
    let missing = client
        .post(format!("{base}/admin/v1/prompts/triage.classifier/render"))
        .json(&json!({
            "ref": "production",
            "variables": { "ticket": "INC-9" },
            "strict": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);

    let rendered: Value = client
        .post(format!("{base}/admin/v1/prompts/triage.classifier/render"))
        .json(&json!({
            "ref": "production",
            "variables": { "ticket": "INC-9", "tenant": "Acme" },
            "strict": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        rendered["rendered"],
        "[STRICT] Classify INC-9 for Acme with severity."
    );
    assert_eq!(rendered["version"], 2);

    // 6. Verify prompts appear in unified LLMAPI manifest
    let llmapi: Value = client
        .get(format!("{base}/llmapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(llmapi["prompts"][0]["name"], "triage.classifier");
    assert_eq!(llmapi["prompts"][0]["aliases"]["production"], 2);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
