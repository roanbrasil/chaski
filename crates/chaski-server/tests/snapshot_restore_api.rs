//! E2E tests for Stream Snapshots & Portable NDJSON Restore (`#129`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use tempfile::tempdir;

#[tokio::test]
async fn stream_snapshot_and_idempotent_restore_roundtrip() {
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

    // Seed source stream with 3 events
    assert_eq!(
        client
            .post(format!("{base}/admin/v1/streams"))
            .json(&serde_json::json!({ "name": "golden.source" }))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    for i in 1..=3 {
        assert_eq!(
            client
                .post(format!(
                    "{base}/v1/namespaces/default/streams/golden.source/events"
                ))
                .json(&serde_json::json!({
                    "id": format!("snap-{i}"),
                    "source": "agent://triage",
                    "type": "case.classified",
                    "correlation_id": format!("c{i}"),
                    "payload": { "idx": i, "category": "billing" }
                }))
                .send()
                .await
                .unwrap()
                .status(),
            202
        );
    }

    // 1. Export NDJSON snapshot
    let snap_resp = client
        .get(format!(
            "{base}/admin/v1/streams/default/golden.source/snapshot"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(snap_resp.status(), 200);
    let ndjson = snap_resp.text().await.unwrap();
    assert_eq!(ndjson.lines().count(), 3);

    // 2. Restore snapshot into a brand-new stream `golden.restored`
    let r1: serde_json::Value = client
        .post(format!(
            "{base}/admin/v1/streams/default/golden.restored/restore"
        ))
        .body(ndjson.clone())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["restored"], 3);
    assert_eq!(r1["deduplicated"], 0);
    assert_eq!(r1["failed"], 0);

    // 3. Re-applying the same snapshot is 100% idempotent!
    let r2: serde_json::Value = client
        .post(format!(
            "{base}/admin/v1/streams/default/golden.restored/restore"
        ))
        .body(ndjson)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["restored"], 0);
    assert_eq!(r2["deduplicated"], 3);

    let _ = tx.send(());
    srv.handle.await.unwrap().unwrap();
}
