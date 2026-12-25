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

#[tokio::test]
async fn a_large_stream_comes_back_whole() {
    let dir = tempdir().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let (_stop, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = spawn_server(cfg, async move {
        let _ = rx.await;
    })
    .await
    .unwrap();
    let streams = format!("http://{}/admin/v1/streams", srv.http_addr);
    let client = reqwest::Client::new();

    // About 3 MiB, more than the 2 MiB that axum accepts by default.
    let lines: Vec<String> = (0..1_500)
        .map(|i| {
            let payload = serde_json::json!({ "i": i, "text": "é".repeat(1_000) });
            let line =
                serde_json::json!({ "id": format!("e{i}"), "type": "t", "payload": payload });
            format!("{line}\r\n")
        })
        .collect();
    let mut lines = lines.concat();
    lines.push_str("not json\n\n{\"id\":\"last\",\"type\":\"t\",\"payload\":1}");
    let restore = |name: &str, body: String| {
        let request = client.post(format!("{streams}/default/{name}/restore"));
        async move {
            let answer = request.body(body).send().await.unwrap();
            assert_eq!(answer.status(), 200);
            answer.json::<serde_json::Value>().await.unwrap()
        }
    };
    let first = restore("big", lines).await;
    assert_eq!(
        (&first["restored"], &first["failed"]),
        (&1_501.into(), &1.into())
    );

    let export = |query: &str| {
        let request = client.get(format!("{streams}/default/big/snapshot{query}"));
        async move { request.send().await.unwrap().text().await.unwrap() }
    };
    let whole = export("").await;
    assert_eq!(whole.lines().count(), 1_501);
    assert_eq!(export("?limit=700").await.lines().count(), 700);
    assert_eq!(export("?from_sequence=1501").await.lines().count(), 1);
    let copy = restore("copy", whole).await;
    assert_eq!(
        (&copy["restored"], &copy["failed"]),
        (&1_501.into(), &0.into())
    );

    let audit = format!("http://{}/admin/v1/audit/export?stream=big", srv.http_addr);
    let audit = client
        .get(audit)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(audit.lines().count(), 1_501);
}
