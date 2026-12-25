#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::sync::oneshot;

#[tokio::test]
async fn cluster_raft_status_election_and_internal_rpc_endpoints_e2e() {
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

    // 1. GET /admin/v1/cluster/status -> standalone node 1 is elected Leader in term 1
    let st: Value = client
        .get(format!("{base}/admin/v1/cluster/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["node_id"], 1);
    assert_eq!(st["role"], "leader");
    assert_eq!(st["current_term"], 1);

    // 2. A standalone node has no peers, so nobody can depose it with peer RPCs.
    for (path, body) in [
        (
            "vote",
            serde_json::to_value(chaski_log::RequestVoteRequest::new(5, 2, 0, 0)).unwrap(),
        ),
        (
            "append",
            json!({ "request": {
                "vote": { "leader_id": { "term": 5, "voted_for": 2 }, "committed": true },
                "prev_log_id": null, "entries": [], "leader_commit": null } }),
        ),
    ] {
        let refused = client
            .post(format!("{base}/internal/raft/v2/{path}"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert!(refused.status().is_client_error(), "{path}");
    }

    let after: Value = client
        .get(format!("{base}/admin/v1/cluster/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after["role"], "leader");
    assert_eq!(after["current_term"], 1);

    // 3. POST /admin/v1/cluster/elect -> node 1 already leads, so it keeps its term
    let elect: Value = client
        .post(format!("{base}/admin/v1/cluster/elect"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(elect["elected"], true);
    assert_eq!(elect["status"]["role"], "leader");
    assert_eq!(elect["status"]["current_term"], 1);

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
