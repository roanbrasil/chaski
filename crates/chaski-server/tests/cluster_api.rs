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

    // 2. POST /internal/raft/vote -> higher term candidate receives vote
    let vote: Value = client
        .post(format!("{base}/internal/raft/vote"))
        .json(&json!({
            "term": 5,
            "candidate_id": 2,
            "last_log_index": 0,
            "last_log_term": 0
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(vote["vote_granted"], true);
    assert_eq!(vote["term"], 5);

    // 3. POST /internal/raft/append -> heartbeat from leader 2 in term 5 succeeds
    let append: Value = client
        .post(format!("{base}/internal/raft/append"))
        .json(&json!({
            "term": 5,
            "leader_id": 2,
            "prev_log_index": 0,
            "prev_log_term": 0,
            "entries": [],
            "leader_commit": 0
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(append["success"], true);

    let after: Value = client
        .get(format!("{base}/admin/v1/cluster/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after["role"], "follower");
    assert_eq!(after["leader_id"], 2);
    assert_eq!(after["current_term"], 5);

    // 4. POST /admin/v1/cluster/elect -> node 1 re-elects itself in term 6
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
    assert_eq!(elect["status"]["current_term"], 6);

    let _ = tx.send(());
    running.handle.await.unwrap().unwrap();
}
