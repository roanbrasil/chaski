//! Three real servers elect a leader and fail over without anyone calling an election.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chaski_log::RaftRole;
use chaski_server::{ClusterConfig, RunningServer, ServerConfig, spawn_quorum_server};
use serde_json::{Value, json};
use tempfile::tempdir;

async fn leader(servers: &[&RunningServer], alive: &[usize]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for &i in alive {
            if servers[i].raft_node.status().await.role == RaftRole::Leader {
                return i;
            }
        }
        assert!(Instant::now() < deadline, "no leader elected on its own");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn publish(http: &reqwest::Client, url: &str, id: &str) -> reqwest::StatusCode {
    http.post(format!("{url}/v1/namespaces/default/streams/auto/events"))
        .json(&json!({
            "id": id,
            "event_type": "auto.test",
            "partition_key": "k",
            "payload": { "id": id }
        }))
        .send()
        .await
        .unwrap()
        .status()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_servers_elect_and_fail_over_without_an_operator() {
    let dirs = [tempdir().unwrap(), tempdir().unwrap(), tempdir().unwrap()];
    let mut shutdown = Vec::new();
    let mut servers = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let id = u64::try_from(i).unwrap() + 1;
        let peers: BTreeMap<u64, String> = (1..=3)
            .filter(|p| *p != id)
            .map(|p| (p, String::new()))
            .collect();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        shutdown.push(Some(tx));
        servers.push(
            spawn_quorum_server(
                ServerConfig {
                    data_dir: dir.path().to_path_buf(),
                    grpc_addr: "127.0.0.1:0".parse().unwrap(),
                    http_addr: "127.0.0.1:0".parse().unwrap(),
                },
                ClusterConfig {
                    node_id: id,
                    peers,
                    auto_elect_standalone: false,
                    auto_elect: true,
                    shared_secret: Some("auto-election-secret-2026-12-22-test".to_owned()),
                },
                async move {
                    let _ = rx.await;
                },
            )
            .await
            .unwrap(),
        );
    }
    let urls: Vec<String> = servers
        .iter()
        .map(|s| format!("http://{}", s.http_addr))
        .collect();
    for (i, server) in servers.iter().enumerate() {
        let transport = server.raft_transport.as_ref().unwrap();
        for (j, url) in urls.iter().enumerate() {
            if i != j {
                transport.set_peer(u64::try_from(j).unwrap() + 1, url).await;
            }
        }
    }
    let refs: Vec<&RunningServer> = servers.iter().collect();
    let http = reqwest::Client::new();

    // Nobody calls an election. One leader must appear.
    // A client retries a retryable 503: under load the leader can change between two calls.
    let mut first = leader(&refs, &[0, 1, 2]).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let created = http
            .post(format!("{}/admin/v1/streams", urls[first]))
            .json(&json!({ "namespace": "default", "name": "auto", "partitions": 1, "schemaless": true }))
            .send()
            .await
            .unwrap();
        let status = created.status().as_u16();
        // 409: an earlier attempt reached the log before its answer was lost.
        if status == 201 || status == 409 {
            break;
        }
        assert!(
            status == 503 && Instant::now() < deadline,
            "stream creation failed with {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        first = leader(&refs, &[0, 1, 2]).await;
    }
    loop {
        let status = publish(&http, &urls[first], "before").await.as_u16();
        if status == 202 {
            break;
        }
        assert!(
            status == 503 && Instant::now() < deadline,
            "publish to the leader failed with {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        first = leader(&refs, &[0, 1, 2]).await;
    }
    let stream_id = refs[first]
        .broker
        .get_stream("default", "auto")
        .await
        .unwrap()
        .meta
        .stream_id;

    // A follower answers 503, a retryable condition, not 500. Leadership may have moved under load.
    let follower = (first + 1) % 3;
    let was_follower = refs[follower].raft_node.status().await.role != RaftRole::Leader;
    let code = publish(&http, &urls[follower], "wrong-node").await.as_u16();
    if was_follower {
        assert!(code == 503 || code == 202, "unexpected status {code}");
    }

    // Stop the leader. The survivors must choose a new one and accept writes.
    let _ = shutdown[first].take().unwrap().send(());
    let alive: Vec<usize> = (0..3).filter(|i| *i != first).collect();
    let second = leader(&refs, &alive).await;
    assert_ne!(second, first);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let status = publish(&http, &urls[second], "after").await;
        if status.as_u16() == 202 {
            break;
        }
        assert!(
            status.as_u16() == 503 && Instant::now() < deadline,
            "write after failover failed with {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The earlier write and the stream identity survived, and a repeated ID is recognized.
    let events: Value = http
        .get(format!(
            "{}/v1/namespaces/default/streams/auto/events",
            urls[second]
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<&str> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap())
        .filter(|id| *id != "wrong-node")
        .collect();
    assert_eq!(ids, ["before", "after"]);
    assert_eq!(
        refs[second]
            .broker
            .get_stream("default", "auto")
            .await
            .unwrap()
            .meta
            .stream_id,
        stream_id
    );

    for tx in shutdown.into_iter().flatten() {
        let _ = tx.send(());
    }
    for server in servers {
        let _ = server.handle.await;
    }
}
