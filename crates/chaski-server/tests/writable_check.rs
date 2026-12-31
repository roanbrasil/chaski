//! `/writez` finds the member that accepts publications, for a load balancer.

#![allow(clippy::unwrap_used)]

use std::time::{Duration, Instant};

use chaski_server::{
    ClusterConfig, RunningServer, ServerConfig, spawn_quorum_server, spawn_server,
};
use tempfile::{TempDir, tempdir};
use tokio::sync::oneshot;

type Member = (RunningServer, oneshot::Sender<()>, TempDir);

fn config(dir: &TempDir) -> ServerConfig {
    ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    }
}

async fn member(id: u64) -> Member {
    let dir = tempdir().unwrap();
    let (stop, stopped) = oneshot::channel();
    let cluster = ClusterConfig {
        node_id: id,
        peers: (1..=3)
            .filter(|p| *p != id)
            .map(|p| (p, String::new()))
            .collect(),
        auto_elect_standalone: false,
        auto_elect: true,
        shared_secret: Some("writable-check-secret-for-this-test".to_owned()),
    };
    let server = spawn_quorum_server(config(&dir), cluster, async {
        let _ = stopped.await;
    });
    (server.await.unwrap(), stop, dir)
}

async fn status(member: &Member, path: &str) -> u16 {
    let url = format!("http://{}/{path}", member.0.http_addr);
    reqwest::get(url).await.unwrap().status().as_u16()
}

/// Waits until exactly `expected` members answer 200, and returns their places.
async fn writable(members: &[Member], expected: usize) -> Vec<usize> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut found = Vec::new();
        for (i, member) in members.iter().enumerate() {
            match status(member, "writez").await {
                200 => found.push(i),
                other => assert_eq!(other, 503),
            }
        }
        if found.len() == expected {
            return found;
        }
        assert!(Instant::now() < deadline, "writable members: {found:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_leader_with_a_majority_is_writable() {
    let mut members = vec![member(1).await, member(2).await, member(3).await];
    for (server, ..) in &members {
        for (id, (peer, ..)) in (1..).zip(&members) {
            if id != server.raft_node.node_id() {
                let url = format!("http://{}", peer.http_addr);
                let transport = server.raft_transport.as_ref().unwrap();
                transport.set_peer(id, &url).await;
            }
        }
    }
    let leader = writable(&members, 1).await[0];
    for member in &members {
        assert_eq!(status(member, "readyz").await, 200);
    }

    // Without a majority nobody is writable, and the member that is left stays ready.
    let left = members.swap_remove(leader);
    for (server, stop, _dir) in members {
        stop.send(()).unwrap();
        server.handle.await.unwrap().unwrap();
    }
    let left = [left];
    writable(&left, 0).await;
    assert_eq!(status(&left[0], "readyz").await, 200);
    let [(server, stop, _dir)] = left;
    stop.send(()).unwrap();
    server.handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_standalone_broker_is_writable() {
    let dir = tempdir().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = spawn_server(config(&dir), async {
        let _ = stopped.await;
    });
    let member = (server.await.unwrap(), stop, dir);
    assert_eq!(status(&member, "writez").await, 200);
    member.1.send(()).unwrap();
    member.0.handle.await.unwrap().unwrap();
}
