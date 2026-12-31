//! `/metrics` shows the consensus of a quorum cluster.

// The compared values are whole numbers.
#![allow(clippy::unwrap_used, clippy::float_cmp)]

use std::collections::BTreeMap;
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
        shared_secret: Some("cluster-metrics-secret-for-this-test".to_owned()),
    };
    let server = spawn_quorum_server(config(&dir), cluster, async {
        let _ = stopped.await;
    });
    (server.await.unwrap(), stop, dir)
}

/// The values whose name starts with `chaski_raft_`, by name and labels.
async fn metrics(server: &RunningServer) -> BTreeMap<String, f64> {
    let url = format!("http://{}/metrics", server.http_addr);
    let text = reqwest::get(url).await.unwrap().text().await.unwrap();
    text.lines()
        .filter_map(|line| line.strip_prefix("chaski_raft_")?.split_once(' '))
        .map(|(name, value)| (name.to_owned(), value.parse().unwrap()))
        .collect()
}

/// Scrapes all `members` until `ready` accepts what they show.
async fn scrape(
    members: &[Member],
    what: &str,
    ready: impl Fn(&[BTreeMap<String, f64>]) -> bool,
) -> Vec<BTreeMap<String, f64>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut all = Vec::new();
        for (server, ..) in members {
            all.push(metrics(server).await);
        }
        if ready(&all) {
            return all;
        }
        assert!(Instant::now() < deadline, "{what}: {all:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn leaders(all: &[BTreeMap<String, f64>]) -> Vec<usize> {
    (0..all.len())
        .filter(|i| all[*i]["is_leader"] > 0.0)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_show_the_leader_the_lag_and_a_lost_majority() {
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
    let settled = scrape(&members, "a settled cluster", |all| {
        let [leader] = leaders(all)[..] else {
            return false;
        };
        let lags: Vec<_> = all[leader]
            .iter()
            .filter(|(name, _)| name.starts_with("peer_lag_entries"))
            .map(|(_, lag)| *lag)
            .collect();
        lags == [0.0, 0.0]
            && all.iter().all(|m| {
                m["has_leader"] > 0.0
                    && m["leaders_seen_total"] >= 1.0
                    && m["applied_index"] == all[leader]["last_index"]
                    && m["term"] == all[leader]["term"]
            })
    })
    .await;
    let leader = leaders(&settled)[0];
    for (i, m) in settled.iter().enumerate() {
        assert!(m["healthy"] > 0.0 && m["commit_index"] >= 1.0);
        // Only the leader knows about its peers.
        assert_eq!(m.contains_key("majority_age_seconds"), i == leader);
        assert_eq!(m.keys().any(|k| k.starts_with("peer_lag")), i == leader);
    }

    // The leader fails: the others see the next one begin.
    let seen = |m: &BTreeMap<String, f64>| m["leaders_seen_total"];
    let before: Vec<f64> = settled.iter().map(seen).collect();
    let (server, stop, _dir) = members.remove(leader);
    stop.send(()).unwrap();
    server.handle.await.unwrap().unwrap();
    let others: Vec<f64> = (0..3).filter(|i| *i != leader).map(|i| before[i]).collect();
    let next = scrape(&members, "the next leader", |all| {
        leaders(all).len() == 1 && all.iter().zip(&others).all(|(m, old)| seen(m) > *old)
    })
    .await;

    // The next one fails to reach anybody: its age grows, or it no longer leads.
    let last = leaders(&next)[0];
    let (server, stop, _dir) = members.remove(1 - last);
    stop.send(()).unwrap();
    server.handle.await.unwrap().unwrap();
    scrape(&members, "a lost majority", |all| {
        all[0]
            .get("majority_age_seconds")
            .is_none_or(|age| *age > 2.0)
    })
    .await;
    let (server, stop, _dir) = members.remove(0);
    stop.send(()).unwrap();
    server.handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_standalone_broker_has_no_cluster_metrics() {
    let dir = tempdir().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = spawn_server(config(&dir), async {
        let _ = stopped.await;
    });
    let server = server.await.unwrap();
    assert!(metrics(&server).await.is_empty());
    stop.send(()).unwrap();
    server.handle.await.unwrap().unwrap();
}
