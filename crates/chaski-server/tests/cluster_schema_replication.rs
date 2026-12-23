//! Schemas registered through the leader reach every member and survive a change of leader.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chaski_log::RaftRole;
use chaski_server::{ClusterConfig, RunningServer, ServerConfig, spawn_quorum_server};
use serde_json::{Value, json};
use tempfile::tempdir;

const V1: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}"#;
// Adds a field with a default: backward compatible.
const V2: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"note","type":"string","default":""}]}"#;
// Drops a required field and adds one without a default: not backward compatible.
const BAD: &str = r#"{"type":"record","name":"Order","fields":[{"name":"qty","type":"int"}]}"#;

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

/// Registers a schema, following the leader while the cluster settles.
async fn register(
    http: &reqwest::Client,
    servers: &[&RunningServer],
    urls: &[String],
    alive: &[usize],
    schema: &str,
) -> (u16, Value) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let at = leader(servers, alive).await;
        let response = http
            .post(format!("{}/subjects/orders-value/versions", urls[at]))
            .json(&json!({ "schema": schema, "schemaType": "AVRO" }))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if status != 503 || Instant::now() >= deadline {
            return (status, body);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemas_replicate_and_keep_their_ids_across_a_change_of_leader() {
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
                    shared_secret: Some("schema-replication-secret-2026-12-test".to_owned()),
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

    let (status, first) = register(&http, &refs, &urls, &[0, 1, 2], V1).await;
    assert_eq!(status, 200, "{first}");
    let first_id = first["id"].as_u64().unwrap();
    let (status, second) = register(&http, &refs, &urls, &[0, 1, 2], V2).await;
    assert_eq!(status, 200, "{second}");
    let second_id = second["id"].as_u64().unwrap();
    assert!(second_id > first_id);
    // A schema the registry refuses is refused as a client error, and no member is faulted.
    let (status, _) = register(&http, &refs, &urls, &[0, 1, 2], BAD).await;
    assert_eq!(status, 409);

    // Every member holds both versions under the leader's IDs.
    let leader_now = leader(&refs, &[0, 1, 2]).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let _ = refs[leader_now].raft_node.heartbeat().await;
        let all = refs.iter().all(|s| {
            s.schema_registry
                .get_by_id(u32::try_from(second_id).unwrap())
                .is_ok_and(|schema| schema.version == 2)
        });
        if all {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a member never received the schemas"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for s in &refs {
        assert_eq!(
            s.schema_registry.get_latest("orders-value").unwrap().id,
            u32::try_from(second_id).unwrap()
        );
    }

    // The leader fails. The new leader keeps the IDs, the versions and the compatibility rule.
    let _ = shutdown[leader_now].take().unwrap().send(());
    let alive: Vec<usize> = (0..3).filter(|i| *i != leader_now).collect();
    let (status, _) = register(&http, &refs, &urls, &alive, BAD).await;
    assert_eq!(
        status, 409,
        "the new leader forgot the compatibility history"
    );
    let v3 = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"note","type":"string","default":""},{"name":"tag","type":"string","default":""}]}"#;
    let (status, third) = register(&http, &refs, &urls, &alive, v3).await;
    assert_eq!(status, 200, "{third}");
    assert!(
        third["id"].as_u64().unwrap() > second_id,
        "IDs must stay monotonic"
    );

    for tx in shutdown.into_iter().flatten() {
        let _ = tx.send(());
    }
    for server in servers {
        let _ = server.handle.await;
    }
}
