//! Live 3-Node Multi-Server HTTP Raft Cluster E2E Test (Issue #60).
//!
//! Spins up 3 real `chaski-server` instances bound to real TCP sockets, wires them
//! together via [`HttpRaftTransport`] (`/internal/raft/{vote,append}`), elects a
//! leader over HTTP, replicates log records across all 3 nodes, and verifies live
//! leader failover to Node 2.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_log::{FsyncPolicy, LogRecord, LogStore, RaftLogStore, StreamId};
use chaski_server::{ClusterConfig, ServerConfig, spawn_server_with_cluster};
use serde_json::Value;
use tempfile::tempdir;

fn make_record(key: &'static [u8], payload: &'static [u8], ts: i64) -> LogRecord {
    LogRecord {
        key: Bytes::from_static(key),
        headers: Bytes::new(),
        payload: Bytes::from_static(payload),
        timestamp_ns: ts,
        ttl_ms: 0,
        deliver_at_ns: 0,
    }
}

#[tokio::test]
async fn live_three_node_http_raft_election_replication_and_failover_e2e() {
    let d1 = tempdir().unwrap();
    let d2 = tempdir().unwrap();
    let d3 = tempdir().unwrap();

    let c1 = ClusterConfig {
        node_id: 1,
        peers: BTreeMap::from([(2, String::new()), (3, String::new())]),
        auto_elect_standalone: false,
    };
    let c2 = ClusterConfig {
        node_id: 2,
        peers: BTreeMap::from([(1, String::new()), (3, String::new())]),
        auto_elect_standalone: false,
    };
    let c3 = ClusterConfig {
        node_id: 3,
        peers: BTreeMap::from([(1, String::new()), (2, String::new())]),
        auto_elect_standalone: false,
    };

    let (tx1, rx1) = tokio::sync::oneshot::channel::<()>();
    let (tx2, rx2) = tokio::sync::oneshot::channel::<()>();
    let (tx3, rx3) = tokio::sync::oneshot::channel::<()>();

    let s1 = spawn_server_with_cluster(
        ServerConfig {
            data_dir: d1.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        },
        c1,
        async move {
            let _ = rx1.await;
        },
    )
    .await
    .unwrap();
    let s2 = spawn_server_with_cluster(
        ServerConfig {
            data_dir: d2.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        },
        c2,
        async move {
            let _ = rx2.await;
        },
    )
    .await
    .unwrap();
    let s3 = spawn_server_with_cluster(
        ServerConfig {
            data_dir: d3.path().to_path_buf(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        },
        c3,
        async move {
            let _ = rx3.await;
        },
    )
    .await
    .unwrap();

    let url1 = format!("http://{}", s1.http_addr);
    let url2 = format!("http://{}", s2.http_addr);
    let url3 = format!("http://{}", s3.http_addr);

    // Wire real HTTP peer URLs into each node's HttpRaftTransport
    let t1 = s1.raft_transport.as_ref().unwrap();
    t1.set_peer(2, &url2).await;
    t1.set_peer(3, &url3).await;

    let t2 = s2.raft_transport.as_ref().unwrap();
    t2.set_peer(1, &url1).await;
    t2.set_peer(3, &url3).await;

    let t3 = s3.raft_transport.as_ref().unwrap();
    t3.set_peer(1, &url1).await;
    t3.set_peer(2, &url2).await;

    let client = reqwest::Client::new();
    let stream = StreamId::new("default", "replicated.orders");

    // 1. Trigger leader election on Node 1 over real HTTP -> wins majority (3/3 votes)
    let elect1: Value = client
        .post(format!("{url1}/admin/v1/cluster/elect"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(elect1["elected"], true);
    assert_eq!(elect1["status"]["role"], "leader");
    assert_eq!(elect1["status"]["node_id"], 1);

    // 2. Replicate 2 records through RaftLogStore on Node 1 over real HTTP
    let log1 = RaftLogStore::new(Arc::clone(&s1.raft_node));
    let r1 = log1
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![make_record(b"k1", br#"{"order":1}"#, 1_000)],
        )
        .await
        .unwrap();
    let r2 = log1
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![make_record(b"k2", br#"{"order":2}"#, 2_000)],
        )
        .await
        .unwrap();
    assert_eq!(r1.first_sequence, 1);
    assert_eq!(r2.first_sequence, 2);

    // Final heartbeat advances follower commit_index
    let acks = s1.raft_node.heartbeat().await.unwrap();
    assert_eq!(acks, 3);

    // Verify all 3 nodes report identical commit_index & last_applied via HTTP status
    let st1: Value = client
        .get(format!("{url1}/admin/v1/cluster/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let st2: Value = client
        .get(format!("{url2}/admin/v1/cluster/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let st3: Value = client
        .get(format!("{url3}/admin/v1/cluster/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st1["commit_index"], 2);
    assert_eq!(st2["commit_index"], 2);
    assert_eq!(st3["commit_index"], 2);
    assert_eq!(st2["last_applied"], 2);
    assert_eq!(st3["last_applied"], 2);

    // 3. Live failover: Node 2 runs election over HTTP -> becomes leader in higher term & replicates record #3
    let elect2: Value = client
        .post(format!("{url2}/admin/v1/cluster/elect"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(elect2["elected"], true);
    assert_eq!(elect2["status"]["role"], "leader");
    assert!(
        elect2["status"]["current_term"].as_u64().unwrap() > st1["current_term"].as_u64().unwrap()
    );

    let log2 = RaftLogStore::new(Arc::clone(&s2.raft_node));
    let r3 = log2
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![make_record(b"k3", br#"{"order":3}"#, 3_000)],
        )
        .await
        .unwrap();
    assert_eq!(r3.first_sequence, 3);
    let _ = s2.raft_node.heartbeat().await.unwrap();

    // Node 3 (follower) has all 3 replicated records applied on its durable EmbeddedLogStore
    let stored = s3
        .raft_node
        .store()
        .read(&stream, 0, 1, 10, 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(stored.len(), 3);
    assert_eq!(stored[2].payload, Bytes::from_static(br#"{"order":3}"#));

    // Isolate one follower while the majority continues accepting durable batches.
    // Reconnect it and compare the complete ordered log, not just the commit index.
    let rounds = std::env::var("CHASKI_SOAK_ROUNDS")
        .map_or(4, |n| n.parse::<u64>().unwrap().clamp(4, 100_000));
    let endpoint = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let unavailable = format!("http://{endpoint}");
    let soak = StreamId::new("default", "soak");
    let started = std::time::Instant::now();
    for batch in 0..rounds {
        if batch % 32 == 0 {
            t2.set_peer(3, &unavailable).await;
        } else if batch % 32 == 3 {
            t2.set_peer(3, &url3).await;
        }
        let records = (0..8)
            .map(|idx| {
                let mut event = make_record(b"id", b"", 1);
                event.payload = Bytes::copy_from_slice(&(batch * 8 + idx).to_le_bytes());
                event
            })
            .collect();
        let receipt = log2
            .append(&soak, 0, FsyncPolicy::Always, records)
            .await
            .unwrap();
        assert_eq!(receipt.first_sequence, batch * 8 + 1);
        if batch == 2 {
            assert_eq!(
                s3.raft_node
                    .store()
                    .read(&soak, 0, 1, 1, 1024)
                    .await
                    .unwrap(),
                [] as [chaski_log::StoredRecord; 0]
            );
        }
    }
    t2.set_peer(3, &url3).await;
    assert_eq!(s2.raft_node.heartbeat().await.unwrap(), 3);
    for server in [&s1, &s2, &s3] {
        let mut cursor = 0u64;
        loop {
            let page = server
                .raft_node
                .store()
                .read(&soak, 0, cursor + 1, 256, 1024 * 1024)
                .await
                .unwrap();
            if page.is_empty() {
                break;
            }
            for event in page {
                assert_eq!(event.sequence, cursor + 1);
                assert_eq!(event.payload.as_ref(), &cursor.to_le_bytes());
                cursor += 1;
            }
        }
        assert_eq!(cursor, rounds * 8);
    }
    eprintln!(
        "Verified {} events across three nodes in {:?}",
        rounds * 8,
        started.elapsed()
    );

    // 4. Follower -> Leader write forwarding: create stream on Leader (Node 2), publish via Follower (Node 3)
    assert_eq!(
        client
            .post(format!("{url2}/admin/v1/streams"))
            .json(&serde_json::json!({
                "namespace": "default",
                "name": "forwarded.orders",
                "partitions": 1,
                "schemaless": true
            }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        201
    );
    let fwd_resp = client
        .post(format!(
            "{url3}/admin/v1/cluster/forward/streams/default/forwarded.orders/events"
        ))
        .json(&serde_json::json!({
            "event_type": "order.forwarded",
            "partition_key": "ord-99",
            "payload": { "order": 99 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(fwd_resp.status().as_u16(), 202);
    assert_eq!(
        fwd_resp
            .headers()
            .get("x-chaski-forwarded-to-leader")
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );
    let fwd_body: Value = fwd_resp.json().await.unwrap();
    assert_eq!(fwd_body["forwarded"], true);
    assert_eq!(fwd_body["leader_id"], 2);

    // Verify event landed on Leader (Node 2) AND replicated via Raft quorum to Follower (Node 3) and Node 1!
    for (node_label, node_url) in [
        ("leader-2", &url2),
        ("follower-3", &url3),
        ("follower-1", &url1),
    ] {
        let node_events: Value = client
            .get(format!(
                "{node_url}/v1/namespaces/default/streams/forwarded.orders/events"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let arr = node_events["events"]
            .as_array()
            .unwrap_or_else(|| panic!("{node_label} missing replicated events: {node_events}"));
        assert_eq!(arr.len(), 1, "{node_label} expected 1 replicated event");
        assert_eq!(
            arr[0]["payload"]["order"], 99,
            "{node_label} payload mismatch"
        );
    }

    // Verify Raft state persisted to disk on all 3 nodes.
    assert!(d1.path().join("raft_state.json").is_file());
    assert!(d2.path().join("raft_state.json").is_file());
    assert!(d3.path().join("raft_state.json").is_file());

    let _ = tx1.send(());
    let _ = tx2.send(());
    let _ = tx3.send(());
    let _ = s1.handle.await;
    let _ = s2.handle.await;
    let _ = s3.handle.await;
}
