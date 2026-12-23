#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::sync::Arc;

use bytes::Bytes;
use chaski_log::{
    EmbeddedLogStore, FsyncPolicy, InMemoryNodeTransport, InMemoryRaftNetwork, LogError, LogRecord,
    LogStore, RaftLogStore, RaftNode, RaftRole, RaftSequencer, Sequencer, StreamId,
};
use tempfile::tempdir;

async fn build_three_node_cluster() -> (
    Vec<tempfile::TempDir>,
    Arc<InMemoryRaftNetwork>,
    Vec<Arc<RaftNode>>,
) {
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();

    for id in [1u64, 2, 3] {
        let dir = tempdir().unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let transport = Arc::new(InMemoryNodeTransport::new(id, Arc::clone(&network)));
        let node = Arc::new(RaftNode::new(id, vec![1, 2, 3], store, transport));
        network.register(Arc::clone(&node)).await;
        dirs.push(dir);
        nodes.push(node);
    }

    (dirs, network, nodes)
}

#[tokio::test]
async fn three_node_raft_election_replication_failover_split_brain_and_catchup() {
    let (_dirs, network, nodes) = build_three_node_cluster().await;
    let stream = StreamId::new("default", "raft-events");

    // 1. Node 1 wins election in term 1
    assert!(nodes[0].start_election().await);
    assert_eq!(nodes[0].status().await.role, RaftRole::Leader);
    assert_eq!(nodes[0].current_term(), 1);

    // Non-leader rejects writes with NotLeader
    let err = nodes[1]
        .propose_append(
            stream.clone(),
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"k0"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"nope"),
                timestamp_ns: 1,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, LogError::NotLeader { .. }));

    // 2. Append 2 batches via RaftLogStore on Leader (Node 1) -> replicated to all 3 nodes!
    let leader_log = RaftLogStore::new(Arc::clone(&nodes[0]));
    let r1 = leader_log
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"k1"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"msg-1"),
                timestamp_ns: 100,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await
        .unwrap();
    assert_eq!(r1.raft_term, 1);
    assert_eq!(r1.first_sequence, 1);

    // The write is acknowledged at quorum. Followers apply after the next round.
    assert_eq!(nodes[0].heartbeat().await.unwrap(), 3);

    // All 3 nodes applied msg-1 to their durable EmbeddedLogStore
    for node in &nodes {
        let recs = node
            .store()
            .read(&stream, 0, 1, 10, 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].payload, Bytes::from_static(b"msg-1"));
    }

    // 3. Isolate Node 1 (old leader): split-brain write on Node 1 MUST fail with NoQuorum!
    network.isolate(1).await;
    let split = leader_log
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"k-split"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"split-brain"),
                timestamp_ns: 200,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(split, LogError::NoQuorum { acks: 1, needed: 2 }));

    // 4. Node 2 wins failover election in term 2 with quorum (Node 2 + Node 3)
    assert!(nodes[1].start_election().await);
    assert_eq!(nodes[1].status().await.role, RaftRole::Leader);
    assert_eq!(nodes[1].current_term(), 2);

    let new_leader_log = RaftLogStore::new(Arc::clone(&nodes[1]));
    let r2 = new_leader_log
        .append(
            &stream,
            0,
            FsyncPolicy::Os,
            vec![LogRecord {
                key: Bytes::from_static(b"k2"),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"msg-2-after-failover"),
                timestamp_ns: 300,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
        )
        .await
        .unwrap();
    assert_eq!(r2.raft_term, 2);

    // Node 2 and Node 3 both have msg-2; isolated Node 1 does not yet
    assert_eq!(nodes[1].heartbeat().await.unwrap(), 2);
    assert_eq!(
        nodes[2]
            .store()
            .read(&stream, 0, 1, 10, 1024 * 1024)
            .await
            .unwrap()
            .len(),
        2
    );

    // 5. Heal partition -> Node 2 heartbeat forces Node 1 to step down and catch up!
    network.heal(1).await;
    let acks = nodes[1].heartbeat().await.unwrap();
    assert_eq!(acks, 3);

    assert_eq!(nodes[0].status().await.role, RaftRole::Follower);
    assert_eq!(nodes[0].status().await.leader_id, Some(2));
    assert_eq!(nodes[0].current_term(), 2);

    let n1_recs = nodes[0]
        .store()
        .read(&stream, 0, 1, 10, 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(n1_recs.len(), 2);
    assert_eq!(
        n1_recs[1].payload,
        Bytes::from_static(b"msg-2-after-failover")
    );

    // 6. Verify RaftSequencer stamps current Raft term
    let seq = RaftSequencer::new(Arc::clone(&nodes[1]));
    let (term, first_seq) = seq.reserve(&stream, 0, 3);
    assert_eq!(term, 2);
    assert_eq!(first_seq, 1);
}

#[tokio::test]
async fn durable_reopen_keeps_vote_and_does_not_duplicate_committed_data() {
    let dir = tempdir().unwrap();
    let open = |id| {
        RaftNode::new(
            id,
            vec![],
            Arc::new(EmbeddedLogStore::open(dir.path()).unwrap()),
            Arc::new(chaski_log::SingleNodeTransport),
        )
        .recover(dir.path())
    };
    let stream = StreamId::new("default", "durable");
    let node = Arc::new(open(1).await.unwrap());
    assert!(node.start_election().await);
    node.propose_append(
        stream.clone(),
        0,
        FsyncPolicy::Always,
        vec![LogRecord {
            key: Bytes::new(),
            headers: Bytes::new(),
            payload: Bytes::from_static(b"one"),
            timestamp_ns: 1,
            ttl_ms: 0,
            deliver_at_ns: 0,
        }],
    )
    .await
    .unwrap();
    assert_eq!(node.checkpoint().await.unwrap(), 1);
    assert_eq!(node.checkpoint().await.unwrap(), 1);
    node.propose_append(
        stream.clone(),
        0,
        FsyncPolicy::Always,
        vec![LogRecord {
            key: Bytes::new(),
            headers: Bytes::new(),
            payload: Bytes::from_static(b"tail"),
            timestamp_ns: 2,
            ttl_ms: 0,
            deliver_at_ns: 0,
        }],
    )
    .await
    .unwrap();
    drop(node);
    assert!(open(2).await.is_err());
    for _ in 0..2 {
        let node = open(1).await.unwrap();
        let status = node.status().await;
        assert_eq!(
            (
                status.current_term,
                status.commit_index,
                status.last_applied
            ),
            (1, 2, 2)
        );
        let reply = node
            .handle_request_vote(chaski_log::RequestVoteRequest {
                term: 1,
                candidate_id: 2,
                last_log_index: 2,
                last_log_term: 1,
            })
            .await;
        assert!(!reply.vote_granted);
        let records = node.store().read(&stream, 0, 1, 10, 1024).await.unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].payload, Bytes::from_static(b"tail"));
        assert_eq!(records[0].payload, Bytes::from_static(b"one"));
    }
}
