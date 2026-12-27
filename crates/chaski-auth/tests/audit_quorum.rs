//! The audit chain of a cluster stays whole when entries get no answer.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use chaski_auth::audit::{AuditChain, AuditEntry};
use chaski_core::Broker;
use chaski_log::{InMemoryNodeTransport, InMemoryRaftNetwork};
use tempfile::tempdir;

async fn append(audit: &AuditChain, reason: &str) -> AuditEntry {
    let event = ("agent", "publish", "default", "orders", "t", "allow");
    let (actor, action, namespace, resource, event_type, outcome) = event;
    audit
        .append(
            actor, action, namespace, resource, event_type, outcome, reason,
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_without_an_answer_does_not_fork_the_chain() {
    let root = tempdir().unwrap();
    let network = Arc::new(InMemoryRaftNetwork::new());
    let mut members = Vec::new();
    for id in [1, 2, 3] {
        let transport = Arc::new(InMemoryNodeTransport::new(id, network.clone()));
        let dir = root.path().join(id.to_string());
        let peers = vec![1, 2, 3];
        let opened = Broker::open_quorum_with(&dir, id, peers, transport, Vec::new()).await;
        let (broker, node) = opened.unwrap();
        network.register(node.clone()).await;
        members.push((broker, node));
    }
    assert!(members[0].1.start_election().await);
    let audit = AuditChain::new(Arc::clone(&members[0].0));
    assert_eq!(append(&audit, "before").await.seq, 1);

    // The leader keeps this entry and stores it as soon as it reaches a majority again.
    network.isolate(2).await;
    network.isolate(3).await;
    assert_eq!(append(&audit, "unanswered").await.seq, 0);
    network.heal(2).await;
    network.heal(3).await;
    for _ in 0..20 {
        assert_ne!(append(&audit, "after").await.seq, 0);
    }

    let report = audit.verify_stored_chain().await.unwrap();
    assert_eq!(report.entries_checked, 22);
    let entries = audit.read_entries(100).await.unwrap();
    assert_eq!(entries[1].reason, "unanswered");
}
