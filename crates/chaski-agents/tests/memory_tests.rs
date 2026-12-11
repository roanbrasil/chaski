//! Tests for [`VectorMemoryStore`] hybrid semantic recall, scoping, tags, and TTL expiration.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use chaski_agents::{MemorySearchQuery, UpsertMemoryRequest, VectorMemoryStore};
use chaski_core::now_ns;

#[tokio::test]
async fn vector_memory_store_semantic_recall_scoping_tags_and_ttl() {
    let store = VectorMemoryStore::new();

    let m1 = store
        .upsert(UpsertMemoryRequest {
            id: Some("mem-refund-policy".to_owned()),
            namespace: "default".to_owned(),
            agent_id: "billing-agent".to_owned(),
            session_id: Some("sess-1".to_owned()),
            content: "Enterprise customers get automatic invoice refunds under $100".to_owned(),
            tags: vec!["policy".to_owned(), "billing".to_owned()],
            metadata: BTreeMap::new(),
            ttl_ms: None,
        })
        .await;
    assert_eq!(m1.id, "mem-refund-policy");

    store
        .upsert(UpsertMemoryRequest {
            id: Some("mem-k8s".to_owned()),
            namespace: "default".to_owned(),
            agent_id: "billing-agent".to_owned(),
            session_id: Some("sess-1".to_owned()),
            content: "Restarting Kubernetes ingress pods resolves 502 gateway timeouts".to_owned(),
            tags: vec!["infra".to_owned()],
            metadata: BTreeMap::new(),
            ttl_ms: Some(1_000), // expires in 1s
        })
        .await;

    // Semantic search finds refund policy first
    let hits = store
        .search(
            &MemorySearchQuery {
                namespace: "default".to_owned(),
                agent_id: Some("billing-agent".to_owned()),
                session_id: Some("sess-1".to_owned()),
                query: "automatic refund for enterprise invoice".to_owned(),
                required_tags: vec!["policy".to_owned()],
                top_k: 3,
                min_similarity: 0.05,
            },
            now_ns(),
        )
        .await;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].entry.id, "mem-refund-policy");

    // Different agent_id sees 0 results (strict agent isolation)
    let other_agent = store
        .search(
            &MemorySearchQuery {
                namespace: "default".to_owned(),
                agent_id: Some("other-agent".to_owned()),
                session_id: None,
                query: "automatic refund".to_owned(),
                required_tags: vec![],
                top_k: 5,
                min_similarity: 0.01,
            },
            now_ns(),
        )
        .await;
    assert_eq!(other_agent.len(), 0);

    // TTL expiration & pruning
    let future_ns = now_ns() + 10_000_000_000;
    let pruned = store.prune_expired(future_ns).await;
    assert_eq!(pruned, 1);
    assert!(store.get("mem-k8s").await.is_none());
    assert!(store.get("mem-refund-policy").await.is_some());
}
