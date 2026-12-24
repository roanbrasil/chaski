//! Tests for [`VectorMemoryStore`] hybrid semantic recall, scoping, tags, and TTL expiration.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chaski_agents::{MemorySearchQuery, UpsertMemoryRequest, VectorMemoryStore};
use chaski_core::{RecordStore, RegistryStore, now_ns};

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
        .await
        .unwrap();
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
        .await
        .unwrap();

    // Semantic search finds refund policy first
    let hits = store.search(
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
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].entry.id, "mem-refund-policy");

    // Different agent_id sees 0 results (strict agent isolation)
    let other_agent = store.search(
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
    );
    assert_eq!(other_agent.len(), 0);

    // TTL expiration & pruning
    let future_ns = now_ns() + 10_000_000_000;
    let pruned = store.prune_expired(future_ns).await.unwrap();
    assert_eq!(pruned, 1);
    assert!(store.get("mem-k8s").is_none());
    assert!(store.get("mem-refund-policy").is_some());
}

#[derive(Debug, Default)]
struct Rows {
    rows: Mutex<HashMap<String, Vec<u8>>>,
    broken: AtomicBool,
}

impl Rows {
    fn check(&self) -> Result<(), String> {
        let broken = self.broken.load(Ordering::SeqCst);
        if broken { Err("disk".into()) } else { Ok(()) }
    }
}

impl RegistryStore for Rows {
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.rows.lock().unwrap().get(key).cloned())
    }
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.check()?;
        self.rows.lock().unwrap().insert(key.into(), value.into());
        Ok(())
    }
}

impl RecordStore for Rows {
    fn keys(&self) -> Result<Vec<String>, String> {
        Ok(self.rows.lock().unwrap().keys().cloned().collect())
    }
    fn remove(&self, keys: &[String]) -> Result<(), String> {
        self.check()?;
        self.rows.lock().unwrap().retain(|id, _| !keys.contains(id));
        Ok(())
    }
}

fn memory(id: &str, namespace: &str, content: &str, ttl_ms: Option<u64>) -> UpsertMemoryRequest {
    UpsertMemoryRequest {
        id: Some(id.to_owned()),
        namespace: namespace.to_owned(),
        agent_id: "bot".to_owned(),
        session_id: None,
        content: content.to_owned(),
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        ttl_ms,
    }
}

#[tokio::test]
async fn saved_memories_return_and_a_failed_change_has_no_effect() {
    let rows = Arc::new(Rows::default());
    let store = VectorMemoryStore::open(rows.clone()).unwrap();
    for (id, ttl) in [("kept", None), ("gone", None), ("short", Some(1))] {
        store.upsert(memory(id, "a", "first", ttl)).await.unwrap();
    }
    store.delete("gone").await.unwrap().unwrap();

    rows.broken.store(true, Ordering::SeqCst);
    assert!(store.upsert(memory("kept", "a", "x", None)).await.is_err());
    assert!(store.upsert(memory("new", "a", "x", None)).await.is_err());
    assert!(store.delete("kept").await.is_err());
    assert!(store.get("new").is_none());
    assert_eq!(store.get("kept").unwrap().content, "first");
    rows.broken.store(false, Ordering::SeqCst);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let store = VectorMemoryStore::open(rows.clone()).unwrap();
    assert_eq!(rows.keys().unwrap(), ["kept"]);
    assert_eq!(store.get("kept").unwrap().content, "first");

    rows.write("bad", b"{").unwrap();
    assert!(VectorMemoryStore::open(rows).is_err());
}

#[tokio::test]
async fn an_id_belongs_to_one_agent_and_namespace_while_its_entry_lives() {
    let store = VectorMemoryStore::new();
    store.upsert(memory("m", "a", "one", None)).await.unwrap();
    assert!(store.upsert(memory("m", "b", "two", None)).await.is_err());
    let mut other_agent = memory("m", "a", "two", None);
    other_agent.agent_id = "other".to_owned();
    assert!(store.upsert(other_agent).await.is_err());
    assert_eq!(store.get("m").unwrap().content, "one");
    store
        .upsert(memory("m", "a", "one", Some(1)))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    store.upsert(memory("m", "b", "two", None)).await.unwrap();
    assert_eq!(store.get("m").unwrap().namespace, "b");
}
