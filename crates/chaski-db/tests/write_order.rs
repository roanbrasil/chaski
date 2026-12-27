//! What readers see and what a restart brings back are the same.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use chaski_db::{ChaskiDb, UpsertEdgeRequest, UpsertNodeRequest};
use serde_json::json;

fn node(id: &str, value: usize) -> UpsertNodeRequest {
    serde_json::from_value(json!({"id":id,"content":"hotel","properties":{"value":value}})).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_writes_of_one_record_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("knowledge.redb");
    let db = Arc::new(ChaskiDb::open(&path, None).unwrap());
    for round in 0..50 {
        let id = format!("n{round}");
        db.upsert_node(node(&id, 99)).await.unwrap();
        let mut writers = tokio::task::JoinSet::new();
        for value in 0..16 {
            let (db, id) = (Arc::clone(&db), id.clone());
            writers.spawn(async move {
                if value % 2 == 0 {
                    db.delete_node("default", &id).await.unwrap();
                } else {
                    db.upsert_node(node(&id, value)).await.unwrap();
                }
            });
        }
        writers.join_all().await;
    }
    let mut seen = Vec::new();
    for round in 0..50 {
        let node = db.get_node("default", &format!("n{round}")).await;
        seen.push(node.map(|n| n.properties));
    }
    drop(db);
    let db = ChaskiDb::open(&path, None).unwrap();
    let mut lost = 0;
    for (round, seen) in seen.into_iter().enumerate() {
        let node = db.get_node("default", &format!("n{round}")).await;
        lost += usize::from(node.map(|n| n.properties) != seen);
    }
    assert_eq!(lost, 0, "records changed at the restart");
}

fn edge(id: &str, from: &str, to: &str) -> UpsertEdgeRequest {
    serde_json::from_value(json!({"id":id,"from_id":from,"to_id":to,"relation":"NEAR"})).unwrap()
}

/// Everything a reader can see, and the number of committed changes.
async fn state(db: &ChaskiDb) -> (Vec<String>, u64) {
    let export = db.export_ndjson(Some("default")).await;
    let mut lines: Vec<_> = export.lines().map(str::to_owned).collect();
    lines.sort();
    (lines, db.committed_revision("default").unwrap())
}

#[tokio::test]
async fn changes_of_several_records_are_complete_or_absent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("knowledge.redb");
    let db = ChaskiDb::open(&path, None).unwrap();
    for id in ["a", "b", "c"] {
        db.upsert_node(node(id, 1)).await.unwrap();
    }
    db.upsert_edge(edge("ab", "a", "b")).await.unwrap();
    db.upsert_edge(edge("bc", "b", "c")).await.unwrap();

    // The replacement is refused, so the old edge stays valid.
    let before = state(&db).await;
    let refused = db.supersede_edge("default", "ab", edge("ax", "a", "missing"));
    assert!(refused.await.is_err());
    assert!(db.merge_nodes("default", "b", "missing").await.is_err());
    assert_eq!(state(&db).await, before);

    let done = db.supersede_edge("default", "ab", edge("ac", "a", "c"));
    assert!(done.await.unwrap().superseded_edge.valid_to_ns.is_some());
    let merged = db.merge_nodes("default", "b", "c").await.unwrap();
    assert_eq!(merged.edges_rewired, 2);
    assert!(db.delete_node("default", "a").await.unwrap());
    let after = state(&db).await;
    drop(db);
    let db = ChaskiDb::open(&path, None).unwrap();
    assert_eq!(state(&db).await, after);
}

/// The three nearest hotels with at least four stars.
async fn nearest(db: &ChaskiDb) -> Vec<(u64, String)> {
    let nodes = db.list_nodes("default", None).await;
    let mut found: Vec<_> = nodes
        .iter()
        .filter(|n| n.properties["stars"].as_u64() >= Some(4))
        .map(|n| (n.properties["metres"].as_u64().unwrap(), n.id.clone()))
        .collect();
    found.sort();
    found.truncate(3);
    found
}

fn hotel(id: &str, stars: usize, metres: usize) -> UpsertNodeRequest {
    let properties = json!({"stars":stars,"metres":metres});
    serde_json::from_value(json!({"id":id,"content":"hotel","properties":properties})).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unchanged_revision_means_an_unchanged_answer() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(ChaskiDb::open(&dir.path().join("k.redb"), None).unwrap());
    for (id, metres) in [("a", 1000), ("b", 2000), ("c", 3000)] {
        db.upsert_node(hotel(id, 4, metres)).await.unwrap();
    }
    let revision = db.cache_revision("default").unwrap();
    let cached = nearest(&db).await;

    // The new hotel was not part of the answer, and still changes it.
    db.upsert_node(hotel("d", 5, 500)).await.unwrap();
    assert_ne!(db.cache_revision("default").unwrap(), revision);
    assert_ne!(nearest(&db).await, cached);
    let revision = db.cache_revision("default").unwrap();
    let mut other = hotel("e", 5, 1);
    other.namespace = "elsewhere".into();
    db.upsert_node(other).await.unwrap();
    assert_eq!(db.cache_revision("default").unwrap(), revision);

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..4 {
        let db = Arc::clone(&db);
        writers.spawn(async move {
            for n in 0..40 {
                let id = format!("w{writer}-{}", n % 5);
                if n % 7 == 6 {
                    db.delete_node("default", &id).await.unwrap();
                } else {
                    let new = hotel(&id, 3 + n % 3, (n * 37 + writer * 11) % 900);
                    db.upsert_node(new).await.unwrap();
                }
            }
        });
    }
    let (mut reused, mut cached) = (0, None);
    while !writers.is_empty() {
        while writers.try_join_next().is_some_and(|done| done.is_ok()) {}
        let before = db.cache_revision("default");
        let fresh = nearest(&db).await;
        // `None` means that a writer is busy. Nothing may be reused then.
        if before.is_some() && before == db.cache_revision("default") {
            if let Some((revision, answer)) = &cached
                && *revision == before
            {
                assert_eq!(*answer, fresh);
                reused += 1;
            }
            cached = Some((before, fresh));
        }
        tokio::task::yield_now().await;
    }
    assert!(reused > 0);
    // Four hotels before, one per change after. Deleting an absent one changes nothing.
    assert!(db.committed_revision("default").unwrap() > 100);
}
