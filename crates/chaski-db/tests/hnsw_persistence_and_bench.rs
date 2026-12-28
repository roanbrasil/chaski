#![allow(clippy::unwrap_used, clippy::expect_used, clippy::cast_precision_loss)]

use std::collections::HashSet;
use std::time::Instant;

use chaski_db::{
    ChaskiDb, DistanceMetric, HnswIndex, HybridSearchRequest, UpsertNodeRequest, normalize_l2,
};
use serde_json::json;
use tempfile::tempdir;

fn deterministic_vec(seed: u64, dim: usize) -> Vec<f32> {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(1);
    let mut v = Vec::with_capacity(dim);
    for _ in 0..dim {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let f = ((x & 0xffff) as f32 / 65535.0) * 2.0 - 1.0;
        v.push(f);
    }
    normalize_l2(&v)
}

#[tokio::test]
async fn hnsw_checkpoint_persists_and_accelerates_warm_boot() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("chaskidb.redb");
    let dim = 64;
    let count = 300usize;

    // 1. Populate ChaskiDB & run checkpoint_hnsw()
    let query_vec = deterministic_vec(42, dim);
    let expected_top_id: String;
    {
        let db = ChaskiDb::open(&db_path, None).unwrap();
        for i in 0..count {
            db.upsert_node(UpsertNodeRequest {
                id: format!("n-{i}"),
                namespace: "default".to_owned(),
                kind: "Doc".to_owned(),
                label: format!("Doc {i}"),
                content: format!("Document number {i}"),
                embedding: Some(deterministic_vec(i as u64, dim)),
                properties: json!({ "idx": i }),
                valid_from_ns: None,
                valid_to_ns: None,
            })
            .await
            .unwrap();
        }
        let res = db
            .hybrid_search(HybridSearchRequest {
                namespace: "default".to_owned(),
                query: "Document 42".to_owned(),
                query_embedding: Some(query_vec.clone()),
                metric: DistanceMetric::Cosine,
                kind: None,
                filters: Vec::new(),
                top_k: 5,
                at_time_ns: None,
                mmr_lambda: None,
            })
            .await;
        expected_top_id = res[0].node.id.clone();
        assert_eq!(expected_top_id, "n-42");

        let checkpointed = db.checkpoint_hnsw().await.unwrap();
        assert_eq!(checkpointed, count);
    }

    // 2. Reopen from persisted HNSW snapshot and verify instant boot + identical retrieval
    let t_warm = Instant::now();
    let db2 = ChaskiDb::open(&db_path, None).unwrap();
    let warm_boot_ms = t_warm.elapsed().as_secs_f64() * 1_000.0;

    let res2 = db2
        .hybrid_search(HybridSearchRequest {
            namespace: "default".to_owned(),
            query: "Document 42".to_owned(),
            query_embedding: Some(query_vec),
            metric: DistanceMetric::Cosine,
            kind: None,
            filters: Vec::new(),
            top_k: 5,
            at_time_ns: None,
            mmr_lambda: None,
        })
        .await;
    assert_eq!(res2[0].node.id, expected_top_id);
    eprintln!("[ChaskiDB HNSW Checkpoint] {count} vectors warm-booted in {warm_boot_ms:.2} ms");
}

#[tokio::test]
async fn changes_after_a_checkpoint_are_searched_with_their_own_vectors() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("chaskidb.redb");
    let node = |id: usize, seed: u64| UpsertNodeRequest {
        id: format!("n-{id}"),
        namespace: "default".to_owned(),
        kind: "Doc".to_owned(),
        label: "same".to_owned(),
        content: "same".to_owned(),
        embedding: Some(deterministic_vec(seed, 32)),
        properties: json!({}),
        valid_from_ns: None,
        valid_to_ns: None,
    };
    {
        let db = ChaskiDb::open(&path, None).unwrap();
        for i in 0..200 {
            db.upsert_node(node(i, i as u64)).await.unwrap();
        }
        db.checkpoint_hnsw().await.unwrap();
        // Closed without another checkpoint, as after a crash.
        db.upsert_node(node(7, 1_007)).await.unwrap();
        db.upsert_node(node(200, 200)).await.unwrap();
        assert!(db.delete_node("default", "n-9").await.unwrap());
    }

    let db = ChaskiDb::open(&path, None).unwrap();
    let nearest = async |seed: u64| {
        let found = db
            .hybrid_search(HybridSearchRequest {
                namespace: "default".to_owned(),
                query: String::new(),
                query_embedding: Some(deterministic_vec(seed, 32)),
                metric: DistanceMetric::Cosine,
                kind: None,
                filters: Vec::new(),
                top_k: 1,
                at_time_ns: None,
                mmr_lambda: None,
            })
            .await;
        found[0].node.id.clone()
    };
    assert_eq!(nearest(1_007).await, "n-7", "changed");
    assert_ne!(nearest(7).await, "n-7", "old vector");
    assert_eq!(nearest(200).await, "n-200", "added");
    assert_ne!(nearest(9).await, "n-9", "deleted");
    assert_eq!(nearest(8).await, "n-8", "unchanged");
    // The deleted node is no longer counted, so the next checkpoint drops it.
    assert_eq!(db.checkpoint_hnsw().await.unwrap(), 200);
}

#[test]
fn hnsw_v2_sq8_recall_and_latency_benchmark() {
    let dim = 128;
    let n = 2_000usize;
    let num_queries = 100usize;
    let k = 10usize;

    let mut vectors: Vec<(String, Vec<f32>)> = Vec::with_capacity(n);
    let mut index = HnswIndex::new(16, 64);

    let t_build = Instant::now();
    for i in 0..n {
        let key = format!("v-{i}");
        let v = deterministic_vec(i as u64 + 100, dim);
        index.upsert(key.clone(), v.clone());
        vectors.push((key, v));
    }
    let build_ms = t_build.elapsed().as_secs_f64() * 1_000.0;

    // Evaluate Recall@10 & p50/p99 query latency
    let mut latencies_us = Vec::with_capacity(num_queries);
    let mut recall_sum = 0.0_f64;

    for q_idx in 0..num_queries {
        let q = deterministic_vec(100_000 + q_idx as u64, dim);
        let t0 = Instant::now();
        let hits = index.search(&q, k, 64, DistanceMetric::Cosine);
        latencies_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);

        // Exact brute-force top-K ground truth
        let mut exact: Vec<(&str, f32)> = vectors
            .iter()
            .map(|(id, v)| (id.as_str(), DistanceMetric::Cosine.similarity(&q, v)))
            .collect();
        exact.sort_by(|a, b| b.1.total_cmp(&a.1));
        let truth: HashSet<&str> = exact.iter().take(k).map(|(id, _)| *id).collect();
        let found = hits
            .iter()
            .filter(|(id, _)| truth.contains(id.as_str()))
            .count();
        recall_sum += found as f64 / k as f64;
    }

    latencies_us.sort_by(f64::total_cmp);
    let p50_us = latencies_us[num_queries / 2];
    let p99_us = latencies_us[(num_queries * 99) / 100];
    let avg_recall = recall_sum / num_queries as f64;
    let qps = 1_000_000.0 / (latencies_us.iter().sum::<f64>() / num_queries as f64);

    eprintln!(
        "[HNSW v2 SQ8 Bench] N={n} dim={dim} | build={build_ms:.1}ms | p50={p50_us:.1}us | p99={p99_us:.1}us | QPS={qps:.0} | Recall@{k}={:.1}%",
        avg_recall * 100.0
    );
    assert!(
        avg_recall >= 0.70,
        "expected Recall@{k} >= 70%, got {:.1}%",
        avg_recall * 100.0
    );
}
