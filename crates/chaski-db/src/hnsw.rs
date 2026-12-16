//! Pure-Rust HNSW (Hierarchical Navigable Small World) approximate nearest-neighbor index.
//!
//! Supports `Cosine`, `Dot`, and `L2` distance metrics with $O(\log N)$ search latency,
//! logical deletion, and zero external dependencies.

#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

/// Distance/similarity metric used by the vector index.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DistanceMetric {
    /// Cosine similarity (`1.0 - cosine_sim`, range `[0, 2]`).
    #[default]
    Cosine,
    /// Negative dot product (`-dot(a, b)`).
    Dot,
    /// Squared Euclidean distance (`sum((a_i - b_i)^2)`).
    L2,
}

impl DistanceMetric {
    /// Computes similarity score where **higher is better**.
    #[must_use]
    pub fn similarity(self, a: &[f32], b: &[f32]) -> f32 {
        let len = a.len().min(b.len());
        if len == 0 {
            return 0.0;
        }
        match self {
            Self::Cosine => {
                let mut dot = 0.0_f32;
                let mut na = 0.0_f32;
                let mut nb = 0.0_f32;
                for i in 0..len {
                    dot += a[i] * b[i];
                    na += a[i] * a[i];
                    nb += b[i] * b[i];
                }
                let denom = na.sqrt() * nb.sqrt();
                if denom == 0.0 { 0.0 } else { dot / denom }
            }
            Self::Dot => {
                let mut dot = 0.0_f32;
                for i in 0..len {
                    dot += a[i] * b[i];
                }
                dot
            }
            Self::L2 => {
                let mut dist_sq = 0.0_f32;
                for i in 0..len {
                    let d = a[i] - b[i];
                    dist_sq += d * d;
                }
                1.0 / (1.0 + dist_sq.sqrt())
            }
        }
    }

    /// Computes distance where **lower is better** (used internally by HNSW graph navigation).
    #[must_use]
    pub fn distance(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            Self::Cosine => 1.0 - self.similarity(a, b),
            Self::Dot => -self.similarity(a, b),
            Self::L2 => {
                let len = a.len().min(b.len());
                let mut dist_sq = 0.0_f32;
                for i in 0..len {
                    let d = a[i] - b[i];
                    dist_sq += d * d;
                }
                dist_sq
            }
        }
    }
}

#[derive(Debug, Clone)]
struct HnswNode {
    key: String,
    vector: Vec<f32>,
    deleted: bool,
    /// Adjacency lists per layer (`layers[0]` is the dense base layer).
    layers: Vec<Vec<usize>>,
}

#[derive(Debug, Clone, Copy)]
struct Candidate {
    dist: f32,
    idx: usize,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.idx == other.idx && self.dist.to_bits() == other.dist.to_bits()
    }
}
impl Eq for Candidate {}

/// Min-heap wrapper (smallest distance popped first).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MinCand(Candidate);

impl Ord for MinCand {
    fn cmp(&self, other: &Self) -> Ordering {
        other.0.dist.total_cmp(&self.0.dist)
    }
}
impl PartialOrd for MinCand {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Max-heap wrapper (largest distance popped first).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MaxCand(Candidate);

impl Ord for MaxCand {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.dist.total_cmp(&other.0.dist)
    }
}
impl PartialOrd for MaxCand {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Pure-Rust HNSW index for fast approximate nearest-neighbor search.
#[derive(Debug)]
pub struct HnswIndex {
    m: usize,
    m_max0: usize,
    ef_construction: usize,
    ml: f32,
    entry_point: Option<usize>,
    max_level: usize,
    nodes: Vec<HnswNode>,
    key_to_idx: HashMap<String, usize>,
    rng_state: u64,
}

impl Default for HnswIndex {
    fn default() -> Self {
        Self::new(16, 64)
    }
}

impl HnswIndex {
    /// Creates a new [`HnswIndex`] with neighbor degree `m` and construction beam `ef_construction`.
    #[must_use]
    pub fn new(m: usize, ef_construction: usize) -> Self {
        let m = m.clamp(4, 64);
        Self {
            m,
            m_max0: m * 2,
            ef_construction: ef_construction.max(m),
            ml: 1.0 / (m as f32).ln(),
            entry_point: None,
            max_level: 0,
            nodes: Vec::new(),
            key_to_idx: HashMap::new(),
            rng_state: 0x9e37_79b9_7f4a_7c15,
        }
    }

    /// Returns the number of live (non-deleted) vectors indexed.
    #[must_use]
    pub fn len(&self) -> usize {
        self.key_to_idx.len()
    }

    /// Returns `true` if the index contains no live vectors.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.key_to_idx.is_empty()
    }

    /// Marks an existing key as logically deleted.
    pub fn remove(&mut self, key: &str) -> bool {
        if let Some(idx) = self.key_to_idx.remove(key) {
            if let Some(node) = self.nodes.get_mut(idx) {
                node.deleted = true;
            }
            return true;
        }
        false
    }

    /// Inserts or updates `key` with `vector` using `metric` (defaults to `Cosine` for graph structure).
    pub fn upsert(&mut self, key: String, vector: Vec<f32>) {
        if vector.is_empty() {
            return;
        }
        // Mark any previous version of `key` as deleted.
        self.remove(&key);

        let level = self.sample_level();
        let new_idx = self.nodes.len();
        self.nodes.push(HnswNode {
            key: key.clone(),
            vector,
            deleted: false,
            layers: vec![Vec::new(); level + 1],
        });
        self.key_to_idx.insert(key, new_idx);

        let Some(mut curr_ep) = self.entry_point else {
            self.entry_point = Some(new_idx);
            self.max_level = level;
            return;
        };

        let metric = DistanceMetric::Cosine;
        let query = self.nodes[new_idx].vector.clone();
        let mut curr_dist = metric.distance(&query, &self.nodes[curr_ep].vector);

        // Greedy descent from top layer down to `level + 1`.
        for lc in ((level + 1)..=self.max_level).rev() {
            let (ep, d) = self.greedy_search_layer(&query, curr_ep, curr_dist, lc, metric);
            curr_ep = ep;
            curr_dist = d;
        }

        // Connect neighbors on layers `min(level, max_level) ..= 0`.
        let top_connect = level.min(self.max_level);
        for lc in (0..=top_connect).rev() {
            let candidates = self.search_layer(&query, curr_ep, self.ef_construction, lc, metric);
            let max_links = if lc == 0 { self.m_max0 } else { self.m };
            let neighbors: Vec<usize> = candidates
                .iter()
                .filter(|c| c.idx != new_idx && !self.nodes[c.idx].deleted)
                .take(max_links)
                .map(|c| c.idx)
                .collect();

            self.nodes[new_idx].layers[lc].clone_from(&neighbors);
            for &nb in &neighbors {
                if lc < self.nodes[nb].layers.len() {
                    if !self.nodes[nb].layers[lc].contains(&new_idx) {
                        self.nodes[nb].layers[lc].push(new_idx);
                    }
                    if self.nodes[nb].layers[lc].len() > max_links {
                        let nb_vec = self.nodes[nb].vector.clone();
                        let mut scored: Vec<(usize, f32)> = self.nodes[nb].layers[lc]
                            .iter()
                            .copied()
                            .map(|other| {
                                (other, metric.distance(&nb_vec, &self.nodes[other].vector))
                            })
                            .collect();
                        scored.sort_by(|a, b| a.1.total_cmp(&b.1));
                        scored.truncate(max_links);
                        self.nodes[nb].layers[lc] = scored.into_iter().map(|(i, _)| i).collect();
                    }
                }
            }

            if let Some(best) = candidates.first() {
                curr_ep = best.idx;
            }
        }

        if level > self.max_level {
            self.max_level = level;
            self.entry_point = Some(new_idx);
        }
    }

    /// Searches for the `top_k` nearest live keys to `query` using `metric` and beam `ef_search`.
    /// Returns `(key, similarity_score)` sorted descending by similarity.
    #[must_use]
    pub fn search(
        &self,
        query: &[f32],
        top_k: usize,
        ef_search: usize,
        metric: DistanceMetric,
    ) -> Vec<(String, f32)> {
        let Some(mut curr_ep) = self.entry_point else {
            return Vec::new();
        };
        if query.is_empty() || top_k == 0 {
            return Vec::new();
        }

        let mut curr_dist = metric.distance(query, &self.nodes[curr_ep].vector);
        for lc in (1..=self.max_level).rev() {
            let (ep, d) = self.greedy_search_layer(query, curr_ep, curr_dist, lc, metric);
            curr_ep = ep;
            curr_dist = d;
        }

        let ef = ef_search.max(top_k * 2).max(32);
        let candidates = self.search_layer(query, curr_ep, ef, 0, metric);
        let mut results: Vec<(String, f32)> = candidates
            .into_iter()
            .filter_map(|c| {
                let node = self.nodes.get(c.idx)?;
                if node.deleted {
                    return None;
                }
                let sim = metric.similarity(query, &node.vector);
                Some((node.key.clone(), sim))
            })
            .collect();
        results.sort_by(|a, b| b.1.total_cmp(&a.1));
        results.truncate(top_k);
        results
    }

    fn greedy_search_layer(
        &self,
        query: &[f32],
        mut curr: usize,
        mut curr_dist: f32,
        layer: usize,
        metric: DistanceMetric,
    ) -> (usize, f32) {
        loop {
            let mut improved = false;
            if let Some(neighbors) = self.nodes[curr].layers.get(layer) {
                for &nb in neighbors {
                    let d = metric.distance(query, &self.nodes[nb].vector);
                    if d < curr_dist {
                        curr_dist = d;
                        curr = nb;
                        improved = true;
                    }
                }
            }
            if !improved {
                break;
            }
        }
        (curr, curr_dist)
    }

    fn search_layer(
        &self,
        query: &[f32],
        entry: usize,
        ef: usize,
        layer: usize,
        metric: DistanceMetric,
    ) -> Vec<Candidate> {
        let mut visited: HashSet<usize> = HashSet::with_capacity(ef * 2);
        let mut candidates: BinaryHeap<MinCand> = BinaryHeap::new();
        let mut results: BinaryHeap<MaxCand> = BinaryHeap::new();

        let d0 = metric.distance(query, &self.nodes[entry].vector);
        visited.insert(entry);
        let c0 = Candidate {
            dist: d0,
            idx: entry,
        };
        candidates.push(MinCand(c0));
        results.push(MaxCand(c0));

        while let Some(MinCand(curr)) = candidates.pop() {
            let worst_dist = results.peek().map_or(f32::INFINITY, |w| w.0.dist);
            if curr.dist > worst_dist && results.len() >= ef {
                break;
            }
            if let Some(neighbors) = self.nodes[curr.idx].layers.get(layer) {
                for &nb in neighbors {
                    if !visited.insert(nb) {
                        continue;
                    }
                    let d = metric.distance(query, &self.nodes[nb].vector);
                    let worst = results.peek().map_or(f32::INFINITY, |w| w.0.dist);
                    if d < worst || results.len() < ef {
                        let cand = Candidate { dist: d, idx: nb };
                        candidates.push(MinCand(cand));
                        results.push(MaxCand(cand));
                        if results.len() > ef {
                            results.pop();
                        }
                    }
                }
            }
        }

        let mut out: Vec<Candidate> = results.into_iter().map(|m| m.0).collect();
        out.sort_by(|a, b| a.dist.total_cmp(&b.dist));
        out
    }

    fn sample_level(&mut self) -> usize {
        // Xorshift64* deterministic PRNG (zero external deps).
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        let uniform = ((x.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 40) as f32 / (1u32 << 24) as f32)
            .clamp(1e-6, 0.999_999);
        ((-uniform.ln()) * self.ml).floor().min(12.0) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hnsw_finds_exact_nearest_neighbors_and_handles_deletions() {
        let mut index = HnswIndex::default();
        for i in 0..200_u32 {
            let angle = (i as f32) * 0.0314;
            let vec = vec![angle.cos(), angle.sin(), (i as f32) * 0.001, 1.0];
            index.upsert(format!("doc-{i}"), vec);
        }
        assert_eq!(index.len(), 200);

        let target_angle = 42.0_f32 * 0.0314;
        let query = vec![target_angle.cos(), target_angle.sin(), 0.042, 1.0];
        let hits = index.search(&query, 5, 64, DistanceMetric::Cosine);
        assert_eq!(hits[0].0, "doc-42");

        assert!(index.remove("doc-42"));
        assert_eq!(index.len(), 199);
        let hits_after = index.search(&query, 5, 64, DistanceMetric::Cosine);
        assert_ne!(hits_after[0].0, "doc-42");
    }
}
