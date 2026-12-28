//! Pure-Rust **HNSW v2** approximate nearest-neighbor index (`#170`).
//!
//! Includes production-grade vector retrieval optimizations with zero external dependencies:
//! - **Algorithm 4 Diversity Pruning** during neighbor selection to bridge distant clusters.
//! - **Pre-Normalized Unit Vectors** for `Cosine` metric (pure dot product, zero `sqrt` per comparison).
//! - **SQ8 Scalar Quantization (`i8`) + Two-Stage `f32` Rescoring** for cache-friendly graph traversal.
//! - **Pre-Filtered HNSW Traversal** (Qdrant/ACORN-style predicate evaluation inside `search_layer`).
//! - **MMR (Maximal Marginal Relevance)** diversity reranking for LLM context packing.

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
    /// Cosine similarity (`dot(unit_a, unit_b)`).
    #[default]
    Cosine,
    /// Raw dot product (`sum(a_i * b_i)`).
    Dot,
    /// Euclidean similarity (`1 / (1 + L2(a, b))`).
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
            Self::Dot => dot_f32(a, b),
            Self::L2 => {
                let dist_sq = l2_sq_f32(a, b);
                1.0 / (1.0 + dist_sq.sqrt())
            }
        }
    }

    /// Computes distance where **lower is better** using pre-normalized unit vectors for `Cosine`.
    #[must_use]
    fn fast_distance(self, raw_a: &[f32], unit_a: &[f32], raw_b: &[f32], unit_b: &[f32]) -> f32 {
        match self {
            Self::Cosine => 1.0 - dot_f32(unit_a, unit_b),
            Self::Dot => -dot_f32(raw_a, raw_b),
            Self::L2 => l2_sq_f32(raw_a, raw_b),
        }
    }
}

#[inline]
fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    let len = a.len().min(b.len());
    let mut sum = 0.0_f32;
    for i in 0..len {
        sum += a[i] * b[i];
    }
    sum
}

#[inline]
fn l2_sq_f32(a: &[f32], b: &[f32]) -> f32 {
    let len = a.len().min(b.len());
    let mut sum = 0.0_f32;
    for i in 0..len {
        let d = a[i] - b[i];
        sum += d * d;
    }
    sum
}

/// Normalizes `v` to unit L2 length (returns zero vector if norm is 0).
#[must_use]
pub fn normalize_l2(v: &[f32]) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm == 0.0 {
        return vec![0.0; v.len()];
    }
    let inv = 1.0 / norm;
    v.iter().map(|x| x * inv).collect()
}

/// Quantizes a unit `f32` vector into symmetric signed `i8` (`SQ8`, 4x smaller working set).
#[must_use]
pub fn quantize_sq8(unit_vec: &[f32]) -> (Vec<i8>, f32) {
    let max_abs = unit_vec.iter().map(|v| v.abs()).fold(0.0_f32, f32::max);
    if max_abs == 0.0 {
        return (vec![0; unit_vec.len()], 1.0);
    }
    let scale = max_abs / 127.0;
    let inv_scale = 127.0 / max_abs;
    let q: Vec<i8> = unit_vec
        .iter()
        .map(|&v| (v * inv_scale).round().clamp(-127.0, 127.0) as i8)
        .collect();
    (q, scale)
}

/// Fast approximate cosine distance between two SQ8-quantized unit vectors.
#[inline]
fn sq8_cosine_distance(qa: &[i8], scale_a: f32, qb: &[i8], scale_b: f32) -> f32 {
    let len = qa.len().min(qb.len());
    let mut acc: i32 = 0;
    for i in 0..len {
        acc += i32::from(qa[i]) * i32::from(qb[i]);
    }
    let sim = (acc as f32) * scale_a * scale_b;
    1.0 - sim
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HnswNode {
    key: String,
    raw_vec: Vec<f32>,
    unit_vec: Vec<f32>,
    sq8_vec: Vec<i8>,
    sq8_scale: f32,
    deleted: bool,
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

/// Pure-Rust HNSW v2 index with Algorithm 4 Diversity Pruning, SQ8 quantization + `f32` rescoring,
/// pre-normalized Cosine vectors, and pre-filtered traversal.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

    /// Returns `true` if `key` is currently indexed and not deleted.
    #[must_use]
    pub fn contains(&self, key: &str) -> bool {
        self.key_to_idx.contains_key(key)
    }

    /// The vector indexed for `key`.
    pub(crate) fn vector(&self, key: &str) -> Option<&[f32]> {
        let node = self.nodes.get(*self.key_to_idx.get(key)?)?;
        Some(&node.raw_vec)
    }

    /// Removes every key for which `keep` is false.
    pub(crate) fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        let gone: Vec<String> = self
            .key_to_idx
            .keys()
            .filter(|key| !keep(key))
            .cloned()
            .collect();
        for key in gone {
            self.remove(&key);
        }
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

    /// Inserts or updates `key` with `vector`, pre-normalizing and SQ8-quantizing for fast traversal.
    pub fn upsert(&mut self, key: String, vector: Vec<f32>) {
        if vector.is_empty() {
            return;
        }
        self.remove(&key);

        let unit_vec = normalize_l2(&vector);
        let (sq8_vec, sq8_scale) = quantize_sq8(&unit_vec);
        let level = self.sample_level();
        let new_idx = self.nodes.len();
        self.nodes.push(HnswNode {
            key: key.clone(),
            raw_vec: vector,
            unit_vec: unit_vec.clone(),
            sq8_vec: sq8_vec.clone(),
            sq8_scale,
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
        let query_raw = self.nodes[new_idx].raw_vec.clone();
        let mut curr_dist = sq8_cosine_distance(
            &sq8_vec,
            sq8_scale,
            &self.nodes[curr_ep].sq8_vec,
            self.nodes[curr_ep].sq8_scale,
        );

        for lc in ((level + 1)..=self.max_level).rev() {
            let (ep, d) = self.greedy_search_layer(
                &query_raw, &unit_vec, &sq8_vec, sq8_scale, curr_ep, curr_dist, lc, metric,
            );
            curr_ep = ep;
            curr_dist = d;
        }

        let top_connect = level.min(self.max_level);
        for lc in (0..=top_connect).rev() {
            let candidates = self.search_layer(
                &query_raw,
                &unit_vec,
                &sq8_vec,
                sq8_scale,
                curr_ep,
                self.ef_construction,
                lc,
                metric,
                None::<&fn(&str) -> bool>,
            );
            let max_links = if lc == 0 { self.m_max0 } else { self.m };
            let neighbors = self.select_neighbors_heuristic(&candidates, new_idx, max_links);

            self.nodes[new_idx].layers[lc].clone_from(&neighbors);
            for &nb in &neighbors {
                if lc < self.nodes[nb].layers.len() {
                    if !self.nodes[nb].layers[lc].contains(&new_idx) {
                        self.nodes[nb].layers[lc].push(new_idx);
                    }
                    if self.nodes[nb].layers[lc].len() > max_links {
                        let nb_unit = self.nodes[nb].unit_vec.clone();
                        let existing: Vec<Candidate> = self.nodes[nb].layers[lc]
                            .iter()
                            .copied()
                            .map(|other| Candidate {
                                idx: other,
                                dist: 1.0 - dot_f32(&nb_unit, &self.nodes[other].unit_vec),
                            })
                            .collect();
                        let pruned = self.select_neighbors_heuristic(&existing, nb, max_links);
                        self.nodes[nb].layers[lc] = pruned;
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

    /// Searches for the `top_k` nearest live keys to `query` using SQ8 traversal + exact `f32` rescoring.
    #[must_use]
    pub fn search(
        &self,
        query: &[f32],
        top_k: usize,
        ef_search: usize,
        metric: DistanceMetric,
    ) -> Vec<(String, f32)> {
        self.search_filtered(query, top_k, ef_search, metric, |_| true)
    }

    /// **Pre-Filtered HNSW Search** (Qdrant/ACORN-style): traverses the full graph so filtered-out
    /// nodes still act as bridges, but only accumulates keys satisfying `predicate`, then performs
    /// exact `f32` two-stage rescoring.
    #[must_use]
    pub fn search_filtered<F>(
        &self,
        query: &[f32],
        top_k: usize,
        ef_search: usize,
        metric: DistanceMetric,
        predicate: F,
    ) -> Vec<(String, f32)>
    where
        F: Fn(&str) -> bool,
    {
        let Some(mut curr_ep) = self.entry_point else {
            return Vec::new();
        };
        if query.is_empty() || top_k == 0 {
            return Vec::new();
        }

        let query_unit = normalize_l2(query);
        let (query_sq8, query_scale) = quantize_sq8(&query_unit);
        let mut curr_dist =
            self.node_traverse_dist(query, &query_unit, &query_sq8, query_scale, curr_ep, metric);

        for lc in (1..=self.max_level).rev() {
            let (ep, d) = self.greedy_search_layer(
                query,
                &query_unit,
                &query_sq8,
                query_scale,
                curr_ep,
                curr_dist,
                lc,
                metric,
            );
            curr_ep = ep;
            curr_dist = d;
        }

        // Over-fetch by 4x for exact f32 two-stage rescoring.
        let ef = ef_search.max(top_k.saturating_mul(4)).max(32);
        let candidates = self.search_layer(
            query,
            &query_unit,
            &query_sq8,
            query_scale,
            curr_ep,
            ef,
            0,
            metric,
            Some(&predicate),
        );

        // Two-stage exact f32 rescoring on filtered candidates.
        let mut results: Vec<(String, f32)> = candidates
            .into_iter()
            .filter_map(|c| {
                let node = self.nodes.get(c.idx)?;
                if node.deleted || !predicate(&node.key) {
                    return None;
                }
                let sim = match metric {
                    DistanceMetric::Cosine => dot_f32(&query_unit, &node.unit_vec),
                    DistanceMetric::Dot | DistanceMetric::L2 => {
                        metric.similarity(query, &node.raw_vec)
                    }
                };
                Some((node.key.clone(), sim))
            })
            .collect();
        results.sort_by(|a, b| b.1.total_cmp(&a.1));
        results.truncate(top_k);
        results
    }

    /// **Algorithm 4 Diversity Pruning** (Malkov & Yashunin 2018):
    /// selects up to `max_links` diverse neighbors such that each chosen neighbor is closer
    /// to the target node than to any already-selected neighbor, bridging separated clusters.
    fn select_neighbors_heuristic(
        &self,
        candidates: &[Candidate],
        exclude_idx: usize,
        max_links: usize,
    ) -> Vec<usize> {
        let mut sorted: Vec<Candidate> = candidates
            .iter()
            .copied()
            .filter(|c| c.idx != exclude_idx && !self.nodes[c.idx].deleted)
            .collect();
        sorted.sort_by(|a, b| a.dist.total_cmp(&b.dist));

        let mut selected: Vec<usize> = Vec::with_capacity(max_links);
        let mut discarded: Vec<usize> = Vec::new();

        for cand in sorted {
            if selected.len() >= max_links {
                break;
            }
            let cand_unit = &self.nodes[cand.idx].unit_vec;
            let closer_to_selected = selected.iter().any(|&sel| {
                let d_inter = 1.0 - dot_f32(cand_unit, &self.nodes[sel].unit_vec);
                d_inter < cand.dist
            });
            if closer_to_selected {
                discarded.push(cand.idx);
            } else {
                selected.push(cand.idx);
            }
        }

        // Keep-pruned-connections fallback to preserve graph connectivity.
        for idx in discarded {
            if selected.len() >= max_links {
                break;
            }
            selected.push(idx);
        }
        selected
    }

    #[inline]
    fn node_traverse_dist(
        &self,
        query_raw: &[f32],
        query_unit: &[f32],
        query_sq8: &[i8],
        query_scale: f32,
        idx: usize,
        metric: DistanceMetric,
    ) -> f32 {
        let node = &self.nodes[idx];
        match metric {
            DistanceMetric::Cosine => {
                sq8_cosine_distance(query_sq8, query_scale, &node.sq8_vec, node.sq8_scale)
            }
            DistanceMetric::Dot | DistanceMetric::L2 => {
                metric.fast_distance(query_raw, query_unit, &node.raw_vec, &node.unit_vec)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn greedy_search_layer(
        &self,
        query_raw: &[f32],
        query_unit: &[f32],
        query_sq8: &[i8],
        query_scale: f32,
        mut curr: usize,
        mut curr_dist: f32,
        layer: usize,
        metric: DistanceMetric,
    ) -> (usize, f32) {
        loop {
            let mut improved = false;
            if let Some(neighbors) = self.nodes[curr].layers.get(layer) {
                for &nb in neighbors {
                    let d = self.node_traverse_dist(
                        query_raw,
                        query_unit,
                        query_sq8,
                        query_scale,
                        nb,
                        metric,
                    );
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

    #[allow(clippy::too_many_arguments)]
    fn search_layer<F>(
        &self,
        query_raw: &[f32],
        query_unit: &[f32],
        query_sq8: &[i8],
        query_scale: f32,
        entry: usize,
        ef: usize,
        layer: usize,
        metric: DistanceMetric,
        predicate: Option<&F>,
    ) -> Vec<Candidate>
    where
        F: Fn(&str) -> bool,
    {
        let mut visited: HashSet<usize> = HashSet::with_capacity(ef * 2);
        let mut candidates: BinaryHeap<MinCand> = BinaryHeap::new();
        let mut results: BinaryHeap<MaxCand> = BinaryHeap::new();

        let d0 =
            self.node_traverse_dist(query_raw, query_unit, query_sq8, query_scale, entry, metric);
        visited.insert(entry);
        let c0 = Candidate {
            dist: d0,
            idx: entry,
        };
        candidates.push(MinCand(c0));
        if !self.nodes[entry].deleted && predicate.is_none_or(|pred| pred(&self.nodes[entry].key)) {
            results.push(MaxCand(c0));
        }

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
                    let d = self.node_traverse_dist(
                        query_raw,
                        query_unit,
                        query_sq8,
                        query_scale,
                        nb,
                        metric,
                    );
                    let worst = results.peek().map_or(f32::INFINITY, |w| w.0.dist);
                    if d < worst || results.len() < ef {
                        let cand = Candidate { dist: d, idx: nb };
                        candidates.push(MinCand(cand));
                        if !self.nodes[nb].deleted
                            && predicate.is_none_or(|pred| pred(&self.nodes[nb].key))
                        {
                            results.push(MaxCand(cand));
                            if results.len() > ef {
                                results.pop();
                            }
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

/// **Maximal Marginal Relevance (MMR)** diversity reranking:
/// iteratively selects items maximizing
/// `lambda * relevance(item) - (1 - lambda) * max_{s in selected} cosine_sim(item, s)`.
///
/// Returns the reordered indices into `items` (up to `top_k`).
#[must_use]
pub fn mmr_select_indices(items: &[(f32, &[f32])], top_k: usize, lambda: f32) -> Vec<usize> {
    if items.is_empty() || top_k == 0 {
        return Vec::new();
    }
    let lam = lambda.clamp(0.0, 1.0);
    let target = top_k.min(items.len());
    let units: Vec<Vec<f32>> = items.iter().map(|(_, v)| normalize_l2(v)).collect();

    let mut selected: Vec<usize> = Vec::with_capacity(target);
    let mut remaining: Vec<usize> = (0..items.len()).collect();

    while selected.len() < target && !remaining.is_empty() {
        let mut best_pos = 0usize;
        let mut best_score = f32::NEG_INFINITY;

        for (pos, &cand_idx) in remaining.iter().enumerate() {
            let rel = items[cand_idx].0;
            let max_sim = selected
                .iter()
                .map(|&sel_idx| dot_f32(&units[cand_idx], &units[sel_idx]))
                .fold(0.0_f32, f32::max);
            let mmr_score = if selected.is_empty() {
                rel
            } else {
                lam * rel - (1.0 - lam) * max_sim
            };
            if mmr_score > best_score {
                best_score = mmr_score;
                best_pos = pos;
            }
        }

        let chosen = remaining.swap_remove(best_pos);
        selected.push(chosen);
    }

    selected
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hnsw_v2_sq8_diversity_and_prefiltered_search_work() {
        let mut index = HnswIndex::default();
        for i in 0..250_u32 {
            let angle = (i as f32) * 0.025;
            let vec = vec![angle.cos(), angle.sin(), (i as f32) * 0.001, 1.0];
            let prefix = if i % 10 == 0 { "vip" } else { "std" };
            index.upsert(format!("{prefix}-{i}"), vec);
        }
        assert_eq!(index.len(), 250);

        let target_angle = 40.0_f32 * 0.025;
        let query = vec![target_angle.cos(), target_angle.sin(), 0.040, 1.0];

        // Exact nearest neighbor via SQ8 traversal + f32 rescoring
        let hits = index.search(&query, 5, 64, DistanceMetric::Cosine);
        assert_eq!(hits[0].0, "vip-40");

        // Pre-filtered search returns only `vip-` keys (10% selectivity)
        let vip_hits = index.search_filtered(&query, 5, 64, DistanceMetric::Cosine, |k| {
            k.starts_with("vip-")
        });
        assert_eq!(vip_hits.len(), 5);
        assert!(vip_hits.iter().all(|(k, _)| k.starts_with("vip-")));
        assert_eq!(vip_hits[0].0, "vip-40");
    }

    #[test]
    fn mmr_prefers_diverse_vectors_over_near_duplicates() {
        let v_a = [1.0_f32, 0.0, 0.0];
        let v_a_dup = [0.999_f32, 0.01, 0.0];
        let v_b = [0.0_f32, 1.0, 0.0];
        let items: Vec<(f32, &[f32])> = vec![(0.95, &v_a), (0.94, &v_a_dup), (0.85, &v_b)];
        // With lambda = 0.5, item 2 (diverse) beats item 1 (near-duplicate of item 0)
        let order = mmr_select_indices(&items, 2, 0.5);
        assert_eq!(order, vec![0, 2]);
    }
}
