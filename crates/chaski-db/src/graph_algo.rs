//! Graph analytics (Personalized PageRank / HippoRAG, Label Propagation communities),
//! metadata property filter DSL, and overlapping document chunking for `ChaskiDB`.

#![allow(clippy::cast_precision_loss)]

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Comparison operator for structured metadata property filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    /// Strict equality.
    Eq,
    /// Strict inequality.
    Neq,
    /// Numeric greater-than.
    Gt,
    /// Numeric greater-than-or-equal.
    Gte,
    /// Numeric less-than.
    Lt,
    /// Numeric less-than-or-equal.
    Lte,
    /// Case-insensitive substring or array membership.
    Contains,
    /// Value is contained within a JSON array provided in `value`.
    In,
}

/// Declarative predicate applied to a node's `properties` JSON object (supports dot paths).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PropertyFilter {
    /// Dot-separated property path (e.g. `"tier"` or `"sla.limit_usd"`).
    pub field: String,
    /// Comparison operator.
    pub op: FilterOp,
    /// Target JSON value.
    pub value: Value,
}

impl PropertyFilter {
    /// Evaluates this predicate against `properties`.
    #[must_use]
    pub fn matches(&self, properties: &Value) -> bool {
        let Some(actual) = resolve_dot_path(properties, &self.field) else {
            return matches!(self.op, FilterOp::Neq);
        };
        match self.op {
            FilterOp::Eq => actual == &self.value,
            FilterOp::Neq => actual != &self.value,
            FilterOp::Gt => compare_f64(actual, &self.value).is_some_and(|(a, b)| a > b),
            FilterOp::Gte => compare_f64(actual, &self.value).is_some_and(|(a, b)| a >= b),
            FilterOp::Lt => compare_f64(actual, &self.value).is_some_and(|(a, b)| a < b),
            FilterOp::Lte => compare_f64(actual, &self.value).is_some_and(|(a, b)| a <= b),
            FilterOp::Contains => match (actual, &self.value) {
                (Value::String(hay), Value::String(needle)) => hay
                    .to_ascii_lowercase()
                    .contains(&needle.to_ascii_lowercase()),
                (Value::Array(items), target) => items.contains(target),
                _ => false,
            },
            FilterOp::In => self
                .value
                .as_array()
                .is_some_and(|arr| arr.contains(actual)),
        }
    }
}

pub(crate) fn resolve_dot_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut curr = root;
    for seg in path.split('.') {
        curr = curr.get(seg)?;
    }
    Some(curr)
}

fn compare_f64(a: &Value, b: &Value) -> Option<(f64, f64)> {
    Some((a.as_f64()?, b.as_f64()?))
}

/// Evaluates whether `properties` satisfies every filter in `filters`.
#[must_use]
pub fn matches_all_filters(properties: &Value, filters: &[PropertyFilter]) -> bool {
    filters.iter().all(|f| f.matches(properties))
}

/// Computes **Personalized PageRank (PPR)** scores (HippoRAG-style) over an undirected
/// weighted adjacency list given personalized `seed_weights` (node_id -> weight).
///
/// Returns `(node_id -> ppr_score)` after `iterations` power-iteration steps with damping `alpha`.
#[must_use]
pub fn personalized_pagerank<S1: std::hash::BuildHasher, S2: std::hash::BuildHasher>(
    adjacency: &HashMap<String, Vec<(String, f32)>, S1>,
    seed_weights: &HashMap<String, f32, S2>,
    alpha: f32,
    iterations: usize,
) -> HashMap<String, f32> {
    if adjacency.is_empty() || seed_weights.is_empty() {
        return HashMap::new();
    }

    let seed_sum: f32 = seed_weights.values().copied().filter(|w| *w > 0.0).sum();
    if seed_sum <= 0.0 {
        return HashMap::new();
    }

    let mut personalization: HashMap<&str, f32> = HashMap::new();
    for (k, &w) in seed_weights {
        if w > 0.0 && adjacency.contains_key(k.as_str()) {
            personalization.insert(k.as_str(), w / seed_sum);
        }
    }
    if personalization.is_empty() {
        return HashMap::new();
    }

    let damping = alpha.clamp(0.1, 0.99);
    let mut ranks: HashMap<&str, f32> = adjacency
        .keys()
        .map(|id| {
            (
                id.as_str(),
                *personalization.get(id.as_str()).unwrap_or(&0.0),
            )
        })
        .collect();

    let weight_sums: HashMap<&str, f32> = adjacency
        .iter()
        .map(|(id, nbs)| {
            let sum: f32 = nbs.iter().map(|(_, w)| w.max(0.01)).sum();
            (id.as_str(), sum)
        })
        .collect();

    for _ in 0..iterations.clamp(1, 50) {
        let mut next: HashMap<&str, f32> = adjacency
            .keys()
            .map(|id| {
                let p = *personalization.get(id.as_str()).unwrap_or(&0.0);
                (id.as_str(), (1.0 - damping) * p)
            })
            .collect();

        for (src, nbs) in adjacency {
            let src_rank = *ranks.get(src.as_str()).unwrap_or(&0.0);
            if src_rank <= 0.0 {
                continue;
            }
            let w_sum = *weight_sums.get(src.as_str()).unwrap_or(&0.0);
            if w_sum <= 0.0 {
                // Dangling node redistributes mass back to personalization vector.
                for (&seed_id, &p) in &personalization {
                    if let Some(entry) = next.get_mut(seed_id) {
                        *entry += damping * src_rank * p;
                    }
                }
                continue;
            }
            for (dst, w) in nbs {
                if let Some(entry) = next.get_mut(dst.as_str()) {
                    *entry += damping * src_rank * (w.max(0.01) / w_sum);
                }
            }
        }
        ranks = next;
    }

    ranks.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
}

/// Detected graph community produced by Label Propagation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphCommunity {
    /// Stable community identifier (canonical lowest member node ID).
    pub community_id: String,
    /// Member node IDs sorted ascending.
    pub member_ids: Vec<String>,
}

/// Detects densely connected communities via deterministic weighted **Label Propagation**.
#[must_use]
pub fn detect_communities<S: std::hash::BuildHasher>(
    adjacency: &HashMap<String, Vec<(String, f32)>, S>,
    max_iterations: usize,
) -> Vec<GraphCommunity> {
    let mut node_ids: Vec<&str> = adjacency.keys().map(String::as_str).collect();
    node_ids.sort_unstable();

    let mut labels: HashMap<&str, &str> = node_ids.iter().map(|&id| (id, id)).collect();

    for _ in 0..max_iterations.clamp(1, 30) {
        let mut changed = false;
        for &node in &node_ids {
            let Some(nbs) = adjacency.get(node) else {
                continue;
            };
            if nbs.is_empty() {
                continue;
            }
            let mut scores: HashMap<&str, f32> = HashMap::new();
            for (nb, w) in nbs {
                if let Some(&lbl) = labels.get(nb.as_str()) {
                    *scores.entry(lbl).or_insert(0.0) += w.max(0.01);
                }
            }
            if let Some((best_lbl, _)) = scores
                .into_iter()
                .max_by(|a, b| a.1.total_cmp(&b.1).then_with(|| b.0.cmp(a.0)))
                && labels.get(node) != Some(&best_lbl)
            {
                labels.insert(node, best_lbl);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    let mut grouped: HashMap<&str, Vec<String>> = HashMap::new();
    for (node, lbl) in labels {
        grouped.entry(lbl).or_default().push(node.to_owned());
    }

    let mut communities: Vec<GraphCommunity> = grouped
        .into_values()
        .map(|mut members| {
            members.sort();
            let community_id = members.first().cloned().unwrap_or_default();
            GraphCommunity {
                community_id,
                member_ids: members,
            }
        })
        .collect();
    communities.sort_by(|a, b| {
        b.member_ids
            .len()
            .cmp(&a.member_ids.len())
            .then_with(|| a.community_id.cmp(&b.community_id))
    });
    communities
}

/// Splits `text` into overlapping chunks of approximately `chunk_size` characters
/// with `overlap` characters of sliding context, preferring whitespace boundaries.
#[must_use]
pub fn chunk_text(text: &str, chunk_size: usize, overlap: usize) -> Vec<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let size = chunk_size.clamp(64, 16_000);
    let step_overlap = overlap.min(size / 2);

    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() <= size {
        return vec![trimmed.to_owned()];
    }

    let mut chunks = Vec::new();
    let mut start = 0;
    while start < chars.len() {
        let mut end = (start + size).min(chars.len());
        if end < chars.len() {
            // Try to snap backwards to a whitespace boundary for clean splits.
            let min_snap = start + size / 2;
            let mut snap = end;
            while snap > min_snap && !chars[snap - 1].is_whitespace() {
                snap -= 1;
            }
            if snap > min_snap {
                end = snap;
            }
        }
        let piece: String = chars[start..end].iter().collect();
        let cleaned = piece.trim().to_owned();
        if !cleaned.is_empty() {
            chunks.push(cleaned);
        }
        if end >= chars.len() {
            break;
        }
        start = end.saturating_sub(step_overlap);
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn property_filters_evaluate_dot_paths_and_operators() {
        let props = json!({
            "tier": "enterprise",
            "sla": { "limit_usd": 500 },
            "tags": ["billing", "vip"]
        });
        assert!(matches_all_filters(
            &props,
            &[
                PropertyFilter {
                    field: "tier".to_owned(),
                    op: FilterOp::Eq,
                    value: json!("enterprise"),
                },
                PropertyFilter {
                    field: "sla.limit_usd".to_owned(),
                    op: FilterOp::Gte,
                    value: json!(250),
                },
                PropertyFilter {
                    field: "tags".to_owned(),
                    op: FilterOp::Contains,
                    value: json!("vip"),
                },
            ]
        ));
    }

    #[test]
    fn ppr_and_community_detection_work_on_two_clusters() {
        let mut adj: HashMap<String, Vec<(String, f32)>> = HashMap::new();
        // Cluster 1: a-b-c triangle; Cluster 2: x-y
        adj.insert("a".into(), vec![("b".into(), 1.0), ("c".into(), 1.0)]);
        adj.insert("b".into(), vec![("a".into(), 1.0), ("c".into(), 1.0)]);
        adj.insert("c".into(), vec![("a".into(), 1.0), ("b".into(), 1.0)]);
        adj.insert("x".into(), vec![("y".into(), 1.0)]);
        adj.insert("y".into(), vec![("x".into(), 1.0)]);

        let mut seeds = HashMap::new();
        seeds.insert("a".to_owned(), 1.0);
        let ppr = personalized_pagerank(&adj, &seeds, 0.85, 20);
        assert!(ppr["a"] > ppr["b"]);
        assert!(ppr["b"] > ppr["x"]);

        let comms = detect_communities(&adj, 15);
        assert_eq!(comms.len(), 2);
        assert_eq!(comms[0].member_ids, vec!["a", "b", "c"]);
        assert_eq!(comms[1].member_ids, vec!["x", "y"]);
    }

    #[test]
    fn chunk_text_produces_overlapping_chunks() {
        let text = "word ".repeat(60);
        let chunks = chunk_text(&text, 100, 20);
        assert!(chunks.len() >= 3);
    }
}
