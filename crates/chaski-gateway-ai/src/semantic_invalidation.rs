//! Event-Driven Semantic Cache Invalidation & Evidence-Audited Decision Replay (P2 AI-Native).
//!
//! Solves both **explicit** dependency invalidation (a previously cited entity changed) and
//! **implicit** dependency invalidation (a *new* entity appeared inside a query's spatial or
//! semantic scope that did not exist when the cached answer was computed — e.g., a new hotel
//! opening near an airport invalidating a cached top-K nearest-hotels answer).
//!
//! Tracks scientific evaluation metrics (`hits`, `misses`, `explicit_invalidations`,
//! `implicit_invalidations`, `events_ignored`, `tokens_saved`) and records
//! [`DecisionEvidenceRecord`] snapshots for reproducible semantic replay.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

/// Geographic bounding box (WGS-84 degrees) for implicit spatial dependency tracking.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GeoBoundingBox {
    /// Minimum latitude (south).
    pub min_lat: f64,
    /// Maximum latitude (north).
    pub max_lat: f64,
    /// Minimum longitude (west).
    pub min_lon: f64,
    /// Maximum longitude (east).
    pub max_lon: f64,
}

impl GeoBoundingBox {
    /// Returns `true` if `(lat, lon)` falls inside (or on the boundary of) this bounding box.
    #[must_use]
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        lat >= self.min_lat && lat <= self.max_lat && lon >= self.min_lon && lon <= self.max_lon
    }
}

/// Dynamic top-K radial spatial scope (WGS-84 Haversine distance in kilometers).
///
/// Tightens implicit spatial invalidation to the exact distance `R_k` of the k-th ranked
/// result from `(center_lat, center_lon)`, eliminating false invalidations caused by new entities
/// appearing inside a coarse bounding box yet farther than the current k-th entity.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GeoRadiusScope {
    /// Reference point latitude in WGS-84 degrees (e.g. airport latitude).
    pub center_lat: f64,
    /// Reference point longitude in WGS-84 degrees (e.g. airport longitude).
    pub center_lon: f64,
    /// Maximum distance in kilometers (`R_k`) that can affect the cached top-K answer.
    pub radius_km: f64,
}

impl GeoRadiusScope {
    /// Returns `true` if `(lat, lon)` is within `radius_km` of `(center_lat, center_lon)`.
    #[must_use]
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        haversine_km(self.center_lat, self.center_lon, lat, lon) <= self.radius_km
    }
}

fn haversine_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const EARTH_RADIUS_KM: f64 = 6371.0088;
    let d_lat = (lat2 - lat1).to_radians();
    let d_lon = (lon2 - lon1).to_radians();
    let a = (d_lat / 2.0).sin().powi(2)
        + lat1.to_radians().cos() * lat2.to_radians().cos() * (d_lon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).max(0.0).sqrt());
    EARTH_RADIUS_KM * c
}

/// Kind of external knowledge-base mutation event received from the event bus.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KnowledgeChangeKind {
    /// A brand-new entity was created (cannot be in prior explicit dependency lists).
    EntityCreated,
    /// An existing entity's attributes were modified.
    EntityUpdated,
    /// An existing entity was closed, retired, or deleted.
    EntityDeleted,
    /// Governance, ranking, or validation policy changed.
    PolicyChanged,
}

/// Inbound domain event evaluated against cached semantic decisions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeChangeEvent {
    /// Unique event identifier.
    pub event_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Kind of mutation.
    pub kind: KnowledgeChangeKind,
    /// Affected entity ID (e.g. `"poi:hotel-456"`).
    pub entity_id: String,
    /// Changed attribute names (e.g. `["phone"]`, `["category", "coordinates"]`).
    #[serde(default)]
    pub changed_fields: HashSet<String>,
    /// Domain/topic tags (e.g. `["hotel", "montreal-airport"]`).
    #[serde(default)]
    pub topic_tags: HashSet<String>,
    /// Optional geographic coordinate `(lat, lon)` of the entity.
    #[serde(default)]
    pub geo_point: Option<(f64, f64)>,
    /// Optional embedding vector describing the event semantically.
    #[serde(default)]
    pub event_embedding: Option<Vec<f32>>,
    /// Model and revision that produced `event_embedding`.
    #[serde(default)]
    pub embedding_model: Option<String>,
}

/// Cached semantic decision with explicit, implicit (spatial/topic), and field dependencies.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroundedCacheEntry {
    /// Unique cache entry key.
    pub entry_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Canonical query hash (SHA-256).
    pub query_sha256: String,
    /// Query embedding vector.
    pub query_embedding: Vec<f32>,
    /// Model and revision that produced `query_embedding` (e.g. `"bge-m3@r2"`). Vectors are
    /// compared only when both sides declare the same value, or neither declares one.
    #[serde(default)]
    pub embedding_model: Option<String>,
    /// Cached answer / decision payload.
    pub answer: serde_json::Value,
    /// Version of the model that produced this answer. Recorded for replay, never compared.
    pub model_version: String,
    /// Estimated prompt+completion tokens saved per cache hit.
    pub estimated_tokens: u64,
    /// Explicit entity IDs cited while producing this answer.
    #[serde(default)]
    pub entity_deps: HashSet<String>,
    /// Relevant attribute fields (if non-empty, updates touching ONLY unrelated fields like `phone`
    /// do NOT trigger false invalidations).
    #[serde(default)]
    pub relevant_fields: HashSet<String>,
    /// Domain/topic tags for implicit dependency matching.
    #[serde(default)]
    pub topic_tags: HashSet<String>,
    /// Optional spatial scope for implicit `EntityCreated` invalidation (e.g. near airport).
    #[serde(default)]
    pub spatial_scope: Option<GeoBoundingBox>,
    /// Optional tight top-K radial scope (`R_k` km from reference point) to avoid false
    /// invalidations from new entities farther than the current k-th result.
    #[serde(default)]
    pub spatial_radius: Option<GeoRadiusScope>,
    /// Evidence IDs (facts/documents/events) backing this decision.
    #[serde(default)]
    pub evidence_ids: Vec<String>,
    /// Monotonic invalidation epoch when this entry was inserted.
    pub inserted_epoch: u64,
}

/// Outcome of processing a single [`KnowledgeChangeEvent`] against the semantic cache.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvalidationReport {
    /// Entry IDs invalidated because `entity_id` was in their explicit `entity_deps`.
    pub explicit_invalidated: Vec<String>,
    /// Entry IDs invalidated via implicit spatial/semantic/policy impact (e.g. new entity in scope).
    pub implicit_invalidated: Vec<String>,
    /// Number of entries preserved (avoiding false invalidation).
    pub entries_preserved: usize,
}

/// Reproducible decision audit record capturing exact evidence and model version used.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionEvidenceRecord {
    /// Query SHA-256.
    pub query_sha256: String,
    /// Whether the decision was served from cache.
    pub cache_hit: bool,
    /// Matched cache entry ID, if hit.
    pub matched_entry_id: Option<String>,
    /// Cosine similarity score for the matched entry, if hit.
    pub similarity: Option<f32>,
    /// Model version that produced the decision.
    pub model_version: String,
    /// Embedding model declared by the lookup.
    #[serde(default)]
    pub embedding_model: Option<String>,
    /// Evidence IDs grounding the decision.
    pub evidence_ids: Vec<String>,
    /// Cache invalidation epoch at lookup time.
    pub invalidation_epoch: u64,
}

/// Optional grey-zone predicate and multi-agent causal consistency constraints for cache lookup.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LookupOptions {
    /// Model and revision that produced the query vector. Entries of any other model are skipped.
    #[serde(default)]
    pub embedding_model: Option<String>,
    /// Causal fence (TRACE 2026 / MVCC): reject cached entries inserted before this epoch.
    #[serde(default)]
    pub min_causal_epoch: Option<u64>,
    /// Multi-agent vector-clock fence: `entity_id -> min_observed_version`. Any cached entry
    /// depending on an entity whose version at insert time is older than the caller's observed
    /// version is rejected as a stale read.
    #[serde(default)]
    pub observed_entity_versions: HashMap<String, u64>,
    /// Grey-zone verification (Krites / vCache): required topic tags when similarity falls in
    /// `[grey_zone_threshold, similarity_threshold)`.
    #[serde(default)]
    pub required_topic_tags: HashSet<String>,
    /// Grey-zone verification: required entity IDs when similarity falls in the grey zone.
    #[serde(default)]
    pub required_entities: HashSet<String>,
}

/// Aggregate operational & research metrics for event-driven semantic cache invalidation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SemanticInvalidationStats {
    /// Active cached entries.
    pub active_entries: usize,
    /// Semantic cache hits.
    pub hits: u64,
    /// Semantic cache misses.
    pub misses: u64,
    /// Entries invalidated by explicit entity dependency match.
    pub explicit_invalidations: u64,
    /// Entries invalidated by implicit spatial/semantic/policy impact.
    pub implicit_invalidations: u64,
    /// Inbound events that caused zero invalidations (filtered irrelevant changes).
    pub events_ignored: u64,
    /// Cumulative tokens saved via cache hits.
    pub tokens_saved: u64,
    /// Monotonic invalidation epoch.
    pub invalidation_epoch: u64,
    /// Hits rescued from the similarity grey zone via deterministic predicate verification.
    pub grey_zone_verified_hits: u64,
    /// Grey-zone candidates rejected because predicates did not match.
    pub grey_zone_rejections: u64,
    /// Stale reads blocked by multi-agent causal epoch / vector-clock fences.
    pub causal_fence_rejections: u64,
    /// Entries skipped at lookup because another embedding model produced their vector.
    pub embedding_model_rejections: u64,
    /// Current online-adapted cosine similarity threshold.
    pub current_similarity_threshold: f32,
}

/// Event-driven semantic cache supporting explicit + implicit (spatial & semantic) invalidation,
/// grey-zone verification, online threshold adaptation, and multi-agent causal consistency.
#[derive(Debug)]
pub struct EventDrivenSemanticCache {
    entries: RwLock<HashMap<String, GroundedCacheEntry>>,
    entry_entity_versions: RwLock<HashMap<String, HashMap<String, u64>>>,
    entity_versions: RwLock<HashMap<(String, String), u64>>,
    decision_log: RwLock<Vec<DecisionEvidenceRecord>>,
    similarity_threshold: RwLock<f32>,
    grey_zone_threshold: f32,
    implicit_impact_threshold: f32,
    hits: AtomicU64,
    misses: AtomicU64,
    explicit_invalidations: AtomicU64,
    implicit_invalidations: AtomicU64,
    events_ignored: AtomicU64,
    tokens_saved: AtomicU64,
    invalidation_epoch: AtomicU64,
    grey_zone_verified_hits: AtomicU64,
    grey_zone_rejections: AtomicU64,
    causal_fence_rejections: AtomicU64,
    embedding_model_rejections: AtomicU64,
}

impl Default for EventDrivenSemanticCache {
    fn default() -> Self {
        Self::new(0.88, 0.72)
    }
}

impl EventDrivenSemanticCache {
    /// Creates a new [`EventDrivenSemanticCache`] with lookup `similarity_threshold` and
    /// `implicit_impact_threshold` (delta) for semantic event impact estimation.
    #[must_use]
    pub fn new(similarity_threshold: f32, implicit_impact_threshold: f32) -> Self {
        let clamped_sim = similarity_threshold.clamp(0.0, 1.0);
        Self {
            entries: RwLock::new(HashMap::new()),
            entry_entity_versions: RwLock::new(HashMap::new()),
            entity_versions: RwLock::new(HashMap::new()),
            decision_log: RwLock::new(Vec::new()),
            similarity_threshold: RwLock::new(clamped_sim),
            grey_zone_threshold: (clamped_sim - 0.10).max(0.50),
            implicit_impact_threshold: implicit_impact_threshold.clamp(0.0, 1.0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            explicit_invalidations: AtomicU64::new(0),
            implicit_invalidations: AtomicU64::new(0),
            events_ignored: AtomicU64::new(0),
            tokens_saved: AtomicU64::new(0),
            invalidation_epoch: AtomicU64::new(1),
            grey_zone_verified_hits: AtomicU64::new(0),
            grey_zone_rejections: AtomicU64::new(0),
            causal_fence_rejections: AtomicU64::new(0),
            embedding_model_rejections: AtomicU64::new(0),
        }
    }

    /// Computes a deterministic SHA-256 hex digest for a natural-language query.
    #[must_use]
    pub fn hash_query(query: &str) -> String {
        let digest = Sha256::digest(query.trim().as_bytes());
        let mut out = String::with_capacity(64);
        for b in digest {
            use std::fmt::Write as _;
            let _ = write!(out, "{b:02x}");
        }
        out
    }

    /// Stores a grounded decision entry in the cache, snapshotting the current causal vector
    /// clock versions of all referenced `entity_deps`.
    pub async fn insert(&self, mut entry: GroundedCacheEntry) {
        entry.inserted_epoch = self.invalidation_epoch.load(Ordering::Acquire);
        let versions_snapshot = {
            let vguard = self.entity_versions.read().await;
            let mut snap = HashMap::with_capacity(entry.entity_deps.len());
            for eid in &entry.entity_deps {
                let ver = vguard
                    .get(&(entry.namespace.clone(), eid.clone()))
                    .copied()
                    .unwrap_or(0);
                snap.insert(eid.clone(), ver);
            }
            snap
        };
        let entry_id = entry.entry_id.clone();
        self.entries.write().await.insert(entry_id.clone(), entry);
        self.entry_entity_versions
            .write()
            .await
            .insert(entry_id, versions_snapshot);
    }

    /// Returns the current causal version of `(namespace, entity_id)` in the multi-agent
    /// vector clock.
    pub async fn entity_version(&self, namespace: &str, entity_id: &str) -> u64 {
        self.entity_versions
            .read()
            .await
            .get(&(namespace.to_owned(), entity_id.to_owned()))
            .copied()
            .unwrap_or(0)
    }

    /// Online threshold adaptation (INFOCOM 2025): adjusts `similarity_threshold` based on
    /// observed cache-hit correctness to minimize `J = C_r N_r + C_e N_e + C_m`.
    pub async fn report_feedback(&self, hit_was_correct: bool) -> f32 {
        let mut thresh = self.similarity_threshold.write().await;
        if hit_was_correct {
            *thresh = (*thresh - 0.005).max(0.80);
        } else {
            *thresh = (*thresh + 0.02).min(0.98);
        }
        *thresh
    }

    /// Looks up the highest-similarity valid cached decision in `namespace` and records a
    /// reproducible [`DecisionEvidenceRecord`].
    pub async fn lookup(
        &self,
        namespace: &str,
        query: &str,
        query_embedding: &[f32],
    ) -> Option<(GroundedCacheEntry, f32)> {
        self.lookup_with_options(namespace, query, query_embedding, &LookupOptions::default())
            .await
    }

    /// Looks up a cached decision enforcing multi-agent causal fences (`min_causal_epoch`,
    /// `observed_entity_versions`) and grey-zone predicate verification (Krites / vCache).
    pub async fn lookup_with_options(
        &self,
        namespace: &str,
        query: &str,
        query_embedding: &[f32],
        opts: &LookupOptions,
    ) -> Option<(GroundedCacheEntry, f32)> {
        let query_sha256 = Self::hash_query(query);
        let epoch = self.invalidation_epoch.load(Ordering::Acquire);
        let sim_threshold = *self.similarity_threshold.read().await;

        let best = {
            let guard = self.entries.read().await;
            let ver_guard = self.entry_entity_versions.read().await;
            let mut top: Option<(GroundedCacheEntry, f32)> = None;
            for entry in guard.values() {
                if entry.namespace != namespace {
                    continue;
                }
                // Cosine similarity has no meaning across embedding spaces.
                if entry.embedding_model != opts.embedding_model {
                    self.embedding_model_rejections
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                // 1. Multi-agent causal epoch fence (TRACE 2026 / MVCC).
                if opts
                    .min_causal_epoch
                    .is_some_and(|min_ep| entry.inserted_epoch < min_ep)
                {
                    self.causal_fence_rejections.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                // 2. Multi-agent entity vector-clock fence.
                if !opts.observed_entity_versions.is_empty() {
                    let entry_vers = ver_guard.get(&entry.entry_id);
                    let stale_entity = opts.observed_entity_versions.iter().any(|(eid, &obs_v)| {
                        entry.entity_deps.contains(eid)
                            && entry_vers.and_then(|m| m.get(eid)).copied().unwrap_or(0) < obs_v
                    });
                    if stale_entity {
                        self.causal_fence_rejections.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                }

                let sim = cosine_similarity(query_embedding, &entry.query_embedding);
                let eligible = if sim >= sim_threshold {
                    true
                } else if sim >= self.grey_zone_threshold
                    && (!opts.required_topic_tags.is_empty() || !opts.required_entities.is_empty())
                {
                    // Grey-zone verification (Krites / vCache): require deterministic predicate match.
                    let topics_ok = opts
                        .required_topic_tags
                        .iter()
                        .all(|t| entry.topic_tags.contains(t));
                    let entities_ok = opts
                        .required_entities
                        .iter()
                        .all(|e| entry.entity_deps.contains(e));
                    if topics_ok && entities_ok {
                        self.grey_zone_verified_hits.fetch_add(1, Ordering::Relaxed);
                        true
                    } else {
                        self.grey_zone_rejections.fetch_add(1, Ordering::Relaxed);
                        false
                    }
                } else {
                    false
                };

                if eligible && top.as_ref().is_none_or(|(_, best_sim)| sim > *best_sim) {
                    top = Some((entry.clone(), sim));
                }
            }
            top
        };

        if let Some((ref matched, sim)) = best {
            self.hits.fetch_add(1, Ordering::Relaxed);
            self.tokens_saved
                .fetch_add(matched.estimated_tokens, Ordering::Relaxed);
            self.record_decision(DecisionEvidenceRecord {
                query_sha256,
                cache_hit: true,
                matched_entry_id: Some(matched.entry_id.clone()),
                similarity: Some(sim),
                model_version: matched.model_version.clone(),
                embedding_model: opts.embedding_model.clone(),
                evidence_ids: matched.evidence_ids.clone(),
                invalidation_epoch: epoch,
            })
            .await;
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            self.record_decision(DecisionEvidenceRecord {
                query_sha256,
                cache_hit: false,
                matched_entry_id: None,
                similarity: None,
                model_version: String::new(),
                embedding_model: opts.embedding_model.clone(),
                evidence_ids: Vec::new(),
                invalidation_epoch: epoch,
            })
            .await;
        }
        best
    }

    /// Evaluates an inbound [`KnowledgeChangeEvent`] and selectively invalidates only impacted
    /// cached entries (explicit entity match OR implicit spatial/topic/semantic/policy impact).
    pub async fn on_knowledge_event(&self, event: &KnowledgeChangeEvent) -> InvalidationReport {
        let mut report = InvalidationReport::default();
        let mut to_remove = Vec::new();

        {
            let guard = self.entries.read().await;
            for (id, entry) in guard.iter() {
                if entry.namespace != event.namespace {
                    report.entries_preserved += 1;
                    continue;
                }

                // 1. Explicit entity dependency check (with field-level relevance filtering).
                if entry.entity_deps.contains(&event.entity_id) {
                    let field_relevant = matches!(
                        event.kind,
                        KnowledgeChangeKind::EntityDeleted | KnowledgeChangeKind::PolicyChanged
                    ) || entry.relevant_fields.is_empty()
                        || event.changed_fields.is_empty()
                        || event
                            .changed_fields
                            .iter()
                            .any(|f| entry.relevant_fields.contains(f));
                    if field_relevant {
                        report.explicit_invalidated.push(id.clone());
                        to_remove.push(id.clone());
                    } else {
                        report.entries_preserved += 1;
                    }
                    continue;
                }

                // 2. Implicit dependency check:
                //    - PolicyChanged matching topic tags
                //    - EntityCreated inside spatial_scope (e.g. new hotel opened near airport!)
                //    - High semantic similarity + topic overlap
                let topic_overlap = entry.topic_tags.is_empty()
                    || event.topic_tags.is_empty()
                    || event
                        .topic_tags
                        .iter()
                        .any(|t| entry.topic_tags.contains(t));

                let implicit_hit = match event.kind {
                    KnowledgeChangeKind::PolicyChanged => topic_overlap,
                    KnowledgeChangeKind::EntityCreated => {
                        let has_spatial_constraint =
                            entry.spatial_radius.is_some() || entry.spatial_scope.is_some();
                        let spatial_hit = match event.geo_point {
                            Some((lat, lon)) => {
                                if let Some(radius) = entry.spatial_radius {
                                    radius.contains(lat, lon)
                                } else if let Some(bbox) = entry.spatial_scope {
                                    bbox.contains(lat, lon)
                                } else {
                                    false
                                }
                            }
                            None => false,
                        };
                        // A vector of another model cannot rule out an impact, so the entry goes.
                        let semantic_hit = event.event_embedding.as_deref().is_some_and(|emb| {
                            entry.embedding_model != event.embedding_model
                                || cosine_similarity(emb, &entry.query_embedding)
                                    >= self.implicit_impact_threshold
                        });
                        // If both spatial constraint and geo_point exist, require spatial containment
                        // so a hotel opening in Tokyo (or outside R_k) never invalidates Montreal cache.
                        if has_spatial_constraint && event.geo_point.is_some() {
                            spatial_hit && topic_overlap
                        } else {
                            topic_overlap && semantic_hit
                        }
                    }
                    KnowledgeChangeKind::EntityUpdated | KnowledgeChangeKind::EntityDeleted => {
                        false
                    }
                };

                if implicit_hit {
                    report.implicit_invalidated.push(id.clone());
                    to_remove.push(id.clone());
                } else {
                    report.entries_preserved += 1;
                }
            }
        }

        // Advance multi-agent causal vector clock for this entity.
        {
            let mut vguard = self.entity_versions.write().await;
            let counter = vguard
                .entry((event.namespace.clone(), event.entity_id.clone()))
                .or_insert(0);
            *counter = counter.saturating_add(1);
        }

        if to_remove.is_empty() {
            self.events_ignored.fetch_add(1, Ordering::Relaxed);
        } else {
            let mut guard = self.entries.write().await;
            let mut ver_guard = self.entry_entity_versions.write().await;
            for id in &to_remove {
                guard.remove(id);
                ver_guard.remove(id);
            }
            self.invalidation_epoch.fetch_add(1, Ordering::AcqRel);
            self.explicit_invalidations
                .fetch_add(report.explicit_invalidated.len() as u64, Ordering::Relaxed);
            self.implicit_invalidations
                .fetch_add(report.implicit_invalidated.len() as u64, Ordering::Relaxed);
        }

        report
    }

    /// Returns recent reproducible [`DecisionEvidenceRecord`] entries (newest last).
    pub async fn decision_audit_log(&self) -> Vec<DecisionEvidenceRecord> {
        self.decision_log.read().await.clone()
    }

    /// Returns live evaluation metrics for the event-driven semantic cache.
    pub async fn stats(&self) -> SemanticInvalidationStats {
        SemanticInvalidationStats {
            active_entries: self.entries.read().await.len(),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            explicit_invalidations: self.explicit_invalidations.load(Ordering::Relaxed),
            implicit_invalidations: self.implicit_invalidations.load(Ordering::Relaxed),
            events_ignored: self.events_ignored.load(Ordering::Relaxed),
            tokens_saved: self.tokens_saved.load(Ordering::Relaxed),
            invalidation_epoch: self.invalidation_epoch.load(Ordering::Acquire),
            grey_zone_verified_hits: self.grey_zone_verified_hits.load(Ordering::Relaxed),
            grey_zone_rejections: self.grey_zone_rejections.load(Ordering::Relaxed),
            causal_fence_rejections: self.causal_fence_rejections.load(Ordering::Relaxed),
            embedding_model_rejections: self.embedding_model_rejections.load(Ordering::Relaxed),
            current_similarity_threshold: *self.similarity_threshold.read().await,
        }
    }

    async fn record_decision(&self, rec: DecisionEvidenceRecord) {
        let mut log = self.decision_log.write().await;
        if log.len() >= 1000 {
            log.remove(0);
        }
        log.push(rec);
    }
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let mut dot = 0.0f32;
    let mut na = 0.0f32;
    let mut nb = 0.0f32;
    for (&x, &y) in a.iter().zip(b.iter()) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom == 0.0 { 0.0 } else { dot / denom }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn montreal_airport_new_hotel_implicit_invalidation_and_zero_false_invalidations() {
        let cache = EventDrivenSemanticCache::default();
        let montreal_bbox = GeoBoundingBox {
            min_lat: 45.40,
            max_lat: 45.55,
            min_lon: -73.85,
            max_lon: -73.65,
        };

        // Cached answer: "Top 3 four-star hotels near Montreal Airport (YUL)"
        cache
            .insert(GroundedCacheEntry {
                entry_id: "cache-yul-hotels".to_owned(),
                namespace: "default".to_owned(),
                query_sha256: EventDrivenSemanticCache::hash_query(
                    "top 3 four-star hotels near Montreal Airport",
                ),
                query_embedding: vec![1.0, 0.0, 0.0],
                answer: json!({ "hotels": ["hotel-a", "hotel-b", "hotel-c"] }),
                model_version: "bge-m3+gpt-4o-2026".to_owned(),
                embedding_model: None,
                estimated_tokens: 1800,
                entity_deps: HashSet::from([
                    "poi:hotel-a".to_owned(),
                    "poi:hotel-b".to_owned(),
                    "poi:hotel-c".to_owned(),
                ]),
                relevant_fields: HashSet::from([
                    "category".to_owned(),
                    "coordinates".to_owned(),
                    "status".to_owned(),
                ]),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                spatial_scope: Some(montreal_bbox),
                spatial_radius: None,
                evidence_ids: vec!["ev-osm-1".to_owned(), "ev-osm-2".to_owned()],
                inserted_epoch: 0,
            })
            .await;

        // 1. Paraphrased query hits cache and saves 1,800 tokens
        let hit = cache
            .lookup(
                "default",
                "nearest 4-star hotels to YUL",
                &[0.99, 0.05, 0.0],
            )
            .await;
        assert!(hit.is_some());

        // 2. Irrelevant phone update on hotel-a -> MUST NOT invalidate (0 false invalidations)
        let r_phone = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-1".to_owned(),
                namespace: "default".to_owned(),
                kind: KnowledgeChangeKind::EntityUpdated,
                entity_id: "poi:hotel-a".to_owned(),
                changed_fields: HashSet::from(["phone".to_owned()]),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: Some((45.47, -73.74)),
                event_embedding: None,
                embedding_model: None,
            })
            .await;
        assert_eq!(r_phone.explicit_invalidated, Vec::<String>::new());
        assert_eq!(r_phone.implicit_invalidated, Vec::<String>::new());
        assert_eq!(r_phone.entries_preserved, 1);

        // 3. New hotel opens in Tokyo (outside Montreal bbox) -> MUST NOT invalidate
        let r_tokyo = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-2".to_owned(),
                namespace: "default".to_owned(),
                kind: KnowledgeChangeKind::EntityCreated,
                entity_id: "poi:hotel-tokyo-new".to_owned(),
                changed_fields: HashSet::new(),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: Some((35.68, 139.76)),
                event_embedding: Some(vec![1.0, 0.0, 0.0]),
                embedding_model: None,
            })
            .await;
        assert_eq!(r_tokyo.implicit_invalidated, Vec::<String>::new());
        assert_eq!(r_tokyo.entries_preserved, 1);

        // 4. New hotel opens near Montreal Airport (inside bbox, NEVER in entity_deps!) ->
        //    MUST implicitly invalidate `cache-yul-hotels`!
        let r_yul_new = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-3".to_owned(),
                namespace: "default".to_owned(),
                kind: KnowledgeChangeKind::EntityCreated,
                entity_id: "poi:hotel-yul-new".to_owned(),
                changed_fields: HashSet::new(),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: Some((45.468, -73.745)),
                event_embedding: Some(vec![0.95, 0.1, 0.0]),
                embedding_model: None,
            })
            .await;
        assert_eq!(r_yul_new.implicit_invalidated, vec!["cache-yul-hotels"]);

        // 5. Subsequent lookup misses cleanly instead of serving stale hotel ranking
        assert!(
            cache
                .lookup(
                    "default",
                    "nearest 4-star hotels to YUL",
                    &[0.99, 0.05, 0.0]
                )
                .await
                .is_none()
        );

        let stats = cache.stats().await;
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.implicit_invalidations, 1);
        assert_eq!(stats.events_ignored, 2);
        assert_eq!(stats.tokens_saved, 1800);
        assert_eq!(cache.decision_audit_log().await.len(), 2);
    }

    #[tokio::test]
    async fn explicit_delete_policy_change_and_namespace_isolation() {
        let cache = EventDrivenSemanticCache::default();

        for (id, ns) in [("c-a", "tenant-a"), ("c-b", "tenant-b")] {
            cache
                .insert(GroundedCacheEntry {
                    entry_id: id.to_owned(),
                    namespace: ns.to_owned(),
                    query_sha256: EventDrivenSemanticCache::hash_query("q"),
                    query_embedding: vec![1.0, 0.0],
                    answer: json!({ "ok": true }),
                    model_version: "v1".to_owned(),
                    embedding_model: None,
                    estimated_tokens: 500,
                    entity_deps: HashSet::from(["poi:1".to_owned()]),
                    relevant_fields: HashSet::from(["status".to_owned()]),
                    topic_tags: HashSet::from(["hotel".to_owned()]),
                    spatial_scope: None,
                    spatial_radius: None,
                    evidence_ids: vec!["ev-1".to_owned()],
                    inserted_epoch: 0,
                })
                .await;
        }

        // Deleting poi:1 in tenant-a must NOT invalidate tenant-b.
        let r_del = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-del".to_owned(),
                namespace: "tenant-a".to_owned(),
                kind: KnowledgeChangeKind::EntityDeleted,
                entity_id: "poi:1".to_owned(),
                changed_fields: HashSet::new(),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: None,
                event_embedding: None,
                embedding_model: None,
            })
            .await;
        assert_eq!(r_del.explicit_invalidated, vec!["c-a"]);
        assert_eq!(r_del.entries_preserved, 1);

        // PolicyChanged on topic "hotel" in tenant-b invalidates c-b implicitly.
        let r_pol = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-pol".to_owned(),
                namespace: "tenant-b".to_owned(),
                kind: KnowledgeChangeKind::PolicyChanged,
                entity_id: "policy:hotel-ranking-v2".to_owned(),
                changed_fields: HashSet::new(),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: None,
                event_embedding: None,
                embedding_model: None,
            })
            .await;
        assert_eq!(r_pol.implicit_invalidated, vec!["c-b"]);
        assert_eq!(r_pol.entries_preserved, 0);
    }

    #[tokio::test]
    async fn dynamic_top_k_radius_eliminates_false_spatial_invalidations() {
        let cache = EventDrivenSemanticCache::default();
        // Tight R_k = 0.8 km around Montreal Airport YUL (45.4706, -73.7408).
        cache
            .insert(GroundedCacheEntry {
                entry_id: "cache-yul-rk".to_owned(),
                namespace: "default".to_owned(),
                query_sha256: EventDrivenSemanticCache::hash_query("top 3 hotels YUL"),
                query_embedding: vec![1.0, 0.0, 0.0],
                answer: json!({ "hotels": ["h1", "h2", "h3"] }),
                model_version: "bge-m3+gpt-4o-2026".to_owned(),
                embedding_model: None,
                estimated_tokens: 1800,
                entity_deps: HashSet::from(["h1".to_owned(), "h2".to_owned(), "h3".to_owned()]),
                relevant_fields: HashSet::from(["category".to_owned(), "coordinates".to_owned()]),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                spatial_scope: None,
                spatial_radius: Some(GeoRadiusScope {
                    center_lat: 45.4706,
                    center_lon: -73.7408,
                    radius_km: 0.8,
                }),
                evidence_ids: vec!["ev-rk".to_owned()],
                inserted_epoch: 0,
            })
            .await;

        // New hotel in Montreal (~2.5 km from YUL -> outside R_k = 0.8 km) -> MUST NOT invalidate!
        let r_far = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-far".to_owned(),
                namespace: "default".to_owned(),
                kind: KnowledgeChangeKind::EntityCreated,
                entity_id: "poi:hotel-montreal-far".to_owned(),
                changed_fields: HashSet::new(),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: Some((45.493, -73.7408)),
                event_embedding: Some(vec![1.0, 0.0, 0.0]),
                embedding_model: None,
            })
            .await;
        assert_eq!(r_far.implicit_invalidated, Vec::<String>::new());
        assert_eq!(r_far.entries_preserved, 1);

        // New hotel ~0.3 km from YUL (inside R_k = 0.8 km) -> MUST invalidate!
        let r_near = cache
            .on_knowledge_event(&KnowledgeChangeEvent {
                event_id: "e-near".to_owned(),
                namespace: "default".to_owned(),
                kind: KnowledgeChangeKind::EntityCreated,
                entity_id: "poi:hotel-yul-terminal".to_owned(),
                changed_fields: HashSet::new(),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                geo_point: Some((45.473, -73.7408)),
                event_embedding: Some(vec![1.0, 0.0, 0.0]),
                embedding_model: None,
            })
            .await;
        assert_eq!(r_near.implicit_invalidated, vec!["cache-yul-rk"]);
    }

    #[tokio::test]
    async fn grey_zone_verification_online_adaptation_and_causal_vector_clock() {
        let cache = EventDrivenSemanticCache::default();
        cache
            .insert(GroundedCacheEntry {
                entry_id: "cache-causal".to_owned(),
                namespace: "default".to_owned(),
                query_sha256: EventDrivenSemanticCache::hash_query("hotel-a status"),
                query_embedding: vec![1.0, 0.0, 0.0],
                answer: json!({ "open": true }),
                model_version: "v1".to_owned(),
                embedding_model: None,
                estimated_tokens: 900,
                entity_deps: HashSet::from(["poi:hotel-a".to_owned()]),
                relevant_fields: HashSet::from(["status".to_owned()]),
                topic_tags: HashSet::from(["hotel".to_owned()]),
                spatial_scope: None,
                spatial_radius: None,
                evidence_ids: vec!["ev-1".to_owned()],
                inserted_epoch: 0,
            })
            .await;

        // 1. Grey-zone vector (~0.832, between 0.78 and 0.88):
        //    - Fails when required_entities does NOT match
        let rej = cache
            .lookup_with_options(
                "default",
                "hotel-b status",
                &[0.832, 0.555, 0.0],
                &LookupOptions {
                    required_entities: HashSet::from(["poi:hotel-b".to_owned()]),
                    ..Default::default()
                },
            )
            .await;
        assert!(rej.is_none());

        //    - Rescued when required_entities + topic match!
        let ok = cache
            .lookup_with_options(
                "default",
                "is hotel-a open?",
                &[0.832, 0.555, 0.0],
                &LookupOptions {
                    required_entities: HashSet::from(["poi:hotel-a".to_owned()]),
                    required_topic_tags: HashSet::from(["hotel".to_owned()]),
                    ..Default::default()
                },
            )
            .await;
        assert!(ok.is_some());

        // 2. Multi-agent causal fence: Agent A observed poi:hotel-a at version 1 while cached
        //    entry was snapshotted at version 0 -> stale read MUST be blocked!
        let fenced = cache
            .lookup_with_options(
                "default",
                "hotel-a status",
                &[1.0, 0.0, 0.0],
                &LookupOptions {
                    observed_entity_versions: HashMap::from([("poi:hotel-a".to_owned(), 1)]),
                    ..Default::default()
                },
            )
            .await;
        assert!(fenced.is_none());

        // 3. Online threshold adaptation raises threshold after false hit feedback.
        let raised = cache.report_feedback(false).await;
        assert!(raised > 0.89);

        let stats = cache.stats().await;
        assert_eq!(stats.grey_zone_verified_hits, 1);
        assert_eq!(stats.grey_zone_rejections, 1);
        assert_eq!(stats.causal_fence_rejections, 1);
        assert!((stats.current_similarity_threshold - raised).abs() < 1e-5);
    }
}
