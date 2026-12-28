//! **`ChaskiDB`**: Embedded Hybrid Vector (HNSW) + BM25 + Bi-Temporal Knowledge Graph Database (`#160`).
//!
//! Built directly into the single Chaski binary on top of `redb` with event-sourced audit
//! (`_sys.chaskidb`) and native Prometheus / OpenTelemetry observability:
//! - **Pure-Rust HNSW Vector Index**: $O(\log N)$ approximate nearest-neighbor search with
//!   `cosine`, `dot`, and `l2` metrics.
//! - **Hybrid Vector + BM25 (RRF) + Property Filters**: combines HNSW dense similarity with
//!   lexical BM25 via Reciprocal Rank Fusion and dot-path JSON metadata predicates.
//! - **Bi-Temporal Property Knowledge Graph**: `valid_from_ns`/`valid_to_ns` (event time) +
//!   `ingested_at_ns` (transaction time), automatic fact superseding (`SUPERSEDES`), entity
//!   merging, N-hop traversal, shortest path, Label Propagation communities, and
//!   **Personalized PageRank (HippoRAG)** ranking.
//! - **Document Auto-Chunking Ingest & Portable NDJSON Snapshots**.

#![allow(clippy::doc_markdown)]

pub mod graph_algo;
pub mod hnsw;
pub mod impact;

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Instant;

use chaski_agents::{DEFAULT_VECTOR_DIM, hash_embed};
use chaski_core::{Broker, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tracing::{debug, info};
use uuid::Uuid;

pub use graph_algo::{
    FilterOp, GraphCommunity, PropertyFilter, chunk_text, detect_communities, matches_all_filters,
    personalized_pagerank,
};
pub use hnsw::{DistanceMetric, HnswIndex, mmr_select_indices, normalize_l2, quantize_sq8};

/// System stream recording ChaskiDB mutations & query traces for time-travel & auditability.
pub const CHASKIDB_AUDIT_STREAM: &str = "_sys.chaskidb";

const NODES_TABLE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("chaskidb_nodes");
const EDGES_TABLE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("chaskidb_edges");
const HNSW_TABLE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("chaskidb_hnsw");
const REVISIONS: TableDefinition<'_, &str, u64> = TableDefinition::new("knowledge_revisions");
const RRF_K: f32 = 60.0;

/// Errors returned by [`ChaskiDb`].
#[derive(Debug, Error)]
pub enum DbError {
    /// Invalid input argument.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// Requested node or edge does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// Underlying `redb` persistence error.
    #[error("storage error: {0}")]
    Storage(String),
    /// JSON serialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

/// Result alias for [`ChaskiDb`] operations.
pub type DbResult<T> = Result<T, DbError>;

/// A typed, vector-indexed, bi-temporal entity node inside the ChaskiDB knowledge graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphNode {
    /// Unique node identifier within `namespace`.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Entity type/label (e.g. `"Customer"`, `"Policy"`, `"Document"`, `"Chunk"`, `"Fact"`).
    pub kind: String,
    /// Short human-readable title or name.
    pub label: String,
    /// Full textual content indexed by BM25 and dense vectors.
    pub content: String,
    /// Dense vector embedding (auto-generated via `hash_embed` if omitted).
    #[serde(default)]
    pub embedding: Vec<f32>,
    /// Arbitrary structured properties.
    #[serde(default)]
    pub properties: Value,
    /// Event-time validity start (nanoseconds since epoch).
    pub valid_from_ns: i64,
    /// Optional event-time validity end (`None` means currently valid).
    pub valid_to_ns: Option<i64>,
    /// Transaction-time ingestion timestamp (nanoseconds since epoch).
    #[serde(default)]
    pub ingested_at_ns: i64,
    /// Last update timestamp (nanoseconds since epoch).
    pub updated_at_ns: i64,
}

impl GraphNode {
    fn is_valid_at(&self, at_ns: i64) -> bool {
        self.valid_from_ns <= at_ns && self.valid_to_ns.is_none_or(|end| at_ns < end)
    }
}

/// A typed, weighted, bi-temporal relationship between two nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphEdge {
    /// Unique edge identifier within `namespace`.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Source node ID.
    pub from_id: String,
    /// Target node ID.
    pub to_id: String,
    /// Relationship type (e.g. `"OWNS"`, `"DEPENDS_ON"`, `"SUPERSEDES"`).
    pub relation: String,
    /// Edge weight (defaults to `1.0`).
    pub weight: f32,
    /// Arbitrary structured properties.
    #[serde(default)]
    pub properties: Value,
    /// Event-time validity start (nanoseconds since epoch).
    pub valid_from_ns: i64,
    /// Optional event-time validity end (`None` means currently valid).
    pub valid_to_ns: Option<i64>,
    /// Transaction-time ingestion timestamp (nanoseconds since epoch).
    #[serde(default)]
    pub ingested_at_ns: i64,
    /// Creation/update timestamp (nanoseconds since epoch).
    pub updated_at_ns: i64,
}

impl GraphEdge {
    fn is_valid_at(&self, at_ns: i64) -> bool {
        self.valid_from_ns <= at_ns && self.valid_to_ns.is_none_or(|end| at_ns < end)
    }
}

/// Request to insert or update a [`GraphNode`].
#[derive(Debug, Clone, Deserialize)]
pub struct UpsertNodeRequest {
    /// Optional explicit node ID (`UUIDv7` generated if omitted).
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Entity type/kind (defaults to `"Entity"`).
    #[serde(default = "default_kind")]
    pub kind: String,
    /// Display label.
    #[serde(default)]
    pub label: String,
    /// Text content indexed for BM25 and vector search.
    pub content: String,
    /// Optional precomputed embedding vector.
    #[serde(default)]
    pub embedding: Option<Vec<f32>>,
    /// Arbitrary JSON properties.
    #[serde(default)]
    pub properties: Value,
    /// Optional event-time validity start (defaults to current time).
    #[serde(default)]
    pub valid_from_ns: Option<i64>,
    /// Optional event-time validity end (`None` = valid indefinitely).
    #[serde(default)]
    pub valid_to_ns: Option<i64>,
}

fn default_kind() -> String {
    "Entity".to_owned()
}

/// Request to insert or update a [`GraphEdge`].
#[derive(Debug, Clone, Deserialize)]
pub struct UpsertEdgeRequest {
    /// Optional explicit edge ID (`UUIDv7` generated if omitted).
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source node ID.
    pub from_id: String,
    /// Target node ID.
    pub to_id: String,
    /// Relationship type.
    pub relation: String,
    /// Optional weight (defaults to `1.0`).
    #[serde(default = "default_weight")]
    pub weight: f32,
    /// Arbitrary JSON properties.
    #[serde(default)]
    pub properties: Value,
    /// Optional event-time validity start (defaults to current time).
    #[serde(default)]
    pub valid_from_ns: Option<i64>,
    /// Optional event-time validity end.
    #[serde(default)]
    pub valid_to_ns: Option<i64>,
}

const fn default_weight() -> f32 {
    1.0
}

/// Request to ingest a long document with automatic overlapping chunking & graph linking.
#[derive(Debug, Clone, Deserialize)]
pub struct IngestDocumentRequest {
    /// Optional explicit document node ID.
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Document title/label.
    pub title: String,
    /// Full document text to chunk and index.
    pub text: String,
    /// Target chunk size in characters (defaults to `600`).
    #[serde(default = "default_chunk_size")]
    pub chunk_size: usize,
    /// Overlap between consecutive chunks in characters (defaults to `100`).
    #[serde(default = "default_chunk_overlap")]
    pub chunk_overlap: usize,
    /// Optional metadata properties copied to the document and chunk nodes.
    #[serde(default)]
    pub properties: Value,
}

const fn default_chunk_size() -> usize {
    600
}

const fn default_chunk_overlap() -> usize {
    100
}

/// Summary returned by [`ChaskiDb::ingest_document`].
#[derive(Debug, Clone, Serialize)]
pub struct IngestDocumentResult {
    /// Created parent document node ID.
    pub document_id: String,
    /// Created child chunk node IDs in order.
    pub chunk_ids: Vec<String>,
    /// Number of graph edges created (`PART_OF` + `NEXT_CHUNK`).
    pub edges_created: usize,
}

/// Request for hybrid HNSW dense-vector + BM25 search with Reciprocal Rank Fusion.
#[derive(Debug, Clone, Deserialize)]
pub struct HybridSearchRequest {
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Natural-language query text (used for both BM25 and auto-embedding).
    pub query: String,
    /// Optional caller-supplied query embedding vector.
    #[serde(default)]
    pub query_embedding: Option<Vec<f32>>,
    /// Distance metric (defaults to `cosine`).
    #[serde(default)]
    pub metric: DistanceMetric,
    /// Optional entity kind filter (e.g. `"Policy"`).
    #[serde(default)]
    pub kind: Option<String>,
    /// Optional structured property predicates (`eq`, `gte`, `contains`, `in`, ...).
    #[serde(default)]
    pub filters: Vec<PropertyFilter>,
    /// Maximum results to return (defaults to `5`, clamped to `1..=100`).
    #[serde(default = "default_top_k")]
    pub top_k: usize,
    /// Optional time-travel timestamp (defaults to `now_ns()`).
    #[serde(default)]
    pub at_time_ns: Option<i64>,
    /// Optional MMR diversity parameter (`0.0..=1.0`, e.g. `0.7`). When set, applies
    /// Maximal Marginal Relevance reranking to reduce near-duplicate results.
    #[serde(default)]
    pub mmr_lambda: Option<f32>,
}

const fn default_top_k() -> usize {
    5
}

/// Scored result from hybrid HNSW vector + BM25 search.
#[derive(Debug, Clone, Serialize)]
pub struct HybridSearchHit {
    /// Matched node.
    pub node: GraphNode,
    /// Combined Reciprocal Rank Fusion (RRF) score.
    pub rrf_score: f32,
    /// Dense vector similarity score.
    pub vector_score: f32,
    /// Lexical BM25 score.
    pub bm25_score: f32,
}

/// Graph traversal direction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraverseDirection {
    /// Follow outgoing edges (`from -> to`).
    Outgoing,
    /// Follow incoming edges (`to -> from`).
    Incoming,
    /// Follow edges in both directions.
    #[default]
    Both,
}

/// Request for N-hop BFS subgraph extraction.
#[derive(Debug, Clone, Deserialize)]
pub struct TraverseRequest {
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Starting node IDs.
    pub start_ids: Vec<String>,
    /// Maximum hop depth (defaults to `2`, clamped to `0..=6`).
    #[serde(default = "default_max_hops")]
    pub max_hops: usize,
    /// Traversal direction (defaults to `both`).
    #[serde(default)]
    pub direction: TraverseDirection,
    /// Optional whitelist of edge relation types.
    #[serde(default)]
    pub relations: Vec<String>,
    /// Optional metadata filters applied to visited nodes.
    #[serde(default)]
    pub filters: Vec<PropertyFilter>,
    /// Maximum nodes to include (defaults to `50`).
    #[serde(default = "default_max_nodes")]
    pub max_nodes: usize,
    /// Optional time-travel timestamp (defaults to `now_ns()`).
    #[serde(default)]
    pub at_time_ns: Option<i64>,
}

const fn default_max_hops() -> usize {
    2
}

const fn default_max_nodes() -> usize {
    50
}

/// Extracted connected subgraph.
#[derive(Debug, Clone, Serialize)]
pub struct Subgraph {
    /// Nodes visited (ranked by Personalized PageRank when PPR is enabled).
    pub nodes: Vec<GraphNode>,
    /// Edges connecting the visited nodes.
    pub edges: Vec<GraphEdge>,
}

/// Request for end-to-end Hybrid GraphRAG context compilation.
#[derive(Debug, Clone, Deserialize)]
pub struct GraphRagRequest {
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// User or agent query.
    pub query: String,
    /// Optional precomputed query embedding.
    #[serde(default)]
    pub query_embedding: Option<Vec<f32>>,
    /// Distance metric (defaults to `cosine`).
    #[serde(default)]
    pub metric: DistanceMetric,
    /// Optional metadata property filters for anchor retrieval.
    #[serde(default)]
    pub filters: Vec<PropertyFilter>,
    /// Number of hybrid vector+BM25 anchor nodes (defaults to `3`).
    #[serde(default = "default_rag_top_k")]
    pub top_k: usize,
    /// Graph expansion hops from anchor nodes (defaults to `2`).
    #[serde(default = "default_max_hops")]
    pub max_hops: usize,
    /// Optional relation filter for graph expansion.
    #[serde(default)]
    pub relations: Vec<String>,
    /// When `true` (default), ranks expanded graph nodes using HippoRAG-style Personalized PageRank.
    #[serde(default = "default_true")]
    pub use_ppr: bool,
    /// Optional MMR diversity parameter (`0.0..=1.0`) for anchor retrieval.
    #[serde(default)]
    pub mmr_lambda: Option<f32>,
    /// Approximate token budget for the compiled `context_text` (defaults to `1500`).
    #[serde(default = "default_max_tokens")]
    pub max_tokens: usize,
    /// Optional time-travel timestamp (defaults to `now_ns()`).
    #[serde(default)]
    pub at_time_ns: Option<i64>,
    /// Optional W3C `traceparent` for OpenTelemetry / Causation DAG correlation.
    #[serde(default)]
    pub traceparent: String,
}

const fn default_true() -> bool {
    true
}

const fn default_rag_top_k() -> usize {
    3
}

const fn default_max_tokens() -> usize {
    1_500
}

/// Observability trace attached to every [`GraphRagContext`] response.
#[derive(Debug, Clone, Serialize)]
pub struct QueryTrace {
    /// End-to-end query latency in milliseconds.
    pub latency_ms: f64,
    /// Number of HNSW + BM25 seed hits retrieved.
    pub seed_hits_count: usize,
    /// Whether Personalized PageRank (HippoRAG) reranking was applied.
    pub ppr_enabled: bool,
    /// Number of entities in the expanded subgraph.
    pub expanded_nodes: usize,
    /// Number of relationships in the expanded subgraph.
    pub expanded_edges: usize,
    /// Estimated token count of `context_text`.
    pub estimated_tokens: usize,
    /// Propagated `traceparent`, if provided.
    pub traceparent: String,
}

/// Compiled Hybrid GraphRAG response ready to inject into an LLM prompt.
#[derive(Debug, Clone, Serialize)]
pub struct GraphRagContext {
    /// Anchor hits from hybrid HNSW vector + BM25 search.
    pub seed_hits: Vec<HybridSearchHit>,
    /// Expanded temporal knowledge subgraph around the anchors (PPR-ranked when enabled).
    pub subgraph: Subgraph,
    /// Personalized PageRank scores per node ID (empty if `use_ppr == false`).
    pub ppr_scores: HashMap<String, f32>,
    /// Formatted, token-budgeted context string (`[Entities]` + `[Relationships]`).
    pub context_text: String,
    /// Estimated token count (`~chars / 4`).
    pub estimated_tokens: usize,
    /// Structured observability & latency trace for Grafana / OTel / Langfuse debugging.
    pub trace: QueryTrace,
}

/// Result of superseding an existing temporal edge with a newer fact.
#[derive(Debug, Clone, Serialize)]
pub struct SupersedeResult {
    /// The invalidated historical edge (now with `valid_to_ns` populated).
    pub superseded_edge: GraphEdge,
    /// The newly created replacement edge.
    pub new_edge: GraphEdge,
}

/// Result of merging a duplicate entity node into a canonical target node.
#[derive(Debug, Clone, Serialize)]
pub struct MergeNodesResult {
    /// Canonical surviving node ID.
    pub target_id: String,
    /// Removed duplicate node ID.
    pub merged_source_id: String,
    /// Number of edges rewired onto `target_id`.
    pub edges_rewired: usize,
}

/// Result of restoring a portable NDJSON snapshot into [`ChaskiDb`].
#[derive(Debug, Clone, Serialize)]
pub struct DbRestoreReport {
    /// Nodes restored.
    pub nodes_restored: usize,
    /// Edges restored.
    pub edges_restored: usize,
}

/// Runtime statistics & observability counters for [`ChaskiDb`].
#[derive(Debug, Clone, Serialize)]
pub struct ChaskiDbStats {
    /// Total nodes stored across all namespaces.
    pub total_nodes: usize,
    /// Total edges stored across all namespaces.
    pub total_edges: usize,
    /// Total live vectors indexed in HNSW across all namespaces.
    pub hnsw_vectors: usize,
    /// Distinct namespaces present.
    pub namespaces: Vec<String>,
    /// Cumulative hybrid search queries.
    pub search_queries: u64,
    /// Cumulative traversal queries.
    pub traverse_queries: u64,
    /// Cumulative GraphRAG queries.
    pub graphrag_queries: u64,
    /// Cumulative document ingestions.
    pub documents_ingested: u64,
    /// Cumulative facts superseded.
    pub facts_superseded: u64,
    /// Cumulative RAG tokens compiled.
    pub rag_tokens_served: u64,
    /// Average query latency in milliseconds across search/traverse/graphrag.
    pub avg_query_latency_ms: f64,
}

#[derive(Debug, Default)]
struct DbTelemetry {
    search_queries: AtomicU64,
    traverse_queries: AtomicU64,
    graphrag_queries: AtomicU64,
    documents_ingested: AtomicU64,
    facts_superseded: AtomicU64,
    rag_tokens_served: AtomicU64,
    total_query_us: AtomicU64,
}

#[derive(Debug, Default)]
struct DbMem {
    // Cache validity follows visible state under the same lock as the graph.
    versions: HashMap<String, Uuid>,
    /// Keyed by `(namespace, node_id)`.
    nodes: HashMap<(String, String), GraphNode>,
    /// Keyed by `(namespace, edge_id)`.
    edges: HashMap<(String, String), GraphEdge>,
    /// Per-namespace pure-Rust HNSW vector index.
    hnsw_by_ns: HashMap<String, HnswIndex>,
}

/// Embedded Hybrid Vector (HNSW) + BM25 + Bi-Temporal Knowledge Graph database persisted on `redb`.
pub struct ChaskiDb {
    db: Database,
    /// Held from the first look at the graph until disk and memory both have the change. Without
    /// it, two writers of one record could end in a different order on disk and in memory.
    writes: Mutex<()>,
    boot: Uuid,
    broker: Option<Arc<Broker>>,
    mem: RwLock<DbMem>,
    telemetry: DbTelemetry,
}

/// A record to store, or to remove if there is no value.
struct Write {
    table: TableDefinition<'static, &'static str, &'static [u8]>,
    key: String,
    value: Option<Vec<u8>>,
}

impl Write {
    fn node(node: &GraphNode) -> DbResult<Self> {
        Ok(Self {
            table: NODES_TABLE,
            key: storage_key(&node.namespace, &node.id),
            value: Some(serde_json::to_vec(node)?),
        })
    }

    fn edge(edge: &GraphEdge) -> DbResult<Self> {
        Ok(Self {
            table: EDGES_TABLE,
            key: storage_key(&edge.namespace, &edge.id),
            value: Some(serde_json::to_vec(edge)?),
        })
    }

    fn delete(
        table: TableDefinition<'static, &'static str, &'static [u8]>,
        ns: &str,
        id: &str,
    ) -> Self {
        Self {
            table,
            key: storage_key(ns, id),
            value: None,
        }
    }
}

impl std::fmt::Debug for ChaskiDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChaskiDb")
            .field("has_broker", &self.broker.is_some())
            .finish_non_exhaustive()
    }
}

// The methods stay `async` for their callers. No lock is held across an `await`, so a caller that
// leaves cannot separate a change on disk from the one in memory.
#[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
impl ChaskiDb {
    /// Opens (or creates) a durable [`ChaskiDb`] backed by `redb` at `path` and rebuilds
    /// the in-memory HNSW vector indices and graph structures.
    ///
    /// # Errors
    /// Returns [`DbError::Storage`] if the `redb` database cannot be opened or read.
    pub fn open(path: &Path, broker: Option<Arc<Broker>>) -> DbResult<Self> {
        let db = Database::create(path).map_err(|e| DbError::Storage(e.to_string()))?;

        let write_txn = db
            .begin_write()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            write_txn
                .open_table(REVISIONS)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            let _ = write_txn
                .open_table(NODES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            let _ = write_txn
                .open_table(EDGES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            let _ = write_txn
                .open_table(HNSW_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| DbError::Storage(e.to_string()))?;

        let mut mem = DbMem::default();
        let mut hnsw_restored = 0usize;
        let mut hnsw_rebuilt = 0usize;
        let read_txn = db
            .begin_read()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            // 1. Fast-load persisted HNSW graphs per namespace (avoids O(N log N) rebuild on boot!)
            let hnsw_tbl = read_txn
                .open_table(HNSW_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            for entry in hnsw_tbl
                .iter()
                .map_err(|e| DbError::Storage(e.to_string()))?
            {
                let (ns_key, val) = entry.map_err(|e| DbError::Storage(e.to_string()))?;
                if let Ok(index) = serde_json::from_slice::<HnswIndex>(val.value()) {
                    hnsw_restored += index.len();
                    mem.hnsw_by_ns.insert(ns_key.value().to_owned(), index);
                }
            }

            // 2. Load nodes. The snapshot is as old as the last checkpoint, so nodes that were
            // added or changed since then are indexed again.
            let nodes_tbl = read_txn
                .open_table(NODES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            for entry in nodes_tbl
                .iter()
                .map_err(|e| DbError::Storage(e.to_string()))?
            {
                let (_, val) = entry.map_err(|e| DbError::Storage(e.to_string()))?;
                if let Ok(node) = serde_json::from_slice::<GraphNode>(val.value()) {
                    let idx = mem.hnsw_by_ns.entry(node.namespace.clone()).or_default();
                    if idx.vector(&node.id) != Some(node.embedding.as_slice()) {
                        idx.remove(&node.id);
                        idx.upsert(node.id.clone(), node.embedding.clone());
                        hnsw_rebuilt += 1;
                    }
                    mem.nodes
                        .insert((node.namespace.clone(), node.id.clone()), node);
                }
            }

            // Nodes deleted since the checkpoint are still in it.
            let DbMem {
                nodes, hnsw_by_ns, ..
            } = &mut mem;
            for (ns, index) in hnsw_by_ns {
                index.retain(|id| nodes.contains_key(&(ns.clone(), id.to_owned())));
            }

            let edges_tbl = read_txn
                .open_table(EDGES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            for entry in edges_tbl
                .iter()
                .map_err(|e| DbError::Storage(e.to_string()))?
            {
                let (_, val) = entry.map_err(|e| DbError::Storage(e.to_string()))?;
                if let Ok(edge) = serde_json::from_slice::<GraphEdge>(val.value()) {
                    mem.edges
                        .insert((edge.namespace.clone(), edge.id.clone()), edge);
                }
            }
        }

        info!(
            nodes = mem.nodes.len(),
            edges = mem.edges.len(),
            hnsw_restored,
            hnsw_rebuilt,
            "opened ChaskiDB with HNSW vector indices"
        );

        Ok(Self {
            db,
            writes: Mutex::new(()),
            boot: Uuid::now_v7(),
            broker,
            mem: RwLock::new(mem),
            telemetry: DbTelemetry::default(),
        })
    }

    /// Persists all in-memory HNSW v2 vector indices (graph layers + SQ8/unit vectors) into
    /// `chaskidb.redb` so subsequent restarts boot instantly without rebuilding the HNSW graph.
    ///
    /// Returns the total number of indexed vectors checkpointed.
    ///
    /// # Errors
    /// Returns [`DbError::Storage`] or [`DbError::Serialization`] if persistence fails.
    pub async fn checkpoint_hnsw(&self) -> DbResult<usize> {
        let snapshots: Vec<(String, Vec<u8>, usize)> = {
            let mem = self.mem();
            let mut out = Vec::with_capacity(mem.hnsw_by_ns.len());
            for (ns, index) in &mem.hnsw_by_ns {
                let bytes = serde_json::to_vec(index)?;
                out.push((ns.clone(), bytes, index.len()));
            }
            out
        };

        let mut total_vectors = 0usize;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            let mut tbl = write_txn
                .open_table(HNSW_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            for (ns, bytes, count) in &snapshots {
                tbl.insert(ns.as_str(), bytes.as_slice())
                    .map_err(|e| DbError::Storage(e.to_string()))?;
                total_vectors += count;
            }
        }
        write_txn
            .commit()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        Ok(total_vectors)
    }

    /// Inserts or updates a [`GraphNode`], indexing into HNSW, persisting durably to `redb`,
    /// and emitting an audit event to `_sys.chaskidb`.
    ///
    /// # Errors
    /// Returns [`DbError::InvalidArgument`] if both `label` and `content` are empty,
    /// or [`DbError::Storage`] on persistence failure.
    pub async fn upsert_node(&self, req: UpsertNodeRequest) -> DbResult<GraphNode> {
        if req.content.trim().is_empty() && req.label.trim().is_empty() {
            return Err(DbError::InvalidArgument(
                "node must have non-empty label or content".to_owned(),
            ));
        }

        let ns = normalize_namespace(&req.namespace);
        let id = if req.id.trim().is_empty() {
            format!("node-{}", Uuid::now_v7())
        } else {
            req.id.trim().to_owned()
        };
        let label = if req.label.trim().is_empty() {
            id.clone()
        } else {
            req.label.trim().to_owned()
        };
        let embed_input = format!("{} {} {}", req.kind, label, req.content);
        let embedding = req
            .embedding
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| hash_embed(&embed_input, DEFAULT_VECTOR_DIM));
        let now = now_ns();

        let node = GraphNode {
            id: id.clone(),
            namespace: ns.clone(),
            kind: req.kind,
            label,
            content: req.content,
            embedding: embedding.clone(),
            properties: req.properties,
            valid_from_ns: req.valid_from_ns.unwrap_or(now),
            valid_to_ns: req.valid_to_ns,
            ingested_at_ns: now,
            updated_at_ns: now,
        };

        {
            let _writing = self.start_write();
            self.commit(&[Write::node(&node)?])?;
            let mut guard = self.mem_mut();
            guard
                .hnsw_by_ns
                .entry(ns.clone())
                .or_default()
                .upsert(id.clone(), embedding);
            guard.nodes.insert((ns.clone(), id.clone()), node.clone());
            guard.versions.insert(ns.clone(), Uuid::now_v7());
        }

        self.emit_audit(
            &ns,
            &id,
            "chaskidb.node.upserted",
            "",
            json!({ "id": id, "kind": node.kind, "label": node.label }),
        )
        .await;

        Ok(node)
    }

    /// Retrieves a [`GraphNode`] by `(namespace, id)`.
    pub async fn get_node(&self, namespace: &str, id: &str) -> Option<GraphNode> {
        let ns = normalize_namespace(namespace);
        self.mem().nodes.get(&(ns, id.to_owned())).cloned()
    }

    /// Lists nodes in `namespace`, optionally filtered by `kind`.
    pub async fn list_nodes(&self, namespace: &str, kind: Option<&str>) -> Vec<GraphNode> {
        let ns = normalize_namespace(namespace);
        let mut out: Vec<GraphNode> = self
            .mem()
            .nodes
            .values()
            .filter(|n| n.namespace == ns && kind.is_none_or(|k| n.kind == k))
            .cloned()
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a node, removes it from HNSW, and deletes all incident edges in `namespace`.
    ///
    /// # Errors
    /// Returns [`DbError::Storage`] on persistence failure.
    pub async fn delete_node(&self, namespace: &str, id: &str) -> DbResult<bool> {
        let ns = normalize_namespace(namespace);
        let existed = {
            let _writing = self.start_write();
            let (existed, edge_ids) = {
                let guard = self.mem();
                let edges = guard
                    .edges
                    .values()
                    .filter(|e| e.namespace == ns && (e.from_id == id || e.to_id == id));
                (
                    guard.nodes.contains_key(&(ns.clone(), id.to_owned())),
                    edges.map(|e| e.id.clone()).collect::<Vec<_>>(),
                )
            };
            if existed || !edge_ids.is_empty() {
                let mut changes = vec![Write::delete(NODES_TABLE, &ns, id)];
                changes.extend(edge_ids.iter().map(|e| Write::delete(EDGES_TABLE, &ns, e)));
                self.commit(&changes)?;
                let mut guard = self.mem_mut();
                guard.nodes.remove(&(ns.clone(), id.to_owned()));
                if let Some(hnsw) = guard.hnsw_by_ns.get_mut(&ns) {
                    hnsw.remove(id);
                }
                for edge in edge_ids {
                    guard.edges.remove(&(ns.clone(), edge));
                }
                guard.versions.insert(ns.clone(), Uuid::now_v7());
            }
            existed
        };

        if existed {
            self.emit_audit(&ns, id, "chaskidb.node.deleted", "", json!({ "id": id }))
                .await;
        }
        Ok(existed)
    }

    /// Inserts or updates a typed bi-temporal [`GraphEdge`] between two existing nodes.
    ///
    /// # Errors
    /// Returns [`DbError::NotFound`] if either endpoint node does not exist, or [`DbError::InvalidArgument`] if invalid.
    pub async fn upsert_edge(&self, req: UpsertEdgeRequest) -> DbResult<GraphEdge> {
        let edge = {
            let _writing = self.start_write();
            let edge = self.new_edge(req)?;
            self.store_edges(std::slice::from_ref(&edge))?;
            edge
        };
        self.audit_edge(&edge).await;
        Ok(edge)
    }

    /// Checks a new edge. The caller holds the write lock, so its nodes cannot disappear.
    fn new_edge(&self, req: UpsertEdgeRequest) -> DbResult<GraphEdge> {
        if req.relation.trim().is_empty() {
            return Err(DbError::InvalidArgument(
                "edge relation must not be empty".to_owned(),
            ));
        }

        let ns = normalize_namespace(&req.namespace);
        {
            let guard = self.mem();
            if !guard.nodes.contains_key(&(ns.clone(), req.from_id.clone())) {
                return Err(DbError::NotFound(format!(
                    "source node '{}' not found in namespace '{ns}'",
                    req.from_id
                )));
            }
            if !guard.nodes.contains_key(&(ns.clone(), req.to_id.clone())) {
                return Err(DbError::NotFound(format!(
                    "target node '{}' not found in namespace '{ns}'",
                    req.to_id
                )));
            }
        }

        let id = if req.id.trim().is_empty() {
            format!("edge-{}", Uuid::now_v7())
        } else {
            req.id.trim().to_owned()
        };
        let now = now_ns();
        Ok(GraphEdge {
            id,
            namespace: ns,
            from_id: req.from_id,
            to_id: req.to_id,
            relation: req.relation.trim().to_owned(),
            weight: req.weight,
            properties: req.properties,
            valid_from_ns: req.valid_from_ns.unwrap_or(now),
            valid_to_ns: req.valid_to_ns,
            ingested_at_ns: now,
            updated_at_ns: now,
        })
    }

    /// Stores edges in one transaction. The caller holds the write lock.
    fn store_edges(&self, edges: &[GraphEdge]) -> DbResult<()> {
        let changes = edges
            .iter()
            .map(Write::edge)
            .collect::<DbResult<Vec<_>>>()?;
        self.commit(&changes)?;
        let mut guard = self.mem_mut();
        for edge in edges {
            let ns = &edge.namespace;
            guard
                .edges
                .insert((ns.clone(), edge.id.clone()), edge.clone());
            guard.versions.insert(ns.clone(), Uuid::now_v7());
        }
        Ok(())
    }

    async fn audit_edge(&self, edge: &GraphEdge) {
        self.emit_audit(
            &edge.namespace,
            &edge.id,
            "chaskidb.edge.upserted",
            "",
            json!({
                "id": edge.id,
                "from_id": edge.from_id,
                "to_id": edge.to_id,
                "relation": edge.relation,
            }),
        )
        .await;
    }

    /// Bi-temporal fact superseding (Zep/Graphiti style): invalidates `old_edge_id` by setting
    /// its `valid_to_ns` to `now` (or `replacement.valid_from_ns`) and inserts `replacement`
    /// with a `supersedes_edge_id` provenance link in `properties`.
    ///
    /// # Errors
    /// Returns [`DbError::NotFound`] if `old_edge_id` or replacement endpoints do not exist.
    pub async fn supersede_edge(
        &self,
        namespace: &str,
        old_edge_id: &str,
        mut replacement: UpsertEdgeRequest,
    ) -> DbResult<SupersedeResult> {
        let ns = normalize_namespace(namespace);
        let now = now_ns();
        let cutoff = replacement.valid_from_ns.unwrap_or(now);

        replacement.namespace = ns.clone();
        replacement.valid_from_ns = Some(cutoff);
        if let Value::Object(ref mut map) = replacement.properties {
            map.insert(
                "supersedes_edge_id".to_owned(),
                Value::String(old_edge_id.to_owned()),
            );
        } else {
            replacement.properties = json!({ "supersedes_edge_id": old_edge_id });
        }

        let (superseded_edge, new_edge) = {
            let _writing = self.start_write();
            let old = self
                .mem()
                .edges
                .get(&(ns.clone(), old_edge_id.to_owned()))
                .cloned();
            let mut old = old.ok_or_else(|| {
                DbError::NotFound(format!(
                    "edge '{old_edge_id}' not found in namespace '{ns}'"
                ))
            })?;
            old.valid_to_ns = Some(cutoff);
            old.updated_at_ns = now;
            let edges = [old, self.new_edge(replacement)?];
            self.store_edges(&edges)?;
            edges.into()
        };
        self.audit_edge(&new_edge).await;
        self.telemetry
            .facts_superseded
            .fetch_add(1, Ordering::Relaxed);

        self.emit_audit(
            &ns,
            &new_edge.id,
            "chaskidb.edge.superseded",
            "",
            json!({
                "superseded_edge_id": old_edge_id,
                "new_edge_id": new_edge.id,
                "cutoff_ns": cutoff,
            }),
        )
        .await;

        Ok(SupersedeResult {
            superseded_edge,
            new_edge,
        })
    }

    /// Entity resolution: merges duplicate `source_id` into canonical `target_id`, rewiring all
    /// incident edges onto `target_id` and removing `source_id`.
    ///
    /// # Errors
    /// Returns [`DbError::InvalidArgument`] if `source_id == target_id` or [`DbError::NotFound`] if missing.
    pub async fn merge_nodes(
        &self,
        namespace: &str,
        source_id: &str,
        target_id: &str,
    ) -> DbResult<MergeNodesResult> {
        if source_id == target_id {
            return Err(DbError::InvalidArgument(
                "source_id and target_id must be distinct".to_owned(),
            ));
        }
        let ns = normalize_namespace(namespace);
        let now = now_ns();

        let _writing = self.start_write();
        let rewired_edges: Vec<GraphEdge> = {
            let guard = self.mem();
            for (role, id) in [("source", source_id), ("target", target_id)] {
                if !guard.nodes.contains_key(&(ns.clone(), id.to_owned())) {
                    return Err(DbError::NotFound(format!("{role} node '{id}'")));
                }
            }
            let touched = guard
                .edges
                .values()
                .filter(|e| e.namespace == ns && (e.from_id == source_id || e.to_id == source_id));
            touched
                .cloned()
                .map(|mut edge| {
                    for end in [&mut edge.from_id, &mut edge.to_id] {
                        if end == source_id {
                            target_id.clone_into(end);
                        }
                    }
                    edge.updated_at_ns = now;
                    edge
                })
                .collect()
        };
        let mut changes = rewired_edges
            .iter()
            .map(Write::edge)
            .collect::<DbResult<Vec<_>>>()?;
        changes.push(Write::delete(NODES_TABLE, &ns, source_id));
        self.commit(&changes)?;
        {
            let mut guard = self.mem_mut();
            for edge in &rewired_edges {
                guard
                    .edges
                    .insert((ns.clone(), edge.id.clone()), edge.clone());
            }
            guard.nodes.remove(&(ns.clone(), source_id.to_owned()));
            if let Some(hnsw) = guard.hnsw_by_ns.get_mut(&ns) {
                hnsw.remove(source_id);
            }
            guard.versions.insert(ns.clone(), Uuid::now_v7());
        }

        Ok(MergeNodesResult {
            target_id: target_id.to_owned(),
            merged_source_id: source_id.to_owned(),
            edges_rewired: rewired_edges.len(),
        })
    }

    /// Automatically chunks a long document into overlapping `Chunk` nodes linked via
    /// `PART_OF` (to the parent `Document`) and `NEXT_CHUNK` (sequential chain).
    ///
    /// # Errors
    /// Returns [`DbError::InvalidArgument`] if `text` is empty, or [`DbError::Storage`] on disk error.
    pub async fn ingest_document(
        &self,
        req: IngestDocumentRequest,
    ) -> DbResult<IngestDocumentResult> {
        let chunks = chunk_text(&req.text, req.chunk_size, req.chunk_overlap);
        if chunks.is_empty() {
            return Err(DbError::InvalidArgument(
                "document text must not be empty".to_owned(),
            ));
        }

        let ns = normalize_namespace(&req.namespace);
        let doc_id = if req.id.trim().is_empty() {
            format!("doc-{}", Uuid::now_v7())
        } else {
            req.id.trim().to_owned()
        };

        let preview: String = req.text.chars().take(240).collect();
        self.upsert_node(UpsertNodeRequest {
            id: doc_id.clone(),
            namespace: ns.clone(),
            kind: "Document".to_owned(),
            label: req.title.clone(),
            content: preview,
            embedding: None,
            properties: req.properties.clone(),
            valid_from_ns: None,
            valid_to_ns: None,
        })
        .await?;

        let mut chunk_ids = Vec::with_capacity(chunks.len());
        let mut edges_created = 0usize;
        let mut prev_chunk_id: Option<String> = None;

        for (idx, chunk) in chunks.into_iter().enumerate() {
            let cid = format!("{doc_id}#chunk-{idx}");
            let mut props = req.properties.clone();
            if let Value::Object(ref mut map) = props {
                map.insert("document_id".to_owned(), json!(doc_id));
                map.insert("chunk_index".to_owned(), json!(idx));
            } else {
                props = json!({ "document_id": doc_id, "chunk_index": idx });
            }

            self.upsert_node(UpsertNodeRequest {
                id: cid.clone(),
                namespace: ns.clone(),
                kind: "Chunk".to_owned(),
                label: format!("{} [chunk {}]", req.title, idx + 1),
                content: chunk,
                embedding: None,
                properties: props,
                valid_from_ns: None,
                valid_to_ns: None,
            })
            .await?;

            self.upsert_edge(UpsertEdgeRequest {
                // Fixed IDs, so that ingesting the document again replaces its edges.
                id: format!("{cid}/part-of"),
                namespace: ns.clone(),
                from_id: cid.clone(),
                to_id: doc_id.clone(),
                relation: "PART_OF".to_owned(),
                weight: 1.0,
                properties: json!({ "chunk_index": idx }),
                valid_from_ns: None,
                valid_to_ns: None,
            })
            .await?;
            edges_created += 1;

            if let Some(prev) = prev_chunk_id {
                self.upsert_edge(UpsertEdgeRequest {
                    id: format!("{prev}/next"),
                    namespace: ns.clone(),
                    from_id: prev,
                    to_id: cid.clone(),
                    relation: "NEXT_CHUNK".to_owned(),
                    weight: 0.9,
                    properties: json!({}),
                    valid_from_ns: None,
                    valid_to_ns: None,
                })
                .await?;
                edges_created += 1;
            }

            prev_chunk_id = Some(cid.clone());
            chunk_ids.push(cid);
        }

        self.telemetry
            .documents_ingested
            .fetch_add(1, Ordering::Relaxed);

        Ok(IngestDocumentResult {
            document_id: doc_id,
            chunk_ids,
            edges_created,
        })
    }

    /// Performs hybrid HNSW dense-vector + BM25 search fused with Reciprocal Rank Fusion (RRF),
    /// supporting temporal filtering and structured metadata predicates.
    #[allow(clippy::too_many_lines)]
    pub async fn hybrid_search(&self, req: HybridSearchRequest) -> Vec<HybridSearchHit> {
        let started = Instant::now();
        let ns = normalize_namespace(&req.namespace);
        let at_ns = req.at_time_ns.unwrap_or_else(now_ns);
        let top_k = req.top_k.clamp(1, 100);
        let query_vec = req
            .query_embedding
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| hash_embed(&req.query, DEFAULT_VECTOR_DIM));
        let query_terms = tokenize(&req.query);

        let (candidates, hnsw_rank_map): (Vec<GraphNode>, HashMap<String, (usize, f32)>) = {
            let guard = self.mem();
            let cands: Vec<GraphNode> = guard
                .nodes
                .values()
                .filter(|n| {
                    n.namespace == ns
                        && n.is_valid_at(at_ns)
                        && req.kind.as_deref().is_none_or(|k| n.kind == k)
                        && matches_all_filters(&n.properties, &req.filters)
                })
                .cloned()
                .collect();
            let eligible_ids: HashSet<&str> = cands.iter().map(|n| n.id.as_str()).collect();
            let hnsw_hits = guard
                .hnsw_by_ns
                .get(&ns)
                .map(|idx| {
                    idx.search_filtered(
                        &query_vec,
                        top_k.saturating_mul(8).max(64),
                        96,
                        req.metric,
                        |id| eligible_ids.contains(id),
                    )
                })
                .unwrap_or_default();
            let rank_map: HashMap<String, (usize, f32)> = hnsw_hits
                .into_iter()
                .enumerate()
                .map(|(rank, (id, score))| (id, (rank + 1, score)))
                .collect();
            (cands, rank_map)
        };

        let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.telemetry
            .search_queries
            .fetch_add(1, Ordering::Relaxed);
        self.telemetry
            .total_query_us
            .fetch_add(elapsed_us, Ordering::Relaxed);

        if candidates.is_empty() {
            return Vec::new();
        }

        let doc_tokens: Vec<Vec<String>> = candidates
            .iter()
            .map(|n| tokenize(&format!("{} {} {}", n.kind, n.label, n.content)))
            .collect();
        let bm25_scores = compute_bm25_scores(&query_terms, &doc_tokens);

        let vec_scores: Vec<f32> = candidates
            .iter()
            .map(|n| {
                hnsw_rank_map.get(&n.id).map_or_else(
                    || req.metric.similarity(&query_vec, &n.embedding),
                    |(_, s)| *s,
                )
            })
            .collect();

        let mut vec_order: Vec<usize> = (0..candidates.len()).collect();
        vec_order.sort_by(|&a, &b| vec_scores[b].total_cmp(&vec_scores[a]));

        let mut bm25_order: Vec<usize> = (0..candidates.len()).collect();
        bm25_order.sort_by(|&a, &b| bm25_scores[b].total_cmp(&bm25_scores[a]));

        let mut vec_rank = vec![0usize; candidates.len()];
        for (rank, &idx) in vec_order.iter().enumerate() {
            vec_rank[idx] = rank + 1;
        }
        let mut bm25_rank = vec![0usize; candidates.len()];
        for (rank, &idx) in bm25_order.iter().enumerate() {
            bm25_rank[idx] = rank + 1;
        }

        let mut hits: Vec<HybridSearchHit> = candidates
            .into_iter()
            .enumerate()
            .map(|(i, node)| {
                #[allow(clippy::cast_precision_loss)]
                let rrf_vec = 1.0_f32 / (RRF_K + vec_rank[i] as f32);
                #[allow(clippy::cast_precision_loss)]
                let rrf_bm25 = if bm25_scores[i] > 0.0 {
                    1.0_f32 / (RRF_K + bm25_rank[i] as f32)
                } else {
                    0.0
                };
                HybridSearchHit {
                    node,
                    rrf_score: rrf_vec + rrf_bm25,
                    vector_score: vec_scores[i],
                    bm25_score: bm25_scores[i],
                }
            })
            .collect();

        hits.sort_by(|a, b| b.rrf_score.total_cmp(&a.rrf_score));
        if let Some(lambda) = req.mmr_lambda {
            let pool_len = top_k.saturating_mul(4).min(hits.len());
            let pool = &hits[..pool_len];
            let mmr_input: Vec<(f32, &[f32])> = pool
                .iter()
                .map(|h| (h.rrf_score, h.node.embedding.as_slice()))
                .collect();
            let chosen = mmr_select_indices(&mmr_input, top_k, lambda);
            let reranked: Vec<HybridSearchHit> =
                chosen.into_iter().map(|i| hits[i].clone()).collect();
            hits = reranked;
        } else {
            hits.truncate(top_k);
        }
        debug!(namespace = %ns, hits = hits.len(), elapsed_us, "chaskidb hybrid_search");
        hits
    }

    /// Performs temporal N-hop BFS traversal from `start_ids`, returning the connected [`Subgraph`].
    pub async fn traverse(&self, req: TraverseRequest) -> Subgraph {
        let started = Instant::now();
        let ns = normalize_namespace(&req.namespace);
        let at_ns = req.at_time_ns.unwrap_or_else(now_ns);
        let max_hops = req.max_hops.min(6);
        let max_nodes = req.max_nodes.clamp(1, 500);
        let rel_filter: HashSet<&str> = req.relations.iter().map(String::as_str).collect();

        let guard = self.mem();
        let mut visited: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<(String, usize)> = VecDeque::new();
        let mut nodes_out: Vec<GraphNode> = Vec::new();
        let mut edge_ids_seen: HashSet<String> = HashSet::new();
        let mut edges_out: Vec<GraphEdge> = Vec::new();

        for start in &req.start_ids {
            if visited.len() >= max_nodes {
                break;
            }
            if let Some(node) = guard.nodes.get(&(ns.clone(), start.clone()))
                && node.is_valid_at(at_ns)
                && matches_all_filters(&node.properties, &req.filters)
                && visited.insert(node.id.clone())
            {
                nodes_out.push(node.clone());
                queue.push_back((node.id.clone(), 0));
            }
        }

        while let Some((curr_id, depth)) = queue.pop_front() {
            if depth >= max_hops || visited.len() >= max_nodes {
                continue;
            }
            for edge in guard.edges.values() {
                if edge.namespace != ns || !edge.is_valid_at(at_ns) {
                    continue;
                }
                if !rel_filter.is_empty() && !rel_filter.contains(edge.relation.as_str()) {
                    continue;
                }

                let neighbor = match req.direction {
                    TraverseDirection::Outgoing | TraverseDirection::Both
                        if edge.from_id == curr_id =>
                    {
                        Some(&edge.to_id)
                    }
                    TraverseDirection::Incoming | TraverseDirection::Both
                        if edge.to_id == curr_id =>
                    {
                        Some(&edge.from_id)
                    }
                    _ => None,
                };

                if let Some(next_id) = neighbor
                    && let Some(next_node) = guard.nodes.get(&(ns.clone(), next_id.clone()))
                    && next_node.is_valid_at(at_ns)
                    && matches_all_filters(&next_node.properties, &req.filters)
                {
                    if edge_ids_seen.insert(edge.id.clone()) {
                        edges_out.push(edge.clone());
                    }
                    if visited.len() < max_nodes && visited.insert(next_node.id.clone()) {
                        nodes_out.push(next_node.clone());
                        queue.push_back((next_node.id.clone(), depth + 1));
                    }
                }
            }
        }

        let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.telemetry
            .traverse_queries
            .fetch_add(1, Ordering::Relaxed);
        self.telemetry
            .total_query_us
            .fetch_add(elapsed_us, Ordering::Relaxed);

        Subgraph {
            nodes: nodes_out,
            edges: edges_out,
        }
    }

    /// Finds the shortest undirected path of node IDs between `from_id` and `to_id` at `at_time_ns`.
    pub async fn shortest_path(
        &self,
        namespace: &str,
        from_id: &str,
        to_id: &str,
        at_time_ns: Option<i64>,
    ) -> Option<Vec<String>> {
        let ns = normalize_namespace(namespace);
        let at_ns = at_time_ns.unwrap_or_else(now_ns);
        let guard = self.mem();

        if !guard
            .nodes
            .get(&(ns.clone(), from_id.to_owned()))
            .is_some_and(|n| n.is_valid_at(at_ns))
            || !guard
                .nodes
                .get(&(ns.clone(), to_id.to_owned()))
                .is_some_and(|n| n.is_valid_at(at_ns))
        {
            return None;
        }
        if from_id == to_id {
            return Some(vec![from_id.to_owned()]);
        }

        let mut parent: HashMap<String, String> = HashMap::new();
        let mut visited: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        visited.insert(from_id.to_owned());
        queue.push_back(from_id.to_owned());

        while let Some(curr) = queue.pop_front() {
            for edge in guard.edges.values() {
                if edge.namespace != ns || !edge.is_valid_at(at_ns) {
                    continue;
                }
                let next = if edge.from_id == curr {
                    Some(edge.to_id.as_str())
                } else if edge.to_id == curr {
                    Some(edge.from_id.as_str())
                } else {
                    None
                };
                if let Some(next_id) = next
                    && !visited.contains(next_id)
                    && guard
                        .nodes
                        .get(&(ns.clone(), next_id.to_owned()))
                        .is_some_and(|n| n.is_valid_at(at_ns))
                {
                    visited.insert(next_id.to_owned());
                    parent.insert(next_id.to_owned(), curr.clone());
                    if next_id == to_id {
                        let mut path = vec![to_id.to_owned()];
                        let mut p = to_id;
                        while let Some(prev) = parent.get(p) {
                            path.push(prev.clone());
                            p = prev;
                        }
                        path.reverse();
                        return Some(path);
                    }
                    queue.push_back(next_id.to_owned());
                }
            }
        }
        None
    }

    /// Detects graph communities in `namespace` at `at_time_ns` via Label Propagation.
    pub async fn communities(
        &self,
        namespace: &str,
        at_time_ns: Option<i64>,
    ) -> Vec<GraphCommunity> {
        let ns = normalize_namespace(namespace);
        let at_ns = at_time_ns.unwrap_or_else(now_ns);
        let guard = self.mem();
        let mut adj: HashMap<String, Vec<(String, f32)>> = HashMap::new();
        for node in guard.nodes.values() {
            if node.namespace == ns && node.is_valid_at(at_ns) {
                adj.entry(node.id.clone()).or_default();
            }
        }
        for edge in guard.edges.values() {
            if edge.namespace == ns
                && edge.is_valid_at(at_ns)
                && adj.contains_key(&edge.from_id)
                && adj.contains_key(&edge.to_id)
            {
                adj.entry(edge.from_id.clone())
                    .or_default()
                    .push((edge.to_id.clone(), edge.weight));
                adj.entry(edge.to_id.clone())
                    .or_default()
                    .push((edge.from_id.clone(), edge.weight));
            }
        }
        detect_communities(&adj, 20)
    }

    /// Executes Hybrid GraphRAG with optional HippoRAG-style Personalized PageRank reranking
    /// and full observability tracing:
    /// 1. Hybrid HNSW vector + BM25 search to locate top-K anchor entities.
    /// 2. Temporal N-hop graph expansion around anchors.
    /// 3. Personalized PageRank (PPR) reranking over the expanded subgraph.
    /// 4. Token-budgeted context compilation (`[Entities]` + `[Relationships]`).
    #[allow(clippy::too_many_lines)]
    pub async fn graphrag(&self, req: GraphRagRequest) -> GraphRagContext {
        let started = Instant::now();
        let ns = normalize_namespace(&req.namespace);
        let at_ns = req.at_time_ns.unwrap_or_else(now_ns);
        let seed_hits = self
            .hybrid_search(HybridSearchRequest {
                namespace: ns.clone(),
                query: req.query,
                query_embedding: req.query_embedding,
                metric: req.metric,
                kind: None,
                filters: req.filters,
                top_k: req.top_k.clamp(1, 25),
                at_time_ns: Some(at_ns),
                mmr_lambda: req.mmr_lambda,
            })
            .await;

        let start_ids: Vec<String> = seed_hits.iter().map(|h| h.node.id.clone()).collect();
        let mut subgraph = self
            .traverse(TraverseRequest {
                namespace: ns.clone(),
                start_ids,
                max_hops: req.max_hops,
                direction: TraverseDirection::Both,
                relations: req.relations,
                filters: Vec::new(),
                max_nodes: 60,
                at_time_ns: Some(at_ns),
            })
            .await;

        let ppr_scores = if req.use_ppr && !subgraph.nodes.is_empty() {
            let mut adj: HashMap<String, Vec<(String, f32)>> = subgraph
                .nodes
                .iter()
                .map(|n| (n.id.clone(), Vec::new()))
                .collect();
            for edge in &subgraph.edges {
                if adj.contains_key(&edge.from_id) && adj.contains_key(&edge.to_id) {
                    adj.entry(edge.from_id.clone())
                        .or_default()
                        .push((edge.to_id.clone(), edge.weight));
                    adj.entry(edge.to_id.clone())
                        .or_default()
                        .push((edge.from_id.clone(), edge.weight));
                }
            }
            let seeds: HashMap<String, f32> = seed_hits
                .iter()
                .map(|h| (h.node.id.clone(), h.rrf_score.max(0.01)))
                .collect();
            let scores = personalized_pagerank(&adj, &seeds, 0.85, 20);
            subgraph.nodes.sort_by(|a, b| {
                let sa = scores.get(&a.id).copied().unwrap_or(0.0);
                let sb = scores.get(&b.id).copied().unwrap_or(0.0);
                sb.total_cmp(&sa)
            });
            scores
        } else {
            HashMap::new()
        };

        let max_chars = req.max_tokens.clamp(64, 32_000).saturating_mul(4);
        let mut context_text = String::new();
        let _ = writeln!(context_text, "[Entities]");
        for node in &subgraph.nodes {
            let line = format!(
                "- [{}] {} ({}): {}\n",
                node.kind, node.label, node.id, node.content
            );
            if context_text.len() + line.len() > max_chars {
                break;
            }
            context_text.push_str(&line);
        }
        if !subgraph.edges.is_empty() && context_text.len() + 20 < max_chars {
            let _ = writeln!(context_text, "\n[Relationships]");
            for edge in &subgraph.edges {
                let line = format!(
                    "- ({}) -[{}]-> ({})\n",
                    edge.from_id, edge.relation, edge.to_id
                );
                if context_text.len() + line.len() > max_chars {
                    break;
                }
                context_text.push_str(&line);
            }
        }

        let estimated_tokens = context_text.len().div_ceil(4);
        let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        #[allow(clippy::cast_precision_loss)]
        let latency_ms = elapsed_us as f64 / 1_000.0;

        self.telemetry
            .graphrag_queries
            .fetch_add(1, Ordering::Relaxed);
        self.telemetry
            .rag_tokens_served
            .fetch_add(estimated_tokens as u64, Ordering::Relaxed);
        self.telemetry
            .total_query_us
            .fetch_add(elapsed_us, Ordering::Relaxed);

        let trace = QueryTrace {
            latency_ms,
            seed_hits_count: seed_hits.len(),
            ppr_enabled: req.use_ppr,
            expanded_nodes: subgraph.nodes.len(),
            expanded_edges: subgraph.edges.len(),
            estimated_tokens,
            traceparent: req.traceparent.clone(),
        };

        if !req.traceparent.is_empty() {
            self.emit_audit(
                &ns,
                "graphrag",
                "chaskidb.graphrag.executed",
                &req.traceparent,
                json!({
                    "latency_ms": latency_ms,
                    "expanded_nodes": trace.expanded_nodes,
                    "expanded_edges": trace.expanded_edges,
                    "estimated_tokens": estimated_tokens,
                }),
            )
            .await;
        }

        GraphRagContext {
            seed_hits,
            subgraph,
            ppr_scores,
            context_text,
            estimated_tokens,
            trace,
        }
    }

    /// Exports all nodes and edges in `namespace` (or all namespaces if empty) as portable NDJSON.
    pub async fn export_ndjson(&self, namespace: Option<&str>) -> String {
        let filter_ns = namespace
            .filter(|s| !s.trim().is_empty())
            .map(normalize_namespace);
        let guard = self.mem();
        let mut out = String::new();
        for node in guard.nodes.values() {
            if filter_ns.as_ref().is_none_or(|ns| &node.namespace == ns)
                && let Ok(line) = serde_json::to_string(&json!({ "record": "node", "data": node }))
            {
                let _ = writeln!(out, "{line}");
            }
        }
        for edge in guard.edges.values() {
            if filter_ns.as_ref().is_none_or(|ns| &edge.namespace == ns)
                && let Ok(line) = serde_json::to_string(&json!({ "record": "edge", "data": edge }))
            {
                let _ = writeln!(out, "{line}");
            }
        }
        out
    }

    /// Restores nodes and edges from a portable NDJSON snapshot into [`ChaskiDb`].
    ///
    /// # Errors
    /// Returns [`DbError::InvalidArgument`] or [`DbError::Storage`] on malformed lines or disk errors.
    pub async fn restore_ndjson(&self, ndjson: &str) -> DbResult<DbRestoreReport> {
        let mut nodes_to_load = Vec::new();
        let mut edges_to_load = Vec::new();

        for (line_idx, raw) in ndjson.lines().enumerate() {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val: Value = serde_json::from_str(trimmed).map_err(|e| {
                DbError::InvalidArgument(format!("invalid NDJSON on line {}: {e}", line_idx + 1))
            })?;
            let kind = val.get("record").and_then(Value::as_str).unwrap_or("");
            let data = val.get("data").cloned().unwrap_or(Value::Null);
            match kind {
                "node" => {
                    let node: GraphNode = serde_json::from_value(data)?;
                    nodes_to_load.push(node);
                }
                "edge" => {
                    let edge: GraphEdge = serde_json::from_value(data)?;
                    edges_to_load.push(edge);
                }
                _ => {
                    return Err(DbError::InvalidArgument(format!(
                        "unknown NDJSON record type '{kind}' on line {}",
                        line_idx + 1
                    )));
                }
            }
        }

        let nodes_restored = nodes_to_load.len();
        let edges_restored = edges_to_load.len();

        let nodes = nodes_to_load.iter().map(Write::node);
        let changes = nodes
            .chain(edges_to_load.iter().map(Write::edge))
            .collect::<DbResult<Vec<_>>>()?;
        let _writing = self.start_write();
        self.commit(&changes)?;

        let mut guard = self.mem_mut();
        for node in nodes_to_load {
            guard
                .versions
                .insert(node.namespace.clone(), Uuid::now_v7());
            guard
                .hnsw_by_ns
                .entry(node.namespace.clone())
                .or_default()
                .upsert(node.id.clone(), node.embedding.clone());
            guard
                .nodes
                .insert((node.namespace.clone(), node.id.clone()), node);
        }
        for edge in edges_to_load {
            guard
                .versions
                .insert(edge.namespace.clone(), Uuid::now_v7());
            guard
                .edges
                .insert((edge.namespace.clone(), edge.id.clone()), edge);
        }

        Ok(DbRestoreReport {
            nodes_restored,
            edges_restored,
        })
    }

    /// Returns global [`ChaskiDbStats`] and runtime observability counters.
    pub async fn stats(&self) -> ChaskiDbStats {
        let guard = self.mem();
        let mut ns_set: HashSet<String> =
            guard.nodes.values().map(|n| n.namespace.clone()).collect();
        for e in guard.edges.values() {
            ns_set.insert(e.namespace.clone());
        }
        let mut namespaces: Vec<String> = ns_set.into_iter().collect();
        namespaces.sort();
        let hnsw_vectors: usize = guard.hnsw_by_ns.values().map(HnswIndex::len).sum();

        let search_queries = self.telemetry.search_queries.load(Ordering::Relaxed);
        let traverse_queries = self.telemetry.traverse_queries.load(Ordering::Relaxed);
        let graphrag_queries = self.telemetry.graphrag_queries.load(Ordering::Relaxed);
        let total_q = search_queries + traverse_queries + graphrag_queries;
        let total_us = self.telemetry.total_query_us.load(Ordering::Relaxed);
        #[allow(clippy::cast_precision_loss)]
        let avg_query_latency_ms = if total_q == 0 {
            0.0
        } else {
            (total_us as f64 / total_q as f64) / 1_000.0
        };

        ChaskiDbStats {
            total_nodes: guard.nodes.len(),
            total_edges: guard.edges.len(),
            hnsw_vectors,
            namespaces,
            search_queries,
            traverse_queries,
            graphrag_queries,
            documents_ingested: self.telemetry.documents_ingested.load(Ordering::Relaxed),
            facts_superseded: self.telemetry.facts_superseded.load(Ordering::Relaxed),
            rag_tokens_served: self.telemetry.rag_tokens_served.load(Ordering::Relaxed),
            avg_query_latency_ms,
        }
    }

    /// Renders Prometheus text exposition metrics for plug-and-play Grafana / OTel scraping.
    pub async fn prometheus_metrics(&self) -> String {
        let s = self.stats().await;
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP chaski_db_nodes_total Total nodes stored in ChaskiDB."
        );
        let _ = writeln!(out, "# TYPE chaski_db_nodes_total gauge");
        let _ = writeln!(out, "chaski_db_nodes_total {}", s.total_nodes);
        let _ = writeln!(
            out,
            "# HELP chaski_db_edges_total Total edges stored in ChaskiDB."
        );
        let _ = writeln!(out, "# TYPE chaski_db_edges_total gauge");
        let _ = writeln!(out, "chaski_db_edges_total {}", s.total_edges);
        let _ = writeln!(
            out,
            "# HELP chaski_db_hnsw_vectors_total Live vectors indexed in HNSW."
        );
        let _ = writeln!(out, "# TYPE chaski_db_hnsw_vectors_total gauge");
        let _ = writeln!(out, "chaski_db_hnsw_vectors_total {}", s.hnsw_vectors);
        let _ = writeln!(
            out,
            "# HELP chaski_db_queries_total Cumulative ChaskiDB queries by operation."
        );
        let _ = writeln!(out, "# TYPE chaski_db_queries_total counter");
        let _ = writeln!(
            out,
            "chaski_db_queries_total{{op=\"search\"}} {}",
            s.search_queries
        );
        let _ = writeln!(
            out,
            "chaski_db_queries_total{{op=\"traverse\"}} {}",
            s.traverse_queries
        );
        let _ = writeln!(
            out,
            "chaski_db_queries_total{{op=\"graphrag\"}} {}",
            s.graphrag_queries
        );
        let _ = writeln!(
            out,
            "chaski_db_queries_total{{op=\"ingest\"}} {}",
            s.documents_ingested
        );
        let _ = writeln!(
            out,
            "# HELP chaski_db_facts_superseded_total Bi-temporal facts superseded."
        );
        let _ = writeln!(out, "# TYPE chaski_db_facts_superseded_total counter");
        let _ = writeln!(
            out,
            "chaski_db_facts_superseded_total {}",
            s.facts_superseded
        );
        let _ = writeln!(
            out,
            "# HELP chaski_db_rag_tokens_total Cumulative GraphRAG tokens compiled."
        );
        let _ = writeln!(out, "# TYPE chaski_db_rag_tokens_total counter");
        let _ = writeln!(out, "chaski_db_rag_tokens_total {}", s.rag_tokens_served);
        let _ = writeln!(
            out,
            "# HELP chaski_db_avg_query_latency_ms Average ChaskiDB query latency in milliseconds."
        );
        let _ = writeln!(out, "# TYPE chaski_db_avg_query_latency_ms gauge");
        let _ = writeln!(
            out,
            "chaski_db_avg_query_latency_ms {:.4}",
            s.avg_query_latency_ms
        );
        out
    }

    /// Opaque process-local fence for a namespace. A busy writer forces a cache miss.
    #[must_use]
    pub fn cache_revision(&self, namespace: &str) -> Option<String> {
        let guard = self.mem.try_read().ok()?;
        Some(
            guard
                .versions
                .get(&normalize_namespace(namespace))
                .unwrap_or(&self.boot)
                .to_string(),
        )
    }

    /// Number of committed graph record writes in this namespace since tracking began.
    /// Multi-record operations can advance it more than once.
    ///
    /// # Errors
    /// Returns a storage error if the revision table cannot be read.
    pub fn committed_revision(&self, namespace: &str) -> DbResult<u64> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        let table = txn
            .open_table(REVISIONS)
            .map_err(|e| DbError::Storage(e.to_string()))?;
        Ok(table
            .get(normalize_namespace(namespace).as_str())
            .map_err(|e| DbError::Storage(e.to_string()))?
            .map_or(0, |v| v.value()))
    }

    fn start_write(&self) -> MutexGuard<'_, ()> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn mem(&self) -> RwLockReadGuard<'_, DbMem> {
        self.mem.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn mem_mut(&self) -> RwLockWriteGuard<'_, DbMem> {
        self.mem.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stores all changes or none. The caller holds the write lock and updates the memory after.
    fn commit(&self, changes: &[Write]) -> DbResult<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        for change in changes {
            {
                let mut table = txn
                    .open_table(change.table)
                    .map_err(|e| DbError::Storage(e.to_string()))?;
                match &change.value {
                    Some(value) => table.insert(change.key.as_str(), value.as_slice()),
                    None => table.remove(change.key.as_str()),
                }
                .map_err(|e| DbError::Storage(e.to_string()))?;
            }
            advance_revision(&txn, &change.key)?;
        }
        txn.commit().map_err(|e| DbError::Storage(e.to_string()))
    }

    async fn emit_audit(
        &self,
        namespace: &str,
        key: &str,
        event_type: &str,
        traceparent: &str,
        details: Value,
    ) {
        let Some(broker) = &self.broker else {
            return;
        };
        if broker
            .get_stream(namespace, CHASKIDB_AUDIT_STREAM)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(namespace, CHASKIDB_AUDIT_STREAM);
            cfg.schemaless = true;
            let _ = broker.create_stream(cfg);
        }
        let payload = serde_json::to_vec(&details).unwrap_or_default();
        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://chaskidb".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: key.to_owned(),
            traceparent: traceparent.to_owned(),
            payload: payload.into(),
            time_ns: now_ns(),
            ..Default::default()
        };
        let _ = broker.publish(namespace, CHASKIDB_AUDIT_STREAM, env).await;
    }
}

fn advance_revision(txn: &redb::WriteTransaction, key: &str) -> DbResult<()> {
    let (ns, _) = key
        .split_once('\0')
        .ok_or_else(|| DbError::InvalidArgument("missing namespace".to_owned()))?;
    let mut table = txn
        .open_table(REVISIONS)
        .map_err(|e| DbError::Storage(e.to_string()))?;
    let current = table
        .get(ns)
        .map_err(|e| DbError::Storage(e.to_string()))?
        .map_or(0, |v| v.value());
    let next = current
        .checked_add(1)
        .ok_or_else(|| DbError::Storage("revision exhausted".to_owned()))?;
    table
        .insert(ns, next)
        .map_err(|e| DbError::Storage(e.to_string()))?;
    Ok(())
}

fn storage_key(ns: &str, id: &str) -> String {
    format!("{ns}\x00{id}")
}

fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| s.len() >= 2)
        .map(str::to_ascii_lowercase)
        .collect()
}

fn compute_bm25_scores(query_terms: &[String], docs: &[Vec<String>]) -> Vec<f32> {
    const K1: f32 = 1.5;
    const B: f32 = 0.75;

    if query_terms.is_empty() || docs.is_empty() {
        return vec![0.0; docs.len()];
    }

    #[allow(clippy::cast_precision_loss)]
    let n_docs = docs.len() as f32;
    #[allow(clippy::cast_precision_loss)]
    let avg_dl = (docs.iter().map(Vec::len).sum::<usize>() as f32 / n_docs).max(1.0);

    let unique_query: HashSet<&str> = query_terms.iter().map(String::as_str).collect();
    let mut df: HashMap<&str, usize> = HashMap::new();
    for doc in docs {
        let seen: HashSet<&str> = doc.iter().map(String::as_str).collect();
        for &term in &unique_query {
            if seen.contains(term) {
                *df.entry(term).or_insert(0) += 1;
            }
        }
    }

    docs.iter()
        .map(|doc| {
            #[allow(clippy::cast_precision_loss)]
            let dl = doc.len() as f32;
            let mut tf_map: HashMap<&str, usize> = HashMap::new();
            for token in doc {
                if unique_query.contains(token.as_str()) {
                    *tf_map.entry(token.as_str()).or_insert(0) += 1;
                }
            }
            let mut score = 0.0_f32;
            for (term, freq) in tf_map {
                #[allow(clippy::cast_precision_loss)]
                let tf = freq as f32;
                #[allow(clippy::cast_precision_loss)]
                let doc_freq = df.get(term).copied().unwrap_or(0) as f32;
                let idf = ((n_docs - doc_freq + 0.5) / (doc_freq + 0.5) + 1.0).ln();
                score += idf * (tf * (K1 + 1.0)) / (tf + K1 * (1.0 - B + B * (dl / avg_dl)));
            }
            score
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn chaskidb_v2_hnsw_ppr_bitemporal_ingest_snapshot_and_metrics() {
        let dir = tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let db_path = dir.path().join("chaskidb.redb");
        let db = ChaskiDb::open(&db_path, None).unwrap_or_else(|e| panic!("open: {e}"));

        // 1. Document auto-chunking ingest
        let ing = db
            .ingest_document(IngestDocumentRequest {
                id: "handbook".to_owned(),
                namespace: "default".to_owned(),
                title: "Refund Handbook".to_owned(),
                text: "Enterprise accounts get instant refunds under 500 USD. ".repeat(15),
                chunk_size: 160,
                chunk_overlap: 30,
                properties: json!({ "department": "billing" }),
            })
            .await
            .unwrap_or_else(|e| panic!("ingest: {e}"));
        assert!(ing.chunk_ids.len() >= 3);

        // 2. Bi-temporal fact superseding
        let e1 = db
            .upsert_edge(UpsertEdgeRequest {
                id: "e-old".to_owned(),
                namespace: "default".to_owned(),
                from_id: ing.chunk_ids[0].clone(),
                to_id: "handbook".to_owned(),
                relation: "SUMMARIZES".to_owned(),
                weight: 1.0,
                properties: json!({}),
                valid_from_ns: Some(100),
                valid_to_ns: None,
            })
            .await
            .unwrap_or_else(|e| panic!("upsert edge: {e}"));

        let sup = db
            .supersede_edge(
                "default",
                &e1.id,
                UpsertEdgeRequest {
                    id: "e-new".to_owned(),
                    namespace: "default".to_owned(),
                    from_id: ing.chunk_ids[0].clone(),
                    to_id: "handbook".to_owned(),
                    relation: "VERIFIED_SUMMARY".to_owned(),
                    weight: 1.5,
                    properties: json!({}),
                    valid_from_ns: Some(200),
                    valid_to_ns: None,
                },
            )
            .await
            .unwrap_or_else(|e| panic!("supersede: {e}"));
        assert_eq!(sup.superseded_edge.valid_to_ns, Some(200));
        assert_eq!(sup.new_edge.relation, "VERIFIED_SUMMARY");

        // 3. Hybrid GraphRAG with PPR + Metadata Filter + QueryTrace
        let rag = db
            .graphrag(GraphRagRequest {
                namespace: "default".to_owned(),
                query: "instant refunds under 500 USD".to_owned(),
                query_embedding: None,
                metric: DistanceMetric::Cosine,
                filters: vec![PropertyFilter {
                    field: "department".to_owned(),
                    op: FilterOp::Eq,
                    value: json!("billing"),
                }],
                top_k: 2,
                max_hops: 2,
                relations: vec![],
                use_ppr: true,
                mmr_lambda: Some(0.7),
                max_tokens: 600,
                at_time_ns: None,
                traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
            })
            .await;
        assert!(rag.trace.ppr_enabled);
        assert!(!rag.ppr_scores.is_empty());
        assert!(rag.context_text.contains("Refund Handbook"));

        // 4. Communities & Prometheus metrics
        let comms = db.communities("default", None).await;
        assert!(!comms.is_empty());

        let prom = db.prometheus_metrics().await;
        assert!(prom.contains("chaski_db_nodes_total"));
        assert!(prom.contains("chaski_db_hnsw_vectors_total"));
        assert!(prom.contains("chaski_db_facts_superseded_total 1"));

        // 5. Portable NDJSON snapshot & restore into a fresh DB
        let snap = db.export_ndjson(Some("default")).await;
        let dir2 = tempdir().unwrap_or_else(|e| panic!("tempdir2: {e}"));
        let db2 = ChaskiDb::open(&dir2.path().join("restored.redb"), None)
            .unwrap_or_else(|e| panic!("open2: {e}"));
        let rep = db2
            .restore_ndjson(&snap)
            .await
            .unwrap_or_else(|e| panic!("restore: {e}"));
        assert_eq!(rep.nodes_restored, db.stats().await.total_nodes);
        assert_eq!(rep.edges_restored, db.stats().await.total_edges);
    }
}
