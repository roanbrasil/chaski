//! **`ChaskiDB`**: Embedded Hybrid Vector + BM25 + Temporal Knowledge Graph Database (`#160`).
//!
//! Built directly into the single Chaski binary on top of `redb` and event-sourced
//! to `_sys.chaskidb`:
//! - **Hybrid Vector + BM25 Search (RRF)**: combines dense cosine similarity (using
//!   caller-supplied or built-in deterministic embeddings) with lexical BM25 via
//!   Reciprocal Rank Fusion.
//! - **Temporal Property Knowledge Graph**: typed nodes, typed weighted edges with
//!   `valid_from_ns` / `valid_to_ns` time-travel filtering, N-hop BFS traversal,
//!   and shortest-path search.
//! - **Hybrid `GraphRAG` Engine**: vector+BM25 anchor retrieval -> N-hop graph
//!   expansion -> token-budgeted LLM context compilation.

#![allow(clippy::doc_markdown)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

use chaski_agents::{DEFAULT_VECTOR_DIM, cosine_similarity, hash_embed};
use chaski_core::{Broker, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::RwLock;
use uuid::Uuid;

/// System stream recording ChaskiDB mutations for time-travel & auditability.
pub const CHASKIDB_AUDIT_STREAM: &str = "_sys.chaskidb";

const NODES_TABLE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("chaskidb_nodes");
const EDGES_TABLE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("chaskidb_edges");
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

/// A typed, vector-indexed entity node inside the ChaskiDB knowledge graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphNode {
    /// Unique node identifier within `namespace`.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Entity type/label (e.g. `"Customer"`, `"Policy"`, `"Document"`, `"Fact"`).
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
    /// Temporal validity start (nanoseconds since epoch).
    pub valid_from_ns: i64,
    /// Optional temporal validity end (`None` means currently valid).
    pub valid_to_ns: Option<i64>,
    /// Last update timestamp (nanoseconds since epoch).
    pub updated_at_ns: i64,
}

impl GraphNode {
    fn is_valid_at(&self, at_ns: i64) -> bool {
        self.valid_from_ns <= at_ns && self.valid_to_ns.is_none_or(|end| at_ns < end)
    }
}

/// A typed, weighted, temporally-scoped relationship between two nodes.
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
    /// Temporal validity start (nanoseconds since epoch).
    pub valid_from_ns: i64,
    /// Optional temporal validity end (`None` means currently valid).
    pub valid_to_ns: Option<i64>,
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
    /// Optional explicit node ID (UUIDv7 generated if omitted).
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
    /// Optional temporal validity start (defaults to current time).
    #[serde(default)]
    pub valid_from_ns: Option<i64>,
    /// Optional temporal validity end (`None` = valid indefinitely).
    #[serde(default)]
    pub valid_to_ns: Option<i64>,
}

fn default_kind() -> String {
    "Entity".to_owned()
}

/// Request to insert or update a [`GraphEdge`].
#[derive(Debug, Clone, Deserialize)]
pub struct UpsertEdgeRequest {
    /// Optional explicit edge ID (UUIDv7 generated if omitted).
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
    /// Optional temporal validity start (defaults to current time).
    #[serde(default)]
    pub valid_from_ns: Option<i64>,
    /// Optional temporal validity end.
    #[serde(default)]
    pub valid_to_ns: Option<i64>,
}

const fn default_weight() -> f32 {
    1.0
}

/// Request for hybrid dense-vector + BM25 search with Reciprocal Rank Fusion.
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
    /// Optional entity kind filter (e.g. `"Policy"`).
    #[serde(default)]
    pub kind: Option<String>,
    /// Maximum results to return (defaults to `5`, clamped to `1..=100`).
    #[serde(default = "default_top_k")]
    pub top_k: usize,
    /// Optional time-travel timestamp (defaults to `now_ns()`).
    #[serde(default)]
    pub at_time_ns: Option<i64>,
}

const fn default_top_k() -> usize {
    5
}

/// Scored result from hybrid vector + BM25 search.
#[derive(Debug, Clone, Serialize)]
pub struct HybridSearchHit {
    /// Matched node.
    pub node: GraphNode,
    /// Combined Reciprocal Rank Fusion (RRF) score.
    pub rrf_score: f32,
    /// Dense cosine similarity score.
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
    /// Nodes visited in BFS order.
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
    /// Number of hybrid vector+BM25 anchor nodes (defaults to `3`).
    #[serde(default = "default_rag_top_k")]
    pub top_k: usize,
    /// Graph expansion hops from anchor nodes (defaults to `2`).
    #[serde(default = "default_max_hops")]
    pub max_hops: usize,
    /// Optional relation filter for graph expansion.
    #[serde(default)]
    pub relations: Vec<String>,
    /// Approximate token budget for the compiled `context_text` (defaults to `1500`).
    #[serde(default = "default_max_tokens")]
    pub max_tokens: usize,
    /// Optional time-travel timestamp (defaults to `now_ns()`).
    #[serde(default)]
    pub at_time_ns: Option<i64>,
}

const fn default_rag_top_k() -> usize {
    3
}

const fn default_max_tokens() -> usize {
    1_500
}

/// Compiled Hybrid GraphRAG response ready to inject into an LLM prompt.
#[derive(Debug, Clone, Serialize)]
pub struct GraphRagContext {
    /// Anchor hits from hybrid vector + BM25 search.
    pub seed_hits: Vec<HybridSearchHit>,
    /// Expanded temporal knowledge subgraph around the anchors.
    pub subgraph: Subgraph,
    /// Formatted, token-budgeted context string (`[Entities]` + `[Relationships]`).
    pub context_text: String,
    /// Estimated token count (`~chars / 4`).
    pub estimated_tokens: usize,
}

/// Runtime statistics for [`ChaskiDb`].
#[derive(Debug, Clone, Serialize)]
pub struct ChaskiDbStats {
    /// Total nodes stored across all namespaces.
    pub total_nodes: usize,
    /// Total edges stored across all namespaces.
    pub total_edges: usize,
    /// Distinct namespaces present.
    pub namespaces: Vec<String>,
}

#[derive(Debug, Default)]
struct DbMem {
    /// Keyed by `(namespace, node_id)`.
    nodes: HashMap<(String, String), GraphNode>,
    /// Keyed by `(namespace, edge_id)`.
    edges: HashMap<(String, String), GraphEdge>,
}

/// Embedded Hybrid Vector + BM25 + Temporal Knowledge Graph database persisted on `redb`.
pub struct ChaskiDb {
    db: Database,
    broker: Option<Arc<Broker>>,
    mem: RwLock<DbMem>,
}

impl std::fmt::Debug for ChaskiDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChaskiDb")
            .field("has_broker", &self.broker.is_some())
            .finish_non_exhaustive()
    }
}

impl ChaskiDb {
    /// Opens (or creates) a durable [`ChaskiDb`] backed by `redb` at `path` and loads all
    /// nodes and edges into the in-memory hybrid index.
    ///
    /// # Errors
    /// Returns [`DbError::Storage`] if the `redb` database cannot be opened or read.
    pub fn open(path: &Path, broker: Option<Arc<Broker>>) -> DbResult<Self> {
        let db = Database::create(path).map_err(|e| DbError::Storage(e.to_string()))?;

        // Ensure tables exist on first open.
        let write_txn = db
            .begin_write()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            let _ = write_txn
                .open_table(NODES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            let _ = write_txn
                .open_table(EDGES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| DbError::Storage(e.to_string()))?;

        let mut mem = DbMem::default();
        let read_txn = db
            .begin_read()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            let nodes_tbl = read_txn
                .open_table(NODES_TABLE)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            for entry in nodes_tbl
                .iter()
                .map_err(|e| DbError::Storage(e.to_string()))?
            {
                let (_, val) = entry.map_err(|e| DbError::Storage(e.to_string()))?;
                if let Ok(node) = serde_json::from_slice::<GraphNode>(val.value()) {
                    mem.nodes
                        .insert((node.namespace.clone(), node.id.clone()), node);
                }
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

        Ok(Self {
            db,
            broker,
            mem: RwLock::new(mem),
        })
    }

    /// Inserts or updates a [`GraphNode`], persisting durably to `redb` and emitting an
    /// audit event to `_sys.chaskidb`.
    ///
    /// # Errors
    /// Returns [`DbError::InvalidArgument`] if `content` is empty or [`DbError::Storage`] on disk failure.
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
            embedding,
            properties: req.properties,
            valid_from_ns: req.valid_from_ns.unwrap_or(now),
            valid_to_ns: req.valid_to_ns,
            updated_at_ns: now,
        };

        let key = storage_key(&ns, &id);
        let bytes = serde_json::to_vec(&node)?;
        self.persist_kv(NODES_TABLE, &key, &bytes)?;

        self.mem
            .write()
            .await
            .nodes
            .insert((ns.clone(), id.clone()), node.clone());

        self.emit_audit(
            &ns,
            &id,
            "chaskidb.node.upserted",
            json!({ "id": id, "kind": node.kind, "label": node.label }),
        )
        .await;

        Ok(node)
    }

    /// Retrieves a [`GraphNode`] by `(namespace, id)`.
    pub async fn get_node(&self, namespace: &str, id: &str) -> Option<GraphNode> {
        let ns = normalize_namespace(namespace);
        self.mem
            .read()
            .await
            .nodes
            .get(&(ns, id.to_owned()))
            .cloned()
    }

    /// Lists nodes in `namespace`, optionally filtered by `kind`.
    pub async fn list_nodes(&self, namespace: &str, kind: Option<&str>) -> Vec<GraphNode> {
        let ns = normalize_namespace(namespace);
        let mut out: Vec<GraphNode> = self
            .mem
            .read()
            .await
            .nodes
            .values()
            .filter(|n| n.namespace == ns && kind.is_none_or(|k| n.kind == k))
            .cloned()
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a node and all incident edges in `namespace`.
    ///
    /// # Errors
    /// Returns [`DbError::Storage`] on persistence failure.
    pub async fn delete_node(&self, namespace: &str, id: &str) -> DbResult<bool> {
        let ns = normalize_namespace(namespace);
        let (existed, removed_edges) = {
            let mut guard = self.mem.write().await;
            let existed = guard.nodes.remove(&(ns.clone(), id.to_owned())).is_some();
            let edge_ids: Vec<String> = guard
                .edges
                .values()
                .filter(|e| e.namespace == ns && (e.from_id == id || e.to_id == id))
                .map(|e| e.id.clone())
                .collect();
            for eid in &edge_ids {
                guard.edges.remove(&(ns.clone(), eid.clone()));
            }
            (existed, edge_ids)
        };

        if existed {
            self.delete_kv(NODES_TABLE, &storage_key(&ns, id))?;
            for eid in removed_edges {
                self.delete_kv(EDGES_TABLE, &storage_key(&ns, &eid))?;
            }
            self.emit_audit(&ns, id, "chaskidb.node.deleted", json!({ "id": id }))
                .await;
        }
        Ok(existed)
    }

    /// Inserts or updates a typed [`GraphEdge`] between two existing nodes.
    ///
    /// # Errors
    /// Returns [`DbError::NotFound`] if either endpoint node does not exist, or [`DbError::InvalidArgument`] if invalid.
    pub async fn upsert_edge(&self, req: UpsertEdgeRequest) -> DbResult<GraphEdge> {
        if req.relation.trim().is_empty() {
            return Err(DbError::InvalidArgument(
                "edge relation must not be empty".to_owned(),
            ));
        }

        let ns = normalize_namespace(&req.namespace);
        {
            let guard = self.mem.read().await;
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
        let edge = GraphEdge {
            id: id.clone(),
            namespace: ns.clone(),
            from_id: req.from_id,
            to_id: req.to_id,
            relation: req.relation.trim().to_owned(),
            weight: req.weight,
            properties: req.properties,
            valid_from_ns: req.valid_from_ns.unwrap_or(now),
            valid_to_ns: req.valid_to_ns,
            updated_at_ns: now,
        };

        let bytes = serde_json::to_vec(&edge)?;
        self.persist_kv(EDGES_TABLE, &storage_key(&ns, &id), &bytes)?;
        self.mem
            .write()
            .await
            .edges
            .insert((ns.clone(), id.clone()), edge.clone());

        self.emit_audit(
            &ns,
            &id,
            "chaskidb.edge.upserted",
            json!({
                "id": id,
                "from_id": edge.from_id,
                "to_id": edge.to_id,
                "relation": edge.relation,
            }),
        )
        .await;

        Ok(edge)
    }

    /// Performs hybrid dense-vector + BM25 search fused with Reciprocal Rank Fusion (RRF).
    pub async fn hybrid_search(&self, req: HybridSearchRequest) -> Vec<HybridSearchHit> {
        let ns = normalize_namespace(&req.namespace);
        let at_ns = req.at_time_ns.unwrap_or_else(now_ns);
        let top_k = req.top_k.clamp(1, 100);
        let query_vec = req
            .query_embedding
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| hash_embed(&req.query, DEFAULT_VECTOR_DIM));
        let query_terms = tokenize(&req.query);

        let candidates: Vec<GraphNode> = {
            let guard = self.mem.read().await;
            guard
                .nodes
                .values()
                .filter(|n| {
                    n.namespace == ns
                        && n.is_valid_at(at_ns)
                        && req.kind.as_deref().is_none_or(|k| n.kind == k)
                })
                .cloned()
                .collect()
        };

        if candidates.is_empty() {
            return Vec::new();
        }

        // Compute BM25 statistics across candidates
        let doc_tokens: Vec<Vec<String>> = candidates
            .iter()
            .map(|n| tokenize(&format!("{} {} {}", n.kind, n.label, n.content)))
            .collect();
        let bm25_scores = compute_bm25_scores(&query_terms, &doc_tokens);
        let vec_scores: Vec<f32> = candidates
            .iter()
            .map(|n| cosine_similarity(&query_vec, &n.embedding))
            .collect();

        // Rank indices by vector score and by BM25 score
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
        hits.truncate(top_k);
        hits
    }

    /// Performs temporal N-hop BFS traversal from `start_ids`, returning the connected [`Subgraph`].
    pub async fn traverse(&self, req: TraverseRequest) -> Subgraph {
        let ns = normalize_namespace(&req.namespace);
        let at_ns = req.at_time_ns.unwrap_or_else(now_ns);
        let max_hops = req.max_hops.min(6);
        let max_nodes = req.max_nodes.clamp(1, 500);
        let rel_filter: HashSet<&str> = req.relations.iter().map(String::as_str).collect();

        let guard = self.mem.read().await;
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
        let guard = self.mem.read().await;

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

    /// Executes Hybrid GraphRAG:
    /// 1. Hybrid dense-vector + BM25 search to locate top-K anchor entities.
    /// 2. Temporal N-hop graph expansion around anchors.
    /// 3. Token-budgeted context compilation (`[Entities]` + `[Relationships]`).
    pub async fn graphrag(&self, req: GraphRagRequest) -> GraphRagContext {
        let ns = normalize_namespace(&req.namespace);
        let at_ns = req.at_time_ns.unwrap_or_else(now_ns);
        let seed_hits = self
            .hybrid_search(HybridSearchRequest {
                namespace: ns.clone(),
                query: req.query,
                query_embedding: req.query_embedding,
                kind: None,
                top_k: req.top_k.clamp(1, 25),
                at_time_ns: Some(at_ns),
            })
            .await;

        let start_ids: Vec<String> = seed_hits.iter().map(|h| h.node.id.clone()).collect();
        let subgraph = self
            .traverse(TraverseRequest {
                namespace: ns,
                start_ids,
                max_hops: req.max_hops,
                direction: TraverseDirection::Both,
                relations: req.relations,
                max_nodes: 50,
                at_time_ns: Some(at_ns),
            })
            .await;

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
        GraphRagContext {
            seed_hits,
            subgraph,
            context_text,
            estimated_tokens,
        }
    }

    /// Returns global [`ChaskiDbStats`].
    pub async fn stats(&self) -> ChaskiDbStats {
        let guard = self.mem.read().await;
        let mut ns_set: HashSet<String> =
            guard.nodes.values().map(|n| n.namespace.clone()).collect();
        for e in guard.edges.values() {
            ns_set.insert(e.namespace.clone());
        }
        let mut namespaces: Vec<String> = ns_set.into_iter().collect();
        namespaces.sort();
        ChaskiDbStats {
            total_nodes: guard.nodes.len(),
            total_edges: guard.edges.len(),
            namespaces,
        }
    }

    fn persist_kv(
        &self,
        table: TableDefinition<'_, &str, &[u8]>,
        key: &str,
        value: &[u8],
    ) -> DbResult<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            let mut tbl = txn
                .open_table(table)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            tbl.insert(key, value)
                .map_err(|e| DbError::Storage(e.to_string()))?;
        }
        txn.commit().map_err(|e| DbError::Storage(e.to_string()))
    }

    fn delete_kv(&self, table: TableDefinition<'_, &str, &[u8]>, key: &str) -> DbResult<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| DbError::Storage(e.to_string()))?;
        {
            let mut tbl = txn
                .open_table(table)
                .map_err(|e| DbError::Storage(e.to_string()))?;
            let _ = tbl
                .remove(key)
                .map_err(|e| DbError::Storage(e.to_string()))?;
        }
        txn.commit().map_err(|e| DbError::Storage(e.to_string()))
    }

    async fn emit_audit(&self, namespace: &str, key: &str, event_type: &str, details: Value) {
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
            payload: payload.into(),
            time_ns: now_ns(),
            ..Default::default()
        };
        let _ = broker.publish(namespace, CHASKIDB_AUDIT_STREAM, env).await;
    }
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
    async fn hybrid_vector_bm25_temporal_graph_and_persistence() {
        let dir = tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let db_path = dir.path().join("chaskidb.redb");

        {
            let db = ChaskiDb::open(&db_path, None).unwrap_or_else(|e| panic!("open: {e}"));
            db.upsert_node(UpsertNodeRequest {
                id: "cust-acme".to_owned(),
                namespace: "default".to_owned(),
                kind: "Customer".to_owned(),
                label: "Acme Corp".to_owned(),
                content: "Enterprise SaaS customer on annual SLA contract".to_owned(),
                embedding: None,
                properties: json!({ "tier": "enterprise" }),
                valid_from_ns: Some(100),
                valid_to_ns: None,
            })
            .await
            .unwrap_or_else(|e| panic!("upsert cust: {e}"));

            db.upsert_node(UpsertNodeRequest {
                id: "pol-refund".to_owned(),
                namespace: "default".to_owned(),
                kind: "Policy".to_owned(),
                label: "Enterprise Refund Policy".to_owned(),
                content: "Enterprise customers receive instant refunds under 500 USD without HITL"
                    .to_owned(),
                embedding: None,
                properties: json!({ "limit_usd": 500 }),
                valid_from_ns: Some(100),
                valid_to_ns: None,
            })
            .await
            .unwrap_or_else(|e| panic!("upsert policy: {e}"));

            db.upsert_node(UpsertNodeRequest {
                id: "pol-legacy".to_owned(),
                namespace: "default".to_owned(),
                kind: "Policy".to_owned(),
                label: "Legacy 2023 Policy".to_owned(),
                content: "No refunds allowed after 7 days".to_owned(),
                embedding: None,
                properties: json!({}),
                valid_from_ns: Some(10),
                valid_to_ns: Some(90), // expired before t=100!
            })
            .await
            .unwrap_or_else(|e| panic!("upsert legacy: {e}"));

            db.upsert_edge(UpsertEdgeRequest {
                id: "e-governed".to_owned(),
                namespace: "default".to_owned(),
                from_id: "cust-acme".to_owned(),
                to_id: "pol-refund".to_owned(),
                relation: "GOVERNED_BY".to_owned(),
                weight: 1.0,
                properties: json!({}),
                valid_from_ns: Some(100),
                valid_to_ns: None,
            })
            .await
            .unwrap_or_else(|e| panic!("upsert edge: {e}"));
        }

        // Reopen from disk to prove redb durability!
        let db = ChaskiDb::open(&db_path, None).unwrap_or_else(|e| panic!("reopen: {e}"));
        assert_eq!(db.stats().await.total_nodes, 3);
        assert_eq!(db.stats().await.total_edges, 1);

        // Hybrid GraphRAG at t=200 excludes expired pol-legacy and expands Acme -> pol-refund
        let rag = db
            .graphrag(GraphRagRequest {
                namespace: "default".to_owned(),
                query: "Acme Corp refund policy".to_owned(),
                query_embedding: None,
                top_k: 1,
                max_hops: 2,
                relations: vec![],
                max_tokens: 500,
                at_time_ns: Some(200),
            })
            .await;

        assert!(rag.context_text.contains("Acme Corp"));
        assert!(rag.context_text.contains("Enterprise Refund Policy"));
        assert!(rag.context_text.contains("GOVERNED_BY"));
        assert!(!rag.context_text.contains("Legacy 2023 Policy"));

        // Time-travel at t=50 sees pol-legacy!
        let old_hits = db
            .hybrid_search(HybridSearchRequest {
                namespace: "default".to_owned(),
                query: "Legacy 2023 Policy".to_owned(),
                query_embedding: None,
                kind: Some("Policy".to_owned()),
                top_k: 5,
                at_time_ns: Some(50),
            })
            .await;
        assert_eq!(old_hits.len(), 1);
        assert_eq!(old_hits[0].node.id, "pol-legacy");

        // Shortest path works
        let path = db
            .shortest_path("default", "cust-acme", "pol-refund", Some(200))
            .await;
        assert_eq!(
            path,
            Some(vec!["cust-acme".to_owned(), "pol-refund".to_owned()])
        );
    }
}
