//! **`ChaskiDB`** REST API (`/v1/db/*`, `#160`):
//! Hybrid Vector (HNSW) + BM25 + Bi-Temporal Knowledge Graph + `HippoRAG` (PPR) + Observability.

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_db::{
    ChaskiDb, DbError, GraphRagRequest, HybridSearchRequest, IngestDocumentRequest,
    TraverseRequest, UpsertEdgeRequest, UpsertNodeRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct DbState {
    db: Arc<ChaskiDb>,
}

/// Builds the `/v1/db/*` `ChaskiDB` Axum router.
pub fn build_db_router(db: Arc<ChaskiDb>) -> Router {
    let state = DbState { db };
    Router::new()
        .route("/v1/db/impact", post(impact))
        .route("/v1/db/impact/query", post(query_impact))
        .route("/v1/db/revision", get(knowledge_revision))
        .route("/v1/db/nodes", get(list_nodes).post(upsert_node))
        .route("/v1/db/nodes/{id}", get(get_node).delete(delete_node))
        .route("/v1/db/edges", post(upsert_edge))
        .route("/v1/db/edges/{id}/supersede", post(supersede_edge))
        .route("/v1/db/merge", post(merge_nodes))
        .route("/v1/db/ingest", post(ingest_document))
        .route("/v1/db/search", post(hybrid_search))
        .route("/v1/db/traverse", post(traverse_graph))
        .route("/v1/db/path", get(shortest_path))
        .route("/v1/db/communities", get(list_communities))
        .route("/v1/db/rag", post(graphrag_query))
        .route("/v1/db/snapshot", get(export_snapshot))
        .route("/v1/db/restore", post(restore_snapshot))
        .route("/v1/db/checkpoint", post(checkpoint_hnsw))
        .route("/v1/db/stats", get(db_stats))
        .route("/v1/db/metrics", get(db_prometheus_metrics))
        .with_state(state)
}

#[derive(Debug, Default, Deserialize)]
struct NodesQuery {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    at_time_ns: Option<i64>,
}

async fn impact(Json(req): Json<chaski_db::impact::ImpactRequest>) -> Json<Value> {
    impact_answer(&req.evaluate())
}

async fn query_impact(Json(req): Json<chaski_db::impact::QueryImpactRequest>) -> Json<Value> {
    impact_answer(&req.evaluate())
}

fn impact_answer(reason: &chaski_db::impact::Impact) -> Json<Value> {
    Json(json!({"invalidate":*reason!=chaski_db::impact::Impact::Keep,"reason":reason}))
}

async fn knowledge_revision(
    State(state): State<DbState>,
    Query(q): Query<NodesQuery>,
) -> Result<Json<Value>, Response> {
    let revision = state
        .db
        .committed_revision(&q.namespace)
        .map_err(|e| db_err_response(&e))?;
    Ok(Json(json!({"committed_revision":revision})))
}

async fn list_nodes(State(state): State<DbState>, Query(q): Query<NodesQuery>) -> Json<Value> {
    let nodes = state.db.list_nodes(&q.namespace, q.kind.as_deref()).await;
    Json(json!({ "nodes": nodes }))
}

async fn upsert_node(
    State(state): State<DbState>,
    Json(req): Json<UpsertNodeRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .db
        .upsert_node(req)
        .await
        .map(|node| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(node).unwrap_or_default()),
            )
        })
        .map_err(|e| db_err_response(&e))
}

async fn get_node(
    State(state): State<DbState>,
    Path(id): Path<String>,
    Query(q): Query<NodesQuery>,
) -> Result<Json<Value>, Response> {
    state
        .db
        .get_node(&q.namespace, &id)
        .await
        .map(|node| Json(serde_json::to_value(node).unwrap_or_default()))
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("node '{id}' not found") })),
            )
                .into_response()
        })
}

async fn delete_node(
    State(state): State<DbState>,
    Path(id): Path<String>,
    Query(q): Query<NodesQuery>,
) -> Result<(StatusCode, Json<Value>), Response> {
    let deleted = state
        .db
        .delete_node(&q.namespace, &id)
        .await
        .map_err(|e| db_err_response(&e))?;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, Json(json!({ "deleted": deleted }))))
}

async fn upsert_edge(
    State(state): State<DbState>,
    Json(req): Json<UpsertEdgeRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .db
        .upsert_edge(req)
        .await
        .map(|edge| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(edge).unwrap_or_default()),
            )
        })
        .map_err(|e| db_err_response(&e))
}

async fn supersede_edge(
    State(state): State<DbState>,
    Path(id): Path<String>,
    Json(req): Json<UpsertEdgeRequest>,
) -> Result<Json<Value>, Response> {
    let ns = req.namespace.clone();
    state
        .db
        .supersede_edge(&ns, &id, req)
        .await
        .map(|res| Json(serde_json::to_value(res).unwrap_or_default()))
        .map_err(|e| db_err_response(&e))
}

#[derive(Debug, Deserialize)]
struct MergeNodesBody {
    #[serde(default)]
    namespace: String,
    source_id: String,
    target_id: String,
}

async fn merge_nodes(
    State(state): State<DbState>,
    Json(body): Json<MergeNodesBody>,
) -> Result<Json<Value>, Response> {
    state
        .db
        .merge_nodes(&body.namespace, &body.source_id, &body.target_id)
        .await
        .map(|res| Json(serde_json::to_value(res).unwrap_or_default()))
        .map_err(|e| db_err_response(&e))
}

async fn ingest_document(
    State(state): State<DbState>,
    Json(req): Json<IngestDocumentRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .db
        .ingest_document(req)
        .await
        .map(|res| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(res).unwrap_or_default()),
            )
        })
        .map_err(|e| db_err_response(&e))
}

async fn hybrid_search(
    State(state): State<DbState>,
    Json(req): Json<HybridSearchRequest>,
) -> Json<Value> {
    let hits = state.db.hybrid_search(req).await;
    Json(json!({ "hits": hits }))
}

async fn traverse_graph(
    State(state): State<DbState>,
    Json(req): Json<TraverseRequest>,
) -> Json<Value> {
    let subgraph = state.db.traverse(req).await;
    Json(serde_json::to_value(subgraph).unwrap_or_default())
}

#[derive(Debug, Deserialize)]
struct PathQuery {
    #[serde(default)]
    namespace: String,
    from: String,
    to: String,
    #[serde(default)]
    at_time_ns: Option<i64>,
}

async fn shortest_path(State(state): State<DbState>, Query(q): Query<PathQuery>) -> Json<Value> {
    let path = state
        .db
        .shortest_path(&q.namespace, &q.from, &q.to, q.at_time_ns)
        .await;
    Json(json!({
        "found": path.is_some(),
        "path": path.unwrap_or_default(),
    }))
}

async fn list_communities(
    State(state): State<DbState>,
    Query(q): Query<NodesQuery>,
) -> Json<Value> {
    let communities = state.db.communities(&q.namespace, q.at_time_ns).await;
    Json(json!({ "communities": communities }))
}

#[derive(Default, Deserialize)]
struct RagOptions {
    #[serde(default)]
    compact: bool,
}

async fn graphrag_query(
    Query(options): Query<RagOptions>,
    State(state): State<DbState>,
    Json(req): Json<GraphRagRequest>,
) -> Json<Value> {
    let budget = req.max_tokens;
    let ctx = state.db.graphrag(req).await;
    if options.compact {
        return Json(compact_context(&ctx.subgraph, budget));
    }
    Json(serde_json::to_value(ctx).unwrap_or_default())
}

async fn export_snapshot(State(state): State<DbState>, Query(q): Query<NodesQuery>) -> Response {
    let ns = (!q.namespace.trim().is_empty()).then_some(q.namespace.as_str());
    let ndjson = state.db.export_ndjson(ns).await;
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        ndjson,
    )
        .into_response()
}

async fn restore_snapshot(
    State(state): State<DbState>,
    body: String,
) -> Result<Json<Value>, Response> {
    state
        .db
        .restore_ndjson(&body)
        .await
        .map(|rep| Json(serde_json::to_value(rep).unwrap_or_default()))
        .map_err(|e| db_err_response(&e))
}

async fn db_stats(State(state): State<DbState>) -> Json<Value> {
    let summary = state.db.stats().await;
    Json(serde_json::to_value(summary).unwrap_or_default())
}

async fn checkpoint_hnsw(State(state): State<DbState>) -> Result<Json<Value>, Response> {
    state
        .db
        .checkpoint_hnsw()
        .await
        .map(|vectors| Json(json!({ "checkpointed_vectors": vectors })))
        .map_err(|e| db_err_response(&e))
}

async fn db_prometheus_metrics(State(state): State<DbState>) -> Response {
    let body = state.db.prometheus_metrics().await;
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

fn db_err_response(err: &DbError) -> Response {
    let status = match err {
        DbError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
        DbError::NotFound(_) => StatusCode::NOT_FOUND,
        DbError::Storage(_) | DbError::Serialization(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}

// Render complete JSON records so a budget boundary cannot cut a qualifier in half.
fn compact_context(graph: &chaski_db::Subgraph, max_tokens: usize) -> Value {
    let limit = max_tokens.min(32_000) * 4;
    let mut text = String::new();
    let mut sources = std::collections::HashSet::new();
    let mut total = 0;
    let mut edges = 0;
    for node in &graph.nodes {
        let line = json!([&node.id, &node.kind, &node.label, &node.content]).to_string();
        total += line.len() + 1;
        if text.len() + line.len() < limit {
            sources.insert(node.id.as_str());
            text.push_str(&line);
            text.push('\n');
        }
    }
    for edge in &graph.edges {
        let line = json!([&edge.from_id, &edge.relation, &edge.to_id]).to_string();
        total += line.len() + 1;
        if sources.contains(edge.from_id.as_str())
            && sources.contains(edge.to_id.as_str())
            && text.len() + line.len() < limit
        {
            edges += 1;
            text.push_str(&line);
            text.push('\n');
        }
    }
    json!({
        "estimated_tokens": text.len().div_ceil(4),
        "estimated_unpacked_tokens": total.div_ceil(4),
        "token_estimator": "utf8_bytes_div_4",
        "omitted_nodes": graph.nodes.len() - sources.len(),
        "omitted_edges": graph.edges.len() - edges,
        "context_text": text,
    })
}

#[cfg(test)]
mod compact_tests {
    use super::*;

    #[test]
    fn skips_large_nodes_and_dangling_edges_without_cutting_unicode()
    -> Result<(), Box<dyn std::error::Error>> {
        let node = |id: &str, content: &str| {
            json!({
                "id":id, "namespace":"n","kind":"fact","label":"x","content":content,
                "valid_from_ns":0,"updated_at_ns":0,"embedding":[1.0]
            })
        };
        let edge = |to: &str| {
            json!({
                "id":to,"namespace":"n","from_id":"b","relation":"ref","to_id":to,
                "weight":1.0,"valid_from_ns":0,"updated_at_ns":0
            })
        };
        let graph = chaski_db::Subgraph {
            nodes: serde_json::from_value(json!([
                node("a", &"z".repeat(500)),
                node("b", "não 🏨"),
                node("c", "sim")
            ]))?,
            edges: serde_json::from_value(json!([edge("a"), edge("c")]))?,
        };
        let packed = compact_context(&graph, 25);
        assert_eq!(packed["omitted_nodes"], 1);
        assert_eq!(packed["omitted_edges"], 1);
        let text = packed["context_text"].as_str().ok_or("missing context")?;
        assert!(text.len() <= 100 && text.contains("não 🏨") && !text.contains("\"a\""));
        assert_eq!(compact_context(&graph, 0)["context_text"], "");
        assert_eq!(compact_context(&graph, usize::MAX)["omitted_edges"], 0);
        Ok(())
    }
}
