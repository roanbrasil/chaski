//! Raft cluster status, leader election, and internal peer-to-peer RPC endpoints
//! (`/admin/v1/cluster/*` and `/internal/raft/*`).

use std::sync::Arc;

use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_log::{AppendEntriesRequest, RaftNode, RequestVoteRequest};
use serde_json::{Value, json};

#[derive(Clone)]
struct ClusterState {
    raft: Arc<RaftNode>,
}

/// Builds the `/admin/v1/cluster/*` and `/internal/raft/*` Axum router.
pub fn build_cluster_router(raft: Arc<RaftNode>) -> Router {
    let state = ClusterState { raft };

    Router::new()
        .route("/admin/v1/cluster/status", get(cluster_status))
        .route("/admin/v1/cluster/elect", post(trigger_election))
        .route("/internal/raft/vote", post(handle_vote))
        .route("/internal/raft/append", post(handle_append))
        .with_state(state)
}

async fn cluster_status(State(state): State<ClusterState>) -> Json<Value> {
    let status = state.raft.status().await;
    Json(serde_json::to_value(status).unwrap_or_default())
}

async fn trigger_election(State(state): State<ClusterState>) -> Json<Value> {
    let won = state.raft.start_election().await;
    let status = state.raft.status().await;
    Json(json!({
        "elected": won,
        "status": status,
    }))
}

async fn handle_vote(
    State(state): State<ClusterState>,
    Json(req): Json<RequestVoteRequest>,
) -> Json<Value> {
    let resp = state.raft.handle_request_vote(req).await;
    Json(serde_json::to_value(resp).unwrap_or_default())
}

async fn handle_append(
    State(state): State<ClusterState>,
    Json(req): Json<AppendEntriesRequest>,
) -> Json<Value> {
    let resp = state.raft.handle_append_entries(req).await;
    Json(serde_json::to_value(resp).unwrap_or_default())
}
