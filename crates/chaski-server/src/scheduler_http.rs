//! Admin REST API for recurring event schedules and cron workflow timers (`/admin/v1/schedules`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_core::{BrokerError, CreateScheduleRequest, EventScheduler};
use serde::Deserialize;

#[derive(Clone)]
struct SchedulerState {
    scheduler: Arc<EventScheduler>,
}

/// Builds the `/admin/v1/schedules` router.
pub fn build_scheduler_router(scheduler: Arc<EventScheduler>) -> Router {
    let state = SchedulerState { scheduler };
    Router::new()
        .route(
            "/admin/v1/schedules",
            get(list_schedules).post(create_schedule),
        )
        .route(
            "/admin/v1/schedules/{id}",
            get(get_schedule).delete(delete_schedule),
        )
        .route("/admin/v1/schedules/{id}/pause", post(pause_schedule))
        .route("/admin/v1/schedules/{id}/resume", post(resume_schedule))
        .route("/admin/v1/schedules/{id}/trigger", post(trigger_schedule))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    namespace: Option<String>,
}

async fn list_schedules(
    State(state): State<SchedulerState>,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    let ns = q.namespace.as_deref().filter(|s| !s.is_empty());
    let schedules = state.scheduler.list(ns).await;
    (
        StatusCode::OK,
        Json(serde_json::json!({ "schedules": schedules })),
    )
}

async fn create_schedule(
    State(state): State<SchedulerState>,
    Json(req): Json<CreateScheduleRequest>,
) -> impl IntoResponse {
    match state.scheduler.create(req).await {
        Ok(rec) => (StatusCode::CREATED, Json(serde_json::json!(rec))),
        Err(e) => schedule_error(&e, StatusCode::BAD_REQUEST),
    }
}

async fn get_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.get(&id).await {
        Some(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("schedule '{id}' not found") })),
        ),
    }
}

async fn pause_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.pause(&id).await {
        Ok(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
        Err(e) => schedule_error(&e, StatusCode::NOT_FOUND),
    }
}

async fn resume_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.resume(&id).await {
        Ok(rec) => (StatusCode::OK, Json(serde_json::json!(rec))),
        Err(e) => schedule_error(&e, StatusCode::NOT_FOUND),
    }
}

async fn trigger_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.trigger_now(&id).await {
        Ok(res) => (StatusCode::OK, Json(serde_json::json!(res))),
        Err(e) => schedule_error(&e, StatusCode::NOT_FOUND),
    }
}

async fn delete_schedule(
    State(state): State<SchedulerState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.scheduler.delete(&id).await {
        Ok(true) => (
            StatusCode::OK,
            Json(serde_json::json!({ "deleted": true, "id": id })),
        ),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("schedule '{id}' not found") })),
        ),
        Err(e) => schedule_error(&e, StatusCode::SERVICE_UNAVAILABLE),
    }
}

fn schedule_error(
    error: &BrokerError,
    invalid: StatusCode,
) -> (StatusCode, Json<serde_json::Value>) {
    let (status, message) = match error {
        BrokerError::InvalidArgument(_) => (invalid, error.to_string()),
        BrokerError::IdempotencyConflict { .. } => {
            (StatusCode::CONFLICT, "schedule event ID conflict".into())
        }
        BrokerError::SchemaValidation(_) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "schedule event failed validation".into(),
        ),
        _ => {
            tracing::error!(error = %error, "schedule operation failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "schedule operation unavailable, verify state before retrying".into(),
            )
        }
    };
    (status, Json(serde_json::json!({"error": message})))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use chaski_core::{Broker, Durable, RegistryStore};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tower::ServiceExt;

    #[derive(Debug, Default)]
    struct Fault(AtomicBool);
    impl RegistryStore for Fault {
        fn read(&self, _: &str) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
        }
        fn write(&self, _: &str, _: &[u8]) -> Result<(), String> {
            if self.0.load(Ordering::SeqCst) {
                return Err("private-storage-detail".into());
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn checkpoint_failures_are_unavailable_and_leave_state_unchanged() {
        let root = tempfile::tempdir().unwrap();
        let broker = Broker::open(root.path()).unwrap();
        let fault = Arc::new(Fault::default());
        let scheduler = Arc::new(
            EventScheduler::new(broker.clone())
                .with_durable(Durable::new(fault.clone(), "schedules"))
                .unwrap(),
        );
        let app = build_scheduler_router(scheduler.clone());
        let request = |method: &str, path: &str, body: &str| {
            app.clone().oneshot(
                Request::builder()
                    .method(method)
                    .uri(format!("/admin/v1/schedules{path}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
        };
        let spec = r#"{"id":"one","stream":"ticks","event_type":"tick","interval_ms":100}"#;
        assert_eq!(
            request("POST", "", spec).await.unwrap().status(),
            StatusCode::CREATED
        );
        fault.0.store(true, Ordering::SeqCst);
        let other = spec.replace("one", "two");
        for (method, path, body) in [
            ("POST", "", other.as_str()),
            ("POST", "/one/pause", ""),
            ("POST", "/one/resume", ""),
            ("POST", "/one/trigger", ""),
            ("DELETE", "/one", ""),
        ] {
            let response = request(method, path, body).await.unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
            let data = to_bytes(response.into_body(), 1024).await.unwrap();
            assert!(!String::from_utf8_lossy(&data).contains("private-storage-detail"));
        }
        assert!(scheduler.get("two").await.is_none());
        let record = scheduler.get("one").await.unwrap();
        assert!(!record.paused);
        assert_eq!(record.run_count, 0);
        assert_eq!(
            request("POST", "/missing/pause", "")
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        fault.0.store(false, Ordering::SeqCst);
        assert_eq!(
            request("POST", "/one/trigger", "").await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            broker
                .read_events("default", "ticks", 1, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}
