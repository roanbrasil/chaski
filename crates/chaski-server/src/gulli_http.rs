//! Antonio Gulli Agentic Patterns Pack (`#163`, `#164`, `#165`):
//! - **Goal Setting & Monitoring (Watchdog)** (`/admin/v1/goals*`, `_sys.goals`)
//! - **Learning & Adaptation Feedback Loop** (`/v1/feedback`, `_sys.feedback` + `ChaskiDB` episodic lessons)
//! - **AI Gateway Reasoning Policy Enforcement** (`/admin/v1/ai/reasoning-policy*`: `CoT` / `ToT` / `provider_effort`)

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_auth::{IngestError, SecurityManager};
use chaski_core::{Broker, normalize_namespace, now_ns};
use chaski_db::{ChaskiDb, UpsertNodeRequest};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use uuid::Uuid;

/// System stream for Goal Watchdog lifecycle & SLA breach events.
pub const GOALS_STREAM: &str = "_sys.goals";
/// System stream for Learning & Adaptation feedback events.
pub const FEEDBACK_STREAM: &str = "_sys.feedback";

// ---------------------------------------------------------------------------
// 1. Goal Setting & Monitoring (Watchdog — #163)
// ---------------------------------------------------------------------------

/// Action taken by the Goal Watchdog when a deadline or stall threshold is breached.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreachAction {
    /// Emit `goal.replan_requested` on `_sys.goals`.
    #[default]
    EmitReplan,
    /// Emit `goal.hitl_escalated` on `_sys.goals`.
    EscalateHitl,
}

/// Lifecycle state of a monitored Goal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    /// Actively being monitored.
    Active,
    /// Success criteria achieved.
    Achieved,
    /// Deadline or stall SLA breached.
    SlaBreached,
}

/// Request to register a monitored Goal.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateGoalRequest {
    /// Optional explicit goal ID.
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// High-level objective description.
    pub objective: String,
    /// Optional linked DAG or Task ID.
    #[serde(default)]
    pub target_id: String,
    /// SLA deadline in milliseconds from creation (defaults to `60_000`).
    #[serde(default = "default_deadline_ms")]
    pub deadline_ms: u64,
    /// Declarative success criteria summary.
    #[serde(default)]
    pub success_criteria: String,
    /// Action on SLA breach (defaults to `emit_replan`).
    #[serde(default)]
    pub on_breach: BreachAction,
}

const fn default_deadline_ms() -> u64 {
    60_000
}

/// Tracked Goal record.
#[derive(Debug, Clone, Serialize)]
pub struct GoalRecord {
    /// Goal identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// High-level objective.
    pub objective: String,
    /// Linked DAG/Task identifier.
    pub target_id: String,
    /// Declarative success criteria.
    pub success_criteria: String,
    /// Current status.
    pub status: GoalStatus,
    /// Reported progress percentage (`0..=100`).
    pub progress_pct: u8,
    /// Last progress note.
    pub last_note: String,
    /// Action on breach.
    pub on_breach: BreachAction,
    /// Creation timestamp (ns).
    pub created_at_ns: i64,
    /// Deadline timestamp (ns).
    pub deadline_at_ns: i64,
    /// Last update timestamp (ns).
    pub updated_at_ns: i64,
}

#[derive(Debug, Deserialize)]
struct GoalProgressBody {
    #[serde(default)]
    progress_pct: u8,
    #[serde(default)]
    note: String,
    #[serde(default)]
    achieved: bool,
}

#[derive(Debug, Default, Deserialize)]
struct SweepBody {
    #[serde(default)]
    now_override_ns: Option<i64>,
}

// ---------------------------------------------------------------------------
// 2. Learning & Adaptation Feedback Loop (#164)
// ---------------------------------------------------------------------------

/// Request to submit human or automated feedback.
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitFeedbackRequest {
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Rating score (`-1` thumbs-down to `5` excellent).
    pub rating: i8,
    /// Human/eval correction or lesson learned.
    pub lesson: String,
    /// Optional agent ID that produced the output.
    #[serde(default)]
    pub agent_id: String,
    /// Optional prompt reference (`name@version` or alias).
    #[serde(default)]
    pub prompt_ref: String,
    /// Optional correlation ID linking to the original trace.
    #[serde(default)]
    pub correlation_id: String,
    /// Optional tags.
    #[serde(default)]
    pub tags: Vec<String>,
    /// When `true` (default), persists the episodic lesson into `ChaskiDB` so future
    /// `GraphRAG` queries automatically retrieve it.
    #[serde(default = "default_true")]
    pub store_in_chaskidb: bool,
}

const fn default_true() -> bool {
    true
}

/// Recorded feedback entry.
#[derive(Debug, Clone, Serialize)]
pub struct FeedbackRecord {
    /// Feedback identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Rating score.
    pub rating: i8,
    /// Lesson / correction text.
    pub lesson: String,
    /// Agent ID.
    pub agent_id: String,
    /// Prompt ref.
    pub prompt_ref: String,
    /// Correlation ID.
    pub correlation_id: String,
    /// Tags.
    pub tags: Vec<String>,
    /// `ChaskiDB` node ID if stored in episodic memory.
    pub chaskidb_node_id: Option<String>,
    /// Timestamp (ns).
    pub created_at_ns: i64,
}

// ---------------------------------------------------------------------------
// 3. AI Gateway Reasoning Policy Enforcement (#165)
// ---------------------------------------------------------------------------

/// Enforced reasoning mode for agent LLM invocations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningMode {
    /// No reasoning enforcement.
    #[default]
    None,
    /// Chain-of-Thought structured system directive requiring explicit `reasoning_steps`.
    Cot,
    /// Tree-of-Thought multi-branch evaluation directive.
    Tot,
    /// Self-Consistency multi-sample verification directive.
    SelfConsistency,
    /// Native provider parameter injection (`reasoning_effort`).
    ProviderEffort,
}

/// Active AI Gateway Reasoning Policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReasoningPolicy {
    /// Enforced reasoning technique.
    #[serde(default)]
    pub mode: ReasoningMode,
    /// Provider reasoning effort (`"low"`, `"medium"`, `"high"`).
    #[serde(default = "default_effort")]
    pub effort: String,
    /// Minimum required structured `reasoning_steps` when validating outputs.
    #[serde(default = "default_min_steps")]
    pub min_reasoning_steps: usize,
    /// Optional custom system directive overriding the built-in template.
    #[serde(default)]
    pub custom_directive: Option<String>,
}

fn default_effort() -> String {
    "high".to_owned()
}

const fn default_min_steps() -> usize {
    2
}

impl Default for ReasoningPolicy {
    fn default() -> Self {
        Self {
            mode: ReasoningMode::None,
            effort: default_effort(),
            min_reasoning_steps: default_min_steps(),
            custom_directive: None,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ApplyReasoningBody {
    /// OpenAI-style chat messages array.
    #[serde(default)]
    messages: Vec<Value>,
    /// Optional candidate structured output to validate against `min_reasoning_steps`.
    #[serde(default)]
    candidate_output: Option<Value>,
}

// ---------------------------------------------------------------------------
// Unified Engine & Axum Router
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct GulliState {
    broker: Arc<Broker>,
    security: Arc<SecurityManager>,
    chaskidb: Arc<ChaskiDb>,
    goals: Arc<RwLock<HashMap<String, GoalRecord>>>,
    feedback: Arc<RwLock<Vec<FeedbackRecord>>>,
    reasoning_policy: Arc<RwLock<ReasoningPolicy>>,
    seq: Arc<AtomicU64>,
}

/// Builds the Goal Watchdog, Feedback Loop, and Reasoning Policy Enforcement Axum router.
pub fn build_gulli_router(
    broker: Arc<Broker>,
    chaskidb: Arc<ChaskiDb>,
    security: Arc<SecurityManager>,
) -> Router {
    let state = GulliState {
        broker,
        security,
        chaskidb,
        goals: Arc::new(RwLock::new(HashMap::new())),
        feedback: Arc::new(RwLock::new(Vec::new())),
        reasoning_policy: Arc::new(RwLock::new(ReasoningPolicy::default())),
        seq: Arc::new(AtomicU64::new(1)),
    };

    Router::new()
        .route("/admin/v1/goals", get(list_goals).post(create_goal))
        .route("/admin/v1/goals/{id}/progress", post(update_goal_progress))
        .route("/admin/v1/goals/sweep", post(sweep_goals))
        .route("/v1/feedback", get(list_feedback).post(submit_feedback))
        .route(
            "/admin/v1/ai/reasoning-policy",
            get(get_reasoning_policy).put(set_reasoning_policy),
        )
        .route(
            "/admin/v1/ai/reasoning-policy/apply",
            post(apply_reasoning_policy),
        )
        .with_state(state)
}

async fn emit_sys(
    broker: &Broker,
    ns: &str,
    stream: &str,
    key: &str,
    event_type: &str,
    val: Value,
) {
    if broker.get_stream(ns, stream).await.is_err() {
        let mut cfg = StreamConfig::new(ns, stream);
        cfg.schemaless = true;
        let _ = broker.create_stream(cfg);
    }
    let payload = serde_json::to_vec(&val).unwrap_or_default();
    let env = CloudEventEnvelope {
        id: Uuid::now_v7().to_string(),
        source: "chaski://agentic-patterns".to_owned(),
        event_type: event_type.to_owned(),
        datacontenttype: "application/json".to_owned(),
        partition_key: key.to_owned(),
        payload: payload.into(),
        time_ns: now_ns(),
        ..Default::default()
    };
    let _ = broker.publish(ns, stream, env).await;
}

async fn list_goals(State(state): State<GulliState>) -> Json<Value> {
    let mut items: Vec<GoalRecord> = state.goals.read().await.values().cloned().collect();
    items.sort_by_key(|g| std::cmp::Reverse(g.created_at_ns));
    Json(json!({ "goals": items }))
}

async fn create_goal(
    State(state): State<GulliState>,
    Json(req): Json<CreateGoalRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    if req.objective.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "objective must not be empty" })),
        )
            .into_response());
    }
    let id = if req.id.trim().is_empty() {
        format!("goal-{}", state.seq.fetch_add(1, Ordering::Relaxed))
    } else {
        req.id.trim().to_owned()
    };
    let ns = normalize_namespace(&req.namespace);
    let now = now_ns();
    let deadline_ns =
        i64::try_from(req.deadline_ms.saturating_mul(1_000_000)).unwrap_or(60_000_000_000);
    let rec = GoalRecord {
        id: id.clone(),
        namespace: ns.clone(),
        objective: req.objective,
        target_id: req.target_id,
        success_criteria: req.success_criteria,
        status: GoalStatus::Active,
        progress_pct: 0,
        last_note: String::new(),
        on_breach: req.on_breach,
        created_at_ns: now,
        deadline_at_ns: now.saturating_add(deadline_ns),
        updated_at_ns: now,
    };
    state.goals.write().await.insert(id.clone(), rec.clone());
    emit_sys(
        &state.broker,
        &ns,
        GOALS_STREAM,
        &id,
        "goal.created",
        serde_json::to_value(&rec).unwrap_or_default(),
    )
    .await;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(rec).unwrap_or_default()),
    ))
}

async fn update_goal_progress(
    State(state): State<GulliState>,
    Path(id): Path<String>,
    Json(body): Json<GoalProgressBody>,
) -> Result<Json<Value>, Response> {
    let updated = {
        let mut guard = state.goals.write().await;
        let Some(goal) = guard.get_mut(&id) else {
            return Err((
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("goal '{id}' not found") })),
            )
                .into_response());
        };
        goal.progress_pct = if body.achieved {
            100
        } else {
            body.progress_pct.min(100)
        };
        goal.last_note = body.note;
        if body.achieved {
            goal.status = GoalStatus::Achieved;
        }
        goal.updated_at_ns = now_ns();
        goal.clone()
    };
    if updated.status == GoalStatus::Achieved {
        emit_sys(
            &state.broker,
            &updated.namespace,
            GOALS_STREAM,
            &updated.id,
            "goal.achieved",
            serde_json::to_value(&updated).unwrap_or_default(),
        )
        .await;
    }
    Ok(Json(serde_json::to_value(updated).unwrap_or_default()))
}

async fn sweep_goals(State(state): State<GulliState>, Json(body): Json<SweepBody>) -> Json<Value> {
    let now = body.now_override_ns.unwrap_or_else(now_ns);
    let breached: Vec<GoalRecord> = {
        let mut guard = state.goals.write().await;
        let mut list = Vec::new();
        for goal in guard.values_mut() {
            if goal.status == GoalStatus::Active && now >= goal.deadline_at_ns {
                goal.status = GoalStatus::SlaBreached;
                goal.updated_at_ns = now;
                list.push(goal.clone());
            }
        }
        list
    };

    for goal in &breached {
        let ev_type = match goal.on_breach {
            BreachAction::EmitReplan => "goal.replan_requested",
            BreachAction::EscalateHitl => "goal.hitl_escalated",
        };
        emit_sys(
            &state.broker,
            &goal.namespace,
            GOALS_STREAM,
            &goal.id,
            ev_type,
            serde_json::to_value(goal).unwrap_or_default(),
        )
        .await;
    }

    Json(json!({
        "breached_count": breached.len(),
        "breached_goals": breached,
    }))
}

#[derive(Debug, Default, Deserialize)]
struct FeedbackQuery {
    #[serde(default)]
    namespace: String,
}

async fn list_feedback(
    State(state): State<GulliState>,
    Query(q): Query<FeedbackQuery>,
) -> Json<Value> {
    let ns_filter = (!q.namespace.trim().is_empty()).then(|| normalize_namespace(&q.namespace));
    let items: Vec<FeedbackRecord> = state
        .feedback
        .read()
        .await
        .iter()
        .filter(|f| ns_filter.as_ref().is_none_or(|ns| &f.namespace == ns))
        .cloned()
        .collect();
    #[allow(clippy::cast_precision_loss)]
    let avg_rating = if items.is_empty() {
        0.0
    } else {
        items.iter().map(|f| f64::from(f.rating)).sum::<f64>() / items.len() as f64
    };
    Json(json!({
        "count": items.len(),
        "avg_rating": avg_rating,
        "feedback": items,
    }))
}

async fn submit_feedback(
    State(state): State<GulliState>,
    Json(mut req): Json<SubmitFeedbackRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    if req.lesson.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "lesson must not be empty" })),
        )
            .into_response());
    }
    // Lessons are fed back to models later, so they pass the same guardrails as events.
    let scan = state
        .security
        .inspect_event_payload("_sys.feedback", req.lesson.as_bytes())
        .await
        .map_err(|e| crate::http::ingest_error_response(&IngestError::Guardrail(e.to_string())))?;
    if scan.redacted {
        req.lesson = String::from_utf8_lossy(&scan.payload).into_owned();
    }
    let ns = normalize_namespace(&req.namespace);
    let id = format!("fb-{}", Uuid::now_v7());

    let chaskidb_node_id = if req.store_in_chaskidb {
        let node_id = format!("lesson-{id}");
        let ok = state
            .chaskidb
            .upsert_node(UpsertNodeRequest {
                id: node_id.clone(),
                namespace: ns.clone(),
                kind: "Lesson".to_owned(),
                label: if req.agent_id.is_empty() {
                    format!("Feedback (rating={})", req.rating)
                } else {
                    format!("Lesson for {} (rating={})", req.agent_id, req.rating)
                },
                content: req.lesson.clone(),
                embedding: None,
                properties: json!({
                    "rating": req.rating,
                    "agent_id": req.agent_id,
                    "prompt_ref": req.prompt_ref,
                    "correlation_id": req.correlation_id,
                    "tags": req.tags,
                }),
                valid_from_ns: None,
                valid_to_ns: None,
            })
            .await
            .is_ok();
        ok.then_some(node_id)
    } else {
        None
    };

    let rec = FeedbackRecord {
        id: id.clone(),
        namespace: ns.clone(),
        rating: req.rating.clamp(-1, 5),
        lesson: req.lesson,
        agent_id: req.agent_id,
        prompt_ref: req.prompt_ref,
        correlation_id: req.correlation_id,
        tags: req.tags,
        chaskidb_node_id,
        created_at_ns: now_ns(),
    };
    state.feedback.write().await.push(rec.clone());
    emit_sys(
        &state.broker,
        &ns,
        FEEDBACK_STREAM,
        &id,
        "feedback.recorded",
        serde_json::to_value(&rec).unwrap_or_default(),
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(rec).unwrap_or_default()),
    ))
}

async fn get_reasoning_policy(State(state): State<GulliState>) -> Json<Value> {
    let policy = state.reasoning_policy.read().await.clone();
    Json(serde_json::to_value(policy).unwrap_or_default())
}

async fn set_reasoning_policy(
    State(state): State<GulliState>,
    Json(policy): Json<ReasoningPolicy>,
) -> Json<Value> {
    *state.reasoning_policy.write().await = policy.clone();
    Json(serde_json::to_value(policy).unwrap_or_default())
}

async fn apply_reasoning_policy(
    State(state): State<GulliState>,
    Json(body): Json<ApplyReasoningBody>,
) -> Result<Json<Value>, Response> {
    let policy = state.reasoning_policy.read().await.clone();

    // Optional output compliance check against `min_reasoning_steps`
    if let Some(output) = &body.candidate_output
        && policy.mode != ReasoningMode::None
    {
        let steps_len = output
            .get("reasoning_steps")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        if steps_len < policy.min_reasoning_steps {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "error": format!(
                        "reasoning policy violation: expected at least {} reasoning_steps, got {}",
                        policy.min_reasoning_steps, steps_len
                    ),
                    "mode": policy.mode,
                })),
            )
                .into_response());
        }
    }

    let mut messages = body.messages;
    let directive = policy.custom_directive.clone().or_else(|| match policy.mode {
        ReasoningMode::None | ReasoningMode::ProviderEffort => None,
        ReasoningMode::Cot => Some(format!(
            "Think step-by-step and output JSON containing `reasoning_steps` (at least {} concise steps) and `answer`.",
            policy.min_reasoning_steps
        )),
        ReasoningMode::Tot => Some(format!(
            "Explore at least {} distinct candidate approaches, evaluate pros/cons in `reasoning_steps`, and select the best `answer`.",
            policy.min_reasoning_steps
        )),
        ReasoningMode::SelfConsistency => Some(
            "Derive the answer independently via multiple reasoning paths, reconcile discrepancies in `reasoning_steps`, and return the consensus `answer`.".to_owned(),
        ),
    });

    if let Some(sys_msg) = directive {
        messages.insert(0, json!({ "role": "system", "content": sys_msg }));
    }

    let mut out = json!({
        "mode": policy.mode,
        "messages": messages,
    });
    if matches!(
        policy.mode,
        ReasoningMode::ProviderEffort | ReasoningMode::Cot
    ) {
        out["reasoning_effort"] = json!(policy.effort);
    }

    Ok(Json(out))
}
