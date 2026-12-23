//! A2A v1.0-aligned Task Lifecycle FSM, cascading child cancellation,
//! action-bound HITL approvals with timeout watcher, and live agent steering.

use std::collections::HashMap;
use std::fmt;

use chaski_core::{normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};

/// Canonical task lifecycle states aligned 1-to-1 with A2A `v1.0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskState {
    /// Accepted and queued for an agent.
    Submitted,
    /// Actively executing.
    Working,
    /// Paused awaiting human input or approval (HITL).
    InputRequired,
    /// Paused awaiting client credentials/authorization.
    AuthRequired,
    /// Finished successfully (terminal).
    Completed,
    /// Terminated with an unrecoverable error (terminal).
    Failed,
    /// Aborted by caller or cascading parent cancel (terminal).
    Canceled,
    /// Refused by policy or agent (terminal).
    Rejected,
}

impl TaskState {
    /// Returns `true` if this state is terminal (no further transitions allowed).
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Canceled | Self::Rejected
        )
    }

    /// Validates whether `self -> next` is a legal state transition.
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        if self.is_terminal() {
            return false;
        }
        matches!(
            (self, next),
            (
                Self::Submitted,
                Self::Working | Self::Canceled | Self::Rejected | Self::Failed
            ) | (
                Self::Working,
                Self::InputRequired
                    | Self::AuthRequired
                    | Self::Completed
                    | Self::Failed
                    | Self::Canceled
            ) | (
                Self::InputRequired | Self::AuthRequired,
                Self::Working | Self::Completed | Self::Failed | Self::Canceled
            )
        )
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Submitted => "SUBMITTED",
            Self::Working => "WORKING",
            Self::InputRequired => "INPUT_REQUIRED",
            Self::AuthRequired => "AUTH_REQUIRED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Canceled => "CANCELED",
            Self::Rejected => "REJECTED",
        };
        f.write_str(s)
    }
}

/// Partial or final artifact emitted by a running task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskArtifact {
    /// Artifact ID.
    pub id: String,
    /// Artifact name (e.g. `"draft_report"`).
    pub name: String,
    /// MIME type (e.g. `"application/json"`, `"text/markdown"`).
    pub mime_type: String,
    /// Structured JSON or text artifact payload.
    pub data: serde_json::Value,
    /// Emission timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

/// Resolution status of a Human-in-the-Loop (HITL) approval request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ApprovalStatus {
    /// Waiting for a human or authorized approver.
    Pending,
    /// Approved; task may resume.
    Granted,
    /// Denied; task is failed/escalated.
    Denied,
    /// Expired before a decision arrived (emitted by Timeout Watcher).
    TimedOut,
}

/// Action-bound Human-in-the-Loop approval record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRequest {
    /// Unique approval ID.
    pub approval_id: String,
    /// Associated task ID.
    pub task_id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Tool or action name being approved (e.g. `"issue_refund"`).
    pub action: String,
    /// SHA-256 hex digest of the canonical tool arguments (prevents approving a different action).
    pub args_sha256: String,
    /// Human-readable justification/context shown in CLI & Web Console.
    pub reason: String,
    /// Original action arguments shown to the approver.
    pub args: serde_json::Value,
    /// Absolute UTC deadline in nanoseconds (`0` = no deadline).
    pub deadline_ns: i64,
    /// Current status.
    pub status: ApprovalStatus,
    /// Identity of who decided (or `"timeout-watcher"`).
    pub decided_by: Option<String>,
    /// Decision timestamp in nanoseconds.
    pub decided_at_ns: Option<i64>,
    /// Optional approver comment.
    pub comment: Option<String>,
    /// Audit trail of late decisions ignored after the approval was already resolved.
    #[serde(default)]
    pub late_decisions: Vec<String>,
}

/// Live steering signal injected into an active task mid-flight.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SteeringSignal {
    /// Unique signal ID.
    pub signal_id: String,
    /// Signal type (e.g. `"hint"`, `"budget_update"`, `"redirect"`).
    pub kind: String,
    /// Signal payload.
    pub payload: serde_json::Value,
    /// Authenticated sender identity.
    pub sender: String,
    /// Timestamp in nanoseconds.
    pub timestamp_ns: i64,
}

/// Full state record for a managed agent task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecord {
    /// Unique task ID (`UUIDv7`).
    pub task_id: String,
    /// Optional parent task ID (for cascading cancellation & causation trees).
    pub parent_task_id: Option<String>,
    /// Tenant namespace.
    pub namespace: String,
    /// Target capability.
    pub capability: String,
    /// Assigned agent ID (if routed).
    pub assigned_agent_id: Option<String>,
    /// Current FSM state.
    pub state: TaskState,
    /// Initial task input payload.
    pub input: serde_json::Value,
    /// Streamed partial/final artifacts.
    #[serde(default)]
    pub artifacts: Vec<TaskArtifact>,
    /// Final result (when `Completed`).
    pub result: Option<serde_json::Value>,
    /// Error or cancellation reason.
    pub error: Option<String>,
    /// Absolute UTC deadline in nanoseconds (`0` = none).
    pub deadline_ns: i64,
    /// Creation timestamp in nanoseconds.
    pub created_at_ns: i64,
    /// Last update timestamp in nanoseconds.
    pub updated_at_ns: i64,
    /// Child task IDs spawned under this task.
    #[serde(default)]
    pub children: Vec<String>,
    /// Mid-flight steering signals received.
    #[serde(default)]
    pub steering_signals: Vec<SteeringSignal>,
}

/// Computes the deterministic SHA-256 hex digest of a JSON value for action-bound approvals.
#[must_use]
pub fn hash_json_args(args: &serde_json::Value) -> String {
    let bytes = serde_json::to_vec(args).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Thread-safe manager for Task FSMs, cascading cancellation, HITL approvals, and steering.
#[derive(Debug, Default)]
pub struct TaskManager {
    tasks: RwLock<HashMap<String, TaskRecord>>,
    approvals: RwLock<HashMap<String, ApprovalRequest>>,
}

/// Tasks kept in memory before finished ones are forgotten.
const MAX_TASKS: usize = 20_000;

/// Drops the oldest finished tasks until a tenth of the capacity is free. Unfinished tasks stay.
fn forget_oldest_finished(map: &mut HashMap<String, TaskRecord>) {
    let mut finished: Vec<(i64, String)> = map
        .values()
        .filter(|task| task.state.is_terminal())
        .map(|task| (task.updated_at_ns, task.task_id.clone()))
        .collect();
    finished.sort_unstable();
    let excess = map.len().saturating_sub(MAX_TASKS / 10 * 9);
    for (_, id) in finished.into_iter().take(excess) {
        map.remove(&id);
    }
}

impl TaskManager {
    /// Creates an empty [`TaskManager`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Submits a new task in `SUBMITTED` state, linking it to `parent_task_id` if provided.
    pub async fn submit_task(
        &self,
        namespace: &str,
        capability: impl Into<String>,
        assigned_agent_id: Option<String>,
        parent_task_id: Option<String>,
        input: serde_json::Value,
        deadline_ns: i64,
    ) -> TaskRecord {
        let now = now_ns();
        let task_id = Uuid::now_v7().to_string();
        let record = TaskRecord {
            task_id: task_id.clone(),
            parent_task_id: parent_task_id.clone(),
            namespace: normalize_namespace(namespace),
            capability: capability.into(),
            assigned_agent_id,
            state: TaskState::Submitted,
            input,
            artifacts: Vec::new(),
            result: None,
            error: None,
            deadline_ns,
            created_at_ns: now,
            updated_at_ns: now,
            children: Vec::new(),
            steering_signals: Vec::new(),
        };

        let mut map = self.tasks.write().await;
        if map.len() >= MAX_TASKS {
            forget_oldest_finished(&mut map);
        }
        if let Some(pid) = parent_task_id
            && let Some(parent) = map.get_mut(&pid)
        {
            parent.children.push(task_id.clone());
        }
        map.insert(task_id, record.clone());
        record
    }

    /// Transitions a task to `next_state` if legal under the Task FSM.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`] or [`AgentError::InvalidTransition`].
    pub async fn transition(
        &self,
        task_id: &str,
        next_state: TaskState,
        result: Option<serde_json::Value>,
        error: Option<String>,
    ) -> AgentResult<TaskRecord> {
        let mut map = self.tasks.write().await;
        let task = map
            .get_mut(task_id)
            .ok_or_else(|| AgentError::TaskNotFound(task_id.to_owned()))?;
        if !task.state.can_transition_to(next_state) {
            return Err(AgentError::InvalidTransition {
                from: task.state.to_string(),
                to: next_state.to_string(),
            });
        }
        task.state = next_state;
        task.updated_at_ns = now_ns();
        if result.is_some() {
            task.result = result;
        }
        if error.is_some() {
            task.error = error;
        }
        Ok(task.clone())
    }

    /// Appends a partial/final artifact to an active task.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`].
    pub async fn append_artifact(
        &self,
        task_id: &str,
        name: impl Into<String>,
        mime_type: impl Into<String>,
        data: serde_json::Value,
    ) -> AgentResult<TaskArtifact> {
        let mut map = self.tasks.write().await;
        let task = map
            .get_mut(task_id)
            .ok_or_else(|| AgentError::TaskNotFound(task_id.to_owned()))?;
        let artifact = TaskArtifact {
            id: Uuid::now_v7().to_string(),
            name: name.into(),
            mime_type: mime_type.into(),
            data,
            timestamp_ns: now_ns(),
        };
        task.artifacts.push(artifact.clone());
        task.updated_at_ns = now_ns();
        Ok(artifact)
    }

    /// Cancels `task_id` and recursively cancels all non-terminal child tasks.
    /// Returns the list of all canceled task IDs.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`] if the root task does not exist.
    pub async fn cancel_task(&self, task_id: &str, reason: &str) -> AgentResult<Vec<String>> {
        let mut map = self.tasks.write().await;
        if !map.contains_key(task_id) {
            return Err(AgentError::TaskNotFound(task_id.to_owned()));
        }

        let mut stack = vec![task_id.to_owned()];
        let mut canceled = Vec::new();
        let now = now_ns();

        while let Some(id) = stack.pop() {
            if let Some(task) = map.get_mut(&id) {
                if !task.state.is_terminal() {
                    task.state = TaskState::Canceled;
                    task.error = Some(reason.to_owned());
                    task.updated_at_ns = now;
                    canceled.push(id.clone());
                }
                for child in &task.children {
                    stack.push(child.clone());
                }
            }
        }
        Ok(canceled)
    }

    /// Injects a mid-flight [`SteeringSignal`] into an active task.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`] or [`AgentError::InvalidTransition`] if terminal.
    pub async fn steer_task(
        &self,
        task_id: &str,
        kind: impl Into<String>,
        payload: serde_json::Value,
        sender: impl Into<String>,
    ) -> AgentResult<SteeringSignal> {
        let mut map = self.tasks.write().await;
        let task = map
            .get_mut(task_id)
            .ok_or_else(|| AgentError::TaskNotFound(task_id.to_owned()))?;
        if task.state.is_terminal() {
            return Err(AgentError::InvalidTransition {
                from: task.state.to_string(),
                to: "STEER".to_owned(),
            });
        }
        let signal = SteeringSignal {
            signal_id: Uuid::now_v7().to_string(),
            kind: kind.into(),
            payload,
            sender: sender.into(),
            timestamp_ns: now_ns(),
        };
        task.steering_signals.push(signal.clone());
        task.updated_at_ns = now_ns();
        Ok(signal)
    }

    /// Fetches a task by ID.
    pub async fn get_task(&self, task_id: &str) -> Option<TaskRecord> {
        self.tasks.read().await.get(task_id).cloned()
    }

    /// Lists all tasks in `namespace` (empty = all namespaces), newest first.
    pub async fn list_tasks(&self, namespace: &str) -> Vec<TaskRecord> {
        let map = self.tasks.read().await;
        let mut list: Vec<TaskRecord> = map
            .values()
            .filter(|t| namespace.is_empty() || t.namespace == namespace)
            .cloned()
            .collect();
        list.sort_by_key(|a| std::cmp::Reverse(a.created_at_ns));
        list
    }

    // --- Action-Bound HITL Approvals & Timeout Watcher ---

    /// Creates an action-bound [`ApprovalRequest`] and pauses `task_id` in `INPUT_REQUIRED`.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`] or [`AgentError::InvalidTransition`].
    pub async fn request_approval(
        &self,
        task_id: &str,
        action: impl Into<String>,
        args: serde_json::Value,
        reason: impl Into<String>,
        deadline_ns: i64,
    ) -> AgentResult<ApprovalRequest> {
        let task = self
            .transition(task_id, TaskState::InputRequired, None, None)
            .await?;

        let approval = ApprovalRequest {
            approval_id: Uuid::now_v7().to_string(),
            task_id: task.task_id,
            namespace: task.namespace,
            action: action.into(),
            args_sha256: hash_json_args(&args),
            reason: reason.into(),
            args,
            deadline_ns,
            status: ApprovalStatus::Pending,
            decided_by: None,
            decided_at_ns: None,
            comment: None,
            late_decisions: Vec::new(),
        };

        let mut map = self.approvals.write().await;
        map.insert(approval.approval_id.clone(), approval.clone());
        Ok(approval)
    }

    /// Resolves a pending HITL approval (`Granted` or `Denied`).
    ///
    /// - Enforces cryptographic `args_sha256` binding when `expected_args_sha256` is provided.
    /// - Enforces first-decision-wins: late decisions are recorded in `late_decisions` and ignored.
    /// - Automatically resumes the task to `WORKING` on `Granted`, or transitions to `FAILED` on `Denied`.
    ///
    /// # Errors
    /// Returns [`AgentError::ApprovalNotFound`] or [`AgentError::ApprovalArgsMismatch`].
    pub async fn resolve_approval(
        &self,
        approval_id: &str,
        granted: bool,
        decided_by: impl Into<String>,
        comment: Option<String>,
        expected_args_sha256: Option<&str>,
    ) -> AgentResult<ApprovalRequest> {
        let decider = decided_by.into();
        let (task_id, is_late, snapshot) = {
            let mut map = self.approvals.write().await;
            let req = map
                .get_mut(approval_id)
                .ok_or_else(|| AgentError::ApprovalNotFound(approval_id.to_owned()))?;

            if let Some(expected) = expected_args_sha256
                && req.args_sha256 != expected
            {
                return Err(AgentError::ApprovalArgsMismatch {
                    approval_id: approval_id.to_owned(),
                });
            }

            if req.status != ApprovalStatus::Pending {
                let verb = if granted { "granted" } else { "denied" };
                req.late_decisions.push(format!(
                    "late {verb} by {decider} ignored (already {:?})",
                    req.status
                ));
                return Ok(req.clone());
            }

            req.status = if granted {
                ApprovalStatus::Granted
            } else {
                ApprovalStatus::Denied
            };
            req.decided_by = Some(decider);
            req.decided_at_ns = Some(now_ns());
            req.comment = comment;
            (req.task_id.clone(), false, req.clone())
        };

        if !is_late {
            if granted {
                let _ = self
                    .transition(&task_id, TaskState::Working, None, None)
                    .await;
            } else {
                let _ = self
                    .transition(
                        &task_id,
                        TaskState::Failed,
                        None,
                        Some("approval denied".to_owned()),
                    )
                    .await;
            }
        }

        Ok(snapshot)
    }

    /// Lists all HITL approvals in `namespace` (empty = all), optionally only pending ones.
    pub async fn list_approvals(
        &self,
        namespace: &str,
        only_pending: bool,
    ) -> Vec<ApprovalRequest> {
        let map = self.approvals.read().await;
        let mut list: Vec<ApprovalRequest> = map
            .values()
            .filter(|a| {
                (namespace.is_empty() || a.namespace == namespace)
                    && (!only_pending || a.status == ApprovalStatus::Pending)
            })
            .cloned()
            .collect();
        list.sort_by(|a, b| a.approval_id.cmp(&b.approval_id));
        list
    }

    /// Timeout Watcher sweep: expires overdue pending approvals (`TimedOut`) and cancels
    /// overdue tasks (with cascading child cancellation). Returns `(expired_approvals, expired_tasks)`.
    pub async fn sweep_timeouts(&self, current_ns: i64) -> (Vec<String>, Vec<String>) {
        let mut timed_out_approvals = Vec::new();
        let mut tasks_to_fail = Vec::new();

        {
            let mut map = self.approvals.write().await;
            for req in map.values_mut() {
                if req.status == ApprovalStatus::Pending
                    && req.deadline_ns > 0
                    && current_ns >= req.deadline_ns
                {
                    req.status = ApprovalStatus::TimedOut;
                    req.decided_by = Some("timeout-watcher".to_owned());
                    req.decided_at_ns = Some(current_ns);
                    timed_out_approvals.push(req.approval_id.clone());
                    tasks_to_fail.push(req.task_id.clone());
                }
            }
        }

        for tid in tasks_to_fail {
            let _ = self
                .transition(
                    &tid,
                    TaskState::Failed,
                    None,
                    Some("approval timed_out".to_owned()),
                )
                .await;
        }

        let overdue_tasks: Vec<String> = {
            let map = self.tasks.read().await;
            map.values()
                .filter(|t| {
                    !t.state.is_terminal() && t.deadline_ns > 0 && current_ns >= t.deadline_ns
                })
                .map(|t| t.task_id.clone())
                .collect()
        };

        let mut canceled_tasks = Vec::new();
        for tid in overdue_tasks {
            if let Ok(list) = self.cancel_task(&tid, "deadline exceeded").await {
                canceled_tasks.extend(list);
            }
        }

        (timed_out_approvals, canceled_tasks)
    }
}
