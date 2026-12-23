//! A2A v1.0-aligned Task Lifecycle FSM, cascading child cancellation,
//! action-bound HITL approvals with timeout watcher, and live agent steering.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, PoisonError};

use chaski_core::{Broker, normalize_namespace, now_ns};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock};
use tracing::warn;
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};
use crate::registry::AgentRegistry;
use crate::task_log::{self, TaskEvent};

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
                    | Self::Rejected
            ) | (
                Self::InputRequired | Self::AuthRequired,
                Self::Working | Self::Completed | Self::Failed | Self::Canceled | Self::Rejected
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
    /// Message that created the task. Repeating it returns this task instead of a new one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// Whether the task still occupies a slot of its agent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub holds_slot: bool,
}

/// What [`TaskManager::submit`] needs to create a task.
#[derive(Debug, Clone, Default)]
pub struct NewTask {
    /// ID chosen by the caller, or `None` to generate one.
    pub task_id: Option<String>,
    /// Tenant namespace.
    pub namespace: String,
    /// Target capability.
    pub capability: String,
    /// Agent that will run it.
    pub assigned_agent_id: Option<String>,
    /// The caller reserved a slot of that agent. The task takes it over, even if `submit` fails.
    pub holds_slot: bool,
    /// Parent task.
    pub parent_task_id: Option<String>,
    /// Input payload.
    pub input: serde_json::Value,
    /// Absolute UTC deadline in nanoseconds (`0` = none).
    pub deadline_ns: i64,
    /// Identifies the request within the namespace, so that a retry does not repeat the work.
    pub message_id: Option<String>,
}

type Observer = Box<dyn Fn(&TaskRecord) + Send + Sync>;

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

/// Manager for Task FSMs, cascading cancellation, HITL approvals, and steering.
///
/// Every change takes the same path: it is appended to the task log, then becomes visible, then
/// the slot of a finished task is freed and observers are told. A change that cannot be stored
/// does not happen.
#[derive(Default)]
pub struct TaskManager {
    tasks: RwLock<HashMap<String, TaskRecord>>,
    approvals: RwLock<HashMap<String, ApprovalRequest>>,
    /// Serializes changes without blocking readers. Holds the time of the last change.
    writer: Mutex<i64>,
    broker: Option<Arc<Broker>>,
    agents: Option<Arc<AgentRegistry>>,
    observers: std::sync::RwLock<Vec<Observer>>,
}

impl fmt::Debug for TaskManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskManager").finish_non_exhaustive()
    }
}

/// What the agent has to hear about the latest change of `task`, and the ID of that event.
fn notice(task: &TaskRecord) -> Option<(&'static str, String)> {
    if task.state == TaskState::Canceled {
        return Some(("canceled", format!("{}:canceled", task.task_id)));
    }
    let signal = task.steering_signals.last()?;
    (!task.state.is_terminal()).then(|| ("steered", signal.signal_id.clone()))
}

/// Tasks kept in memory before finished ones are forgotten.
const MAX_TASKS: usize = 20_000;

/// Drops the oldest finished tasks until a tenth of the capacity is free. Unfinished tasks stay.
/// Returns whether any was dropped.
fn forget_oldest_finished(map: &mut HashMap<String, TaskRecord>) -> bool {
    if map.len() < MAX_TASKS {
        return false;
    }
    let mut finished: Vec<(i64, String)> = map
        .values()
        .filter(|task| task.state.is_terminal())
        .map(|task| (task.updated_at_ns, task.task_id.clone()))
        .collect();
    finished.sort_unstable();
    let excess = map.len().saturating_sub(MAX_TASKS / 10 * 9);
    let mut dropped = false;
    for (_, id) in finished.into_iter().take(excess) {
        dropped |= map.remove(&id).is_some();
    }
    dropped
}

impl TaskManager {
    /// Creates an empty [`TaskManager`] that keeps its tasks in memory only.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Restores the tasks and approvals logged in `broker`. Changes are appended to the same log,
    /// work is delivered to the stream of the assigned agent, and slots are freed in `agents`.
    ///
    /// # Errors
    /// Returns [`AgentError::Store`] if the task log cannot be read.
    pub async fn open(broker: Arc<Broker>, agents: Arc<AgentRegistry>) -> AgentResult<Self> {
        let (mut tasks, mut approvals) = task_log::restore(&broker).await?;
        if forget_oldest_finished(&mut tasks) {
            approvals.retain(|_, a| tasks.contains_key(&a.task_id));
        }
        let last = tasks.values().map(|t| t.updated_at_ns).max().unwrap_or(0);
        // A crash may have come between logging an assignment and delivering it. The event ID is
        // derived from the task, so an assignment that was delivered is not delivered again.
        for task in tasks.values() {
            if task.state == TaskState::Submitted && task.assigned_agent_id.is_some() {
                // A cluster member that does not lead cannot publish, and must still start.
                if let Err(err) =
                    task_log::notify_agent(&broker, task, "assigned", &task.task_id).await
                {
                    warn!(task_id = %task.task_id, error = %err, "could not redeliver a task");
                }
            }
        }
        // Changes happen one at a time, so only the last one can have been stored without
        // reaching the agent.
        if let Some(task) = tasks.values().max_by_key(|t| t.updated_at_ns)
            && let Some((what, event_id)) = notice(task)
            && let Err(err) = task_log::notify_agent(&broker, task, what, &event_id).await
        {
            warn!(task_id = %task.task_id, error = %err, "could not repeat a notice to the agent");
        }
        Ok(Self {
            tasks: RwLock::new(tasks),
            approvals: RwLock::new(approvals),
            writer: Mutex::new(last),
            broker: Some(broker),
            agents: Some(agents),
            observers: std::sync::RwLock::default(),
        })
    }

    /// Calls `observer` after every state change, in order. It must not block.
    pub fn observe(&self, observer: impl Fn(&TaskRecord) + Send + Sync + 'static) {
        self.observers
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Box::new(observer));
    }

    /// The only place where a task or an approval changes. `clock` proves the writer lock is held.
    async fn commit(
        &self,
        clock: &mut i64,
        mut task: TaskRecord,
        mut approvals: Vec<ApprovalRequest>,
    ) -> AgentResult<TaskRecord> {
        let at = now_ns().max(clock.saturating_add(1));
        *clock = at;
        task.updated_at_ns = at;
        let before = self.tasks.read().await.get(&task.task_id).map(|t| t.state);
        let changed = before != Some(task.state);
        let ended = changed && task.state.is_terminal();
        let release = ended && std::mem::take(&mut task.holds_slot);
        if ended {
            // Nobody can approve an action of a task that is over.
            for open in self.approvals.read().await.values() {
                if open.task_id == task.task_id
                    && open.status == ApprovalStatus::Pending
                    && approvals.iter().all(|a| a.approval_id != open.approval_id)
                {
                    let mut open = open.clone();
                    open.status = ApprovalStatus::TimedOut;
                    open.decided_by = Some("task-ended".to_owned());
                    open.decided_at_ns = Some(at);
                    approvals.push(open);
                }
            }
        }

        let event = TaskEvent { task, approvals };
        if let Some(broker) = &self.broker {
            task_log::append(broker, &event, changed).await?;
        }
        let TaskEvent { task, approvals } = event;
        self.tasks
            .write()
            .await
            .insert(task.task_id.clone(), task.clone());
        if !approvals.is_empty() {
            let mut map = self.approvals.write().await;
            for approval in approvals {
                map.insert(approval.approval_id.clone(), approval);
            }
        }

        if release {
            self.release(&task.namespace, task.assigned_agent_id.as_deref())
                .await;
        }
        if changed {
            for observer in self
                .observers
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
            {
                observer(&task);
            }
        }
        if ended {
            self.tell_agent(&task).await;
        }
        Ok(task)
    }

    async fn release(&self, namespace: &str, agent_id: Option<&str>) {
        if let (Some(agents), Some(agent_id)) = (&self.agents, agent_id) {
            agents.release_slot(namespace, agent_id).await;
        }
    }

    /// Tells the agent about a change that is already stored. The task itself is the authority, so
    /// a failure here is logged and not returned.
    async fn tell_agent(&self, task: &TaskRecord) {
        if let Some(broker) = &self.broker
            && let Some((what, event_id)) = notice(task)
            && let Err(err) = task_log::notify_agent(broker, task, what, &event_id).await
        {
            warn!(task_id = %task.task_id, error = %err, "could not notify the assigned agent");
        }
    }

    async fn find(&self, task_id: &str) -> AgentResult<TaskRecord> {
        self.get_task(task_id)
            .await
            .ok_or_else(|| AgentError::TaskNotFound(task_id.to_owned()))
    }

    /// Submits a new task in `SUBMITTED` state without reserving a slot of the agent.
    ///
    /// # Errors
    /// See [`TaskManager::submit`].
    pub async fn submit_task(
        &self,
        namespace: &str,
        capability: impl Into<String>,
        assigned_agent_id: Option<String>,
        parent_task_id: Option<String>,
        input: serde_json::Value,
        deadline_ns: i64,
    ) -> AgentResult<TaskRecord> {
        self.submit(NewTask {
            namespace: namespace.to_owned(),
            capability: capability.into(),
            assigned_agent_id,
            parent_task_id,
            input,
            deadline_ns,
            ..NewTask::default()
        })
        .await
    }

    /// Stores a new task in `SUBMITTED` state and delivers it to its agent. A repeated
    /// `message_id` returns the task that the first one created.
    ///
    /// # Errors
    /// Returns [`AgentError::InvalidArgument`] if `message_id` was used for different work, and
    /// [`AgentError::Store`] if the task cannot be stored or delivered.
    pub async fn submit(&self, new: NewTask) -> AgentResult<TaskRecord> {
        let mut clock = self.writer.lock().await;
        let namespace = normalize_namespace(&new.namespace);
        let agent = new.assigned_agent_id.clone();
        let reserved = new.holds_slot;

        let known = match &new.message_id {
            Some(id) => self.tasks.read().await.values().find_map(|t| {
                (t.namespace == namespace && t.message_id.as_ref() == Some(id)).then(|| t.clone())
            }),
            None => None,
        };
        if let Some(known) = known {
            if reserved {
                self.release(&namespace, agent.as_deref()).await;
            }
            return if known.capability == new.capability && known.input == new.input {
                Ok(known)
            } else {
                Err(AgentError::InvalidArgument(format!(
                    "message '{}' was already used for different work",
                    known.message_id.unwrap_or_default()
                )))
            };
        }

        let record = TaskRecord {
            task_id: new.task_id.unwrap_or_else(|| Uuid::now_v7().to_string()),
            parent_task_id: new.parent_task_id,
            namespace: namespace.clone(),
            capability: new.capability,
            assigned_agent_id: new.assigned_agent_id,
            state: TaskState::Submitted,
            input: new.input,
            artifacts: Vec::new(),
            result: None,
            error: None,
            deadline_ns: new.deadline_ns,
            created_at_ns: now_ns(),
            updated_at_ns: 0,
            children: Vec::new(),
            steering_signals: Vec::new(),
            message_id: new.message_id,
            holds_slot: reserved,
        };
        let record = match self.commit(&mut clock, record, Vec::new()).await {
            Ok(record) => record,
            Err(err) => {
                if reserved {
                    self.release(&namespace, agent.as_deref()).await;
                }
                return Err(err);
            }
        };

        {
            let mut map = self.tasks.write().await;
            if let Some(parent) = record.parent_task_id.as_ref().and_then(|p| map.get_mut(p)) {
                parent.children.push(record.task_id.clone());
            }
            if forget_oldest_finished(&mut map) {
                self.approvals
                    .write()
                    .await
                    .retain(|_, a| map.contains_key(&a.task_id));
            }
        }

        if let Some(broker) = &self.broker
            && let Err(err) =
                task_log::notify_agent(broker, &record, "assigned", &record.task_id).await
        {
            let mut failed = record;
            failed.state = TaskState::Failed;
            failed.error = Some("the task could not be delivered to its agent".to_owned());
            self.commit(&mut clock, failed, Vec::new()).await?;
            return Err(err);
        }
        Ok(record)
    }

    /// Transitions a task to `next_state` if legal under the Task FSM.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`], [`AgentError::InvalidTransition`], also when the task
    /// would continue past a pending approval, or [`AgentError::Store`].
    pub async fn transition(
        &self,
        task_id: &str,
        next_state: TaskState,
        result: Option<serde_json::Value>,
        error: Option<String>,
    ) -> AgentResult<TaskRecord> {
        let mut clock = self.writer.lock().await;
        let mut task = self.find(task_id).await?;
        let refused = |from: String| AgentError::InvalidTransition {
            from,
            to: next_state.to_string(),
        };
        if !task.state.can_transition_to(next_state) {
            return Err(refused(task.state.to_string()));
        }
        if matches!(next_state, TaskState::Working | TaskState::Completed)
            && self.awaits_approval(task_id).await
        {
            return Err(refused(format!("{} (approval pending)", task.state)));
        }
        task.state = next_state;
        if result.is_some() {
            task.result = result;
        }
        if error.is_some() {
            task.error = error;
        }
        self.commit(&mut clock, task, Vec::new()).await
    }

    /// Whether a person still has to decide about an action of `task_id`.
    pub async fn awaits_approval(&self, task_id: &str) -> bool {
        self.approvals
            .read()
            .await
            .values()
            .any(|a| a.task_id == task_id && a.status == ApprovalStatus::Pending)
    }

    /// Appends a partial/final artifact to an active task.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`] or [`AgentError::Store`].
    pub async fn append_artifact(
        &self,
        task_id: &str,
        name: impl Into<String>,
        mime_type: impl Into<String>,
        data: serde_json::Value,
    ) -> AgentResult<TaskArtifact> {
        let mut clock = self.writer.lock().await;
        let mut task = self.find(task_id).await?;
        let artifact = TaskArtifact {
            id: Uuid::now_v7().to_string(),
            name: name.into(),
            mime_type: mime_type.into(),
            data,
            timestamp_ns: now_ns(),
        };
        task.artifacts.push(artifact.clone());
        self.commit(&mut clock, task, Vec::new()).await?;
        Ok(artifact)
    }

    /// Cancels `task_id` and recursively cancels all non-terminal child tasks, each after its own
    /// children: if the broker dies halfway, the task is still open and can be canceled again.
    /// Returns the list of all canceled task IDs, parents first.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`] if the root task does not exist, or
    /// [`AgentError::Store`]. Repeating the call then cancels what is left.
    pub async fn cancel_task(&self, task_id: &str, reason: &str) -> AgentResult<Vec<String>> {
        let mut clock = self.writer.lock().await;
        self.find(task_id).await?;
        let mut stack = vec![task_id.to_owned()];
        let mut family = Vec::new();
        while let Some(id) = stack.pop() {
            if let Some(task) = self.get_task(&id).await {
                stack.extend(task.children.iter().cloned());
                family.push(task);
            }
        }
        let mut canceled = Vec::new();
        for mut task in family.into_iter().rev() {
            if !task.state.is_terminal() {
                task.state = TaskState::Canceled;
                task.error = Some(reason.to_owned());
                canceled.push(self.commit(&mut clock, task, Vec::new()).await?.task_id);
            }
        }
        canceled.reverse();
        Ok(canceled)
    }

    /// Injects a mid-flight [`SteeringSignal`] into an active task and tells its agent.
    ///
    /// # Errors
    /// Returns [`AgentError::TaskNotFound`], [`AgentError::InvalidTransition`] if terminal, or
    /// [`AgentError::Store`].
    pub async fn steer_task(
        &self,
        task_id: &str,
        kind: impl Into<String>,
        payload: serde_json::Value,
        sender: impl Into<String>,
    ) -> AgentResult<SteeringSignal> {
        let mut clock = self.writer.lock().await;
        let mut task = self.find(task_id).await?;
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
        let task = self.commit(&mut clock, task, Vec::new()).await?;
        self.tell_agent(&task).await;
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
    /// Returns [`AgentError::TaskNotFound`], [`AgentError::InvalidTransition`] or
    /// [`AgentError::Store`].
    pub async fn request_approval(
        &self,
        task_id: &str,
        action: impl Into<String>,
        args: serde_json::Value,
        reason: impl Into<String>,
        deadline_ns: i64,
    ) -> AgentResult<ApprovalRequest> {
        let mut clock = self.writer.lock().await;
        let mut task = self.find(task_id).await?;
        if !task.state.can_transition_to(TaskState::InputRequired) {
            return Err(AgentError::InvalidTransition {
                from: task.state.to_string(),
                to: TaskState::InputRequired.to_string(),
            });
        }
        task.state = TaskState::InputRequired;
        let approval = ApprovalRequest {
            approval_id: Uuid::now_v7().to_string(),
            task_id: task.task_id.clone(),
            namespace: task.namespace.clone(),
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
        self.commit(&mut clock, task, vec![approval.clone()])
            .await?;
        Ok(approval)
    }

    /// Resolves a pending HITL approval (`Granted` or `Denied`).
    ///
    /// - Enforces cryptographic `args_sha256` binding when `expected_args_sha256` is provided.
    /// - Enforces first-decision-wins: late decisions are recorded in `late_decisions` and ignored.
    /// - Automatically resumes the task to `WORKING` on `Granted`, or transitions to `FAILED` on
    ///   `Denied`. The decision and the new task state are stored together.
    ///
    /// # Errors
    /// Returns [`AgentError::ApprovalNotFound`], [`AgentError::ApprovalArgsMismatch`] or
    /// [`AgentError::Store`].
    pub async fn resolve_approval(
        &self,
        approval_id: &str,
        granted: bool,
        decided_by: impl Into<String>,
        comment: Option<String>,
        expected_args_sha256: Option<&str>,
    ) -> AgentResult<ApprovalRequest> {
        let mut clock = self.writer.lock().await;
        let decider = decided_by.into();
        let mut req = self
            .approvals
            .read()
            .await
            .get(approval_id)
            .cloned()
            .ok_or_else(|| AgentError::ApprovalNotFound(approval_id.to_owned()))?;
        if expected_args_sha256.is_some_and(|expected| req.args_sha256 != expected) {
            return Err(AgentError::ApprovalArgsMismatch {
                approval_id: approval_id.to_owned(),
            });
        }
        let mut task = self.find(&req.task_id).await?;

        if req.status == ApprovalStatus::Pending {
            let (status, next) = if granted {
                (ApprovalStatus::Granted, TaskState::Working)
            } else {
                (ApprovalStatus::Denied, TaskState::Failed)
            };
            req.status = status;
            req.decided_by = Some(decider);
            req.decided_at_ns = Some(now_ns());
            req.comment = comment;
            if task.state.can_transition_to(next) {
                task.state = next;
                if !granted {
                    task.error = Some("approval denied".to_owned());
                }
            }
        } else {
            let verb = if granted { "granted" } else { "denied" };
            req.late_decisions.push(format!(
                "late {verb} by {decider} ignored (already {:?})",
                req.status
            ));
        }
        self.commit(&mut clock, task, vec![req.clone()]).await?;
        Ok(req)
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
    /// What cannot be stored now is tried again by the next sweep.
    pub async fn sweep_timeouts(&self, current_ns: i64) -> (Vec<String>, Vec<String>) {
        let overdue = |deadline_ns: i64| deadline_ns > 0 && current_ns >= deadline_ns;
        let mut timed_out_approvals = Vec::new();
        for id in self.pending_past(&overdue).await {
            let mut clock = self.writer.lock().await;
            // The decision may have arrived while this sweep waited for its turn.
            let Some(mut req) = self
                .approvals
                .read()
                .await
                .get(&id)
                .filter(|a| a.status == ApprovalStatus::Pending)
                .cloned()
            else {
                continue;
            };
            let Ok(mut task) = self.find(&req.task_id).await else {
                continue;
            };
            req.status = ApprovalStatus::TimedOut;
            req.decided_by = Some("timeout-watcher".to_owned());
            req.decided_at_ns = Some(current_ns);
            if task.state.can_transition_to(TaskState::Failed) {
                task.state = TaskState::Failed;
                task.error = Some("approval timed_out".to_owned());
            }
            if self.commit(&mut clock, task, vec![req]).await.is_ok() {
                timed_out_approvals.push(id);
            }
        }

        let overdue_tasks: Vec<String> = {
            let map = self.tasks.read().await;
            map.values()
                .filter(|t| !t.state.is_terminal() && overdue(t.deadline_ns))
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

    async fn pending_past(&self, overdue: &(impl Fn(i64) -> bool + Sync)) -> Vec<String> {
        self.approvals
            .read()
            .await
            .values()
            .filter(|a| a.status == ApprovalStatus::Pending && overdue(a.deadline_ns))
            .map(|a| a.approval_id.clone())
            .collect()
    }
}
