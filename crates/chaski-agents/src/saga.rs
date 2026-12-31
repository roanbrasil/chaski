//! Event-Sourced Saga Orchestrator with Automatic Reverse Compensation (`_sys.sagas`).
//!
//! Coordinates multi-step, multi-agent business transactions with deterministic state
//! transitions, reverse (LIFO) compensating actions on failure, human escalation if
//! compensation fails, and full crash recovery by folding `_sys.sagas`.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use bytes::Bytes;
use chaski_core::{Broker, BrokerError, BrokerResult, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, MutexGuard, RwLock};
use tracing::{error, warn};
use uuid::Uuid;

/// System event-sourcing stream where every saga transition is persisted.
pub const SAGAS_STREAM: &str = "_sys.sagas";

/// Definition of a single step in a Saga workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SagaStepDef {
    /// Unique step name within the saga (e.g. `"lookup_invoice"`, `"issue_refund"`, `"send_reply"`).
    pub name: String,
    /// Forward action/capability identifier.
    pub action: String,
    /// Optional compensating action executed in reverse order if a later step fails.
    #[serde(default)]
    pub compensation: Option<String>,
    /// Optional JSON arguments for this step.
    #[serde(default)]
    pub payload: Value,
}

/// Request to start a new event-sourced Saga.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartSagaRequest {
    /// Optional caller-supplied saga ID; defaults to `saga-<UUIDv7>`.
    #[serde(default)]
    pub id: Option<String>,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Human-readable saga workflow name (e.g. `"refund_saga"`).
    pub name: String,
    /// Ordered list of steps (put non-compensable pivot steps last).
    pub steps: Vec<SagaStepDef>,
}

/// Lifecycle state of a Saga.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SagaStatus {
    /// Executing forward steps.
    Running,
    /// All steps completed successfully.
    Completed,
    /// Rolling back completed steps in reverse order.
    Compensating,
    /// All required compensations succeeded.
    Compensated,
    /// A compensating action failed; requires human intervention.
    Escalated,
}

/// Lifecycle state of an individual step within a Saga.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SagaStepStatus {
    /// Not started yet.
    Pending,
    /// Currently executing.
    InProgress,
    /// Completed successfully.
    Completed,
    /// Failed during forward execution.
    Failed,
    /// Awaiting execution of its compensating action.
    Compensating,
    /// Compensating action completed.
    Compensated,
    /// Compensating action failed (triggers escalation).
    CompensationFailed,
}

/// Runtime state of one step inside a [`SagaRecord`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SagaStepState {
    /// Step name.
    pub name: String,
    /// Forward action.
    pub action: String,
    /// Optional compensating action.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compensation: Option<String>,
    /// Step input payload.
    pub payload: Value,
    /// Current step status.
    pub status: SagaStepStatus,
    /// Optional output captured on completion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    /// Optional error message on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Materialized state of a Saga (folded from `_sys.sagas`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SagaRecord {
    /// Unique saga ID.
    pub id: String,
    /// Namespace.
    pub namespace: String,
    /// Workflow name.
    pub name: String,
    /// Current saga lifecycle status.
    pub status: SagaStatus,
    /// Ordered step states.
    pub steps: Vec<SagaStepState>,
    /// Index of the current forward step (when `Running`).
    pub current_step_index: usize,
    /// Ordered list of step names pending compensation (reverse LIFO order).
    pub pending_compensations: Vec<String>,
    /// Optional terminal failure/escalation reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Creation timestamp in nanoseconds.
    pub created_at_ns: i64,
    /// Last update timestamp in nanoseconds.
    pub updated_at_ns: i64,
}

/// Event-sourced journal entry persisted on `_sys.sagas`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum SagaEvent {
    Started {
        saga: SagaRecord,
    },
    StepCompleted {
        saga_id: String,
        step_name: String,
        output: Value,
        at_ns: i64,
    },
    StepFailed {
        saga_id: String,
        step_name: String,
        reason: String,
        at_ns: i64,
    },
    CompensationCompleted {
        saga_id: String,
        step_name: String,
        at_ns: i64,
    },
    CompensationFailed {
        saga_id: String,
        step_name: String,
        reason: String,
        at_ns: i64,
    },
}

impl SagaEvent {
    fn event_type(&self) -> &'static str {
        match self {
            Self::Started { .. } => "saga.started",
            Self::StepCompleted { .. } => "saga.step.completed",
            Self::StepFailed { .. } => "saga.step.failed",
            Self::CompensationCompleted { .. } => "saga.compensation.completed",
            Self::CompensationFailed { .. } => "saga.compensation.failed",
        }
    }
}

/// A saga and the number of its events in the log. The number names the next event, so of two
/// events for the same position the log keeps one.
#[derive(Debug, Clone)]
struct Tracked {
    saga: SagaRecord,
    events: u64,
}

/// Attempts to store a change when the log already has an event that this node did not know.
const ATTEMPTS: usize = 3;

/// Event-Sourced Saga Orchestrator backed by Chaski's `_sys.sagas` stream.
pub struct SagaOrchestrator {
    broker: Arc<Broker>,
    sagas: RwLock<HashMap<String, Tracked>>,
    /// Changes of one saga wait for each other. Sagas that share a lock do so too.
    changes: [Mutex<()>; 64],
}

impl std::fmt::Debug for SagaOrchestrator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaOrchestrator").finish_non_exhaustive()
    }
}

impl SagaOrchestrator {
    /// Creates a new [`SagaOrchestrator`] backed by `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            sagas: RwLock::new(HashMap::new()),
            changes: std::array::from_fn(|_| Mutex::new(())),
        }
    }

    async fn lock(&self, saga_id: &str) -> MutexGuard<'_, ()> {
        let mut hasher = DefaultHasher::new();
        saga_id.hash(&mut hasher);
        let index = usize::from(hasher.finish().to_le_bytes()[0]) % self.changes.len();
        self.changes[index].lock().await
    }

    /// Starts a new Saga, marks step 0 `InProgress`, and persists `saga.started` to `_sys.sagas`.
    /// Repeating the request with the same ID returns the saga in its present state.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if `name` or `steps` is empty, if two steps have
    /// the same name, or if the ID belongs to a saga with other content.
    pub async fn start(&self, req: StartSagaRequest) -> BrokerResult<SagaRecord> {
        if req.name.trim().is_empty() || req.steps.is_empty() {
            return Err(BrokerError::InvalidArgument(
                "saga name and at least one step are required".to_owned(),
            ));
        }
        let mut names = HashSet::new();
        if let Some(step) = req.steps.iter().find(|step| !names.insert(&step.name)) {
            return Err(BrokerError::InvalidArgument(format!(
                "step names must be unique, '{}' is repeated",
                step.name
            )));
        }
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("saga-{}", Uuid::now_v7()));
        let namespace = normalize_namespace(&req.namespace);
        let now = now_ns();

        let mut steps: Vec<SagaStepState> = req
            .steps
            .into_iter()
            .map(|s| SagaStepState {
                name: s.name,
                action: s.action,
                compensation: s.compensation,
                payload: s.payload,
                status: SagaStepStatus::Pending,
                output: None,
                error: None,
            })
            .collect();
        if let Some(first) = steps.first_mut() {
            first.status = SagaStepStatus::InProgress;
        }

        let saga = SagaRecord {
            id: id.clone(),
            namespace: namespace.clone(),
            name: req.name,
            status: SagaStatus::Running,
            steps,
            current_step_index: 0,
            pending_compensations: Vec::new(),
            error: None,
            created_at_ns: now,
            updated_at_ns: now,
        };

        let _change = self.lock(&id).await;
        if let Some(known) = self.get(&id).await {
            return same_saga(known, &saga);
        }
        let event = SagaEvent::Started { saga: saga.clone() };
        match self.append_event(&namespace, &id, 0, &event).await {
            Ok(()) => {
                let tracked = Tracked {
                    saga: saga.clone(),
                    events: 1,
                };
                self.sagas.write().await.insert(id, tracked);
                Ok(saga)
            }
            Err(err @ BrokerError::IdempotencyConflict { .. }) => {
                self.reload(&namespace, &id).await?;
                same_saga(self.get(&id).await.ok_or(err)?, &saga)
            }
            Err(err) => Err(err),
        }
    }

    /// Lists all sagas, optionally filtered by `namespace`.
    pub async fn list(&self, namespace: Option<&str>) -> Vec<SagaRecord> {
        let map = self.sagas.read().await;
        let mut out: Vec<SagaRecord> = map
            .values()
            .map(|tracked| &tracked.saga)
            .filter(|s| namespace.is_none_or(|ns| s.namespace == ns))
            .cloned()
            .collect();
        out.sort_by_key(|s| s.created_at_ns);
        out
    }

    /// Returns a saga by ID.
    pub async fn get(&self, id: &str) -> Option<SagaRecord> {
        let map = self.sagas.read().await;
        map.get(id).map(|tracked| tracked.saga.clone())
    }

    /// Marks `step_name` as `Completed` and advances the saga to the next step (or `Completed`).
    /// A step that was completed before stays as it is, and its first output is kept.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the saga/step is missing, the saga is not in
    /// `Running` state or the step is not in progress.
    pub async fn complete_step(
        &self,
        saga_id: &str,
        step_name: &str,
        output: Value,
    ) -> BrokerResult<SagaRecord> {
        use SagaStepStatus::{
            Compensated, Compensating, CompensationFailed, Completed, InProgress,
        };
        let done = [Completed, Compensating, Compensated, CompensationFailed];
        self.change(saga_id, step_name, InProgress, &done, |at_ns| {
            SagaEvent::StepCompleted {
                saga_id: saga_id.to_owned(),
                step_name: step_name.to_owned(),
                output: output.clone(),
                at_ns,
            }
        })
        .await
    }

    /// Marks `step_name` as `Failed` and automatically initiates reverse (LIFO) compensation
    /// for all previously completed steps that define a compensating action. A step that failed
    /// before stays as it is.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the saga/step is missing, the saga is not
    /// `Running` or the step is not in progress.
    pub async fn fail_step(
        &self,
        saga_id: &str,
        step_name: &str,
        reason: impl Into<String>,
    ) -> BrokerResult<SagaRecord> {
        use SagaStepStatus::{Failed, InProgress};
        let reason = reason.into();
        self.change(saga_id, step_name, InProgress, &[Failed], |at_ns| {
            SagaEvent::StepFailed {
                saga_id: saga_id.to_owned(),
                step_name: step_name.to_owned(),
                reason: reason.clone(),
                at_ns,
            }
        })
        .await
    }

    /// Marks the compensating action for `step_name` as `Compensated`.
    /// When no pending compensations remain, transitions the saga to `Compensated`.
    /// A step that was compensated before stays as it is.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the saga is not `Compensating`, or the step is
    /// not found or has no pending compensation.
    pub async fn complete_compensation(
        &self,
        saga_id: &str,
        step_name: &str,
    ) -> BrokerResult<SagaRecord> {
        use SagaStepStatus::{Compensated, Compensating};
        self.change(saga_id, step_name, Compensating, &[Compensated], |at_ns| {
            SagaEvent::CompensationCompleted {
                saga_id: saga_id.to_owned(),
                step_name: step_name.to_owned(),
                at_ns,
            }
        })
        .await
    }

    /// Marks a compensating action as failed, escalating the saga to `Escalated` for human review.
    /// A compensation that failed before stays as it is.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if the saga or step is not found, or the step has
    /// no pending compensation.
    pub async fn fail_compensation(
        &self,
        saga_id: &str,
        step_name: &str,
        reason: impl Into<String>,
    ) -> BrokerResult<SagaRecord> {
        use SagaStepStatus::{Compensating, CompensationFailed};
        let reason = reason.into();
        let done = [CompensationFailed];
        self.change(saga_id, step_name, Compensating, &done, |at_ns| {
            SagaEvent::CompensationFailed {
                saga_id: saga_id.to_owned(),
                step_name: step_name.to_owned(),
                reason: reason.clone(),
                at_ns,
            }
        })
        .await
    }

    /// Stores the event of a step whose status is `from`, then changes the saga in memory. A step
    /// with a status in `done` had this change before.
    async fn change(
        &self,
        saga_id: &str,
        step_name: &str,
        from: SagaStepStatus,
        done: &[SagaStepStatus],
        event: impl Fn(i64) -> SagaEvent,
    ) -> BrokerResult<SagaRecord> {
        let _change = self.lock(saga_id).await;
        let mut attempt = 1;
        loop {
            let known = self.sagas.read().await.get(saga_id).cloned();
            let Tracked { mut saga, events } = known.ok_or_else(|| {
                BrokerError::InvalidArgument(format!("saga '{saga_id}' not found"))
            })?;
            let status = saga.steps[step_index(&saga, step_name, from)?].status;
            if done.contains(&status) {
                return Ok(saga);
            }
            let event = event(now_ns());
            apply(&mut saga, &event)?;
            if status != from {
                return Err(BrokerError::InvalidArgument(format!(
                    "step '{step_name}' of saga '{saga_id}' is {status:?}, not {from:?}"
                )));
            }
            let namespace = saga.namespace.clone();
            match self.append_event(&namespace, saga_id, events, &event).await {
                Ok(()) => {
                    let tracked = Tracked {
                        saga: saga.clone(),
                        events: events + 1,
                    };
                    self.sagas.write().await.insert(saga_id.to_owned(), tracked);
                    return Ok(saga);
                }
                // An earlier call was stored although it returned an error.
                Err(BrokerError::IdempotencyConflict { .. }) if attempt < ATTEMPTS => {
                    self.reload(&namespace, saga_id).await?;
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Rebuilds the sagas of every namespace, and returns how many there are. A namespace that
    /// cannot be read is logged and does not hold back the others.
    ///
    /// # Errors
    /// Returns [`BrokerError`] if the streams cannot be listed.
    pub async fn rebuild_all(&self) -> BrokerResult<usize> {
        let mut count = 0;
        for summary in self.broker.list_streams("").await? {
            let config = summary.meta.config;
            if config.name != SAGAS_STREAM {
                continue;
            }
            match self.rebuild_from_log(&config.namespace).await {
                Ok(rebuilt) => count += rebuilt,
                Err(err) => error!(namespace = %config.namespace, error = %err,
                    "the sagas of this namespace could not be restored"),
            }
        }
        Ok(count)
    }

    /// Rebuilds the in-memory saga state table by folding all persisted events from `_sys.sagas`.
    /// Returns the number of sagas reconstructed.
    ///
    /// # Errors
    /// Returns [`BrokerError`] if reading `_sys.sagas` fails.
    pub async fn rebuild_from_log(&self, namespace: &str) -> BrokerResult<usize> {
        let rebuilt = self.fold(namespace, None).await?;
        let count = rebuilt.len();
        self.sagas.write().await.extend(rebuilt);
        Ok(count)
    }

    /// Reads one saga from the log again.
    async fn reload(&self, namespace: &str, saga_id: &str) -> BrokerResult<()> {
        let rebuilt = self.fold(namespace, Some(saga_id)).await?;
        self.sagas.write().await.extend(rebuilt);
        Ok(())
    }

    /// Folds the events of all sagas of `namespace`, or of `only` one.
    async fn fold(
        &self,
        namespace: &str,
        only: Option<&str>,
    ) -> BrokerResult<HashMap<String, Tracked>> {
        let ns = normalize_namespace(namespace);
        let mut rebuilt: HashMap<String, Tracked> = HashMap::new();
        let mut scan = match self.broker.scan_events(&ns, SAGAS_STREAM, |_| 1).await {
            Ok(scan) => scan,
            Err(BrokerError::StreamNotFound { .. }) => return Ok(rebuilt),
            Err(err) => return Err(err),
        };

        // The events of a saga share a partition, so they arrive in the order they were stored.
        while let Some(page) = scan.next_page(&self.broker, usize::MAX).await? {
            for ev in page.into_iter().filter_map(|d| d.event) {
                let id = ev.correlation_id;
                if only.is_some_and(|only| only != id) {
                    continue;
                }
                let event = match serde_json::from_slice::<SagaEvent>(&ev.payload) {
                    Ok(event) => Some(event),
                    Err(err) => {
                        warn!(namespace = %ns, saga_id = %id, error = %err,
                        "skipping an unreadable saga event");
                        None
                    }
                };
                match (event, rebuilt.get_mut(&id)) {
                    (Some(SagaEvent::Started { saga }), known) => {
                        let events = known.map_or(0, |tracked| tracked.events) + 1;
                        rebuilt.insert(id, Tracked { saga, events });
                    }
                    (event, Some(tracked)) => {
                        tracked.events += 1;
                        if let Some(event) = event {
                            let _ = apply(&mut tracked.saga, &event);
                        }
                    }
                    (_, None) => {}
                }
            }
        }
        Ok(rebuilt)
    }

    async fn append_event(
        &self,
        namespace: &str,
        saga_id: &str,
        position: u64,
        event: &SagaEvent,
    ) -> BrokerResult<()> {
        if self
            .broker
            .get_stream(namespace, SAGAS_STREAM)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(namespace, SAGAS_STREAM);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }
        let payload =
            serde_json::to_vec(event).map_err(|e| BrokerError::InvalidArgument(e.to_string()))?;
        let env = CloudEventEnvelope {
            id: format!("saga:{saga_id}:{position}"),
            source: "chaski://saga-orchestrator".to_owned(),
            event_type: event.event_type().to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: saga_id.to_owned(),
            correlation_id: saga_id.to_owned(),
            sender: "system:saga".to_owned(),
            time_ns: now_ns(),
            payload: Bytes::from(payload),
            ..Default::default()
        };
        let _ = self.broker.publish(namespace, SAGAS_STREAM, env).await?;
        Ok(())
    }
}

/// Answers a repeated start: the known saga, if the request describes the same one.
fn same_saga(known: SagaRecord, new: &SagaRecord) -> BrokerResult<SagaRecord> {
    let same = known.namespace == new.namespace
        && known.name == new.name
        && known.steps.len() == new.steps.len()
        && known.steps.iter().zip(&new.steps).all(|(a, b)| {
            a.name == b.name
                && a.action == b.action
                && a.compensation == b.compensation
                && a.payload == b.payload
        });
    if same {
        Ok(known)
    } else {
        Err(BrokerError::InvalidArgument(format!(
            "saga ID '{}' is already used by another saga",
            new.id
        )))
    }
}

/// Finds a step by name. Sagas of earlier versions can have a name twice, then the step with
/// `status` is meant.
fn step_index(saga: &SagaRecord, name: &str, status: SagaStepStatus) -> BrokerResult<usize> {
    let named = |s: &SagaStepState| s.name == name;
    saga.steps
        .iter()
        .position(|s| named(s) && s.status == status)
        .or_else(|| saga.steps.iter().position(named))
        .ok_or_else(|| {
            BrokerError::InvalidArgument(format!("step '{name}' not found in saga '{}'", saga.id))
        })
}

/// Applies a stored or new event. It accepts more than [`SagaOrchestrator::change`] writes, because
/// earlier versions stored repeated changes and acted on them.
fn apply(saga: &mut SagaRecord, event: &SagaEvent) -> BrokerResult<()> {
    match event {
        SagaEvent::Started { .. } => Ok(()),
        SagaEvent::StepCompleted {
            step_name,
            output,
            at_ns,
            ..
        } => apply_step_completed(saga, step_name, output.clone(), *at_ns),
        SagaEvent::StepFailed {
            step_name,
            reason,
            at_ns,
            ..
        } => apply_step_failed(saga, step_name, reason.clone(), *at_ns),
        SagaEvent::CompensationCompleted {
            step_name, at_ns, ..
        } => apply_compensation_completed(saga, step_name, *at_ns),
        SagaEvent::CompensationFailed {
            step_name,
            reason,
            at_ns,
            ..
        } => apply_compensation_failed(saga, step_name, reason, *at_ns),
    }
}

fn apply_step_completed(
    saga: &mut SagaRecord,
    step_name: &str,
    output: Value,
    at_ns: i64,
) -> BrokerResult<()> {
    if saga.status != SagaStatus::Running {
        return Err(BrokerError::InvalidArgument(format!(
            "saga '{}' is {:?}, cannot complete step '{step_name}'",
            saga.id, saga.status
        )));
    }
    let idx = step_index(saga, step_name, SagaStepStatus::InProgress)?;
    saga.steps[idx].status = SagaStepStatus::Completed;
    saga.steps[idx].output = Some(output);
    saga.updated_at_ns = at_ns;

    if let Some(next_idx) = saga
        .steps
        .iter()
        .position(|s| s.status == SagaStepStatus::Pending)
    {
        saga.steps[next_idx].status = SagaStepStatus::InProgress;
        saga.current_step_index = next_idx;
    } else {
        saga.status = SagaStatus::Completed;
    }
    Ok(())
}

fn apply_step_failed(
    saga: &mut SagaRecord,
    step_name: &str,
    reason: String,
    at_ns: i64,
) -> BrokerResult<()> {
    if saga.status != SagaStatus::Running {
        return Err(BrokerError::InvalidArgument(format!(
            "saga '{}' is {:?}, cannot fail step '{step_name}'",
            saga.id, saga.status
        )));
    }
    let idx = step_index(saga, step_name, SagaStepStatus::InProgress)?;
    saga.steps[idx].status = SagaStepStatus::Failed;
    saga.steps[idx].error = Some(reason.clone());
    saga.error = Some(reason);
    saga.updated_at_ns = at_ns;

    // Schedule compensations in reverse (LIFO) order for all completed steps that define one
    let mut to_compensate = Vec::new();
    for step in saga.steps[..idx].iter_mut().rev() {
        if step.status == SagaStepStatus::Completed && step.compensation.is_some() {
            step.status = SagaStepStatus::Compensating;
            to_compensate.push(step.name.clone());
        }
    }

    if to_compensate.is_empty() {
        saga.status = SagaStatus::Compensated;
    } else {
        saga.pending_compensations = to_compensate;
        saga.status = SagaStatus::Compensating;
    }
    Ok(())
}

fn apply_compensation_completed(
    saga: &mut SagaRecord,
    step_name: &str,
    at_ns: i64,
) -> BrokerResult<()> {
    if saga.status != SagaStatus::Compensating {
        return Err(BrokerError::InvalidArgument(format!(
            "saga '{}' is {:?}, not compensating",
            saga.id, saga.status
        )));
    }
    let idx = step_index(saga, step_name, SagaStepStatus::Compensating)?;
    let step = &mut saga.steps[idx];
    step.status = SagaStepStatus::Compensated;
    saga.pending_compensations.retain(|n| n != step_name);
    saga.updated_at_ns = at_ns;
    if saga.pending_compensations.is_empty() {
        saga.status = SagaStatus::Compensated;
    }
    Ok(())
}

fn apply_compensation_failed(
    saga: &mut SagaRecord,
    step_name: &str,
    reason: &str,
    at_ns: i64,
) -> BrokerResult<()> {
    let idx = step_index(saga, step_name, SagaStepStatus::Compensating)?;
    let step = &mut saga.steps[idx];
    step.status = SagaStepStatus::CompensationFailed;
    step.error = Some(reason.to_owned());
    saga.status = SagaStatus::Escalated;
    saga.error = Some(format!("compensation failed for '{step_name}': {reason}"));
    saga.updated_at_ns = at_ns;
    Ok(())
}
