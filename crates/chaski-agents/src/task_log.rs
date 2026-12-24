//! Task history (`_sys.tasks`) and delivery of work to agents (`agent.<agent_id>.tasks`).
//!
//! Each history event carries the whole task, and the approvals that changed with it, so the last
//! event of a task is its state. Delivery uses an ordinary stream: an agent reads it with a
//! consumer group and gets redelivery and acknowledgement like for any other event.

use std::collections::{HashMap, HashSet};

use chaski_core::{Broker, BrokerError, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};
use crate::tasks::{ApprovalRequest, TaskRecord};

/// Stream of each namespace with the history of its tasks.
pub const TASKS_STREAM: &str = "_sys.tasks";
const SOURCE: &str = "chaski://tasks";
/// Agents bridged to another broker receive their work over A2A.
const REMOTE_AGENT: &str = "a2a-remote:";
const PAGE: usize = 500;

/// Stream on which `agent_id` receives its tasks. Characters that a stream name cannot hold are
/// percent-encoded, so `spiffe://corp/a` reads `agent.spiffe:%2F%2Fcorp%2Fa.tasks`.
#[must_use]
pub fn agent_stream(agent_id: &str) -> String {
    let mut name = String::with_capacity(agent_id.len());
    for c in agent_id.chars() {
        match c {
            '%' => name.push_str("%25"),
            '/' => name.push_str("%2F"),
            '\\' => name.push_str("%5C"),
            '\0' => name.push_str("%00"),
            c => name.push(c),
        }
    }
    format!("agent.{name}.tasks")
}

/// One change of a task.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct TaskEvent {
    pub(crate) task: TaskRecord,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) approvals: Vec<ApprovalRequest>,
}

fn store(err: impl std::fmt::Display) -> AgentError {
    AgentError::Store(err.to_string())
}

async fn publish(
    broker: &Broker,
    stream: &str,
    task: &TaskRecord,
    event_id: String,
    kind: &str,
    payload: Vec<u8>,
) -> AgentResult<()> {
    let event = || CloudEventEnvelope {
        id: event_id.clone(),
        source: SOURCE.to_owned(),
        event_type: format!("chaski.task.{kind}"),
        datacontenttype: "application/json".to_owned(),
        partition_key: task.task_id.clone(),
        task_id: task.task_id.clone(),
        sender: "system:tasks".to_owned(),
        time_ns: now_ns(),
        payload: payload.clone().into(),
        ..CloudEventEnvelope::default()
    };
    match broker.publish(&task.namespace, stream, event()).await {
        Err(BrokerError::StreamNotFound { .. }) => {}
        sent => return sent.map(|_| ()).map_err(store),
    }
    let mut config = StreamConfig::new(&task.namespace, stream);
    config.schemaless = true;
    match broker.create_stream_replicated(config).await {
        Ok(_) | Err(BrokerError::StreamAlreadyExists { .. }) => {}
        Err(err) => return Err(store(err)),
    }
    broker
        .publish(&task.namespace, stream, event())
        .await
        .map(|_| ())
        .map_err(store)
}

/// Appends `event` to the history. `changed` tells a new state from other updates.
pub(crate) async fn append(broker: &Broker, event: &TaskEvent, changed: bool) -> AgentResult<()> {
    let kind = if changed {
        event.task.state.to_string().to_lowercase()
    } else {
        "updated".to_owned()
    };
    let payload = serde_json::to_vec(event).map_err(store)?;
    let id = Uuid::now_v7().to_string();
    publish(broker, TASKS_STREAM, &event.task, id, &kind, payload).await
}

/// Tells the assigned agent that `task` was assigned, steered, canceled, or that a person decided
/// about `approval`. Repeating an `event_id` has no effect.
pub(crate) async fn notify_agent(
    broker: &Broker,
    task: &TaskRecord,
    what: &str,
    event_id: &str,
    approval: Option<&ApprovalRequest>,
) -> AgentResult<()> {
    let Some(agent_id) = task
        .assigned_agent_id
        .as_deref()
        .filter(|id| !id.is_empty() && !id.starts_with(REMOTE_AGENT))
    else {
        return Ok(());
    };
    let payload = serde_json::to_vec(&json!({
        "task_id": task.task_id,
        "namespace": task.namespace,
        "agent_id": agent_id,
        "capability": task.capability,
        "input": task.input,
        "deadline_ns": task.deadline_ns,
        "signal": task.steering_signals.last().filter(|_| what == "steered"),
        "reason": if approval.is_some() { None } else { task.error.as_ref() },
        "approval": approval,
    }))
    .map_err(store)?;
    let id = event_id.to_owned();
    publish(broker, &agent_stream(agent_id), task, id, what, payload).await
}

type State = (
    HashMap<String, TaskRecord>,
    HashMap<String, ApprovalRequest>,
);

/// Reads back the state of every namespace.
pub(crate) async fn restore(broker: &Broker) -> AgentResult<State> {
    let mut tasks: HashMap<String, TaskRecord> = HashMap::new();
    let mut approvals: HashMap<String, ApprovalRequest> = HashMap::new();
    let mut unreadable = HashSet::new();
    let streams = broker.list_streams("").await.map_err(store)?;
    for config in streams.into_iter().map(|s| s.meta.config) {
        if config.name != TASKS_STREAM {
            continue;
        }
        let mut next = 1;
        loop {
            let mut page = broker
                .read_events(&config.namespace, TASKS_STREAM, next, PAGE)
                .await
                .map_err(store)?;
            page.sort_by_key(|d| d.sequence);
            let Some(last) = page.last() else { break };
            next = last.sequence + 1;
            for event in page.into_iter().filter_map(|d| d.event) {
                if event.source != SOURCE {
                    continue;
                }
                let TaskEvent {
                    mut task,
                    approvals: changed,
                } = match serde_json::from_slice(&event.payload) {
                    Ok(change) => change,
                    Err(err) => {
                        // Its earlier state is out of date and could run finished work again, so
                        // the task is left out. The other tasks do not depend on it.
                        error!(namespace = %config.namespace, task_id = %event.task_id,
                            error = %err, "ignoring a task with an unreadable history record");
                        tasks.remove(&event.task_id);
                        unreadable.insert(event.task_id);
                        continue;
                    }
                };
                if unreadable.contains(&task.task_id) {
                    continue;
                }
                // Agents register again after a restart and report their own load.
                task.holds_slot = false;
                approvals.extend(changed.into_iter().map(|a| (a.approval_id.clone(), a)));
                // The first final state wins.
                let over = tasks
                    .get(&task.task_id)
                    .is_some_and(|t| t.state.is_terminal() && t.state != task.state);
                if !over {
                    tasks.insert(task.task_id.clone(), task);
                }
            }
        }
    }
    approvals.retain(|_, a| !unreadable.contains(&a.task_id));
    let links: Vec<(String, String)> = tasks
        .values()
        .filter_map(|t| Some((t.parent_task_id.clone()?, t.task_id.clone())))
        .collect();
    for (parent, child) in links {
        if let Some(parent) = tasks.get_mut(&parent)
            && !parent.children.contains(&child)
        {
            parent.children.push(child);
        }
    }
    Ok((tasks, approvals))
}
