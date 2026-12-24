//! What a crash in the middle of a change leaves behind, and how the next start completes it.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use chaski_agents::{
    AgentRegistry, NewTask, TASKS_STREAM, TaskManager, TaskRecord, TaskState, agent_stream,
};
use chaski_core::Broker;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::{Value, json};

async fn open(broker: &Arc<Broker>) -> TaskManager {
    TaskManager::open(Arc::clone(broker), Arc::new(AgentRegistry::new()))
        .await
        .unwrap()
}

async fn submit(tasks: &TaskManager, parent: Option<&TaskRecord>) -> TaskRecord {
    let new = NewTask {
        namespace: "default".into(),
        capability: "work".into(),
        assigned_agent_id: Some("worker".into()),
        parent_task_id: parent.map(|p| p.task_id.clone()),
        ..NewTask::default()
    };
    tasks.submit(new).await.unwrap()
}

async fn events(broker: &Broker, stream: &str) -> Vec<CloudEventEnvelope> {
    let mut page = broker.read_events("default", stream, 1, 500).await.unwrap();
    page.sort_by_key(|d| d.sequence);
    page.into_iter().filter_map(|d| d.event).collect()
}

/// Appends the change that the broker stored last before it died.
async fn store_change(broker: &Broker, change: impl FnOnce(&mut Value)) {
    let mut event = events(broker, TASKS_STREAM).await.pop().unwrap();
    let mut payload: Value = serde_json::from_slice(&event.payload).unwrap();
    change(&mut payload["task"]);
    let at = payload["task"]["updated_at_ns"].as_i64().unwrap();
    payload["task"]["updated_at_ns"] = json!(at + 1);
    event.id = format!("last-change-{at}");
    event.payload = serde_json::to_vec(&payload).unwrap().into();
    broker
        .publish("default", TASKS_STREAM, event)
        .await
        .unwrap();
}

async fn count(broker: &Broker, kind: &str) -> usize {
    let events = events(broker, &agent_stream("worker")).await;
    events.iter().filter(|e| e.event_type == kind).count()
}

#[tokio::test]
async fn an_agent_learns_of_a_change_stored_just_before_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    submit(&open(&broker).await, None).await;

    let signal = json!([{ "signal_id": "s1", "kind": "note", "payload": 1, "sender": "a",
                          "timestamp_ns": 1 }]);
    store_change(&broker, |task| task["steering_signals"] = signal).await;
    for _ in 0..2 {
        open(&broker).await;
        assert_eq!(count(&broker, "chaski.task.steered").await, 1);
    }

    submit(&open(&broker).await, None).await;
    let mut last = None;
    store_change(&broker, |task| {
        task["state"] = json!("CANCELED");
        last = task["task_id"].as_str().map(str::to_owned);
    })
    .await;
    for _ in 0..2 {
        let tasks = open(&broker).await;
        let task = tasks.get_task(last.as_ref().unwrap()).await.unwrap();
        assert_eq!(task.state, TaskState::Canceled);
        assert_eq!(count(&broker, "chaski.task.canceled").await, 1);
    }
    assert_eq!(count(&broker, "chaski.task.assigned").await, 2);
}

#[tokio::test]
async fn a_task_is_canceled_only_after_everything_below_it() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let tasks = open(&broker).await;
    let root = submit(&tasks, None).await;
    let child = submit(&tasks, Some(&root)).await;
    let grandchild = submit(&tasks, Some(&child)).await;
    let canceled = tasks.cancel_task(&root.task_id, "stop").await.unwrap();
    assert_eq!(canceled[0], root.task_id);

    // A crash between two of these leaves the root open, so that the cancellation is repeated.
    let order: Vec<String> = events(&broker, TASKS_STREAM)
        .await
        .into_iter()
        .filter(|e| e.event_type == "chaski.task.canceled")
        .map(|e| e.task_id)
        .collect();
    assert_eq!(order, [grandchild.task_id, child.task_id, root.task_id]);
}
