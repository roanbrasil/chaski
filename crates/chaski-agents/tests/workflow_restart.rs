//! DAGs and gather barriers continue after a restart, and repeated calls have no second effect.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chaski_agents::{
    CreateGatherRequest, DagOrchestrator, DagStatus, GatherCoordinator, GatherStatus,
    StartDagRequest,
};
use chaski_core::{
    Broker, BrokerError, BrokerResult, Durable, RegistryStore, SchemaValidator, ValidatedSchema,
    now_ns,
};
use chaski_log::StreamConfig;
use serde_json::json;
use tempfile::tempdir;

#[derive(Debug, Default)]
struct Memory(Mutex<HashMap<String, Vec<u8>>>);

impl RegistryStore for Memory {
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().insert(key.into(), value.into());
        Ok(())
    }
}

fn dags(broker: &Arc<Broker>, store: &Arc<Memory>) -> DagOrchestrator {
    DagOrchestrator::new(Arc::clone(broker))
        .with_durable(Durable::new(store.clone(), "dags"))
        .unwrap()
}

fn gathers(broker: &Arc<Broker>, store: &Arc<Memory>) -> GatherCoordinator {
    GatherCoordinator::new(Arc::clone(broker))
        .with_durable(Durable::new(store.clone(), "gathers"))
        .unwrap()
}

fn report(name: &str) -> StartDagRequest {
    serde_json::from_value(json!({ "id": "d", "name": name, "nodes": [
        { "id": "read", "action": "read" },
        { "id": "write", "action": "write", "depends_on": ["read"] },
    ] }))
    .unwrap()
}

fn barrier(target: &str, timeout_ms: u64) -> CreateGatherRequest {
    serde_json::from_value(json!({
        "id": "g", "correlation_id": "c", "target_stream": target,
        "expected_sources": ["one", "two"], "timeout_ms": timeout_ms,
    }))
    .unwrap()
}

async fn results(broker: &Broker, stream: &str) -> Vec<String> {
    let events = broker.read_events("default", stream, 1, 100).await;
    let events = events.unwrap().into_iter();
    events.map(|e| e.event.unwrap().event_type).collect()
}

#[tokio::test]
async fn a_dag_continues_after_a_restart() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let store = Arc::default();
    let before = dags(&broker, &store);
    before.start_dag(report("a")).await.unwrap();
    before.start_node("d", "read").await.unwrap();
    before.complete_node("d", "read", json!(1)).await.unwrap();
    drop(before);

    let after = dags(&broker, &store);
    assert_eq!(after.get_dag("d").unwrap().ready_nodes, ["write"]);
    // The worker did not get the answer and repeats its calls.
    let again = after.complete_node("d", "read", json!(1)).await.unwrap();
    assert_eq!(again.newly_ready, ["write"]);
    assert!(after.complete_node("d", "read", json!(2)).await.is_err());
    assert_eq!(
        after.start_dag(report("a")).await.unwrap().ready_nodes,
        ["write"]
    );
    assert!(after.start_dag(report("b")).await.is_err());

    after.complete_node("d", "write", json!(2)).await.unwrap();
    let again = after.complete_node("d", "write", json!(2)).await.unwrap();
    assert_eq!(again.dag.status, DagStatus::Completed);
    assert!(after.fail_node("d", "write", "late").await.is_err());
    assert_eq!(after.get_dag("d").unwrap().status, DagStatus::Completed);
    assert_eq!(
        results(&broker, "_sys.dags").await,
        [
            "dag.started",
            "dag.node.started",
            "dag.node.completed",
            "dag.node.completed",
            "dag.completed"
        ]
    );
}

#[tokio::test]
async fn a_barrier_continues_after_a_restart() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let store = Arc::default();
    let before = gathers(&broker, &store);
    before.create(barrier("out", 0)).await.unwrap();
    before.contribute("g", "one", json!(1)).await.unwrap();
    drop(before);

    let after = gathers(&broker, &store);
    assert_eq!(
        after
            .create(barrier("out", 0))
            .await
            .unwrap()
            .contributions
            .len(),
        1
    );
    assert!(after.create(barrier("other", 0)).await.is_err());
    for _ in 0..2 {
        let done = after.contribute("g", "two", json!(2)).await.unwrap();
        assert_eq!(
            (done.status, done.emitted_sequence),
            (GatherStatus::Completed, Some(1))
        );
    }
    after.sweep_timeouts(now_ns()).await;
    assert_eq!(results(&broker, "out").await, ["gather.completed"]);
}

#[tokio::test]
async fn a_deadline_that_passed_during_a_stop_takes_effect() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let store = Arc::default();
    let before = gathers(&broker, &store);
    let created = before.create(barrier("out", 1_000)).await.unwrap();
    before.contribute("g", "one", json!(1)).await.unwrap();
    drop(before);

    let after = gathers(&broker, &store);
    let late = created.deadline_ns.unwrap() + 1;
    let resolved = after.sweep_timeouts(late).await;
    assert_eq!(resolved[0].status, GatherStatus::TimedOutPartial);
    assert!(after.sweep_timeouts(late).await.is_empty());
    assert_eq!(results(&broker, "out").await, ["gather.partial_timeout"]);
}

/// Refuses every event until it is opened.
#[derive(Default)]
struct Gate(AtomicBool);

impl SchemaValidator for Gate {
    fn validate_publish(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: &[u8],
    ) -> BrokerResult<ValidatedSchema> {
        if self.0.load(Ordering::SeqCst) {
            return Ok(ValidatedSchema {
                schema_id: 1,
                pii_fields: Vec::new(),
            });
        }
        Err(BrokerError::SchemaValidation("closed".to_owned()))
    }
}

#[tokio::test]
async fn a_result_that_was_not_stored_is_stored_after_the_restart() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let gate = Arc::<Gate>::default();
    broker.set_schema_validator(gate.clone()).await;
    let mut target = StreamConfig::new("default", "out");
    target.schemaless = false;
    broker.create_stream(target).unwrap();
    let store = Arc::default();
    let before = gathers(&broker, &store);
    before.create(barrier("out", 0)).await.unwrap();
    before.contribute("g", "one", json!(1)).await.unwrap();
    let done = before.contribute("g", "two", json!(2)).await.unwrap();
    assert_eq!(
        (done.status, done.emitted_sequence),
        (GatherStatus::Completed, None)
    );
    drop(before);

    gate.0.store(true, Ordering::SeqCst);
    let after = gathers(&broker, &store);
    after.sweep_timeouts(now_ns()).await;
    assert_eq!(after.get("g").unwrap().emitted_sequence, Some(1));
    assert_eq!(results(&broker, "out").await, ["gather.completed"]);
}
