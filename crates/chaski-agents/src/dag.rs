//! Event-Driven DAG Workflow Orchestrator (`#142`).
//!
//! Coordinates multi-agent directed acyclic graphs with parallel fan-out,
//! automatic fan-in synchronization, deterministic Kahn topological sorting,
//! cycle detection, and audit logging to `_sys.dags`.
//!
//! Every transition is saved before it is acknowledged, so a workflow continues after a restart.
//! A repeated start of a DAG, completion or failure returns the state without a second effect.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use chaski_core::{Broker, BrokerResult, Durable, Registry, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};
use crate::saved::{self, forget_finished};

/// System stream recording every DAG lifecycle transition.
pub const DAGS_STREAM: &str = "_sys.dags";

/// Declarative definition of a single node inside a DAG workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagNodeSpec {
    /// Unique node identifier within the DAG.
    pub id: String,
    /// Action or capability executed by this node (e.g. `"research.web"`).
    pub action: String,
    /// Upstream node IDs that must complete before this node becomes `Ready`.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// Optional static input payload for this node.
    #[serde(default)]
    pub payload: Value,
}

/// Request payload to start a new DAG workflow.
#[derive(Debug, Clone, Deserialize)]
pub struct StartDagRequest {
    /// Optional explicit DAG identifier (auto-generated UUID if omitted).
    #[serde(default)]
    pub id: String,
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Human-readable workflow name.
    pub name: String,
    /// Optional correlation ID for causation tracing.
    #[serde(default)]
    pub correlation_id: String,
    /// Nodes comprising the DAG.
    pub nodes: Vec<DagNodeSpec>,
}

/// Execution state of an individual DAG node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeStatus {
    /// Waiting on one or more upstream `depends_on` nodes.
    Pending,
    /// All upstream dependencies are completed; ready for parallel execution.
    Ready,
    /// Claimed and actively executing.
    Running,
    /// Finished successfully with an output payload.
    Completed,
    /// Terminated with an error.
    Failed,
    /// Skipped because an upstream dependency failed.
    Skipped,
}

/// Overall lifecycle state of a DAG workflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DagStatus {
    /// At least one node is pending, ready, or running.
    Running,
    /// All nodes completed successfully.
    Completed,
    /// One or more nodes failed.
    Failed,
}

/// Runtime state of a single node inside a [`DagRecord`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagNodeState {
    /// Node identifier.
    pub id: String,
    /// Action/capability name.
    pub action: String,
    /// Upstream node IDs.
    pub depends_on: Vec<String>,
    /// Static input payload.
    pub payload: Value,
    /// Current node lifecycle status.
    pub status: DagNodeStatus,
    /// Output produced upon completion.
    pub output: Option<Value>,
    /// Failure reason, if failed.
    pub error: Option<String>,
    /// Last state transition timestamp (nanoseconds since epoch).
    pub updated_at_ns: i64,
}

/// Full materialized state of an event-sourced DAG workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagRecord {
    /// Unique DAG execution identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Workflow name.
    pub name: String,
    /// Optional correlation ID.
    pub correlation_id: String,
    /// Overall DAG status.
    pub status: DagStatus,
    /// Validated topological execution order.
    pub topological_order: Vec<String>,
    /// Node states indexed by `node.id` (stored in topological order).
    pub nodes: Vec<DagNodeState>,
    /// IDs of nodes currently in [`DagNodeStatus::Ready`] (eligible for parallel fan-out).
    pub ready_nodes: Vec<String>,
    /// Creation timestamp (nanoseconds).
    pub created_at_ns: i64,
    /// Last update timestamp (nanoseconds).
    pub updated_at_ns: i64,
}

impl DagRecord {
    fn node(&self, node_id: &str) -> AgentResult<&DagNodeState> {
        self.nodes
            .iter()
            .find(|n| n.id == node_id)
            .ok_or_else(|| AgentError::NotFound(format!("DAG node '{node_id}'")))
    }

    fn require_running(&self) -> AgentResult<()> {
        if self.status == DagStatus::Running {
            return Ok(());
        }
        Err(AgentError::InvalidArgument(format!(
            "DAG '{}' is not running (status={:?})",
            self.id, self.status
        )))
    }

    fn same_definition(&self, other: &Self) -> bool {
        self.namespace == other.namespace
            && self.name == other.name
            && self.correlation_id == other.correlation_id
            && self.nodes.len() == other.nodes.len()
            && self.nodes.iter().zip(&other.nodes).all(|(a, b)| {
                a.id == b.id
                    && a.action == b.action
                    && a.depends_on == b.depends_on
                    && a.payload == b.payload
            })
    }
}

/// Result returned when completing a DAG node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagTransitionResult {
    /// Updated DAG record.
    pub dag: DagRecord,
    /// Nodes that transitioned from `Pending` to `Ready` as a result of this completion (fan-in).
    pub newly_ready: Vec<String>,
}

/// Validates DAG node definitions and returns a deterministic topological order (Kahn's algorithm).
///
/// # Errors
/// Returns [`AgentError::InvalidArgument`] if the DAG is empty, has duplicate/unknown node IDs,
/// or contains a cycle.
pub fn validate_and_toposort(nodes: &[DagNodeSpec]) -> AgentResult<Vec<String>> {
    if nodes.is_empty() {
        return Err(AgentError::InvalidArgument(
            "DAG must contain at least one node".to_owned(),
        ));
    }

    let mut id_set = HashSet::with_capacity(nodes.len());
    for node in nodes {
        let trimmed = node.id.trim();
        if trimmed.is_empty() {
            return Err(AgentError::InvalidArgument(
                "DAG node id must not be empty".to_owned(),
            ));
        }
        if node.action.trim().is_empty() {
            return Err(AgentError::InvalidArgument(format!(
                "DAG node '{}' must have a non-empty action",
                node.id
            )));
        }
        if !id_set.insert(node.id.as_str()) {
            return Err(AgentError::InvalidArgument(format!(
                "duplicate DAG node id '{}'",
                node.id
            )));
        }
    }

    let mut in_degree: HashMap<&str, usize> = HashMap::with_capacity(nodes.len());
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::with_capacity(nodes.len());

    for node in nodes {
        let mut seen_deps = HashSet::new();
        let mut deg = 0usize;
        for dep in &node.depends_on {
            if dep == &node.id {
                return Err(AgentError::InvalidArgument(format!(
                    "DAG cycle detected: node '{}' depends on itself",
                    node.id
                )));
            }
            if !id_set.contains(dep.as_str()) {
                return Err(AgentError::InvalidArgument(format!(
                    "DAG node '{}' depends on unknown node '{dep}'",
                    node.id
                )));
            }
            if seen_deps.insert(dep.as_str()) {
                deg += 1;
                dependents
                    .entry(dep.as_str())
                    .or_default()
                    .push(node.id.as_str());
            }
        }
        in_degree.insert(node.id.as_str(), deg);
    }

    let mut queue: VecDeque<&str> = nodes
        .iter()
        .filter(|n| in_degree.get(n.id.as_str()).copied().unwrap_or(0) == 0)
        .map(|n| n.id.as_str())
        .collect();

    let mut order = Vec::with_capacity(nodes.len());
    while let Some(curr) = queue.pop_front() {
        order.push(curr.to_owned());
        if let Some(children) = dependents.get(curr) {
            for &child in children {
                if let Some(deg) = in_degree.get_mut(child) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        queue.push_back(child);
                    }
                }
            }
        }
    }

    if order.len() != nodes.len() {
        let cycle_nodes: Vec<&str> = in_degree
            .into_iter()
            .filter_map(|(id, deg)| (deg > 0).then_some(id))
            .collect();
        return Err(AgentError::InvalidArgument(format!(
            "DAG cycle detected involving nodes: {cycle_nodes:?}"
        )));
    }

    Ok(order)
}

/// Event-sourced DAG workflow orchestrator.
#[derive(Debug)]
pub struct DagOrchestrator {
    broker: Arc<Broker>,
    dags: Registry<DagRecord>,
}

impl DagOrchestrator {
    /// Creates a new [`DagOrchestrator`] backed by the durable [`Broker`].
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            dags: Registry::default(),
        }
    }

    /// Restores the DAGs saved in `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`chaski_core::BrokerError::ControlPlane`] if saved DAGs cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.dags = Registry::open(durable)?;
        Ok(self)
    }

    /// Validates, creates, and starts a new DAG workflow. An `id` that exists with the same
    /// definition returns the existing run.
    ///
    /// # Errors
    /// Returns [`AgentError::InvalidArgument`] if validation or cycle detection fails, or if `id`
    /// belongs to another DAG, and [`AgentError::Broker`] if the run cannot be saved.
    pub async fn start_dag(&self, req: StartDagRequest) -> AgentResult<DagRecord> {
        if req.name.trim().is_empty() {
            return Err(AgentError::InvalidArgument(
                "DAG name must not be empty".to_owned(),
            ));
        }
        let topo = validate_and_toposort(&req.nodes)?;
        let ns = normalize_namespace(&req.namespace);
        let id = if req.id.trim().is_empty() {
            format!("dag-{}", Uuid::now_v7())
        } else {
            req.id.trim().to_owned()
        };
        let now = now_ns();

        let spec_map: HashMap<&str, &DagNodeSpec> =
            req.nodes.iter().map(|n| (n.id.as_str(), n)).collect();

        let mut node_states = Vec::with_capacity(topo.len());
        let mut ready_nodes = Vec::new();
        for node_id in &topo {
            if let Some(spec) = spec_map.get(node_id.as_str()) {
                let status = if spec.depends_on.is_empty() {
                    ready_nodes.push(spec.id.clone());
                    DagNodeStatus::Ready
                } else {
                    DagNodeStatus::Pending
                };
                node_states.push(DagNodeState {
                    id: spec.id.clone(),
                    action: spec.action.clone(),
                    depends_on: spec.depends_on.clone(),
                    payload: spec.payload.clone(),
                    status,
                    output: None,
                    error: None,
                    updated_at_ns: now,
                });
            }
        }

        let record = DagRecord {
            id: id.clone(),
            namespace: ns.clone(),
            name: req.name,
            correlation_id: req.correlation_id,
            status: DagStatus::Running,
            topological_order: topo,
            nodes: node_states,
            ready_nodes,
            created_at_ns: now,
            updated_at_ns: now,
        };

        let existing = saved::change(&self.dags, |dags| {
            if let Some(existing) = dags.get(&id) {
                return if existing.same_definition(&record) {
                    Ok(Some(existing.clone()))
                } else {
                    Err(AgentError::InvalidArgument(format!(
                        "DAG '{id}' already exists with another definition"
                    )))
                };
            }
            dags.insert(id, record.clone());
            Ok(None)
        })
        .await?;
        if let Some(existing) = existing {
            return Ok(existing);
        }
        self.emit_event(
            &record,
            "dag.started",
            json!({ "ready_nodes": record.ready_nodes }),
        )
        .await;
        Ok(record)
    }

    /// Lists all DAG workflows sorted by `created_at_ns` descending.
    #[must_use]
    pub fn list_dags(&self) -> Vec<DagRecord> {
        let mut items: Vec<DagRecord> = self.dags.read(|dags| dags.values().cloned().collect());
        items.sort_by_key(|a| std::cmp::Reverse(a.created_at_ns));
        items
    }

    /// Retrieves a DAG workflow by ID.
    #[must_use]
    pub fn get_dag(&self, dag_id: &str) -> Option<DagRecord> {
        self.dags.get(dag_id)
    }

    /// Applies `change` to a DAG and saves it.
    async fn change<R: Send>(
        &self,
        dag_id: &str,
        change: impl FnOnce(&mut DagRecord) -> AgentResult<R> + Send,
    ) -> AgentResult<R> {
        saved::change(&self.dags, |dags| {
            let dag = dags
                .get_mut(dag_id)
                .ok_or_else(|| AgentError::NotFound(format!("DAG '{dag_id}'")))?;
            let out = change(dag)?;
            if dag.status != DagStatus::Running {
                forget_finished(dags, |dag| {
                    (dag.status != DagStatus::Running).then_some(dag.updated_at_ns)
                });
            }
            Ok(out)
        })
        .await
    }

    /// Marks a `Ready` node as `Running`.
    ///
    /// # Errors
    /// Returns [`AgentError::NotFound`] or [`AgentError::InvalidArgument`] on invalid transitions,
    /// and [`AgentError::Broker`] if the change cannot be saved.
    pub async fn start_node(&self, dag_id: &str, node_id: &str) -> AgentResult<DagRecord> {
        let updated = self
            .change(dag_id, |dag| {
                dag.require_running()?;
                let now = now_ns();
                let node = dag
                    .nodes
                    .iter_mut()
                    .find(|n| n.id == node_id)
                    .ok_or_else(|| AgentError::NotFound(format!("DAG node '{node_id}'")))?;
                if node.status != DagNodeStatus::Ready {
                    return Err(AgentError::InvalidArgument(format!(
                        "node '{node_id}' is {:?}, expected Ready",
                        node.status
                    )));
                }
                node.status = DagNodeStatus::Running;
                node.updated_at_ns = now;
                dag.updated_at_ns = now;
                refresh_ready_nodes(dag);
                Ok(dag.clone())
            })
            .await?;

        self.emit_event(&updated, "dag.node.started", json!({ "node_id": node_id }))
            .await;
        Ok(updated)
    }

    /// Marks a `Ready` or `Running` node as `Completed`, promoting any downstream fan-in nodes
    /// whose dependencies are now all satisfied.
    ///
    /// # Errors
    /// Returns [`AgentError::NotFound`] or [`AgentError::InvalidArgument`] on invalid transitions,
    /// and [`AgentError::Broker`] if the change cannot be saved.
    pub async fn complete_node(
        &self,
        dag_id: &str,
        node_id: &str,
        output: Value,
    ) -> AgentResult<DagTransitionResult> {
        let (updated, newly_ready, changed) = self
            .change(dag_id, |dag| {
                // The caller may not have received the first answer.
                if dag.node(node_id)?.status == DagNodeStatus::Completed
                    && dag.node(node_id)?.output.as_ref() == Some(&output)
                {
                    let unlocked = dag.nodes.iter().filter(|n| {
                        n.status == DagNodeStatus::Ready
                            && n.depends_on.iter().any(|d| d == node_id)
                    });
                    let unlocked = unlocked.map(|n| n.id.clone()).collect();
                    return Ok((dag.clone(), unlocked, false));
                }
                dag.require_running()?;

                let now = now_ns();
                {
                    let node = dag
                        .nodes
                        .iter_mut()
                        .find(|n| n.id == node_id)
                        .ok_or_else(|| AgentError::NotFound(format!("DAG node '{node_id}'")))?;
                    if !matches!(node.status, DagNodeStatus::Ready | DagNodeStatus::Running) {
                        return Err(AgentError::InvalidArgument(format!(
                            "node '{node_id}' is {:?}, expected Ready or Running",
                            node.status
                        )));
                    }
                    node.status = DagNodeStatus::Completed;
                    node.output = Some(output);
                    node.updated_at_ns = now;
                }

                let completed_ids: HashSet<String> = dag
                    .nodes
                    .iter()
                    .filter(|n| n.status == DagNodeStatus::Completed)
                    .map(|n| n.id.clone())
                    .collect();

                let mut newly_ready = Vec::new();
                for node in &mut dag.nodes {
                    if node.status == DagNodeStatus::Pending
                        && node
                            .depends_on
                            .iter()
                            .all(|dep| completed_ids.contains(dep))
                    {
                        node.status = DagNodeStatus::Ready;
                        node.updated_at_ns = now;
                        newly_ready.push(node.id.clone());
                    }
                }

                refresh_ready_nodes(dag);
                let all_done = dag
                    .nodes
                    .iter()
                    .all(|n| n.status == DagNodeStatus::Completed);
                if all_done {
                    dag.status = DagStatus::Completed;
                }
                dag.updated_at_ns = now;
                Ok((dag.clone(), newly_ready, true))
            })
            .await?;

        if changed {
            self.emit_event(
                &updated,
                "dag.node.completed",
                json!({ "node_id": node_id, "newly_ready": newly_ready }),
            )
            .await;
            if updated.status == DagStatus::Completed {
                self.emit_event(&updated, "dag.completed", json!({})).await;
            }
        }

        Ok(DagTransitionResult {
            dag: updated,
            newly_ready,
        })
    }

    /// Marks a node as `Failed`, skips all pending downstream nodes, and fails the DAG.
    ///
    /// # Errors
    /// Returns [`AgentError::NotFound`] or [`AgentError::InvalidArgument`] on invalid transitions,
    /// and [`AgentError::Broker`] if the change cannot be saved.
    pub async fn fail_node(
        &self,
        dag_id: &str,
        node_id: &str,
        reason: &str,
    ) -> AgentResult<DagRecord> {
        let (updated, changed) = self
            .change(dag_id, |dag| {
                if dag.node(node_id)?.status == DagNodeStatus::Failed {
                    return Ok((dag.clone(), false));
                }
                dag.require_running()?;
                if dag.node(node_id)?.status == DagNodeStatus::Completed {
                    return Err(AgentError::InvalidArgument(format!(
                        "node '{node_id}' is already completed"
                    )));
                }

                let now = now_ns();
                {
                    let node = dag
                        .nodes
                        .iter_mut()
                        .find(|n| n.id == node_id)
                        .ok_or_else(|| AgentError::NotFound(format!("DAG node '{node_id}'")))?;
                    node.status = DagNodeStatus::Failed;
                    node.error = Some(reason.to_owned());
                    node.updated_at_ns = now;
                }

                for node in &mut dag.nodes {
                    if matches!(node.status, DagNodeStatus::Pending | DagNodeStatus::Ready) {
                        node.status = DagNodeStatus::Skipped;
                        node.updated_at_ns = now;
                    }
                }
                dag.status = DagStatus::Failed;
                dag.updated_at_ns = now;
                refresh_ready_nodes(dag);
                Ok((dag.clone(), true))
            })
            .await?;

        if changed {
            self.emit_event(
                &updated,
                "dag.failed",
                json!({ "node_id": node_id, "reason": reason }),
            )
            .await;
        }
        Ok(updated)
    }

    async fn emit_event(&self, dag: &DagRecord, event_type: &str, details: Value) {
        if self
            .broker
            .get_stream(&dag.namespace, DAGS_STREAM)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(&dag.namespace, DAGS_STREAM);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }

        let payload = serde_json::to_vec(&json!({
            "dag_id": dag.id,
            "name": dag.name,
            "status": dag.status,
            "details": details,
        }))
        .unwrap_or_default();

        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://dag-orchestrator".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: dag.id.clone(),
            correlation_id: dag.correlation_id.clone(),
            payload: payload.into(),
            time_ns: now_ns(),
            ..Default::default()
        };

        let _ = self.broker.publish(&dag.namespace, DAGS_STREAM, env).await;
    }
}

fn refresh_ready_nodes(dag: &mut DagRecord) {
    dag.ready_nodes = dag
        .nodes
        .iter()
        .filter(|n| n.status == DagNodeStatus::Ready)
        .map(|n| n.id.clone())
        .collect();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn cycle_detection_rejects_cycles_and_self_loops() {
        let cycle = vec![
            DagNodeSpec {
                id: "a".to_owned(),
                action: "step.a".to_owned(),
                depends_on: vec!["c".to_owned()],
                payload: Value::Null,
            },
            DagNodeSpec {
                id: "b".to_owned(),
                action: "step.b".to_owned(),
                depends_on: vec!["a".to_owned()],
                payload: Value::Null,
            },
            DagNodeSpec {
                id: "c".to_owned(),
                action: "step.c".to_owned(),
                depends_on: vec!["b".to_owned()],
                payload: Value::Null,
            },
        ];
        assert!(validate_and_toposort(&cycle).is_err());

        let self_loop = vec![DagNodeSpec {
            id: "x".to_owned(),
            action: "step.x".to_owned(),
            depends_on: vec!["x".to_owned()],
            payload: Value::Null,
        }];
        assert!(validate_and_toposort(&self_loop).is_err());
    }

    #[tokio::test]
    async fn diamond_dag_parallel_fan_out_and_fan_in() {
        let dir = tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let broker = Broker::open(dir.path()).unwrap_or_else(|e| panic!("open: {e}"));
        let orch = DagOrchestrator::new(broker);

        // Diamond: ingest -> {research_a, research_b} -> synthesize
        let dag = orch
            .start_dag(StartDagRequest {
                id: "dag-diamond".to_owned(),
                namespace: "default".to_owned(),
                name: "market-research".to_owned(),
                correlation_id: "corr-1".to_owned(),
                nodes: vec![
                    DagNodeSpec {
                        id: "ingest".to_owned(),
                        action: "doc.ingest".to_owned(),
                        depends_on: vec![],
                        payload: json!({}),
                    },
                    DagNodeSpec {
                        id: "research_a".to_owned(),
                        action: "agent.web".to_owned(),
                        depends_on: vec!["ingest".to_owned()],
                        payload: json!({}),
                    },
                    DagNodeSpec {
                        id: "research_b".to_owned(),
                        action: "agent.sec_filings".to_owned(),
                        depends_on: vec!["ingest".to_owned()],
                        payload: json!({}),
                    },
                    DagNodeSpec {
                        id: "synthesize".to_owned(),
                        action: "agent.report".to_owned(),
                        depends_on: vec!["research_a".to_owned(), "research_b".to_owned()],
                        payload: json!({}),
                    },
                ],
            })
            .await
            .unwrap_or_else(|e| panic!("start_dag: {e}"));

        assert_eq!(dag.ready_nodes, vec!["ingest"]);

        // Complete root -> fan-out unlocks both research_a and research_b in parallel!
        let r1 = orch
            .complete_node(&dag.id, "ingest", json!({"ok": true}))
            .await
            .unwrap_or_else(|e| panic!("complete ingest: {e}"));
        assert_eq!(r1.newly_ready, vec!["research_a", "research_b"]);

        // Complete research_a -> synthesize still waits for research_b
        let r2 = orch
            .complete_node(&dag.id, "research_a", json!({"facts": 3}))
            .await
            .unwrap_or_else(|e| panic!("complete research_a: {e}"));
        assert_eq!(r2.newly_ready, Vec::<String>::new());

        // Complete research_b -> fan-in unlocks synthesize!
        let r3 = orch
            .complete_node(&dag.id, "research_b", json!({"filings": 2}))
            .await
            .unwrap_or_else(|e| panic!("complete research_b: {e}"));
        assert_eq!(r3.newly_ready, vec!["synthesize"]);

        // Complete synthesize -> DAG completes!
        let r4 = orch
            .complete_node(&dag.id, "synthesize", json!({"report": "done"}))
            .await
            .unwrap_or_else(|e| panic!("complete synthesize: {e}"));
        assert_eq!(r4.dag.status, DagStatus::Completed);
    }
}
