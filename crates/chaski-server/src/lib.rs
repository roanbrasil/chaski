//! Single-binary Chaski broker server library.

pub mod a2a_http;
mod actions_http;
pub mod agentic_publish_http;
pub mod agents_http;
pub mod ai_http;
pub mod auth_http;
mod boundary;
pub mod budget_http;
mod client_addresses;
pub mod cluster_http;
pub mod commerce_http;
pub mod config;
pub mod connect_http;
pub mod context_http;
pub mod context_selector_http;
pub mod dag_http;
pub mod db_http;
pub mod discovery_http;
pub mod eip_http;
pub mod eval_http;
mod forks_http;
pub mod gather_http;
pub mod grpc;
pub mod gulli_http;
pub mod http;
pub mod inbox_http;
pub mod ingest_http;
pub mod mcp_http;
pub mod memory_http;
mod ndjson;
pub mod obs_http;
pub mod openapi_http;
mod openapi_ops;
pub mod pipes_http;
mod pricing_http;
pub mod prompts_http;
mod publish_timing;
pub mod reflection_http;
pub mod saga_http;
pub mod scheduler_http;
mod schema_governance;
pub mod schema_http;
pub mod schema_replication;
mod security_profile;
pub mod semantic_cache_http;
mod semantic_delivery;
pub mod semantic_drift_http;
pub mod semantic_idempotency_http;
mod snapshot_fetch;
pub mod snapshot_http;
pub mod storm_guard_http;
mod stream_access;
mod subscription_preview;
pub mod ui;
mod upgrade;
pub mod webhooks_http;
pub mod windows_http;

use std::future::{Future, IntoFuture};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chaski_agents::{
    AgentRegistry, BudgetGuard, CosineSemanticRouter, DagOrchestrator, GatherCoordinator, KV_KIND,
    KvStore, ObjectStore, PromptRegistry, ReplicatedKv, SagaOrchestrator, TaskManager,
    VectorMemoryStore,
};
use chaski_auth::{SealedStore, SecurityManager};
use chaski_core::actions::{ACTIONS_KIND, ActionLedger, ApprovalRules};
use chaski_core::{
    Broker, CoalescingWindowEngine, Durable, DurableInbox, EventPipeEngine, EventScheduler,
    MessageSplitterEngine, PriorityQueueEngine, REGISTRY_KIND, ReflectionGuard, RegistryControl,
    WireTapEngine, now_ns,
};
use chaski_db::ChaskiDb;
use chaski_gateway_a2a::A2aGateway;
use chaski_gateway_ai::{
    AiGateway, InMemorySemanticCache, JsonOutputGuardrail, MockEchoProvider, PiiRedactionGuardrail,
    PromptInjectionGuardrail,
};
use chaski_gateway_mcp::McpGateway;
use chaski_log::{EmbeddedLogStore, RaftNode, SingleNodeTransport};
use chaski_proto::v1::admin_service_server::AdminServiceServer;
use chaski_proto::v1::broker_service_server::BrokerServiceServer;
use chaski_schema::SchemaRegistry;
use tokio::net::TcpListener;
use tonic::transport::Server as TonicServer;
use tracing::{info, warn};

pub use client_addresses::{ClientAddresses, LEADER_HEADER};
pub use cluster_http::{ClusterConfig, HttpRaftTransport};
pub use config::{ServerConfig, Version};
use grpc::{GrpcAdminService, GrpcBrokerService};

/// Handle returned by [`spawn_server`] containing bound listener addresses (useful when binding `:0`).
#[derive(Debug)]
pub struct RunningServer {
    /// Bound gRPC address.
    pub grpc_addr: SocketAddr,
    /// Bound HTTP/SSE/WS address.
    pub http_addr: SocketAddr,
    /// Shared broker instance.
    pub broker: Arc<Broker>,
    /// Shared schema registry instance.
    pub schema_registry: Arc<SchemaRegistry>,
    /// Shared agent registry.
    pub agent_registry: Arc<AgentRegistry>,
    /// Shared task & HITL manager.
    pub task_manager: Arc<TaskManager>,
    /// Built-in AI Gateway.
    pub ai_gateway: Arc<AiGateway>,
    /// Built-in MCP `2026-07-28` Server & Proxy Gateway.
    pub mcp_gateway: Arc<McpGateway>,
    /// Built-in A2A `v1.0` Server & Client Federation Gateway.
    pub a2a_gateway: Arc<A2aGateway>,
    /// Central Security, RBAC/ACL, and Tamper-Evident Audit manager.
    pub security: Arc<SecurityManager>,
    /// Local Raft consensus node (standalone 1-node leader by default; multi-node ready).
    pub raft_node: Arc<RaftNode>,
    /// HTTP Raft peer transport when running in multi-node cluster mode.
    pub raft_transport: Option<Arc<HttpRaftTransport>>,
    /// Addresses for clients, which a follower names when it refuses a call.
    pub client_addresses: Arc<ClientAddresses>,
    /// Durable recurring event scheduler & workflow timers (`_sys.timers`).
    pub scheduler: Arc<EventScheduler>,
    /// Long-term vector memory store for AI agents (`_sys.memory`).
    pub memory_store: Arc<VectorMemoryStore>,
    /// Declarative stream-to-stream Event Pipe engine.
    pub pipes: Arc<EventPipeEngine>,
    /// Event-Sourced Saga Orchestrator (`_sys.sagas`).
    pub sagas: Arc<SagaOrchestrator>,
    /// Event Coalescing, Debouncing & Windowed Micro-Batching Engine.
    pub windows: Arc<CoalescingWindowEngine>,
    /// Scatter-Gather / Fan-In Barrier Coordinator.
    pub gathers: Arc<GatherCoordinator>,
    /// Schema-Guided Self-Correction / Reflection Guard.
    pub reflection: Arc<ReflectionGuard>,
    /// Two-Phase Budget Reservation & Settlement Guard (`_sys.budgets`).
    pub budgets: Arc<BudgetGuard>,
    /// Join handle for the server task.
    pub handle: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl RunningServer {
    /// Waits for a server that was told to stop, then closes its broker. After this, another
    /// server can start on the same directory in this process.
    ///
    /// # Errors
    /// Returns the error the server ended with, a storage error, or an error if something still
    /// uses the broker after `wait`.
    pub async fn stopped(self, wait: std::time::Duration) -> anyhow::Result<()> {
        let (broker, handle) = self.into_broker();
        handle.await??;
        broker.close(wait).await?;
        Ok(())
    }

    /// Drops every other part of the server.
    fn into_broker(self) -> (Arc<Broker>, tokio::task::JoinHandle<anyhow::Result<()>>) {
        (self.broker, self.handle)
    }
}

/// Runs both gRPC and HTTP/SSE/WS servers until `shutdown` resolves, then flushes the log.
///
/// # Errors
/// Returns an error if storage cannot be opened or listeners fail to bind.
pub async fn run_server<F>(config: ServerConfig, shutdown: F) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let cluster = ClusterConfig::from_env()?;
    let quorum = match std::env::var("CHASKI_CLUSTER_QUORUM").as_deref() {
        Ok("true") => true,
        Ok("false") | Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("CHASKI_CLUSTER_QUORUM must be true or false"),
    };
    anyhow::ensure!(
        quorum || cluster.peers.is_empty(),
        "CHASKI_CLUSTER_PEERS needs CHASKI_CLUSTER_QUORUM=true. Without it, events are stored on this node only. For a standalone broker, remove CHASKI_CLUSTER_PEERS"
    );
    let running = if quorum {
        spawn_quorum_server(config, cluster, shutdown).await?
    } else {
        spawn_server_with_cluster(config, cluster, shutdown).await?
    };
    running.handle.await?
}

/// Spawns both gRPC and HTTP/SSE/WS servers in standalone mode, returning their bound addresses.
///
/// # Errors
/// Returns an error if storage cannot be opened or listeners fail to bind.
pub async fn spawn_server<F>(config: ServerConfig, shutdown: F) -> anyhow::Result<RunningServer>
where
    F: Future<Output = ()> + Send + 'static,
{
    spawn_server_with_cluster(config, ClusterConfig::standalone(), shutdown).await
}

/// Spawns both gRPC and HTTP/SSE/WS servers with explicit Raft cluster peer configuration.
///
/// # Errors
/// Returns an error if storage cannot be opened or listeners fail to bind.
#[allow(clippy::too_many_lines)]
pub async fn spawn_server_with_cluster<F>(
    config: ServerConfig,
    cluster: ClusterConfig,
    shutdown: F,
) -> anyhow::Result<RunningServer>
where
    F: Future<Output = ()> + Send + 'static,
{
    launch(config, cluster, shutdown, false).await
}

/// Experimental HTTP and gRPC data plane for a trusted isolated cluster.
/// Provision identical stream definitions on all members before writing.
/// Only the ordered record log is replicated. Use a separate directory.
///
/// # Errors
/// Rejects split storage, invalid membership and unavailable local storage.
pub async fn spawn_quorum_server<F>(
    mut config: ServerConfig,
    cluster: ClusterConfig,
    shutdown: F,
) -> anyhow::Result<RunningServer>
where
    F: Future<Output = ()> + Send + 'static,
{
    config.data_dir = config.data_dir.join(QUORUM_DIR);
    launch(config, cluster, shutdown, true).await
}

#[allow(clippy::too_many_lines)]
async fn launch<F>(
    config: ServerConfig,
    cluster: ClusterConfig,
    shutdown: F,
    replicate: bool,
) -> anyhow::Result<RunningServer>
where
    F: Future<Output = ()> + Send + 'static,
{
    let credential = security_profile::credential(&config)?;
    let raft_secret = cluster.secret();
    let metadata = std::env::var_os("CHASKI_METADATA_DIR").map(std::path::PathBuf::from);
    // In a cluster the registry exists before the broker: its handler must be registered before
    // the node recovers, so that entries replayed at startup reach it. Elsewhere it opens after
    // the broker, because split storage requires the directories to be empty until then.
    let early_schemas = if replicate {
        std::fs::create_dir_all(&config.data_dir)?;
        let registry = Arc::new(SchemaRegistry::open(&config.data_dir.join("schemas.redb"))?);
        let control = schema_replication::SchemaControl::new(Arc::clone(&registry));
        Some((registry, control))
    } else {
        None
    };
    // The same holds for permissions.
    let cluster_security = if replicate {
        Some(SecurityManager::replicated_store(
            &config.data_dir.join("security.redb"),
        )?)
    } else {
        None
    };
    let cluster_grants = if replicate && credential.is_some() {
        Some(stream_access::replicated(&config.data_dir)?)
    } else {
        None
    };
    let open_actions = || {
        let rules = std::env::var("CHASKI_ACTION_APPROVALS").unwrap_or_default();
        let ledger = ActionLedger::open(&config.data_dir.join("actions.redb"))?;
        anyhow::Ok(Arc::new(ledger.with_rules(ApprovalRules::parse(&rules)?)))
    };
    let cluster_actions = replicate.then(open_actions).transpose()?;
    let cluster_kv = if replicate {
        let store = KvStore::open_replicated(&config.data_dir.join("state.redb"))?;
        Some(Arc::new(ReplicatedKv::clustered(store)))
    } else {
        None
    };
    let open_control = || {
        SealedStore::open(&config.data_dir.join("control-plane.redb"))
            .map(Arc::new)
            .map_err(|e| anyhow::anyhow!("cannot open control-plane store: {e}"))
    };
    let cluster_registries = if replicate {
        Some(RegistryControl::new(open_control()?))
    } else {
        None
    };
    let (broker, replicated) = if replicate {
        anyhow::ensure!(
            metadata.is_none() && !cluster.peers.contains_key(&cluster.node_id),
            "quorum requires dedicated storage and remote peers only"
        );
        let transport = Arc::new(HttpRaftTransport::with_secret(
            cluster.peers.clone(),
            raft_secret.clone(),
        ));
        let (broker, node) = Broker::open_quorum_with(
            &config.data_dir,
            cluster.node_id,
            cluster.peers.keys().copied().collect(),
            transport.clone(),
            early_schemas
                .iter()
                .map(|(_, control)| (schema_replication::PREFIX.to_owned(), control.clone() as _))
                .chain(
                    cluster_security
                        .iter()
                        .map(|s| (chaski_auth::SECURITY_KIND.to_owned(), s.clone() as _)),
                )
                .chain(
                    cluster_grants
                        .iter()
                        .map(|s| (stream_access::KIND.to_owned(), s.clone() as _)),
                )
                .chain(
                    cluster_actions
                        .iter()
                        .map(|a| (ACTIONS_KIND.to_owned(), a.clone() as _)),
                )
                .chain(
                    cluster_registries
                        .iter()
                        .map(|r| (REGISTRY_KIND.to_owned(), r.clone() as _)),
                )
                .chain(
                    cluster_kv
                        .iter()
                        .map(|kv| (KV_KIND.to_owned(), kv.clone() as _)),
                )
                .collect(),
        )
        .await?;
        (broker, Some((node, Some(transport))))
    } else {
        (
            Broker::open_profile(&config.data_dir, false, metadata.as_deref())?,
            None,
        )
    };
    configure_ingress(&broker, replicate)?;
    let (schema_registry, schema_control) = if let Some(pair) = early_schemas {
        pair
    } else {
        let registry = Arc::new(SchemaRegistry::open(&config.data_dir.join("schemas.redb"))?);
        let control = schema_replication::SchemaControl::new(Arc::clone(&registry));
        (registry, control)
    };
    let schema_writer =
        schema_replication::SchemaWriter::new(Arc::clone(&schema_registry), schema_control);
    if replicate {
        schema_writer.attach(Arc::clone(&broker));
    }
    let governance = schema_governance::Governance::load(&broker)?;
    let access = stream_access::Access::load(
        &config.data_dir,
        &broker,
        &schema_registry,
        credential,
        cluster_grants.as_ref(),
    )
    .await?;
    let validator: Arc<dyn chaski_core::SchemaValidator> = schema_registry.clone();
    broker.set_schema_validator(validator).await;

    let security = if let Some(cluster) = &cluster_security {
        SecurityManager::open_replicated(Arc::clone(&broker), access.is_some(), cluster).await?
    } else {
        Arc::new(SecurityManager::open(
            Arc::clone(&broker),
            access.is_some(),
            &config.data_dir.join("security.redb"),
        )?)
    };
    security_profile::check_exposure(&config, security.is_enforcing())?;
    security.require_audit(security_profile::audit_required()?);
    cluster_http::check_exposure(&cluster, security.is_enforcing(), config.http_addr)?;
    // A standalone broker opens it only now: split storage must find its directories empty.
    let durable: Box<dyn Fn(&'static str) -> Durable + Send + Sync> =
        if let Some(registries) = cluster_registries {
            registries.attach(&broker);
            Box::new(move |key| Durable::replicated(Arc::clone(&registries), key))
        } else {
            let control = open_control()?;
            upgrade::import_registrations(&config.data_dir, security.store().as_deref(), &control)?;
            Box::new(move |key| Durable::new(control.clone(), key))
        };

    let delivery_store = match std::env::var("CHASKI_NATIVE_ROUTING").as_deref() {
        Ok("true") if access.is_some() => Some(Arc::new(KvStore::open(
            &config.data_dir.join("routes.redb"),
        )?)),
        Ok("false") | Err(std::env::VarError::NotPresent) => None,
        _ => anyhow::bail!("CHASKI_NATIVE_ROUTING must be false or true with protected streams"),
    };
    let agent_registry =
        Arc::new(AgentRegistry::new().with_durable(durable("agents"), durable("agents.canaries"))?);
    agent_registry
        .set_semantic_router(Arc::new(CosineSemanticRouter::default()))
        .await;
    let task_manager =
        Arc::new(TaskManager::open(Arc::clone(&broker), Arc::clone(&agent_registry)).await?);
    let kv_store = if let Some(kv) = cluster_kv {
        kv.attach(&broker);
        kv
    } else {
        let store = KvStore::open(&config.data_dir.join("state.redb"))?;
        Arc::new(ReplicatedKv::standalone(store))
    };
    let object_store = Arc::new(ObjectStore::open(&config.data_dir)?);

    let ai_gateway = build_default_ai_gateway(
        Arc::clone(&broker),
        durable("ai.virtual_keys"),
        replicate.then(|| durable("ai.prices")),
        !security.is_enforcement_locked(),
    )
    .await?;
    let prices = pricing_http::router(ai_gateway.clone(), &config.data_dir, replicate)?;

    let memories = SealedStore::open(&config.data_dir.join("memory.redb"))
        .map_err(|e| anyhow::anyhow!("cannot open agent memory: {e}"))?;
    let memory_store = Arc::new(VectorMemoryStore::open(Arc::new(memories))?);
    spawn_memory_expiry(&memory_store);
    let scheduler =
        Arc::new(EventScheduler::new(Arc::clone(&broker)).with_durable(durable("schedules"))?);
    let pipes = Arc::new(EventPipeEngine::new(Arc::clone(&broker)).with_durable(durable("pipes"))?);
    pipes.start();
    let sagas = Arc::new(SagaOrchestrator::new(Arc::clone(&broker)));
    if let Err(err) = sagas.rebuild_all().await {
        tracing::error!(error = %err, "sagas could not be restored");
    }
    let budgets = Arc::new(BudgetGuard::new(Arc::clone(&broker)).with_durable(durable("budgets"))?);

    let actions = if let Some(actions) = cluster_actions {
        actions.attach(&broker);
        actions
    } else {
        open_actions()?
    };
    let mcp_gateway = Arc::new(
        McpGateway::new(
            Arc::clone(&broker),
            Arc::clone(&schema_registry),
            Arc::clone(&agent_registry),
            Arc::clone(&task_manager),
        )
        .with_memory_store(Arc::clone(&memory_store))
        .with_budget_guard(Arc::clone(&budgets))
        .with_actions(Arc::clone(&actions))
        .with_workflow_engines(
            Arc::clone(&sagas),
            Arc::clone(&scheduler),
            Arc::clone(&pipes),
        )
        .with_security(Arc::clone(&security))
        .with_durable_triggers(durable("mcp.triggers"))?
        .with_durable_servers(durable("mcp.servers"))?,
    );
    let a2a_gateway = Arc::new(
        A2aGateway::new(
            Arc::clone(&broker),
            Arc::clone(&agent_registry),
            Arc::clone(&task_manager),
        )
        .with_durable_remotes(durable("a2a.remotes"))?,
    );
    // In quorum mode no operator calls an election: the node elects and heartbeats on its own.
    let quorum_driver = replicated
        .as_ref()
        .filter(|_| cluster.auto_elect)
        .map(|(node, _)| node.spawn_driver());
    let (raft_node, raft_transport) = if let Some(pair) = replicated {
        pair
    } else {
        let raft_store = Arc::new(EmbeddedLogStore::open(config.data_dir.join("raft"))?);
        if cluster.peers.is_empty() {
            let node = Arc::new(
                RaftNode::new(
                    cluster.node_id,
                    Vec::new(),
                    raft_store,
                    Arc::new(SingleNodeTransport),
                )
                .recover(&config.data_dir.join("raft"))
                .await?,
            );
            if cluster.auto_elect_standalone {
                let _ = node.start_election().await;
            }
            (node, None)
        } else {
            let peer_ids: Vec<u64> = cluster.peers.keys().copied().collect();
            let transport = Arc::new(HttpRaftTransport::with_secret(
                cluster.peers,
                raft_secret.clone(),
            ));
            let node = Arc::new(
                RaftNode::new(cluster.node_id, peer_ids, raft_store, transport.clone())
                    .recover(&config.data_dir.join("raft"))
                    .await?,
            );
            (node, Some(transport))
        }
    };

    let windows = Arc::new(
        CoalescingWindowEngine::new(Arc::clone(&broker)).with_durable(durable("windows"))?,
    );
    windows.start();
    let gathers =
        Arc::new(GatherCoordinator::new(Arc::clone(&broker)).with_durable(durable("gathers"))?);
    let dags = Arc::new(DagOrchestrator::new(Arc::clone(&broker)).with_durable(durable("dags"))?);
    let prompts =
        Arc::new(PromptRegistry::new(Arc::clone(&broker)).with_durable(durable("prompts"))?);
    let chaskidb = Arc::new(ChaskiDb::open(
        &config.data_dir.join("chaskidb.redb"),
        Some(Arc::clone(&broker)),
    )?);
    let knowledge = Arc::clone(&chaskidb);
    ai_gateway
        .set_revision_source(Arc::new(move |ns| knowledge.cache_revision(ns)))
        .await;
    let reflection =
        Arc::new(ReflectionGuard::new(Arc::clone(&broker)).with_durable(durable("reflection"))?);
    let inbox = Arc::new(DurableInbox::open(&config.data_dir.join("inbox.redb"))?);
    let webhooks = Arc::new(
        webhooks_http::OutboundWebhookEngine::new(Arc::clone(&broker), security.egress())
            .with_durable(durable("webhooks"))?,
    );
    webhooks.start();
    let ingest = ingest_http::build_ingest_router(
        Arc::clone(&broker),
        Arc::clone(&security),
        durable("ingest.sources"),
    )?;
    let client_addresses = Arc::new(ClientAddresses::from_env(Arc::clone(&broker))?);
    let boundary = boundary::Boundary::new(
        access,
        Arc::clone(&security),
        Some(Arc::clone(&ai_gateway)),
        Arc::clone(&client_addresses),
    )?;
    let connectors = Arc::new(
        connect_http::ConnectorEngine::new(
            Arc::clone(&broker),
            Arc::clone(&chaskidb),
            &config.data_dir,
        )
        .with_durable(durable("connectors"))?,
    );
    connectors.start();
    let wiretaps =
        Arc::new(WireTapEngine::new(Arc::clone(&broker)).with_durable(durable("wiretaps"))?);
    wiretaps.start();
    let splitters = Arc::new(
        MessageSplitterEngine::new(Arc::clone(&broker)).with_durable(durable("splitters"))?,
    );
    splitters.start();
    let priority_queues = Arc::new(PriorityQueueEngine::new());

    spawn_timeout_watcher(&task_manager, &gathers);
    spawn_scheduler_loop(&scheduler);
    spawn_windows_flush_loop(&windows);

    let grpc_listener = TcpListener::bind(config.grpc_addr).await?;
    let grpc_addr = grpc_listener.local_addr()?;

    let http_listener = TcpListener::bind(config.http_addr).await?;
    let http_addr = http_listener.local_addr()?;

    info!(
        grpc = %grpc_addr,
        http = %http_addr,
        data_dir = %config.data_dir.display(),
        "starting Chaski server"
    );

    let (shutdown_tx, _) = tokio::sync::broadcast::channel::<()>(1);
    let grpc_shutdown_rx = shutdown_tx.subscribe();
    let mut http_shutdown_rx = shutdown_tx.subscribe();

    let broker_for_task = Arc::clone(&broker);
    let schema_for_task = Arc::clone(&schema_registry);
    let schema_writer_for_task = Arc::clone(&schema_writer);
    let agents_for_task = Arc::clone(&agent_registry);
    let tasks_for_task = Arc::clone(&task_manager);
    let ai_for_task = Arc::clone(&ai_gateway);
    let mcp_for_task = Arc::clone(&mcp_gateway);
    let a2a_for_task = Arc::clone(&a2a_gateway);
    let sec_for_task = Arc::clone(&security);
    let sec_for_shutdown = Arc::clone(&security);
    let raft_for_task = Arc::clone(&raft_node);
    let raft_transport_for_task = raft_transport.clone();
    let local_http_url = format!("http://{http_addr}");
    let sched_for_task = Arc::clone(&scheduler);
    let mem_for_task = Arc::clone(&memory_store);
    let pipes_for_task = Arc::clone(&pipes);
    let sagas_for_task = Arc::clone(&sagas);
    let windows_for_task = Arc::clone(&windows);
    let gathers_for_task = Arc::clone(&gathers);
    let reflection_for_task = Arc::clone(&reflection);
    let budgets_for_task = Arc::clone(&budgets);
    let egress_for_obs = security.egress();
    let handle = tokio::spawn(async move {
        let grpc_future = serve_grpc(
            grpc_listener,
            broker_for_task.clone(),
            Arc::clone(&sec_for_task),
            Arc::clone(&boundary),
            grpc_shutdown_rx,
        );

        let router = http::build_router(
            Arc::clone(&broker_for_task),
            Arc::clone(&schema_for_task),
            Arc::clone(&sec_for_task),
            Arc::clone(&reflection_for_task),
        )
        .merge(webhooks_http::build_webhooks_router(webhooks))
        .merge(connect_http::build_connect_router(connectors))
        .merge(eip_http::build_eip_router(
            wiretaps,
            splitters,
            priority_queues,
        ))
        .merge(gulli_http::build_gulli_router(
            Arc::clone(&broker_for_task),
            Arc::clone(&chaskidb),
            Arc::clone(&sec_for_task),
        ))
        .merge(pipes_http::build_pipes_router(pipes_for_task))
        .merge(windows_http::build_windows_router(windows_for_task))
        .merge(gather_http::build_gather_router(gathers_for_task))
        .merge(dag_http::build_dag_router(dags))
        .merge(prompts_http::build_prompts_router(Arc::clone(&prompts)))
        .merge(db_http::build_db_router(Arc::clone(&chaskidb)))
        .merge(reflection_http::build_reflection_router(
            reflection_for_task,
        ))
        .merge(eval_http::build_eval_router(Arc::clone(&broker_for_task)))
        .merge(budget_http::build_budget_router(budgets_for_task))
        .merge(inbox_http::build_inbox_router(
            Arc::clone(&broker_for_task),
            inbox,
            Arc::clone(&sec_for_task),
        ))
        .merge(forks_http::router(Arc::clone(&broker_for_task)))
        .merge(actions_http::router(actions))
        .merge(snapshot_http::build_snapshot_router(Arc::clone(
            &broker_for_task,
        )))
        .merge(saga_http::build_saga_router(Arc::clone(&sagas_for_task)))
        .merge(context_http::build_context_router(
            Arc::clone(&broker_for_task),
            Arc::clone(&mem_for_task),
            Arc::clone(&tasks_for_task),
            sagas_for_task,
        ))
        .merge(schema_http::build_schema_router(Arc::clone(
            &schema_writer_for_task,
        )))
        .merge(agents_http::build_agents_router(
            Arc::clone(&agents_for_task),
            Arc::clone(&tasks_for_task),
            kv_store,
            object_store,
        ))
        .merge(prices)
        .merge(ai_http::build_ai_router(Arc::clone(&ai_for_task)))
        .merge(mcp_http::build_mcp_router(
            Arc::clone(&mcp_for_task),
            Arc::clone(&sec_for_task),
            Arc::clone(&tasks_for_task),
        ))
        .merge(a2a_http::build_a2a_router(
            Arc::clone(&a2a_for_task),
            Arc::clone(&sec_for_task),
        ))
        .merge(discovery_http::build_discovery_router(
            Arc::clone(&broker_for_task),
            Arc::clone(&schema_for_task),
            Arc::clone(&agents_for_task),
            prompts,
            Arc::clone(&chaskidb),
            Arc::clone(&mcp_for_task),
            Arc::clone(&sec_for_task),
        ));
        let drift_detector = Arc::new(chaski_schema::SemanticDriftDetector::default());
        let idempotency_engine = Arc::new(chaski_agents::SemanticIdempotencyEngine::default());
        let storm_guard = Arc::new(chaski_agents::EventStormGuard::default());
        let semantic_cache = Arc::new(chaski_gateway_ai::EventDrivenSemanticCache::default());
        let router = router
            .merge(commerce_http::build_commerce_router(Arc::clone(
                &sec_for_task,
            )))
            .merge(semantic_cache_http::build_semantic_cache_router(
                Arc::clone(&semantic_cache),
            ))
            .merge(semantic_drift_http::build_semantic_drift_router(
                Arc::clone(&drift_detector),
            ))
            .merge(
                semantic_idempotency_http::build_semantic_idempotency_router(Arc::clone(
                    &idempotency_engine,
                )),
            )
            .merge(context_selector_http::build_context_selector_router())
            .merge(storm_guard_http::build_storm_guard_router(Arc::clone(
                &storm_guard,
            )))
            .merge(agentic_publish_http::build_agentic_publish_router(
                Arc::clone(&broker_for_task),
                Arc::clone(&sec_for_task),
                storm_guard,
                idempotency_engine,
                drift_detector,
                semantic_cache,
            ))
            .merge(auth_http::build_auth_router(sec_for_task))
            .merge(cluster_http::build_cluster_router(
                raft_for_task,
                raft_transport_for_task,
                local_http_url,
                raft_secret,
            ))
            .merge(scheduler_http::build_scheduler_router(sched_for_task))
            .merge(memory_http::build_memory_router(
                Arc::clone(&broker_for_task),
                mem_for_task,
            ))
            .merge(ingest)
            .merge(obs_http::build_obs_router(
                Arc::clone(&broker_for_task),
                schema_for_task,
                agents_for_task.clone(),
                tasks_for_task,
                ai_for_task,
                mcp_for_task,
                a2a_for_task,
                Arc::clone(&chaskidb),
                egress_for_obs,
            ))
            .merge(openapi_http::build_openapi_router())
            .merge(ui::build_ui_router());
        let router = if let Some(policy) = governance {
            router.layer(axum::Extension(policy))
        } else {
            router
        };
        let router = protect(router, &boundary);
        let router = if let Some(store) = delivery_store {
            let delivery = semantic_delivery::router(
                router.clone(),
                broker_for_task.clone(),
                agents_for_task,
                store,
            );
            router.merge(with_boundary(delivery, &boundary))
        } else {
            router
        };
        let http_future = axum::serve(http_listener, router).with_graceful_shutdown(async move {
            let _ = http_shutdown_rx.recv().await;
        });

        let served = serve_until_drained(grpc_future, http_future, shutdown, shutdown_tx).await;
        if let Some(driver) = quorum_driver {
            driver.abort();
        }
        let _ = chaskidb.checkpoint_hnsw().await;
        sec_for_shutdown.drain_audit().await;
        broker_for_task.flush().await?;
        served
    });

    Ok(RunningServer {
        grpc_addr,
        http_addr,
        broker,
        schema_registry,
        agent_registry,
        task_manager,
        ai_gateway,
        mcp_gateway,
        a2a_gateway,
        security,
        raft_node,
        raft_transport,
        client_addresses,
        scheduler,
        memory_store,
        pipes,
        sagas,
        windows,
        gathers,
        reflection,
        budgets,
        handle,
    })
}

fn spawn_windows_flush_loop(windows: &Arc<CoalescingWindowEngine>) {
    let weak_win = Arc::downgrade(windows);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let Some(w) = weak_win.upgrade() else {
                break;
            };
            let _ = w.tick_flush(now_ns()).await;
        }
    });
}

/// Erases expired agent memories, which are hidden from the moment they expire.
fn spawn_memory_expiry(memory: &Arc<VectorMemoryStore>) {
    let weak = Arc::downgrade(memory);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let Some(memory) = weak.upgrade() else {
                break;
            };
            if let Err(err) = memory.prune_expired(now_ns()).await {
                tracing::error!(%err, "cannot erase expired agent memories");
            }
        }
    });
}

fn spawn_scheduler_loop(scheduler: &Arc<EventScheduler>) {
    let weak_sched = Arc::downgrade(scheduler);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let Some(s) = weak_sched.upgrade() else {
                break;
            };
            let _ = s.tick_once(now_ns()).await;
        }
    });
}

fn spawn_timeout_watcher(task_manager: &Arc<TaskManager>, gathers: &Arc<GatherCoordinator>) {
    let weak_tasks = Arc::downgrade(task_manager);
    let weak_gathers = Arc::downgrade(gathers);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            tick.tick().await;
            let now = now_ns();
            let Some(tm) = weak_tasks.upgrade() else {
                break;
            };
            let _ = tm.sweep_timeouts(now).await;
            if let Some(g) = weak_gathers.upgrade() {
                let _ = g.sweep_timeouts(now).await;
            }
        }
    });
}

/// Puts every route of `router`, plus grant administration, behind the authentication boundary.
fn protect(router: axum::Router, boundary: &Arc<boundary::Boundary>) -> axum::Router {
    let router = match boundary.access() {
        Some(access) => router.merge(stream_access::router(access)),
        None => router,
    };
    with_boundary(router, boundary)
}

fn with_boundary(router: axum::Router, boundary: &Arc<boundary::Boundary>) -> axum::Router {
    router.layer(axum::middleware::from_fn_with_state(
        Arc::clone(boundary),
        boundary::enforce,
    ))
}

async fn build_default_ai_gateway(
    broker: Arc<Broker>,
    keys: Durable,
    prices: Option<Durable>,
    simulate: bool,
) -> anyhow::Result<Arc<AiGateway>> {
    let mut ai_gateway = AiGateway::new(Some(broker)).with_durable_keys(keys)?;
    if let Some(prices) = prices {
        ai_gateway = ai_gateway.with_durable_prices(prices)?;
    }
    let ai_gateway = Arc::new(ai_gateway);
    // Canned answers have no place in a protected deployment.
    if simulate {
        ai_gateway
            .register_provider(Arc::new(MockEchoProvider::new(
                "local-echo",
                vec!["chaski-echo".to_owned(), "chaski-echo-alt".to_owned()],
            )))
            .await;
    }
    ai_gateway
        .add_pre_guardrail(Arc::new(PromptInjectionGuardrail))
        .await;
    ai_gateway
        .add_pre_guardrail(Arc::new(PiiRedactionGuardrail))
        .await;
    ai_gateway
        .add_post_guardrail(Arc::new(JsonOutputGuardrail))
        .await;
    if std::env::var("CHASKI_SEMANTIC_CACHE").map_or(true, |v| v == "on") {
        ai_gateway
            .set_semantic_cache(Arc::new(InMemorySemanticCache::default()))
            .await;
    }
    Ok(ai_gateway)
}

/// Time that open streams get to end after a stop signal. A subscription ends only when its client
/// leaves, and `docker stop` kills the process after 10 seconds.
const DRAIN_LIMIT: Duration = Duration::from_secs(5);

/// Serves both listeners until `shutdown`, then waits at most [`DRAIN_LIMIT`] for open requests.
async fn serve_until_drained(
    grpc: impl Future<Output = Result<(), tonic::transport::Error>>,
    http: impl IntoFuture<Output = std::io::Result<()>>,
    shutdown: impl Future<Output = ()>,
    stop: tokio::sync::broadcast::Sender<()>,
) -> anyhow::Result<()> {
    let servers = async { tokio::join!(grpc, http.into_future()) };
    let deadline = async {
        shutdown.await;
        let _ = stop.send(());
        tokio::time::sleep(DRAIN_LIMIT).await;
    };
    tokio::select! {
        (grpc, http) = servers => {
            grpc?;
            http?;
        }
        () = deadline => warn!("stopping with client streams still open"),
    }
    Ok(())
}

async fn serve_grpc(
    grpc_listener: TcpListener,
    broker_for_task: Arc<Broker>,
    security: Arc<SecurityManager>,
    boundary: Arc<boundary::Boundary>,
    mut grpc_shutdown_rx: tokio::sync::broadcast::Receiver<()>,
) -> Result<(), tonic::transport::Error> {
    use tokio_stream::StreamExt as _;
    let grpc_incoming =
        tokio_stream::wrappers::TcpListenerStream::new(grpc_listener).map(|incoming| {
            let socket = incoming?;
            socket.set_nodelay(true)?;
            Ok::<_, std::io::Error>(socket)
        });
    let grpc = GrpcBrokerService::new(
        Arc::clone(&broker_for_task),
        security,
        Arc::clone(&boundary),
    );
    let addresses = Arc::clone(&boundary.addresses);
    TonicServer::builder()
        .layer(tower::util::MapResponseLayer::new(
            move |mut answer: axum::http::Response<tonic::body::Body>| {
                addresses.name_grpc(answer.headers_mut());
                answer
            },
        ))
        .add_service(BrokerServiceServer::new(grpc))
        .add_service(AdminServiceServer::new(GrpcAdminService::new(
            broker_for_task,
            boundary,
        )))
        .serve_with_incoming_shutdown(grpc_incoming, async move {
            let _ = grpc_shutdown_rx.recv().await;
        })
        .await
}

/// Prepare separate data and metadata volumes while the broker is stopped. With `source`, copy a
/// single-directory installation into them.
///
/// # Errors
/// Fails without `CHASKI_METADATA_DIR` and on directories that are not empty and separate.
pub fn prepare_split_storage(data: &Path, source: Option<&Path>) -> anyhow::Result<()> {
    let metadata = std::env::var_os("CHASKI_METADATA_DIR")
        .ok_or_else(|| anyhow::anyhow!("CHASKI_METADATA_DIR is required"))?;
    let metadata = Path::new(&metadata);
    match source {
        Some(source) => chaski_core::volumes::migrate(source, data, metadata)?,
        None => chaski_core::volumes::initialize(data, metadata)?,
    }
    Ok(())
}

/// Data directory of a quorum member, below the configured one.
const QUORUM_DIR: &str = "quorum-server-v1";

/// Reads a whole cluster snapshot and compares it with its manifest.
///
/// # Errors
/// Names what is damaged, missing or not expected.
pub fn verify_cluster_snapshot(
    package: &Path,
) -> anyhow::Result<chaski_core::snapshot::SnapshotManifest> {
    Ok(chaski_core::snapshot::verify(package)?)
}

pub use snapshot_fetch::{SnapshotSource, fetch_cluster_snapshot};

/// Creates the data of one quorum member from a cluster snapshot, below the empty or missing
/// directory `data`. The member that `cluster` describes can then start on `data`.
///
/// # Errors
/// Refuses a damaged or incomplete package, a package of other members, and a directory that
/// holds data of a quorum member. Nothing is created then.
pub fn restore_cluster_snapshot(
    package: &Path,
    data: &Path,
    cluster: &ClusterConfig,
) -> anyhow::Result<chaski_core::snapshot::SnapshotManifest> {
    let peers: Vec<_> = cluster.peers.keys().copied().collect();
    Ok(chaski_core::cluster_snapshot::restore(
        package,
        &data.join(QUORUM_DIR),
        cluster.node_id,
        &peers,
        // The files that `launch` opens for the handlers it registers.
        &[
            (schema_replication::PREFIX, "schemas.redb"),
            (chaski_auth::SECURITY_KIND, "security.redb"),
            (stream_access::KIND, "stream-access.redb"),
            (ACTIONS_KIND, "actions.redb"),
            (REGISTRY_KIND, "control-plane.redb"),
            (KV_KIND, "state.redb"),
        ],
    )?)
}

/// Run the selected server profile with shared stream and transport semantics.
///
/// # Errors
/// Returns storage, configuration and transport failures.
pub async fn run_version<F>(
    config: ServerConfig,
    version: Version,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    if version == Version::Default {
        return run_server(config, shutdown).await;
    }
    if std::env::var_os("CHASKI_NATIVE_ROUTING").is_some_and(|v| v != "false") {
        anyhow::bail!("native routing requires the default profile");
    }
    let credential = security_profile::credential(&config)?;
    let metadata = std::env::var_os("CHASKI_METADATA_DIR").map(std::path::PathBuf::from);
    let broker = Broker::open_profile(&config.data_dir, true, metadata.as_deref())?;
    configure_ingress(&broker, false)?;
    let schemas = Arc::new(SchemaRegistry::open(&config.data_dir.join("schemas.redb"))?);
    let access =
        stream_access::Access::load(&config.data_dir, &broker, &schemas, credential, None).await?;
    let validator: Arc<dyn chaski_core::SchemaValidator> = schemas.clone();
    broker.set_schema_validator(validator).await;
    let security = Arc::new(SecurityManager::open(
        broker.clone(),
        access.is_some(),
        &config.data_dir.join("security.redb"),
    )?);
    security_profile::check_exposure(&config, security.is_enforcing())?;
    security.require_audit(security_profile::audit_required()?);
    let addresses = Arc::new(ClientAddresses::from_env(Arc::clone(&broker))?);
    let boundary = boundary::Boundary::new(access, Arc::clone(&security), None, addresses)?;
    let mut router = http::lightweight(broker.clone(), schemas.clone(), Arc::clone(&security))
        .merge(schema_http::build_schema_router(
            schema_replication::SchemaWriter::new(
                schemas.clone(),
                schema_replication::SchemaControl::new(schemas),
            ),
        ));
    if let Some(policy) = schema_governance::Governance::load(&broker)? {
        router = router.layer(axum::Extension(policy));
    }
    router = protect(router, &boundary);
    let grpc = TcpListener::bind(config.grpc_addr).await?;
    let listener = TcpListener::bind(config.http_addr).await?;
    info!(grpc=%grpc.local_addr()?,http=%listener.local_addr()?,"starting lightweight Chaski");
    let (tx, rx) = tokio::sync::broadcast::channel(1);
    let mut http_rx = tx.subscribe();
    let http = axum::serve(listener, router).with_graceful_shutdown(async move {
        let _ = http_rx.recv().await;
    });
    let grpc = serve_grpc(grpc, broker.clone(), Arc::clone(&security), boundary, rx);
    let served = serve_until_drained(grpc, http, shutdown, tx).await;
    security.drain_audit().await;
    broker.flush().await?;
    served
}

/// Drain requests and flush the embedded log on Ctrl-C or a container stop.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = term.recv() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn configure_ingress(broker: &Broker, replicated: bool) -> anyhow::Result<()> {
    if let Some(value) = std::env::var_os("CHASKI_SEGMENT_WRITERS") {
        let lanes: usize = value
            .to_string_lossy()
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid CHASKI_SEGMENT_WRITERS"))?;
        if lanes > 0 {
            broker.segment_writers(lanes)?;
        }
    } else if !replicated {
        // Concurrent durable writes to a partition share one sync. `0` turns the lanes off.
        broker.segment_writers(2)?;
    }
    match std::env::var("CHASKI_AUDIT_ACKS").as_deref() {
        Ok("true") => broker.enable_ack_audit()?,
        Ok("false") | Err(std::env::VarError::NotPresent) => {}
        _ => anyhow::bail!("CHASKI_AUDIT_ACKS must be true or false"),
    }
    if let Some(value) = std::env::var_os("CHASKI_ACK_RETENTION_SECONDS") {
        broker.start_ack_retention(std::time::Duration::from_secs(
            value.to_string_lossy().parse()?,
        ))?;
    }
    if let Some(value) = std::env::var_os("CHASKI_MAX_INFLIGHT_PUBLISH") {
        let limit = value
            .to_string_lossy()
            .parse::<usize>()
            .map_err(|_| anyhow::anyhow!("invalid CHASKI_MAX_INFLIGHT_PUBLISH"))?;
        broker.limit_ingress(limit)?;
    }
    if let Some(value) = std::env::var_os("CHASKI_MAX_EVENT_CHAIN") {
        let limit = value
            .to_string_lossy()
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid CHASKI_MAX_EVENT_CHAIN"))?;
        broker.limit_chains(limit)?;
    }
    let micros = |key: &str| {
        std::env::var_os(key)
            .map(|s| s.to_string_lossy().parse::<u64>())
            .transpose()
    };
    broker.tune_writer(
        micros("CHASKI_QUEUE_TARGET_US")?,
        micros("CHASKI_COMMIT_LINGER_US")?.unwrap_or_default(),
    )?;
    if let Some(value) = std::env::var_os("CHASKI_PUBLISH_TARGET_MS") {
        broker.adapt_ingress(std::time::Duration::from_millis(
            value.to_string_lossy().parse()?,
        ))?;
    }
    Ok(())
}
