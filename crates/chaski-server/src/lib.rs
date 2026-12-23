//! Single-binary Chaski broker server library.

pub mod a2a_http;
pub mod agentic_publish_http;
pub mod agents_http;
pub mod ai_http;
pub mod auth_http;
pub mod budget_http;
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
pub mod gather_http;
pub mod grpc;
pub mod gulli_http;
pub mod http;
pub mod inbox_http;
pub mod ingest_http;
pub mod mcp_http;
pub mod memory_http;
pub mod obs_http;
pub mod openapi_http;
pub mod pipes_http;
mod pricing_http;
pub mod prompts_http;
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
pub mod snapshot_http;
pub mod storm_guard_http;
mod stream_access;
mod subscription_preview;
pub mod ui;
pub mod webhooks_http;
pub mod windows_http;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chaski_agents::{
    AgentRegistry, BudgetGuard, CosineSemanticRouter, DagOrchestrator, GatherCoordinator, KvStore,
    ObjectStore, PromptRegistry, SagaOrchestrator, TaskManager, VectorMemoryStore,
};
use chaski_auth::SecurityManager;
use chaski_core::{
    Broker, CoalescingWindowEngine, DurableInbox, EventPipeEngine, EventScheduler,
    MessageSplitterEngine, PriorityQueueEngine, ReflectionGuard, WireTapEngine, now_ns,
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
use tracing::info;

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

/// Runs both gRPC and HTTP/SSE/WS servers until `shutdown` resolves, then flushes the log.
///
/// # Errors
/// Returns an error if storage cannot be opened or listeners fail to bind.
pub async fn run_server<F>(config: ServerConfig, shutdown: F) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let cluster = ClusterConfig::from_env()?;
    let quorum = std::env::var("CHASKI_CLUSTER_QUORUM")
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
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
    config.data_dir = config.data_dir.join("quorum-server-v1");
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
    let cluster_shared_secret = cluster.shared_secret.clone();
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
    let (broker, replicated) = if replicate {
        anyhow::ensure!(
            metadata.is_none() && !cluster.peers.contains_key(&cluster.node_id),
            "quorum requires dedicated storage and remote peers only"
        );
        let transport = Arc::new(HttpRaftTransport::new_with_auth(
            cluster.peers.clone(),
            cluster_shared_secret.clone(),
            credential.clone(),
        ));
        let (broker, node) = Broker::open_quorum_with(
            &config.data_dir,
            cluster.node_id,
            cluster.peers.keys().copied().collect(),
            transport.clone(),
            early_schemas
                .iter()
                .map(|(_, control)| (schema_replication::PREFIX.to_owned(), control.clone() as _))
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
        credential.clone(),
    )?;
    let validator: Arc<dyn chaski_core::SchemaValidator> = schema_registry.clone();
    broker.set_schema_validator(validator).await;

    let delivery_store = match std::env::var("CHASKI_NATIVE_ROUTING").as_deref() {
        Ok("true") if access.is_some() => Some(Arc::new(KvStore::open(
            &config.data_dir.join("routes.redb"),
        )?)),
        Ok("false") | Err(std::env::VarError::NotPresent) => None,
        _ => anyhow::bail!("CHASKI_NATIVE_ROUTING must be false or true with protected streams"),
    };
    let agent_registry = Arc::new(AgentRegistry::new());
    agent_registry
        .set_semantic_router(Arc::new(CosineSemanticRouter::default()))
        .await;
    let task_manager = Arc::new(TaskManager::new());
    let kv_store = Arc::new(KvStore::open(&config.data_dir.join("state.redb"))?);
    let object_store = Arc::new(ObjectStore::open(&config.data_dir)?);

    let ai_gateway = build_default_ai_gateway(Arc::clone(&broker), &config.data_dir).await?;
    let prices = pricing_http::router(ai_gateway.clone(), &config.data_dir).await?;

    let memory_store = Arc::new(VectorMemoryStore::new());
    let scheduler = Arc::new(EventScheduler::open(
        Arc::clone(&broker),
        config.data_dir.join("schedules.json"),
    )?);
    let pipes = Arc::new(EventPipeEngine::new(Arc::clone(&broker)));
    let sagas = Arc::new(SagaOrchestrator::new(Arc::clone(&broker)));
    let _ = sagas.rebuild_from_log("default").await;
    let budgets = Arc::new(BudgetGuard::new(Arc::clone(&broker)));

    let mcp_gateway = Arc::new(
        McpGateway::new(
            Arc::clone(&broker),
            Arc::clone(&schema_registry),
            Arc::clone(&agent_registry),
            Arc::clone(&task_manager),
        )
        .with_memory_store(Arc::clone(&memory_store))
        .with_budget_guard(Arc::clone(&budgets))
        .with_workflow_engines(
            Arc::clone(&sagas),
            Arc::clone(&scheduler),
            Arc::clone(&pipes),
        ),
    );
    let a2a_gateway = Arc::new(A2aGateway::new(
        Arc::clone(&broker),
        Arc::clone(&agent_registry),
        Arc::clone(&task_manager),
    ));
    let security = Arc::new(SecurityManager::open(
        Arc::clone(&broker),
        false,
        &config.data_dir.join("security.redb"),
    )?);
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
            let transport = Arc::new(HttpRaftTransport::new_with_auth(
                cluster.peers,
                cluster_shared_secret.clone(),
                credential,
            ));
            let node = Arc::new(
                RaftNode::new(cluster.node_id, peer_ids, raft_store, transport.clone())
                    .recover(&config.data_dir.join("raft"))
                    .await?,
            );
            (node, Some(transport))
        }
    };

    let windows = Arc::new(CoalescingWindowEngine::new(Arc::clone(&broker)));
    let gathers = Arc::new(GatherCoordinator::new(Arc::clone(&broker)));
    let dags = Arc::new(DagOrchestrator::new(Arc::clone(&broker)));
    let prompts = Arc::new(PromptRegistry::new(Arc::clone(&broker)));
    let chaskidb = Arc::new(ChaskiDb::open(
        &config.data_dir.join("chaskidb.redb"),
        Some(Arc::clone(&broker)),
    )?);
    let knowledge = Arc::clone(&chaskidb);
    ai_gateway
        .set_revision_source(Arc::new(move |ns| knowledge.cache_revision(ns)))
        .await;
    let reflection = Arc::new(ReflectionGuard::new(Arc::clone(&broker)));
    let inbox = Arc::new(DurableInbox::open(&config.data_dir.join("inbox.redb"))?);
    let webhooks = Arc::new(webhooks_http::OutboundWebhookEngine::with_egress_and_store(
        security.egress(),
        security.store(),
    ));
    let connectors = Arc::new(connect_http::ConnectorEngine::new(
        Arc::clone(&broker),
        Arc::clone(&chaskidb),
        &config.data_dir,
    ));
    let wiretaps = Arc::new(WireTapEngine::new(Arc::clone(&broker)));
    let splitters = Arc::new(MessageSplitterEngine::new(Arc::clone(&broker)));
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
    let security_for_grpc = Arc::clone(&security);
    let schema_for_grpc = Arc::clone(&schema_registry);
    let handle = tokio::spawn(async move {
        let grpc_future = serve_grpc(
            grpc_listener,
            broker_for_task.clone(),
            access.clone(),
            Some(security_for_grpc),
            Some(schema_for_grpc),
            grpc_shutdown_rx,
        );

        let router = http::build_router(
            Arc::clone(&broker_for_task),
            Arc::clone(&schema_for_task),
            Arc::clone(&sec_for_task),
            Arc::clone(&pipes_for_task),
            Arc::clone(&windows_for_task),
            Arc::clone(&reflection_for_task),
            Arc::clone(&webhooks),
            Arc::clone(&connectors),
            Arc::clone(&wiretaps),
            Arc::clone(&splitters),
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
        ))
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
        .merge(ai_http::build_ai_router(
            Arc::clone(&ai_for_task),
            Arc::clone(&sec_for_task),
        ))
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
            .merge(auth_http::build_auth_router(Arc::clone(&sec_for_task)))
            .merge(commerce_http::build_commerce_router(Arc::clone(
                &sec_for_task,
            )))
            .merge(semantic_cache_http::build_semantic_cache_router(
                Arc::clone(&semantic_cache),
                Arc::clone(&sec_for_task),
            ))
            .merge(semantic_drift_http::build_semantic_drift_router(
                Arc::clone(&drift_detector),
                Arc::clone(&sec_for_task),
            ))
            .merge(
                semantic_idempotency_http::build_semantic_idempotency_router(
                    Arc::clone(&idempotency_engine),
                    Arc::clone(&sec_for_task),
                ),
            )
            .merge(context_selector_http::build_context_selector_router(
                Arc::clone(&sec_for_task),
            ))
            .merge(storm_guard_http::build_storm_guard_router(
                Arc::clone(&storm_guard),
                Arc::clone(&sec_for_task),
            ))
            .merge(agentic_publish_http::build_agentic_publish_router(
                Arc::clone(&broker_for_task),
                Arc::clone(&sec_for_task),
                storm_guard,
                idempotency_engine,
                drift_detector,
                semantic_cache,
            ))
            .merge(cluster_http::build_cluster_router(
                raft_for_task,
                raft_transport_for_task,
                local_http_url,
                sec_for_task,
                cluster_shared_secret,
            ))
            .merge(scheduler_http::build_scheduler_router(sched_for_task))
            .merge(memory_http::build_memory_router(
                Arc::clone(&broker_for_task),
                mem_for_task,
            ))
            .merge(ingest_http::build_ingest_router(Arc::clone(
                &broker_for_task,
            )))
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
        let router = if let Some(access) = access {
            let protected = stream_access::protect(router, access.clone());
            if let Some(store) = delivery_store {
                let delivery = semantic_delivery::router(
                    protected.clone(),
                    broker_for_task.clone(),
                    agents_for_task,
                    store,
                )
                .layer(axum::middleware::from_fn_with_state(
                    access,
                    stream_access::authorize,
                ));
                protected.merge(delivery)
            } else {
                protected
            }
        } else {
            router
        };
        let http_future = axum::serve(http_listener, router).with_graceful_shutdown(async move {
            let _ = http_shutdown_rx.recv().await;
        });

        let shutdown_trigger = async move {
            shutdown.await;
            let _ = shutdown_tx.send(());
        };

        let (grpc_res, http_res, ()) = tokio::join!(grpc_future, http_future, shutdown_trigger);
        if let Some(driver) = quorum_driver {
            driver.abort();
        }
        let _ = chaskidb.checkpoint_hnsw().await;
        broker_for_task.flush().await?;
        grpc_res?;
        http_res?;
        Ok(())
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

async fn build_default_ai_gateway(
    broker: Arc<Broker>,
    data_dir: &std::path::Path,
) -> anyhow::Result<Arc<AiGateway>> {
    let ai_gateway = Arc::new(AiGateway::new(Some(broker)));
    ai_gateway
        .attach_keys_store(data_dir.join("ai_keys.json"))
        .await?;
    let mut mock_models = vec!["chaski-echo".to_owned()];
    let allow_mock_openai = std::env::var("CHASKI_AI_MOCK_OPENAI")
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
    if allow_mock_openai {
        mock_models.push("gpt-4o-mini".to_owned());
    }
    ai_gateway
        .register_provider(Arc::new(MockEchoProvider::new("local-echo", mock_models)))
        .await;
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

async fn serve_grpc(
    grpc_listener: TcpListener,
    broker_for_task: Arc<Broker>,
    access: Option<Arc<stream_access::Access>>,
    security: Option<Arc<SecurityManager>>,
    schema_registry: Option<Arc<SchemaRegistry>>,
    mut grpc_shutdown_rx: tokio::sync::broadcast::Receiver<()>,
) -> Result<(), tonic::transport::Error> {
    use tokio_stream::StreamExt as _;
    let grpc_incoming =
        tokio_stream::wrappers::TcpListenerStream::new(grpc_listener).map(|incoming| {
            let socket = incoming?;
            socket.set_nodelay(true)?;
            Ok::<_, std::io::Error>(socket)
        });
    let admin = access.clone();
    let mut grpc = GrpcBrokerService::new(Arc::clone(&broker_for_task));
    grpc.access = access.clone();
    grpc.security = security;
    grpc.schema_registry = schema_registry;
    TonicServer::builder()
        .add_service(BrokerServiceServer::new(grpc))
        .add_service(AdminServiceServer::with_interceptor(
            GrpcAdminService::new(Arc::clone(&broker_for_task)),
            move |req: tonic::Request<()>| {
                if let Some(a) = &admin {
                    a.check_admin(&req)?;
                }
                Ok(req)
            },
        ))
        .serve_with_incoming_shutdown(grpc_incoming, async move {
            let _ = grpc_shutdown_rx.recv().await;
        })
        .await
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
    let access = stream_access::Access::load(&config.data_dir, &broker, &schemas, credential)?;
    let validator: Arc<dyn chaski_core::SchemaValidator> = schemas.clone();
    broker.set_schema_validator(validator).await;
    let security = Arc::new(SecurityManager::open(
        broker.clone(),
        false,
        &config.data_dir.join("security.redb"),
    )?);
    let mut router = http::lightweight(broker.clone(), schemas.clone(), security.clone()).merge(
        schema_http::build_schema_router(schema_replication::SchemaWriter::new(
            schemas.clone(),
            schema_replication::SchemaControl::new(schemas.clone()),
        )),
    );
    if let Some(policy) = schema_governance::Governance::load(&broker)? {
        router = router.layer(axum::Extension(policy));
    }
    if let Some(policy) = &access {
        router = stream_access::protect(router, policy.clone());
    }
    let grpc = TcpListener::bind(config.grpc_addr).await?;
    let listener = TcpListener::bind(config.http_addr).await?;
    info!(grpc=%grpc.local_addr()?,http=%listener.local_addr()?,"starting lightweight Chaski");
    let (tx, rx) = tokio::sync::broadcast::channel(1);
    let mut http_rx = tx.subscribe();
    let http = axum::serve(listener, router).with_graceful_shutdown(async move {
        let _ = http_rx.recv().await;
    });
    let (a, b, ()) = tokio::join!(
        serve_grpc(
            grpc,
            broker.clone(),
            access,
            Some(Arc::clone(&security)),
            Some(Arc::clone(&schemas)),
            rx,
        ),
        http,
        async move {
            shutdown.await;
            let _ = tx.send(());
        }
    );
    broker.flush().await?;
    a?;
    b?;
    Ok(())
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

fn configure_ingress(broker: &Broker, is_quorum: bool) -> anyhow::Result<()> {
    if let Some(value) = std::env::var_os("CHASKI_SEGMENT_WRITERS") {
        let count: usize = value.to_string_lossy().parse()?;
        if count > 0 {
            broker.segment_writers(count)?;
        }
    } else if !is_quorum {
        // Default to 2 coalescing group-commit writer lanes for standalone FsyncAlways durability.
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
