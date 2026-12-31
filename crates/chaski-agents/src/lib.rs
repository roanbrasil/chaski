//! Agent registry, capability routing, A2A-aligned Task FSM, interceptors,
//! action-bound HITL approvals, and shared KV/Object state for Chaski.

pub mod backpressure;
pub mod budget;
pub mod context_selector;
pub mod dag;
pub mod error;
pub mod gather;
pub mod interceptors;
pub mod memory;
pub mod prompts;
pub mod registry;
pub mod saga;
mod saved;
pub mod semantic;
pub mod semantic_effect;
pub mod semantic_idempotency;
pub mod state;
pub mod storm_guard;
mod task_log;
pub mod tasks;

pub use budget::{
    BUDGETS_AUDIT_STREAM, BudgetGuard, BudgetReservation, BudgetSnapshot, CreateBudgetRequest,
    ReserveBudgetRequest, SettleBudgetRequest,
};
pub use context_selector::{
    ContextChunk, ContextSelectionRequest, ContextSelectionResult, ContextSelectorStats,
    MinimumContextSelector, SelectedContextChunk,
};
pub use dag::{
    DAGS_STREAM, DagNodeSpec, DagNodeState, DagNodeStatus, DagOrchestrator, DagRecord, DagStatus,
    DagTransitionResult, StartDagRequest, validate_and_toposort,
};
pub use error::{AgentError, AgentResult};
pub use gather::{CreateGatherRequest, GatherBarrier, GatherCoordinator, GatherStatus};
pub use interceptors::{
    BudgetInterceptor, DeadlineInterceptor, Interceptor, InterceptorChain, InterceptorContext,
    LoopDetectionInterceptor, PiiAction, PiiPolicyInterceptor, RateLimitInterceptor,
};
pub use memory::{
    MEMORY_AUDIT_STREAM, MemoryEntry, MemorySearchHit, MemorySearchQuery, UpsertMemoryRequest,
    VectorMemoryStore,
};
pub use prompts::{
    PROMPTS_STREAM, PromptRegistry, PromptSummary, PromptVersion, RegisterPromptRequest,
    RenderedPrompt, extract_template_variables, render_template,
};
pub use registry::{
    AgentCard, AgentCircuitSnapshot, AgentRegistry, CanaryPolicy, CapabilitySpec, CircuitState,
    RoutingStrategy, SemanticRouter,
};
pub use saga::{
    SAGAS_STREAM, SagaOrchestrator, SagaRecord, SagaStatus, SagaStepDef, SagaStepState,
    SagaStepStatus, StartSagaRequest,
};
pub use semantic::{
    CosineSemanticRouter, DEFAULT_VECTOR_DIM, EmbedderFn, SemanticRouteMatch, cosine_similarity,
    hash_embed,
};
pub use semantic_idempotency::{
    CorroboratingEvidence, IdempotencyEvaluation, IdempotencyOutcome, IdempotencyRecord,
    SemanticEventCandidate, SemanticIdempotencyEngine, SemanticIdempotencyStats,
};
pub use state::{KV_KIND, KvEntry, KvStore, ObjectStore, ReplicatedKv};
pub use storm_guard::{
    CausalEventStep, EventStormGuard, StormGuardConfig, StormGuardStats, StormVerdict,
    StormViolationKind,
};
pub use task_log::{TASKS_STREAM, agent_stream};
pub use tasks::{
    ApprovalRequest, ApprovalStatus, NewTask, Permission, ProposedAction, SteeringSignal,
    TaskArtifact, TaskManager, TaskRecord, TaskState, hash_json_args,
};
