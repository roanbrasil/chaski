//! Core domain models, `CloudEvents` agent envelope, consumer groups, and broker engine.

pub mod actions;
mod append_queue;
pub mod broker;
mod chain;
pub mod cluster_snapshot;
mod durable;
mod durable_inbox;
pub mod eip;
mod sealed;
pub use durable::{Durable, REGISTRY_KIND, RecordStore, Registry, RegistryControl, RegistryStore};
pub use durable_inbox::DurableInbox;
pub use sealed::validate as validate_sealed;
pub mod envelope;
pub mod error;
pub mod eval;
mod finish;
mod fork;
pub mod forward;
pub mod inbox;
pub mod journal;
pub mod key_shared;
pub mod observability;
pub mod otlp;
pub mod pipes;
pub mod pressure;
pub mod query;
mod receipts;
pub mod reflection;
pub mod runner;
mod scan;
pub mod scheduler;
pub mod volumes;
pub mod windows;
pub mod wording;

pub use chaski_log::snapshot;

pub use broker::{
    BatchOutcome, Broker, ConsumerGroupSummary, ControlHandler, NackOutcome, PublishOutcome,
    SchemaValidator, StreamSummary, SubscriptionOptions, ValidatedSchema, sha256_hex,
};
pub use chain::CHAIN_LENGTH_HEADER;
pub use eip::{
    CreateSplitterRequest, CreateWireTapRequest, MessageSplitterEngine, PriorityChannelStats,
    PriorityEnqueueRequest, PriorityItem, PriorityQueueEngine, SplitterRule, WireTapEngine,
    WireTapRule,
};
pub use envelope::{DEFAULT_NAMESPACE, normalize_envelope, normalize_namespace, now_ns};
pub use error::{BrokerError, BrokerResult};
pub use eval::{
    CaseDrift, EVAL_COMPLETED_EVENT_TYPE, EVALS_AUDIT_STREAM, EvalCompareRequest, EvalReport,
    FieldDiff, compare_streams, list_eval_history, run_eval_compare,
};
pub use fork::{ForkChanges, ForkRequest, Promotion};
pub use inbox::{InboxClaimRequest, InboxClaimResponse, InboxStats, InboxStore};
pub use journal::{ExecutionJournal, JournalStep};
pub use key_shared::KeySharedDispatcher;
pub use observability::{
    CausationEdge, CausationGraph, CausationNode, DlqEntry, EventDiffItem, RedriveReport,
    ReplayDiffReport, ReplayOutcome, assemble_causation_graph, build_causation_graph,
    diff_event_traces, inspect_dlq, redrive_dlq, replay_stream,
};
pub use otlp::{causation_graph_to_otlp_json, event_ndjson};
pub use pipes::{CreatePipeRequest, EventPipeEngine, EventPipeRule};
pub use query::{
    FieldFilter, FilterOp, QueriedEvent, StreamQuery, StreamQueryResponse, eval_field_filter,
    query_stream,
};
pub use reflection::{
    REPAIR_ATTEMPT_HEADER, REPAIR_EXHAUSTED_EVENT_TYPE, REPAIR_REQUESTED_EVENT_TYPE,
    ReflectionGuard, ReflectionOutcome, ReflectionPolicy,
};
pub use scan::{EventPage, EventScan, Positions, StoredEvents, format_positions, parse_positions};
pub use scheduler::{
    CreateScheduleRequest, EventScheduler, FireResult, MIN_INTERVAL_MS, ScheduleRecord,
    TIMERS_AUDIT_STREAM, parse_schedule_expr,
};
pub use windows::{
    CoalescingWindowEngine, CoalescingWindowRule, CreateWindowRequest, FlushedBatch,
};
