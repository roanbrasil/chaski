//! Core domain models, `CloudEvents` agent envelope, consumer groups, and broker engine.

pub mod broker;
pub mod envelope;
pub mod error;
pub mod journal;
pub mod key_shared;
pub mod observability;
pub mod otlp;
pub mod pipes;
pub mod query;
pub mod scheduler;
pub mod windows;

pub use broker::{
    Broker, ConsumerGroupSummary, NackOutcome, PublishOutcome, SchemaValidator, StreamSummary,
    SubscriptionOptions, ValidatedSchema,
};
pub use envelope::{DEFAULT_NAMESPACE, normalize_envelope, normalize_namespace, now_ns};
pub use error::{BrokerError, BrokerResult};
pub use journal::{ExecutionJournal, JournalStep};
pub use key_shared::KeySharedDispatcher;
pub use observability::{
    CausationEdge, CausationGraph, CausationNode, DlqEntry, EventDiffItem, RedriveReport,
    ReplayDiffReport, assemble_causation_graph, build_causation_graph, diff_event_traces,
    inspect_dlq, redrive_dlq, replay_stream,
};
pub use otlp::{causation_graph_to_otlp_json, export_stream_ndjson};
pub use pipes::{CreatePipeRequest, EventPipeEngine, EventPipeRule, PipeForwardOutcome};
pub use query::{
    FieldFilter, FilterOp, QueriedEvent, StreamQuery, StreamQueryResponse, eval_field_filter,
    query_stream,
};
pub use scheduler::{
    CreateScheduleRequest, EventScheduler, FireResult, MIN_INTERVAL_MS, ScheduleRecord,
    TIMERS_AUDIT_STREAM, parse_schedule_expr,
};
pub use windows::{
    CoalescingWindowEngine, CoalescingWindowRule, CreateWindowRequest, FlushedBatch,
};
