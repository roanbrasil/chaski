//! Core domain models, `CloudEvents` agent envelope, consumer groups, and broker engine.

pub mod broker;
pub mod envelope;
pub mod error;
pub mod observability;

pub use broker::{
    Broker, ConsumerGroupSummary, NackOutcome, PublishOutcome, SchemaValidator, StreamSummary,
    SubscriptionOptions, ValidatedSchema,
};
pub use envelope::{DEFAULT_NAMESPACE, normalize_envelope, normalize_namespace, now_ns};
pub use error::{BrokerError, BrokerResult};
pub use observability::{
    CausationEdge, CausationGraph, CausationNode, DlqEntry, EventDiffItem, RedriveReport,
    ReplayDiffReport, assemble_causation_graph, build_causation_graph, diff_event_traces,
    inspect_dlq, redrive_dlq, replay_stream,
};
