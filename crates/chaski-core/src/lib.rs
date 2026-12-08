//! Core domain models, `CloudEvents` agent envelope, consumer groups, and broker engine.

pub mod broker;
pub mod envelope;
pub mod error;

pub use broker::{
    Broker, ConsumerGroupSummary, NackOutcome, PublishOutcome, SchemaValidator, StreamSummary,
    SubscriptionOptions, ValidatedSchema,
};
pub use envelope::{DEFAULT_NAMESPACE, normalize_envelope, normalize_namespace, now_ns};
pub use error::{BrokerError, BrokerResult};
