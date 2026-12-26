//! `CloudEvents` v1.0.2 agent envelope helpers and storage encoding.

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use chaski_log::{LogRecord, StoredRecord};
use chaski_proto::v1::CloudEventEnvelope;
use prost::Message;
use uuid::Uuid;

use crate::error::BrokerResult;

/// Default namespace when callers omit one.
pub const DEFAULT_NAMESPACE: &str = "default";

/// Returns the current UTC timestamp in nanoseconds since the Unix epoch.
#[must_use]
pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_nanos()).ok())
        .unwrap_or(0)
}

/// Normalizes a namespace string, defaulting empty strings to `"default"`.
#[must_use]
pub fn normalize_namespace(ns: &str) -> String {
    if ns.trim().is_empty() {
        DEFAULT_NAMESPACE.to_owned()
    } else {
        ns.to_owned()
    }
}

/// Ensures required `CloudEvents` attributes (`specversion`, `id`, `time_ns`) are populated.
pub fn normalize_envelope(env: &mut CloudEventEnvelope) {
    if env.specversion.is_empty() {
        "1.0".clone_into(&mut env.specversion);
    }
    if env.id.is_empty() {
        env.id = Uuid::now_v7().to_string();
    }
    if env.time_ns == 0 {
        env.time_ns = now_ns();
    }
}

/// Converts a [`CloudEventEnvelope`] into a [`LogRecord`] by encoding envelope metadata
/// (with payload cleared) into `headers` and keeping `payload` opaque in `LogRecord::payload`.
#[must_use]
pub fn envelope_to_log_record(env: &CloudEventEnvelope) -> LogRecord {
    into_log_record(env.clone())
}

/// [`envelope_to_log_record`] without a copy of the event.
pub(crate) fn into_log_record(mut env: CloudEventEnvelope) -> LogRecord {
    let payload = std::mem::take(&mut env.payload);
    let headers = Bytes::from(env.encode_to_vec());

    LogRecord {
        key: Bytes::from(env.partition_key),
        headers,
        payload,
        timestamp_ns: env.time_ns,
        ttl_ms: env.ttl_ms,
        deliver_at_ns: env.deliver_at_ns,
    }
}

/// Reconstructs a [`CloudEventEnvelope`] from a committed [`StoredRecord`].
///
/// # Errors
/// Returns [`crate::BrokerError::Decode`] if the stored protobuf headers are malformed.
pub fn stored_record_to_envelope(rec: &StoredRecord) -> BrokerResult<CloudEventEnvelope> {
    let mut env = CloudEventEnvelope::decode(rec.headers.as_ref())?;
    env.payload = rec.payload.clone();
    if env.time_ns == 0 {
        env.time_ns = rec.timestamp_ns;
    }
    Ok(env)
}
