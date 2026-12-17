//! Strict external framing for opaque client-encrypted agent messages.
use crate::{BrokerError, BrokerResult};
use base64::{Engine, engine::general_purpose::STANDARD};
use chaski_proto::v1::CloudEventEnvelope;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<'a> {
    stream_id: &'a str,
    version: u32,
    wrapped_key: &'a str,
    nonce: &'a str,
    ciphertext: &'a str,
}

/// Validate an encrypted envelope and strip private routing metadata.
///
/// # Errors
/// Returns an invalid argument for malformed or cross-stream frames.
pub fn validate(event: &mut CloudEventEnvelope, stream_id: &str) -> BrokerResult<()> {
    let invalid = || BrokerError::InvalidArgument("expected a sealed agent envelope v1".into());
    let frame: Envelope<'_> = serde_json::from_slice(&event.payload).map_err(|_| invalid())?;
    if event.event_type != "chaski.sealed.v1"
        || uuid::Uuid::parse_str(&event.id).is_err()
        || frame.stream_id != stream_id
        || frame.version == 0
        || !STANDARD
            .decode(frame.wrapped_key)
            .is_ok_and(|key| matches!(key.len(), 256 | 384 | 512))
        || !STANDARD
            .decode(frame.nonce)
            .is_ok_and(|nonce| nonce.len() == 12)
        || !STANDARD
            .decode(frame.ciphertext)
            .is_ok_and(|bytes| bytes.len() > 16)
    {
        return Err(invalid());
    }
    // Rebuild rather than copying arbitrary tracing, task, sender or user headers.
    *event = CloudEventEnvelope {
        id: std::mem::take(&mut event.id),
        event_type: std::mem::take(&mut event.event_type),
        source: "chaski://sealed".into(),
        datacontenttype: "application/json".into(),
        payload: std::mem::take(&mut event.payload),
        ttl_ms: event.ttl_ms,
        deliver_at_ns: event.deliver_at_ns,
        ..Default::default()
    };
    Ok(())
}
