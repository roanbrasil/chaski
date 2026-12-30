//! Request and reply. A reply goes straight to the request that waits for it, not into a stream.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chaski_log::StreamId;
use chaski_proto::v1::CloudEventEnvelope;
use tokio::sync::mpsc;
use uuid::Uuid;

use super::{Broker, PublishOutcome, sha256_hex};
use crate::envelope::{normalize_envelope, normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};

/// Replies that may wait for a slow requester.
const BUFFER: usize = 64;

/// The requests that wait for replies, by the address in `reply_to`.
#[derive(Debug, Default)]
pub(crate) struct Replies(Mutex<HashMap<StreamId, Exchange>>);

#[derive(Debug, Default)]
struct Exchange {
    /// More than one if requests share a correlation ID. Each gets every reply.
    waiting: Vec<mpsc::Sender<CloudEventEnvelope>>,
    /// Position and digest of the replies so far, so that a repeated one arrives once.
    seen: HashMap<String, (PublishOutcome, String)>,
}

impl Replies {
    fn lock(&self) -> MutexGuard<'_, HashMap<StreamId, Exchange>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A request that waits. Dropping it ends the wait, also when the caller goes away.
struct Waiting {
    broker: Arc<Broker>,
    address: StreamId,
    replies: mpsc::Receiver<CloudEventEnvelope>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.replies.close();
        let mut all = self.broker.replies.lock();
        if let Some(exchange) = all.get_mut(&self.address) {
            exchange.waiting.retain(|sender| !sender.is_closed());
            if exchange.waiting.is_empty() {
                all.remove(&self.address);
            }
        }
    }
}

impl Broker {
    /// Whether a request waits for events published to `id`.
    pub(super) fn awaits_reply(&self, id: &StreamId) -> bool {
        id.name.starts_with("_reply.") && self.replies.lock().contains_key(id)
    }

    /// Hands a reply to the request that waits for it.
    pub(super) async fn reply(
        &self,
        id: &StreamId,
        mut event: CloudEventEnvelope,
    ) -> BrokerResult<PublishOutcome> {
        let gone = || BrokerError::StreamNotFound {
            namespace: id.namespace.clone(),
            name: id.name.clone(),
        };
        normalize_envelope(&mut event);
        let digest = sha256_hex(&event.payload);
        let waiting = (self.replies.lock().get(id))
            .map(|exchange| exchange.waiting.clone())
            .ok_or_else(gone)?;
        // Room first: a publisher that leaves while it waits has not marked the reply as seen.
        let mut room = Vec::with_capacity(waiting.len());
        for sender in &waiting {
            if let Ok(permit) = sender.reserve().await {
                room.push(permit);
            }
        }
        let mut all = self.replies.lock();
        let exchange = all.get_mut(id).ok_or_else(gone)?;
        if let Some((earlier, seen)) = exchange.seen.get(&event.id) {
            if *seen != digest {
                return Err(BrokerError::IdempotencyConflict {
                    message_id: event.id,
                    expected_sha256: seen.clone(),
                    actual_sha256: digest,
                });
            }
            return Ok(PublishOutcome {
                deduplicated: true,
                ..earlier.clone()
            });
        }
        if room.is_empty() {
            return Err(gone());
        }
        let done = PublishOutcome {
            message_id: event.id.clone(),
            partition: 0,
            sequence: exchange.seen.len() as u64 + 1,
            timestamp_ns: now_ns(),
            deduplicated: false,
        };
        exchange
            .seen
            .insert(event.id.clone(), (done.clone(), digest));
        for permit in room {
            permit.send(event.clone());
        }
        Ok(done)
    }

    /// Publishes `event` as a request. Its replies arrive in the result.
    async fn ask(
        self: &Arc<Self>,
        namespace: &str,
        stream: &str,
        mut event: CloudEventEnvelope,
    ) -> BrokerResult<Waiting> {
        let namespace = normalize_namespace(namespace);
        normalize_envelope(&mut event);
        if event.correlation_id.is_empty() {
            event.correlation_id = Uuid::now_v7().to_string();
        }
        event.reply_to = format!("_reply.{}", event.correlation_id);
        let address = StreamId::new(&namespace, &event.reply_to);
        let (sender, replies) = mpsc::channel(BUFFER);
        self.replies
            .lock()
            .entry(address.clone())
            .or_default()
            .waiting
            .push(sender);
        let waiting = Waiting {
            broker: Arc::clone(self),
            address,
            replies,
        };
        self.publish(&namespace, stream, event).await?;
        Ok(waiting)
    }

    /// Executes a synchronous request-reply on top of the event log.
    ///
    /// Publishes the request with `correlation_id` and with `_reply.<correlation_id>` as
    /// `reply_to`, and waits up to `timeout_ms` for the first event published there. The reply is
    /// not stored, and no stream is created for it.
    ///
    /// # Errors
    /// Returns [`BrokerError::Timeout`] if no reply arrives within `timeout_ms`.
    pub async fn request(
        self: &Arc<Self>,
        namespace: &str,
        stream: &str,
        event: CloudEventEnvelope,
        timeout_ms: u64,
    ) -> BrokerResult<CloudEventEnvelope> {
        let mut waiting = self.ask(namespace, stream, event).await?;
        let timeout = Duration::from_millis(if timeout_ms == 0 { 10_000 } else { timeout_ms });
        let answer = async {
            while let Some(reply) = waiting.replies.recv().await {
                let id = &reply.correlation_id;
                if id.is_empty() || waiting.address.name.strip_prefix("_reply.") == Some(id) {
                    return Some(reply);
                }
            }
            None
        };
        match tokio::time::timeout(timeout, answer).await {
            Ok(Some(reply)) => Ok(reply),
            _ => Err(BrokerError::Timeout(
                timeout.as_millis().try_into().unwrap_or(u64::MAX),
            )),
        }
    }

    /// Executes a streaming request-reply on top of the event log.
    ///
    /// Replies are streamed until a reply carries header `x-chaski-final = "true"`
    /// or `timeout_ms` elapses.
    ///
    /// # Errors
    /// Returns [`BrokerError`] if the publish fails.
    pub async fn request_stream(
        self: &Arc<Self>,
        namespace: &str,
        stream: &str,
        event: CloudEventEnvelope,
        timeout_ms: u64,
    ) -> BrokerResult<mpsc::Receiver<(CloudEventEnvelope, bool)>> {
        let mut waiting = self.ask(namespace, stream, event).await?;
        let (sender, receiver) = mpsc::channel(BUFFER);
        let timeout = Duration::from_millis(if timeout_ms == 0 { 30_000 } else { timeout_ms });
        tokio::spawn(async move {
            let forward = async {
                while let Some(reply) = waiting.replies.recv().await {
                    let last = (reply.headers.get("x-chaski-final")).is_some_and(|v| v == "true");
                    if sender.send((reply, last)).await.is_err() || last {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = tokio::time::timeout(timeout, forward) => {}
                () = sender.closed() => {}
            }
        });
        Ok(receiver)
    }
}
