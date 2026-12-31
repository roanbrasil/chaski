//! Stores delayed events in their streams once they are due.
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use chaski_log::{DelayedRecord, FsyncPolicy, IdempotencyRecord, LogRecord, LogStore, StreamId};
use tracing::{debug, warn};

use super::{Broker, now_ns, sha256_hex};
use crate::error::BrokerResult;

/// Events handled in one pass.
const PASS: usize = 128;
/// Pause after the first failure of an event. It doubles with each further one.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

/// Due events that could not be stored, by their key. After a restart each is tried at once.
#[derive(Debug, Default)]
pub(crate) struct Failures(Mutex<HashMap<String, Failure>>);

#[derive(Debug)]
struct Failure {
    attempts: u32,
    next: Instant,
    /// The event is in its stream, only its receipt is missing.
    stored: Option<IdempotencyRecord>,
}

impl Failures {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Failure>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `key` back for a while. Returns the attempts so far and the pause.
    fn add(&self, key: &str, stored: Option<IdempotencyRecord>) -> (u32, Duration) {
        let mut failures = self.lock();
        let failure = failures.entry(key.to_owned()).or_insert(Failure {
            attempts: 0,
            next: Instant::now(),
            stored: None,
        });
        let pause = FIRST_PAUSE
            .saturating_mul(1 << failure.attempts.min(6))
            .min(LONGEST_PAUSE);
        failure.attempts = failure.attempts.saturating_add(1);
        failure.next = Instant::now() + pause;
        failure.stored = stored;
        (failure.attempts, pause)
    }
}

impl Broker {
    /// Delayed events that are due but could not be stored yet. The broker tries each again.
    #[must_use]
    pub fn failing_delayed_events(&self) -> usize {
        self.delayed_failures.lock().len()
    }

    pub(super) async fn promote_due_delayed(&self) -> BrokerResult<()> {
        let due = {
            let failures = self.delayed_failures.lock();
            let now = Instant::now();
            self.meta.due_delayed(now_ns(), PASS, |key| {
                failures.get(key).is_some_and(|f| f.next > now)
            })?
        };
        for (key, item) in due {
            let id = StreamId::new(&item.namespace, &item.stream);
            let message = item.id.clone();
            let mut stored = (self.delayed_failures.lock())
                .get(&key)
                .and_then(|f| f.stored.clone());
            match self.store_delayed(&id, &key, item, &mut stored).await {
                Ok(()) => {
                    self.delayed_failures.lock().remove(&key);
                }
                Err(error) => {
                    let (attempts, pause) = self.delayed_failures.add(&key, stored);
                    warn!(stream = %id, event = message, %error, attempts, ?pause,
                        "could not store a delayed event, trying again");
                }
            }
        }
        Ok(())
    }

    /// Stores one due event and its receipt. `stored` keeps the receipt if only that fails.
    async fn store_delayed(
        &self,
        id: &StreamId,
        key: &str,
        item: DelayedRecord,
        stored: &mut Option<IdempotencyRecord>,
    ) -> BrokerResult<()> {
        let _guard = self.lock_message(id, &item.id).await?;
        let Some(meta) = self.meta.get_stream(id)? else {
            return Ok(self.meta.finish_delayed(key)?);
        };
        let existing = self.meta.get_idempotency(id, &item.id)?;
        if existing.as_ref().is_some_and(|r| r.sequence != 0) {
            return Ok(self.meta.finish_delayed(key)?);
        }
        let settled = if let Some(settled) = stored {
            settled
        } else {
            let partition = existing.map_or_else(
                || {
                    let key = String::from_utf8_lossy(&item.key);
                    self.select_partition(&key, meta.config.partitions)
                },
                |r| r.partition,
            );
            let payload_sha256 = sha256_hex(&item.payload);
            let record = LogRecord {
                key: Bytes::from(item.key),
                headers: Bytes::from(item.headers),
                payload: Bytes::from(item.payload),
                timestamp_ns: now_ns(),
                ttl_ms: item.ttl_ms,
                deliver_at_ns: 0,
            };
            let receipt = self
                .log
                .append(id, partition, FsyncPolicy::Always, vec![record])
                .await?;
            self.notify_stream(id).await;
            stored.insert(IdempotencyRecord {
                partition,
                sequence: receipt.first_sequence,
                timestamp_ns: receipt.timestamp_ns,
                payload_sha256,
            })
        };
        let generation = self.raft().is_none().then_some(meta.stream_id.as_str());
        self.commits
            .publish_for(id, &item.id, settled, generation)
            .await?;
        self.meta.finish_delayed(key)?;
        debug!(stream = %id, seq = settled.sequence, "promoted delayed message");
        Ok(())
    }
}
