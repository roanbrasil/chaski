//! A limit for chains of events that cause each other, for example two agents that answer each
//! other without end.
//!
//! The length of a chain follows from the stored event that `causation_id` names, never from what
//! a publisher says about it. It is off until [`Broker::limit_chains`] is called.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use chaski_log::{LogStore, StreamId};
use chaski_proto::v1::CloudEventEnvelope;
use tracing::warn;

use crate::broker::{Broker, MAX_READ_BYTES};
use crate::envelope::stored_record_to_envelope;
use crate::error::{BrokerError, BrokerResult};

/// Header of a stored event: how many events led to it. Only the broker sets it.
pub const CHAIN_LENGTH_HEADER: &str = "x-chaski-chain-length";

/// The limit and what it refused.
#[derive(Debug, Default)]
pub(crate) struct Chains {
    limit: OnceLock<u32>,
    refused: AtomicU64,
}

fn length(event: &CloudEventEnvelope) -> u32 {
    let known = event.headers.get(CHAIN_LENGTH_HEADER);
    known.and_then(|length| length.parse().ok()).unwrap_or(0)
}

impl Broker {
    /// Refuses events that more than `limit` others led to, one after the other. Call it before
    /// events are accepted.
    ///
    /// # Errors
    /// Fails for a limit of 0 and if there is one already.
    pub fn limit_chains(&self, limit: u32) -> BrokerResult<()> {
        if limit == 0 {
            return Err(BrokerError::InvalidArgument(
                "a chain limit must be at least 1".into(),
            ));
        }
        self.chains
            .limit
            .set(limit)
            .map_err(|_| BrokerError::InvalidArgument("chain limit already configured".into()))
    }

    /// The limit and how many events it refused since the start, if there is one.
    #[must_use]
    pub fn chain_metrics(&self) -> Option<(u32, u64)> {
        let limit = *self.chains.limit.get()?;
        Some((limit, self.chains.refused.load(Ordering::Relaxed)))
    }

    /// Notes in `event` how many events led to it. `batch` has the lengths of new events that
    /// were not stored yet. With `refuse`, a chain that is too long is an error.
    pub(crate) async fn check_chain(
        &self,
        stream: &StreamId,
        event: &mut CloudEventEnvelope,
        batch: &HashMap<String, u32>,
        refuse: bool,
    ) -> BrokerResult<u32> {
        // A publisher could name any length, and copies bring the one of their source.
        event.headers.remove(CHAIN_LENGTH_HEADER);
        let Some(&limit) = self.chains.limit.get() else {
            return Ok(0);
        };
        if event.causation_id.is_empty() {
            return Ok(0);
        }
        // An unknown cause counts as the beginning of a chain.
        // On the heap, so that publishing without a limit or a cause does not get slower.
        let stored = Box::pin(self.longest_chain(&stream.namespace, &event.causation_id)).await?;
        let cause = batch.get(&event.causation_id).copied().unwrap_or(0);
        let length = stored.max(cause).saturating_add(1);
        if refuse && length > limit {
            self.chains.refused.fetch_add(1, Ordering::Relaxed);
            warn!(%stream, event = %event.id, cause = %event.causation_id, task = %event.task_id,
                correlation = %event.correlation_id, sender = %event.sender, limit,
                "refused an event because its chain is too long");
            return Err(BrokerError::ChainTooLong {
                message_id: event.id.clone(),
                causation_id: event.causation_id.clone(),
                limit,
            });
        }
        event
            .headers
            .insert(CHAIN_LENGTH_HEADER.to_owned(), length.to_string());
        Ok(length)
    }

    /// The length of the chain that ends with event `message_id`. Streams have IDs of their own,
    /// so several can have an event with this one. The longest chain counts.
    async fn longest_chain(&self, namespace: &str, message_id: &str) -> BrokerResult<u32> {
        let mut longest = 0;
        for stream in self.meta.list_streams(namespace)? {
            let id = stream.config.id();
            let receipt = match self.recent_receipt(&id, message_id) {
                Some(recent) => Some(recent),
                None => self.find_receipt(&stream, message_id).await?,
            };
            // A scheduled event has no sequence before its time, and nobody can have seen it.
            let Some(receipt) = receipt.filter(|receipt| receipt.sequence != 0) else {
                continue;
            };
            let (partition, sequence) = (receipt.partition, receipt.sequence);
            let read = self.log.read(&id, partition, sequence, 1, MAX_READ_BYTES);
            // A damaged file of another stream must not stop this publication.
            let records = read.await.unwrap_or_else(|error| {
                warn!(stream = %id, partition, sequence, %error, "cannot read the cause of an event");
                Vec::new()
            });
            // Retention can have removed it. The read then begins with a later event.
            let cause = records.iter().find(|r| r.sequence == sequence);
            if let Some(Ok(cause)) = cause.map(stored_record_to_envelope) {
                longest = longest.max(length(&cause));
            }
        }
        Ok(longest)
    }
}
