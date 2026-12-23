//! Keeps deduplication receipts and the log in agreement. Receipts are not synced when an event is
//! published: after a crash they are rebuilt from the log.
use std::collections::BTreeMap;

use chaski_log::meta::settle::{Recovery, partition_key};
use chaski_log::{IdempotencyRecord, LogStore, StreamId};

use crate::broker::{Broker, MAX_READ_BYTES, SECURITY_AUDIT_STREAM, sha256_hex};
use crate::envelope::stored_record_to_envelope;
use crate::error::BrokerResult;

/// Records checked before the last settled one. A publish holds one of 128 locks from the append
/// to the receipt, so only that many events can be waiting for a receipt.
const IN_FLIGHT_MARGIN: u64 = 256;

/// Background sync rounds, of 10 ms each, between two settlements.
pub(crate) const SETTLE_TICKS: u16 = 1000;
/// Settle early at this many receipts, to bound memory and the work of a restart.
pub(crate) const MAX_UNSETTLED: usize = 50_000;

impl Broker {
    /// Syncs the log, then makes the receipts of the synced events durable.
    pub(crate) async fn sync_and_settle(&self) -> BrokerResult<()> {
        let items = self.commits.take_unsettled();
        let synced = self.log.sync_all_dirty().await;
        if items.is_empty() {
            return Ok(synced?);
        }
        // After a failed sync the notes stay, so a restart compares these receipts with the log.
        let settled = if synced.is_ok() { items } else { Vec::new() };
        self.commits.settle(settled).await?;
        Ok(synced?)
    }

    /// Compares receipts with the log once, before the first publish after a start.
    pub(crate) async fn check_receipts(&self) -> BrokerResult<()> {
        if self.quorum.is_none() {
            self.receipts_checked
                .get_or_try_init(|| self.recover_receipts())
                .await?;
        }
        Ok(())
    }

    async fn recover_receipts(&self) -> BrokerResult<()> {
        let mut found = Recovery {
            receipts: Vec::new(),
            ends: BTreeMap::new(),
        };
        for stream in self.meta.list_streams("")? {
            let config = &stream.config;
            let id = StreamId::new(&config.namespace, &config.name);
            // Audit entries carry no receipts.
            if config.name == SECURITY_AUDIT_STREAM {
                continue;
            }
            for partition in 0..config.partitions {
                let key = partition_key(&id, partition);
                // One damaged partition must not stop publishing to the others.
                match self
                    .compare_partition(&id, partition, &key, &mut found)
                    .await
                {
                    Ok(end) => {
                        found.ends.insert(key, end);
                    }
                    Err(error) => {
                        tracing::error!(partition = %key, %error, "receipts cannot be checked");
                    }
                }
            }
        }
        if !found.ends.is_empty() {
            self.meta.recover_receipts(&found)?;
        }
        Ok(())
    }

    /// Collects the receipts missing for the newest events, and returns the last sequence.
    async fn compare_partition(
        &self,
        id: &StreamId,
        partition: u32,
        key: &str,
        found: &mut Recovery,
    ) -> BrokerResult<u64> {
        let stats = self.log.partition_stats(id, partition).await?;
        let end = stats.next_sequence.saturating_sub(1);
        // Earlier versions kept no settled position, because each receipt was synced at once.
        let settled = self.meta.settled(key)?.unwrap_or(end).min(end);
        let checked = settled.saturating_sub(IN_FLIGHT_MARGIN);
        let mut next = checked + 1;
        while next <= end {
            let page = self
                .log
                .read(id, partition, next, 500, MAX_READ_BYTES)
                .await?;
            let Some(last) = page.last() else { break };
            next = last.sequence + 1;
            for record in &page {
                let Ok(event) = stored_record_to_envelope(record) else {
                    continue;
                };
                if event.id.is_empty() || self.meta.get_idempotency(id, &event.id)?.is_some() {
                    continue;
                }
                let receipt = IdempotencyRecord {
                    partition,
                    sequence: record.sequence,
                    timestamp_ns: record.timestamp_ns,
                    payload_sha256: sha256_hex(&record.payload),
                };
                found.receipts.push((id.clone(), event.id, receipt));
            }
        }
        Ok(end)
    }
}
