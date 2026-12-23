//! Keeps deduplication receipts and the log in agreement. Receipts are not synced when an event is
//! published: after a crash they are rebuilt from the log.
use std::collections::HashMap;

use chaski_log::meta::settle::{Recovery, partition_key};
use chaski_log::{IdempotencyRecord, LogStore, StreamId};

use crate::broker::{Broker, MAX_READ_BYTES, SECURITY_AUDIT_STREAM, sha256_hex};
use crate::envelope::stored_record_to_envelope;
use crate::error::BrokerResult;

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

    pub(crate) async fn ensure_receipts(&self, id: &StreamId) -> BrokerResult<()> {
        self.check_receipts().await?;
        if let Some(retry) = self.receipts_checked.get().and_then(|map| map.get(id)) {
            retry
                .get_or_try_init(|| async {
                    let found = self.scan_stream(id).await?;
                    self.meta.recover_receipts(&found)?;
                    Ok::<(), crate::error::BrokerError>(())
                })
                .await?;
        }
        Ok(())
    }

    async fn recover_receipts(&self) -> BrokerResult<HashMap<StreamId, tokio::sync::OnceCell<()>>> {
        let mut failed = HashMap::new();
        let mut checked = Recovery::default();
        for stream in self.meta.list_streams("")? {
            if stream.config.name == SECURITY_AUDIT_STREAM {
                continue;
            }
            let id = stream.config.id();
            match self.scan_stream(&id).await {
                Ok(found) => {
                    checked.ends.extend(found.ends);
                    checked.receipts.extend(found.receipts);
                }
                Err(error) => {
                    tracing::error!(stream = %id.key(), %error, "receipt recovery failed, blocking this stream until retry");
                    failed.insert(id, tokio::sync::OnceCell::new());
                }
            }
        }
        if !checked.ends.is_empty() {
            self.meta.recover_receipts(&checked)?;
        }
        Ok(failed)
    }

    // IDs are scoped to a stream. Never commit a partial partition scan.
    async fn scan_stream(&self, id: &StreamId) -> BrokerResult<Recovery> {
        let Some(stream) = self.meta.get_stream(id)? else {
            return Ok(Recovery::default());
        };
        let mut found = Recovery::default();
        for partition in 0..stream.config.partitions {
            let key = partition_key(id, partition);
            let end = self
                .compare_partition(id, partition, &key, &mut found)
                .await?;
            found.ends.insert(key, end);
        }
        Ok(found)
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
        // Only v2 positions certify a contiguous prefix. Scan legacy logs once.
        let checked = self.meta.settled(key)?.unwrap_or(0).min(end);
        let mut next = checked + 1;
        while next <= end {
            let page = self
                .log
                .read(id, partition, next, 500, MAX_READ_BYTES)
                .await?;
            // Retention and compaction can remove the newest events and keep their sequences.
            let Some(last) = page.last() else { break };
            next = last.sequence + 1;
            for record in &page {
                let Ok(event) = stored_record_to_envelope(record) else {
                    tracing::warn!(partition = %key, record.sequence, "event has no readable ID");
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
