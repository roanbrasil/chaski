//! Durable evidence of the first positive ACK for a stream position and group.
use super::{IN_FLIGHT_TABLE, MetaStore, STREAMS_TABLE, in_flight_key, meta_error};
use crate::{InFlightRecord, LogError, LogResult, StreamId, StreamMetadata};
use redb::{ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};

pub(super) const ACKS: TableDefinition<'_, &str, &str> = TableDefinition::new("ack_receipts_v1");

fn key(id: &str, group: &str, partition: u32, sequence: u64) -> LogResult<String> {
    Ok(serde_json::to_string(&(id, group, partition, sequence))?)
}

pub(super) fn record(
    tx: &WriteTransaction,
    stream: &StreamId,
    group: &str,
    timestamp: i64,
    lease: &str,
) -> LogResult<()> {
    let item: InFlightRecord = serde_json::from_str(lease)?;
    let streams = tx.open_table(STREAMS_TABLE).map_err(meta_error)?;
    let raw = streams
        .get(stream.key().as_str())
        .map_err(meta_error)?
        .ok_or_else(|| LogError::Meta("missing stream during ACK".into()))?;
    let meta: StreamMetadata = serde_json::from_str(raw.value())?;
    let k = key(&meta.stream_id, group, item.partition, item.sequence)?;
    let mut table = tx.open_table(ACKS).map_err(meta_error)?;
    if table.get(k.as_str()).map_err(meta_error)?.is_none() {
        let receipt = serde_json::json!({
            "stream_id":meta.stream_id, "group":group, "partition":item.partition,
            "sequence":item.sequence, "delivery_id":item.delivery_id,
            "consumer_id":item.consumer_id,"attempt":item.attempt,"received_at_ns":timestamp
        });
        table
            .insert(k.as_str(), receipt.to_string().as_str())
            .map_err(meta_error)?;
    }
    Ok(())
}

impl MetaStore {
    /// Initialize the optional ACK index before accepting traffic.
    ///
    /// # Errors
    /// Returns storage errors.
    pub fn prepare_ack_index(&self) -> LogResult<()> {
        let tx = self.db.begin_write().map_err(meta_error)?;
        tx.open_table(ACKS).map_err(meta_error)?;
        tx.commit().map_err(meta_error)
    }

    /// Fetch a positive ACK by immutable stream identity and position.
    ///
    /// # Errors
    /// Returns storage or decoding errors.
    pub fn ack_receipt(
        &self,
        id: &str,
        group: &str,
        partition: u32,
        sequence: u64,
    ) -> LogResult<Option<serde_json::Value>> {
        let k = key(id, group, partition, sequence)?;
        let tx = self.db.begin_read().map_err(meta_error)?;
        let t = tx.open_table(ACKS).map_err(meta_error)?;
        let value = t.get(k.as_str()).map_err(meta_error)?;
        Ok(value.map(|v| serde_json::from_str(v.value())).transpose()?)
    }

    /// Remove a lease and persist its receipt atomically for blocking callers.
    ///
    /// # Errors
    /// Returns storage or decoding errors. A failed transaction retains the lease.
    pub fn ack_with_receipt(
        &self,
        stream: &StreamId,
        group: &str,
        id: &str,
        timestamp: i64,
    ) -> LogResult<bool> {
        let tx = self.db.begin_write().map_err(meta_error)?;
        {
            let mut leases = tx.open_table(IN_FLIGHT_TABLE).map_err(meta_error)?;
            let Some(raw) = leases
                .remove(in_flight_key(stream, group, id).as_str())
                .map_err(meta_error)?
            else {
                return Ok(false);
            };
            record(&tx, stream, group, timestamp, raw.value())?;
        }
        tx.commit().map_err(meta_error)?;
        Ok(true)
    }
}

impl MetaStore {
    /// Scan at most 512 receipts, removing only those older than the cutoff.
    /// Return the last scanned key for pagination, or None at the end of the index.
    ///
    /// # Errors
    /// Reading, decoding or removing records may fail. Invalid timestamps abort the page.
    pub fn expire_ack_page(&self, cutoff: i64, after: Option<&str>) -> LogResult<Option<String>> {
        use std::ops::Bound::{Excluded, Unbounded};
        let tx = self.db.begin_write().map_err(meta_error)?;
        let mut next = None;
        {
            let mut table = tx.open_table(ACKS).map_err(meta_error)?;
            let mut expired = Vec::new();
            let mut count = 0;
            for row in table
                .range((after.map_or(Unbounded, Excluded), Unbounded))
                .map_err(meta_error)?
                .take(512)
            {
                let (key, value) = row.map_err(meta_error)?;
                let raw: serde_json::Value = serde_json::from_str(value.value())?;
                let timestamp = raw["received_at_ns"]
                    .as_i64()
                    .ok_or_else(|| meta_error("invalid ACK timestamp"))?;
                if timestamp < cutoff {
                    expired.push(key.value().to_owned());
                }
                count += 1;
                if count == 512 {
                    next = Some(key.value().to_owned());
                }
            }
            if expired.is_empty() {
                return Ok(next);
            }
            for key in expired {
                table.remove(key.as_str()).map_err(meta_error)?;
            }
        }
        tx.commit().map_err(meta_error)?;
        Ok(next)
    }
}
