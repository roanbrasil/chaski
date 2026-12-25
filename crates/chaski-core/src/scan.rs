//! Complete reads of a stream, page by page.
//!
//! [`Broker::read_events`] returns one short page in time order, so a caller cannot tell where to
//! go on. A scan follows the log sequence of each partition instead, and knows when it is done.

use chaski_log::{LogStore, StreamId};
use chaski_proto::v1::Delivery;

use crate::broker::{Broker, MAX_READ_BYTES};
use crate::envelope::{normalize_namespace, now_ns, stored_record_to_envelope};
use crate::error::{BrokerError, BrokerResult};

/// Records read at a time.
const PAGE: usize = 500;
/// Payload bytes that [`Broker::read_all_events`] may hold in memory.
const MAX_HELD_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug)]
struct Range {
    partition: u32,
    next: u64,
    end: u64,
}

/// Position of a read over every partition of a stream. It ends at the events that were stored
/// when it started, so a busy stream does not keep it going.
#[derive(Debug)]
pub struct EventScan {
    id: StreamId,
    ranges: Vec<Range>,
}

impl EventScan {
    /// Reads up to `max` records of one partition, in log order. Returns `None` at the end.
    ///
    /// A page can be empty before the end, when all its events have expired. The partition that is
    /// furthest behind goes first, so none of them waits for the others to finish.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] if the log cannot be read. The position does not move.
    pub async fn next_page(
        &mut self,
        broker: &Broker,
        max: usize,
    ) -> BrokerResult<Option<Vec<Delivery>>> {
        let Some(range) = self
            .ranges
            .iter_mut()
            .filter(|r| r.next <= r.end)
            .min_by_key(|r| r.next)
        else {
            return Ok(None);
        };
        let partition = range.partition;
        let records = broker
            .log
            .read(
                &self.id,
                partition,
                range.next,
                max.clamp(1, PAGE),
                MAX_READ_BYTES,
            )
            .await?;
        // Nothing left means that retention or compaction removed the rest.
        range.next = records
            .last()
            .map_or(range.end, |r| r.sequence.min(range.end))
            + 1;

        let now = now_ns();
        let mut page = Vec::with_capacity(records.len());
        for record in &records {
            if record.sequence > range.end || record.is_expired(now) {
                continue;
            }
            match stored_record_to_envelope(record) {
                Ok(event) => page.push(Delivery {
                    delivery_id: format!("hist-{partition}-{}", record.sequence),
                    namespace: self.id.namespace.clone(),
                    stream: self.id.name.clone(),
                    partition,
                    sequence: record.sequence,
                    delivery_attempt: 1,
                    event: Some(event),
                }),
                Err(err) => tracing::warn!(stream = %self.id, partition,
                    sequence = record.sequence, error = %err, "skipping an unreadable event"),
            }
        }
        Ok(Some(page))
    }

    /// `true` when every partition was read to its end.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.ranges.iter().all(|r| r.next > r.end)
    }

    /// The next sequence to read in each partition.
    pub fn positions(&self) -> impl Iterator<Item = (u32, u64)> + '_ {
        self.ranges.iter().map(|r| (r.partition, r.next))
    }
}

/// Events read by [`Broker::read_all_events`].
#[derive(Debug)]
pub struct StoredEvents {
    /// The events, sorted by time.
    pub events: Vec<Delivery>,
    /// `false` if the limit left events out.
    pub complete: bool,
}

impl Broker {
    /// Starts a scan of `(namespace, stream)`. `from` gives the first sequence of each partition.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`] or [`BrokerError::Log`].
    pub async fn scan_events(
        &self,
        namespace: &str,
        stream: &str,
        from: impl Fn(u32) -> u64 + Send + Sync,
    ) -> BrokerResult<EventScan> {
        let id = StreamId::new(normalize_namespace(namespace), stream);
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;
        let mut ranges = Vec::new();
        for partition in 0..meta.config.partitions {
            let stats = self.log.partition_stats(&id, partition).await?;
            ranges.push(Range {
                partition,
                next: from(partition).max(1),
                end: stats.next_sequence.saturating_sub(1),
            });
        }
        Ok(EventScan { id, ranges })
    }

    /// Reads the events of a stream, `limit` at most, sorted by time.
    ///
    /// # Errors
    /// Returns [`BrokerError::StreamNotFound`], [`BrokerError::Log`], or
    /// [`BrokerError::InvalidArgument`] if the events are too large to hold in memory.
    pub async fn read_all_events(
        &self,
        namespace: &str,
        stream: &str,
        limit: usize,
    ) -> BrokerResult<StoredEvents> {
        let mut scan = self.scan_events(namespace, stream, |_| 1).await?;
        let mut out: Vec<Delivery> = Vec::new();
        let mut bytes = 0;
        while out.len() < limit
            && let Some(page) = scan.next_page(self, limit - out.len()).await?
        {
            bytes += page.iter().map(payload_len).sum::<usize>();
            if bytes > MAX_HELD_BYTES {
                return Err(BrokerError::InvalidArgument(format!(
                    "the events of '{namespace}/{stream}' take more than {MAX_HELD_BYTES} bytes; lower the limit"
                )));
            }
            out.extend(page);
        }
        sort_by_time(&mut out);
        Ok(StoredEvents {
            events: out,
            complete: scan.is_done(),
        })
    }
}

pub(crate) fn payload_len(delivery: &Delivery) -> usize {
    delivery.event.as_ref().map_or(0, |e| e.payload.len())
}

pub(crate) fn sort_by_time(deliveries: &mut [Delivery]) {
    deliveries.sort_by_key(|d| {
        let time = d.event.as_ref().map_or(0, |e| e.time_ns);
        (time, d.partition, d.sequence)
    });
}
