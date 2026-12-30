//! Events of one producer that arrived together. They share a lookup, a write and a notification.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chaski_log::{
    AppendReceipt, FsyncPolicy, IdempotencyRecord, LogRecord, StreamId, StreamMetadata,
};
use chaski_proto::v1::CloudEventEnvelope;
use futures::future::join_all;

use super::replication::NewEvent;
use super::{Broker, PublishOutcome, publish_slot, sha256_hex};
use crate::envelope::{into_log_record, normalize_envelope, normalize_namespace, now_ns};
use crate::error::{BrokerError, BrokerResult};
use crate::finish::finish;
use crate::pressure::Admission;

/// What happened to a batch, in the order of its events.
#[derive(Debug, Default)]
pub struct BatchOutcome {
    /// Every event before the first one that failed.
    pub confirmed: Vec<PublishOutcome>,
    /// Why the next event failed. Later events are not reported. In a stream with several
    /// partitions and in a cluster they may be stored, and publishing them again is safe.
    pub error: Option<BrokerError>,
}

/// An event that passed the checks that need no lock.
struct Ready {
    event: CloudEventEnvelope,
    payload_sha256: String,
}

/// The stream that events go to, as it was when they were checked, and their admission.
pub(super) struct Target {
    id: StreamId,
    stream_id: String,
    policy: FsyncPolicy,
    epoch: u64,
    /// Kept until the last event is stored.
    _admission: Arc<Admission>,
}

impl Target {
    pub(super) fn new(meta: &StreamMetadata, epoch: u64, admission: Arc<Admission>) -> Self {
        Self {
            id: meta.config.id(),
            stream_id: meta.stream_id.clone(),
            policy: meta.config.fsync_policy,
            epoch,
            _admission: admission,
        }
    }
}

/// The new events of one partition.
#[derive(Default)]
struct Part {
    /// Positions in the batch.
    at: Vec<usize>,
    records: Vec<LogRecord>,
    receipts: Vec<(String, IdempotencyRecord)>,
}

impl Broker {
    /// Publishes events in order, with the same checks as [`Self::publish`].
    pub async fn publish_batch(
        &self,
        namespace: &str,
        stream: &str,
        events: Vec<CloudEventEnvelope>,
    ) -> BatchOutcome {
        self.publish_batch_admitted(Admission::default(), namespace, stream, events)
            .await
    }

    /// Like [`Self::publish_batch`], for events that [`Self::admit_publish`] let in together. See
    /// [`Self::publish_admitted`].
    pub async fn publish_batch_admitted(
        &self,
        admission: Admission,
        namespace: &str,
        stream: &str,
        events: Vec<CloudEventEnvelope>,
    ) -> BatchOutcome {
        let mut done = BatchOutcome::default();
        if let Err(err) = self
            .publish_all(
                Arc::new(admission),
                namespace,
                stream,
                events,
                &mut done.confirmed,
            )
            .await
        {
            done.error = Some(err);
        }
        done
    }

    async fn publish_all(
        &self,
        admission: Arc<Admission>,
        namespace: &str,
        stream: &str,
        events: Vec<CloudEventEnvelope>,
        confirmed: &mut Vec<PublishOutcome>,
    ) -> BrokerResult<()> {
        self.ready_leader().await?;
        let id = StreamId::new(normalize_namespace(namespace), stream);
        if self.awaits_reply(&id) {
            for event in events {
                confirmed.push(self.reply(&id, event).await?);
            }
            return Ok(());
        }
        let epoch = self.meta.stream_epoch();
        let meta = self
            .meta
            .get_stream(&id)?
            .ok_or_else(|| BrokerError::StreamNotFound {
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            })?;
        let special =
            meta.fork.is_some() || events.iter().any(|event| event.deliver_at_ns > now_ns());
        if special || events.len() < 2 {
            for event in events {
                let admission = Arc::clone(&admission);
                let done = self.publish_with(admission, namespace, stream, event, true);
                confirmed.push(done.await?);
            }
            return Ok(());
        }

        let target = Arc::new(Target::new(&meta, epoch, admission));
        let mut ready = Vec::with_capacity(events.len());
        let mut ids = HashSet::with_capacity(events.len());
        for event in events {
            let checked = self.check_event(&meta, event).await;
            let repeated = match &checked {
                Ok(item) => !ids.insert(item.event.id.clone()),
                Err(_) => true,
            };
            if repeated {
                // The events before this one must be stored first.
                self.publish_ready(&target, &meta, std::mem::take(&mut ready), confirmed)
                    .await?;
                ids.clear();
            }
            let item = checked?;
            ids.insert(item.event.id.clone());
            ready.push(item);
        }
        self.publish_ready(&target, &meta, ready, confirmed).await
    }

    async fn check_event(
        &self,
        meta: &StreamMetadata,
        mut event: CloudEventEnvelope,
    ) -> BrokerResult<Ready> {
        if meta.config.encrypted {
            crate::sealed::validate(&mut event, &meta.stream_id)?;
        }
        normalize_envelope(&mut event);
        if !meta.config.schemaless {
            self.validate_contract(meta, &mut event).await?;
        }
        let payload_sha256 = sha256_hex(&event.payload);
        Ok(Ready {
            event,
            payload_sha256,
        })
    }

    /// Stores events with different IDs.
    #[allow(clippy::too_many_lines)]
    async fn publish_ready(
        &self,
        target: &Arc<Target>,
        meta: &StreamMetadata,
        ready: Vec<Ready>,
        confirmed: &mut Vec<PublishOutcome>,
    ) -> BrokerResult<()> {
        if ready.is_empty() {
            return Ok(());
        }
        if self.raft().is_some() {
            return self.publish_replicated(meta, ready, confirmed).await;
        }
        let id = &target.id;
        self.ensure_receipts(id).await?;
        let mut slots: Vec<_> = ready.iter().map(|r| publish_slot(&r.event.id)).collect();
        // Every batch takes its locks in the same order, so two batches cannot block each other.
        slots.sort_unstable();
        slots.dedup();
        let mut guards = Vec::with_capacity(slots.len());
        for slot in slots {
            guards.push(self.lock_slot(slot).await);
        }

        let known = self
            .meta
            .get_receipts(id, ready.iter().map(|r| r.event.id.as_str()))?;
        let mut results: Vec<BrokerResult<Option<PublishOutcome>>> = Vec::new();
        let mut parts: BTreeMap<u32, Part> = BTreeMap::new();
        // An event can be the cause of a later one in the same batch.
        let mut chains = HashMap::new();
        for (at, (mut item, known)) in ready.into_iter().zip(known).enumerate() {
            let message_id = item.event.id.clone();
            if let Some(known) = known {
                if !known.payload_sha256.is_empty() && known.payload_sha256 != item.payload_sha256 {
                    results.push(Err(BrokerError::IdempotencyConflict {
                        message_id,
                        expected_sha256: known.payload_sha256,
                        actual_sha256: item.payload_sha256,
                    }));
                    break;
                }
                results.push(Ok(Some(PublishOutcome {
                    message_id,
                    partition: known.partition,
                    sequence: known.sequence,
                    timestamp_ns: known.timestamp_ns,
                    deduplicated: true,
                })));
                continue;
            }
            match self.check_chain(id, &mut item.event, &chains, true).await {
                Ok(0) => {}
                Ok(length) => {
                    chains.insert(message_id.clone(), length);
                }
                Err(err) => {
                    results.push(Err(err));
                    break;
                }
            }
            let partition =
                self.select_partition(&item.event.partition_key, meta.config.partitions);
            let part = parts.entry(partition).or_default();
            part.at.push(at);
            part.receipts.push((
                message_id,
                IdempotencyRecord {
                    partition,
                    sequence: 0,
                    timestamp_ns: item.event.time_ns,
                    payload_sha256: item.payload_sha256,
                },
            ));
            part.records.push(into_log_record(item.event));
            results.push(Ok(None));
        }

        let stored = if parts.is_empty() {
            Vec::new()
        } else {
            let broker = self.shared()?;
            let target = Arc::clone(target);
            let bytes = parts.values().flat_map(|part| &part.records);
            let bytes = bytes.map(|r| r.key.len() + r.headers.len() + r.payload.len());
            let room = self.started.room(bytes.sum()).await;
            finish(async move {
                let _held = (guards, room);
                join_all(
                    parts
                        .into_iter()
                        .map(|(partition, part)| broker.store_part(&target, partition, part)),
                )
                .await
            })
            .await
        };
        for (at, outcome) in stored {
            match outcome {
                Ok(outcomes) => {
                    for (at, outcome) in at.into_iter().zip(outcomes) {
                        results[at] = Ok(Some(outcome));
                    }
                }
                Err(err) => {
                    if let Some(first) = at.first() {
                        results[*first] = Err(err);
                    }
                }
            }
        }
        for result in results {
            let Some(outcome) = result? else { break };
            confirmed.push(outcome);
        }
        Ok(())
    }

    /// Stores events with different IDs in a cluster. The rounds of consensus carry them together.
    ///
    /// No lock is held, as for a single event: the log decides which of two repetitions is first.
    async fn publish_replicated(
        &self,
        meta: &StreamMetadata,
        ready: Vec<Ready>,
        confirmed: &mut Vec<PublishOutcome>,
    ) -> BrokerResult<()> {
        let id = meta.config.id();
        let mut known = Vec::with_capacity(ready.len());
        let mut new = Vec::new();
        let mut conflict = None;
        for item in ready {
            let message_id = item.event.id.clone();
            let receipt = match self.recent_receipt(&id, &message_id) {
                Some(recent) => Some(recent),
                None => self.find_receipt(meta, &message_id).await?,
            };
            let Some(receipt) = receipt else {
                let partition =
                    self.select_partition(&item.event.partition_key, meta.config.partitions);
                known.push(None);
                new.push(NewEvent {
                    partition,
                    message_id,
                    payload_sha256: item.payload_sha256,
                    record: into_log_record(item.event),
                });
                continue;
            };
            if !receipt.payload_sha256.is_empty() && receipt.payload_sha256 != item.payload_sha256 {
                conflict = Some(BrokerError::IdempotencyConflict {
                    message_id,
                    expected_sha256: receipt.payload_sha256,
                    actual_sha256: item.payload_sha256,
                });
                break;
            }
            known.push(Some(PublishOutcome {
                message_id,
                partition: receipt.partition,
                sequence: receipt.sequence,
                timestamp_ns: receipt.timestamp_ns,
                deduplicated: true,
            }));
        }
        let stored = if new.is_empty() {
            Vec::new()
        } else {
            self.replicate_all(&id, meta, new).await?
        };
        let mut stored = stored.into_iter();
        for outcome in known {
            match outcome.map(Ok).or_else(|| stored.next()) {
                Some(outcome) => confirmed.push(outcome?),
                None => return Ok(()),
            }
        }
        conflict.map_or(Ok(()), Err)
    }

    async fn store_part(
        &self,
        target: &Target,
        partition: u32,
        mut part: Part,
    ) -> (Vec<usize>, BrokerResult<Vec<PublishOutcome>>) {
        let stored = self
            .append_new(target, partition, part.records, &mut part.receipts)
            .await;
        if let Err(err) = stored {
            return (part.at, Err(err));
        }
        let outcomes = part
            .receipts
            .into_iter()
            .map(|(message_id, receipt)| PublishOutcome {
                message_id,
                partition,
                sequence: receipt.sequence,
                timestamp_ns: receipt.timestamp_ns,
                deduplicated: false,
            })
            .collect();
        (part.at, Ok(outcomes))
    }

    /// Appends new events, keeps their `receipts` with the sequences they got, and wakes
    /// subscribers. Run it with [`finish`] and hold the locks of the event IDs meanwhile.
    pub(super) async fn append_new(
        &self,
        target: &Target,
        partition: u32,
        records: Vec<LogRecord>,
        receipts: &mut [(String, IdempotencyRecord)],
    ) -> BrokerResult<AppendReceipt> {
        let (id, stream_id) = (&target.id, &target.stream_id);
        let appended = self
            .append_records(id, partition, target.policy, records)
            .await?;
        for (sequence, (_, receipt)) in (appended.first_sequence..).zip(&mut *receipts) {
            receipt.sequence = sequence;
        }
        // The log can rebuild receipts, so only the events may need a sync.
        if !self
            .meta
            .hold_receipts(id, stream_id, receipts, target.epoch)
        {
            let written = join_all(receipts.iter().map(|(message_id, receipt)| {
                self.commits
                    .publish_for(id, message_id, receipt, Some(stream_id))
            }))
            .await;
            if let Some(Err(err)) = written.into_iter().find(Result::is_err) {
                return Err(err.into());
            }
        }
        self.notify_stream(id).await;
        Ok(appended)
    }
}
