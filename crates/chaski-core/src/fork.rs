//! Forks of a stream: an agent tries something on a private copy, and the result is promoted to
//! the source or thrown away.
use std::collections::{BTreeMap, BTreeSet};

use chaski_log::{ForkOrigin, IdempotencyRecord, LogRecord, LogStore, StreamId, StreamMetadata};

use crate::broker::{Broker, StreamSummary, publish_slot, sha256_hex};
use crate::envelope::{normalize_namespace, now_ns, stored_record_to_envelope};
use crate::error::{BrokerError, BrokerResult};
use crate::finish::finish;

/// A promotion is one append that holds the source partition, so its size is limited.
const MAX_PROMOTED_EVENTS: usize = 1000;
const MAX_PROMOTED_BYTES: usize = 16 * 1024 * 1024;

/// How to fork a stream.
#[derive(Debug, Clone, Default)]
pub struct ForkRequest {
    /// Name of the fork, in the namespace of its source.
    pub name: String,
    /// Last event to inherit. `None` inherits all. Only for streams with one partition.
    pub at_sequence: Option<u64>,
    /// Deletes the fork after this many seconds. `0` keeps it.
    pub ttl_seconds: u32,
}

/// Events a fork holds and its source does not.
#[derive(Debug, Clone)]
pub struct ForkChanges {
    /// The source stream.
    pub source: StreamId,
    /// Types of these events, for authorization.
    pub event_types: BTreeSet<String>,
    /// Last sequence in the fork. [`Broker::promote_fork`] takes it to promote just these events.
    pub last_sequence: u64,
    events: Vec<(String, LogRecord)>,
}

impl ForkChanges {
    /// Number of events.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.events.len()
    }

    /// Whether the fork added nothing.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

/// Result of a promotion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Promotion {
    /// Events added to the source now.
    pub promoted: usize,
    /// Events an earlier promotion had added.
    pub already_present: usize,
}

impl Broker {
    fn fork_origin(&self, id: &StreamId) -> BrokerResult<(StreamMetadata, ForkOrigin)> {
        let fork = self.stream_metadata(&id.namespace, &id.name)?;
        let Some(origin) = fork.fork.clone() else {
            return Err(BrokerError::InvalidArgument(format!("{id} is not a fork")));
        };
        Ok((fork, origin))
    }

    /// Creates a stream that starts with the events of `(namespace, source)` and then lives on its
    /// own. Closed segments are shared on disk, so the cost does not grow with the history.
    /// Consumer groups and scheduled events are not inherited.
    ///
    /// # Errors
    /// Rejects encrypted and internal streams, missing positions and existing names.
    pub async fn fork_stream(
        &self,
        namespace: &str,
        source: &str,
        request: ForkRequest,
    ) -> BrokerResult<StreamSummary> {
        let invalid = |reason: &str| Err(BrokerError::InvalidArgument(reason.to_owned()));
        if self.raft().is_some() {
            return invalid("quorum streams cannot be forked");
        }
        let source = self.stream_metadata(namespace, source)?;
        let source_id = source.config.id();
        // Sealed events are bound to the identity of their stream, so a fork could not open them.
        if source.config.encrypted {
            return invalid("encrypted streams cannot be forked");
        }
        if source_id.name.starts_with('_') || request.name.starts_with('_') {
            return invalid("internal streams cannot be forked");
        }
        let partitions = source.config.partitions;
        if let Some(at) = request.at_sequence {
            if partitions != 1 {
                return invalid("at_sequence needs a stream with one partition");
            }
            let end = self.log.partition_stats(&source_id, 0).await?.next_sequence;
            let first = self.log.read(&source_id, 0, 0, 1, 1).await?;
            if at >= end || first.first().is_none_or(|event| event.sequence > at) {
                return invalid("at_sequence is not in the stream");
            }
        }
        let mut config = source.config.clone();
        config.name = request.name;
        let config = self.checked_config(config)?;
        let target = config.id();
        if self.meta.get_stream(&target)?.is_some() {
            return Err(BrokerError::StreamAlreadyExists {
                namespace: target.namespace,
                name: target.name,
            });
        }
        let stream_id = uuid::Uuid::now_v7().to_string();
        let ends = self
            .log
            .prepare_fork(
                &source_id,
                &target,
                partitions,
                request.at_sequence,
                &stream_id,
            )
            .await?;
        let created_at_ns = now_ns();
        let lifetime_ns = i64::from(request.ttl_seconds) * 1_000_000_000;
        let meta = StreamMetadata {
            stream_id: stream_id.clone(),
            config,
            created_at_ns,
            fork: Some(ForkOrigin {
                root: source.schema_stream(),
                source: source_id,
                source_stream_id: source.stream_id,
                ends,
                expires_at_ns: if lifetime_ns == 0 {
                    0
                } else {
                    created_at_ns.saturating_add(lifetime_ns)
                },
            }),
        };
        let meta = self
            .log
            .install_fork(&target, &stream_id, || self.meta.insert_stream(meta))
            .await
            .map_err(|err| match err {
                chaski_log::LogError::StreamAlreadyExists { namespace, name } => {
                    BrokerError::StreamAlreadyExists { namespace, name }
                }
                other => BrokerError::Log(other),
            })?;
        self.build_stream_summary(meta).await
    }

    /// Finds the receipt of an event, also of one the stream inherited.
    pub(crate) async fn find_receipt(
        &self,
        stream: &StreamMetadata,
        message_id: &str,
    ) -> BrokerResult<Option<IdempotencyRecord>> {
        let own = self.meta.get_idempotency(&stream.config.id(), message_id)?;
        let mut origin = stream.fork.clone();
        if own.is_some() || origin.is_none() {
            return Ok(own);
        }
        let mut limits: BTreeMap<u32, u64> = BTreeMap::new();
        while let Some(fork) = origin {
            for (partition, end) in fork.ends {
                let limit = limits.entry(partition).or_insert(end);
                *limit = end.min(*limit);
            }
            let Some(source) = self
                .meta
                .get_stream(&fork.source)?
                .filter(|source| source.stream_id == fork.source_stream_id)
            else {
                break;
            };
            self.ensure_receipts(&fork.source).await?;
            if let Some(receipt) = self.meta.get_idempotency(&fork.source, message_id)? {
                // Later events of the source, and scheduled ones, are not part of the fork.
                let limit = limits.get(&receipt.partition).copied().unwrap_or(0);
                let inherited = receipt.sequence != 0 && receipt.sequence <= limit;
                return Ok(inherited.then_some(receipt));
            }
            origin = source.fork;
        }
        Ok(None)
    }

    /// Lists what a promotion would add to the source.
    ///
    /// # Errors
    /// Rejects streams that are not forks, several partitions and more than 1000 events or 16 MiB.
    pub async fn fork_changes(&self, namespace: &str, name: &str) -> BrokerResult<ForkChanges> {
        let id = StreamId::new(normalize_namespace(namespace), name);
        let (fork, origin) = self.fork_origin(&id)?;
        if fork.config.partitions != 1 {
            return Err(BrokerError::InvalidArgument(
                "only forks with one partition can be promoted".into(),
            ));
        }
        let start = origin.ends.get(&0).copied().unwrap_or(0) + 1;
        let end = self.log.partition_stats(&id, 0).await?.next_sequence - 1;
        let stored = self
            .log
            .read(&id, 0, start, MAX_PROMOTED_EVENTS, MAX_PROMOTED_BYTES)
            .await?;
        let mut changes = ForkChanges {
            source: origin.source,
            event_types: BTreeSet::new(),
            last_sequence: stored.last().map_or(start - 1, |event| event.sequence),
            events: Vec::with_capacity(stored.len()),
        };
        if !stored.is_empty() && changes.last_sequence < end {
            return Err(BrokerError::InvalidArgument(format!(
                "a promotion is limited to {MAX_PROMOTED_EVENTS} events and {MAX_PROMOTED_BYTES} bytes"
            )));
        }
        for record in stored {
            let event = stored_record_to_envelope(&record)?;
            changes.event_types.insert(event.event_type);
            changes.events.push((
                event.id,
                LogRecord {
                    key: record.key,
                    headers: record.headers,
                    payload: record.payload,
                    timestamp_ns: record.timestamp_ns,
                    ttl_ms: record.ttl_ms,
                    deliver_at_ns: record.deliver_at_ns,
                },
            ));
        }
        Ok(changes)
    }

    /// Appends the events of a fork to its source, if nothing else was added there since the fork.
    /// Repeating a promotion adds only what is missing, also after a crash in the middle.
    ///
    /// # Errors
    /// Returns [`BrokerError::ForkConflict`] if the source moved on. Nothing changes then.
    pub async fn promote_fork(
        &self,
        namespace: &str,
        name: &str,
        changes: ForkChanges,
    ) -> BrokerResult<Promotion> {
        let id = StreamId::new(normalize_namespace(namespace), name);
        let broker = self.shared()?;
        finish(async move { broker.promote(id, changes).await }).await
    }

    async fn promote(&self, id: StreamId, changes: ForkChanges) -> BrokerResult<Promotion> {
        let (_, origin) = self.fork_origin(&id)?;
        let source_id = origin.source.clone();
        let conflict = |reason: &str| BrokerError::ForkConflict {
            fork: id.to_string(),
            source_stream: source_id.to_string(),
            reason: reason.to_owned(),
        };
        let source = self
            .meta
            .get_stream(&source_id)?
            .filter(|source| source.stream_id == origin.source_stream_id)
            .ok_or_else(|| conflict("the source no longer exists"))?;
        if source.config.partitions != 1 {
            return Err(conflict("the source has more partitions now"));
        }

        self.ensure_receipts(&source_id).await?;
        // Batches of publications also take their slots in order, so this cannot deadlock.
        let slots: BTreeSet<_> = changes
            .events
            .iter()
            .map(|(id, _)| publish_slot(id))
            .collect();
        let mut guards = Vec::with_capacity(slots.len());
        for slot in slots {
            guards.push(self.lock_slot(slot).await);
        }

        let next = self.log.partition_stats(&source_id, 0).await?.next_sequence;
        let start = origin.ends.get(&0).copied().unwrap_or(0) + 1;
        let present = self
            .log
            .read(
                &source_id,
                0,
                start,
                changes.events.len() + 1,
                MAX_PROMOTED_BYTES * 2,
            )
            .await?;
        if present.len() > changes.events.len() {
            return Err(conflict("the source has newer events"));
        }
        let mut receipts = Vec::new();
        for (stored, (event_id, record)) in present.iter().zip(&changes.events) {
            if stored_record_to_envelope(stored)?.id != *event_id
                || stored.payload != record.payload
            {
                return Err(conflict("the source has newer events"));
            }
            if self.meta.get_idempotency(&source_id, event_id)?.is_none() {
                receipts.push((event_id.clone(), stored.sequence, record.clone()));
            }
        }
        let missing = &changes.events[present.len()..];
        for (event_id, record) in missing {
            if self.meta.get_idempotency(&source_id, event_id)?.is_some() {
                return Err(conflict("the source already used an event ID of the fork"));
            }
            if !source.config.schemaless {
                let mut event = stored_record_to_envelope(&to_stored(record))?;
                self.validate_contract(&source, &mut event).await?;
            }
        }
        if !missing.is_empty() {
            let batch: Vec<_> = missing.iter().map(|(_, record)| record.clone()).collect();
            let appended = self
                .log
                .append_if_next(&source_id, 0, next, source.config.fsync_policy, &batch)
                .await?
                .ok_or_else(|| conflict("the source has newer events"))?;
            for (sequence, (event_id, record)) in (appended.first_sequence..).zip(missing) {
                receipts.push((event_id.clone(), sequence, record.clone()));
            }
        }
        for (event_id, sequence, record) in receipts {
            let receipt = IdempotencyRecord {
                partition: 0,
                sequence,
                timestamp_ns: record.timestamp_ns,
                payload_sha256: sha256_hex(&record.payload),
            };
            self.commits
                .publish_for(&source_id, &event_id, &receipt, Some(&source.stream_id))
                .await?;
        }
        drop(guards);
        self.notify_stream(&source_id).await;
        Ok(Promotion {
            promoted: missing.len(),
            already_present: present.len(),
        })
    }

    /// Deletes forks past their lifetime.
    pub(crate) async fn delete_expired_forks(&self) -> BrokerResult<()> {
        let now = now_ns();
        for stream in self.meta.list_streams("")? {
            let expired = |s: &StreamMetadata| {
                let end = s.fork.as_ref().map_or(0, |fork| fork.expires_at_ns);
                end != 0 && end <= now
            };
            let id = stream.config.id();
            if expired(&stream)
                && let Some(current) = self.meta.get_stream(&id)?
                && current.stream_id == stream.stream_id
            {
                self.delete_stream(&id.namespace, &id.name).await?;
                tracing::info!(stream = %id, "expired fork deleted");
            }
        }
        Ok(())
    }
}

fn to_stored(record: &LogRecord) -> chaski_log::StoredRecord {
    chaski_log::StoredRecord {
        raft_term: 0,
        sequence: 0,
        key: record.key.clone(),
        headers: record.headers.clone(),
        payload: record.payload.clone(),
        timestamp_ns: record.timestamp_ns,
        ttl_ms: record.ttl_ms,
        deliver_at_ns: record.deliver_at_ns,
    }
}
