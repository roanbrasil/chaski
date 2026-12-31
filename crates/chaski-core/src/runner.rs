//! Work on every event of a stream, whoever published it.
//!
//! The position of the work is the cursor of a consumer group, so it survives a restart, follows
//! the leader of a cluster and shows its lag like any other group. It is saved after the results
//! are stored: after a crash some events are worked on again, and none is left out.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};
use std::time::Duration;

use chaski_log::{LogError, LogStore, StoredRecord, StreamConfig, StreamId, StreamMetadata};
use chaski_proto::v1::CloudEventEnvelope;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{Notify, OwnedMutexGuard};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;

use crate::broker::{Broker, MAX_READ_BYTES};
use crate::envelope::{now_ns, stored_record_to_envelope};
use crate::error::{BrokerError, BrokerResult};

/// Events of a partition between two saved positions.
const BATCH: usize = 4096;
/// Events that a worker gets at once.
const CHUNK: usize = 256;
/// A worker that is behind goes on for this long before its position is saved. Each save syncs the
/// log, which slows down publishing.
const BETWEEN_SAVES: Duration = Duration::from_millis(200);
/// Least share of a partition in the bytes of a pass.
const MIN_READ_BYTES: usize = 64 * 1024;
/// How often the running workers are compared with the ones that should run.
const CHECK: Duration = Duration::from_millis(500);
/// Longest wait without news, for example while this node is not the leader.
const IDLE: Duration = Duration::from_secs(1);
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// Why an event was not worked on.
#[derive(Debug)]
pub enum Failure {
    /// It can work later. The events behind it in the partition wait.
    Later(BrokerError),
    /// It never works. The event goes to the dead letters.
    Never(BrokerError),
}

impl From<BrokerError> for Failure {
    fn from(err: BrokerError) -> Self {
        match err {
            BrokerError::SchemaValidation(_)
            | BrokerError::InvalidArgument(_)
            | BrokerError::IdempotencyConflict { .. }
            | BrokerError::ChainTooLong { .. }
            // A batch with such an event has no other: `MAX_READ_BYTES` is far below the limit.
            | BrokerError::Log(LogError::RecordTooLarge { .. }) => Self::Never(err),
            _ => Self::Later(err),
        }
    }
}

/// The events that a worker reads, and the consumer group that keeps its position.
#[derive(Debug)]
pub struct Source {
    /// The stream.
    pub stream: StreamId,
    /// The consumer group.
    pub group: String,
}

/// What one pass over the partitions did.
#[derive(Debug, Default)]
pub struct Pass {
    /// Events in the dead letters.
    pub rejected: u64,
    /// Events that retention removed before they were read, or that cannot be read.
    pub missed: u64,
    /// Why a partition waits to try an event again.
    pub failed: Option<String>,
    more: bool,
}

/// Something that works on the events of a stream. There is a new one for each pass.
#[async_trait::async_trait]
pub trait Worker: Send + Sync {
    /// The broker that has the stream.
    fn broker(&self) -> &Arc<Broker>;

    /// Where the events come from, or `None` once the worker was removed. Called once, before
    /// anything else but `turn`. What is worked on must not change after it.
    async fn source(&self) -> BrokerResult<Option<Source>>;

    /// A pass begins once this many events wait.
    fn batch(&self) -> usize {
        1
    }

    /// Held during a pass, for workers whose passes can be started by hand as well.
    async fn turn(&self) -> Option<OwnedMutexGuard<()>> {
        None
    }

    /// Events that it gets at once. Slow workers take few: a pass can end only between two calls.
    fn chunk(&self) -> usize {
        CHUNK
    }

    /// Works on events of a partition in order, each with its sequence. After a crash it is called
    /// again with the same events.
    ///
    /// # Errors
    /// Returns the index of the first event that failed, and why. All before it are done.
    async fn work(
        &self,
        partition: u32,
        events: Vec<(u64, CloudEventEnvelope)>,
    ) -> Result<(), (usize, Failure)>;

    /// Whether the worker holds results in memory until `store`. A pass then reads one batch.
    fn holds(&self) -> bool {
        false
    }

    /// Stores what the worker still holds of this pass. The position is saved only after that.
    async fn store(&self) -> BrokerResult<()> {
        Ok(())
    }

    /// Called after each pass. After an error the position is the one from before the pass.
    fn finished(&self, pass: Result<&Pass, &BrokerError>);
}

/// A partition that waits after a failure.
struct Pause {
    until: Instant,
    length: Duration,
    why: String,
}

type Paused = HashMap<u32, Pause>;

/// Keeps one worker running for each ID that `ids` returns, until `owner` is dropped. `changed`
/// makes it look for new IDs at once.
pub fn supervise<E, W>(
    owner: &Arc<E>,
    changed: Arc<Notify>,
    ids: impl Fn(&E) -> Vec<String> + Send + 'static,
    worker: impl Fn(Arc<E>, String) -> W + Clone + Send + Sync + 'static,
) where
    E: Send + Sync + 'static,
    W: Worker + 'static,
{
    let owner: Weak<E> = Arc::downgrade(owner);
    tokio::spawn(async move {
        let mut running: HashMap<String, JoinHandle<()>> = HashMap::new();
        while let Some(engine) = owner.upgrade() {
            running.retain(|_, task| !task.is_finished());
            for id in ids(&engine) {
                running.entry(id.clone()).or_insert_with(|| {
                    let (owner, worker) = (owner.clone(), worker.clone());
                    tokio::spawn(run(move || Some(worker(owner.upgrade()?, id.clone()))))
                });
            }
            // Hold nothing of the broker while waiting, so that it can close.
            drop(engine);
            let _ = tokio::time::timeout(CHECK, changed.notified()).await;
        }
    });
}

/// Makes one pass now, also if fewer events wait than the worker asks for.
///
/// # Errors
/// Returns why nothing was done. The position is then the one from before the pass.
pub async fn pass_now<W: Worker>(worker: &W) -> BrokerResult<Pass> {
    worker.broker().ready_leader().await?;
    let _turn = worker.turn().await;
    let Some(source) = worker.source().await? else {
        return Err(BrokerError::InvalidArgument("it was removed".to_owned()));
    };
    let pass = pass(worker, &source, &mut Paused::new(), 1).await;
    worker.finished(pass.as_ref());
    pass
}

/// Runs the worker that `get` returns, until there is none.
///
/// Nothing of the broker is held between two passes, so that it can close.
async fn run<W: Worker>(get: impl Fn() -> Option<W> + Send) {
    let mut paused = Paused::new();
    let mut retry = IDLE;
    while let Some(worker) = get() {
        let mut news = None;
        let turn = worker.turn().await;
        let pass = match worker.source().await {
            Ok(None) => return,
            Ok(Some(source)) => {
                // Subscribe before reading, so that an event stored meanwhile ends the wait.
                let notifier = worker.broker().get_notifier(&source.stream).await;
                news = Some(notifier.subscribe());
                pass(&worker, &source, &mut paused, worker.batch()).await
            }
            Err(err) => Err(err),
        };
        worker.finished(pass.as_ref());
        drop(turn);
        drop(worker);
        let (Ok(pass), Some(mut news)) = (pass, news) else {
            // New events do not make it try again earlier.
            tokio::time::sleep(retry).await;
            retry = (retry * 2).min(LONGEST_PAUSE);
            continue;
        };
        retry = IDLE;
        if pass.more {
            tokio::task::yield_now().await;
            continue;
        }
        let now = Instant::now();
        let wait = paused
            .values()
            .map(|p| p.until.saturating_duration_since(now))
            .fold(IDLE, Duration::min);
        if let Ok(Err(RecvError::Closed)) = tokio::time::timeout(wait, news.recv()).await {
            // The stream was deleted. One with the same name can follow.
            tokio::time::sleep(IDLE).await;
        }
    }
}

async fn pass<W: Worker>(
    worker: &W,
    source: &Source,
    paused: &mut Paused,
    batch: usize,
) -> BrokerResult<Pass> {
    let broker = worker.broker();
    let mut pass = Pass::default();
    if !broker.accepts_writes() {
        return Ok(pass);
    }
    let Some(meta) = broker.meta.get_stream(&source.stream)? else {
        return Ok(pass);
    };
    if batch > 1 && broker.waiting(source).await? < batch as u64 {
        return Ok(pass);
    }
    let until = (!worker.holds()).then(|| Instant::now() + BETWEEN_SAVES);
    let mut moved: BTreeMap<u32, (Option<u64>, u64)> = BTreeMap::new();
    loop {
        pass.more = false;
        for partition in 0..meta.config.partitions {
            if paused
                .get(&partition)
                .is_some_and(|p| p.until > Instant::now())
            {
                continue;
            }
            let (saved, before) = if let Some(moved) = moved.get(&partition) {
                *moved
            } else {
                // Without a position the stream or the partition is newer than the worker.
                let saved = broker
                    .meta
                    .get_cursor(&source.stream, &source.group, partition)?;
                (saved, saved.unwrap_or(0))
            };
            let from = before + 1;
            let read = read_partition(worker, source, &meta, partition, from, until, &mut pass);
            // The other partitions go on, for example when one has a damaged file.
            let (done, err) = read.await.unwrap_or_else(|err| (before, Some(err)));
            if let Some(err) = err {
                pause(paused, source, partition, &err);
            } else {
                paused.remove(&partition);
            }
            if done >= from {
                moved.insert(partition, (saved, done));
            }
        }
        if !pass.more || until.is_none_or(|until| Instant::now() >= until) {
            break;
        }
    }
    pass.failed = paused.values().next().map(|p| p.why.clone());
    if moved.is_empty() {
        return Ok(pass);
    }
    worker.store().await?;
    if broker.raft().is_none() {
        // The position is synced when it is saved. The results have to be on disk before it.
        broker.log.sync_all_dirty().await?;
    }
    let now = broker.meta.get_stream(&source.stream)?;
    if now.is_none_or(|now| now.stream_id != meta.stream_id) {
        // Another stream has the name now. The positions are not about its events.
        return Ok(pass);
    }
    for (partition, (saved, done)) in moved {
        // Nothing changes if somebody moved the position meanwhile. The next pass reads from there.
        broker
            .group_advance(&source.stream, &source.group, partition, saved, done)
            .await?;
    }
    Ok(pass)
}

/// Lets a partition wait after a failure, longer each time.
fn pause(paused: &mut Paused, source: &Source, partition: u32, err: &BrokerError) {
    let length = paused
        .get(&partition)
        .map_or(FIRST_PAUSE, |p| (p.length * 2).min(LONGEST_PAUSE));
    if length == FIRST_PAUSE {
        warn!(stream = %source.stream, partition, group = %source.group, error = %err,
            "an event could not be worked on; trying again");
    }
    let pause = Pause {
        until: Instant::now() + length,
        length,
        why: err.to_string(),
    };
    paused.insert(partition, pause);
}

/// Works on the next events of a partition, until about `until`. Returns the last sequence that is
/// done, and what
/// stopped it before the end of the batch.
async fn read_partition<W: Worker>(
    worker: &W,
    source: &Source,
    meta: &StreamMetadata,
    partition: u32,
    from: u64,
    until: Option<Instant>,
    pass: &mut Pass,
) -> BrokerResult<(u64, Option<BrokerError>)> {
    let broker = worker.broker();
    let id = &source.stream;
    // The end comes first: what is missing below it was removed, not still being written.
    let end = broker
        .log
        .partition_stats(id, partition)
        .await?
        .next_sequence
        - 1;
    if from > end {
        return Ok((from - 1, None));
    }
    let records = broker
        .log
        .read(
            id,
            partition,
            from,
            BATCH.max(worker.batch()),
            // A worker can hold the events of all partitions until the end of the pass.
            (MAX_READ_BYTES / meta.config.partitions.max(1) as usize).max(MIN_READ_BYTES),
        )
        .await?;
    let (done, err) = work_through(worker, source, partition, &records, until, pass).await;
    let done = match (done, records.last()) {
        (Some(done), _) => done,
        (None, Some(_)) => from - 1,
        // Nothing is left up to the end.
        (None, None) => end,
    };
    if !meta.config.compaction_enabled {
        // Retention can also remove a file in the middle of a read.
        let read = records.iter().take_while(|r| r.sequence <= done).count() as u64;
        let missed = (done + 1 - from).saturating_sub(read);
        if missed > 0 {
            warn!(stream = %id, partition, group = %source.group, missed,
                "retention removed events before they were read");
            pass.missed += missed;
        }
    }
    pass.more |= err.is_none() && done < end;
    Ok((done, err))
}

/// Works on `records`, until one fails or it is `until`. Returns the last sequence that is done, if
/// any, and what stopped it.
async fn work_through<W: Worker>(
    worker: &W,
    source: &Source,
    partition: u32,
    records: &[StoredRecord],
    until: Option<Instant>,
    pass: &mut Pass,
) -> (Option<u64>, Option<BrokerError>) {
    let (broker, id) = (worker.broker(), &source.stream);
    let mut done = None;
    let mut rest = records;
    while !rest.is_empty() {
        if done.is_some() && until.is_some_and(|until| Instant::now() >= until) {
            break;
        }
        let chunk = &rest[..rest.len().min(worker.chunk().max(1))];
        let (mut events, mut places, mut unreadable) = (Vec::new(), Vec::new(), Vec::new());
        for (place, record) in chunk.iter().enumerate() {
            if record.is_expired(now_ns()) {
                continue;
            }
            match stored_record_to_envelope(record) {
                Ok(event) => {
                    events.push((record.sequence, event));
                    places.push(place);
                }
                Err(err) => unreadable.push((place, err)),
            }
        }
        let failed = match places.last() {
            None => None,
            Some(last) => match worker.work(partition, events).await {
                Ok(()) => None,
                Err((at, failure)) => Some((places.get(at).copied().unwrap_or(*last), failure)),
            },
        };
        let end = failed.as_ref().map_or(chunk.len(), |(place, _)| *place);
        for (place, err) in unreadable.into_iter().take_while(|(place, _)| *place < end) {
            warn!(stream = %id, partition, sequence = chunk[place].sequence, error = %err,
                "skipping an unreadable event");
            pass.missed += 1;
        }
        if let Some(last) = chunk[..end].last() {
            done = Some(last.sequence);
        }
        rest = &rest[end..];
        match failed {
            None => {}
            Some((_, Failure::Later(err))) => return (done, Some(err)),
            Some((place, Failure::Never(err))) => {
                let record = &chunk[place];
                let reason = err.to_string();
                let kept = broker.send_to_dlq(id, &source.group, record, &reason).await;
                match kept {
                    Ok(()) => pass.rejected += 1,
                    Err(err @ BrokerError::Log(LogError::RecordTooLarge { .. })) => {
                        // Waiting would not help. The event stays in the source stream.
                        warn!(stream = %id, partition, sequence = record.sequence, reason,
                            error = %err, "an event is too large for the dead letters");
                        pass.missed += 1;
                    }
                    Err(err) => return (done, Some(err)),
                }
                done = Some(record.sequence);
                rest = &rest[1..];
            }
        }
    }
    (done, None)
}

impl Broker {
    /// Creates a stream without a schema, if there is none with this name.
    ///
    /// # Errors
    /// Same failures as [`Broker::create_stream_replicated`].
    pub async fn ensure_stream(&self, namespace: &str, name: &str) -> BrokerResult<()> {
        match self.stream_metadata(namespace, name) {
            Err(BrokerError::StreamNotFound { .. }) => {}
            other => return other.map(|_| ()),
        }
        let mut cfg = StreamConfig::new(namespace, name);
        cfg.schemaless = true;
        match self.create_stream_replicated(cfg).await {
            // Somebody else was faster.
            Ok(_) | Err(BrokerError::StreamAlreadyExists { .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// How many events of `source` were stored after the position of its group.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on storage failure.
    pub async fn waiting(&self, source: &Source) -> BrokerResult<u64> {
        let Some(meta) = self.meta.get_stream(&source.stream)? else {
            return Ok(0);
        };
        let mut waiting = 0;
        for partition in 0..meta.config.partitions {
            let end = self.log.partition_stats(&source.stream, partition).await?;
            let saved = self
                .meta
                .get_cursor(&source.stream, &source.group, partition)?;
            waiting += (end.next_sequence - 1).saturating_sub(saved.unwrap_or(0));
        }
        Ok(waiting)
    }

    /// Lets the group of `source` begin with the events that are stored from now on.
    ///
    /// # Errors
    /// Returns [`BrokerError::Log`] on storage failure or if this node is not the leader.
    pub async fn start_at_end(&self, source: &Source) -> BrokerResult<()> {
        let Source { stream: id, group } = source;
        let Some(meta) = self.meta.get_stream(id)? else {
            return Ok(());
        };
        let mut ends = Vec::new();
        for partition in 0..meta.config.partitions {
            let stats = self.log.partition_stats(id, partition).await?;
            ends.push((partition, stats.next_sequence - 1));
        }
        if self.raft().is_none() {
            // If a power cut took events before the position, new ones would get their numbers.
            self.log.sync_all_dirty().await?;
        }
        for (partition, end) in ends {
            self.group_set_cursor(id, group, partition, end).await?;
        }
        Ok(())
    }
}
