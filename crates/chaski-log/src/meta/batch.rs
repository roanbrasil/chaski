//! Group independent metadata writes already waiting for the same durable commit.
use redb::{ReadableTable, WriteTransaction};
use std::{
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Publications that waited longer for a writer than the queue-delay budget.
#[derive(Default, Debug)]
pub struct Feedback {
    target_us: AtomicU64,
    misses: AtomicU64,
    lane_misses: AtomicU64,
    linger_us: AtomicU64,
}
impl Feedback {
    /// Configure a queue-delay budget at startup.
    pub fn set_target(&self, us: u64) {
        self.target_us.store(us, Relaxed);
    }
    /// Limit optional batch collection time in microseconds.
    pub fn set_linger(&self, us: u64) {
        self.linger_us.store(us.min(1000), Relaxed);
    }
    /// Return and clear the current window.
    ///
    /// A publication can wait for a segment lane and then for the metadata writer. The larger
    /// count is returned, so one slow publication is not taken for two.
    #[must_use]
    pub fn take_misses(&self) -> u64 {
        let lanes = self.lane_misses.swap(0, Relaxed);
        self.misses.swap(0, Relaxed).max(lanes)
    }
    /// Report how long a publication waited for a segment lane.
    pub fn waited_for_lane(&self, us: u64) {
        let target = self.target_us.load(Relaxed);
        if target > 0 && us > target {
            self.lane_misses.fetch_add(1, Relaxed);
        }
    }
    fn observe(&self, delay: Duration, publish: bool) {
        let us = u64::try_from(delay.as_micros()).unwrap_or(u64::MAX);
        crate::timing::QUEUE.observe(us);
        let target = self.target_us.load(Relaxed);
        if publish && target > 0 && us > target {
            self.misses.fetch_add(1, Relaxed);
        }
    }
}

fn linger(max: u64, last: Duration, grouped: bool, age: Duration) -> Duration {
    if !grouped {
        return Duration::ZERO;
    }
    Duration::from_micros(max)
        .min(last / 16)
        .saturating_sub(age)
}

use tokio::sync::{mpsc, oneshot};

use super::held::Held;
use super::settle::{self, Unsettled};
use super::{
    CURSORS_TABLE, IDEMPOTENCY_TABLE, IN_FLIGHT_TABLE, MetaStore, cursor_key, in_flight_key,
    meta_error, settle::UNSETTLED,
};
use crate::{IdempotencyRecord, InFlightRecord, LogError, LogResult, StreamId};

enum Change {
    /// Receipt key and value. The note is set if the event may not be synced yet.
    Publish(String, String, Option<Unsettled>),
    /// Receipts of synced events.
    Store(Vec<Held>),
    /// The events behind these receipts are synced.
    Settle(Vec<Unsettled>),
    Dispatch {
        cursor: String,
        expected: u64,
        next: u64,
        key: String,
        lease: String,
    },
    Ack(String),
    AuditedAck(String, StreamId, String, i64),
}

type Pending = (Change, oneshot::Sender<LogResult<bool>>, Instant);

fn store_held(
    tx: &WriteTransaction,
    items: &[Held],
    generations: &mut settle::Generations,
    ahead: &mut settle::Ahead,
) -> LogResult<()> {
    let mut receipts = tx.open_table(IDEMPOTENCY_TABLE).map_err(meta_error)?;
    let mut stored = Vec::with_capacity(items.len());
    for item in items {
        // A deleted stream took its receipts along.
        let note = item.note();
        if generations.matches(tx, &note)? {
            let value = serde_json::to_string(&item.receipt())?;
            receipts
                .insert(item.key(), value.as_str())
                .map_err(meta_error)?;
            stored.push(note);
        }
    }
    settle::advance(tx, &stored, ahead)
}

fn commit(
    store: &MetaStore,
    requests: &[Pending],
    ahead: &mut settle::Ahead,
) -> LogResult<Vec<bool>> {
    let mut tx = store.db.begin_write().map_err(meta_error)?;
    // Receipts of unsynced events need no sync of their own: both are recovered from the log.
    if requests
        .iter()
        .all(|(op, _, _)| matches!(op, Change::Publish(_, _, Some(_)) | Change::Store(_)))
    {
        tx.set_durability(redb::Durability::None)
            .map_err(meta_error)?;
    }
    let mut results = Vec::with_capacity(requests.len());
    {
        // Open each affected table once. Preserve FIFO, including duplicate ACKs
        // and dispatch cursor comparisons within one transaction.
        let mut receipts = None;
        let mut cursors = None;
        let mut leases = None;
        let mut notes = None;
        let mut generations = settle::Generations::default();
        for (op, _, _) in requests {
            macro_rules! table {
                ($slot:ident, $definition:ident) => {
                    match &mut $slot {
                        Some(table) => table,
                        None => $slot.insert(tx.open_table($definition).map_err(meta_error)?),
                    }
                };
            }
            let applied = match op {
                Change::Settle(items) => {
                    // `settle` opens the same table.
                    notes = None;
                    settle::settle(&tx, items, ahead)?;
                    true
                }
                Change::Store(items) => {
                    // `store_held` opens the same tables.
                    receipts = None;
                    store_held(&tx, items, &mut generations, ahead)?;
                    true
                }
                Change::Publish(key, value, note) => {
                    if let Some(note) = note {
                        if !generations.matches(&tx, note)? {
                            results.push(false);
                            continue;
                        }
                        table!(notes, UNSETTLED)
                            .insert(note.row().as_str(), key.as_str())
                            .map_err(meta_error)?;
                    }
                    table!(receipts, IDEMPOTENCY_TABLE)
                        .insert(key.as_str(), value.as_str())
                        .map_err(meta_error)?;
                    true
                }
                Change::Dispatch {
                    cursor,
                    expected,
                    next,
                    key,
                    lease,
                } => {
                    let table = table!(cursors, CURSORS_TABLE);
                    let current = table
                        .get(cursor.as_str())
                        .map_err(meta_error)?
                        .map(|v| v.value());
                    if current == Some(*expected) {
                        table.insert(cursor.as_str(), *next).map_err(meta_error)?;
                        table!(leases, IN_FLIGHT_TABLE)
                            .insert(key.as_str(), lease.as_str())
                            .map_err(meta_error)?;
                        true
                    } else {
                        false
                    }
                }
                Change::AuditedAck(key, stream, group, timestamp) => {
                    if let Some(raw) = table!(leases, IN_FLIGHT_TABLE)
                        .remove(key.as_str())
                        .map_err(meta_error)?
                    {
                        super::audit::record(&tx, stream, group, *timestamp, raw.value())?;
                        true
                    } else {
                        false
                    }
                }
                Change::Ack(key) => table!(leases, IN_FLIGHT_TABLE)
                    .remove(key.as_str())
                    .map_err(meta_error)?
                    .is_some(),
            };
            results.push(applied);
        }
    }
    let _commit = crate::timing::COMMIT.start();
    tx.commit().map_err(meta_error)?;
    crate::timing::CHANGES.fetch_add(requests.len() as u64, std::sync::atomic::Ordering::Relaxed);
    Ok(results)
}

/// Bounded, single-writer metadata queue. Extra collection time is disabled by default.
#[derive(Debug)]
pub struct CommitQueue {
    store: std::sync::Weak<MetaStore>,
    sender: mpsc::Sender<Pending>,
    feedback: Arc<Feedback>,
    unsettled: Mutex<Vec<Unsettled>>,
}

impl CommitQueue {
    /// Feedback for this database only.
    #[must_use]
    pub fn feedback(&self) -> Arc<Feedback> {
        Arc::clone(&self.feedback)
    }

    /// Start the metadata writer outside the async runtime.
    ///
    /// # Errors
    /// Returns an I/O error if the writer cannot be started.
    pub fn start(store: &Arc<MetaStore>) -> LogResult<Self> {
        let lookup = Arc::downgrade(store);
        let store = lookup.clone();
        let (sender, mut receiver) = mpsc::channel::<Pending>(1024);
        let feedback = Arc::new(Feedback::default());
        let stats = Arc::clone(&feedback);
        std::thread::Builder::new()
            .name("chaski-commit".into())
            .spawn(move || {
                let mut batch = Vec::with_capacity(128);
                let mut last = Duration::ZERO;
                let mut grouped = false;
                let mut ahead = settle::Ahead::new();
                while let Some(first) = receiver.blocking_recv() {
                    let max = stats.linger_us.load(Relaxed);
                    if max > 0 && receiver.is_empty() && matches!(first.0, Change::Publish(..)) {
                        let wait = linger(max, last, grouped, first.2.elapsed());
                        if !wait.is_zero() {
                            std::thread::sleep(wait);
                        }
                    }
                    batch.push(first);
                    while batch.len() < 128 {
                        let Ok(next) = receiver.try_recv() else {
                            break;
                        };
                        batch.push(next);
                    }
                    let Some(db) = store.upgrade() else {
                        break;
                    };
                    let start = Instant::now();
                    for (op, _, at) in &batch {
                        stats.observe(start.duration_since(*at), matches!(op, Change::Publish(..)));
                    }
                    let result = commit(&db, &batch, &mut ahead);
                    if result.is_err() {
                        // A rolled-back transaction must not advance a later checkpoint.
                        ahead.clear();
                    }
                    last = start.elapsed();
                    grouped = batch.len() > 1 && result.is_ok();
                    drop(db);
                    for (i, (_, signal, _)) in batch.drain(..).enumerate() {
                        let _ = signal.send(result.as_ref().map(|v| v[i]).map_err(meta_error));
                    }
                }
            })?;
        Ok(Self {
            store: lookup,
            sender,
            feedback,
            unsettled: Mutex::default(),
        })
    }

    async fn submit(&self, change: Change) -> LogResult<bool> {
        let _elapsed = crate::timing::WRITER.start();
        let (tx, rx) = oneshot::channel();
        self.sender
            .send((change, tx, Instant::now()))
            .await
            .map_err(|_| LogError::Meta("commit writer stopped".into()))?;
        rx.await.map_err(meta_error)?
    }

    /// Store a deduplication receipt before confirming publication. With `synced`, the receipt
    /// is on disk when this returns. Without, it becomes durable at the next [`Self::settle`].
    ///
    /// # Errors
    /// Returns transaction or encoding errors.
    pub async fn publish(
        &self,
        stream: &StreamId,
        id: &str,
        receipt: &IdempotencyRecord,
        synced: bool,
    ) -> LogResult<()> {
        let generation = if synced {
            None
        } else {
            let db = self
                .store
                .upgrade()
                .ok_or_else(|| LogError::Meta("metadata store closed".into()))?;
            Some(
                db.get_stream(stream)?
                    .ok_or_else(|| LogError::Meta("missing stream".into()))?
                    .stream_id,
            )
        };
        self.publish_for(stream, id, receipt, generation.as_deref())
            .await
    }

    /// Bind deferred settlement to the stream identity observed before append.
    /// Pass None for an immediately durable receipt. The receipt of a deleted stream is dropped.
    ///
    /// # Errors
    /// Returns an error when the stream was replaced or the transaction failed.
    pub async fn publish_for(
        &self,
        stream: &StreamId,
        id: &str,
        receipt: &IdempotencyRecord,
        generation: Option<&str>,
    ) -> LogResult<()> {
        let note = generation.map(|stream_id| Unsettled {
            stream_id: stream_id.to_owned(),
            partition: settle::partition_key(stream, receipt.partition),
            sequence: receipt.sequence,
        });
        let applied = self
            .submit(Change::Publish(
                format!("{}/{id}", stream.key()),
                serde_json::to_string(receipt)?,
                note.clone(),
            ))
            .await?;
        if !applied {
            // A reader can consume the event and delete the stream before this commit, as the
            // owner of a reply stream does. The publication came first, so it succeeded. After a
            // replacement, the event may be in the new stream without a receipt.
            let store = self.store.upgrade();
            let store = store.ok_or_else(|| LogError::Meta("metadata store closed".into()))?;
            if store.get_stream(stream)?.is_none() {
                return Ok(());
            }
            return Err(LogError::Meta(
                "stream changed before receipt commit".into(),
            ));
        }
        if let Some(note) = note {
            self.unsettled().push(note);
        }
        Ok(())
    }

    /// Stores receipts of synced events, and forgets them in memory. The next [`Self::settle`]
    /// makes them durable.
    ///
    /// # Errors
    /// Returns transaction errors. The receipts then wait in memory for the next attempt.
    pub async fn store(&self, mut items: Vec<Held>) -> LogResult<()> {
        /// Acknowledgments and leases share this writer and must not wait long.
        const CHUNK: usize = 2048;
        /// Receipts that are neighbors in the table share pages, so in order they write less. The
        /// settled position waits for the whole window, which bounds what it has to remember.
        const WINDOW: usize = 1 << 16;
        let db = self
            .store
            .upgrade()
            .ok_or_else(|| LogError::Meta("metadata store closed".into()))?;
        for window in items.chunks_mut(WINDOW) {
            window.sort_unstable_by(|a, b| a.key().cmp(b.key()));
        }
        while !items.is_empty() {
            let rest = items.split_off(items.len().min(CHUNK));
            if let Err(err) = self.submit(Change::Store(items.clone())).await {
                items.extend(rest);
                db.keep_held(items);
                return Err(err);
            }
            db.held.stored(&items);
            items = rest;
        }
        Ok(())
    }

    fn unsettled(&self) -> std::sync::MutexGuard<'_, Vec<Unsettled>> {
        self.unsettled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Number of receipts written ahead and not yet settled.
    #[must_use]
    pub fn unsettled_len(&self) -> usize {
        self.unsettled().len()
    }

    /// Takes the receipts written ahead so far. Sync the log, then pass them to [`Self::settle`].
    #[must_use]
    pub fn take_unsettled(&self) -> Vec<Unsettled> {
        std::mem::take(&mut *self.unsettled())
    }

    /// Records that the events behind `items` are synced, and makes earlier receipts durable.
    ///
    /// # Errors
    /// Returns transaction errors.
    pub async fn settle(&self, items: Vec<Unsettled>) -> LogResult<()> {
        self.submit(Change::Settle(items)).await.map(|_| ())
    }

    /// Advance the cursor and store its lease together if the cursor still matches.
    ///
    /// # Errors
    /// Returns transaction or encoding errors.
    pub async fn dispatch(
        &self,
        stream: &StreamId,
        group: &str,
        expected: u64,
        item: &InFlightRecord,
    ) -> LogResult<bool> {
        self.submit(Change::Dispatch {
            cursor: cursor_key(stream, group, item.partition),
            expected,
            next: item.sequence,
            key: in_flight_key(stream, group, &item.delivery_id),
            lease: serde_json::to_string(item)?,
        })
        .await
    }

    /// Acknowledge a lease only after its removal has committed.
    ///
    /// # Errors
    /// Returns transaction errors.
    pub async fn ack(&self, stream: &StreamId, group: &str, id: &str) -> LogResult<bool> {
        self.submit(Change::Ack(in_flight_key(stream, group, id)))
            .await
    }
}

impl CommitQueue {
    /// Record a positive ACK in the same transaction as lease removal.
    ///
    /// # Errors
    /// Returns queue or transaction errors.
    pub async fn ack_with_receipt(
        &self,
        stream: &StreamId,
        group: &str,
        id: &str,
        timestamp: i64,
    ) -> LogResult<bool> {
        self.submit(Change::AuditedAck(
            in_flight_key(stream, group, id),
            stream.clone(),
            group.into(),
            timestamp,
        ))
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bound_wait_and_isolate_signal() {
        let us = Duration::from_micros;
        assert_eq!(linger(100, us(800), false, us(0)), us(0));
        assert_eq!(linger(100, us(800), true, us(20)), us(30));
        assert_eq!(linger(100, us(8000), true, us(101)), us(0));
        let stats = Feedback::default();
        stats.set_target(50);
        stats.observe(us(51), false);
        stats.observe(us(50), true);
        stats.observe(us(51), true);
        for us in [50, 51, 52] {
            stats.waited_for_lane(us);
        }
        assert_eq!(stats.take_misses(), 2);
        stats.observe(us(51), true);
        assert_eq!(stats.take_misses(), 1);
        assert_eq!(stats.take_misses(), 0);
    }
}
