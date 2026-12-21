//! Group independent metadata writes already waiting for the same durable commit.
use redb::ReadableTable;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use super::{
    CURSORS_TABLE, IDEMPOTENCY_TABLE, IN_FLIGHT_TABLE, MetaStore, cursor_key, in_flight_key,
    meta_error,
};
use crate::{IdempotencyRecord, InFlightRecord, LogError, LogResult, StreamId};

enum Change {
    Publish(String, String),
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

type Pending = (Change, oneshot::Sender<LogResult<bool>>);

fn commit(store: &MetaStore, requests: &[Pending]) -> LogResult<Vec<bool>> {
    let tx = store.db.begin_write().map_err(meta_error)?;
    let mut results = Vec::with_capacity(requests.len());
    {
        // Open each affected table once. Preserve FIFO, including duplicate ACKs
        // and dispatch cursor comparisons within one transaction.
        let mut receipts = None;
        let mut cursors = None;
        let mut leases = None;
        for (op, _) in requests {
            macro_rules! table {
                ($slot:ident, $definition:ident) => {
                    match &mut $slot {
                        Some(table) => table,
                        None => $slot.insert(tx.open_table($definition).map_err(meta_error)?),
                    }
                };
            }
            let applied = match op {
                Change::Publish(key, value) => {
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

/// Bounded, single-writer metadata queue. Never sleeps to accumulate a batch.
#[derive(Debug)]
pub struct CommitQueue {
    sender: mpsc::Sender<Pending>,
}

impl CommitQueue {
    /// Start the metadata writer outside the async runtime.
    ///
    /// # Errors
    /// Returns an I/O error if the writer cannot be started.
    pub fn start(store: &Arc<MetaStore>) -> LogResult<Self> {
        let store = Arc::downgrade(store);
        let (sender, mut receiver) = mpsc::channel::<Pending>(1024);
        std::thread::Builder::new()
            .name("chaski-commit".into())
            .spawn(move || {
                let mut batch = Vec::with_capacity(128);
                while let Some(first) = receiver.blocking_recv() {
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
                    let result = commit(&db, &batch);
                    drop(db);
                    for (i, (_, signal)) in batch.drain(..).enumerate() {
                        let _ = signal.send(result.as_ref().map(|v| v[i]).map_err(meta_error));
                    }
                }
            })?;
        Ok(Self { sender })
    }

    async fn submit(&self, change: Change) -> LogResult<bool> {
        let _elapsed = crate::timing::WRITER.start();
        let (tx, rx) = oneshot::channel();
        self.sender
            .send((change, tx))
            .await
            .map_err(|_| LogError::Meta("commit writer stopped".into()))?;
        rx.await.map_err(meta_error)?
    }

    /// Persist a deduplication receipt before confirming publication.
    ///
    /// # Errors
    /// Returns transaction or encoding errors.
    pub async fn publish(
        &self,
        stream: &StreamId,
        id: &str,
        receipt: &IdempotencyRecord,
    ) -> LogResult<()> {
        self.submit(Change::Publish(
            format!("{}/{id}", stream.key()),
            serde_json::to_string(receipt)?,
        ))
        .await?;
        Ok(())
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
