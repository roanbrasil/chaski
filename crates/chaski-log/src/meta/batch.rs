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
}

impl Change {
    fn apply(&self, tx: &redb::WriteTransaction) -> LogResult<bool> {
        match self {
            Self::Publish(key, value) => {
                tx.open_table(IDEMPOTENCY_TABLE)
                    .map_err(meta_error)?
                    .insert(key.as_str(), value.as_str())
                    .map_err(meta_error)?;
            }
            Self::Dispatch {
                cursor,
                expected,
                next,
                key,
                lease,
            } => {
                let mut table = tx.open_table(CURSORS_TABLE).map_err(meta_error)?;
                if table
                    .get(cursor.as_str())
                    .map_err(meta_error)?
                    .map(|v| v.value())
                    != Some(*expected)
                {
                    return Ok(false);
                }
                table.insert(cursor.as_str(), *next).map_err(meta_error)?;
                tx.open_table(IN_FLIGHT_TABLE)
                    .map_err(meta_error)?
                    .insert(key.as_str(), lease.as_str())
                    .map_err(meta_error)?;
            }
            Self::Ack(key) => {
                let mut table = tx.open_table(IN_FLIGHT_TABLE).map_err(meta_error)?;
                return Ok(table.remove(key.as_str()).map_err(meta_error)?.is_some());
            }
        }
        Ok(true)
    }
}

type Pending = (Change, oneshot::Sender<LogResult<bool>>);

fn commit(store: &MetaStore, requests: &[Pending]) -> LogResult<Vec<bool>> {
    let tx = store.db.begin_write().map_err(meta_error)?;
    let results = requests
        .iter()
        .map(|(op, _)| op.apply(&tx))
        .collect::<LogResult<Vec<_>>>()?;
    tx.commit().map_err(meta_error)?;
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
