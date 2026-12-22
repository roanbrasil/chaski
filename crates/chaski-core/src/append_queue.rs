//! Bound synchronous segment work and coalesce adjacent requests without a timer.
use chaski_log::{
    AppendReceipt, EmbeddedLogStore, FsyncPolicy, LogError, LogRecord, LogResult, LogStore,
    StreamId,
};
use std::{
    hash::{BuildHasher, RandomState},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

struct Request {
    stream: StreamId,
    partition: u32,
    record: LogRecord,
    response: oneshot::Sender<LogResult<AppendReceipt>>,
}
impl Request {
    fn size(&self) -> usize {
        self.record.payload.len() + self.record.headers.len() + self.record.key.len()
    }
}

pub(crate) struct Writers {
    lanes: Vec<mpsc::Sender<Request>>,
    hash: RandomState,
    linger_us: Arc<AtomicU64>,
}

impl Writers {
    pub(crate) fn start(store: &Arc<EmbeddedLogStore>, count: usize) -> LogResult<Self> {
        let mut lanes = Vec::new();
        let runtime = tokio::runtime::Handle::current();
        let linger_us = Arc::new(AtomicU64::new(0));
        for _ in 0..count {
            let (tx, mut rx) = mpsc::channel::<Request>(256);
            let weak = Arc::downgrade(store);
            let handle = runtime.clone();
            let lane_linger = Arc::clone(&linger_us);
            std::thread::Builder::new()
                .name("chaski-segment".into())
                .spawn(move || {
                    let mut pending = None;
                    while let Some(first) = pending.take().or_else(|| rx.blocking_recv()) {
                        let Some(log) = weak.upgrade() else { break };
                        let mut bytes = first.size();
                        let Request {
                            stream,
                            partition,
                            record,
                            response,
                        } = first;
                        let mut batch = vec![record];
                        let mut replies = vec![response];
                        let linger = lane_linger.load(Ordering::Relaxed);
                        if linger > 0 && rx.is_empty() {
                            std::thread::sleep(Duration::from_micros(linger));
                        }
                        while batch.len() < 128 {
                            let Ok(next) = rx.try_recv() else { break };
                            bytes = bytes.saturating_add(next.size());
                            if bytes > 4 * 1024 * 1024
                                || stream != next.stream
                                || partition != next.partition
                            {
                                pending = Some(next);
                                break;
                            }
                            batch.push(next.record);
                            replies.push(next.response);
                        }
                        let result = handle.block_on(log.append(
                            &stream,
                            partition,
                            FsyncPolicy::Always,
                            batch,
                        ));
                        for (offset, reply) in (0_u64..).zip(replies) {
                            let outcome = result
                                .as_ref()
                                .map(|receipt| {
                                    let sequence = receipt.first_sequence + offset;
                                    AppendReceipt {
                                        first_sequence: sequence,
                                        last_sequence: sequence,
                                        ..*receipt
                                    }
                                })
                                .map_err(|e| match e {
                                    LogError::Fenced => LogError::Fenced,
                                    _ => e.capacity().map_or_else(
                                        || LogError::Io(std::io::Error::other(e.to_string())),
                                        LogError::Capacity,
                                    ),
                                });
                            let _ = reply.send(outcome);
                        }
                        // The log owns partition fencing. Other partitions on the
                        // same lane must keep working after a failed batch.
                    }
                })?;
            lanes.push(tx);
        }
        Ok(Self {
            lanes,
            hash: RandomState::new(),
            linger_us,
        })
    }

    pub(crate) fn set_linger_us(&self, us: u64) {
        self.linger_us.store(us, Ordering::Relaxed);
    }

    pub(crate) async fn append(
        &self,
        id: &StreamId,
        partition: u32,
        record: LogRecord,
    ) -> LogResult<AppendReceipt> {
        let (response, rx) = oneshot::channel();
        let stopped = || LogError::Io(std::io::Error::other("durable append lane stopped"));
        let index = usize::try_from(self.hash.hash_one((id, partition)) % self.lanes.len() as u64)
            .unwrap_or_default();
        let timestamp_ns = record.timestamp_ns;
        self.lanes[index]
            .send(Request {
                stream: id.clone(),
                partition,
                record,
                response,
            })
            .await
            .map_err(|_| stopped())?;
        let receipt = rx.await.map_err(|_| stopped())??;
        Ok(AppendReceipt {
            timestamp_ns,
            ..receipt
        })
    }
}
