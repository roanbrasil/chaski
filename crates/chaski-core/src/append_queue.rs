//! Bound synchronous segment work and coalesce interleaved requests without a timer.
use chaski_log::{
    AppendReceipt, EmbeddedLogStore, FsyncPolicy, LogError, LogRecord, LogResult, LogStore,
    StreamId,
};
use std::{
    collections::VecDeque,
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
    records: Vec<LogRecord>,
    response: oneshot::Sender<LogResult<AppendReceipt>>,
}
impl Request {
    fn size(&self) -> usize {
        self.records
            .iter()
            .map(|r| r.payload.len() + r.headers.len() + r.key.len())
            .sum()
    }
}

// Freeze a bounded window before grouping. Never admit newer records until
// all partitions in this window have had their turn. Keep the overflow
// request for the next window without skipping over it.
fn fill_window(
    rx: &mut mpsc::Receiver<Request>,
    pending: &mut VecDeque<Request>,
    mut bytes: usize,
) -> Option<Request> {
    while pending.len() < 127 {
        let Ok(next) = rx.try_recv() else { break };
        bytes = bytes.saturating_add(next.size());
        if bytes > 4 * 1024 * 1024 {
            return Some(next);
        }
        pending.push_back(next);
    }
    None
}

fn take_matching<'a>(
    pending: &'a mut VecDeque<Request>,
    stream: &'a StreamId,
    partition: u32,
) -> impl Iterator<Item = Request> + 'a {
    let mut remaining = pending.len();
    std::iter::from_fn(move || {
        while remaining > 0 {
            remaining -= 1;
            let next = pending.pop_front()?;
            if &next.stream == stream && next.partition == partition {
                return Some(next);
            }
            pending.push_back(next);
        }
        None
    })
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
                    let mut pending = VecDeque::new();
                    let mut overflow = None;
                    while let Some(first) = pending
                        .pop_front()
                        .or_else(|| overflow.take())
                        .or_else(|| rx.blocking_recv())
                    {
                        let Some(log) = weak.upgrade() else { break };
                        let bytes = first.size();
                        let Request {
                            stream,
                            partition,
                            records,
                            response,
                        } = first;
                        let mut replies = vec![(records.len() as u64, response)];
                        let mut batch = records;
                        let linger = lane_linger.load(Ordering::Relaxed);
                        if linger > 0 && pending.is_empty() && overflow.is_none() && rx.is_empty() {
                            std::thread::sleep(Duration::from_micros(linger));
                        }
                        if pending.is_empty() && overflow.is_none() {
                            overflow = fill_window(&mut rx, &mut pending, bytes);
                        }
                        for next in take_matching(&mut pending, &stream, partition) {
                            replies.push((next.records.len() as u64, next.response));
                            batch.extend(next.records);
                        }
                        let result = handle.block_on(log.append(
                            &stream,
                            partition,
                            FsyncPolicy::Always,
                            batch,
                        ));
                        let mut offset = 0;
                        for (count, reply) in replies {
                            let outcome = result
                                .as_ref()
                                .map(|receipt| {
                                    let first = receipt.first_sequence + offset;
                                    AppendReceipt {
                                        first_sequence: first,
                                        last_sequence: first + count - 1,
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
                            offset += count;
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
        records: Vec<LogRecord>,
    ) -> LogResult<AppendReceipt> {
        let (response, rx) = oneshot::channel();
        let stopped = || LogError::Io(std::io::Error::other("durable append lane stopped"));
        let index = usize::try_from(self.hash.hash_one((id, partition)) % self.lanes.len() as u64)
            .unwrap_or_default();
        let timestamp_ns = records.last().map_or(0, |r| r.timestamp_ns);
        self.lanes[index]
            .send(Request {
                stream: id.clone(),
                partition,
                records,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn request(stream: &str, partition: u32, timestamp_ns: i64) -> Request {
        Request {
            stream: StreamId::new("default", stream),
            partition,
            records: vec![LogRecord {
                key: bytes::Bytes::new(),
                headers: bytes::Bytes::new(),
                payload: vec![0].into(),
                timestamp_ns,
                ttl_ms: 0,
                deliver_at_ns: 0,
            }],
            response: oneshot::channel().0,
        }
    }

    #[test]
    fn interleaved_window_preserves_each_partition_and_waiter_order() {
        let mut queue = VecDeque::from([
            request("a", 1, 1),
            request("b", 0, 2),
            request("a", 0, 3),
            request("a", 1, 4),
            request("a", 0, 5),
        ]);
        let stream = StreamId::new("default", "a");
        assert_eq!(
            take_matching(&mut queue, &stream, 0)
                .map(|r| r.records[0].timestamp_ns)
                .collect::<Vec<_>>(),
            [3, 5]
        );
        assert_eq!(
            queue
                .iter()
                .map(|r| r.records[0].timestamp_ns)
                .collect::<Vec<_>>(),
            [1, 2, 4]
        );
    }

    #[test]
    fn bounded_windows_preserve_the_first_overflow_record() {
        let (tx, mut rx) = mpsc::channel(129);
        for n in 1..=129 {
            assert!(tx.try_send(request("a", 0, n)).is_ok());
        }
        let mut pending = VecDeque::new();
        let overflow = fill_window(&mut rx, &mut pending, 4 * 1024 * 1024);
        assert_eq!(overflow.map(|r| r.records[0].timestamp_ns), Some(1));
        assert!(pending.is_empty());
        assert!(fill_window(&mut rx, &mut pending, 1).is_none());
        assert_eq!(pending.len(), 127);
        assert_eq!(
            rx.try_recv().ok().map(|r| r.records[0].timestamp_ns),
            Some(129)
        );
    }
}
