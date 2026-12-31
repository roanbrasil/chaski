//! Bound synchronous segment work and coalesce interleaved requests without a timer.
use chaski_log::{
    AppendReceipt, EmbeddedLogStore, FsyncPolicy, LogError, LogRecord, LogResult, LogStore,
    StreamId, meta::batch::Feedback, timing::Histogram,
};
use std::{
    collections::VecDeque,
    fmt::Write as _,
    hash::{BuildHasher, RandomState},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};

/// What can be observed of one lane.
struct Lane {
    /// Requests that wait, including those that wait for a place in the queue.
    waiting: AtomicU64,
    waits: Histogram,
    last_wait_us: AtomicU64,
    /// Start of the append that is running, in microseconds after `epoch`. 0 if there is none.
    appending_since: AtomicU64,
    epoch: Instant,
    feedback: Arc<Feedback>,
}

fn micros(time: Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

impl Lane {
    fn new(feedback: Arc<Feedback>) -> Self {
        Self {
            waiting: AtomicU64::new(0),
            waits: Histogram::new(),
            last_wait_us: AtomicU64::new(0),
            appending_since: AtomicU64::new(0),
            epoch: Instant::now(),
            feedback,
        }
    }

    fn enter(self: &Arc<Self>) -> Waiting {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        Waiting {
            lane: Arc::clone(self),
            since: Instant::now(),
        }
    }

    fn append_started(&self) {
        let now = micros(self.epoch.elapsed()).max(1);
        self.appending_since.store(now, Ordering::Relaxed);
    }

    fn append_ended(&self) {
        self.appending_since.store(0, Ordering::Relaxed);
    }

    /// The latest wait, or the age of the running append if a slow disk makes that longer.
    /// 0 when nothing is going on.
    fn delay_us(&self) -> u64 {
        let since = self.appending_since.load(Ordering::Relaxed);
        if since == 0 && self.waiting.load(Ordering::Relaxed) == 0 {
            return 0;
        }
        let running = match since {
            0 => 0,
            since => micros(self.epoch.elapsed()).saturating_sub(since),
        };
        self.last_wait_us.load(Ordering::Relaxed).max(running)
    }
}

/// The wait of one request. It ends when this is dropped: when the append starts, or when the
/// caller gives up before the request is in the queue.
struct Waiting {
    lane: Arc<Lane>,
    since: Instant,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let us = micros(self.since.elapsed());
        self.lane.waiting.fetch_sub(1, Ordering::Relaxed);
        self.lane.last_wait_us.store(us, Ordering::Relaxed);
        self.lane.waits.observe(us);
        self.lane.feedback.waited_for_lane(us);
    }
}

struct Request {
    waiting: Waiting,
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
    lanes: Vec<(mpsc::Sender<Request>, Arc<Lane>)>,
    hash: RandomState,
    linger_us: Arc<AtomicU64>,
}

impl Writers {
    pub(crate) fn start(
        store: &Arc<EmbeddedLogStore>,
        count: usize,
        feedback: &Arc<Feedback>,
    ) -> LogResult<Self> {
        let mut lanes = Vec::new();
        let runtime = tokio::runtime::Handle::current();
        let linger_us = Arc::new(AtomicU64::new(0));
        for _ in 0..count {
            let (tx, mut rx) = mpsc::channel::<Request>(256);
            let lane = Arc::new(Lane::new(Arc::clone(feedback)));
            let state = Arc::clone(&lane);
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
                            waiting,
                            stream,
                            partition,
                            records,
                            response,
                        } = first;
                        let mut replies = vec![(records.len() as u64, response)];
                        let mut batch = records;
                        let mut waits = vec![waiting];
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
                            waits.push(next.waiting);
                        }
                        state.append_started();
                        drop(waits);
                        let result = handle.block_on(log.append(
                            &stream,
                            partition,
                            FsyncPolicy::Always,
                            batch,
                        ));
                        state.append_ended();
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
            lanes.push((tx, lane));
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

    /// How long a publication has to wait now, in the slowest lane.
    pub(crate) fn delay(&self) -> Duration {
        let slowest = self.lanes.iter().map(|(_, lane)| lane.delay_us()).max();
        Duration::from_micros(slowest.unwrap_or_default())
    }

    /// Append Prometheus samples for every lane.
    pub(crate) fn render(&self, out: &mut String) {
        let name = "chaski_writer_lane_wait_microseconds";
        let _ = writeln!(out, "# TYPE {name} histogram");
        for (index, (_, lane)) in self.lanes.iter().enumerate() {
            lane.waits.render(name, &format!("lane=\"{index}\""), out);
        }
        let _ = writeln!(out, "# TYPE chaski_writer_lane_waiting gauge");
        for (index, (_, lane)) in self.lanes.iter().enumerate() {
            let waiting = lane.waiting.load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "chaski_writer_lane_waiting{{lane=\"{index}\"}} {waiting}"
            );
        }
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
        let (queue, lane) = &self.lanes[index];
        queue
            .send(Request {
                waiting: lane.enter(),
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
            waiting: Arc::new(Lane::new(Arc::default())).enter(),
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

    #[test]
    fn a_lane_reports_waits_and_a_stalled_append() {
        let feedback = Arc::new(Feedback::default());
        feedback.set_target(1);
        let lane = Arc::new(Lane::new(Arc::clone(&feedback)));
        assert_eq!(lane.delay_us(), 0);
        let (first, second) = (lane.enter(), lane.enter());
        assert_eq!(lane.waiting.load(Ordering::Relaxed), 2);
        std::thread::sleep(Duration::from_millis(5));
        lane.append_started();
        drop((first, second));
        assert_eq!(lane.waiting.load(Ordering::Relaxed), 0);
        assert_eq!(feedback.take_misses(), 2);
        assert!(lane.delay_us() >= 5_000, "the latest wait");
        std::thread::sleep(Duration::from_millis(20));
        assert!(lane.delay_us() >= 20_000, "the append that hangs");
        lane.append_ended();
        assert_eq!(lane.delay_us(), 0, "an idle lane has no delay");
    }
}
