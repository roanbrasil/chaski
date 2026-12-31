//! Event Coalescing, Debouncing & Windowed Micro-Batching Engine.
//!
//! Implements the **Funnel -> Partition -> Pre-LLM Noise Filter -> Structured Coalesced Batch**
//! pattern: high-frequency raw events are partitioned by key, irrelevant noise events are
//! filtered out deterministically, and valid events within a count/time/debounce window are
//! merged into a single structured JSON envelope `{ window_id, key, count, dropped_noise, items }`
//! before waking downstream AI agents.
//!
//! A window reads the log of its source stream, so it sees every event, whoever published it. What
//! it collected is saved in one record with how far it has read. After a crash no event is left out
//! and none counts twice. The saved record points to the events; their content stays in the source
//! stream. A batch has a fixed ID, so the broker stores it once when it is published again.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use chaski_log::{LogError, LogStore, StoredRecord, StreamId};
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, OwnedMutexGuard};
use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::{Broker, MAX_READ_BYTES};
use crate::durable::{Durable, Registry};
use crate::envelope::{normalize_namespace, now_ns, stored_record_to_envelope};
use crate::error::{BrokerError, BrokerResult};
use crate::forward::{Progress, check_streams, matches_event_type};
use crate::query::{FieldFilter, eval_field_filter};
use crate::runner::{self, Failure, Pass, Source, Worker};

/// Pauses between two tries to publish a batch.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// Request to create a coalescing/debouncing micro-batch window over a stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWindowRequest {
    /// Optional caller-supplied window ID; defaults to `win-<UUIDv7>`.
    #[serde(default)]
    pub id: Option<String>,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream to ingest raw events from.
    pub source_stream: String,
    /// Target stream to publish coalesced structured batches into.
    pub target_stream: String,
    /// `CloudEvents` `type` for emitted batches (defaults to `"chaski.window.flushed"`).
    #[serde(default = "default_output_event_type")]
    pub output_event_type: String,
    /// Optional `event_type` matcher (exact or trailing wildcard e.g. `"sensor.*"`).
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Pre-LLM noise filters (JSON payload predicates, logical AND). Non-matching events are dropped.
    #[serde(default)]
    pub filters: Vec<FieldFilter>,
    /// Optional dotted JSON field used to deduplicate items within the same window (last-write-wins).
    #[serde(default)]
    pub dedup_by_field: Option<String>,
    /// Flush a partition bucket immediately once it reaches `max_items` valid events (default `10`).
    /// The SDKs and the CLI call it `max_events`.
    #[serde(default = "default_max_items", alias = "max_events")]
    pub max_items: usize,
    /// Time window duration in milliseconds (default `5000`). The SDKs and the CLI call it
    /// `max_wait_ms`.
    #[serde(default = "default_window_ms", alias = "max_wait_ms")]
    pub window_ms: u64,
    /// When `true`, resets the flush timer on each valid event (debounce / quiet-period mode).
    #[serde(default)]
    pub debounce: bool,
    /// Flush once no valid event came for this many milliseconds, at the latest after `window_ms`.
    /// `0` turns it off.
    #[serde(default)]
    pub debounce_ms: u64,
}

fn default_output_event_type() -> String {
    "chaski.window.flushed".to_owned()
}

const fn default_max_items() -> usize {
    10
}

const fn default_window_ms() -> u64 {
    5_000
}

/// Public view of a registered coalescing window rule and its live counters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoalescingWindowRule {
    /// Unique window ID.
    pub id: String,
    /// Namespace.
    pub namespace: String,
    /// Source stream.
    pub source_stream: String,
    /// Target stream.
    pub target_stream: String,
    /// Emitted batch `event_type`.
    pub output_event_type: String,
    /// Optional `event_type` filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_type_filter: Option<String>,
    /// Pre-LLM noise filters.
    pub filters: Vec<FieldFilter>,
    /// Optional intra-window dedup field.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedup_by_field: Option<String>,
    /// Count flush threshold.
    pub max_items: usize,
    /// Time/debounce flush interval in milliseconds.
    pub window_ms: u64,
    /// Debounce mode flag.
    pub debounce: bool,
    /// Quiet time that ends the window early, in milliseconds. `0` means none.
    pub debounce_ms: u64,
    /// Cumulative valid events accepted.
    pub accepted_count: u64,
    /// Cumulative noise events filtered out.
    pub dropped_noise_count: u64,
    /// Cumulative coalesced batches emitted.
    pub flushed_batches_count: u64,
    /// Items that wait for the end of a window or to be published, across all partition keys.
    pub pending_items: usize,
    /// How the window gets on.
    #[serde(flatten)]
    pub progress: Progress,
}

/// Receipt emitted when a coalesced batch is flushed to `target_stream`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushedBatch {
    /// Window ID.
    pub window_id: String,
    /// Partition/correlation key of this bucket.
    pub key: String,
    /// Target stream name.
    pub target_stream: String,
    /// Number of valid items included in this batch.
    pub item_count: usize,
    /// Number of noise events dropped for this key during the window.
    pub dropped_noise: u64,
    /// Number of intra-window duplicates collapsed.
    pub deduplicated: u64,
    /// Assigned log sequence on `target_stream`.
    pub sequence: u64,
}

/// A valid event of an open batch. Its content stays in the source stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Item {
    partition: u32,
    sequence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dedup: Option<String>,
}

/// The events with one key that wait for the end of the window.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Bucket {
    key: String,
    /// Partition and sequence of the event that opened it. No other bucket of the window has it.
    first: (u32, u64),
    items: Vec<Item>,
    bytes: usize,
    dropped_noise: u64,
    deduplicated: u64,
    flush_at_ns: i64,
    /// End of the whole window, which `debounce_ms` cannot move.
    latest_ns: i64,
    /// When it was closed. The batch has this time each time it is published.
    #[serde(default)]
    closed_at_ns: i64,
    last_traceparent: String,
    last_correlation_id: String,
}

/// What a window collected, saved together with how far it has read.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Content {
    /// The source stream that the positions are about. Another one can get the same name.
    stream_id: String,
    /// Last event of each partition that is counted here.
    positions: BTreeMap<u32, u64>,
    open: BTreeMap<String, Bucket>,
    /// Closed batches that are perhaps not published yet.
    ready: Vec<Bucket>,
}

/// A window as it is saved.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Window {
    rule: CoalescingWindowRule,
    #[serde(default)]
    content: Content,
}

impl Window {
    fn source(&self) -> Source {
        Source {
            stream: StreamId::new(&self.rule.namespace, &self.rule.source_stream),
            group: format!("window:{}", self.rule.id),
        }
    }

    /// Adds an event of the source, unless it was added before.
    fn add(&mut self, partition: u32, sequence: u64, event: &CloudEventEnvelope, now: i64) {
        let Self { rule, content } = self;
        let position = content.positions.entry(partition).or_default();
        if sequence <= *position {
            return;
        }
        *position = sequence;
        // A batch that came back by way of other rules would go round for ever.
        if event.id.contains(&format!("window:{}:", rule.id)) {
            return;
        }
        let payload = parse(&event.payload);
        let key = [&event.partition_key, &event.correlation_id]
            .into_iter()
            .find(|key| !key.is_empty())
            .map_or_else(|| "_default".to_owned(), Clone::clone);
        let wanted = matches_event_type(rule.event_type_filter.as_deref(), &event.event_type)
            && rule.filters.iter().all(|f| eval_field_filter(&payload, f));
        if wanted
            && let Some(full) = content
                .open
                .get(&key)
                .filter(|b| b.bytes.saturating_add(event.payload.len()) > MAX_READ_BYTES)
            && !full.items.is_empty()
        {
            content.close(&key, now);
        }
        let after = |ms: u64| {
            let ns = i64::try_from(ms.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
            now.saturating_add(ns)
        };
        let deadline = after(rule.window_ms);
        let bucket = content.open.entry(key.clone()).or_insert_with(|| Bucket {
            key: key.clone(),
            first: (partition, sequence),
            items: Vec::new(),
            bytes: 0,
            dropped_noise: 0,
            deduplicated: 0,
            flush_at_ns: deadline,
            latest_ns: deadline,
            closed_at_ns: 0,
            last_traceparent: String::new(),
            last_correlation_id: String::new(),
        });
        if !wanted {
            bucket.dropped_noise = bucket.dropped_noise.saturating_add(1);
            rule.dropped_noise_count = rule.dropped_noise_count.saturating_add(1);
            return;
        }
        rule.accepted_count = rule.accepted_count.saturating_add(1);
        if rule.debounce {
            bucket.latest_ns = deadline;
            bucket.flush_at_ns = deadline;
        }
        if rule.debounce_ms > 0 {
            bucket.flush_at_ns = after(rule.debounce_ms).min(bucket.latest_ns);
        }
        if !event.traceparent.is_empty() {
            bucket.last_traceparent.clone_from(&event.traceparent);
        }
        if !event.correlation_id.is_empty() {
            bucket.last_correlation_id.clone_from(&event.correlation_id);
        }
        bucket.bytes = bucket.bytes.saturating_add(event.payload.len());
        let item = Item {
            partition,
            sequence,
            dedup: rule
                .dedup_by_field
                .as_deref()
                .and_then(|path| resolve_simple_path(&payload, path)),
        };
        let same = bucket
            .items
            .iter_mut()
            .find(|other| item.dedup.is_some() && other.dedup == item.dedup);
        if let Some(same) = same {
            // The last one wins.
            *same = item;
            bucket.deduplicated = bucket.deduplicated.saturating_add(1);
        } else {
            bucket.items.push(item);
        }
        if bucket.items.len() >= rule.max_items {
            content.close(&key, now);
        }
    }
}

impl Content {
    fn close(&mut self, key: &str, now: i64) {
        if let Some(mut bucket) = self.open.remove(key)
            && !bucket.items.is_empty()
        {
            bucket.closed_at_ns = now;
            self.ready.push(bucket);
        }
    }

    /// Closes the buckets whose time is over at `now`, or all of them.
    fn close_due(&mut self, now: i64, all: bool) {
        let due: Vec<String> = self
            .open
            .iter()
            .filter(|(_, bucket)| all || bucket.flush_at_ns <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in due {
            self.close(&key, now);
        }
    }
}

/// What this node knows about a window but does not save.
#[derive(Default)]
struct Local {
    /// Held by whoever changes the content of the window.
    turn: Arc<tokio::sync::Mutex<()>>,
    /// After a failure: when to publish again, and the length of this pause.
    pause: Option<(Instant, Duration)>,
}

/// Thread-safe Event Coalescing, Debouncing & Micro-Batching Engine.
pub struct CoalescingWindowEngine {
    all: Arc<Windows>,
}

impl std::fmt::Debug for CoalescingWindowEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoalescingWindowEngine")
            .finish_non_exhaustive()
    }
}

impl CoalescingWindowEngine {
    /// Creates a new [`CoalescingWindowEngine`] bound to `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            all: Arc::new(Windows {
                broker,
                saved: Registry::default(),
                local: Mutex::default(),
                created: Arc::default(),
            }),
        }
    }

    /// Restores the windows saved in `durable` with their content, and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved windows cannot be read.
    pub fn with_durable(self, durable: Durable) -> BrokerResult<Self> {
        Ok(Self {
            all: Arc::new(Windows {
                broker: Arc::clone(&self.all.broker),
                saved: Registry::open(durable)?,
                local: Mutex::default(),
                created: Arc::default(),
            }),
        })
    }

    /// Starts to collect events, until the engine is dropped. Call it once, and
    /// [`Self::tick_flush`] regularly.
    pub fn start(&self) {
        runner::supervise(
            &self.all,
            Arc::clone(&self.all.created),
            |all| all.saved.read(|windows| windows.keys().cloned().collect()),
            Collector::new,
        );
    }

    /// Saves a window. It collects the events stored from now on. One that replaces a window of
    /// the same source keeps what that one collected.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if streams are empty or identical, or a storage
    /// error. In a cluster only the leader accepts it.
    pub async fn create(&self, req: CreateWindowRequest) -> BrokerResult<CoalescingWindowRule> {
        check_streams(&req.source_stream, &req.target_stream)?;
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("win-{}", Uuid::now_v7()));
        let rule = CoalescingWindowRule {
            id: id.clone(),
            namespace: normalize_namespace(&req.namespace),
            source_stream: req.source_stream,
            target_stream: req.target_stream,
            output_event_type: if req.output_event_type.trim().is_empty() {
                default_output_event_type()
            } else {
                req.output_event_type
            },
            event_type_filter: req.event_type_filter,
            filters: req.filters,
            dedup_by_field: req.dedup_by_field,
            max_items: req.max_items.max(1),
            window_ms: req.window_ms.max(10),
            debounce: req.debounce,
            debounce_ms: req.debounce_ms,
            accepted_count: 0,
            dropped_noise_count: 0,
            flushed_batches_count: 0,
            pending_items: 0,
            progress: Progress {
                has_position: true,
                ..Progress::default()
            },
        };
        self.all.broker.ready_leader().await?;
        let _turn = self.all.turn(&id).await;
        let mut window = Window {
            rule: rule.clone(),
            content: Content::default(),
        };
        let source = window.source();
        match self.all.saved.get(&id) {
            Some(old) if old.source().stream == source.stream => window.content = old.content,
            _ => self.all.broker.start_at_end(&source).await?,
        }
        self.all
            .saved
            .change(|windows| Ok(windows.insert(id, window)))
            .await?;
        self.all.created.notify_one();
        Ok(rule)
    }

    /// Lists all registered windows, optionally filtered by `namespace`.
    #[must_use]
    pub fn list(&self, namespace: Option<&str>) -> Vec<CoalescingWindowRule> {
        let mut out: Vec<CoalescingWindowRule> = self.all.saved.read(|windows| {
            windows
                .values()
                .filter(|w| namespace.is_none_or(|ns| w.rule.namespace == ns))
                .map(|w| {
                    let mut rule = w.rule.clone();
                    let waiting = w.content.open.values().chain(&w.content.ready);
                    rule.pending_items = waiting.map(|b| b.items.len()).sum();
                    rule
                })
                .collect()
        });
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a window with what it collected. Returns whether it existed.
    ///
    /// # Errors
    /// Returns a storage error. In a cluster only the leader accepts it.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        let _turn = self.all.turn(id).await;
        self.all
            .saved
            .change(|windows| Ok(windows.remove(id).is_some()))
            .await
    }

    /// Publishes the batches whose time is over at `now`, and tries failed ones again.
    pub async fn tick_flush(&self, now: i64) -> Vec<FlushedBatch> {
        // A clustered follower cannot publish. The leader does it.
        if !self.all.broker.accepts_writes() {
            return Vec::new();
        }
        let due: Vec<String> = self.all.saved.read(|windows| {
            windows
                .iter()
                .filter(|(_, w)| {
                    !w.content.ready.is_empty()
                        || w.content.open.values().any(|b| b.flush_at_ns <= now)
                })
                .map(|(id, _)| id.clone())
                .collect()
        });
        let mut flushed = Vec::new();
        for id in due {
            if self.all.is_paused(&id) {
                continue;
            }
            // A pass that is running publishes too. The next tick looks again.
            let Some(_turn) = self.all.try_turn(&id) else {
                continue;
            };
            let Some(mut window) = self.all.saved.get(&id) else {
                continue;
            };
            window.content.close_due(now, false);
            let (batches, failed) = self.all.save_and_publish(&mut window).await;
            flushed.extend(batches);
            if let Some(err) = failed {
                self.all.saved.note(&id, |window| {
                    window.rule.progress.last_error = Some(err.to_string());
                });
            }
        }
        flushed
    }

    /// Collects what is stored now, and publishes all of window `id` without waiting for its end.
    ///
    /// # Errors
    /// Returns [`BrokerError::InvalidArgument`] if window `id` does not exist, or why a batch
    /// could not be stored. It is then tried again later.
    pub async fn flush_window(&self, id: &str) -> BrokerResult<Vec<FlushedBatch>> {
        let unknown = || BrokerError::InvalidArgument(format!("window '{id}' not found"));
        let source = self.all.saved.get(id).ok_or_else(unknown)?.source();
        self.all.broker.ready_leader().await?;
        // Events that are stored meanwhile can wait for the next batch.
        let mut left = self.all.broker.waiting(&source).await?;
        while left > 0 {
            runner::pass_now(&Collector::new(Arc::clone(&self.all), id.to_owned())).await?;
            let now = self.all.broker.waiting(&source).await?;
            if now >= left {
                break;
            }
            left = now;
        }
        let _turn = self.all.turn(id).await;
        let mut window = self.all.saved.get(id).ok_or_else(unknown)?;
        window.content.close_due(now_ns(), true);
        let (flushed, failed) = self.all.save_and_publish(&mut window).await;
        failed.map_or(Ok(flushed), Err)
    }
}

/// The saved windows and what is needed to publish their batches.
struct Windows {
    broker: Arc<Broker>,
    saved: Registry<Window>,
    local: Mutex<HashMap<String, Local>>,
    created: Arc<Notify>,
}

impl Windows {
    fn local<R>(&self, id: &str, work: impl FnOnce(&mut Local) -> R) -> R {
        let mut local = self.local.lock().unwrap_or_else(PoisonError::into_inner);
        work(local.entry(id.to_owned()).or_default())
    }

    async fn turn(&self, id: &str) -> OwnedMutexGuard<()> {
        let turn = self.local(id, |local| Arc::clone(&local.turn));
        turn.lock_owned().await
    }

    fn try_turn(&self, id: &str) -> Option<OwnedMutexGuard<()>> {
        let turn = self.local(id, |local| Arc::clone(&local.turn));
        turn.try_lock_owned().ok()
    }

    fn is_paused(&self, id: &str) -> bool {
        self.local(id, |local| {
            local.pause.is_some_and(|(until, _)| until > Instant::now())
        })
    }

    /// Saves `window` with its closed batches and then publishes them. After a crash in between
    /// they are published again with the same IDs. Hold the turn of the window.
    async fn save_and_publish(
        &self,
        window: &mut Window,
    ) -> (Vec<FlushedBatch>, Option<BrokerError>) {
        if let Err(err) = self.save(window).await {
            return (Vec::new(), Some(self.failed(&window.rule.id, err)));
        }
        if window.content.ready.is_empty() {
            return (Vec::new(), None);
        }
        let mut flushed = Vec::new();
        let mut failed = None;
        let mut done = 0;
        for batch in window.content.ready.clone() {
            match self.publish(window, batch).await {
                Ok(stored) => flushed.extend(stored),
                Err(err) => {
                    failed = Some(err);
                    break;
                }
            }
            done += 1;
        }
        window.content.ready.drain(..done);
        if done > 0
            && let Err(err) = self.save(window).await
        {
            failed.get_or_insert(err);
        }
        if failed.is_none() {
            self.local(&window.rule.id, |local| local.pause = None);
        }
        let failed = failed.map(|err| self.failed(&window.rule.id, err));
        (flushed, failed)
    }

    /// Makes the next try wait, longer each time.
    fn failed(&self, id: &str, err: BrokerError) -> BrokerError {
        self.local(id, |local| {
            let length = local
                .pause
                .map_or(FIRST_PAUSE, |(_, length)| (length * 2).min(LONGEST_PAUSE));
            local.pause = Some((Instant::now() + length, length));
        });
        err
    }

    async fn save(&self, window: &Window) -> BrokerResult<()> {
        if self.broker.raft().is_none() {
            // After a power cut the log must have every event and batch that is counted here.
            self.broker.log.sync_all_dirty().await?;
        }
        let id = &window.rule.id;
        self.saved
            .change(|windows| {
                if let Some(saved) = windows.get_mut(id) {
                    saved.clone_from(window);
                }
                Ok(())
            })
            .await
    }

    /// Stores a batch in the target stream. Events of a batch that it can never accept go to the
    /// dead letters.
    async fn publish(
        &self,
        window: &mut Window,
        batch: Bucket,
    ) -> BrokerResult<Option<FlushedBatch>> {
        let source = window.source();
        let records = self.read(&source.stream, &batch.items).await?;
        let rule = &mut window.rule;
        let gone = (batch.items.len() - records.len()) as u64;
        rule.progress.missed_count = rule.progress.missed_count.saturating_add(gone);
        let mut events = Vec::with_capacity(records.len());
        for record in &records {
            events.push(stored_record_to_envelope(record)?);
        }
        if events.is_empty() {
            return Ok(None);
        }
        let body = json!({
            "window_id": rule.id,
            "key": batch.key,
            "count": events.len(),
            "dropped_noise": batch.dropped_noise,
            "deduplicated": batch.deduplicated,
            "event_ids": events.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            "items": events.iter().map(|e| parse(&e.payload)).collect::<Vec<_>>(),
        });
        let (partition, sequence) = batch.first;
        let event = CloudEventEnvelope {
            id: format!(
                "window:{}:{}:{partition}-{sequence}",
                rule.id, window.content.stream_id
            ),
            source: format!("chaski://window/{}", rule.id),
            event_type: rule.output_event_type.clone(),
            datacontenttype: "application/json".to_owned(),
            partition_key: batch.key.clone(),
            correlation_id: if batch.last_correlation_id.is_empty() {
                batch.key.clone()
            } else {
                batch.last_correlation_id
            },
            sender: "system:window".to_owned(),
            traceparent: batch.last_traceparent,
            time_ns: batch.closed_at_ns,
            payload: Bytes::from(serde_json::to_vec(&body).unwrap_or_default()),
            ..Default::default()
        };
        let (ns, target) = (&rule.namespace, &rule.target_stream);
        let stored = match self.broker.ensure_stream(ns, target).await {
            Ok(()) => self.broker.publish(ns, target, event).await,
            Err(err) => Err(err),
        };
        let sequence = match stored {
            Ok(stored) => Some(stored.sequence),
            // Stored before, when more of its events could still be read.
            Err(BrokerError::IdempotencyConflict { .. }) => None,
            Err(err) => match Failure::from(err) {
                Failure::Later(err) => return Err(err),
                Failure::Never(why) => {
                    self.reject(&source, &records, &why, &mut rule.progress)
                        .await?;
                    return Ok(None);
                }
            },
        };
        rule.flushed_batches_count = rule.flushed_batches_count.saturating_add(1);
        Ok(sequence.map(|sequence| FlushedBatch {
            window_id: rule.id.clone(),
            key: batch.key,
            target_stream: rule.target_stream.clone(),
            item_count: events.len(),
            dropped_noise: batch.dropped_noise,
            deduplicated: batch.deduplicated,
            sequence,
        }))
    }

    async fn reject(
        &self,
        source: &Source,
        records: &[StoredRecord],
        why: &BrokerError,
        progress: &mut Progress,
    ) -> BrokerResult<()> {
        let reason = why.to_string();
        let (mut rejected, mut missed) = (0, 0);
        for record in records {
            let kept = self
                .broker
                .send_to_dlq(&source.stream, &source.group, record, &reason);
            match kept.await {
                Ok(()) => rejected += 1,
                // Waiting would not help. The event stays in the source stream.
                Err(BrokerError::Log(LogError::RecordTooLarge { .. })) => missed += 1,
                Err(err) => return Err(err),
            }
        }
        progress.rejected_count = progress.rejected_count.saturating_add(rejected);
        progress.missed_count = progress.missed_count.saturating_add(missed);
        Ok(())
    }

    /// Reads the events of `items`, in their order, without those that retention removed.
    async fn read(&self, stream: &StreamId, items: &[Item]) -> BrokerResult<Vec<StoredRecord>> {
        let mut places: Vec<(u32, u64)> = items.iter().map(|i| (i.partition, i.sequence)).collect();
        places.sort_unstable();
        let mut found: HashMap<(u32, u64), StoredRecord> = HashMap::with_capacity(places.len());
        let mut rest = places.as_slice();
        while let Some(&(partition, first)) = rest.first() {
            // Events that follow each other in the log are read at once.
            let run = rest
                .iter()
                .zip(first..)
                .take_while(|((p, sequence), next)| *p == partition && sequence == next)
                .count();
            let records = self
                .broker
                .log
                .read(stream, partition, first, run, MAX_READ_BYTES)
                .await?;
            // Nothing before the last record that came back is left to read.
            let read = records.last().map_or(run, |last| {
                usize::try_from(last.sequence.saturating_sub(first) + 1)
                    .unwrap_or(run)
                    .clamp(1, run)
            });
            found.extend(records.into_iter().map(|r| ((partition, r.sequence), r)));
            rest = &rest[read..];
        }
        Ok(items
            .iter()
            .filter_map(|item| found.remove(&(item.partition, item.sequence)))
            .collect())
    }
}

/// One pass of a window over its source stream.
struct Collector {
    all: Arc<Windows>,
    id: String,
    /// The window with the events of this pass. It is saved at the end.
    window: Mutex<Option<Window>>,
}

impl Collector {
    fn new(all: Arc<Windows>, id: String) -> Self {
        Self {
            all,
            id,
            window: Mutex::default(),
        }
    }

    fn window(&self) -> MutexGuard<'_, Option<Window>> {
        self.window.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait::async_trait]
impl Worker for Collector {
    fn broker(&self) -> &Arc<Broker> {
        &self.all.broker
    }

    async fn source(&self) -> BrokerResult<Option<Source>> {
        let Some(mut window) = self.all.saved.get(&self.id) else {
            return Ok(None);
        };
        let source = window.source();
        if let Some(meta) = self.broker().meta.get_stream(&source.stream)?
            && meta.stream_id != window.content.stream_id
        {
            // The events of a deleted stream are gone, and the sequences begin again.
            window.content = Content {
                stream_id: meta.stream_id,
                ..Content::default()
            };
        }
        *self.window() = Some(window);
        Ok(Some(source))
    }

    async fn turn(&self) -> Option<OwnedMutexGuard<()>> {
        Some(self.all.turn(&self.id).await)
    }

    fn holds(&self) -> bool {
        true
    }

    async fn work(
        &self,
        partition: u32,
        events: Vec<(u64, CloudEventEnvelope)>,
    ) -> Result<(), (usize, Failure)> {
        let now = now_ns();
        if let Some(window) = self.window().as_mut() {
            for (sequence, event) in &events {
                window.add(partition, *sequence, event, now);
            }
        }
        Ok(())
    }

    async fn store(&self) -> BrokerResult<()> {
        let Some(mut window) = self.window().take() else {
            return Ok(());
        };
        let meta = self.broker().meta.get_stream(&window.source().stream)?;
        if meta.is_none_or(|meta| meta.stream_id != window.content.stream_id) {
            return Err(BrokerError::StreamNotFound {
                namespace: window.rule.namespace,
                name: window.rule.source_stream,
            });
        }
        let (_, failed) = self.all.save_and_publish(&mut window).await;
        failed.map_or(Ok(()), Err)
    }

    fn finished(&self, pass: Result<&Pass, &BrokerError>) {
        let Some(known) = self.all.saved.get(&self.id) else {
            return;
        };
        let (missed, mut failed) = match pass {
            Ok(pass) => (pass.missed, pass.failed.clone()),
            Err(err) => (0, Some(err.to_string())),
        };
        if failed.is_none() && !known.content.ready.is_empty() {
            // A batch still waits for its next try.
            failed.clone_from(&known.rule.progress.last_error);
        }
        if missed == 0 && failed == known.rule.progress.last_error {
            return;
        }
        self.all.saved.note(&self.id, |window| {
            let progress = &mut window.rule.progress;
            progress.missed_count = progress.missed_count.saturating_add(missed);
            progress.last_error = failed;
        });
    }
}

fn parse(payload: &[u8]) -> Value {
    serde_json::from_slice(payload)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(payload).into_owned()))
}

fn resolve_simple_path(root: &Value, raw_path: &str) -> Option<String> {
    let trimmed = raw_path.strip_prefix("payload.").unwrap_or(raw_path);
    let mut cur = root;
    for part in trimmed.split('.').filter(|p| !p.is_empty()) {
        cur = cur.get(part)?;
    }
    match cur {
        Value::String(s) => Some(s.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}
