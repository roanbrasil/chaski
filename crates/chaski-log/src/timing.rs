//! Process-wide, fixed-cardinality persistence timings. No stream or tenant labels.
use std::{
    fmt::Write,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

const LIMITS: [u64; 12] = [
    50, 100, 250, 500, 1000, 2500, 5000, 10000, 50000, 250_000, 1_000_000, 2_500_000,
];
/// A disjoint histogram. Cumulative counts are computed only at scrape time.
#[derive(Debug)]
pub struct Histogram {
    bins: [AtomicU64; LIMITS.len() + 1],
    total: AtomicU64,
}

impl Histogram {
    /// An empty histogram.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            bins: [const { AtomicU64::new(0) }; LIMITS.len() + 1],
            total: AtomicU64::new(0),
        }
    }

    /// Start a measurement, including failed operations and early returns.
    #[must_use]
    pub fn start(&self) -> Timer<'_> {
        Timer(self, Instant::now())
    }

    /// Add one measurement in microseconds.
    pub fn observe(&self, micros: u64) {
        self.bins[LIMITS.partition_point(|limit| *limit < micros)].fetch_add(1, Relaxed);
        self.total.fetch_add(micros, Relaxed);
    }

    /// Append the samples of the metric `name` with one label, such as `stage="fsync"`.
    pub fn render(&self, name: &str, label: &str, out: &mut String) {
        let mut count = 0;
        for (index, bin) in self.bins.iter().enumerate() {
            count += bin.load(Relaxed);
            let le = LIMITS
                .get(index)
                .map_or_else(|| "+Inf".to_owned(), u64::to_string);
            let _ = writeln!(out, "{name}_bucket{{{label},le=\"{le}\"}} {count}");
        }
        let _ = writeln!(out, "{name}_count{{{label}}} {count}");
        let _ = writeln!(out, "{name}_sum{{{label}}} {}", self.total.load(Relaxed));
    }
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

/// Records a single measurement when dropped.
#[derive(Debug)]
pub struct Timer<'a>(&'a Histogram, Instant);
impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0
            .observe(u64::try_from(self.1.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
}

/// Encoding, data and index writes before the final sync.
pub static APPEND: Histogram = Histogram::new();
/// Data sync including interval and rollover.
pub static FSYNC: Histogram = Histogram::new();
/// Durable group transaction commit.
pub static COMMIT: Histogram = Histogram::new();
/// Broker ACK including writer queue time.
pub static ACK: Histogram = Histogram::new();
/// Metadata enqueue to start of processing.
pub static QUEUE: Histogram = Histogram::new();
/// Metadata enqueue through completion.
pub static WRITER: Histogram = Histogram::new();
pub(crate) static CHANGES: AtomicU64 = AtomicU64::new(0);

/// Append Prometheus samples in microseconds.
pub fn render(out: &mut String) {
    let name = "chaski_storage_duration_microseconds";
    let _ = writeln!(out, "# TYPE {name} histogram");
    for (stage, metric) in [
        ("append", &APPEND),
        ("fsync", &FSYNC),
        ("commit", &COMMIT),
        ("ack", &ACK),
        ("writer", &WRITER),
        ("queue", &QUEUE),
    ] {
        metric.render(name, &format!("stage=\"{stage}\""), out);
    }
    let _ = writeln!(
        out,
        "# TYPE chaski_commit_changes_total counter\nchaski_commit_changes_total {}",
        CHANGES.load(Relaxed)
    );
}

#[test]
fn boundaries_are_inclusive() {
    let h = Histogram::new();
    for us in [0, 50, 51, 2_500_001] {
        h.observe(us);
    }
    assert_eq!(h.bins[0].load(Relaxed), 2);
    assert_eq!(h.bins[1].load(Relaxed), 1);
    assert_eq!(h.bins[LIMITS.len()].load(Relaxed), 1);
}
