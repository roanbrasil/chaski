//! Process-wide HTTP handler timings with fixed labels and no per-request allocation.
use std::{
    fmt::Write,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

const LIMITS_US: [u64; 12] = [
    100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100_000, 250_000, 1_000_000,
];

pub(super) struct Stage {
    bins: [AtomicU64; LIMITS_US.len() + 1],
    micros: AtomicU64,
}

impl Stage {
    const fn new() -> Self {
        Self {
            bins: [const { AtomicU64::new(0) }; LIMITS_US.len() + 1],
            micros: AtomicU64::new(0),
        }
    }

    pub(super) fn start(&self) -> Timer<'_> {
        Timer(self, Instant::now())
    }

    fn observe(&self, us: u64) {
        self.bins[LIMITS_US.partition_point(|bound| *bound < us)].fetch_add(1, Relaxed);
        self.micros.fetch_add(us, Relaxed);
    }

    fn render(&self, label: &str, out: &mut String) {
        let name = "chaski_http_publish_duration_microseconds";
        let mut count = 0;
        for (limit, bin) in LIMITS_US.iter().zip(&self.bins) {
            count += bin.load(Relaxed);
            let _ = writeln!(
                out,
                "{name}_bucket{{stage=\"{label}\",le=\"{limit}\"}} {count}"
            );
        }
        count += self.bins[LIMITS_US.len()].load(Relaxed);
        let _ = writeln!(
            out,
            "{name}_bucket{{stage=\"{label}\",le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(out, "{name}_count{{stage=\"{label}\"}} {count}");
        let _ = writeln!(
            out,
            "{name}_sum{{stage=\"{label}\"}} {}",
            self.micros.load(Relaxed)
        );
    }
}

pub(super) struct Timer<'a>(&'a Stage, Instant);

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0
            .observe(u64::try_from(self.1.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
}

pub(super) static HANDLER: Stage = Stage::new();
pub(super) static VALIDATION: Stage = Stage::new();
pub(super) static BROKER: Stage = Stage::new();
pub(super) static EXTENSIONS: Stage = Stage::new();

pub(super) fn render(out: &mut String) {
    out.push_str("# TYPE chaski_http_publish_duration_microseconds histogram\n");
    for (label, stage) in [
        ("handler", &HANDLER),
        ("validation", &VALIDATION),
        ("broker", &BROKER),
        ("extensions", &EXTENSIONS),
    ] {
        stage.render(label, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn inclusive_buckets_and_overflow() {
        let stage = Stage::new();
        for us in [100, 101, 1_000_001] {
            stage.observe(us);
        }
        let mut out = String::new();
        stage.render("test", &mut out);
        for sample in [
            r#"le="100"} 1"#,
            r#"le="250"} 2"#,
            r#"le="+Inf"} 3"#,
            r#"_count{stage="test"} 3"#,
            r#"_sum{stage="test"} 1000202"#,
        ] {
            assert!(out.contains(sample), "{sample}");
        }
    }
}
