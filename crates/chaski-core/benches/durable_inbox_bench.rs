//! Reproducible benchmark for [`DurableInbox`] stats and claim latency across
//! cleanup boundaries as unrelated consumer groups and expired entries grow.
//!
//! Run with:
//! `cargo bench -p chaski-core --bench durable_inbox_bench`

#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::unwrap_used,
    clippy::expect_used
)]

use std::time::{Duration, Instant};

use chaski_core::{DurableInbox, InboxClaimRequest, now_ns};
use redb::{Database, TableDefinition};
use tempfile::tempdir;

type Identity<'a> = (&'a str, &'a str, &'a str);
const CLAIMS: TableDefinition<'_, Identity<'_>, (i64, i64)> = TableDefinition::new("claims");
const COUNTS: TableDefinition<'_, &str, (u64, u64)> = TableDefinition::new("counts");

const TARGET_GROUP: &str = "group-m-target";
const TARGET_INITIAL_LIVE: usize = 128;
const TARGET_INITIAL_UNIQUE: u64 = 4096 - 128;
const MEASURED_CLAIMS: usize = 256;
const BOUNDARY_INDEX: usize = 127; // unique == 4095 -> 4,096th unique claim
const STATS_WARMUP: usize = 5;
const STATS_SAMPLES: usize = 100;

struct Scenario {
    name: &'static str,
    unrelated_groups: usize,
    entries_per_group: usize,
}

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "0_unrelated",
        unrelated_groups: 0,
        entries_per_group: 0,
    },
    Scenario {
        name: "10k_unrelated",
        unrelated_groups: 50,
        entries_per_group: 200,
    },
    Scenario {
        name: "50k_unrelated",
        unrelated_groups: 250,
        entries_per_group: 200,
    },
    Scenario {
        name: "100k_unrelated",
        unrelated_groups: 500,
        entries_per_group: 200,
    },
];

fn percentile_us(sorted_us: &[f64], pct: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((pct / 100.0) * (sorted_us.len() - 1) as f64).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

fn seed_database(
    path: &std::path::Path,
    scenario: &Scenario,
    seed_start: i64,
    live_expiry: i64,
    short_expiry: i64,
) -> anyhow::Result<()> {
    let db = Database::create(path)?;
    let tx = db.begin_write()?;
    {
        let mut claims = tx.open_table(CLAIMS)?;
        let mut counts = tx.open_table(COUNTS)?;

        // Seed target group with fixed live entries and counter positioned
        // 128 claims before the 4,096 cleanup boundary.
        for i in 0..TARGET_INITIAL_LIVE {
            let id = format!("seed-{i:06}");
            claims.insert(
                (TARGET_GROUP, "src", id.as_str()),
                (seed_start, live_expiry),
            )?;
        }
        counts.insert(TARGET_GROUP, (TARGET_INITIAL_UNIQUE, 0))?;

        // Seed unrelated groups split before ("group-a-*") and after
        // ("group-z-*") the target group in B-tree order. Half live, half
        // short-TTL (expired before measurement starts).
        for g in 0..scenario.unrelated_groups {
            let prefix = if g % 2 == 0 { "group-a" } else { "group-z" };
            let group_name = format!("{prefix}-{g:04}");
            for e in 0..scenario.entries_per_group {
                let id = format!("evt-{e:06}");
                let expiry = if e % 2 == 0 {
                    live_expiry
                } else {
                    short_expiry
                };
                claims.insert(
                    (group_name.as_str(), "src", id.as_str()),
                    (seed_start, expiry),
                )?;
            }
            counts.insert(group_name.as_str(), (scenario.entries_per_group as u64, 0))?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn run_scenario(scenario: &Scenario) -> anyhow::Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("inbox.redb");

    // Seed the redb tables directly in a single write transaction so large
    // datasets (up to 100k entries) initialize in well under a second.
    let seed_start = now_ns();
    let live_expiry = seed_start + 3_600_000_000_000; // +1h
    let short_expiry = seed_start + 2_000_000_000; // +2s (expires after open)
    seed_database(&path, scenario, seed_start, live_expiry, short_expiry)?;

    // Open while short-TTL entries are still live so open() preserves them and
    // any index migration includes them.
    let open_start = Instant::now();
    let inbox = DurableInbox::open(&path)?;
    let open_ms = open_start.elapsed().as_secs_f64() * 1_000.0;
    assert!(
        now_ns() < short_expiry,
        "seeding + open exceeded 2s short_expiry window; increase short_expiry"
    );

    // Wait until short-TTL entries have expired.
    let remaining_ns = (short_expiry + 50_000_000).saturating_sub(now_ns());
    if remaining_ns > 0 {
        std::thread::sleep(Duration::from_nanos(remaining_ns as u64));
    }

    // Measure stats() latency on the fixed-size target group.
    for _ in 0..STATS_WARMUP {
        let s = inbox.stats(TARGET_GROUP)?;
        assert_eq!(s.active_keys, TARGET_INITIAL_LIVE);
    }
    let mut stats_latencies_us = Vec::with_capacity(STATS_SAMPLES);
    for _ in 0..STATS_SAMPLES {
        let t0 = Instant::now();
        let s = inbox.stats(TARGET_GROUP)?;
        let elapsed_us = t0.elapsed().as_secs_f64() * 1_000_000.0;
        assert_eq!(s.active_keys, TARGET_INITIAL_LIVE);
        stats_latencies_us.push(elapsed_us);
    }
    stats_latencies_us.sort_by(f64::total_cmp);

    // Measure claim() latency across the 4,096 unique claim cleanup boundary.
    let mut claim_latencies_us = Vec::with_capacity(MEASURED_CLAIMS);
    let mut boundary_us = 0.0;
    for i in 0..MEASURED_CLAIMS {
        let req = InboxClaimRequest {
            source: "bench-src".to_owned(),
            event_id: format!("bench-evt-{i:06}"),
            ttl_ms: 3_600_000,
        };
        let t0 = Instant::now();
        let resp = inbox.claim(TARGET_GROUP, &req)?;
        let elapsed_us = t0.elapsed().as_secs_f64() * 1_000_000.0;
        assert!(!resp.already_processed);
        if i == BOUNDARY_INDEX {
            boundary_us = elapsed_us;
        }
        claim_latencies_us.push(elapsed_us);
    }
    claim_latencies_us.sort_by(f64::total_cmp);

    let after_stats = inbox.stats(TARGET_GROUP)?;
    assert_eq!(
        after_stats.active_keys,
        TARGET_INITIAL_LIVE + MEASURED_CLAIMS
    );
    assert_eq!(
        after_stats.total_claimed,
        TARGET_INITIAL_UNIQUE + MEASURED_CLAIMS as u64
    );

    let total_unrelated = scenario.unrelated_groups * scenario.entries_per_group;
    let expired_unrelated = total_unrelated / 2;

    println!(
        "| {:<14} | {:>9} | {:>7} | {:>8.1} | {:>9.1} | {:>9.1} | {:>9.1} | {:>9.1} | {:>9.1} | {:>9.1} | {:>9.1} | {:>10.1} |",
        scenario.name,
        total_unrelated,
        expired_unrelated,
        open_ms,
        percentile_us(&stats_latencies_us, 50.0),
        percentile_us(&stats_latencies_us, 95.0),
        percentile_us(&stats_latencies_us, 99.0),
        *stats_latencies_us.last().unwrap_or(&0.0),
        percentile_us(&claim_latencies_us, 50.0),
        percentile_us(&claim_latencies_us, 95.0),
        percentile_us(&claim_latencies_us, 99.0),
        boundary_us,
    );

    Ok(())
}

fn main() -> anyhow::Result<()> {
    println!(
        "DurableInbox benchmark: target_group={TARGET_GROUP} (live={TARGET_INITIAL_LIVE}), \
         claims={MEASURED_CLAIMS} crossing 4096th unique claim at idx={BOUNDARY_INDEX}, \
         stats_samples={STATS_SAMPLES}"
    );
    println!(
        "| {:<14} | {:>9} | {:>7} | {:>8} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>10} |",
        "scenario",
        "unrelated",
        "expired",
        "open_ms",
        "stats_p50",
        "stats_p95",
        "stats_p99",
        "stats_max",
        "claim_p50",
        "claim_p95",
        "claim_p99",
        "bound_4096"
    );
    println!(
        "|{:-<16}|{:-<11}|{:-<9}|{:-<10}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<12}|",
        "", "", "", "", "", "", "", "", "", "", "", ""
    );
    for scenario in SCENARIOS {
        run_scenario(scenario)?;
    }
    println!("(all stats_* / claim_* / bound_4096 latencies in microseconds)");
    Ok(())
}
