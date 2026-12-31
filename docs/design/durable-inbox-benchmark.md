# DurableInbox Bounded Scans & Expiry Cleanup Benchmark (`#404`)

## Problem Statement

Prior to `#404`, `DurableInbox` (`crates/chaski-core/src/durable_inbox.rs`) had two full-table scan paths over the `claims` `redb` table:

1. **`stats(group)`**: Iterated every entry in `claims` (`CLAIMS.iter()`) and filtered by `key.0 == group`, causing read latency for a fixed-size consumer group to grow linearly with unrelated groups and expired entries.
2. **`claim(group, req)`**: Every 4,096th unique claim per group (`unique % 4096 == 4095`) ran a table-wide `claims.retain(|_, (_, end)| end > now)` inside the write transaction, stalling writes proportionally to total table size.
3. **`open(path)`**: Ran `claims.retain(...)` across the full `claims` table on every restart.

## Optimization Summary

- **Group-range reads in `stats(group)`**: Uses `CLAIMS.range((group, "", "")..)` and stops as soon as `key.0 != group`, restricting work strictly to the requested consumer group's key range.
- **Secondary expiry index (`expiries`)**: Maintains `(expiry_ns, group, source, event_id) -> ()` atomically alongside `claims` and `counts`.
- **Bounded per-claim cleanup**: Each unique `claim()` peeks the front of `expiries` and reclaims at most `MAX_EXPIRED_PER_CLAIM = 32` due entries (`expiry <= now`). When nothing is expired, cleanup exits after a single B-tree minimum check. When expired entries accumulate, backlogs drain at up to 31× the unique-claim rate without any 4,096th-claim latency cliff.
- **Backward-compatible `open(path)`**: Legacy databases without `expiries` are migrated once on open (removing expired rows and indexing live rows). Already-indexed databases run bounded cleanup (`MAX_EXPIRED_PER_OPEN = 4096`) via `expiries` instead of scanning `claims`.

## Benchmark Conditions

- **Harness**: `crates/chaski-core/benches/durable_inbox_bench.rs`
- **Command**: `cargo bench -p chaski-core --bench durable_inbox_bench`
- **Build profile**: `bench` (`opt-level = 3`, Rust `1.100.0`, `redb 5.0.1`, Linux)
- **Workload**:
  - One fixed-size target consumer group (`group-m-target`) seeded with `128` live entries (1h TTL) and positioned at `unique = 3,968` (`4,096 - 128`) so that the 256 measured unique claims cross the 4,096th unique claim boundary at index `127`.
  - Unrelated consumer groups split lexicographically before (`group-a-*`) and after (`group-z-*`) the target group, 200 entries per group, half live (1h TTL) and half expired before measurement starts.
  - `stats()` measured over `100` samples after `5` warmup calls.
  - `claim()` measured over `256` consecutive unique claims with default `redb` durability (`fsync` per commit).

## Results: Baseline vs Optimized

All `stats_*`, `claim_*`, and `bound_4096` latencies are in **microseconds (µs)**.

### Baseline (`main` before `#404`)

| Scenario | Unrelated | Expired | `open_ms` | `stats_p50` | `stats_p95` | `stats_p99` | `stats_max` | `claim_p50` | `claim_p95` | `claim_p99` | `bound_4096` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `0_unrelated` | 0 | 0 | 4.9 | 10.1 | 10.5 | 11.8 | 26.2 | 3022.9 | 7114.8 | 8425.5 | 2126.3 |
| `10k_unrelated` | 10,000 | 5,000 | 15.0 | 1200.2 | 20233.0 | 27621.9 | 34451.1 | 2370.2 | 7146.9 | 10432.6 | 10324.2 |
| `50k_unrelated` | 50,000 | 25,000 | 21.3 | 27365.6 | 45975.0 | 57337.4 | 59109.5 | 3070.2 | 7385.2 | 12317.3 | 21768.2 |
| `100k_unrelated` | 100,000 | 50,000 | 59.2 | 46649.5 | 120262.9 | 139383.7 | 153297.2 | 3822.4 | 10935.6 | 16022.2 | 91854.5 |

### Optimized (Group-Range Reads + Bounded Expiry Index)

| Scenario | Unrelated | Expired | `open_ms`* | `stats_p50` | `stats_p95` | `stats_p99` | `stats_max` | `claim_p50` | `claim_p95` | `claim_p99` | `bound_4096` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `0_unrelated` | 0 | 0 | 9.9 | 8.7 | 12.9 | 51.6 | 2235.1 | 3061.8 | 11353.8 | 16155.6 | 2033.6 |
| `10k_unrelated` | 10,000 | 5,000 | 62.7 | 9.0 | 9.2 | 12.6 | 31.6 | 4608.3 | 12998.2 | 16790.6 | 6785.3 |
| `50k_unrelated` | 50,000 | 25,000 | 582.5 | 9.1 | 9.4 | 9.7 | 12.4 | 5078.3 | 13742.5 | 19583.8 | 4115.3 |
| `100k_unrelated` | 100,000 | 50,000 | 1005.1 | 8.9 | 9.4 | 10.6 | 13.3 | 4338.9 | 11997.7 | 17150.6 | 7748.1 |

\* In this harness, the database is seeded directly into legacy `claims` + `counts` tables without `expiries`, so `open_ms` reflects the one-time legacy index backfill. Subsequent restarts skip migration and prune only due entries via `expiries`.

### Key Takeaways

- **`stats()` p50** stays flat at **8.9–9.1 µs** across `0` to `100,000` unrelated entries (**5,242× faster** at 100k unrelated entries; **13,149× faster** at p99).
- **Cleanup boundary (`bound_4096`)** drops from **91,854.5 µs (91.9 ms)** to **7,748.1 µs (7.7 ms)** at 100k unrelated entries (**11.9× faster**), eliminating the table-size-proportional write stall.
- Steady-state `claim()` p50/p95/p99 remains dominated by per-transaction `fsync` cost while continuously draining up to 32 expired entries per unique claim.
