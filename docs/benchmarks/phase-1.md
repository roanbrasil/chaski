# Phase 1 Benchmarks (`chaski-log` v0.1.0)

Measured with `criterion` (`--warm-up-time 1 --measurement-time 3 --sample-size 30`) on Linux (`rustc 1.100.0`, `--release`).

```bash
cargo bench -p chaski-log --bench log_bench -- --warm-up-time 1 --measurement-time 3 --sample-size 30
```

| Benchmark | Payload | Policy | Median Time | Median Throughput |
| :--- | :--- | :--- | ---: | ---: |
| `log_append_1kb/fsync_os` | 1 KiB | `FsyncPolicy::Os` | **8.34 µs** `[7.55 µs, 9.13 µs]` | **119.90 Kelem/s** |
| `log_append_1kb/fsync_always` | 1 KiB | `FsyncPolicy::Always` | **2.82 ms** `[2.33 ms, 3.80 ms]` | **354.21 elem/s** |
| `log_read_100x1kb/sequential_100` | 100 × 1 KiB (with CRC32 check) | — | **281.87 µs** `[240.49 µs, 319.36 µs]` | **354.77 Kelem/s** |

## Notes
- `FsyncPolicy::Always` calls `File::sync_data()` on every individual 1 KiB record; throughput is bounded by physical storage flush latency (~2.8 ms/fsync on this host).
- `FsyncPolicy::Interval { interval_ms: 10 }` (the default) amortizes `sync_data()` across concurrent appends in a 10 ms group-commit window.
- Sequential reads validate every record's CRC32 checksum on every read.
