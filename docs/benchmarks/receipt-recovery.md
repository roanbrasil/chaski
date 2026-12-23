# Synchronous HTTP receipt recovery

Revision 54cc2b2 on shared NVMe. Six fresh single-node runs with forced process termination after publication. Each produced 5,000 HTTP 202 responses and 5,000 matching receipts after restart. The five default runs also verified 5,000 audit entries each. Client total latency in milliseconds, nearest rank.

| Profile | Writer setting | Linger µs | P50 | P95 | P99 | P99.9 | Max |
|---|---|---:|---:|---:|---:|---:|---:|
| default | unset | 0 | 24.35 | 38.51 | 49.69 | 67.26 | 77.55 |
| lightweight | unset | 0 | 27.27 | 42.54 | 60.57 | 89.97 | 99.74 |
| default | 1 | 200 | 31.84 | 83.50 | 125.43 | 166.21 | 179.36 |
| default | 4 | 200 | 59.12 | 137.35 | 161.85 | 184.29 | 214.18 |
| default | 4 | 0 | 22.02 | 57.89 | 68.16 | 83.96 | 88.61 |
| default | 1 | 0 | 20.65 | 26.47 | 42.16 | 51.65 | 61.11 |

Set CHASKI_BIN to the release binary and TMPDIR to a directory on the SSD.

```sh
python3 tools/trace_write_slo.py trace.csv --profile default --count 5000 --rate 200 --clients 16 --payload 1024 --sync always --audit required --kill-after-publish --verify-audit --metrics trace.metrics
```

For explicit lanes add `--writers 1` or `--writers 4` and `--linger-us 0` or `--linger-us 200`. For lightweight omit verification and metrics. One run per configuration on a busy shared host cannot isolate the effect of batching. Keep existing defaults pending repeated trials on idle storage. This check does not simulate power loss or failover.

## Interleaved writes across eight streams

The previous single-stream test used one partition. Hashing a single stream
and partition selects one lane regardless of the configured number of writers.
Use eight single-partition streams to exercise contention. The lane mapping
is randomized per process and several streams can share one lane.

The updated writer groups interleaved records by stream and partition inside
a bounded window of up to 128 requests and 4 MiB of record data. A single
larger record goes alone. Each group waits for synchronous append before
its individual receipts are returned. Order is local to a partition.

Reproduce each run in a fresh process. Change the writer count in the order
1, 4, 4, 1 and use new filenames. Run the earlier server build with the same
new driver to obtain the baseline.

```sh
python3 tools/trace_write_slo.py sample.csv --streams 8 --count 5000 --clients 16 --rate 200 --writers 1 --linger-us 0 --sync always --audit required --kill-after-publish --verify-audit --metrics sample.metrics
python3 tools/check_write_slo.py sample.csv --expected 5000 --deadline-ms 100 --required 0.99
```

The 100 ms deadline at 99% is an illustrative diagnostic threshold. The
dispatch delay includes waiting for a free client worker. Percentiles of
the two stages cannot be added to obtain the total percentile.

| Trial | Writer lanes | P99 total ms | P99 dispatch ms | P99 HTTP ms | Within 100 ms |
|---|---:|---:|---:|---:|---:|
| a1 baseline | 1 | 1881.11 | 1799.71 | 150.58 | 0.12% |
| b4 baseline | 4 | 33.94 | 2.92 | 33.53 | 100.00% |
| c4 baseline | 4 | 362.27 | 261.74 | 121.54 | 95.80% |
| d1 baseline | 1 | 62183.64 | 61928.89 | 508.79 | 0.02% |
| e1 updated | 1 | 9089.95 | 8932.21 | 240.16 | 44.62% |
| f4 updated | 4 | 4756.30 | 4657.01 | 194.08 | 0.14% |
| g4 updated | 4 | 129.92 | 26.62 | 124.50 | 89.56% |
| h1 updated | 1 | 20787.43 | 20633.91 | 279.23 | 0.04% |

Each trial verified 5,000 receipts and 5,000 audit entries after process
termination. This shared host experienced substantial and variable I/O
pressure. The updated runs overlapped other work including compilation.
Treat the series as a recovery check under contention. A dedicated idle host,
repeated randomized comparisons and more stable load are needed before
attributing latency differences to the writer or changing defaults.
