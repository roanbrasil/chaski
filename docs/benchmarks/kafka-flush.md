# Kafka and Chaski on SSD storage

## Decision

Keep synchronous publishing for standalone streams that require durable receipts.
Keep enterprise deployment at pilot scope. The Kafka control shows a cost to
forcing log flushes. Interval sync, the default, is comparable to Kafka's
default and can acknowledge an event before its segment reaches stable storage.

## What Kafka does

[Kafka producer acknowledgments](https://kafka.apache.org/43/configuration/producer-configs/)
with `acks=all` wait for every in-sync replica. A common reference configuration
uses three replicas and [min.insync.replicas](https://kafka.apache.org/43/configuration/topic-configs/)
of two. With three in sync all three participate. With only one left, writes
requiring all in-sync replicas fail. This is separate from the controller quorum
and does not imply a disk sync on every replica before the acknowledgment.

[Kafka storage guidance](https://kafka.apache.org/43/operations/hardware-and-os/)
recommends isolating data I/O and generally leaving writeback to the OS.
Forced synchronization, dirty-page throttling, follower lag, request queues
and producer-side waiting can all contribute to tails. Kafka also batches by
partition. The producer's linger setting affects when batches leave the client.
Kafka's [monitoring guide](https://kafka.apache.org/43/operations/monitoring/)
separates queueing, local work and remote replication time. Hao et al. observed
variable SSD performance in [The Tail at Store, FAST 2016](https://www.usenix.org/conference/fast16/technical-sessions/presentation/hao).
That observation motivates measuring individual phases. It cannot identify the
cause of a specific stall on this host.

## Same guarantee, same disk

Both products at the same durability, with replication factor one for Kafka and
the [durability levels](../guides/runtime.md#durability-levels) of commit
bd7dde2 for Chaski. One partition, 1 KiB payloads, 16 clients, both logs on
the same Samsung 970 EVO Plus. Each value is one trial of 10 seconds, and all
trials accepted every event. The host was shared, so its load varied.

| Load | Guarantee | Chaski p50 ms | Chaski p99 ms | Kafka p50 ms | Kafka p99 ms |
|---|---|---|---|---|---|
| 120/s | Background sync (default of both) | 0.9, 1.0, 0.9, 0.9 | 5.7, 4.9, 4.1, 5.1 | 0.7, 0.5, 0.8, 0.5 | 5.1, 4.2, 3.7, 3.5 |
| 120/s | Every event synced | 1.8, 1.9, 1.7, 2.0 | 8.2, 8.0, 8.0, 7.8 | 3.4, 3.4, 3.4, 3.4 | 7.9, 12.1, 7.9, 10.0 |
| 120/s | Restricted profile, event and audit synced | 2.6, 2.4 | 9.6, 9.7 | none | none |
| 480/s | Background sync (default of both) | 0.8, 0.9, 0.8, 0.7 | 5.4, 7.3, 6.2, 7.9 | 0.4, 0.2, 0.4, 0.2 | 6.2, 3.1, 7.2, 3.0 |
| 480/s | Every event synced | 2.0, 1.9, 1.8, 1.8 | 9.7, 13.5, 8.9, 9.3 | 14.6, 13.6, 13.9, 13.5 | 31.9, 118.6, 30.4, 34.9 |
| 480/s | Restricted profile, event and audit synced | 2.6, 2.4 | 14.5, 13.6 | none | none |

- With every event synced, Chaski had the shorter median in every trial. At
  480/s it was about seven times shorter, and the tail was shorter too.
- At the default, Kafka had the shorter median, by 0.1 to 0.7 ms. The tails
  overlap.
- Kafka ran without authentication or audit, and through a persistent client.
  Chaski checked a stream grant, wrote an audit entry and served one new HTTP
  connection per event.
- Commit c25145e could not keep up with 480 synced events per second during an
  earlier session on this disk. It synced twice per event, and the disk was
  also slower then. Do not compare numbers between sessions.
- Kafka used its default log settings. `log.preallocate`, which also reserves
  file space, was not tested.

These trials say nothing about maximum throughput, large consumer fleets or
replication. Kafka has the longer record there, and Chaski's cluster mode is
experimental.

Reproduce it with `tools/paired_ssd.py`, on a disk that no other process uses.

## Earlier experiment

These runs predate the durability levels. Chaski then synced an audit entry and
a deduplication receipt for every event, even with interval sync.

Each row represents 1,800 scheduled attempts at 120/s for 15 seconds. One
partition, unique keys or IDs, 1 KiB application data, loopback, AMD64,
shared Linux host, ext4 on a Viper VP4300L NVMe SSD. Each series ran in
A-B-B-A order. The acceptance example requires 99.9% within 100 ms from
scheduled arrival. One late attempt is acceptable per row. The last column
counts consecutive deadline misses in arrival order.

Kafka 4.3.1 used one combined broker/controller, replication factor one,
a persistent asynchronous confluent-kafka 2.16.2 producer with idempotence,
`acks=all`, `linger.ms=0`, plaintext and no authorization. Each series warmed
up on a separate topic. A left flush settings unchanged. B set the topic
threshold to one record. A broker can still append multiple records together.
The test killed the broker after all four trials and verified every offset,
key and value after restarting the same container. The CSV encodes successful
delivery callbacks as 202 and offset plus one for compatibility with the scorer.

Chaski used a fresh release server per trial, restricted HTTP with stream
grants, JSON encoding, 16 client workers, audit enabled, two segment writers
and a Samsung 970 EVO Plus NVMe SSD for metadata. The client opens HTTP
connections per request. A uses periodic segment sync. B requires sync on
publication. The restart after each run followed a forced process kill after
all responses and a metrics scrape. Every recovered sequence, ID and payload
matched its receipt. Process termination preserves the OS page cache.
Neither test establishes power-loss survival or multi-machine availability.

The different client protocols, concurrency, warmup, metadata, access controls
and background load preclude ranking broker engines. The comparison is most
useful within each product. These are short trials before the new handler
instrumentation. No production capacity or long-duration claim follows.

| Series | Trial | Segment policy | Within 100 ms | p99 ms | p99.9 ms | Max ms | Consecutive misses |
|---|---|---|---:|---:|---:|---:|---:|
| kafka01 | a1 | background | 1800 | 8.96 | 18.78 | 22.23 | 0 |
| kafka01 | b1 | flush.messages=1 | 1800 | 20.67 | 28.69 | 31.74 | 0 |
| kafka01 | b2 | flush.messages=1 | 1800 | 11.92 | 16.34 | 16.75 | 0 |
| kafka01 | a2 | background | 1800 | 9.18 | 18.36 | 24.70 | 0 |
| ka-ch | a1 | interval | 1800 | 30.08 | 47.34 | 47.95 | 0 |
| ka-ch | b1 | always | 1794 | 73.81 | 108.11 | 116.86 | 4 |
| ka-ch | b2 | always | 1751 | 152.53 | 177.70 | 177.75 | 49 |
| ka-ch | a2 | interval | 1623 | 881.50 | 974.60 | 974.65 | 177 |
| kafka02 | a1 | background | 1800 | 12.81 | 28.09 | 33.33 | 0 |
| kafka02 | b1 | flush.messages=1 | 1757 | 118.48 | 145.66 | 153.16 | 11 |
| kafka02 | b2 | flush.messages=1 | 1781 | 106.89 | 190.36 | 191.38 | 19 |
| kafka02 | a2 | background | 1800 | 17.61 | 34.43 | 42.02 | 0 |

Across the two Kafka series, 62 of 7,200 attempts exceeded the deadline
with forced flushing and none did with background flushing. The second
Chaski interval run missed 177 consecutive deadlines. Its p99 client
dispatch lag was 748.20 ms. In synchronous run B2, the p99 call took 134.55 ms
while no measured segment sync or metadata commit exceeded 50 ms. Separate
aggregate histograms cannot prove which request experienced a given delay.

## Reproduction

Run on a disposable SSD host. Use an existing local Apache Kafka image and
a directory writable by the image user and visible to the Docker daemon.
The harness never pulls an image. It creates a fresh directory and container
and publishes a random host port on loopback. Install confluent-kafka in the
benchmark environment. Set DATA_SSD and META_SSD to scratch directories on
distinct SSDs and CHASKI_BIN to the release server. Run the Kafka command again
with a new output directory after the Chaski runs.

```sh
out=$(mktemp -d)
python3 tools/trace_kafka_flush.py --ssd "$DATA_SSD" --output "$out/kafka01" \
  --image apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837
for trial in a1 b1 b2 a2; do
  sync=interval
  case "$trial" in b*) sync=always ;; esac
  TMPDIR="$DATA_SSD" python3 tools/trace_write_slo.py --profile default \
    --writers 2 --metadata-parent "$META_SSD" --rate 120 --count 1800 \
    --sync "$sync" --kill-after-publish --metrics "$out/$trial.prom" \
    "$out/$trial.csv" || exit 1
done
python3 tools/check_write_slo.py --expected 1800 --deadline-ms 100 \
  --required .999 "$out"/*.csv "$out"/kafka01/*.csv
```

## Locate the delay before tuning

The default server exports `chaski_http_publish_duration_microseconds`
at the protected metrics endpoint. The trace tool saves it alongside the
existing storage histograms with `--metrics`. Fixed stage names keep stream
names, payloads and tenant identifiers out of labels.

| Stage | What the clock includes |
|---|---|
| handler | HTTP publish handler entry through construction of its return value |
| validation | Caller permission check, envelope preparation, admission policy and sealed-event validation |
| broker | Ingress permit acquisition and broker publication, including receipt work |
| extensions | Post-publication routing and extension dispatch for new events |

The handler starts after middleware and JSON extraction and ends before network
response delivery. Failed attempts contribute to stages they enter. Deduplicated
events skip extensions. The handler contains the other stages. Do not add their
percentiles or subtract them to estimate network latency. Use independent
histograms for time windows and sampled request spans for causal attribution.
For instance, evaluate this query during a load test.

```promql
histogram_quantile(0.99, sum by (stage, le) (
  rate(chaski_http_publish_duration_microseconds_bucket[5m])
)) / 1000
```

## Production acceptance sequence

1. Establish the contract per stream. For standalone durable streams, keep
   synchronous publication and a stable producer ID per logical event.
   For agent actions, persist an effect identifier in the destination system.
   Reconcile uncertain outcomes before retrying irreversible work.
2. Measure on dedicated SSDs. Separate data, metadata and host build traffic.
   Track device queue depth, writeback stalls and free space on each device.
   Run fixed-rate and burst trials with the actual mix of sizes, encryption
   and consumer traffic. Compare persistent connections against the current
   client before moving work between server threads.
3. If the broker stage dominates, separate partition lock wait, append,
   device sync and receipt commit. Test bounded producer batches with
   individual idempotency keys and receipts. Reject overload explicitly
   and count refusals against the deadline. Preserve authorization, schema
   validation and audit on every item. Re-run full-volume and replay tests.
4. If extensions dominate, persist pending delivery before acknowledging work
   and test crash recovery with an idempotent sink. Do not replace delivery
   with untracked background tasks. Keep policy checks before publication.
5. For high availability, replicate stream configuration, authorization
   changes, producer deduplication, cursors, ACK receipts and routing decisions
   alongside the log. Fence an old leader and refuse writes without quorum.
   Prove catch-up from a snapshot and bounded log retention. Run a three-host
   loss-of-majority test on independent SSD nodes, verify acknowledged event
   IDs, and compare recovery time and data loss to signed-off service objectives.
6. Complete a restore on a clean host with revocation reconciliation. Exercise
   certificate rotation, alert delivery, live model migration and rollback.
   Verify the exact deployed image digest, SBOM and signed provenance. Keep
   these as separate release checks in the [enterprise guide](../guides/enterprise-readiness.md).

## Follow-up on the authorization path

A first instrumented trial at 240/s recorded 1,148 validation times over
50 ms, versus 12 in the broker stage, across 3,600 synchronous writes.
The handler includes the authorization decision and its ordered audit
append. A second build added independent process-wide counters for
`chaski_security_audit_lock_acquisitions_total`,
`chaski_security_audit_lock_wait_microseconds_total`,
`chaski_security_audit_append_microseconds_total` and
`chaski_security_audit_append_failures_total`. Alert on any failure increase.
These counters expose no event values. The append clock includes lock wait.
Use differences across a completed run without restarts or unrelated traffic.
In-flight operations can span scrapes. This instrumentation does not change
how the broker handles an audit persistence error.

| Scheduled/s | Events | Within 100 ms | Client p99 ms | Mean handler ms | Mean validation ms | Mean audit wait ms | Mean broker ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 120 | 1,800 | 1,800 | 17.47 | 5.96 | 1.79 | 0.04 | 4.15 |
| 240 | 3,600 | 3,600 | 25.50 | 7.33 | 2.74 | 0.62 | 4.57 |
| 480 | 4,800 | 71 | 8,290.18 | 58.15 | 45.71 | 42.21 | 12.42 |
| 480, repeated | 4,800 | 555 | 1,756.28 | 36.67 | 30.31 | 27.87 | 6.35 |

Use the same Chaski command above with `--sync always --verify-audit` and
the indicated rate and count. All 15,000 receipts and 15,000 stored audit
entries passed the restart checks, with no reported append errors. The
audit test verifies the chain and a minimum count. It does not prove
one-to-one business correspondence or detect truncation without an
independent checkpoint. The first 480/s run overlapped compilation. The
repeat ran after compilation on a shared host. The client p99 includes
waiting for an available worker. In the repeat, dispatch lag p99 was
1,721.24 ms and call p99 was 69.91 ms.

### First implementation priority

In `AuditChain::link_and_store` the chain mutex spans the awaited broker
publication. With 480/s offered, lock wait alone accounted for roughly
73–76% of mean handler time. Keep the existing order and per-decision evidence.
Prototype one bounded writer that drains pending audit entries in arrival order
and commits a contiguous batch before resolving individual waiters. A task
that just moves the current serial loop onto another thread would leave its
service rate unchanged. Reserve capacity before costly work. In a required
audit mode, return an explicit retryable failure if durable logging cannot
complete. Current append failures are logged and counted. Treat that as an
open requirement for regulated workloads.

Require tests for concurrent decisions, partial batch writes, a full disk,
timeouts, restarts between commit and response, and an unavailable audit store.
Reconcile each decision against its receipt and a stored checkpoint. Compare
the same arrival schedule with and without batching and report both the
offered-load deadline fraction and the cost of recovering failed batches.
Do not enable this design by default without those results.
