# Write queue, replication and matcher trials

## Recommended trial

Start with a dedicated test volume, CHASKI_MAX_INFLIGHT_PUBLISH=16 and CHASKI_SEGMENT_WRITERS=2. Leave the other switches unset for the first trial. Restore the previous process configuration to disable the new standalone policies. No new policy is on by default.

The normal standalone publish path sends synchronous records to bounded writer threads when configured. A stream partition maps to one lane. Each lane holds at most 128 pending requests, with senders waiting upstream if full. Limit ingress and payload sizes separately. Adjacent same-partition records already available are batched up to 64 records and 4 MiB of key, header and payload bytes. A single larger record is handled alone. The segment sync completes before individual sequences are returned to the broker. Metadata commits follow. An append error stops the affected lane until restart. Investigate and reconcile uncertain writes before retrying. This preserves the existing gap between a durable append and its deduplication receipt. It provides no atomic transaction across the two volumes. Segment lanes do not apply to scheduled promotions, Raft or interval-sync streams.

| Option | Meaning |
|---|---|
| CHASKI_SEGMENT_WRITERS | 1–16 dedicated threads for standalone synchronous appends |
| CHASKI_QUEUE_TARGET_US | Positive metadata publish wait budget. Requires the hard cap. Mutually exclusive with CHASKI_PUBLISH_TARGET_MS |
| CHASKI_COMMIT_LINGER_US | Optional ceiling of 0–1000 microseconds, strictly below the queue target if set |

The queue histogram measures metadata submission through batch formation, including any collection delay. The controller counts over-budget publish enqueues per 32 completed admission permits. Two misses halve the active cap down to half the hard limit. A saturated window without misses adds one. Sampling is per writer and windows may overlap outstanding work. Consumer ACKs contribute to the histogram but do not increment the controller's miss counter. This is inspired by [Breakwater](https://www.usenix.org/conference/osdi20/presentation/cho). It does not implement its distributed credit protocol.

Metadata collection starts only after a successful multi-operation commit and only for an initially lone publish. The requested sleep is capped at one sixteenth of the previous transaction time minus elapsed queue age, subject to the configured ceiling. Scheduler granularity may increase actual delay. See [PostgreSQL group commit settings](https://www.postgresql.org/docs/current/runtime-config-wal.html). Timers for queue, writer, commit and ACK overlap. Do not sum them.

## Measurements

[Raw runs](results/writers-abba.txt) use the same release executable, synchronous JSON publication, 16 HTTP clients, 1,024 characters of payload plus envelope per request and 1,000 writes per trial. The sequence set was checked after each trial. Run order within each volume was off, two lanes, two lanes, off. Volume order was /tmp, /mnt/flamengo/tmp, /mnt/flamengo/tmp, /tmp. The first line of each block tests hard-cap rejection and retry separately. Result fields are (lanes, service target ms, queue target us, linger us), successful writes/s, retries, p95, p99, maximum ms and metrics. All 16 measured trials had zero retries. Builds and other workload shared this host.

| Volume | Lanes | Median writes/s | Median per-run p99 ms | Worst ms | Median metadata commits/1,000 |
|---|---:|---:|---:|---:|---:|
| Local | off | 244.5 | 124.81 | 209.96 | 974 |
| Local | 2 | 781 | 41.67 | 70.44 | 277.5 |
| Shared | off | 182.5 | 281.61 | 519.59 | 967.5 |
| Shared | 2 | 688.5 | 52.24 | 74.98 | 262 |

Separate exploratory queue and linger trials showed mixed results. Without segment lanes a 500 us queue target and 100 us linger reached 1,671 ms p99 on the shared device. Use the segment-only trial as a starting point. These are closed-loop results. Verify fixed-rate arrivals, queue-age tails, refusal rates and cold restart before choosing a production setting.

```sh
cargo build --locked --release -p chaski-server
export CHASKI_BIN="$PWD/target/release/chaski-server" PYTHONPATH="$PWD/sdks/python"
CHASKI_WRITER_TRIAL=1 python3 tools/check_publish_pressure.py
CHASKI_QUEUE_TRIAL=1 CHASKI_BENCH_WRITERS=2 python3 tools/check_publish_pressure.py
cargo run --locked --release -p chaski-log --example durable_soak
```

The storage-only soak wrote two million 1 KiB records in 31,250 batches of 64 with always-sync in 141.19 seconds. Batch p50, p95, p99, p99.9 and maximum were 3.179, 7.495, 11.785, 19.478 and 70.344 ms. Full payloads and sequences matched after reopen. This test bypasses admission, HTTP, Raft and consumer ACKs. Allow at least 3 GiB of free temporary storage.

A separate Linux probe attempted linked write and data-sync operations. Queue initialization returned EPERM on this host, so there is no io_uring performance result. Before adding a backend, verify full-length completion of the write and successful sync completion, handle cancellation, retain buffers through completion and test power loss. See [Linux linked requests](https://man7.org/linux/man-pages/man7/io_uring_linked_requests.7.html).

## Experimental replicated data plane

Rust embedders can call chaski_server::spawn_quorum_server or chaski_core::Broker::open_quorum with two or more remote peers and a dedicated directory. Existing CLI and spawn_server_with_cluster behavior remains unchanged. Keep internal Raft RPCs isolated on a trusted network. The experimental server uses a separate quorum-server-v1 subtree. Never switch an existing data directory to this profile to migrate messages.

```mermaid
flowchart LR
  HTTP[HTTP or gRPC] --> Gate[Admission and schema checks]
  Gate --> Choice{Profile}
  Choice -->|Standalone| Lanes[Optional segment writers]
  Lanes --> Sync[Local segment sync]
  Choice -->|Quorum| Log[Raft journal and majority]
  Log --> Applied[Applied segment on leader]
  Log --> Followers[Applied peer segments]
  Applied --> Receipt[Local deduplication receipt]
  Sync --> Receipt
  Receipt --> Reply[Producer response]
```

Provision matching stream definitions on every node. Explicitly elect a leader. New immediate writes enter Raft before a successful response. Isolated leaders cannot fall back to local publication. A timeout or failed quorum can leave an uncommitted proposal that a later leader might commit. Reconcile ambiguous results. Streams, schemas, authorizations, consumer cursors, deduplication and ACK receipts remain node-local. Reads can lag. Failover does not preserve cross-node exactly-once semantics. No live retention, key compaction, partition resizing, deletion, scheduled delivery, sealed streams or split metadata in this profile.

RaftNode::checkpoint atomically repacks up to 256 applied journal commands per call into binary snapshot pages in redb, preserving term, index and batch boundaries. Run during quiet periods since the node lock is held. Restart restores the prefix, reads the remaining journal and verifies applied records. Back up the directory before first use. Older readers cannot recover a compacted journal. This local format retains history for lagging peers. It does not bound memory, transfer InstallSnapshot RPCs or reclaim all historical bytes. See [Raft section 7](https://raft.github.io/raft.pdf). Three physical failure domains and power-cut testing remain outstanding.

## Versioned vector migration

Preview and native delivery accept an optional embeddings object inside the preview request. Omission retains hash-cosine-256-v1, including the existing serialized fingerprint. With a single subscription for geo the object can be

```json
{"model":"example/geo","revision":"r2","query":[1,0],"interests":{"geo":[1,0]}}
```

Supply one normalized vector per unique agent in the same space as the query. Squared norm must be within 0.99–1.01 and dimensions within 2–4,096, subject to transport body limits. The caller generates vectors and attests model identity. Chaski cannot prove a supplied vector came from that model. Preview with Chaski-Matcher set to external-cosine-v1:example/geo:r2:2 to reject mismatched revisions. Existing attribute, registry and authorization checks still apply.

Keep both encoders available, preview old and new revisions on the same samples, compare candidate additions and omissions, cut over new event IDs only after acceptance and retain original inputs for retries. Roll back new IDs to the previous revision if drift exceeds policy. [Qdrant migration guidance](https://qdrant.tech/documentation/tutorials-operations/embedding-model-migration/) motivates the parallel window. The included integration test uses synthetic vectors and checks cache isolation, invalid dimensions, live cutover and replay. It makes no claim about a real model's recall.

## Local scheduled write trials

The AMD64 release binary included the OpenAPI parameter correction on top of
`a6300f2`. Each run used one empty single-partition stream, restricted
loopback HTTP, a producer grant, synchronous writes, 16 clients, a 1 KiB ASCII
payload inside JSON and two segment writers. The schedule advances even if
previous calls are still outstanding. Each included run checked every receipt,
ID and payload after restart. The candidate objective is 99.9% of scheduled
writes in 100 ms. The runs below last 30 or 60 seconds. These are exploratory
measurements on a shared host.

Use a machine with SSD storage for performance acceptance. Exclude the
microSD-backed Raspberry Pi from testing. RAM-backed trials are diagnostic
controls only. Before each run, check both scratch directories with
`findmnt -T` and identify their physical devices with
`lsblk -o NAME,PKNAME,MODEL,ROTA,TRAN,SIZE`. Record host contention and
free space. Two directories on one SSD do not establish device isolation.

On the local benchmark host, the data scratch directory mapped to a Viper
VP4300L 2 TB NVMe SSD (ext4). Combined storage placed metadata there too.
The split layout used a Samsung SSD 970 EVO Plus 2 TB (NVMe, ext4) for
metadata. Both drives shared the host with other workloads. The RAM control used an
isolated container with tmpfs and a different client environment. It provides
no power-loss durability. Timing starts at the scheduled arrival. Dispatch
lag measures client-side waiting. Call time includes HTTP and serialization.
Each column reports its own percentile in milliseconds.

| Trace | Profile | Storage | Writes/s offered | Within 100 ms | p99 | Max | Dispatch p99 | Call p99 |
|---|---|---|---:|---:|---:|---:|---:|---:|
| lanes63default | default | Combined | 120 | 6220/7200 | 735.39 | 825.28 | 601.08 | 385.19 |
| lanes63lightweight | lightweight | Combined | 120 | 6186/7200 | 935.27 | 1152.60 | 801.95 | 337.31 |
| measure63-120 | default | Combined | 120 | 2662/3600 | 1559.28 | 1655.86 | 1425.98 | 839.21 |
| measure63-60 | default | Combined | 60 | 1726/1800 | 412.06 | 578.67 | 145.41 | 408.22 |
| ram63 | default | RAM control | 120 | 3600/3600 | 3.48 | 10.21 | 1.12 | 2.94 |
| quiet63-split | default | Split | 120 | 3600/3600 | 17.56 | 43.72 | 2.69 | 16.78 |
| quiet63-same | default | Combined | 120 | 3252/3600 | 703.25 | 802.69 | 569.93 | 190.04 |
| sep63blightweight | lightweight | Split | 120 | 7200/7200 | 17.44 | 42.77 | 2.73 | 16.98 |
| sep63bdefault | default | Split | 120 | 7075/7200 | 437.95 | 901.19 | 304.63 | 31.91 |

All included runs accepted every attempt. Two early trials used a checker
that assumed timestamp order equaled sequence order. A third requested
server metrics on lightweight. These runs failed before reconciliation and
are excluded. The corrected checker matches the receipt sequence within
each history page. During the 120/s combined trial measure63-120, five
process-wide fsync samples and two metadata commit samples exceeded 250 ms.
The histograms include internal writes and may overlap. They cannot attribute
a specific slow request to a particular operation.

Reproduce with the [scheduled write tool](../guides/enterprise-readiness.md#automated-checks).
Alternate the volume layouts and repeat on dedicated hardware before selecting
a configuration. Include sustained peak traffic and independent failure domains.
These trials provide no guarantee about consumer completion, application side
effects or recovery after physical power loss.

### Adaptive metadata commit wait

The default profile used the same release server, restricted authentication,
two segment writers and split storage for all four trials. Each run scheduled
3,600 synchronous writes over 30 seconds. A disabled the optional metadata
collection delay. B allowed up to 200 microseconds after a successful grouped
commit. The delay depends on prior commit duration and queue age. It is not
a fixed sleep. The first run overlapped a local build on this shared host.

A timely response is HTTP 202 within 100 ms of the planned arrival.
The last column counts consecutive late or failed attempts in scheduled
order. All latency percentiles use accepted requests. Commit counts include
internal writes. A count alone cannot identify the cause of a stall.

| Trial | Wait cap (µs) | Metadata commits | Timely | p99 (ms) | p99.9 (ms) | Max (ms) | Longest miss streak |
|---|---:|---:|---:|---:|---:|---:|---:|
| A1 | 0 | 7037 | 3425 | 504.88 | 678.21 | 691.63 | 113 |
| B1 | 200 | 7109 | 3455 | 777.47 | 1011.19 | 1026.13 | 145 |
| B2 | 200 | 7168 | 3600 | 16.49 | 34.31 | 37.50 | 0 |
| A2 | 0 | 7190 | 3600 | 15.20 | 27.72 | 34.40 | 0 |

All 14,400 receipts matched after restart. Each configuration met the
99.9% objective once and missed it once. Neither latency nor commit counts
show a consistent benefit from enabling the wait. Keep the default at zero.
Repeat on a dedicated host and capture device and process timing before
attributing the long pauses to metadata commits.

To repeat, set `CHASKI_BIN` to the release server and set `TMPDIR` and
`META_PARENT` to scratch directories on separate volumes. Run from the repository root and use a new output
directory for each repetition. The scorer exits nonzero
when any trial misses the example deadline objective.

```sh
out=$(mktemp -d) || exit 1
for trial in a1 b1 b2 a2; do
  wait_us=0
  case "$trial" in b*) wait_us=200 ;; esac
  python3 tools/trace_write_slo.py --writers 2 --rate 120 --count 3600 \
    --metadata-parent "$META_PARENT" --linger-us "$wait_us" \
    --metrics "$out/$trial.prom" "$out/$trial.csv" || exit 1
done
python3 tools/check_write_slo.py --expected 3600 --deadline-ms 100 \
  --required .999 "$out"/*.csv
```
