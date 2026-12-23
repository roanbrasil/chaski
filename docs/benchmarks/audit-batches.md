# Durable audit batches and standalone broker trials

## Engineering evidence

This is a targeted reading of published systems papers. Searches combined logging,
group commit, queueing delay, page cache, Kafka, shared logs, partial partitions
and end-to-end latency. The selection favors primary papers with experiments or
protocols that suggest a testable change. It is neither an exhaustive review nor
a claim that their speedups transfer to this broker.

| Evidence | Decision and check |
|---|---|
| [Aether, PVLDB 2010](https://vldb.org/pvldb/vol3/R61.pdf) studies lock contention around log I/O and group commit. | Keep the chain ordered. Let one writer collect concurrent requests and pay a durability barrier per contiguous batch. Measure wait per record and records per batch separately. |
| [Breakwater, OSDI 2020](https://www.usenix.org/conference/osdi20/presentation/cho) uses server queue delay to issue credits. | Limit outstanding work now. A fixed high-water mark is only a baseline. Test delay-based admission against bursts before adopting a controller. |
| [Application Buffer-Cache Management, LISA 2007](https://www.usenix.org/legacy/event/lisa07/tech/full_papers/plonka/plonka_html/index.html) evaluates application hints and readahead. | Compare replay with and without competing writes. Measure dirty bytes, writeback stalls and page faults before testing hints. Keep normal caching enabled for this trial. |
| [The Tail at Store, FAST 2016](https://www.usenix.org/conference/fast16/technical-sessions/presentation/hao) documents variability in deployed storage. | Compare shared and physically isolated metadata. Record p99.9 and runs of late requests. Device variability alone cannot explain a particular stall. |
| [Efficient topic partitioning of Apache Kafka](https://www.sciencedirect.com/science/article/pii/S0167739X23004892) evaluates a real Kafka cluster and considers replication latency, throughput and OS load. | Hold partitions fixed in the initial test. Sweep partition counts and key skew independently in cluster trials. |
| [Scalog, NSDI 2020](https://www.usenix.org/conference/nsdi20/presentation/ding) separates scalable storage from ordering. | Preserve sequential writes per partition. Test independent partitions before introducing a global sequencer. A single evidence chain still needs one ordering authority. |
| [Raft, ATC 2014](https://www.usenix.org/conference/atc14/technical-sessions/presentation/ongaro) covers replicated state machines. [Alfatafta et al., OSDI 2020](https://www.usenix.org/conference/osdi20/presentation/alfatafta) evaluate partial network partitions including Kafka. | Test asymmetric reachability, loss of majority, leader changes and snapshot catch-up on independent SSD hosts. A local queue cannot ensure distributed order. |
| [The Mystery Machine, OSDI 2014](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/chow) derives critical paths from observations. | Separate scheduled arrival, client dispatch, authorization, log and metadata commit. Nested timers overlap. Never sum their percentiles. |

For agent workloads, store the decision independently of model latency. An
authorization to run a tool does not establish that it ran. Use independent
execution receipts for side effects. Large contexts should also be tested with
realistic content, references and encryption. Repeated ASCII here measures size
without model calls.

## Audit contract

One live security manager per standalone broker owns the audit chain. Its first
submission starts a Tokio task. A 256-slot channel refuses new work at 224 queued
entries under serial admission. Concurrent senders can consume some headroom.
The hard channel limit still applies. The seven string fields together must fit
65,536 bytes before escaping. A batch drains up to 64 queued requests without
intentional delay. The task links entries in receive order and appends individual
records in one partition. It uses fresh internal IDs without creating client
deduplication receipts for audit records. Business publications retain their own
deduplication checks. The log checks capacity and synchronizes before the writer
replies to each waiter. Cancellation after admission does not withdraw evidence
while the broker is running.

Failed batches abandon the speculative tip. The next attempt reads the stored
tip, checking its offset and digest. Run full verification independently after
recovery. An interrupted batch may leave a complete prefix. These records show
authorization decisions, not atomic business effects. Preserve an independent
tip checkpoint to detect tail loss. Quorum mode calls the proposal path, but
concurrent chain writers across nodes have no demonstrated fencing guarantee.

For audited authorizations a missing receipt prevents an allow. Explicit denials
remain denials. HTTP maps authorization storage errors to 503 and gRPC to
UNAVAILABLE. Back off with jitter and reuse the business ID on retry. This change
does not make every administrative mutation atomic with its audit record.
Open anonymous mode and lightweight mode are outside the regulated scope.

Legacy Prometheus lock counters now count dequeued entries and queue wait in
microseconds. Start a new baseline at rollout. Divide the increase in
`chaski_security_audit_lock_acquisitions_total` by the increase in
`chaski_security_audit_batches_total` for mean batch size. Alert on increases in
`chaski_security_audit_refused_total` and `chaski_security_audit_append_failures_total`.
Refusals also count as failed attempts.

## Before and after on two SSDs

Same [standalone protocol](kafka-flush.md), 4,800 arrivals per trial, 480/s,
16 workers, 1 KiB, two segment lanes, sync always. Viper data and Samsung
metadata on a shared host. A is a18ec37. B uses the batched writer. Verification
after process kill matched all 19,200 receipts and checked 19,200 chain entries.

| Trial | Mean audit wait ms | Timely within 100 ms | Scheduled p99 ms | Call p99 ms |
|---|---:|---:|---:|---:|
| A1 | 35.26 | 439 | 4275.61 | 84.26 |
| B1 | 3.04 | 4258 | 374.87 | 42.98 |
| B2 | 4.98 | 4097 | 1210.45 | 70.21 |
| A2 | 25.78 | 2222 | 772.78 | 66.43 |

B1 wrote 2,138 batches and B2 wrote 2,212. Neither reported a refusal or
append failure. Both improved the fraction on time. B2 had worse scheduled p99
than A2. All missed the illustrative 99.9% deadline. This comparison changes
both grouping and the audit metadata path. It cannot isolate their effects.

## Paired workload

Run from the checkout with the pinned Kafka image already present in Docker,
confluent-kafka installed and CHASKI_BIN pointing at a release executable.

```sh
python3 tools/paired_ssd.py --ssd "$DATA_SSD" --output "$NEW_DIR" serial normal busy context burst
```

Each system runs A-B-B-A. A uses background Kafka writeback or Chaski interval
sync for the business log. B uses Kafka flush.messages=1 or Chaski always.
These settings are approximate counterparts. Kafka uses one combined controller
and broker, replication factor one, acks=all, idempotence and zero linger.
Chaski uses the restricted HTTP path with audit and two segment lanes, with
metadata on the same SSD as data. Both use one partition and identical scheduled
arrival rates, application data sizes and outstanding record ceilings. The
Kafka client multiplexes requests. HTTP uses a worker pool. Kafka uses a
container and plaintext loopback with no equivalent audit. Chaski uses a host
process. Kafka restarts after each four-trial series and Chaski after each
trial. Both check recovered identifiers, positions and payloads. The benchmark
includes backlog and counts every arrival. A verification failure interrupts
the run. Process kill leaves the OS page cache alive.

### Interpretation and next gates

The serial case uses 60/s and one outstanding request for five seconds.
Normal and busy use 120/s and 480/s respectively with 16 outstanding for ten
seconds. Context uses 120/s with 16 outstanding for five seconds. Burst
uses 960/s with 64 outstanding for five seconds. Context carries 64 KiB.
The other cases carry 1 KiB. Burst is a short sustained overload trial.

Recompute from all raw CSVs with the command below. The report shows each
repeat separately. A candidate must meet the 99.9% deadline in both trials,
deliver every arrival, beat the other broker's best p99 and p99.9 in its
worst repeat, and match or exceed its best timely fraction. These conservative
engineering criteria were selected during the run. A nonzero exit indicates
a missing or failing comparison. This gate is descriptive. Two repeats cannot
establish statistical superiority. At 300 samples p99.9 is the observed maximum.

```sh
python3 tools/score_paired_ssd.py "$NEW_DIR" serial normal busy context burst
```

A complete qualification should align authentication, audit, producer batching,
network placement, process restart timing and client implementations. Repeat on
reserved hosts with recorded firmware, CPU load and device pressure. Measure
consumer lag and recovery in addition to producer receipts. Add multiple
partitions, skewed keys, compressed and encrypted payloads, concurrent replay,
retention, disk exhaustion, network degradation and sustained traffic. Compare
three independent replicas only after stream state, idempotency, offsets,
authorization, schemas and audit ordering survive leader replacement. Reject
any minority confirmation. Validate remote snapshot installation and restore
onto a clean host against a separately retained record of acknowledged IDs.

| Case | Policy | Chaski p99 ms | Kafka p99 ms | Chaski timely | Kafka timely | Chaski gate |
|---|---|---:|---:|---:|---:|---|
| serial | background | 11.61 / 24.67 | 7.57 / 3.75 | 600/600 | 600/600 | no clear lead |
| serial | forced | 492.60 / 15.47 | 54.09 / 91.78 | 553/600 | 597/600 | deadline missed |
| normal | background | 27.80 / 45.92 | 15.80 / 3.68 | 2394/2400 | 2400/2400 | deadline missed |
| normal | forced | 18.25 / 1067.05 | 65.71 / 9.04 | 2126/2400 | 2394/2400 | deadline missed |
| busy | background | 26.88 / 22.27 | 4.45 / 7.39 | 9600/9600 | 9600/9600 | no clear lead |
| busy | forced | 1566.75 / 748.26 | 30.19 / 906.63 | 6581/9600 | 8912/9600 | deadline missed |
| context | background | 13.40 / 17.06 | 5.42 / 4.95 | 1200/1200 | 1200/1200 | no clear lead |
| context | forced | 832.92 / 673.34 | 15.43 / 10.02 | 996/1200 | 1200/1200 | deadline missed |
| burst | background | 109.79 / 117.39 | 15.02 / 12.66 | 9425/9600 | 9600/9600 | deadline missed |
| burst | forced | 527.50 / 119.59 | 36.08 / 44.26 | 9207/9600 | 9600/9600 | deadline missed |

The prototype ran before the final changes for gRPC and secondary ingest
authorization and sorting verification pages by offset. Both comparisons
used the same batched HTTP audit path. These are not results for Gemini's
separate writer at 5918d83. All 46,800 records per system were accepted and
reconciled. Chaski met the deadline in 9 of 20 trials and Kafka in 17 of 20.
No case passed the comparative gate. In the first busy forced run Chaski
averaged 28.09 ms in the handler, including 12.61 ms validating and 15.47 ms
in the broker. Mean audit wait was 5.87 ms. At 480/s with 16 slots, the
sustainable average time per client slot must be below 33.33 ms to leave
headroom. A stall can quickly queue arrivals behind all workers.

Prioritize separately timing scheduling delay, barrier time and metadata
commit per batch, then compare a persistent HTTP client and a matched Kafka
audit workload. Test each change independently with the same durability.
Do not count faster receipts obtained by relaxing sync as a win.
