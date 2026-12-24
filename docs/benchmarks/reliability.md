# Durable delivery and latency experiments

See [segment batching, queue controls, replicated publication and vector migration](queue-and-replication.md).
## Operator decisions

Keep fixed concurrency as the baseline. Measure elapsed time through the final ACK, including rejected attempts, backoff and timeouts. A low p99 for accepted attempts can hide starvation. Keep synchronous durability in all storage trials. Do not infer a production SLO from these single-host samples.

### Admission

Set CHASKI_MAX_INFLIGHT_PUBLISH to a positive hard limit. Optionally add CHASKI_PUBLISH_TARGET_MS for an experimental HTTP and gRPC controller. Each window counts 32 completed permit lifetimes, including cancellations. Two or more above target halve capacity down to half the configured maximum rounded up. A saturated window without overruns adds one up to the cap. A FIFO semaphore gates writers inside the hard limit. Existing writers finish. Only arrivals exceeding the hard cap are refused. Observe chaski_publish_limit and chaski_publish_refused_total when adaptive mode is active. Retry HTTP 429 or gRPC resource exhaustion with the original event ID, bounded backoff and jitter. Disable adaptation by unsetting the target. Never count refusals as completed operations.

[Breakwater, OSDI 2020](https://www.usenix.org/conference/osdi20/presentation/cho) uses queue delay and server credits. Chaski measures service time, which also includes disk stalls. The thresholds here are experimental. A 5 ms target with 16 HTTP writers and an initial floor of one produced 2,268 and 2,633 refused attempts per 1,000 successful writes, with retry-inclusive p99 of 1,335 and 1,456 ms. That failure motivated the higher floor. Run tools/check_publish_pressure.py with CHASKI_BIN pointing to a release executable. Columns after the contention check are target, successes/s, refusals, p95, p99, maximum milliseconds and final adaptive cap. Each run verifies sequences 1 through 1,000.

### Storage and failure isolation

Previous 1 KiB, 32-client local trials using 38,400 synchronous operations saw p99 move from 44.6 to 33 ms with separate metadata storage. Other trials saw eight segment syncs above one second and, after reversing devices, one metadata commit above one second. This is consistent with contention on the shared device. It does not isolate a hardware fault. [iJournaling, ATC 2017](https://www.usenix.org/conference/atc17/technical-sessions/presentation/park) describes journal interference. [Tiny-Tail Flash, FAST 2017](https://www.usenix.org/conference/fast17/technical-sessions/presentation/yan) examines SSD garbage collection. Collect per-device queue depth, utilization and sync times alongside append, commit, ACK and refusal counts. Alternate device assignments and idle versus competing writes. Record scheduled arrival to completion at a fixed offered rate and separate timeout counts. Use multiple runs with at least 100,000 operations per condition before interpreting p99.9.

For existing single-directory installations, stop all writers and verify a restorable backup. Provision two empty directories on the intended mounts, outside the source tree. Check available capacity and mount identity independently.

```sh
export CHASKI_DATA_DIR=/mnt/segments/chaski
export CHASKI_METADATA_DIR=/mnt/metadata/chaski
chaski server --migrate-split-storage /srv/chaski-old
```

The source meta.redb must open read-only under a database lock. Reject overlapping paths, nonempty destinations, links inside the tree and special files. The copy is synced and checked with SHA-256 before binding the new metadata copy and completing the volume pair. Keep the old source offline. Start with both variables and verify replay and deduplication before allowing writes. On failure preserve the failed copy for inspection and retry with fresh destinations. Roll back to the original directory only before new writes or after reconciling them. Existing split-to-split moves and live migrations are outside this tool. See [Pillai et al., OSDI 2014](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai) and [Rebello et al., ATC 2020](https://www.usenix.org/conference/atc20/presentation/rebello) on crash consistency and sync failures.

### Semantic fan-out

Enable CHASKI_NATIVE_ROUTING=true in the default profile with CHASKI_STREAM_ADMIN_TOKEN configured. POST /admin/v1/agents/subscriptions/deliver with the admin bearer credential over a trusted transport. The request contains request (the subscription preview object), event_id, event_type, payload, routes mapping agent IDs to unique destination names, and tokens mapping agent IDs to producer credentials. Never log request bodies. See [executable example](https://github.com/roanbrasil/chaski/blob/main/tools/check_semantic_delivery.py).

Matching uses hash-cosine-256-v1 and exact constraints with registered agents. [S-ToPSS, VLDB demo](https://www.vldb.org/conf/2003/papers/S36P06.pdf) motivates matching subscriber interests. This feature uses hashed terms, with no learned model or general ontology reasoning. The caller supplies the subscriptions and event. Ordinary publishes do not trigger routing. A private routes.redb stores the plan and destination stream identities before sending. Each pending destination requires a valid token accepted by the normal publishing pipeline. Only unencrypted, synchronous destinations are supported. Replay the same input after partial failure. Completed receipts are reused. Changed inputs, a changed matcher or replaced pending destinations cause conflict. Delivery across destinations is incremental. Deduplication of an interrupted send depends on the destination retaining its message ID. A publish receipt does not prove consumption.

### Audit and restart

CHASKI_AUDIT_ACKS=true records the first consumer ACK. CHASKI_ACK_RETENTION_SECONDS optionally sets a positive age. By default receipts persist. A background scan visits up to 512 entries per page, pauses 50 ms between pages and starts the next scan within 60 seconds of completing a pass. Logical expiry does not erase backups, route plans or physical disk blocks. After expiry a missing receipt cannot distinguish an expired ACK from one never received. Export evidence before expiry if required. See [restart and expiry test](https://github.com/roanbrasil/chaski/blob/main/tools/check_semantic_ack.py).

The server's Raft state is separate from ordinary broker storage. The redb journal under raft/ records membership, term, vote, log suffix and commit index. Recovery validates applied records by partition and replays missing committed records. Mismatched membership and populated legacy Raft stores without a journal require operator intervention. Startup scans committed history and there is no snapshot compaction. [Raft, ATC 2014](https://www.usenix.org/conference/atc14/technical-sessions/presentation/ongaro) specifies durable state before RPC responses. Keep internal RPCs isolated. Run python3 tools/check_peer_restart.py user@host cached-image to exercise a disposable remote process over SSH. It submits 32 synthetic Raft entries then kills and restarts the container. This tests follower state recovery only. A three-machine quorum under partition, acknowledged application traffic and sustained failover remain release gates.

### Single-host comparison

Run the following on an isolated Linux Docker host after building the release binary. Install grpcio-tools 1.86.1, nats-py 2.17, redis, confluent-kafka 2.16.2 and pulsar-client 3.13.0 in a dedicated Python environment. Ports 39861, 39862, 9092 and 6650 must be free.

```sh
export KAFKA_IMAGE=apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837
export NATS_IMAGE=nats@sha256:4b83414183aa5fb87cd164962c47eaffd214e84668dc4fa4f1d4c44a3e765ee8
export PULSAR_IMAGE=apachepulsar/pulsar@sha256:c30ad1646e00b2a7c9e89de949a91b6506afc5f1bd3f402a23eefc46990def88
CHASKI_BENCH_EXTENDED=1 CHASKI_BENCH_N=300 bash tools/bench_brokers.sh
```

[Raw measurements](results/standalone-four.txt) show p50, p95, p99 and max in ms. Receive starts at publish. ACK measures the consumer API call. Cycle ends on its return. One outstanding message, 50 warmups then 300 ordered and byte-checked messages per size and broker, loopback, shared host, one run. Other tests overlapped part of the run. No replication, inference, routing or ACK audit. Chaski lightweight gRPC uses always-sync, [JetStream](https://docs.nats.io/reference/config/jetstream/) sync_interval always, [Kafka](https://kafka.apache.org/44/configuration/topic-configs/) flush.messages=1 with acks=all and synchronous offset commit, [Pulsar](https://pulsar.apache.org/docs/4.0.x/administration-zk-bk/) standalone defaults and producer batching disabled. Pulsar consumer ACK can return before persistence. Client scheduling, batching and durability differ. This comparison measures these client paths, with no claim of equivalent crash guarantees or maximum throughput.

| Broker | 1 KiB publish p99 | 1 KiB cycle p99 | 256 KiB publish p99 | 256 KiB cycle p99 |
|---|---:|---:|---:|---:|
| Chaski | 8.584 | 16.147 | 9.558 | 16.385 |
| JetStream | 6.367 | 7.559 | 5.984 | 7.261 |
| Kafka | 10.509 | 14.347 | 17.213 | 19.360 |
| Pulsar | 2.631 | 11.680 | 4.869 | 11.697 |
