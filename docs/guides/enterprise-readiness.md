# Production controls for agent workloads

**Release decision.** Limit deployment to a controlled pilot until the intended infrastructure passes the gates below. Standalone persistence, a verified consumer ACK and an agent's external action are three separate outcomes. For example, a payment tool may complete immediately before a worker crashes. Require a durable business idempotency key at the tool boundary, reconcile unknown outcomes and record the external receipt before acknowledging the job. Never grant a model permission to repeat a financial action solely because a message reappears.

## Restricted startup

Both default and lightweight servers support this explicit profile. Place the broker and trusted proxy on a dedicated host or in a single trusted network namespace. An external proxy in a separate container cannot reach these loopback addresses without a shared network namespace.

```sh
export CHASKI_SECURITY_PROFILE=restricted
: "${CHASKI_MASTER_KEK_B64:?inject a stable base64-encoded 32-byte key}"
export CHASKI_HTTP_ADDR=127.0.0.1:8080
export CHASKI_GRPC_ADDR=127.0.0.1:50051
export CHASKI_STREAM_ADMIN_TOKEN_FILE=/run/secrets/chaski-admin
export CHASKI_AUDIT_ACKS=true
export CHASKI_MAX_INFLIGHT_PUBLISH=16
export CHASKI_MAX_EVENT_CHAIN=100
export CHASKI_SEGMENT_WRITERS=2
chaski server
```

Use a secret manager to generate at least 32 random bytes, encoded as visible ASCII. The broker checks length and format, not entropy. Mount a regular file readable only by the service account (0400 or 0600 on Unix), in a trusted directory. A single trailing LF or CRLF is allowed. Maximum file credential length is 4,096 characters. Alternatively use CHASKI_STREAM_ADMIN_TOKEN. Setting both sources is rejected. Secrets load at startup. Rotate by restarting under a planned maintenance window and verify old credentials fail. Restore stream-access.redb with its matching stream metadata. Revoking an agent grant and rotating the administrator credential are separate operations.

The restricted profile rejects non-loopback listeners and missing credentials. Without the profile, a broker that has no administrator credential listens on loopback only. Keep the management plane, internal Raft routes, metrics and console inaccessible from public networks. Health endpoints are intentionally unauthenticated. Terminate TLS at the proxy, verify client identity, restrict authorized routes, limit body size and connections, redact Authorization and request bodies, and validate proxy-to-broker isolation. Reject ambiguous bearer headers at the edge. The broker also requires a single credential when protected. Do not infer native TLS or network isolation from the profile. The experimental quorum server requires separately secured peer networking. Its cross-host transport is outside this profile's validated scope.

Use separate short-lived grants by namespace, stream incarnation, role and consumer group. Never supply administrator credentials to model prompts or agent tools. The web console keeps the credential of the signed-in operator in that browser tab until it is closed. Native delivery carries per-destination credentials in the request body. Exclude those bodies from traces and error capture. Bound agent egress and require independent approval before irreversible tool calls. [OWASP Excessive Agency](https://genai.owasp.org/llmrisk/llm062025-excessive-agency/) explains why downstream authorization and least privilege remain essential even when model output looks legitimate.

## Pilot migration and rollback

The [security guide](security.md) describes open and closed brokers, credentials and environment variables. Read these points before upgrading an existing installation:

- A broker without an administrator credential no longer listens beyond loopback. Configure the credential, or set CHASKI_ALLOW_INSECURE_LISTEN=true when an isolated network protects it.
- An audit chain that an earlier version restarted contains a real break, because that version began a new chain. Verification reports it. Export the old chain and record the reason before relying on the check.
- A key previously generated in security.redb still opens existing PII. To move to an external key, configure exactly that value. A different key stops the broker from starting. Never delete the local key.

1. Stop the broker and copy all data and metadata roots as one generation. Keep the previous binary, deployment configuration and secret versions. Never copy an active redb file as a backup.
2. Restore to empty independent roots with matching secrets and mount points. Configure a local trusted proxy for TLS. Use a restricted management service identity for administrative calls. Operators sign in to the console with an administrator API key.
3. Verify key revocations, grant expiry, protected payloads, audit continuity and consumer offsets before resuming producers. The [offline recovery drill](runtime.md#offline-recovery-drill) covers stopped single-root and split-volume restores on the same machine. Cross-host recovery remains unverified.
4. For rollback, quiesce producers and restore the matched generation. Reconcile writes since the backup and reapply later revocations before authorizing clients. Old binaries must remain isolated.

The Helm chart expects a pre-provisioned Secret named by existingSecret containing CHASKI_STREAM_ADMIN_TOKEN and CHASKI_MASTER_KEK_B64. It uses authenticated network listeners. Terminate TLS and limit ingress separately. The systemd unit uses the restricted loopback profile and a root-only /etc/chaski/credentials.env file. Supply the same two secrets through your deployment environment for Compose. Restrict access to container metadata. Configure monitoring with an authenticated proxy before scraping metrics.

## Agent credentials and boundaries

Give each agent its own API key, limited to its namespaces. The same key works on HTTP, gRPC, MCP and A2A. MCP tools and A2A tasks are limited to the namespaces of the key, and tool sandbox policies apply to the authenticated agent. Combine the key with a sandbox policy that lists allowed_tools and allowed_streams.

Use gateway virtual keys for chat and embeddings. Their hashed records and spend persist. Send `max_tokens` when the budget is tight: without it, the gateway reserves for 256 completion tokens, and concurrent calls with longer answers can pass the limit. Requests interrupted by a crash release their reservation at the next start, so reconcile with the provider's bill. Rate windows remain in memory.

HTTP, gRPC, MCP, outbox, webhook and feedback events all pass through one admission check: authorization, guardrails, provenance and PII protection. Webhooks, schedules, pipes, connectors, wire taps, splitters, coalescing windows, agent budgets, DAGs, gather barriers, prompts, reflection policies, agents, canary policies, MCP servers, A2A remotes, inbound sources, MCP triggers and agent memory persist. An agent gets work again after its next heartbeat.

Audit verification reads the whole chain. It does not prove the absence of truncation without an independent trusted checkpoint. Do not prune this stream without a verified retention and checkpoint policy.

Release workflows request SPDX dependency manifests and signed build provenance for archives, manifests and image digests. Validate output on a controlled release before relying on it. Verify a downloaded archive using gh attestation verify FILE --repo roanbrasil/chaski. These CI changes need a real release run.

## Evidence and limits

This targeted engineering review distinguishes peer-reviewed systems papers from operator documentation. None of the five references establishes that Chaski is safe or that an agent made a correct decision.

| Source and evidence type | Mechanism applied to agents | Chaski implementation, test and remaining limit |
|---|---|---|
| [Cho et al., Breakwater, OSDI 2020](https://www.usenix.org/conference/osdi20/presentation/cho), peer-reviewed | Agents fan out in bursts and can retry during provider stalls. Queue delay signals local overload before the backlog grows indefinitely. | CHASKI_QUEUE_TARGET_US observes publication waits in the metadata writer. Bounded admission and FIFO limit work. Measure retries and expiry by tenant. Breakwater uses client credits. Chaski does not implement that protocol. Model inference queues and token budgets need separate limits. |
| [Hao et al., The Tail at Store, FAST 2016](https://www.usenix.org/conference/fast16/technical-sessions/presentation/hao), peer-reviewed field study | Slow storage can delay tool results long enough to cause duplicated work. Shared checkpoints, large contexts and embedding rebuilds can contend with durable writes. | Compare quiet and competing I/O with identical payloads and offered rates. Track append, fsync, queue, commit and ACK histograms independently. The study motivates monitoring outliers. It cannot diagnose this host's storage. |
| [Ongaro and Ousterhout, Raft, USENIX ATC 2014](https://raft.github.io/raft.pdf), peer-reviewed | Agree on ordered input and routing decisions before a producer sees success. Replaying an LLM call may give a different answer. Persist its actual decision, contract, model revision and evidence references. | Experimental quorum publication replicates ordered records. Local binary checkpoint pages retain history. Membership changes, remote snapshot transfer, replicated grants, decisions, consumer offsets and deduplication need separate validation or implementation. Quorum cannot guarantee exactly-once external effects. |
| [PostgreSQL WAL group commit settings](https://www.postgresql.org/docs/current/runtime-config-wal.html), technical documentation | Several agents can share a synchronization cost under concurrency. A fixed wait can delay interactive tool calls during quiet periods. | Segment lanes group adjacent synchronous records. Optional metadata linger depends on the previous grouped transaction. No PostgreSQL WAL implementation is used. Compare fill ratio, throughput, p99.9 and idle latency with delay disabled first. |
| [Qdrant embedding migration](https://qdrant.tech/documentation/tutorials-operations/embedding-model-migration/), vendor engineering guide | Parallel encoders let operators compare destination sets when the model changes. Same vector dimensions alone give no compatibility guarantee. | Pin model, revision and dimension. Preview both versions with identical authorization constraints, shadow real multilingual examples, compare false negatives and unauthorized candidates, then cut over new IDs. Preserve old inputs for pending receipts. Synthetic tests cover contracts and replay only. External embeddings are caller-supplied and require provenance. |

For background on measurement bias see [Schroeder et al., NSDI 2006](https://www.usenix.org/legacy/event/nsdi06/tech/full_papers/schroeder/schroeder_html/). A closed-loop client slows down during a stall. Use scheduled arrivals to count the work that would have arrived during it.

## Security and release gates

Base the release process on [NIST SSDF 1.1](https://csrc.nist.gov/pubs/sp/800/218/final) and use [OWASP ASVS](https://owasp.org/www-project-application-security-verification-standard/) to record verified application controls. Each gate needs a release commit, owner, environment, evidence, decision and rollback plan. These are proposed acceptance criteria, not a compliance attestation.

| Gate | Current evidence | Required before widening the pilot |
|---|---|---|
| Access isolation | Disposable tests for restricted startup, secret handling, HTTP and gRPC authorization, role checks and persisted revocation. | Validate the deployed proxy, certificate rotation, tenant policies, read and write isolation and emergency revocation on active sessions. |
| Supply chain | Cargo advisory check, npm lockfile audit, CI on ARM64 and x86-64. | Inventory runtime and base images by digest, retain SBOM and signed provenance, verify downloads and exercise emergency update and rollback. Lockfile checks alone exclude host packages and deployed images. |
| Recovery | Local quorum election, partition, checkpoints, restart and receipt tests. | Three independent failure domains, sustained traffic, lost leader, disk pressure, interrupted restore and network partitions. Compare accepted IDs to durable results and measure recovery time and data loss against agreed RTO and RPO. |
| AI safety | Version-pinned matching and scoped stream grants. | Approve a labeled corpus with rare events, negation, language variants and policy changes. Require zero unauthorized deliveries and separately quantify missed relevant events. Test human approval and safe tool compensation. |
| Operations | Scheduled-attempt gate and storage metrics. | Establish per-tenant SLOs, page on sustained error-budget consumption, prove on-call recovery, test encrypted backups, retention and off-host audit exports. Keep noisy workloads off the broker volume. |

### Automated checks

Run cargo deny --locked check advisories and npm audit --audit-level=high from the workspace root and web directory respectively. CI builds the binary, installs the Python SDK and generates gRPC bindings before running tools/check_security_profile.py. Missing credentials, unreadable secrets and revocations are tested only on disposable local roots. Controls for browser framing and MIME sniffing are partial. The single-file console still needs a deployment-specific script policy and browser verification.

Choose objectives using [Google SRE guidance](https://sre.google/sre-book/service-level-objectives/). The following illustrative threshold is not a contractual SLO.

```sh
cargo build --locked --release -p chaski-server
export CHASKI_BIN="$PWD/target/release/chaski-server"
python3 tools/test_write_slo.py
python3 tools/trace_write_slo.py --profile default --rate 120 --count 7200 run.csv
python3 tools/check_write_slo.py --expected 7200 --deadline-ms 100 --required 0.999 run.csv
```

The trace generator starts a restricted disposable broker with per-stream grants,
synchronous publishing, 16 workers and a 1 KiB payload before JSON encoding.
Use a new output filename for each run. Repeat with `--profile lightweight`.
It measures local HTTP calls including client scheduling and connection setup.
Use `--writers 2` to test two segment writers. Point `TMPDIR` at a
scratch directory on the data volume. Add `--metadata-parent /path/to/scratch`
to initialize a separate temporary metadata root on another volume. The test
removes its own temporary roots at exit. The default profile supports `--metrics storage.prom` for
process-wide persistence histograms sampled before restart. These counters
may include internal writes and are independent of the client request count.
The lightweight profile exposes no metrics endpoint. Omit `--metrics` and retain the client CSV. Keep output files outside the temporary roots. The score reports client
dispatch lag across all attempts and call time across accepted requests.
Call time includes serialization, HTTP and response handling. Compute each
percentile independently. The deadline always includes dispatch lag.
Up to version 0.10.5, history pages can be ordered by event timestamp. The drill checks the
partition, sequence, ID and payload of each receipt after restart. Treat a
failed generator as an invalid run even when it wrote a complete CSV. Keep
each scheduled run below nine minutes to avoid grant expiry. Use separate
long-duration tests with credential renewal for soak testing.

Supply one CSV per empty single-partition stream with unique IDs, no retries and columns arrival, status, sequence, dispatch_lag_ms, total_ms. Arrival indices start at zero. Times start at the planned arrival. Use status 202 and a positive sequence for a successful publish, zero sequence for failures, and status zero for transport errors. The checker requires complete arrival and sequence sets. Its numerator includes only successes within deadline. Every scheduled attempt counts in the denominator. Any failed run returns a nonzero exit status. This measures producer responses. Verify consumer completion and business effects independently.
Use a private maintainer channel for security reports. If GitHub private vulnerability reporting is available, use the repository Security tab. Include the affected version, deployment profile, affected boundary and a sanitized description of expected and observed behavior. Keep tokens, keys, customer events and sensitive logs out of public issues.

## Operating a single node

**Schedules.** A run is counted after its event is stored. After a crash the broker publishes the same event ID again and drops the duplicate while the ID is in the deduplication window. Consumers still need their own durable idempotency. Missed ticks are merged into one.

**Stopping.** After SIGTERM the broker accepts no new connections and gives open requests and subscriptions 5 seconds to end. It then writes the remaining audit entries and log data and exits. Give the process at least 10 seconds before it is killed, longer on slow disks. Consumers reconnect and receive again what they had not acknowledged.

**Disk failures.** A publish that fails because the volume is full leaves no trace, and publishing works again once space returns. After a failed sync, the affected partition stays readable but refuses writes: check the disk, then restart the broker. Alert on free space well before the volume fills. tools/check_full_disk.py exercises a full volume and restarts on it.

**Registrations at rest.** Webhooks, schedules, pipes, inbound sources, MCP triggers and AI Gateway keys live in control-plane.redb, sealed with the external master key when one is configured. Back up that file with the rest of the stopped broker. During a restore, isolate the instance until you have checked its webhooks and schedules, because they start working at once. Registered webhooks survive a restart, but deliveries in progress do not.

**Agent memory.** Entries written through `/admin/v1/memory` or the MCP memory tools live in memory.redb, sealed with the external master key when one is configured. Each change is on disk before it is answered. With enforcement on, an agent reads and changes only its own entries, and a namespace administrator those of every agent in the namespace. To share facts between agents, publish them to a stream. Without enforcement, callers are not told apart. Expired entries are hidden at once and erased from the store within a minute. The `_sys.memory` audit stream also holds their text until its own retention removes it. In a cluster, each node keeps only the entries it accepted. Earlier versions kept them in memory only, and do not read this file after a rollback.

**Read-only console.** deploy/caddy/Caddyfile serves the console on localhost port 8443 and requires an operator certificate. Set CERT_DIR with server.crt, server.key and operators.crt, and give Caddy CHASKI_STREAM_ADMIN_TOKEN from a secret manager. Every accepted certificate has the same read access. tools/check_console_mtls.py exercises this setup with throwaway certificates.

**Cluster.** Still experimental. Peers need CHASKI_RAFT_SHARED_SECRET, with at least 32 characters and different from the administrator token. Peer traffic is plain HTTP unless the peer URLs use HTTPS, so keep it on a private network.

These survive the loss of a node: events, schemas, API keys, rules and policies, stream grants, the action ledger, schedules, pipes, outbound webhooks, webhook sources, MCP triggers, AI gateway keys with their spend, the AI price catalog, and KV entries. Only the leader changes them. Other members answer 503, and the client retries on the leader. A load balancer finds it with [`GET /writez`](runtime.md#send-publications-to-the-leader).

These stay on the node that stored them: PII data keys, objects, the knowledge graph, the durable inbox and registered MCP servers. Quorum streams cannot be forked.

- An AI gateway key with a budget is served by the leader only, because members that count on their own would multiply the budget. A leader that fails right after a call can lose the cost of that call.
- KV reads use the local copy, so a member that lags behind can return an older version. A write with `expected_version` is always decided on the current one. Each KV change waits for a majority, so prefer events for high rates.
- Give every member the same `CHASKI_MASTER_KEK_B64`. Webhook signing secrets then travel and rest encrypted. Without it they are readable in the Raft log. A member with another key stops applying entries.
- Deleting a webhook does not remove its secret from the older entries of the Raft log. Rotate a secret that leaked.

### Find the leader

A member that does not lead can name the leader to a client that it refuses. Set `CHASKI_CLUSTER_CLIENT_HTTP` and `CHASKI_CLUSTER_CLIENT_GRPC` on every member, with the addresses that clients use. They can differ from the peer addresses:

```
CHASKI_CLUSTER_CLIENT_HTTP=1=https://chaski-1.example.com,2=https://chaski-2.example.com,3=https://chaski-3.example.com
CHASKI_CLUSTER_CLIENT_GRPC=1=https://chaski-1.example.com:9443,2=https://chaski-2.example.com:9443,3=https://chaski-3.example.com:9443
```

An HTTP answer with status 503 then has the header `chaski-leader: https://chaski-2.example.com`. A gRPC call that fails with `UNAVAILABLE` has the same key in its metadata. Send the call again to that address, with the same event ID.

The field is missing without these settings, during an election, and when the leader itself refuses. It names the last leader that this member knows, which may have failed since. A client without a credential on a closed broker gets 401 and no address.

### Watch a cluster

Each member of a quorum cluster exports its view of the consensus at `/metrics`. Scrape all members.

| Metric | Meaning |
|---|---|
| `chaski_raft_is_leader`, `chaski_raft_has_leader` | 1 on the leader; 1 while the member knows a leader |
| `chaski_raft_term`, `chaski_raft_leaders_seen_total` | Current term; how often a member began to lead since this one started |
| `chaski_raft_last_index`, `chaski_raft_commit_index`, `chaski_raft_applied_index` | Positions in the log of this member: last, committed, applied |
| `chaski_raft_healthy` | 0 once the member cannot take part any more, such as after a disk error. Restart it after you removed the cause |
| `chaski_raft_majority_age_seconds` | Only on the leader: time since a majority last answered |
| `chaski_raft_peer_lag_entries{peer}` | Only on the leader: log entries that a peer does not hold yet |

Example alerts for Prometheus. Adjust the limits to your load:

```yaml
groups:
  - name: chaski-cluster
    rules:
      - alert: ChaskiNoLeader
        expr: max(chaski_raft_is_leader) == 0
        for: 30s
      - alert: ChaskiNoMajority
        expr: max(chaski_raft_majority_age_seconds) > 10
        for: 30s
      - alert: ChaskiMemberStopped
        expr: chaski_raft_healthy == 0 or up{job="chaski"} == 0
        for: 1m
      - alert: ChaskiMemberBehind
        expr: max by (peer) (chaski_raft_peer_lag_entries) > 10000
        for: 5m
      - alert: ChaskiLeaderChangesOften
        expr: max(increase(chaski_raft_leaders_seen_total[15m])) > 3
```

A leader that lost its majority keeps `chaski_raft_is_leader` at 1 until it sees a newer term, so watch the age as well.
