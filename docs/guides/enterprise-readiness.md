# Production controls for agent workloads

**Release decision.** Limit deployment to a controlled pilot until the intended infrastructure passes the gates below. Standalone persistence, a verified consumer ACK and an agent's external action are three separate outcomes. For example, a payment tool may complete immediately before a worker crashes. Require a durable business idempotency key at the tool boundary, reconcile unknown outcomes and record the external receipt before acknowledging the job. Never grant a model permission to repeat a financial action solely because a message reappears.

## Restricted startup

Both default and lightweight servers support this explicit profile. Place the broker and trusted proxy on a dedicated host or in a single trusted network namespace. An external proxy in a separate container cannot reach these loopback addresses without a shared network namespace.

```sh
export CHASKI_SECURITY_PROFILE=restricted
export CHASKI_HTTP_ADDR=127.0.0.1:8080
export CHASKI_GRPC_ADDR=127.0.0.1:50051
export CHASKI_STREAM_ADMIN_TOKEN_FILE=/run/secrets/chaski-admin
export CHASKI_AUDIT_ACKS=true
export CHASKI_MAX_INFLIGHT_PUBLISH=16
export CHASKI_SEGMENT_WRITERS=2
chaski-server
```

Use a secret manager to generate at least 32 random bytes, encoded as visible ASCII. The broker checks length and format, not entropy. Mount a regular file readable only by the service account (0400 or 0600 on Unix), in a trusted directory. A single trailing LF or CRLF is allowed. Maximum file credential length is 4,096 characters. Alternatively use CHASKI_STREAM_ADMIN_TOKEN. Setting both sources is rejected. Secrets load at startup. Rotate by restarting under a planned maintenance window and verify old credentials fail. Restore stream-access.redb with its matching stream metadata. Revoking an agent grant and rotating the administrator credential are separate operations.

The restricted profile rejects non-loopback listeners and missing credentials. Without the profile a new installation can run without authentication. Keep the management plane, internal Raft routes, metrics and console inaccessible from public networks. Health endpoints are intentionally unauthenticated. Terminate TLS at the proxy, verify client identity, restrict authorized routes, limit body size and connections, redact Authorization and request bodies, and validate proxy-to-broker isolation. Reject ambiguous bearer headers at the edge. The broker also requires a single credential when protected. Do not infer native TLS or network isolation from the profile. The experimental quorum server requires separately secured peer networking. Its cross-host transport is outside this profile's validated scope.

Use separate short-lived grants by namespace, stream incarnation, role and consumer group. Never supply administrator credentials to model prompts, agent tools or browser storage. Native delivery carries per-destination credentials in the request body. Exclude those bodies from traces and error capture. Bound agent egress and require independent approval before irreversible tool calls. [OWASP Excessive Agency](https://genai.owasp.org/llmrisk/llm062025-excessive-agency/) explains why downstream authorization and least privilege remain essential even when model output looks legitimate.

## Evidence and limits

This targeted engineering review distinguishes peer-reviewed systems papers from operator documentation. None of the five references establishes that Chaski is safe or that an agent made a correct decision.

| Source and evidence type | Mechanism applied to agents | Chaski implementation, test and remaining limit |
|---|---|---|
| [Cho et al., Breakwater, OSDI 2020](https://www.usenix.org/conference/osdi20/presentation/cho), peer-reviewed | Agents fan out in bursts and can retry during provider stalls. Queue delay signals local overload before the backlog grows indefinitely. | CHASKI_QUEUE_TARGET_US observes publication waits in the metadata writer. Bounded admission and FIFO limit work. Measure retries and expiry by tenant. Breakwater uses client credits. Chaski does not implement that protocol. Model inference queues and token budgets need separate limits. |
| [Hao et al., The Tail at Store, FAST 2016](https://www.usenix.org/conference/fast16/technical-sessions/presentation/hao), peer-reviewed field study | Slow storage can delay tool results long enough to cause duplicated work. Shared checkpoints, large contexts and embedding rebuilds can contend with durable writes. | Compare quiet and competing I/O with identical payloads and offered rates. Track append, fsync, queue, commit and ACK histograms independently. The study motivates monitoring outliers. It cannot diagnose this host's storage. |
| [Ongaro and Ousterhout, Raft, USENIX ATC 2014](https://raft.github.io/raft.pdf), peer-reviewed | Agree on ordered input and routing decisions before a producer sees success. Replaying an LLM call may give a different answer. Persist its actual decision, contract, model revision and evidence references. | Experimental quorum publication replicates ordered records. Local binary checkpoint pages retain history. Membership changes, remote snapshot transfer, replicated grants, decisions, consumer offsets and deduplication need separate validation or implementation. Quorum cannot guarantee exactly-once external effects. |
| [PostgreSQL WAL group commit settings](https://www.postgresql.org/docs/current/runtime-config-wal.html), technical documentation | Several agents can share a synchronization cost under concurrency. A fixed wait can delay interactive tool calls during quiet periods. | Segment lanes group adjacent synchronous records. Optional metadata linger depends on the previous grouped transaction. No PostgreSQL WAL implementation is used. Compare fill ratio, throughput, p99.9 and idle latency with delay disabled first. |
| [Qdrant embedding migration](https://qdrant.tech/documentation/tutorials-operations/embedding-model-migration/), vendor engineering guide | Parallel encoders let operators compare destination sets when the model changes. Same vector dimensions alone give no compatibility guarantee. | Pin model, revision and dimension. Preview both versions with identical authorization constraints, shadow real multilingual examples, compare false negatives and unauthorized candidates, then cut over new IDs. Preserve old inputs for pending receipts. Synthetic tests cover contracts and replay only. External embeddings are caller-supplied and require provenance. |

[Queue and replication trials](../benchmarks/queue-and-replication.md) and [storage reliability](../benchmarks/reliability.md) contain measured results and reproduction commands. For background on measurement bias see [Schroeder et al., NSDI 2006](https://www.usenix.org/legacy/event/nsdi06/tech/full_papers/schroeder/schroeder_html/). A closed-loop client slows down during a stall. Use scheduled arrivals to count the work that would have arrived during it.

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
python3 tools/test_write_slo.py
python3 tools/check_write_slo.py --expected 7200 --deadline-ms 100 --required 0.999 run.csv
```

Supply one CSV per empty single-partition stream with unique IDs, no retries and columns arrival, status, sequence, dispatch_lag_ms, total_ms. Arrival indices start at zero. Times start at the planned arrival. Use status 202 and a positive sequence for a successful publish, zero sequence for failures, and status zero for transport errors. The checker requires complete arrival and sequence sets. Its numerator includes only successes within deadline. Every scheduled attempt counts in the denominator. Any failed run returns a nonzero exit status. This measures producer responses. Verify consumer completion and business effects independently.
Use a private maintainer channel for security reports. If GitHub private vulnerability reporting is available, use the repository Security tab. Include the affected version, deployment profile, affected boundary and a sanitized description of expected and observed behavior. Keep tokens, keys, customer events and sensitive logs out of public issues.
