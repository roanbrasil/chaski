# Changelog

All notable changes to **Chaski** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Upgrade notes
- A broker with `CHASKI_CLUSTER_PEERS` but without `CHASKI_CLUSTER_QUORUM=true` no longer starts. It never replicated its events, although it looked like a cluster member. To keep running it as a standalone broker with its data, stop it, remove `CHASKI_CLUSTER_PEERS` and move the directory `raft` out of the data directory. It has the state of the unused consensus node and no events. For a quorum cluster, set `CHASKI_CLUSTER_QUORUM=true` on every member and start with empty data directories.
- Semantic subscriptions use the matchers `hash-cosine-256-v2` and `external-cosine-v2`. Clients that pin version 1 get 409, including the Python SDK of earlier versions. Finish started deliveries before the upgrade, because they keep the matcher they were planned with.
- Quorum clusters cannot be upgraded member by member, and a cluster log written by an earlier version is refused with an error. The file is not changed. Start the cluster on empty data directories, or stay on the earlier version. Standalone brokers need no action. See [Consensus with openraft](docs/design/raft-openraft.md#upgrade).
- Peer calls moved from `/internal/raft/{vote,append}` to `/internal/raft/v2/{vote,append}`. Update network rules that name the paths.
- `POST /admin/v1/cluster/elect` no longer deposes a leader that is alive. On the leader itself it keeps the term.

### Added
- `CHASKI_MAX_EVENT_CHAIN` stops agents that answer each other's events without end. The broker counts the events that led to a new one from the stored event in `causation_id`, so an agent cannot reset the count. It is off by default. The MCP tool `chaski_publish` and `/v1/events/guarded-publish` now take a `causation_id`. See [limit chains of events](docs/guides/agentic-patterns.md#limit-chains-of-events) (#319).
- A `SubscribeBidi` subscriber can set `report_failed_answers`. The broker then sends a `Delivery` with `failed_answer` for each acknowledgement that has no effect, for example because it came too late. Before, such an acknowledgement was ignored. Clients that do not set it get the same messages as before.
- Consumer groups work over HTTP. `POST /v1/namespaces/{ns}/streams/{stream}/ack` and `/nack` answer a delivery, and a WebSocket subscriber can send `{"ack": "<delivery_id>"}` or `{"nack": "<delivery_id>"}` on its connection. Before, only gRPC could do this, so a group over SSE or WebSocket got each event again until it reached the dead letters. See [consumer groups](docs/guides/delivery.md).
- The Rust client and the CLI connect to a broker behind a TLS proxy. An `https` address checks the certificate against the authorities of the system. `CHASKI_CA_FILE` (or `--ca-file`) and `ConnectOptions::ca_certificates` name private ones instead.
- The CLI can use a broker that requires a credential. Set `CHASKI_TOKEN_FILE` (or `--token-file`) to a file with the API key or token, or `CHASKI_TOKEN` to its value.
- A publication refused because `CHASKI_MAX_INFLIGHT_PUBLISH` is reached says when to try again: `retry_after_ms` and `Retry-After` over HTTP, `google.rpc.RetryInfo` over gRPC.
- Metrics for each segment lane: `chaski_writer_lane_wait_microseconds` and `chaski_writer_lane_waiting`.
- The AI gateway counts cache misses, outdated answers and answers that a change during the call kept out of the cache: `chaski_ai_gateway_cache_misses_total`, `chaski_ai_gateway_cache_stale_total` and `chaski_ai_gateway_cache_fills_refused_total`. Cache plugins can override `lookup_versioned` and `store_versioned` to report outdated answers. Existing plugins work without a change.
- `POST /v1/db/impact/query` decides whether a change affects the answer to a top-k query. It evaluates the filters, the sort fields and the shown properties itself. `/v1/db/impact` still expects rows that the caller has ranked.
- Snapshots of a quorum member: `POST /admin/v1/cluster/snapshot` writes one while the cluster runs, and `chaski cluster-snapshot verify` and `restore` check it and start members from it. A restored cluster keeps events, deduplication, consumer progress and the replicated control plane. **Data keys of personal fields are not in the package**, so fields encrypted before cannot be read on a cluster restored only from it. Members do not send snapshots to each other yet (#240). See [Cluster snapshots](docs/guides/cluster-snapshots.md).
- `GET /writez` answers 200 only on a member that accepts publications. A load balancer can use it to send them to the leader of a quorum cluster. `/readyz` works as before.
- A member of a quorum cluster can name the leader to a client that it refuses: `chaski-leader` in the headers of an HTTP 503 and in the metadata of a gRPC `UNAVAILABLE`. Set `CHASKI_CLUSTER_CLIENT_HTTP` and `CHASKI_CLUSTER_CLIENT_GRPC` ([guide](docs/guides/enterprise-readiness.md#find-the-leader)).
- The Python and TypeScript SDKs take the addresses of all members of a cluster. They go to another member when one fails and to the leader when it is named (`chaski-leader`), and publish again with the same event ID for up to 30 seconds. With one address they work as before.
- `/metrics` shows the consensus of a quorum cluster: leader, term, log positions, the lag of each peer and changes of leader. See [the metrics and example alerts](docs/guides/enterprise-readiness.md#watch-a-cluster).
- Snapshots of a quorum member: `POST /admin/v1/cluster/snapshot` writes one while the cluster runs, and `chaski cluster-snapshot verify` and `restore` check it and start members from it. A restored cluster keeps events, deduplication, consumer progress and the replicated control plane. **Data keys of personal fields are not in the package**, so fields encrypted before cannot be read on a cluster restored only from it. `chaski cluster-snapshot fetch` copies a snapshot from another member and goes on where an interrupted copy stopped (#240). See [Cluster snapshots](docs/guides/cluster-snapshots.md).
- For embedders: `ControlHandler`, `ApplyHook` and `RegistryStore` have an `export` method. Without an implementation, everything works as before except snapshots, which fail.

### Changed
- Consumer groups of a quorum cluster get up to 64 records per replication step instead of one, also when expired deliveries are sent again, and acknowledgements that arrive together are replicated together. Members no longer sync the metadata file for each of these changes: after a crash, the replicated log replays them.
- Events that arrive together in a quorum cluster, for example over `PublishStream`, share their rounds of consensus. Before, each one waited for a majority of its own. Order, deduplication and the result for each event stay the same. If one event fails, later ones of the same batch may be stored, and publishing them again is safe.
- `CHASKI_QUEUE_TARGET_US` also counts the wait for a segment lane. Before, it saw only the metadata writer.
- Event pipes read the log of their source stream and keep their position. They now also forward events published over gRPC, MCP and schedules, and lose no event when the broker stops. **The copy is stored after the publication was answered, no longer before.** Pipes from earlier versions start with the events stored after the upgrade. See [event pipes](docs/guides/agentic-patterns.md#event-pipes).
- Connectors read the log of their source stream, are saved and keep their position. Before, they were forgotten at every restart and saw only events published one at a time over HTTP. **Results are stored after the publication was answered, no longer before.** Events for a `lakehouse_sink` wait in the log instead of in memory, so a stop loses none. After a crash the same events can be in two files; remove repetitions by `event_id`. A flush without events writes no file. Create your connectors once more after the upgrade. See [Chaski Connect](docs/guides/chaskidb.md#chaski-connect-streaming-rag--lakehouse-sinks).
- Outbound webhooks read the log of their source stream and keep their position. They now also send events published over gRPC, MCP and schedules, and go on after a restart. While the target is down, events wait instead of being dropped after `max_retries`. Events that the target refuses go to the dead letters. **Events are sent after the publication was answered, no longer before, and can arrive more than once.** Use `X-Chaski-Event-Id` to recognize a repetition. Webhooks from earlier versions start with the events stored after the upgrade. See [outbound webhooks](docs/guides/agentic-patterns.md#outbound-webhooks).
- Coalescing windows read the log of their source stream and are saved with the events that they collected. They now also see events published in a batch and over gRPC, MCP and schedules, and in a cluster a new leader goes on with them. A batch that cannot be stored is tried again, and one that the target can never accept puts its events in the dead letters of the source. **Batches are stored after the publication was answered, no longer before**, and have fixed IDs. Create your windows once more after the upgrade (#318).
- Agent cards, canary policies, upstream MCP servers and A2A remotes are saved and replicated in a cluster. Before, all of them had to be registered again after every restart. Their tokens are sealed like webhook secrets when a Master KEK is configured, and the address of a server is checked again before the first call. A restored agent gets no work until its next heartbeat. **In a cluster, registrations and heartbeats now have to reach the leader; other members answer `503`** (#317).
- An A2A remote whose agent card leaves out optional capabilities can be registered.
- MCP servers and A2A remotes stay available for routing. Before, their agents counted as unhealthy 30 seconds after the registration.
- Prompts with their versions and aliases, and reflection policies, are saved and replicated in a cluster. Before, they had to be created again after every restart. A change is saved before it is answered, and in a cluster only the leader accepts it. Create them once more after the upgrade (#316).
- DAG workflows and gather barriers are saved and replicated in a cluster. Before, a restart lost every workflow in progress. A completed node or a contribution is saved before it is answered, and in a cluster only the leader accepts it. A deadline that passed while the broker was stopped takes effect after the start, and a gather result that could not be stored is tried again. Repeating a start, a completion or a failure has no second effect, a finished DAG can no longer be set to failed, and an ID that is in use cannot be given to another DAG or barrier. The last 1,000 finished DAGs and barriers stay readable (#315).
- Agent budgets (`/admin/v1/budgets`) are saved and replicated in a cluster. Before, limits, spend and reservations were lost at a restart, so an agent that had used up its budget could go on. A reservation or settlement is saved before it is answered, and in a cluster only the leader accepts it. Create your budgets once more after the upgrade. A reservation that expired less than a day ago can now be settled, so the spend of a slow call counts (#314).
- Wire taps and message splitters read the log of their source stream, are saved and keep their position. Before, they were forgotten at every restart and saw only events published one at a time over HTTP. **Results are stored after the publication was answered, no longer before.** Results have fixed IDs, so a repeated event is stored once. Create your wire taps and splitters once more after the upgrade. See [wire taps and splitters](docs/guides/agentic-patterns.md#wire-taps-and-splitters).
- Consensus comes from [openraft](https://github.com/databendlabs/openraft) instead of our own implementation. Chaski keeps the log storage, the state machine and the network. Snapshots still cannot be transferred, so nothing is purged from the log on its own unless `RaftTiming::retain_entries` is set.
- Consensus comes from [openraft](https://github.com/databendlabs/openraft) instead of our own implementation. Chaski keeps the log storage, the state machine and the network. A running member does not take snapshots from others, so nothing is purged from the log on its own unless `RaftTiming::retain_entries` is set.
- Each cluster member keeps at most the latest 64 MiB of the replicated log in memory, and reads older entries from disk.
- Webhook signatures, HS256 tokens and Agent Card signatures use the `hmac`, `subtle` and `base64` crates instead of three local implementations. Formats and keys are the same.
- The Python and TypeScript SDKs make the event ID before they publish, and every error of `publish` has it (`event_id`, `eventId`). Publishing again with that ID does not store the event twice. Before, a program that did not choose an ID could not repeat a publication safely.
- Schedules accept any five-field cron expression, such as `0 9 * * MON`, through the `croner` crate. Times are in UTC. `*/5 * * * *`, `@hourly` and `@daily` now fire at calendar times (12:00, 12:05) instead of a fixed distance after the schedule was created. Use `@every 5m` for the old behaviour. Saved schedules follow the new rule from their next firing. When a request has both `interval_ms` and `cron`, the interval still wins and the expression is no longer saved.
- A publication that does not wait for a disk sync no longer waits for its deduplication receipt either. The receipt stays in memory until the event is synced. After a crash, receipts are still rebuilt from the log.
- `PublishStream` stores and answers events that arrived together at once.
- When the disk falls far behind, publications slow down instead of stopping. See [durability levels](docs/guides/runtime.md#durability-levels).
- The cache of `meta.redb` takes up to 256 MiB, down from 1 GiB. `CHASKI_META_CACHE_MIB` changes it.

### Fixed
- The console built into the server is up to date again. It was not rebuilt after the last changes to its source.
- Windows created with the CLI, the SDKs or the console use the given `max_events`, `max_wait_ms` and `debounce_ms`. Before, the server ignored these names and used 10 events and 5 seconds. With `debounce_ms` a window ends after that much quiet time, at the latest after `max_wait_ms`.
- A delayed event that cannot be stored no longer holds up the delayed events after it. The broker tries it again after 1 second, then with growing pauses of up to 1 minute, and logs each attempt. The metric `chaski_delayed_events_failing` counts such events.
- Request and reply creates no stream any more. A reply goes straight to the request that waits for it and is not stored. Before, each request in a quorum cluster left a `_reply.<id>` stream behind, and a failed or abandoned request left one on a standalone broker. Streams that earlier versions left behind stay.
- A leader that lost contact with the majority of its quorum cluster answers a publication with `NoQuorum`. When the contact was lost for longer than the leader's lease, the publication waited until the contact was back.
- An interruption while an object was stored (`POST /admin/v1/objects`) could leave a damaged object, and storing it again did not repair it. Objects are now synced to disk before the answer, and storing the content again replaces a damaged one.
- ChaskiDB: after a crash, a search could use the previous vector of a node that was changed since the last checkpoint. Changed and deleted nodes are now compared at startup.
- Each delivery to a consumer group read the unacknowledged deliveries of all groups on the broker, so one group with many of them slowed down the others. Only the group's own are read now. A group also no longer gets the deliveries of a group named like it with a `/` after the name.
- Repeating a saga call after a lost answer could start the next step early, or end the saga while its last step still ran. Starting a saga with a used ID replaced the running one. A repeated call now returns the present state, a used ID with other content is refused, and only the step in progress can be completed or failed. A change is visible only after it is stored. Two steps of a saga can no longer have the same name.
- Several CLI commands printed the error of the broker and ended with status 0. A refused command now ends with status 1 and writes the answer to the error output. **Scripts that read the error from the standard output need a change.**
- A quorum cluster no longer stops for good when a replication batch is large or the network is slow. Peer requests over 2 MB were refused, and a batch that needed longer than one second was sent again without end. One publication or a short burst of that size was enough, on any network. Batches now fit the link, and a large entry gets time for its size. An entry over 64 MiB is refused before it enters the log.
- Quorum cluster: after a lost majority, two security audit entries could get the same number. The chain then counted as tampered, and no further entry was stored. An audit batch is now stored only at the position its entries name. Chains that are already damaged are not repaired.
- Semantic subscriptions no longer match an event that says the opposite, such as "payment never approved" for the interest "payment approved", or one about another number. The AI gateway uses the same, longer list of negations for its approximate cache.
- ChaskiDB: when several clients wrote or deleted the same record at once, readers could see one version and the restart brought back another. Disk and memory now change in the same order.
- ChaskiDB: merging two nodes, deleting a node with its edges, replacing an edge and restoring a snapshot are stored completely or not at all. Replacing an edge with an invalid one no longer ends the old edge.
- Avro streams refused JSON events with an integer in any field.
- Avro streams whose schema references another one refused every event. A referenced type must be the top level of its schema, and registration now says so.
- The compatibility check of Avro schemas did not look inside referenced schemas, so it accepted incompatible changes there.
- An event of a few bytes could make the broker take about 500 MB of memory, if its Avro schema had an array of `null` or of records without data. Such schemas are now refused, at registration and at publication.
- Paging through `GET /v1/namespaces/{ns}/streams/{stream}/events` could miss events in streams with several partitions, and repeat events when their times were out of order (#286). The response now has `next_cursor` and `has_more`. **Clients that compute the next `from_sequence` from a page must send `next_cursor` back as `cursor` instead.** Requests with `from_sequence` and `limit` still work. The SDKs have `iter_events` and `read_event_page` (Python) and `iterEvents` (TypeScript) for whole streams.
- Pages of `GET /v1/namespaces/{ns}/streams/{stream}/events` were sorted by event time, so events of one partition could come in another order than in the log. They now follow the log. Partitions are still mixed by time.
- Publishing no longer waits while a consumer, a pipe or a history request reads events of the same partition from the log.
- Memory no longer grows with the size of the retained log. Only the segment that takes new events keeps its index in memory. Earlier versions needed about 6 to 8 GiB of memory per TiB retained. The files on disk are the same.
- `lakehouse_sink` started again at the first batch after a restart and replaced the files of the earlier run. Two connectors with the same table replaced each other's files as well. Batch numbers now only go up, even if a loader takes files away.

## [0.10.5] - 2026-12-27 (Pre-GA)

### Security
- An event of a few bytes could make the broker take a large amount of memory, if its Avro schema had an array of `null` or of records without data. Such schemas are now refused, at registration and at publication. **Streams that already use one refuse their events until the schema changes.**

### Fixed
- ChaskiDB: when several clients wrote or deleted the same record at once, readers could see one version and the restart brought back another. Disk and memory now change in the same order.
- ChaskiDB: merging two nodes, deleting a node with its edges, replacing an edge and restoring a snapshot are stored completely or not at all. Replacing an edge with an invalid one no longer ends the old edge.
- Avro streams refused JSON events with an integer in any field.
- Avro streams whose schema references another one refused every event. A referenced type must be the top level of its schema, and registration now says so.
- The compatibility check of Avro schemas did not look inside referenced schemas, so it accepted incompatible changes there.

## [0.10.4] - 2026-12-26 (Pre-GA)

### Fixed
- A client that disconnected during a publication and then repeated it could have the event stored twice, mostly in streams with `sync_on_publish`. The broker now completes what it began. The event keeps its place in `CHASKI_MAX_INFLIGHT_PUBLISH` until then, and at most 64 MiB of events are on their way to the log.
- A client that disconnected during a compaction could make the broker forget which events it had received. Repeating a compacted event after a restart then stored it again.

## [0.10.3] - 2026-12-25 (Pre-GA)

### Fixed
- Several features read at most 500 events of a stream, or 8 MiB, and did not say so. The events were stored, but these features did not see them:
  - **Sagas:** after a restart, newer sagas were missing and others came back in an earlier state. Sagas outside the `default` namespace never came back. All are restored now.
  - **`chaski snapshot export` and `GET /admin/v1/streams/{ns}/{name}/snapshot`:** the export is now the whole stream unless `limit` is given. **Repeat the exports of streams with more than 500 events that you keep as backups.** Events are in log order within each partition, no longer in time order.
  - **`GET /admin/v1/audit/export`:** same change. The default was 500 events.
  - **Stream queries** (`chaski_query_stream` and the HTTP query) scan up to `scan_limit` events, as documented. The new `complete` field is `false` when the scan stopped before the end of the stream.
  - **Replays, replay comparisons and evaluations** go up to their `limit`, and `complete` says whether that covered the streams. **A CI job must check `complete` as well as `gate_passed`:** the gate judges only the events that were read. Replayed events keep the log order of their partition. The evaluation history returns the newest reports.
  - **The causation graph** looks for a task or correlation in the first 50,000 events of each stream. `complete` is `false` when events were left out.
  - **The execution journal** finds steps after the 500th. Before, such a step ran again. A read error is reported and no longer looks like an empty journal.
  - **DLQ inspection and redrive** apply the group and sequence filters to the whole DLQ.
- A snapshot restore accepts files over 2 MiB.
- MCP `events/poll` and webhook triggers could skip events in streams with several partitions, or when event times were out of order, and stopped for good at a page of expired events. **In a stream with several partitions, `nextCursor` is now text**, such as `"0:12,1:5"`. Send it back unchanged. A number other than 1 is refused there. Streams with one partition keep their numbers. Each event has its `partition`.
- An A2A task status carries its time in `timestamp`, as RFC 3339 text, the way A2A 1.0 defines it. Earlier versions sent `timestampNs`, which clients that check the format refuse. Chaski still reads that field from other brokers. **Clients that read `timestampNs` must switch to `timestamp`.**
- The guides state the right number of MCP tools, 25, and no longer promise an A2A gRPC binding.
- The runtime guide states how much memory the log index needs for retained data, about 6 to 8 GiB per TiB.
- Compaction and retention could remove a new event before its deduplication receipt was on disk. If the broker then died, a retry of that event was stored again. Receipts are now written first. Two limits remain: if they cannot be written, such as on a full disk, retention still removes old events; and an event published while a compaction starts can still lose its receipt in a crash.

## [0.10.2] - 2026-12-24 (Pre-GA)

### Fixed
- Semantic deduplication (`/v1/events/guarded-publish`, `/v1/events/idempotency/*`) compared vectors of different embedding models, so a guarded publish could take a new event for a duplicate and not store it. Vectors are now compared only when their `embedding_model` is the same. Requests that leave it out are still compared with each other, so declare it before changing models.
- `chaski_memory_upsert` works without `agent_id`, as its schema says, and uses the calling agent.
- Every `/a2a/v1/*` route refuses an unsupported `A2A-Version`. Before, only the two message routes did.

### Security
- With enforcement on, the MCP memory tools reach only the memories of the calling agent. Before, agents in the same namespace could read and replace the memories of each other. Naming another agent is refused, except for administrators. Agents that shared memories this way need a stream or a common credential.
- **Upgrade note:** on a broker with enforcement on, an agent no longer finds entries saved under another `agent_id`, including its own full subject (`agent:a` instead of `a`). They are kept, and an administrator still sees them. To give them back to the agent, save them again as an administrator under its short name, with a new ID, and delete the old entries.
- A memory ID in use by one agent cannot be taken over by another, on every broker.

## [0.10.1] - 2026-12-23 (Pre-GA)

### Fixed
- The Linux archives run on systems with glibc 2.35 or later, such as Ubuntu 22.04. Those of 0.10.0 need glibc 2.38. The container image was not affected.
- `chaski server` accepts `--init-split-storage` and `--migrate-split-storage <OLD_DATA_DIR>`. Only `chaski-server`, which is not in the archives or the image, had them.
- The release workflow keeps notes written by hand.

## [0.10.0] - 2026-12-23 (Pre-GA)

> This version changes defaults, permissions and API formats. Read the upgrade notes first.

### Upgrade notes
- A broker without an administrator credential now listens on loopback only. Set `CHASKI_STREAM_ADMIN_TOKEN_FILE`, or `CHASKI_ALLOW_INSECURE_LISTEN=true` on an isolated network.
- `x-client-cert-subject` counts only together with `CHASKI_MTLS_PROXY_SECRET`.
- Once enforcement is on, every route needs a credential, including metrics and API descriptions. Give Prometheus a key with the `metrics` role.
- Audit chains that an earlier version restarted contain a real break, which verification now reports.
- With enforcement on, `/ai/v1/*` accepts AI Gateway virtual keys and administrators, not other API keys.
- The default durability is now comparable to Kafka's: no publication waits for a disk sync unless you ask for it. Deduplication receipts of streams without `sync_on_publish` used to be synced one by one and now follow the background sync of their events. See [durability levels](docs/guides/runtime.md#durability-levels).
- `CHASKI_AUDIT_DURABILITY=required` makes each authorized publish wait until its audit entry is on disk. It is then refused with 503 if the audit log is unavailable or overloaded, and with 507 if storage is full. The restricted profile always does this.
- MCP upstreams on private addresses need `allow_private_urls`.
- With enforcement on, creating a schedule through MCP needs an administrator role in the namespace, as creating a pipe does.
- Back up `security.redb` before upgrading. PII subject keys move to a new layout that earlier builds cannot read.
- The Helm chart needs the `chaski-credentials` Secret and installs a NetworkPolicy.
- Two append lanes are on by default in standalone brokers. `CHASKI_SEGMENT_WRITERS=0` turns them off.
- Webhooks, schedules and AI Gateway keys of 0.9.0 move to `control-plane.redb` at the first start of a standalone broker. You can delete `schedules.json` and `ai_keys.json` once you no longer need to go back.
- A2A treats `messageId` as unique within a namespace. Repeating a message returns the task it created, and reusing the ID for different content is refused. A `taskId` must name an existing task.
- The names `_sys.tasks` and `agent.<agent_id>.tasks` belong to the broker. On a closed broker, only global administrators can create, write or delete them, and an agent key can read its own task stream but not that of another agent.
- A2A `SendMessage` and `message:send` answer with `{"task": …}`, and streams with `task` and `statusUpdate` items, as A2A 1.0 defines. The method names of earlier versions (`message/send`, `message/stream`) keep the old format. Update the Chaski SDKs together with the broker.
- HTTP errors of `/a2a/v1/*` are objects with `code`, `status`, `message` and `details`, not strings.
- MCP `server/discover` lists `supportedVersions` instead of `protocolVersions`. Notifications get 202 without a body.
- After a rollback, earlier versions do not show tasks. They return with the next upgrade.
- API keys of 0.9.0 keep working. Their secrets have less randomness than current ones, so issue new keys when convenient.
- The administrator token operates the broker. It does not read or publish events: use an API key or a stream grant.
- In a cluster, register webhooks, webhook sources, MCP triggers, schedules, pipes and AI gateway keys again. Earlier versions kept them on one node, and those records are not used. A warning at startup counts them.
- In a cluster, every member needs the same Master KEK.
- In a cluster, write KV entries and AI prices again. Values that one node stored on its own are not used.

### Security
- HTTP, gRPC, MCP and A2A share one authentication boundary. Routes without a rule need a global administrator.
- Every external event passes the same authorization, guardrail, provenance and PII checks, whichever protocol carries it.
- API keys, policies, enforcement and the audit chain survive restarts. Audit verification covers the whole chain.
- Tool sandbox policies apply to the authenticated agent. MCP and A2A callers stay inside their namespaces.
- Outbound requests check the address after DNS resolution. The egress firewall reads URLs with the parser of the HTTP client.
- PII subject IDs are limited to 256 bytes, and a new subject no longer rewrites the keys of all others.
- An AI Gateway key is always held to its budget, model list and namespace.
- AI calls reserve budget for the prompt and `max_tokens`, and are charged even if a guardrail withholds the answer or the client disconnects.
- History reads stay within 8 MiB on streams with many partitions. Finished tasks are forgotten once 20,000 tasks are in memory.
- Raft peer RPCs need a shared secret outside an open loopback cluster.
- A replayed inbound webhook is deduplicated.
- `/v1/events/guarded-publish` checks the caller's permission and applies the same guardrail, provenance and PII checks as every other publish. A failed publish no longer makes the retry count as a duplicate.
- The semantic cache, storm guard and semantic idempotency routes are limited to the caller's namespaces. Drift contracts, counters and decision logs need an administrator.
- An agent key can report progress on the tasks assigned to that agent, and on no others. Before, only a global administrator could.
- A task that waits for an approval continues only through the decision, not through a direct transition.
- Outbox batches are limited to 10,000 events.
- MCP listings leave out streams, schedules and pipes the caller may not read. Requesting a human approval over MCP is limited to the caller's namespace.

### Fixed
- A stop signal no longer waits for connected consumers to leave. The broker gives open streams 5 seconds, then writes its final state and exits. It used to run until it was killed.
- The Helm chart limits the `meta.redb` cache to 256 MiB, and to 64 MiB in the lightweight profile. That cache could outgrow the 512 MiB memory limit of the lightweight profile.
- The Helm chart has a startup probe. Kubernetes used to restart a broker that needed more than about 30 seconds to start, for example with much data or a slow disk.
- The grounded semantic cache (`/v1/ai/cache/*`) compared vectors of different embedding models and could return an unrelated answer. Entries, lookups and events now accept `embedding_model`, and only vectors with the same value are compared. Requests that leave it out are still compared with each other, so declare it before changing models.
- A broker that becomes leader again continues the audit chain from the last stored entry, not from its own last write.
- A write that failed on a full disk could corrupt the partition, and the events stored after it could be lost at the next restart. A failed append is now undone.
- A failed write no longer stops its append lane. With lanes on, publishing used to fail until the next restart, even after space was freed.
- With `sync_on_publish`, an event needs one disk sync instead of two, and consecutive syncs are faster because the space is written ahead. Versions before this one treat that space as a damaged end after a crash, and cut it off.
- The background sync no longer holds the partition, so publishing goes on while the disk works.
- After a power loss, a consumer group ahead of the log no longer skips new events, and an event that was lost can be published again.
- After a failed disk sync, the partition refuses writes until the broker restarts.
- A partition damaged before intact events refuses to open instead of dropping them. Bytes removed from a damaged end are kept in a separate file.
- A segment file cut short during creation, or index files that cannot be written, no longer keep the broker from starting.
- MCP `2026-07-28` and A2A 1.0 clients built with the official SDKs can use the gateways. Before, tool calls ran but the client reported an error. Unsupported protocol versions are refused.
- An A2A stream sends every state of the task until it ends or waits for input. It used to stop after the first.
- An MCP call approved by a person runs, once, when the agent repeats it. Before, it asked for another approval. The agent is told about each decision.
- An agent can finish a task as soon as it receives it. This used to be refused with 409.
- A client that disconnects no longer leaves a task halfway, with its slot taken.
- A task record that cannot be read no longer keeps the broker from starting.
- Agents whose ID contains a slash, such as a SPIFFE ID, can receive tasks.
- A task cannot start below a canceled one.
- The Helm chart can be upgraded with `--reuse-values` from versions without `metaCacheMib` and `startupProbe`.
- In quorum mode, a record no longer uses up a delivery attempt, or reaches the dead-letter stream, before a consumer received it. This needs one more replicated write per delivery, which lowers the delivery rate of a consumer group.
- Agent memory survives a restart. It is kept in `memory.redb`, and expired entries are erased. The ID of an entry cannot be reused from another namespace while the entry exists.
- A task that ends frees its agent's slot and sends one final A2A event, whether it completes, fails, is refused, is canceled or misses its deadline.
- Canceling a task cancels the tasks below it first. If the broker dies halfway, the task stays open and can be canceled again.

### Added
- `Broker::close` flushes an embedded broker and returns once its directory can be opened again. Dropping it could leave the directory locked for a moment.
- `CHASKI_META_CACHE_MIB` limits the memory the broker uses to cache `meta.redb`. The default stays at up to 1 GiB.
- [Action ledger](docs/guides/action-ledger.md): an agent asks before an action with external effects. If it disappears without reporting, the action is marked uncertain and is not repeated until someone has checked. Available over HTTP, in the Python client and as the MCP tools `chaski_action_begin`, `chaski_action_finish` and `chaski_action_resolve`.
- [Stream forks](docs/guides/stream-forks.md): an agent works on a private copy of a stream from any earlier event, then promotes the result or lets it expire. Available over HTTP and as the MCP tools `chaski_fork_stream` and `chaski_promote_fork`.
- The `chaski` crate re-exports the other crates, one feature each.
- Storage limits: disk pressure thresholds, namespace and stream quotas (`CHASKI_STORAGE_LIMITS`). A refused write returns HTTP 507 or gRPC `RESOURCE_EXHAUSTED`.
- Webhooks, schedules, pipes, inbound webhook sources, MCP triggers and AI Gateway keys survive restarts.
- [Tasks](docs/guides/tasks.md) are delivered to the assigned agent on a stream, can be refused after they started, and survive restarts together with their approvals.
- The web console has a sign-in page.
- Events returned by stream queries and by the MCP tool `chaski_query_stream` carry the `schema_id` they were written with.
- A guarded publish invalidates the semantic cache entries that depend on the changed data. `/v1/ai/cache/feedback` adjusts the similarity threshold.
- Experimental cluster settings from the environment: `CHASKI_CLUSTER_NODE_ID`, `CHASKI_CLUSTER_PEERS`, `CHASKI_CLUSTER_QUORUM`.
- Index files of the active segment stay open between writes, and `CHASKI_COMMIT_LINGER_US` also applies to append lanes.
- `/openapi.json` declares authentication and now covers every public route, including API keys, policies and schemas. Two `/contracts` operations that never existed are gone.
- GitHub Actions are pinned by commit. Releases include an SBOM and build provenance.
- **Raft quorum engine (`chaski-log`, `chaski-core`, `chaski-server`)**
  - Parallel fan-out with commit at quorum, group commit of proposals, apply-time deduplication (`DedupKey`), a leader no-op that commits inherited entries, and `RaftNode::resign()`.
  - `Broker::open_quorum` replicates stream definitions (with their original `stream_id`) and idempotency receipts through an `ApplyHook`. `Broker::create_stream_replicated` returns after a majority holds the stream.
  - The quorum server now elects a leader and heartbeats on its own. Set `CHASKI_CLUSTER_AUTO_ELECT=false` (or `ClusterConfig::auto_elect = false`) to elect by hand through `/admin/v1/cluster/elect`.

- **Replicated consumer-group state.** Cursors, in-flight leases, ACKs (with audit receipts), NACK/retry/dead-letter transitions and manual seek/reset are Raft entries applied identically on every member. After a change of leader the new leader redelivers unacknowledged records once, and never an acknowledged one. Only the leader dispatches and acknowledges; a follower answers 503.
- **A new leader serves only after it applied what was acknowledged before its term** (`RaftNode::is_serving`). Requests wait up to 2 s for it, then answer a retryable 503.

- **Control-plane replication hook.** `Broker::open_quorum_with` registers a `ControlHandler` per kind prefix before recovery, and `Broker::replicate_control` returns after a majority committed the change and this node applied it. Permissions and schemas plug into it instead of writing locally.

- **Replicated schema registry.** In quorum mode every registry write (register, delete version/subject, compatibility config, metadata) is a Raft entry applied in order on every member, so a new leader holds the same schemas, IDs and compatibility history. A refused schema is answered as a client error; only a storage failure faults a node. A follower or a leader without a majority answers HTTP 503 (`error_code` 50003).

- **Replicated permissions.** In a cluster, API keys, ACL rules, stream grants, enforcement, egress, guardrail, sandbox, provenance and audit policies are Raft entries. A change made on one member holds on all of them and after a change of leader. Two simultaneous changes cannot overwrite each other. Members other than the leader answer 503 to a change.
- **Votes before an action.** `CHASKI_ACTION_APPROVALS='payments.*=2'` makes the action ledger wait until others approve. One vote against rejects. New route `/admin/v1/actions/{ns}/{action_id}/vote` and MCP tool `chaski_action_vote`.
- The action ledger is replicated in a cluster.
- **Replicated registrations.** In a cluster, schedules, pipes, outbound webhooks, webhook sources, MCP triggers and AI gateway keys survive the loss of the node that accepted them. AI gateway keys with a budget are served by the leader only.
- KV entries and the AI price catalog are replicated in a cluster. A compare-and-swap is decided by the leader on the current version.
- `tools/check_power_loss.py` cuts the power of a virtual machine and checks that confirmed synced events survive.

### Changed
- aes-gcm 0.11, sha2 0.11, Vite 8 and TypeScript 7. Data sealed by earlier versions stays readable.
- `ClusterStatus` reports `log_base`. The Raft log can drop applied entries, but nothing does so automatically yet.
- `Broker::reset_cursor` is now `async`.
- A follower, or a leader without a majority, answers HTTP 503 / gRPC `Unavailable` instead of 500.
- Deleting a stream is refused on a clustered broker; delayed messages are unsupported in quorum mode.

### Not yet replicated
- PII data keys, agent memory, objects, the knowledge graph, the durable inbox and registered MCP servers stay on the node that stored them; snapshots are not transferable between nodes. The Raft log would keep a copy of a PII key that crypto-shredding must destroy.

## [0.9.0] - 2026-12-22 (Pre-GA Consolidation)

> **Version Policy:** All capabilities previously tracked across `0.9.0`–`1.3.0` plus the AI-Native Governance, Agentic Commerce, and Security Hardening work are consolidated into **`0.9.0` (Pre-GA)** with **zero features removed**. `1.0.0` GA is reserved until full enterprise production acceptance criteria (predictable NVMe tail latency, multi-node Raft failover with remote snapshots across independent hosts, and final unified security-boundary sign-off) are completed.

### Added (AI-Native Governance, Agentic Commerce & Research)
- **Agentic Commerce Broker (`chaski-auth`, `chaski-server`, `sdks/`, `examples/`)** (`#224`)
  - Cryptographic Ed25519 `CommerceMandate`, co-signed `CommerceAgreement`, and `EvidenceBundle` verification endpoints (`/v1/commerce/{mandates/verify,agreements/verify,evidence/build,evidence/verify}`), runnable B2B negotiation demo, and pluggable external MCP payment rail adapter (`x402-usdc`, `google-ap2`, `openai-acp`, `pix-br`) verified live through `McpProxy` + `ToolSandbox` Auto-HITL.
- **Five P2 AI-Native Governance Engines (`chaski-gateway-ai`, `chaski-schema`, `chaski-agents`, `chaski-server`, `sdks/`)** (`#225`, `#226`)
  - **Event-Driven Semantic Cache Invalidation & Decision Replay** (`/v1/ai/cache/*`) with explicit field-filtered dependencies, implicit spatial invalidation (`GeoBoundingBox` + dynamic top-K Haversine `GeoRadiusScope` `R_k`), and `DecisionEvidenceRecord` logs.
  - **Semantic Contract Drift Detection** (`/v1/schemas/drift/*`) catching business-meaning, enum, unit, policy, and runtime data drift on structurally identical schemas.
  - **Semantic Idempotency & Multi-Source Event Deduplication** (`/v1/events/idempotency/*`) distinguishing exact duplicates, same-source semantic duplicates, and independent multi-source corroborations.
  - **Minimum Sufficient Context Selector** (`/v1/context/select`) using cost-aware submodular MMR with early stopping at `1 - epsilon`.
  - **Event Storm Prevention** (`/v1/events/storm/*`) halting indirect multi-agent cycles, hop-depth loops, and fan-out storms (`409 Conflict` + `cycle_path`).
  - Full Python & TypeScript SDK parity + reproducible Montreal YUL POI benchmark (`examples/research-semantic-cache-invalidation/`).

### Added (Security Hardening, Storage & Cluster Prep)
- **Security Hardening & Supply-Chain Controls** (`#218`, `#219`, `#220`, `#221`, `#222`)
  - Persisted security policies, API keys, RBAC rules, webhooks, schedules, and AI virtual keys; HTTP/gRPC/MCP security parity; mandatory authenticated `ToolSandbox`; DNS-pinned SSRF egress firewall on webhooks, OTLP, MCP, and A2A; audit chain restart hydration & >500 pagination; strict `CHASKI_MASTER_KEK_B64` validation; SHA-pinned GitHub Actions + SPDX SBOM + SLSA build provenance; authenticated Raft HTTP transport; persistent `.idx`/`.tix` handles and group-commit writer lanes.

### Added (Consolidated from prior 0.9.x–1.3.x milestones)
- **Event-Driven DAG Workflow Orchestrator (`chaski-agents`, `chaski-server`)** (`#142`)
  - Deterministic Kahn topological sorting with cycle/self-loop detection, automatic parallel fan-out (`ready_nodes`), dependency-driven fan-in (`newly_ready`), failure propagation (`skipped`), and event-sourced audit trail (`_sys.dags`).
- **Versioned Agent Prompt Registry (`chaski-agents`, `chaski-server`)** (`#143`)
  - Immutable prompt versions with automatic `{{variable}}` extraction, SHA-256 content pinning, mutable aliases (`production`, `canary`, `staging`), strict/lenient rendering, and exposure in `/llmapi.json`.
- **Native AsyncAPI 3.0 & LLMAPI / `llms.txt` Discovery (`chaski-server`)** (`#152`, `#153`)
  - `GET /asyncapi.json`, `POST /v1/asyncapi/import`, `GET /llmapi.json`, `GET /llms.txt`, and `GET /llms-full.txt`.
- **SSRF & Egress Firewall + Data-Plane Guardrails (`chaski-auth`, `chaski-server`)** (`#147`, `#148`)
  - Blocks private/loopback/link-local/cloud-metadata/CGNAT targets; inspects payloads for secrets and prompt-injection signatures.
- **Native Outbound Webhooks, Portable NDJSON Snapshots, Weighted Canary Splits & Web Console v7/v8** (`#128`, `#129`, `#130`, `#135`, `#136`, `#137`)
- **Broker-Managed Outbox Batch Flush, Consumer Inbox Dedup, Agent Health Circuit Breakers & Deployment Pack** (`#116`, `#117`, `#118`, `#119`, `#124`)
- **Visual `README.md` Redesign & `Developed by Daath.ai` Attribution** (`#227`, `#228`).

## [0.8.0] - 2026-12-14

### Added
- **Web Console v6 (`web/`)** (`#105`)
  - Added **Evals & Budgets** tab (`web/src/EvalAndBudgetsV6.tsx`) with interactive Baseline-vs-Candidate Eval Drift Gate runner, field-level diff table, `_sys.evals` history viewer, and Two-Phase Budget Guard live Reserve/Settle/Release dashboard (`web/dist/index.html` 327.79 kB, 92.76 kB gzip).
- **Native MCP Tools for Eval Drift Gate & Two-Phase Budget Guard (`chaski-gateway-mcp`, `chaski-server`)** (`#106`)
  - Added `chaski_eval_compare`, `chaski_budget_reserve`, `chaski_budget_settle`, and `chaski_budget_release` as built-in MCP `2026-07-28` server tools sharing the live `BudgetGuard` with REST APIs.
- **Python & TypeScript SDK Parity (`sdks/python`, `sdks/typescript`)** (`#107`)
  - Added typed wrappers for `eval_compare`, `eval_history`, `upsert_budget`, `list_budgets`, `get_budget`, `reserve_budget`, `settle_budget`, and `release_budget`.
- **Embedded OpenAPI 3.1 Spec Sync (`chaski-server`)** (`#108`)
  - Updated `GET /openapi.json` and `GET /docs` with all v0.6–v0.8 endpoints (`/admin/v1/windows`, `/admin/v1/gathers`, `/admin/v1/context/compile`, `/admin/v1/reflection/policies`, `/admin/v1/evals/*`, `/admin/v1/budgets/*`).
- **EDAA Support-Triage Reference Example (`examples/edaa-support-triage/`)** (`#109`)
  - Added runnable zero-dependency Python workflow (`run_triage_demo.py` + `README.md`) and integrated Rust E2E test (`edaa_support_triage_e2e.rs`) combining Schema Reflection, Two-Phase Budget Guard, Event-Sourced Saga with reverse compensation, and Eval Drift Gate.

## [0.7.0] - 2026-12-14

### Added
- **Web Console v5 (`web/`)** (`#94`)
  - Added **Patterns & Context** tab (`web/src/AgentPatternsV5.tsx`) for managing Event Coalescing Windows, Scatter-Gather Barriers, Schema Reflection Policies, and testing the Token-Budgeted Context Compiler interactively, plus direct OpenAPI Explorer (`/docs`) sidebar shortcut (`web/dist/index.html` 318.57 kB, 90.98 kB gzip).
- **Python & TypeScript SDK Parity (`sdks/python`, `sdks/typescript`)** (`#95`)
  - Added typed wrappers for Coalescing Windows, Scatter-Gather Barriers, Context Engineering Compiler, and Schema Reflection Policies.
- **Agentic Evaluation & Regression Replay Harness (`chaski-core`, `chaski-server`)** (`#96`)
  - `run_eval_compare` and `list_eval_history` comparing `baseline_stream` vs `candidate_stream` grouped by case key with field-level semantic drift detection, `pass_rate` CI gating (`min_pass_rate`), and `_sys.evals` audit trail (`POST /admin/v1/evals/compare`, `GET /admin/v1/evals/history`).
- **Event-Driven Two-Phase Budget Reservation & Settlement Guard (`chaski-agents`, `chaski-server`)** (`#97`)
  - `BudgetGuard` supporting atomic `reserve` (`402 Payment Required` on breach), `settle`, `release`, and TTL expiry so parallel fan-out agents cannot overrun USD/token caps, with full audit events on `_sys.budgets` (`/admin/v1/budgets/*`).
- **CLI Support for Agentic Patterns & CI Eval Gate (`chaski-cli`)** (`#98`)
  - Added `chaski window {list,create,delete}`, `chaski gather {list,create,get}`, `chaski reflection {list,create,delete}`, and `chaski eval {compare,history}` (exiting non-zero when `gate_passed != true`).

## [0.6.0] - 2026-12-13

### Added
- **Event-Sourced Saga Orchestrator (`chaski-agents`, `chaski-server`)** (`#72`)
  - `SagaOrchestrator` persisted on `_sys.sagas` with LIFO reverse compensation, `Escalated` state for compensation failures, and full `rebuild_from_log` crash recovery.
  - REST API: `GET/POST /admin/v1/sagas`, `GET /admin/v1/sagas/{id}`, and step transition endpoints.
- **Event Coalescing, Debouncing & Windowed Micro-Batching Engine (`chaski-core`, `chaski-server`)** (`#82`)
  - `CoalescingWindowEngine` implementing the Funnel → Partition → Filter → Coalesced Batch pipeline (`max_events`, `max_wait_ms`, `debounce_ms`) with live 50 ms flush ticker and Admin REST API (`/admin/v1/windows`).
- **Scatter-Gather / Fan-In Barrier Coordinator (`chaski-agents`, `chaski-server`)** (`#83`)
  - `GatherCoordinator` supporting `All`, `Quorum(N)`, and `BestEffort` fan-in policies, automatic timeout sweeping, and `chaski.gather.completed` event emission (`/admin/v1/gathers`).
- **Context Engineering Compiler & Token-Budgeted Context Packs (`chaski-server`)** (`#84`)
  - `POST /admin/v1/context/compile` assembling deterministic, token-budgeted context packs from recent stream events, semantic vector memory recall, active tasks, and sagas.
- **Schema-Guided Self-Correction / Reflection Loop (`chaski-core`, `chaski-server`)** (`#85`)
  - `ReflectionGuard` intercepting schema validation failures on publish, emitting structured `chaski.schema.repair_requested` events with validation error + expected schema + rejected payload + `x-chaski-repair-attempt`, and parking into DLQ (`chaski.schema.repair_exhausted`) once `max_repair_attempts` is exhausted (`/admin/v1/reflection/policies`).
- **Native MCP Tools for Sagas, Schedules & Event Pipes (`chaski-gateway-mcp`, `chaski-server`)** (`#80`)
  - Added 6 built-in MCP tools (`chaski_saga_start`, `chaski_saga_get`, `chaski_schedule_create`, `chaski_schedule_list`, `chaski_pipe_create`, `chaski_pipe_list`).
- **Embedded OpenAPI 3.1 Spec & Air-Gap Interactive API Explorer (`chaski-server`)** (`#79`)
  - `GET /openapi.json` and zero-CDN interactive `GET /docs` explorer embedded directly in the single binary.
- **Python & TypeScript SDK Parity (`sdks/python`, `sdks/typescript`)** (`#73`)
  - Added typed wrappers for Vector Memory, Stream Query, Semantic Routing, Schedules, Event Pipes, Sagas, and OTLP/NDJSON export.
- **Web Console v4 (`web/`)** (`#74`)
  - Added Event Pipes Manager & Saga Orchestrator Monitor tab rebuilt into the single-binary `web/dist/index.html` bundle.
- **Automated Multi-Platform Release Workflow (`.github/workflows/release.yml`)** (`#81`)
  - Matrix release builds for `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin` with `.tar.gz` + `.sha256` checksums and automated GHCR Docker image publishing.

## [0.5.0] - 2026-12-13

### Added
- **Native MCP Tools for Vector Memory & Stream Query (`chaski-gateway-mcp`, `chaski-server`)**
  - Added `chaski_memory_upsert`, `chaski_memory_search`, and `chaski_query_stream` as built-in MCP `2026-07-28` server tools sharing the live `VectorMemoryStore` with REST APIs.
- **Declarative Event Pipes & Stream Routing Rules (`chaski-core`, `chaski-server`)**
  - `EventPipeEngine` routing matching events from `source_stream` to `target_stream` by `event_type` (exact or wildcard prefix like `billing.*`) and JSON payload predicates (`FieldFilter`).
  - Preserves `causation_id`, `correlation_id`, `traceparent`, stamps deterministic derived IDs, supports `override_event_type` + `add_headers`, and enforces self-loop rejection + `max_hops` anti-loop protection.
  - REST API (`GET/POST /admin/v1/pipes`, `DELETE /admin/v1/pipes/{id}`) hooked live into HTTP event publishing.

## [0.4.0] - 2026-12-12

### Added
- **Agent Long-Term Vector Memory Store (`chaski-agents`, `chaski-server`)**
  - `VectorMemoryStore` scoped by `(namespace, agent_id, session_id)` with hybrid cosine-similarity top-K recall, tag filtering, metadata, TTL expiration & pruning, and `_sys.memory` audit trail.
  - REST API: `POST /admin/v1/memory`, `POST /admin/v1/memory/search`, `GET/DELETE /admin/v1/memory/{id}`.
- **Stream Query, Filter & Group-By Aggregation Engine (`chaski-core`, `chaski-server`, `chaski-cli`)**
  - `query_stream` supporting envelope filters, dotted JSON payload predicates (`eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `contains`, `exists`), time ranges, and `group_by` bucket counts.
  - REST endpoint `POST /v1/namespaces/{ns}/streams/{stream}/query` and `chaski query` CLI command.
- **Multi-Node HTTP Raft Transport (`chaski-server`)**
  - Real `HttpRaftTransport` calling `/internal/raft/{vote,append}` + `ClusterConfig` and `spawn_server_with_cluster`.
  - Live 3-node TCP/HTTP `chaski-server` E2E cluster test validating election, replication across all 3 nodes, and live leader failover.
- **Web Console v3 (`web/`)**
  - Added **Memory & Query** tab with interactive **Vector Memory Explorer** and **Stream Query Playground**, rebuilt into `web/dist/index.html` (`300.48 kB`, `87.90 kB` gzip).

## [0.3.0] - 2026-12-11

### Added
- **Recurring Event Scheduler & Cron Workflow Timers (`chaski-core`, `chaski-server`, `chaski-cli`)**
  - `EventScheduler` with lightweight cron/interval expression parser (`@every <N><ms|s|m|h>`, `@minutely`/`@hourly`/`@daily`, `*/N * * * *`), deterministic run IDs, missed-fire coalescing, `max_runs` auto-pause, and `_sys.timers` audit stream.
  - REST API (`/admin/v1/schedules/*`) and CLI (`chaski schedule {list,create,pause,resume,trigger,delete}`).
- **Vector Semantic Routing & In-Memory Semantic Cache (`chaski-agents`, `chaski-gateway-ai`)**
  - Air-gap-ready `CosineSemanticRouter` (L2-normalized word unigram + character trigram feature hashing + pluggable `EmbedderFn`) wired into `AgentRegistry` and exposed via `POST /admin/v1/agents/route/semantic`.
  - `InMemorySemanticCache` with cosine similarity threshold, TTL, capacity cap, and hit/miss stats wired into `AiGateway`.
- **OpenTelemetry OTLP/HTTP Trace Exporter & NDJSON Audit Export (`chaski-core`, `chaski-server`)**
  - `causation_graph_to_otlp_json` (`opentelemetry.proto.trace.v1.TracesData`) + W3C `traceparent` propagation on HTTP publish.
  - Endpoints `GET /admin/v1/traces/otlp`, `POST /admin/v1/traces/otlp/push`, and `GET /admin/v1/audit/export` (`application/x-ndjson`).
- **Web Console v2 (`web/`)**
  - Added **Schedules & Timers** and **Cluster, Burst & CDC** control plane tabs (Raft node status/election, AI Token-Storm Burst telemetry, Semantic Intent Router Lab, CDC viewer, and OTLP/NDJSON export links) rebuilt into the single-binary `web/dist/index.html` bundle.

## [0.2.0] - 2026-12-11

### Added
- **Core Log & Broker (`chaski-log`, `chaski-core`)**
  - Append-only segmented log with CRC32 framing, configurable fsync policies, compaction, retention, and crash-recovery guarantees.
  - Durable consumer groups, visibility timeouts, ack/nack with backoff, per-group DLQ routing (`x-chaski-dlq-group`), delayed/scheduled delivery, TTL, and request-reply.
  - Idempotency Payload-Hash Guard (`IdempotencyConflict` / HTTP `409` / gRPC `ALREADY_EXISTS`).
  - Durable Execution Journal (`ExecutionJournal` on `_sys.journal.<task_id>`) and `KeySharedDispatcher`.
- **Schema Registry & Governance (`chaski-schema`)**
  - Confluent-compatible REST API supporting JSON Schema, Apache Avro, and Protobuf behind a unified `SchemaFormat` trait.
  - Compatibility modes (`NONE`, `BACKWARD`, `FORWARD`, `FULL` + `_TRANSITIVE`), PII field markers, soft delete, diff/lint CLI.
  - Consumer-Driven Contracts (`CdcRegistry`), Tool Schema Registry, and `UpcasterPipeline`.
- **Agent Layer (`chaski-agents`)**
  - Agent Registry with capability-based load balancing and concurrency limits.
  - Task Lifecycle FSM (`submitted -> working -> input-required -> completed/failed/canceled`) with cascading cancellation, steering, and HITL approvals with cryptographic `args_sha256` TOCTOU binding, timeout watcher, and first-decision-wins late-decision guard.
  - Publish/Delivery Interceptor Chain (loop/causation cycle detection, deadlines, budgets, rate limits, PII redaction).
  - Shared versioned KV store (CAS) and Object Store.
- **Built-in AI Gateway (`chaski-gateway-ai`)**
  - OpenAI-compatible HTTP + SSE streaming endpoint with pluggable providers (OpenAI-compatible, Anthropic, Ollama, vLLM, deterministic `MockEchoProvider`).
  - Virtual keys, fallback chains, circuit breakers, exact-match cache, pre/post guardrails (`PromptInjectionGuardrail`, `PiiRedactionGuardrail`, `JsonOutputGuardrail`), and `_sys.audit.llm` audit stream.
  - Atomic `Reserve -> Settle / Release` Budget Reservation Saga (`reserve_budget`, `settle_budget`, `release_budget`).
  - Token-Storm Burst Circuit Breaker with priority lanes (`Critical`, `Interactive`, `Batch`) and load shedding.
- **Native Gateways (`chaski-gateway-mcp`, `chaski-gateway-a2a`)**
  - MCP `2026-07-28` Server & Proxy (with `2025-11-25` shim), SSRF CIDR guard, `events/poll`, HMAC-SHA256 serverless webhook triggers, and cross-gateway prompt-injection/PII guardrails.
  - A2A `v1.0` Server & Client Federation with signed `/.well-known/agent-card.json`, JSON-RPC 2.0, HTTP+JSON REST, SSE streaming, and SSRF-protected push webhooks.
- **Zero-Trust Security (`chaski-auth`)**
  - Salted SHA-256 API keys (`chk_ak_*`), HS256 JWT, mTLS/SPIFFE, `stamp_verified_sender`, per-event-type publish ACLs (blocking `agent:*` from `approval.decided` and `_sys.*`), live Policy-as-Events (`_sys.policies`), and tamper-evident hash-chained `_sys.audit.security` (`chaski audit verify`).
- **Observability, Replay & Chaos (`chaski-core`, `chaski-server`)**
  - Prometheus `/metrics`, Causation Graph API, Orphan Detector, Replay Regression Diff (`chaski replay diff`), and Per-Group DLQ Triage/Redrive (`chaski dlq redrive`).
  - Native signed webhook ingest (`/v1/ingest/webhooks/{source}`).
  - Automated 15-Scenario Failure-Injection Chaos Suite with ON/OFF control runs.
- **Raft Consensus Clustering (`chaski-log`, `chaski-server`)**
  - Pure-Rust Raft engine (`RaftNode`, `RaftLogStore`, `RaftSequencer`) with leader election, replication, anti-split-brain, failover, and healed follower catch-up.
- **Web Console, SDKs & Deployment**
  - Single-binary embedded Web Console with Live Stream Visualizer, Topology Map, Causation & DLQ explorer.
  - Zero-dependency Python (`chaski-sdk`) and TypeScript (`@chaski/sdk`) SDKs, 5 EDAA reference patterns, Dockerfile, `docker-compose.yml`, Helm chart, and systemd unit.

## [0.1.0] - 2026-12-07

### Added
- Initial architecture design (`docs/design/00-architecture.md`, `01-roadmap.md`), workspace skeleton, and core event log foundation.
