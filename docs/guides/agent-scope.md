# Agent features: what works and what is missing

This page covers agent memory, routing, identity and observability. Each row names the test that checks the behavior.

## Checked behavior

| Area | Behavior | Test |
|---|---|---|
| Memory | Entries survive a restart | `memory_api` |
| Memory | With enforcement on, an agent reads and changes only its own entries | `memory_isolation_api` |
| Routing | A task goes to an agent that offers the skill and has a free slot | `task_lifecycle` |
| Routing | An intent goes to the available agent whose card matches it best | `semantic_routing_tests` |
| Routing | A canary policy splits the tasks of a skill by agent version | `canary_routing_api` |
| Identity | One agent key works on HTTP, gRPC, MCP and A2A, only within its namespaces | `security_regressions` |
| Observability | Prometheus metrics, causation graph, dead letters and their redelivery | `observability_api` |
| Observability | Traces sent to an OTLP/HTTP collector, audit export as NDJSON | `otlp_export_api` |

## Missing or limited

**Memory**

- In a cluster, each node keeps only the entries it accepted.
- Without enforcement, callers are not told apart, so isolation does not apply.
- Search compares word and letter patterns, not meaning. The server has no setting for another embedding model.

**Routing**

- Intent matching compares the text with the ID, name, model, capabilities and metadata of each agent card. It compares word and letter patterns, not meaning. By default, no agent is chosen when the best score is below 0.15.
- Agents and canary policies are kept in memory. Set both again after a restart.
- A task that no agent could take is not assigned later. An A2A stream for it closes after the first `SUBMITTED` status, so ask for its state with `tasks/get`.

**Observability**

- The causation graph and the OTLP export look for a task or correlation in the first 50,000 events of each stream, and take up to 500 matches from each stream. The orphan search looks at the first 200 events of each stream. The graph and the orphan search return `complete: false` when they left events out. The answer of an OTLP push does not say whether events were left out.
- `GET /v1/namespaces/{ns}/streams/{stream}/events` returns at most 500 events per call. For a complete copy, run `chaski snapshot export <stream> --out <file>`.
- Traces are sent when you call `/admin/v1/traces/otlp/push`. The broker does not send them on its own.

**Not verified**

- Clusters on separate machines, and the ARM and macOS programs.

See [Agent tasks](tasks.md) for the task lifecycle and [Production controls](enterprise-readiness.md) for the release gates.
