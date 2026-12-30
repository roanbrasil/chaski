# Agentic & EIP Patterns

Chaski implements both classic **Enterprise Integration Patterns (EIP)** and **Agentic Design Patterns** natively inside the event broker.

## Enterprise Integration Patterns (EIP)

- **Wire Tap (Shadow Mirroring)** (`POST /admin/v1/wiretaps`): silently copies `100%` or `N%` (`sample_rate`) of a production stream into a shadow evaluation/audit stream with `x-chaski-wiretap-source` headers.
- **Message Splitter** (`POST /admin/v1/splitters`): explodes a composite JSON array (`array_field` dot-path) into `N` child events preserving `correlation_id` and stamping `x-chaski-split-index` / `x-chaski-split-total` for parallel fan-out and `GatherBarrier` fan-in.
- **Priority Channel with Anti-Starvation Aging** (`POST /v1/priority/{queue}/enqueue` & `/dequeue`): orders tasks by `priority` (`1..=10`) while dynamically boosting waiting low-priority tasks (`aging_interval_secs`) so normal traffic is never starved during urgent spikes.
- **Event Pipes, Coalescing Windows & Scatter-Gather**: declarative stream transforms, debouncing/micro-batching windows, and fan-in barriers.

### Event pipes

A pipe copies the matching events of one stream to another. This one keeps large orders apart:

```python
client.create_pipe(
    "orders", "orders.large",
    pipe_id="large-orders",
    event_type_filter="order.*",
    filters=[{"path": "amount", "op": "gt", "value": 500}],
)
```

- A pipe reads the log of its source stream. It sees every event, published over HTTP, gRPC, MCP or by a schedule, and works after the producer has its answer.
- It starts with the events stored after its creation. If the source stream does not exist yet, it starts at the first event.
- The consumer group `pipe:<id>` keeps its position. After a restart the pipe goes on there, and `GET /admin/v1/streams/{namespace}/{stream}/consumers` shows how far behind it is.
- Copies have the ID `pipe:<pipe id>:<event id>`. The broker stores a repeated copy once.
- If a copy cannot be stored now, the pipe tries again with pauses of up to 30 seconds. The later events of that partition wait, so the order stays. `last_error` in the list of pipes shows the reason.
- If the target can never accept a copy, for example because of its schema, the event goes to `<source stream>.dlq` with the group `pipe:<id>`. `rejected_count` counts these events.
- If retention removes events before the pipe reads them, `missed_count` counts them. Keep events longer than the longest stop that you expect. It also counts events that cannot be read.
- A pipe that copies everything slows down publishing to a very busy stream. It can also fall behind there and catch up later. Make sure that retention keeps the events until then.
- After you delete a pipe, its consumer group stays in the list of consumers.

### Wire taps and splitters

Both work like event pipes. They read the log of the source stream, see every event however it was published, are saved, and go on after a restart.

This splitter stores one event for each entry of `batch.items`:

```sh
curl -X POST http://localhost:8080/admin/v1/splitters \
  -H 'content-type: application/json' \
  -d '{"id": "invoices", "source_stream": "invoices.batch",
       "target_stream": "invoices.single", "array_field": "batch.items"}'
```

- They start with the events stored after their creation. The results are stored after the producer has its answer.
- The consumer groups `tap:<id>` and `split:<id>` keep the positions.
- Copies have the ID `tap:<id>:<event id>`, and child events `split:<id>:<event id>:<index>`. The broker stores a repetition once.
- An event does not go through the same rule twice, so two wire taps can point at each other's stream.
- If the target can never accept a result, the source event goes to `<source stream>.dlq`. The other child events of that source event are still stored.
- `last_error`, `rejected_count` and `missed_count` mean the same as for a pipe.

### Outbound webhooks

A webhook sends the matching events of a stream to an HTTP address, with a signature if it has a secret:

```sh
chaski webhook create orders https://example.com/hook --secret s3cr3t
```

- A webhook reads the log of its source stream. It sends every event, published over HTTP, gRPC, MCP or by a schedule, and works after the producer has its answer.
- It starts with the events stored after its creation. The consumer group `webhook:<id>` keeps its position, so it goes on after a restart.
- **An event can arrive more than once, for example after a crash.** The header `X-Chaski-Event-Id` stays the same. Use it to recognize a repetition.
- Events of one partition with the same partition key arrive in order. Up to 16 events with different keys are sent at the same time.
- `max_retries` is the number of attempts in quick succession. What follows depends on the answer:

| Answer of the target | What happens |
|---|---|
| None, or 408, 425, 429, 502, 503, 504 | The webhook tries again, with pauses of up to 30 seconds, until it works |
| Another 5xx | The same for 15 minutes, then the event goes to the dead letters |
| 3xx or another 4xx | The event goes to the dead letters |

- The later events of the partition wait during these pauses. `last_error` in the list of webhooks shows the reason.
- The dead letters are in the stream `<source stream>.dlq`, with the group `webhook:<id>`. `failed_count` counts them.
- If retention removes events before they are delivered, `missed_count` counts them. Keep events longer than the longest failure of the target that you expect.
- In a cluster, the leader sends the events.
- After you delete a webhook, its consumer group stays in the list of consumers.

---

## Agentic Orchestration & Reliability

- **DAG Workflow Orchestrator** (`/admin/v1/dags`, `_sys.dags`): Kahn topological sort, cycle detection, parallel fan-out/fan-in, and automatic downstream skipping on failure. Runs continue after a restart. `_sys.dags` is an audit trail: read the state of a run from the API.
- **Event-Sourced Sagas** (`/admin/v1/sagas`, `_sys.sagas`): compensating transactions across multi-agent steps.
- **Versioned Prompt Registry** (`/admin/v1/prompts`, `_sys.prompts`): immutable prompt versions with SHA-256 pinning, mutable aliases (`prod`, `canary`), and strict `{{variable}}` rendering.
- **Reflection Guard** (`/admin/v1/reflection/policies`): schema-guided self-correction loop that routes malformed agent outputs to a repair stream with bounded attempts before DLQ.
- **Two-Phase Budget Guard** (`/admin/v1/budgets`): `reserve -> settle / release` returning `402 Payment Required` when USD or token budgets overflow. Limits, spend and reservations are saved. A reservation frees its budget after `ttl_ms`, but can still be settled for a day.
- **Eval Drift Gate** (`/admin/v1/evals/compare`): compares candidate agent streams against golden baselines to catch regressions automatically.

---

### Limit chains of events

Two agents that answer each other's events can go on forever and spend money. Set the longest chain that you allow:

```sh
export CHASKI_MAX_EVENT_CHAIN=100
```

An agent names the event that it answers in `causation_id`. The broker finds that event in its log, adds one to the length of its chain and stores the result in the header `x-chaski-chain-length`. A publisher cannot choose this value, and `hop_count` has no influence on it. The limit applies to events published over HTTP, gRPC and MCP, and to the results of pipes, connectors, wire taps and splitters.

- **Too long:** the event is refused with HTTP `422` or gRPC `FAILED_PRECONDITION`. The answer and the broker log name the last stored event of the chain. Look it up with `GET /admin/v1/causation`. Publishing again does not help. A pipe or connector puts its source event into the dead letters.
- **Unknown cause:** an event whose cause is not in a stream of the same namespace, or was removed by retention, begins a new chain.
- **No cause:** the broker cannot connect an event without `causation_id` to others. Let your agents always send it.
- **Same ID in several streams:** the longest chain counts.
- **Cluster:** use the same value on every member.

The limit is off by default, because a long sequence can be intended, for example when each step of a process names the one before it. Only events with a `causation_id` need the lookup, which takes longer the more streams a namespace has. `chaski_event_chain_refused_total` counts refused events.

## Goal Watchdog, Feedback Loop & Reasoning Policy

- **Goal Setting & Monitoring (Watchdog)** (`/admin/v1/goals*`, `_sys.goals`): monitors objectives and SLA deadlines; `POST /admin/v1/goals/sweep` emits `goal.replan_requested` or `goal.hitl_escalated` on breach.
- **Learning & Adaptation Feedback Loop** (`/v1/feedback`, `_sys.feedback`): records ratings and human/eval lessons, automatically upserting episodic `Lesson` nodes into `ChaskiDB` so future GraphRAG queries retrieve past corrections immediately.
- **AI Gateway Reasoning Policy Enforcement** (`/admin/v1/ai/reasoning-policy*`): enforces `cot`, `tot`, `self_consistency`, or `provider_effort` (`reasoning_effort`), injects structured system directives, and validates `min_reasoning_steps` (returning `422 Unprocessable Entity` on violation).

```python
# 1. Monitor a goal with SLA watchdog
client.create_goal("Resolve P1 ticket", deadline_ms=30000, on_breach="escalate_hitl")

# 2. Record feedback -> persisted to _sys.feedback + ChaskiDB episodic memory
client.submit_feedback(
    rating=5,
    lesson="Check idempotency key before retrying PIX refunds",
    agent_id="billing-agent-v2",
)

# 3. Enforce Chain-of-Thought reasoning steps at the gateway
client.set_reasoning_policy({"mode": "cot", "effort": "high", "min_reasoning_steps": 2})
```
