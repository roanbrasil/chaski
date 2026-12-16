# Agentic & EIP Patterns

Chaski implements both classic **Enterprise Integration Patterns (EIP)** and **Agentic Design Patterns** natively inside the event broker.

## Enterprise Integration Patterns (EIP)

- **Wire Tap (Shadow Mirroring)** (`POST /admin/v1/wiretaps`): silently copies `100%` or `N%` (`sample_rate`) of a production stream into a shadow evaluation/audit stream with `x-chaski-wiretap-source` headers.
- **Message Splitter** (`POST /admin/v1/splitters`): explodes a composite JSON array (`array_field` dot-path) into `N` child events preserving `correlation_id` and stamping `x-chaski-split-index` / `x-chaski-split-total` for parallel fan-out and `GatherBarrier` fan-in.
- **Priority Channel with Anti-Starvation Aging** (`POST /v1/priority/{queue}/enqueue` & `/dequeue`): orders tasks by `priority` (`1..=10`) while dynamically boosting waiting low-priority tasks (`aging_interval_secs`) so normal traffic is never starved during urgent spikes.
- **Event Pipes, Coalescing Windows & Scatter-Gather**: declarative stream transforms, debouncing/micro-batching windows, and fan-in barriers.

---

## Agentic Orchestration & Reliability

- **DAG Workflow Orchestrator** (`/admin/v1/dags`, `_sys.dags`): Kahn topological sort, cycle detection, parallel fan-out/fan-in, and automatic downstream skipping on failure.
- **Event-Sourced Sagas** (`/admin/v1/sagas`, `_sys.sagas`): compensating transactions across multi-agent steps.
- **Versioned Prompt Registry** (`/admin/v1/prompts`, `_sys.prompts`): immutable prompt versions with SHA-256 pinning, mutable aliases (`prod`, `canary`), and strict `{{variable}}` rendering.
- **Reflection Guard** (`/admin/v1/reflection/policies`): schema-guided self-correction loop that routes malformed agent outputs to a repair stream with bounded attempts before DLQ.
- **Two-Phase Budget Guard** (`/admin/v1/budgets`): `reserve -> settle / release` returning `402 Payment Required` when USD or token budgets overflow.
- **Eval Drift Gate** (`/admin/v1/evals/compare`): compares candidate agent streams against golden baselines to catch regressions automatically.

---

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
