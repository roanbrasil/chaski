# Event Storm Prevention & Multi-Agent Causal Cycle Detection

Chaski implements **Event Storm Prevention** in `crates/chaski-agents/src/storm_guard.rs` and exposes it over HTTP at `/v1/events/storm/*` (`crates/chaski-server/src/storm_guard_http.rs`).

## Problem Statement

In Event-Driven Agentic Architectures (EDAA), autonomous agents react to events and emit new events. Indirect cycles (e.g., `agent-a -> orders.updated -> agent-b -> inventory.checked -> agent-a -> orders.updated`) or unbounded fan-out trees generate fresh `event_id`s on every hop, bypassing conventional exact-ID deduplication and burning runaway LLM token budgets.

## Three-Layer Causal Protection

`EventStormGuard` tracks per-`(namespace, correlation_id)` causal state and enforces:

1. **Causal Hop Depth (`max_hop_depth`, default `12`)**: halts deep recursive chains (`hop_depth_exceeded`).
2. **Agent-Topic Cycle Detection (`max_agent_topic_revisits`, default `1`)**: halts direct or indirect loops where `(agent_id, topic)` recurs inside the same `correlation_id` (`agent_topic_cycle`).
3. **Fan-Out / Amplification Cap (`max_events_per_correlation`, default `64`)**: halts exponential event trees (`fan_out_amplification`).

When a violation occurs, `EventStormGuard` returns `StormVerdict::Quarantined` (`409 Conflict` over HTTP) along with the reconstructed `cycle_path` so the broker or caller can quarantine the event into a Semantic Dead Letter Queue.

## HTTP API (`/v1/events/storm/*`)

All endpoints are fail-closed under `SecurityManager` when `enforce_mode` is enabled (`401 Unauthorized` without valid auth).

| Method & Path | Purpose |
|---|---|
| `POST /v1/events/storm/check` | Check and record a `CausalEventStep`; returns `200 OK` (`allowed`) or `409 Conflict` (`quarantined` + `cycle_path`). |
| `GET /v1/events/storm/stats` | Retrieve `StormGuardStats` (`active_correlations`, `total_checked`, `allowed`, `quarantined`, `tokens_saved`). |
