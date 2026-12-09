# Reference Event-Driven Agentic Architecture (EDAA) Patterns

Chaski ships runnable examples for the 5 core multi-agent coordination patterns:

1. **Pub/Sub Choreography & Request-Reply:** `cargo run -p chaski-client --example pubsub_reqrep`
2. **Orchestrator-Worker + Action-Bound HITL:** `cargo run -p chaski-agents --example orchestrator_hitl`
3. **Blackboard Pattern (Optimistic CAS KV + SHA-256 Object Store):** `cargo run -p chaski-agents --example blackboard_kv`
4. **Federated MCP `2026-07-28` + A2A `v1.0` Agent Mesh:**
   - `cargo run -p chaski-gateway-mcp --example mcp_gateway_demo`
   - `cargo run -p chaski-gateway-a2a --example a2a_federation_demo`
5. **Real-Time Multi-Agent Dispatch Simulation (Python SDK + Causation Graph):**
   - `PYTHONPATH=sdks/python python3 examples/patterns/realtime_dispatch_sim.py`
